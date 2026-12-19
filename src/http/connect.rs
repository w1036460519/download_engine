//! 仅将策略已批准的解析结果登记给 N1。拨号使用固定地址，TLS 仍校验 URL 中的主机名。
use super::*;
use crate::network::{
    Dial, DriverFuture, Endpoint, Failure, Handshake, Path, Route, SourceSpec, Transport,
};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, lookup_host},
    time::timeout,
};
use tokio_rustls::rustls::pki_types::ServerName;
use url::{Host, Position};

pub(super) trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Socket for T {}

struct Connector {
    tls: Option<(TlsConnector, ServerName<'static>)>,
    approved: Vec<SocketAddr>,
    pool: Arc<mux::Pool>,
    block: usize,
    streams: usize, // 由同一网络版本确定连接窗口和逻辑流上限
}
impl Transport for Connector {
    // HTTPS 在 ALPN 协商后确定实际流数，明文只使用 HTTP/1.1。
    fn exclusive(&self) -> bool {
        self.tls.is_none()
    }

    fn connect(&self, plan: Dial) -> DriverFuture<'_, Handshake> {
        Box::pin(async move {
            if plan.proxy.is_some()
                || plan.route.path != Path::Tcp
                || !self.approved.contains(&plan.route.address)
            {
                return Err(Failure::Refused);
            }
            let stream =
                TcpStream::connect(plan.route.address)
                    .await
                    .map_err(|e| match e.kind() {
                        io::ErrorKind::ConnectionRefused => Failure::Refused,
                        io::ErrorKind::TimedOut => Failure::Timeout,
                        _ => Failure::Unreachable,
                    })?;
            let (socket, h2): (Box<dyn Socket>, bool) = match &self.tls {
                Some((tls, name)) => {
                    let socket = tls
                        .connect(name.clone(), stream)
                        .await
                        .map_err(|_| Failure::Credentials)?;
                    let h2 = socket.get_ref().1.alpn_protocol() == Some(b"h2");
                    (Box::new(socket), h2)
                }
                None => (Box::new(stream), false),
            };
            let streams = self
                .pool
                .register(&plan, socket, h2, self.block, self.streams)
                .await?;
            Ok(Handshake {
                endpoint: plan.endpoint,
                node: None,
                streams,
            })
        })
    }
}

impl Client {
    pub(super) async fn open(
        &self,
        job: &Transfer<'_>,
        url: &Url,
        epoch: u64,
    ) -> Result<(ChannelLease, Wire)> {
        let net = job.h.network();
        let (current, limits) = net.direct_http()?;
        let max_routes = limits.routes;
        if epoch != current {
            return Err(NetworkError::Stale.into());
        }
        if max_routes == 0 {
            return Err(NetworkError::Capacity.into());
        }
        let host = match url.host().ok_or(HttpError::Address)? {
            Host::Domain(name) => name.to_owned(),
            Host::Ipv4(ip) => ip.to_string(),
            Host::Ipv6(ip) => ip.to_string(),
        };
        let port = url.port_or_known_default().ok_or(HttpError::Address)?;
        let resolved = timeout(self.config.idle_timeout, lookup_host((host.as_str(), port)))
            .await
            .map_err(|_| HttpError::Timeout)??;
        let mut approved = Vec::new();
        for addr in resolved {
            if (self.config.policy)(url, Some(addr)) && !approved.contains(&addr) {
                approved.push(addr);
                if approved.len() == max_routes {
                    break;
                }
            }
        }
        if approved.is_empty() {
            return Err(HttpError::Policy);
        }
        let tls = if url.scheme() == "https" {
            Some((
                self.tls.clone(),
                ServerName::try_from(host).map_err(|_| HttpError::Address)?,
            ))
        } else {
            None
        };
        let endpoint = Endpoint::Http {
            authority: format!("{}:{port}", &url[Position::BeforeHost..Position::AfterHost]),
            tls: tls.as_ref().map(|_| self.pool.profile),
            credentials: 0,
        };
        let spec = SourceSpec {
            epoch,
            endpoint,
            scope: 0,
            private: false,
            invitation: None,
            expires: job.deadline,
            routes: approved
                .iter()
                .map(|&address| Route {
                    path: Path::Tcp,
                    address,
                })
                .collect(),
        };
        let src = job.h.register_source(job.id, spec).await?;
        let channel = job.h.channel(src, Direction::Download).await?;
        let connector = Arc::new(Connector {
            tls,
            approved,
            pool: self.pool.clone(),
            block: self.config.block_size.get(),
            streams: limits.streams_per_connection,
        });
        let id = channel.connect(connector.clone(), None).await?;
        if channel.is_cancelled() {
            return Err(HttpError::Cancelled);
        }
        let wire = self.pool.take(
            id,
            &connector.approved,
            job.h.bandwidth(),
            self.config.idle_timeout,
        )?;
        Ok((channel, wire))
    }
}
