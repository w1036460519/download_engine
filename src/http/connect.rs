//! 仅将策略已批准的解析结果登记给 N1。拨号使用固定地址，TLS 仍校验 URL 中的主机名。
use super::*;
use crate::{
    Bandwidth,
    network::{
        ConnectionId, Dial, DriverFuture, Endpoint, Failure, Handshake, Path, Route, SourceSpec,
        Transport,
    },
};
use std::sync::Mutex;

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
    // 每个请求新建一个 Connector。握手通过后，当前请求只领取一次自己的连接。
    connected: Mutex<Option<(ConnectionId, Wire)>>,
    block: usize,
    budget: Bandwidth,
    idle: Duration,
}
impl Transport for Connector {
    // HTTP/1.1 和 HTTP/2 均独占连接，网络层也不合并同一站点的在途握手。
    fn exclusive(&self) -> bool {
        true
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
            let wire = if h2 {
                mux::open(socket, self.block, self.budget.clone(), self.idle).await?
            } else {
                Wire::Http1(wire::Http1::new(socket, self.budget.clone(), self.idle))
            };
            if plan.cancel.is_cancelled() {
                return Err(Failure::Revoked);
            }
            *self.connected.lock().unwrap() = Some((plan.connection, wire));
            Ok(Handshake {
                endpoint: plan.endpoint,
                node: None,
                streams: NonZeroUsize::MIN,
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
        failures: u8,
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
        let idle = job.attempt.idle(self.config.idle_timeout, failures);
        let resolved = timeout(idle, lookup_host((host.as_str(), port)))
            .await
            .map_err(|_| HttpError::Timeout)
            .and_then(|r| r.map_err(HttpError::from))
            .inspect_err(|e| {
                crate::diagnostics::http(job.id, "dns_failed", true, format_args!("reason={e:?}"))
            })?;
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
            crate::diagnostics::http(job.id, "address_rejected", true, format_args!("approved=0"));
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
            tls: tls.as_ref().map(|_| self.profile),
            credentials: 0,
        };
        let spec = SourceSpec {
            epoch,
            endpoint,
            scope: 0,
            private: false,
            invitation: None,
            expires: job.attempt.deadline,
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
            connected: Mutex::new(None),
            block: self.config.block_size.get(),
            budget: job.h.bandwidth(),
            idle,
        });
        let id = channel.connect(connector.clone(), None).await?;
        if channel.is_cancelled() {
            return Err(HttpError::Cancelled);
        }
        let (_, wire) = connector
            .connected
            .lock()
            .unwrap()
            .take()
            .filter(|(connection, _)| *connection == id)
            .ok_or(HttpError::Cancelled)?;
        Ok((channel, wire))
    }
}
