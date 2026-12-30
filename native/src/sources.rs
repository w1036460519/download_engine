//! 多任务共享发现服务和端口。只有宿主给出的目标能成为文件映射。
use crate::config::{Settings, allowed, policy};
use download_kernel::{
    Error,
    bt::{self, Torrent, dht, tracker},
    ed2k::{self, kad, server},
    runtime::{BtConfig, BtDht, BtUtp, Ed2kConfig, Ed2kKad, Ed2kServer},
    storage::Entry,
    transfer::DiskId,
};
use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6},
    num::NonZeroU16,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

pub const DISK: DiskId = DiskId(1);
const IDLE: Duration = Duration::from_secs(45);
const SESSION: Duration = Duration::from_secs(180);

pub struct Sources {
    pub public: Option<Arc<BtConfig>>,
    pub private: Option<Arc<BtConfig>>,
    pub ed2k: Option<Arc<Ed2kConfig>>,
}

fn random<const N: usize>() -> Result<[u8; N], i32> {
    let mut id = [0; N];
    getrandom::fill(&mut id).map_err(|_| -1)?;
    Ok(id)
}

fn bind(local: bool) -> SocketAddrV4 {
    SocketAddrV4::new(
        if local {
            Ipv4Addr::LOCALHOST
        } else {
            Ipv4Addr::UNSPECIFIED
        },
        0,
    )
}

impl Sources {
    /// 监听失败仅停用对应的入站路径。继续保留原通告端口，不能私自换端口。
    pub async fn listen(
        &self,
        settings: &Settings,
        kernel: &mut download_kernel::runtime::Runtime,
    ) -> serde_json::Value {
        use tokio::net::TcpListener;
        let local = settings.loopback_only;
        let ip = *bind(local).ip();
        let mut bt = "disabled";
        let mut ed = "disabled";
        if settings.bt_inbound {
            // TCP 与 UDP 使用同一个通告端口号，绑定失败互不影响。
            if let Some(cfg) = &self.public {
                let _ = kernel.listen_bt_utp(cfg.clone()).await;
            }
            bt = "unavailable";
            if let (Some(cfg), Some(port)) = (&self.public, settings.bt_port) {
                let addr = (ip, port.get()).into();
                let allow: bt::PeerPolicy = Arc::new(move |a| allowed(local, a));
                if settings.start_offline {
                    if kernel.defer_bt(addr, cfg.clone(), allow).is_ok() {
                        bt = "waiting";
                    }
                } else if let Ok(socket) = TcpListener::bind(addr).await
                    && kernel.listen_bt(socket, cfg.clone(), allow).is_ok()
                {
                    bt = "listening";
                }
            }
        }
        if settings.ed2k_inbound {
            ed = "unavailable";
            if let Some(cfg) = &self.ed2k {
                let addr = (ip, cfg.connection.port.get()).into();
                if settings.start_offline {
                    if kernel.defer_ed2k(addr, cfg.clone()).await.is_ok() {
                        ed = "waiting";
                    }
                } else if let Ok(socket) = TcpListener::bind(addr).await
                    && kernel.listen_ed2k(socket, cfg.clone()).await.is_ok()
                {
                    ed = "listening";
                }
            }
        }
        serde_json::json!({"bt":bt,"ed2k":ed})
    }

    pub fn new(s: &Settings) -> Result<Self, i32> {
        let mut sources = Self {
            public: None,
            private: None,
            ed2k: None,
        };
        if let Some(port) = s.bt_port {
            let mut peer_id = random::<20>()?;
            peer_id[..8].copy_from_slice(b"-DK0100-");
            let local = s.loopback_only;
            let peer: bt::PeerPolicy = Arc::new(move |addr| allowed(local, addr));
            let tracker = tracker::Client::new(tracker::Settings {
                peer_id,
                port,
                tracker: policy(local),
                peer: peer.clone(),
            })
            .map_err(|_| -3)?;
            let ip6 = if local {
                Ipv6Addr::LOCALHOST
            } else {
                Ipv6Addr::UNSPECIFIED
            };
            let utp = BtUtp::after_tcp_dual_stack(
                bind(local),
                SocketAddrV6::new(ip6, 0, 0, 0),
                peer.clone(),
            );
            let utp = Arc::new(if s.bt_inbound {
                utp.prefer_port(port)
            } else {
                utp
            });
            let config = |private: bool| {
                Arc::new(BtConfig {
                    connection: bt::Config {
                        peer_id,
                        expected_peer: None,
                        idle_timeout: Duration::from_secs(180),
                        disk: DISK,
                        encryption: Default::default(),
                    },
                    tracker: Some(tracker.clone()),
                    dht: (!private && !s.bt_bootstrap.is_empty()).then(|| {
                        Arc::new(BtDht::new(
                            bind(local),
                            dht::Settings {
                                bootstrap: s.bt_bootstrap.clone(),
                                node: peer.clone(),
                                peer: peer.clone(),
                                peer_id,
                                port,
                            },
                        ))
                    }),
                    pex: (!private).then(|| bt::pex::Settings {
                        peer_id,
                        port: s.bt_inbound.then_some(port),
                        peer: peer.clone(),
                        forward: Arc::new(move |to, addr| {
                            allowed(local, to) && allowed(local, addr)
                        }),
                    }),
                    utp: Some(utp.clone()),
                    session_timeout: SESSION,
                })
            };
            sources.public = Some(config(false));
            sources.private = Some(config(true));
        }
        if let Some(port) = s.ed2k_port {
            sources.ed2k = Some(Arc::new(ed_config(s, port)?));
        }
        Ok(sources)
    }
}

fn ed_config(s: &Settings, port: NonZeroU16) -> Result<Ed2kConfig, i32> {
    let local = s.loopback_only;
    let allow: ed2k::PeerPolicy = Arc::new(move |a| allowed(local, a.into()));
    let mut user_hash = random::<16>()?;
    user_hash[5] = 14;
    user_hash[14] = 111;
    let id = random()?;
    let server = (!s.ed2k_servers.is_empty()).then(|| {
        Arc::new(Ed2kServer {
            settings: server::Settings {
                user_hash,
                port,
                servers: s.ed2k_servers.clone(),
                allow: allow.clone(),
                keep_alive: None,
            },
            policy: server::Policy::default(),
        })
    });
    let kad = (!s.kad_bootstrap.is_empty()).then(|| {
        Arc::new(Ed2kKad {
            local: bind(local),
            settings: kad::Settings {
                id,
                tcp_port: port,
                bootstrap: s.kad_bootstrap.clone(),
                allow: allow.clone(),
            },
        })
    });
    Ok(Ed2kConfig {
        connection: ed2k::Config {
            user_hash,
            expected_user: None,
            port,
            idle_timeout: IDLE,
            disk: DISK,
            crypt: Default::default(),
            compression: true,
        },
        allow,
        direct: s.ed2k_peers.clone(),
        server,
        kad,
        exchange: true,
        udp_reask: false,
        incoming: None,
        session_timeout: SESSION,
    })
}

pub fn entries(meta: &Torrent, outputs: Vec<Option<PathBuf>>) -> Result<Vec<Entry>, Error> {
    if outputs.len() != meta.files().iter().filter(|f| !f.padding).count()
        || outputs.iter().all(Option::is_none)
        || outputs.iter().flatten().any(|p| !p.is_absolute())
    {
        return Err(Error::InvalidInput);
    }
    let mut paths = outputs.into_iter();
    meta.files()
        .iter()
        .map(|file| {
            Ok(if file.padding {
                Entry::Padding(file.length)
            } else if let Some(path) = paths.next().ok_or(Error::InvalidInput)? {
                Entry::Selected {
                    path,
                    length: file.length,
                    share: true,
                }
            } else {
                Entry::Skip(file.length)
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_bt_enables_pex_only_for_public_tasks() {
        let dir = tempfile::tempdir().unwrap();
        for inbound in [false, true] {
            let config = serde_json::json!({
                "client_id": "bt-test", "document_path": dir.path(),
                "bt_port": 51413, "bt_inbound": inbound,
            });
            let settings = Settings::local(config.to_string().as_bytes()).unwrap();
            let sources = Sources::new(&settings).unwrap();
            let public = sources.public.unwrap();
            let private = sources.private.unwrap();
            let pex = public.pex.as_ref().unwrap();
            assert_eq!(pex.port, inbound.then_some(51413.try_into().unwrap()));
            assert!(private.pex.is_none());
            for cfg in [public, private] {
                assert!(cfg.tracker.is_some() && cfg.utp.is_some());
            }
        }
    }
}
