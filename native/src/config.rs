//! 由宿主显式提供试用目录和对外端口。只在测试模式允许回环下载。
use download_kernel::{
    ControlBudget,
    controller::{self, Slots},
    http,
    network::{Limits, Policy},
    runtime::{self, RetryPolicy},
    storage::StorageResult,
    transfer::WindowConfig,
};
use serde::Deserialize;
use std::{
    net::{IpAddr, SocketAddr, SocketAddrV4},
    num::{NonZeroU16, NonZeroUsize},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    // 直接解析宿主传入的单层对象。验证后移出令牌，服务只保存其余配置。
    auth_token: String,
    pub client_id: String,
    pub document_path: PathBuf,
    #[serde(default = "default_jobs")]
    pub max_concurrent_downloads: NonZeroUsize,
    #[serde(default)]
    pub max_retries: u8,
    #[serde(default)]
    pub loopback_only: bool,
    /// 宿主在任务恢复和网络策略确认前不开放外部端口。
    #[serde(default)]
    pub start_offline: bool,
    pub bt_port: Option<NonZeroU16>,
    #[serde(default)]
    pub bt_inbound: bool,
    #[serde(default)]
    pub ed2k_inbound: bool,
    #[serde(default)]
    pub bt_bootstrap: Vec<SocketAddrV4>,
    pub ed2k_port: Option<NonZeroU16>,
    #[serde(default)]
    pub ed2k_servers: Vec<SocketAddrV4>,
    #[serde(default)]
    pub kad_bootstrap: Vec<SocketAddrV4>,
    #[serde(default)]
    pub ed2k_peers: Vec<SocketAddrV4>,
}

fn default_jobs() -> NonZeroUsize {
    NonZeroUsize::new(20).unwrap()
}

impl Settings {
    pub fn parse(bytes: &[u8]) -> Result<(String, Self), i32> {
        if bytes.len() > 64 * 1024 || bytes.trim_ascii_start().first() != Some(&b'{') {
            return Err(-3);
        }
        let mut s: Self = serde_json::from_slice(bytes).map_err(|_| -3)?;
        if s.auth_token.len() != 64
            || !s.auth_token.bytes().all(|c| c.is_ascii_hexdigit())
            || s.client_id.trim().is_empty()
            || s.client_id.len() > 256
            || !s.document_path.is_absolute()
            || !s
                .document_path
                .metadata()
                .storage("document_metadata", &s.document_path)
                .map_err(|_| -3)?
                .is_dir()
            || s.max_concurrent_downloads.get() > 256
            || (s.bt_inbound && s.bt_port.is_none_or(|port| port.get() < 1024))
            || (s.ed2k_inbound && s.ed2k_port.is_none_or(|port| port.get() < 1024))
            || (s.bt_inbound && s.ed2k_inbound && s.bt_port == s.ed2k_port)
            || (!s.bt_bootstrap.is_empty() && s.bt_port.is_none())
            || (s.ed2k_port.is_none()
                && !(s.ed2k_peers.is_empty()
                    && s.ed2k_servers.is_empty()
                    && s.kad_bootstrap.is_empty()))
            || [
                &s.ed2k_peers,
                &s.ed2k_servers,
                &s.kad_bootstrap,
                &s.bt_bootstrap,
            ]
            .iter()
            .any(|items| {
                items.len() > 64 || items.iter().any(|a| !allowed(s.loopback_only, (*a).into()))
            })
        {
            return Err(-3);
        }
        s.document_path = s.document_path.canonicalize().map_err(|_| -3)?;
        Ok((std::mem::take(&mut s.auth_token), s))
    }
}

pub fn allowed(local: bool, address: SocketAddr) -> bool {
    let ip = address.ip().to_canonical();
    if address.port() == 0 {
        return false;
    }
    if local {
        return ip.is_loopback() && address.port() >= 1024;
    }
    match ip {
        IpAddr::V4(v) => {
            !v.is_private()
                && !v.is_loopback()
                && !v.is_link_local()
                && !v.is_documentation()
                && !matches!(
                    v.octets(),
                    [0 | 224..=255, ..]
                        | [100, 64..=127, ..]
                        | [192, 0, 0, _]
                        | [192, 88, 99, _]
                        | [198, 18 | 19, ..]
                )
        }
        IpAddr::V6(v) => {
            v.segments()[0] >> 13 == 1 && !matches!(v.segments(), [0x2001, 0x0db8, ..])
        }
    }
}

pub fn policy(local: bool) -> http::TargetPolicy {
    Arc::new(move |url, addr| {
        (!local || matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost")))
            && addr.is_none_or(|a| allowed(local, a))
    })
}

impl Settings {
    pub fn runtime(&self) -> Result<runtime::Config, i32> {
        let control = ControlBudget {
            messages_per_second: 1024.try_into().unwrap(),
            burst_messages: 256.try_into().unwrap(),
            bytes_per_second: 2_097_152.try_into().unwrap(),
            burst_bytes: 131072.try_into().unwrap(),
            max_message: 65536.try_into().unwrap(),
            max_waiters: 256.try_into().unwrap(),
        };
        let timeout = Duration::from_secs(45);
        Ok(runtime::Config {
            controller: controller::Config {
                slots: Slots {
                    downloads: self.max_concurrent_downloads.get(),
                    uploads: 8,
                },
                windows: WindowConfig {
                    requests: 256,
                    task_requests: 64,
                    bytes: 32 << 20,
                    disk_jobs: 16,
                    disk_high: 8 << 20,
                    disk_low: 4 << 20,
                },
                queue_capacity: 128.try_into().unwrap(),
                completed_history: 256.try_into().unwrap(),
            },
            network: Limits {
                connections: 128,
                per_task: 32,
                per_ip: 32,
                per_origin: 32,
                streams_per_connection: 16,
                task_streams: 32,
                sources: 512,
                routes: 32,
                dialing: 16,
                dials_per_second: 20,
                inbound: if self.bt_inbound || self.ed2k_inbound {
                    32
                } else {
                    0
                },
                callback_reserve: if self.ed2k_inbound { 2 } else { 0 },
                negotiations: 0,
                probes: 0,
                tickets: 0,
                timeout,
                attempt_timeout: Duration::from_secs(12),
                retry: Duration::from_secs(3),
            },
            policy: Policy::default(),
            control_download: control,
            control_upload: control,
            http: http::Client::new(http::Config {
                block_size: 65536.try_into().unwrap(),
                max_redirects: 5,
                idle_timeout: timeout,
                policy: policy(self.loopback_only),
            })
            .map_err(|_| -3)?
            .with_parallelism(10.try_into().unwrap()),
            http_jobs: self.max_concurrent_downloads,
            retry: RetryPolicy {
                max_retries: self.max_retries,
                initial_delay: Duration::from_secs(1),
                max_delay: Duration::from_secs(60),
                attempt_timeout: Duration::from_secs(86400),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rotation_keeps_the_token_out_of_saved_settings() {
        let dir = tempfile::tempdir().unwrap();
        let parse = |token: &str| {
            let config = json!({
                "client_id": "trial",
                "document_path": dir.path(),
                "auth_token": token,
            });
            Settings::parse(config.to_string().as_bytes()).unwrap()
        };
        let (first, a) = parse(&"a".repeat(64));
        let (second, b) = parse(&"b".repeat(64));
        assert_eq!(first, "a".repeat(64));
        assert_eq!(second, "b".repeat(64));
        assert!(a.auth_token.is_empty() && b.auth_token.is_empty());
        assert!(a == b);
    }

    #[test]
    fn startup_rejects_unknown_fields_and_positional_arguments() {
        let dir = tempfile::tempdir().unwrap();
        let token = "a".repeat(64);
        let mut config = json!({
            "client_id": "trial", "document_path": dir.path(), "auth_token": token,
        });
        for name in ["seed_ratio_limit", "dl_rate_limit", "proxy", "settings"] {
            config[name] = json!(0);
            assert!(matches!(
                Settings::parse(config.to_string().as_bytes()),
                Err(-3)
            ));
            config.as_object_mut().unwrap().remove(name);
        }
        let positional = json!([
            token,
            "trial",
            dir.path(),
            20,
            0,
            false,
            null,
            [],
            null,
            [],
            [],
            []
        ]);
        assert!(matches!(
            Settings::parse(positional.to_string().as_bytes()),
            Err(-3)
        ));
    }
}
