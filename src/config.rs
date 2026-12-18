use crate::error::{TaskResult, input};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ProxyKind {
    Http,
    Socks5,
}

/// 两个下载引擎共用代理。本机控制接口不走代理，账号和密码也不写入任务库。
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
pub(crate) struct ProxyConfig {
    #[serde(rename = "type")]
    pub kind: ProxyKind,
    /// 只传主机名或 IP。端口单独传，IPv6 不带方括号。
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
}

impl ProxyConfig {
    fn validate(&self) -> TaskResult<()> {
        // 不接受带协议、路径或认证信息的地址，避免两个引擎把同一个输入解析成不同主机。
        let host = self.host.strip_suffix('.').unwrap_or(&self.host);
        let domain = host.len() <= 253
            && host.split('.').all(|label| {
                (1..=63).contains(&label.len())
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            })
            && reqwest::Url::parse(&format!("http://{host}"))
                .is_ok_and(|url| url.domain().is_some());
        if self.port == 0 || (!domain && self.host.parse::<std::net::IpAddr>().is_err()) {
            return Err(input("代理服务器地址或端口无效"));
        }
        if self.username.is_empty() != self.password.is_empty()
            || self.username.contains(char::is_control)
            || self.password.contains(char::is_control)
            || (self.kind == ProxyKind::Http && self.username.contains(':'))
            || (self.kind == ProxyKind::Socks5
                && (self.username.len() > 255 || self.password.len() > 255))
        {
            return Err(input("代理认证信息无效"));
        }
        Ok(())
    }
}

/// 启动和更新设置共用这份配置。切换客户端或应用目录需要重启引擎。
#[derive(Clone, serde::Deserialize)]
pub(crate) struct Config {
    /// 本机任务的归属标识。重启后要沿用原值，否则旧任务只能查看，不能续传。
    pub client_id: String,
    /// 宿主每次启动时提供的绝对路径。数据库、日志和种子放在这里，
    /// 下载内容放到添加任务时指定的 save_path。
    pub document_path: PathBuf,
    /// HTTP 和 BT 共用的任务上限，解析中的任务也占名额。0 表示不限。
    pub max_concurrent_downloads: usize,
    /// HTTP 和 BT 下载各自的速率上限，单位为字节/秒，0 表示不限速。
    #[serde(default)]
    pub dl_rate_limit: u64,
    /// 整个 BT 会话共用的上传上限，含做种。单位为字节/秒，0 表示不限速。
    #[serde(default)]
    pub ul_rate_limit: u64,
    /// 仅补充公开种子，清空列表时继续使用原始 Tracker。
    #[serde(default)]
    pub trackers: Vec<String>,
    /// 缺省或 null 关闭代理，不应因代理参数有误而自动改用直连。
    pub proxy: Option<ProxyConfig>,
    /// BT 上传量达到已选内容大小的多少倍后停止做种。0 或省略表示下载完成即停止。
    #[serde(default)]
    pub seed_ratio_limit: i32,
    /// HTTP 单个分片首次请求失败后，最多再试多少次。0 表示不重试。
    pub max_retries: u32,
    /// 与 Flutter 约定，0 无网络，1 Wi-Fi 等非蜂窝网络，2 蜂窝网络。
    pub network_type: u8,
    /// 只在蜂窝网络下生效。关闭后，正在传输的任务会回到队列等待。
    pub allow_mobile_data: bool,
}

impl Config {
    /// 仅在当前为移动网络时检查移动网络下载开关。
    pub(crate) fn network_allowed(&self) -> bool {
        self.network_type != 2 || self.allow_mobile_data
    }

    pub(crate) fn documents_dir(&self) -> Option<&Path> {
        self.document_path
            .is_absolute()
            .then_some(self.document_path.as_path())
    }

    pub(crate) fn work_dir(&self) -> TaskResult<PathBuf> {
        self.documents_dir()
            .map(|path| path.join("application"))
            .ok_or_else(|| input("缺少绝对 Documents 路径"))
    }

    /// 启动和更新配置都先校验，避免进程切换工作目录后读到另一份任务库。
    pub(crate) fn validate(&self) -> TaskResult<()> {
        self.work_dir()?;
        if self.client_id.is_empty() || self.network_type > 2 {
            return Err(input("App 标识或网络类型无效"));
        }
        if let Some(proxy) = &self.proxy {
            proxy.validate()?;
        }
        if self.ul_rate_limit > i32::MAX as u64 {
            return Err(input("BT 上传限速超出范围"));
        }
        for tracker in &self.trackers {
            if tracker.contains(|c: char| c.is_control() || c.is_whitespace())
                || !reqwest::Url::parse(tracker).is_ok_and(|url| {
                    matches!(url.scheme(), "udp" | "http" | "https")
                        && url.has_host()
                        && url.port() != Some(0)
                })
            {
                return Err(input("Tracker 地址无效"));
            }
        }
        Ok(())
    }
}
