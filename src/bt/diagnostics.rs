//! 可选的本机诊断。只传入计数、任务序号和已脱敏枚举，禁止输出 URL、哈希、路径或对端地址。
use std::{io::Write, sync::OnceLock, time::Instant};

pub(crate) fn start() -> Option<Instant> {
    static START: OnceLock<Option<Instant>> = OnceLock::new();
    *START.get_or_init(|| {
        (std::env::var_os("DOWNLOAD_KERNEL_BT_LOG").as_deref() == Some("1".as_ref()))
            .then(Instant::now)
    })
}

pub(crate) fn write(start: Instant, args: std::fmt::Arguments<'_>) {
    let _ = writeln!(
        std::io::stderr().lock(),
        "[bt +{}ms] {args}",
        start.elapsed().as_millis()
    );
}

macro_rules! bt_log {
    ($($arg:tt)*) => {
        if let Some(start) = $crate::bt::diagnostics::start() {
            $crate::bt::diagnostics::write(start, format_args!($($arg)*));
        }
    };
}
pub(crate) use bt_log;

/// 仅在通过身份校验后记录一次，正文和元数据共用同一组脱敏字段。
pub(super) fn connected(
    task: crate::TaskId,
    negotiated: &super::mse::Negotiated,
    utp: bool,
    metadata: bool,
) {
    crate::diagnostics::bt(
        task,
        "peer_connected",
        false,
        format_args!(
            "incoming={} mode={:?} utp={utp} metadata={metadata} swarm={:?}",
            negotiated.incoming, negotiated.mode, negotiated.swarm
        ),
    );
}
