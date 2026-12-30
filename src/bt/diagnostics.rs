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
) -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(1);
    let conn = NEXT.fetch_add(1, Ordering::Relaxed);
    crate::diagnostics::bt(
        task,
        "peer_connected",
        false,
        format_args!(
            "incoming={} mode={:?} utp={utp} metadata={metadata} conn={conn} fast={}",
            negotiated.incoming, negotiated.mode, negotiated.fast
        ),
    );
    conn
}

// 单次连接的首次事件。高频 HAVE、请求和回包不重复写日志。
#[derive(Clone, Copy, Debug)]
pub(super) enum Step {
    PexSkipped,
    ExtensionSkipped,
    PexReceived,
    BlockSkipped,
    FrameRecovered,
    AllowedFast,
    Availability,
    Interested,
    Unchoke,

    Claim,
    WindowWait,
    Request,
    Received,
    Choke,
    Reject,
    Blocked,
}

#[derive(Debug)]
pub(super) enum WireStage {
    Init,
    Plan,
    Decode,
    ExtHandshake,
    Pex,
    Extension,
    UploadRequest,
    Piece,
    Reject,
    Proof,
    Control,
    UnmatchedBlock,
}

pub(super) struct Trace {
    pub conn: u32,
    seen: u16,
    pub wire: WireStage,
}

impl Trace {
    pub fn new(conn: u32) -> Self {
        Self {
            conn,
            seen: 0,
            wire: WireStage::Init,
        }
    }
    pub fn first(&mut self, step: Step) -> bool {
        let mask = 1 << step as u16;
        let fresh = self.seen & mask == 0;
        self.seen |= mask;
        fresh
    }
    pub fn mark(&mut self, task: crate::TaskId, step: Step, detail: std::fmt::Arguments<'_>) {
        if self.first(step) {
            self.emit(task, step, detail);
        }
    }
    pub fn emit(&self, task: crate::TaskId, step: Step, detail: std::fmt::Arguments<'_>) {
        crate::diagnostics::bt(
            task,
            if matches!(step, Step::Received) {
                "peer_first_received"
            } else {
                "peer_step"
            },
            false,
            format_args!("conn={} state={step:?} {detail}", self.conn),
        );
    }
}
