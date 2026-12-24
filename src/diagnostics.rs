//! 只记录任务序号、阶段、计数和错误枚举。不要传入链接、文件名、地址或协议报文。
use crate::{Protocol, TaskId};
use std::{
    cell::RefCell,
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Instant,
};

thread_local! {
    static LOG:RefCell<Option<TransferLog>>=const {RefCell::new(None)};
}

#[derive(serde::Serialize)]
pub struct Event {
    #[serde(skip)]
    pub protocol: Protocol,
    ms: u64,
    task: Option<i64>,
    op: &'static str,
    detail: String,
    warn: bool,
    count: u32,
}

struct Buffer {
    start: Instant,
    events: VecDeque<Event>,
}

/// 每个原生运行时独立收集，宿主长时间不读取时仅保留近期事件。
#[derive(Clone)]
pub struct TransferLog(Arc<Mutex<Buffer>>);

impl Default for TransferLog {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Buffer {
            start: Instant::now(),
            events: VecDeque::new(),
        })))
    }
}

impl TransferLog {
    pub fn attach_worker(&self) {
        LOG.with(|s| s.replace(Some(self.clone())));
    }
    pub fn drain(&self) -> Vec<Event> {
        self.0
            .lock()
            .map(|mut b| b.events.drain(..).collect())
            .unwrap_or_default()
    }
}

pub(crate) fn http(task: TaskId, op: &'static str, warn: bool, args: std::fmt::Arguments<'_>) {
    record(Protocol::Http, Some(task), op, warn, args);
}
pub(crate) fn bt(task: TaskId, op: &'static str, warn: bool, args: std::fmt::Arguments<'_>) {
    record(Protocol::Bt, Some(task), op, warn, args);
}
pub(crate) fn ed2k(
    task: Option<TaskId>,
    op: &'static str,
    warn: bool,
    args: std::fmt::Arguments<'_>,
) {
    record(Protocol::Ed2k, task, op, warn, args);
}
fn record(
    protocol: Protocol,
    task: Option<TaskId>,
    op: &'static str,
    warn: bool,
    args: std::fmt::Arguments<'_>,
) {
    let Ok(Some(log)) = LOG.try_with(|l| l.borrow().clone()) else {
        return;
    };
    let task = task.map(TaskId::sequence);
    let detail = args.to_string();
    let Ok(mut b) = log.0.lock() else { return };
    let ms = b.start.elapsed().as_millis() as u64;
    if let Some(last) = b.events.back_mut()
        && last.protocol == protocol
        && last.task == task
        && last.op == op
        && last.detail == detail
        && last.warn == warn
    {
        last.count = last.count.saturating_add(1);
        return;
    }
    if b.events.len() >= 128 {
        b.events.pop_front();
    }
    b.events.push_back(Event {
        protocol,
        ms,
        task,
        op,
        detail,
        warn,
        count: 1,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn worker_logs_are_bounded_coalesced_and_isolated() {
        let a = TransferLog::default();
        a.attach_worker();
        for i in 0..140 {
            ed2k(None, "login", false, format_args!("generation={i}"));
        }
        ed2k(None, "login", false, format_args!("generation=139"));
        let b = TransferLog::default();
        b.attach_worker();
        ed2k(None, "wait", true, format_args!("retry_s=2"));
        let events = a.drain();
        assert_eq!(events.len(), 128);
        assert_eq!(events.last().unwrap().count, 2);
        assert!(a.drain().is_empty());
        assert_eq!(b.drain()[0].op, "wait");
    }
}
