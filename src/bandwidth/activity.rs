//! 网络层只标记详情失效。每个引擎的宿主读一次后通过自己的游标向多端分发。
//! 正文和连接能归属任务，BT 套接字可能跨任务复用，因此只提示会话总量变化。
use crate::TaskId;
use std::{
    collections::HashSet,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

// 与宿主无关的空间上限。长期没有消费者时丢弃明细，下次读取要求重建快照。
const CAPACITY: usize = 4096;

pub(crate) struct Activity {
    wake: watch::Sender<()>,
    socket: AtomicBool,
    tasks: Mutex<Option<HashSet<TaskId>>>,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            wake: watch::channel(()).0,
            socket: AtomicBool::new(false),
            tasks: Mutex::new(Some(HashSet::new())),
        }
    }
}

impl Activity {
    pub(crate) fn subscribe(&self) -> watch::Receiver<()> {
        self.wake.subscribe()
    }

    pub(crate) fn task(&self, id: TaskId) {
        if self.wake.receiver_count() == 0 {
            return;
        }
        let mut tasks = self.tasks.lock().unwrap();
        let Some(ids) = tasks.as_mut() else { return };
        if !ids.insert(id) {
            return;
        }
        if ids.len() > CAPACITY {
            *tasks = None;
        }
        drop(tasks);
        self.wake.send_replace(());
    }

    // 同一批次只唤醒一次。与 take 的交换排序，保证并发 IO 要么计入本次统计，要么唤醒下一次。
    pub(crate) fn socket(&self) {
        if !self.socket.swap(true, Ordering::Release) {
            let _ = self.wake.send(());
        }
    }

    pub(crate) fn take(&self) -> Option<HashSet<TaskId>> {
        self.socket.swap(false, Ordering::Acquire);
        self.tasks.lock().unwrap().replace(HashSet::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_io_and_bounds_unread_changes() {
        let io = Activity::default();
        let mut rx = io.subscribe();
        let id = TaskId(1, 42);
        io.task(id);
        assert!(rx.has_changed().unwrap());
        rx.borrow_and_update();
        io.task(id);
        assert!(!rx.has_changed().unwrap());
        assert_eq!(io.take(), Some(HashSet::from([id])));
        for i in 0..=CAPACITY {
            io.task(TaskId(2, i as i64));
        }
        assert!(io.take().is_none());
        io.task(id);
        assert_eq!(io.take(), Some(HashSet::from([id])));
    }
}
