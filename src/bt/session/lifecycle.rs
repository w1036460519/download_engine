//! 已握手的托管连接可跨暂停复用。控制帧不能刷新有效传输时钟。
use super::{Block, BtError, Query, Result};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

/// 同一物理连接的两个方向共用暂停信号，底层独立会话仍按调用方期限退出。
#[derive(Clone, Default)]
pub(in crate::bt) struct Gate(pub(super) Option<watch::Receiver<bool>>);

impl Gate {
    pub(in crate::bt) fn paused(&self) -> bool {
        self.0.as_ref().is_some_and(|rx| *rx.borrow())
    }

    /// 即使在一次轮询间发生暂停再继续，也要清理旧的请求窗口。
    pub(in crate::bt) fn changed(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|rx| rx.has_changed().unwrap_or(true))
    }

    pub(in crate::bt) async fn next(&mut self) -> Result<bool> {
        let Some(rx) = self.0.as_mut() else {
            return std::future::pending().await;
        };
        rx.changed().await.map_err(|_| BtError::Cancelled)?;
        Ok(*rx.borrow_and_update())
    }
}

/// 只保留被撤销请求的描述符，迟到帧仍需消费到边界，不能持有正文资源。
#[derive(Default)]
pub(super) struct Cancelled {
    pub block: Option<Block>,
    pub proof: Option<Query>,
}

impl Cancelled {
    pub fn take(&mut self, block: Block) -> bool {
        self.block.take_if(|b| *b == block).is_some()
    }
}

/// 业务请求发出、正文进展和暂停状态切换刷新空闲时间。两个方向均可能等待本地资源。
pub(in crate::bt) struct Progress {
    last: Mutex<Option<Instant>>,
    local: AtomicUsize,
}

struct Waiting<'a>(&'a AtomicUsize);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Progress {
    pub fn new() -> Self {
        Self {
            last: Mutex::new(Some(Instant::now())),
            local: AtomicUsize::new(0),
        }
    }

    /// 即使等待过程被 select 取消，也能清除本地阻塞标记。
    pub fn local_wait(&self) -> impl Drop + '_ {
        self.local.fetch_add(1, Ordering::Relaxed);
        Waiting(&self.local)
    }

    pub fn record(&self) {
        if let Some(last) = self.last.lock().unwrap().as_mut() {
            *last = Instant::now();
        }
    }
    pub fn choke(&self, stop: bool) {
        *self.last.lock().unwrap() = (!stop).then(Instant::now);
    }
    pub fn waiting_unchoke(&self) -> bool {
        self.last.lock().unwrap().is_none()
    }

    /// 独立于协议读写循环，即使卡在本地队列、写锁或半帧上也有回收上限。
    pub async fn monitor(&self, mut gate: Gate, idle: Duration) -> Result<()> {
        if gate.0.is_none() {
            return std::future::pending().await;
        }
        loop {
            let last = *self.last.lock().unwrap();
            tokio::select! {
                biased;
                state=gate.next()=>{state?;self.choke(false);}
                _=sleep_until(last.unwrap_or_else(Instant::now)+idle)=>{
                    if last.is_none(){continue;}
                    if *self.last.lock().unwrap()==last {
                        // 本地等待和暂停都可能触发回收，不能算作对端协议或正文失败。
                        return Err(if gate.paused(){
                            BtError::Cancelled
                        }else if self.local.load(Ordering::Relaxed)>0 {
                            BtError::Kernel(crate::Error::TimedOut)
                        }else{
                            BtError::Timeout
                        });
                    }
                }
            }
        }
    }
}
