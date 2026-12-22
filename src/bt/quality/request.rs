//! 等待实际写出协调帧后才接收对应答复。排队超时与对端无响应分开计数。
use super::Counters;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone)]
pub(in crate::bt) struct Dispatch {
    counters: Counters,
    sent: Arc<AtomicBool>,
}

impl Dispatch {
    pub(in crate::bt) fn written(&self) {
        self.counters.record(|s| {
            if !self.sent.swap(true, Ordering::Release) {
                s.requests.sent += 1;
            }
        });
    }

    pub(in crate::bt) fn was_sent(&self) -> bool {
        self.sent.load(Ordering::Acquire)
    }
}

/// 只有请求方持有守卫。对端消息、写队列和快照不延长本轮观察时间。
pub(in crate::bt) struct Request {
    pub(in crate::bt) dispatch: Dispatch,
    downloading: bool,
    outcome: Option<Outcome>,
}

enum Outcome {
    Accepted,
    Rejected,
    Timeout,
}

impl Request {
    pub(in crate::bt) fn queued(counters: &Counters, downloading: bool) -> Self {
        counters.record(|s| {
            s.requests.queued += 1;
            s.requests.pending += 1;
        });
        Self {
            dispatch: Dispatch {
                counters: counters.clone(),
                sent: Arc::default(),
            },
            downloading,
            outcome: None,
        }
    }

    pub(in crate::bt) fn accepted(&mut self) {
        self.outcome = Some(Outcome::Accepted);
    }
    pub(in crate::bt) fn rejected(&mut self) {
        self.outcome = Some(Outcome::Rejected);
    }
    pub(in crate::bt) fn timeout(&mut self) {
        self.outcome = Some(Outcome::Timeout);
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        self.dispatch.counters.record(|s| {
            let r = &mut s.requests;
            r.pending -= 1;
            match self.outcome {
                Some(Outcome::Accepted) => r.accepted += 1,
                Some(Outcome::Rejected) => {
                    r.rejected += 1;
                    r.download_missed += u64::from(self.downloading);
                }
                Some(Outcome::Timeout) if self.dispatch.was_sent() => {
                    r.timed_out += 1;
                    r.download_missed += u64::from(self.downloading);
                }
                Some(Outcome::Timeout) => r.unsent += 1,
                None => r.cancelled += 1,
            }
        });
    }
}
