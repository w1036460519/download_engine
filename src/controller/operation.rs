//! 控制命令的受理与回执。观察者断开不撤销已受理的操作。
use super::{Command, Outcome};
use crate::Error;
use std::{
    collections::{HashMap, VecDeque},
    sync::atomic::{AtomicI64, Ordering},
};
use tokio::sync::watch;

/// 持久化模式下由库标识和自增序号组成。与任务实例号分离，重试必须携带原操作号。
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub struct OperationId(pub(crate) i64, pub(crate) i64);

/// 一条控制命令的进度。完成结果不可再改变。
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub enum Phase {
    /// 已受理，持久化失败导致最终结果暂时无法确认。重新打开任务库后按原编号查询。
    Unconfirmed(Error),
    Accepted,                         // 已受理，可能在等同一目标的上一条命令
    Draining,                         // 已发出取消，等待受影响的最后一个作业退出
    Finished(Result<Outcome, Error>), // 终态，支持多次读取
}

/// 操作观察句柄。可以复制给多个观察者，自行释放不会取消操作。
#[derive(Clone)]
pub struct Receipt {
    id: OperationId,
    state: watch::Receiver<Phase>,
}

impl Receipt {
    /// 取得可用于重查和幂等重试的编号。
    pub fn id(&self) -> OperationId {
        self.id
    }

    /// 返回当前快照，控制器异常退出时未完成的操作报告 Closed。
    pub fn phase(&self) -> Phase {
        let current = *self.state.borrow();
        if matches!(current, Phase::Accepted | Phase::Draining) && self.state.has_changed().is_err()
        {
            // 关闭与第一次借用之间仍可能发布最终结果。
            match *self.state.borrow() {
                Phase::Finished(outcome) => Phase::Finished(outcome),
                Phase::Unconfirmed(error) => Phase::Unconfirmed(error),
                _ => Phase::Finished(Err(Error::Closed)),
            }
        } else {
            current
        }
    }

    /// 等待最终回执。调用方超时只会停止本次等待，之后可以再次等待。
    pub async fn wait(&self) -> Result<Outcome, Error> {
        let mut state = self.state.clone();
        loop {
            match *state.borrow_and_update() {
                Phase::Finished(result) => return result,
                Phase::Unconfirmed(error) => return Err(error),
                _ => {}
            }
            state.changed().await.map_err(|_| Error::Closed)?;
        }
    }
}

struct Record {
    command: Command,
    publisher: watch::Sender<Phase>,
}

pub(super) struct Journal {
    records: HashMap<OperationId, Record>,
    completed: VecDeque<OperationId>,
    keep: usize,
}

impl Journal {
    pub fn new(keep: usize) -> Self {
        Self {
            records: HashMap::new(),
            completed: VecDeque::new(),
            keep,
        }
    }

    pub fn begin(
        &mut self,
        command: Command,
        assigned: Option<OperationId>,
    ) -> Result<Receipt, Error> {
        static NEXT: AtomicI64 = AtomicI64::new(1);
        let id = if let Some(id) = assigned {
            id
        } else {
            OperationId(
                0,
                NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1))
                    .map_err(|_| Error::IdExhausted)?,
            )
        };
        let (publisher, state) = watch::channel(Phase::Accepted);
        self.records.insert(id, Record { command, publisher });
        Ok(Receipt { id, state })
    }

    pub fn lookup(&self, id: OperationId, expected: Option<&Command>) -> Result<Receipt, Error> {
        let record = self.records.get(&id).ok_or(Error::UnknownOperation)?;
        if expected.is_some_and(|cmd| cmd != &record.command) {
            return Err(Error::Conflict);
        }
        Ok(Receipt {
            id,
            state: record.publisher.subscribe(),
        })
    }

    pub fn draining(&self, id: OperationId) {
        self.records[&id].publisher.send_replace(Phase::Draining);
    }

    pub fn unconfirmed(&self, id: OperationId, error: Error) {
        self.records[&id]
            .publisher
            .send_replace(Phase::Unconfirmed(error));
    }

    pub fn finish(&mut self, id: OperationId, result: Result<Outcome, Error>) {
        self.records[&id]
            .publisher
            .send_replace(Phase::Finished(result));
        // 只回收已完成记录。已发出的 Receipt 仍持有结果，过期编号不重放命令。
        self.completed.push_back(id);
        if self.completed.len() > self.keep
            && let Some(old) = self.completed.pop_front()
        {
            self.records.remove(&old);
        }
    }
}
