//! 单个列表消费者。事件只保留索引和任务键，读取时才生成当前摘要。
use super::Service;
use crate::{error::TaskResult, task::TaskKey, transfer::TaskFfi};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound::{Excluded, Unbounded},
    sync::Mutex,
};

#[derive(Default)]
struct Queue {
    /// 最近一次变更的序号。清空队列后仍保留，服务重启才从零开始。
    latest: u64,
    /// 按序号查找游标之后的变更。只存任务键，读取时再查任务是否还存在。
    entries: BTreeMap<u64, TaskKey>,
    /// 快速找到同一任务的旧通知。一次轮询期间更新多次，客户端只需要最新结果。
    by_task: HashMap<TaskKey, u64>,
}

impl Queue {
    fn push(&mut self, key: TaskKey) {
        self.latest += 1;
        if let Some(old) = self.by_task.insert(key.clone(), self.latest) {
            self.entries.remove(&old);
        }
        self.entries.insert(self.latest, key);
    }

    fn consume(&mut self, through: u64) {
        while self
            .entries
            .first_key_value()
            .is_some_and(|(&i, _)| i <= through)
        {
            let (_, key) = self.entries.pop_first().unwrap();
            self.by_task.remove(&key);
        }
    }

    fn read(
        &mut self,
        after: u64,
        mut lookup: impl FnMut(&TaskKey) -> TaskResult<Option<TaskFfi>>,
    ) -> TaskResult<Changes> {
        let mut tasks = Vec::new();
        for (_, key) in self.entries.range((Excluded(after), Unbounded)) {
            tasks.push(match lookup(key)? {
                Some(task) => Change::Summary(Box::new(task)),
                None => Change::Removed {
                    key: key.clone(),
                    deleted: true,
                },
            });
        }
        // 任意一项查询失败时保留整批。发送失败由客户端重新取全量。
        self.consume(self.latest);
        Ok(Changes {
            index: self.latest,
            tasks,
        })
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Change {
    Summary(Box<TaskFfi>),
    Removed {
        #[serde(flatten)]
        key: TaskKey,
        deleted: bool,
    },
}

#[derive(Serialize)]
pub(crate) struct Changes {
    /// 对应这批结果的游标。即使 tasks 为空，客户端也应按返回值推进。
    index: u64,
    tasks: Vec<Change>,
}

#[derive(Default)]
pub(super) struct Events(Mutex<Queue>);

impl Events {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn enqueue(&self, key: TaskKey) {
        self.lock().push(key);
    }
}

impl Service {
    pub(crate) fn heartbeat(&self, after: Option<u64>) -> u64 {
        let mut queue = self.events.lock();
        // 首次取全量前先记住游标，成功后再用 after 确认。其间新产生的变更要留给增量请求。
        if let Some(index) = after {
            queue.consume(index);
        }
        queue.latest
    }

    pub(crate) fn changes(&self, after: u64) -> TaskResult<Changes> {
        // 与管理器写入事件保持相同锁顺序，不能反向等待管理器。
        let manager = self.lock_manager()?;
        self.events.lock().read(after, |key| manager.summary(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{error::failed, task::Protocol};

    #[test]
    fn deduplicate_in_index_order_and_only_consume_successful_reads() {
        let mut q = Queue::default();
        let a = TaskKey::new("a", Protocol::Http, "https://example.invalid/");
        let b = TaskKey::new("b", Protocol::Http, &a.task_id);
        q.push(a.clone());
        q.push(b.clone());
        q.push(a.clone());
        assert_eq!(q.entries.keys().copied().collect::<Vec<_>>(), [2, 3]);
        assert!(
            q.read(0, |key| if key == &a {
                Err(failed("db"))
            } else {
                Ok(None)
            })
            .is_err()
        );
        assert_eq!(q.entries.len(), 2);
        q.consume(1);
        let changes = q.read(1, |_| Ok(None)).unwrap();
        assert_eq!(changes.index, 3);
        assert_eq!(changes.tasks.len(), 2);
        let data = serde_json::to_value(changes).unwrap();
        assert_eq!(data["tasks"][0]["app_id"], "b");
        assert_eq!(data["tasks"][1]["deleted"], true);
        assert!(q.by_task.is_empty() && q.entries.is_empty());
        q.push(a);
        assert_eq!(q.latest, 4);
    }
}
