//! 只发送失效通知，正文和来源由经过鉴权的单项查询读取。各消费者独立推进游标。
use super::{Error, Service, TaskId, decode};
use download_kernel::runtime::TaskStatus;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Duration,
};
use tokio::sync::watch;

const CAPACITY: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadChanges {
    cursor: Option<String>,
}

pub(super) struct Changes {
    wake: watch::Sender<()>,
    driver: watch::Receiver<()>,
    session: u64,
    revision: u64,
    history: VecDeque<(u64, TaskId)>,
    last: HashMap<TaskId, TaskStatus>,
}

impl Changes {
    pub(super) fn new(mut driver: watch::Receiver<()>) -> Result<Self, i32> {
        driver.mark_changed(); // 首次读取建立快照。
        let session = getrandom::u64().map_err(|_| -1)?;
        Ok(Self {
            wake: watch::channel(()).0,
            driver,
            session,
            revision: 0,
            history: VecDeque::new(),
            last: HashMap::new(),
        })
    }

    // 管理、驱动、连接和流量共用合并窗口。纯套接字变化也能唤醒宿主。
    // 没有事件时不启动计时器，不扫描任务。重新连接的宿主先以自己的游标补齐变化。
    pub(super) fn subscribe(&self, mut io: watch::Receiver<()>) -> watch::Receiver<()> {
        let mut driver = self.driver.clone();
        driver.borrow_and_update();
        let mut manager = self.wake.subscribe();
        let (tx, rx) = watch::channel(());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    result=manager.changed() => if result.is_err() {break;},
                    result=driver.changed() => if result.is_err() {break;},
                    result=io.changed() => if result.is_err() {break;},
                    _=tx.closed() => break,
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                manager.borrow_and_update();
                driver.borrow_and_update();
                io.borrow_and_update();
                if tx.send(()).is_err() {
                    break;
                }
            }
        });
        rx
    }

    pub(in crate::api) fn notify(&mut self, id: TaskId) {
        self.record(id);
        self.driver.mark_changed();
        self.wake.send_replace(());
    }

    // 读取游标只更新历史，不再反向唤醒 SSE，避免读请求引发新一轮读取。
    fn record(&mut self, id: TaskId) {
        self.revision += 1;
        if self.history.len() == CAPACITY {
            self.history.pop_front();
        }
        self.history.push_back((self.revision, id));
    }

    // 查询和回执都可能先看到删除，只有先移除旧快照的一方发布通知。
    // 两次读取间新建后立即删除的任务已有添加通知，客户端查询得到空。
    pub(super) fn removed(&mut self, id: TaskId) {
        if self.last.remove(&id).is_some() {
            self.notify(id);
        }
    }

    // 状态从调度器一次性采样。两次读取之间的多个块写入只触发一次详情更新。
    fn reconcile(&mut self, rows: Vec<TaskStatus>, details: &mut HashSet<TaskId>) {
        let mut previous = std::mem::take(&mut self.last);
        let mut current = HashMap::with_capacity(rows.len());
        for mut row in rows {
            // 空闲做种的累计时间随时钟变化，不应导致每轮拉取全部历史任务。
            row.view.task.served = Duration::ZERO;
            if previous.remove(&row.id) != Some(row) {
                details.remove(&row.id);
                self.record(row.id);
            }
            current.insert(row.id, row);
        }
        for id in previous.into_keys() {
            details.remove(&id);
            self.record(id);
        }
        self.last = current;
    }

    fn update(&mut self, rows: Option<Vec<TaskStatus>>, tasks: Option<HashSet<TaskId>>) {
        let mut details = tasks.unwrap_or_else(|| {
            // 消费者长期离线导致详情变更溢出。废弃旧游标，不能只重置本次请求。
            self.history.clear();
            self.revision += 1;
            HashSet::new()
        });
        if let Some(rows) = rows {
            self.reconcile(rows, &mut details);
        }
        for id in details {
            self.record(id);
        }
    }

    fn read(&self, cursor: Option<&str>) -> Value {
        let since = cursor
            .and_then(|s| s.split_once('-'))
            .and_then(|(instance, n)| {
                (instance.parse::<u64>().ok()? == self.session)
                    .then(|| n.parse::<u64>().ok())
                    .flatten()
            })
            .filter(|&n| n <= self.revision && self.revision - n <= self.history.len() as u64);
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        if let Some(n) = since {
            for &(_, id) in self
                .history
                .iter()
                .skip(self.history.len() - (self.revision - n) as usize)
            {
                if seen.insert(id) {
                    ids.push(id);
                }
            }
        }
        json!({"cursor":format!("{}-{}",self.session,self.revision),"reset":since.is_none(),"task_ids":ids})
    }
}

impl Service {
    pub(super) async fn changes(&self, body: &[u8]) -> Result<Value, Error> {
        let request: ReadChanges = decode(body)?;
        // 两个并发观察者不能按相反顺序提交旧、新快照。
        let mut feed = self.changes.lock().await;
        // 仅在驱动或管理状态变化时扫描任务表。单独的连接/正文变化按 ID 更新，
        // 共享套接字流量只随本页返回。成功读完快照才推进进度，失败或请求取消仍可重试。
        let rows = if feed.driver.has_changed().map_err(|_| Error::Closed)? {
            let mut observed = feed.driver.clone();
            observed.borrow_and_update();
            let rows = self.kernel.task_list().await?;
            feed.driver = observed;
            Some(rows)
        } else {
            None
        };
        let (details, traffic) = self.kernel.take_io_changes();
        feed.update(rows, details);
        let mut page = feed.read(request.cursor.as_deref());
        page["bt_traffic"] = super::value(traffic)?;
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn io_without_driver_changes_wakes_and_only_marks_changed_instances() {
        let (_tx, driver) = watch::channel(());
        let mut feed = Changes::new(driver).unwrap();
        feed.driver.borrow_and_update();
        let (io, rx) = watch::channel(());
        let mut events = feed.subscribe(rx);
        let first = feed.read(None);
        let cursor = first["cursor"].as_str();
        io.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), events.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(!feed.driver.has_changed().unwrap());
        feed.update(None, Some(HashSet::new()));
        assert_eq!(feed.read(cursor)["task_ids"], json!([]));
        let id: TaskId = serde_json::from_value(json!([1, 7])).unwrap();
        feed.update(None, Some(HashSet::from([id])));
        let page = feed.read(cursor);
        assert_eq!(page["task_ids"], json!([id]));
        assert_eq!(feed.read(cursor), page);
        let next = page["cursor"].as_str();
        assert_eq!(feed.read(next)["task_ids"], json!([]));
        feed.update(None, None);
        assert_eq!(feed.read(cursor)["reset"], true);
        assert_eq!(feed.read(next)["reset"], true);
        assert!(!events.has_changed().unwrap());
    }

    #[test]
    fn cursors_are_session_scoped_bounded_and_replayable() {
        let mut feed = Changes::new(watch::channel(()).1).unwrap();
        let first = feed.read(None);
        let cursor = first["cursor"].as_str();
        let id: TaskId = serde_json::from_value(json!([1, 42])).unwrap();
        for _ in 0..CAPACITY {
            feed.notify(id);
        }
        let page = feed.read(cursor);
        assert_eq!(page["task_ids"], json!([id]));
        assert_eq!(feed.read(cursor), page);
        feed.notify(id);
        assert_eq!(feed.read(cursor)["reset"], true);
        assert_eq!(feed.read(page["cursor"].as_str())["task_ids"], json!([id]));
        for invalid in [
            String::new(),
            "unknown".to_owned(),
            format!("{}-{}", feed.session, feed.revision + 1),
            format!("{}-1", feed.session ^ 1),
        ] {
            let reset = feed.read(Some(&invalid));
            assert_eq!(reset["reset"], true);
            assert_eq!(reset["task_ids"], json!([]));
        }
        assert_eq!(feed.history.len(), CAPACITY);
    }
}
