//! 只发送失效通知，正文和来源由经过鉴权的单项查询读取。各消费者独立推进游标。
use super::{Error, Service, TaskId, decode};
use download_kernel::runtime::TaskStatus;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

const CAPACITY: usize = 4096;
const MERGE_DELAY: Duration = Duration::from_millis(100);
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);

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

    // 写盘也会触发驱动事件，所以与连接、正文和速率变化一起限频。
    // 首次变化短暂合并，连续变化按固定期限发送，空闲时不启动计时器。
    pub(super) fn subscribe(&self, mut io: watch::Receiver<()>) -> watch::Receiver<()> {
        let mut driver = self.driver.clone();
        driver.borrow_and_update();
        let mut manager = self.wake.subscribe();
        let (tx, rx) = watch::channel(());
        tokio::spawn(async move {
            let mut next_progress = Instant::now();
            loop {
                let event = tokio::select! {
                    result = manager.changed() => result.map(|_| true),
                    result = driver.changed() => result.map(|_| false),
                    result = io.changed() => result.map(|_| false),
                    _ = tx.closed() => break,
                };
                let Ok(command) = event else { break };
                if !command {
                    // 暂停、继续、添加和删除等操作可提前结束等待，一并发布已累积的变化。
                    let deadline = next_progress.max(Instant::now() + MERGE_DELAY);
                    tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => {}
                        result = manager.changed() => if result.is_err() {break;},
                        _ = tx.closed() => break,
                    }
                }
                manager.borrow_and_update();
                driver.borrow_and_update();
                io.borrow_and_update();
                if tx.send(()).is_err() {
                    break;
                }
                next_progress = Instant::now() + PROGRESS_INTERVAL;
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
        // 先取走本批 ID，查询期间新增的 I/O 留给下一次通知。
        let mut observed = feed.driver.clone();
        let full = feed.driver.has_changed().map_err(|_| Error::Closed)?;
        if full {
            observed.borrow_and_update();
        }
        let details = self.kernel.take_io_changes();
        if full || details.as_ref().is_none_or(|ids| !ids.is_empty()) {
            // 查询失败或被取消时，下次读取必须重新采样。
            feed.driver.mark_changed();
            if full || details.is_none() {
                let rows = self.kernel.task_list().await?;
                feed.update(Some(rows), details);
            } else if let Some(ids) = details {
                // 速率归零可能只有 I/O 事件。仅记录 ID 会把旧速率重复发送给宿主。
                for id in ids {
                    match self.kernel.task_status(id).await {
                        Ok(mut row) => {
                            row.view.task.served = Duration::ZERO;
                            feed.last.insert(id, row);
                        }
                        Err(Error::Missing) => {
                            feed.last.remove(&id);
                        }
                        Err(error) => return Err(error),
                    }
                    feed.record(id);
                }
            }
            feed.driver = observed;
        }
        let mut page = feed.read(request.cursor.as_deref());
        if page["reset"] == false {
            // 与游标使用同一次采样。增量只携带公开状态，不读取来源、路径和文件数组。
            let ids: Vec<TaskId> = serde_json::from_value(page["task_ids"].clone())
                .map_err(|_| Error::InvalidStore)?;
            let mut summaries = Vec::with_capacity(ids.len());
            let mut removed = Vec::new();
            let unavailable = self.unavailable.lock().await;
            for id in ids {
                if let Some(row) = feed.last.get(&id) {
                    let mut summary = super::status::summary(*row)?;
                    // 变更事件只推送列表展示和任务控制所需的字段。
                    if let Some(task) = summary["view"]["task"].as_object_mut() {
                        for key in ["served", "shareable", "uploaded", "recoverable"] {
                            task.remove(key);
                        }
                    }
                    if unavailable.contains(&id) {
                        summary["state"] = json!("Failed");
                        summary["failure_kind"] = json!("source");
                    }
                    summaries.push(summary);
                } else {
                    removed.push(id);
                }
            }
            page["summaries"] = Value::Array(summaries);
            page["removed"] = super::value(removed)?;
        }
        drop(feed);
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn next_event(events: &mut watch::Receiver<()>) {
        tokio::time::timeout(Duration::from_secs(2), events.changed())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn writes_and_task_io_share_one_window_and_deliver_the_last_change() {
        let (driver, rx) = watch::channel(());
        let feed = Changes::new(rx).unwrap();
        let (io, rx) = watch::channel(());
        let mut events = feed.subscribe(rx);
        let start = Instant::now();
        driver.send(()).unwrap();
        next_event(&mut events).await;
        // 模拟已发送进度之后的多次写盘，以及断流时最后一次速率归零。
        driver.send(()).unwrap();
        io.send(()).unwrap();
        next_event(&mut events).await;
        assert!(start.elapsed() >= PROGRESS_INTERVAL);
        assert!(!events.has_changed().unwrap());
    }

    #[tokio::test]
    async fn commands_wake_a_pending_progress_notification() {
        let (driver, rx) = watch::channel(());
        let mut feed = Changes::new(rx).unwrap();
        let (io, rx) = watch::channel(());
        let mut events = feed.subscribe(rx);
        let id: TaskId = serde_json::from_value(json!([1, 42])).unwrap();
        feed.notify(id);
        next_event(&mut events).await;
        let first = feed.read(None);
        driver.send(()).unwrap();
        tokio::task::yield_now().await;
        io.send(()).unwrap();
        feed.notify(id);
        tokio::time::timeout(PROGRESS_INTERVAL / 2, events.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(feed.read(first["cursor"].as_str())["task_ids"], json!([id]));
    }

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
        next_event(&mut events).await;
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
