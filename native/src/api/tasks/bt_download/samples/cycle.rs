//! 在真实来源上执行客户端控制操作。对端行为完全由外部节点决定。
use super::*;
use download_kernel::{Snapshot, TaskId, controller::SessionView};

impl Case {
    pub(super) fn source(&self, dir: &Path) -> Result<(BtSource, Option<Magnet>, Option<String>)> {
        let directory = dir.to_path_buf();
        Ok(match &self.input {
            Input::Link(m) => (
                BtSource::PublicMagnet {
                    magnet: m.clone(),
                    directory,
                },
                Some(m.clone()),
                m.trackers().first().map(ToString::to_string),
            ),
            Input::Seed(bytes) => {
                let torrent = Torrent::parse(bytes)?;
                let entries = files(&torrent, None, dir)?;
                let tracker = torrent
                    .trackers()
                    .iter()
                    .flatten()
                    .next()
                    .map(ToString::to_string);
                (BtSource::Torrent { torrent, entries }, None, tracker)
            }
        })
    }
}

pub(super) async fn limit(app: &Runtime, direction: Direction, limit: Limit) -> Result<()> {
    let scope = Scope::Direction(direction);
    let manager = app.management();
    let expected = manager.limit(scope).await?.saved.map(|s| s.revision);
    manager
        .submit(Command::SetLimit {
            scope,
            expected,
            limit,
        })
        .await?
        .wait()
        .await?;
    Ok(())
}

pub(super) async fn rate(app: &Runtime, kib: u64) -> Result<()> {
    limit(
        app,
        Direction::Download,
        Limit::Rate {
            bytes_per_second: (kib * 1024).try_into()?,
            burst: 32768.try_into()?,
        },
    )
    .await
}

pub(super) async fn restore(app: &Runtime, source: BtSource, cfg: Arc<BtConfig>) -> Result<BtTask> {
    let list = app.management().list().await?;
    let [(id, view)] = list.as_slice() else {
        return Err("重开后任务数不一致".into());
    };
    let source = match source {
        BtSource::PublicMagnet { magnet, directory } if view.task.selected_size.is_some() => {
            let bytes = app
                .management()
                .cached_metadata(&magnet)
                .await?
                .ok_or("缺少已绑定元数据")?;
            let torrent = Torrent::parse(&bytes)?;
            let entries = files(&torrent, Some(&magnet), &directory)?;
            BtSource::BoundMagnet {
                magnet,
                directory,
                torrent: Box::new(torrent),
                entries,
            }
        }
        source => source,
    };
    let t = app.restore_bt(*id, source, cfg).await?;
    println!(
        "BT_RESTORE {}",
        json!({"recoverable":view.task.recoverable,"written":view.task.written,"verified":view.task.verified,"bound":view.task.selected_size.is_some()})
    );
    Ok(t)
}

#[derive(Default, serde::Serialize)]
pub(super) struct Peaks {
    connected: usize,
    occupied: usize,
    dialing: usize,
    recent_dials: usize,
    streams: usize,
    draining: usize,
    requests: usize,
    bytes: usize,
    waiting: usize,
}

#[derive(Default)]
pub(super) struct Controls {
    pub(super) peaks: Peaks,
    changed: Option<(Instant, u128)>,
    paused: bool,
}

impl Controls {
    pub(super) fn record(&mut self, s: &SessionView) {
        let p = &mut self.peaks;
        p.connected = p.connected.max(s.network.connected);
        p.occupied = p.occupied.max(s.network.occupied);
        p.dialing = p.dialing.max(s.network.dialing);
        p.recent_dials = p.recent_dials.max(s.network.recent_dials);
        p.streams = p.streams.max(s.network.streams);
        p.draining = p.draining.max(s.network.draining);
        p.requests = p.requests.max(s.windows.requests);
        p.bytes = p.bytes.max(s.windows.bytes);
        p.waiting = p.waiting.max(s.windows.waiting);
    }

    pub(super) async fn advance(
        &mut self,
        app: &Runtime,
        task: &BtTask,
        elapsed: Duration,
        duration: Duration,
        snapshot: &Snapshot,
    ) -> Result<()> {
        if self.paused {
            return Ok(());
        }
        let manager = app.management();
        let Some((at, bytes)) = self.changed else {
            if snapshot.written > 0 || elapsed >= duration / 2 {
                rate(app, 64).await?;
                self.changed = Some((
                    Instant::now(),
                    manager.session().await?.bt_traffic.body.received,
                ));
            }
            return Ok(());
        };
        if at.elapsed() < Duration::from_secs(8) {
            return Ok(());
        }
        let id = task.id();
        let delta = manager.session().await?.bt_traffic.body.received - bytes;
        let rate_ms = at.elapsed().as_millis();
        rate(app, 128).await?;
        let start = Instant::now();
        manager
            .submit(Command::Pause(Target::Task(id)))
            .await?
            .wait()
            .await?;
        let pause_ms = start.elapsed().as_millis();
        // 给在途控制帧和已提交磁盘请求留出收尾时间，再独立观察静默窗口。
        sleep(Duration::from_millis(1200)).await;
        let before = manager.session().await?;
        sleep(Duration::from_secs(2)).await;
        let after = manager.session().await?;
        let paused = manager.snapshot(id).await?.task;
        let extra = after.bt_traffic.body.received - before.bt_traffic.body.received;
        println!(
            "BT_PAUSE {}",
            json!({
                "ms":pause_ms,"rate_ms":rate_ms,"rate_bytes":delta,"extra_body":extra,
                "tracker_sent":after.bt_traffic.tracker_http.sent+after.bt_traffic.tracker_udp.sent-before.bt_traffic.tracker_http.sent-before.bt_traffic.tracker_udp.sent,
                "connected":after.network.connected,"dialing":after.network.dialing,"windows":after.windows,
                "verified":paused.verified,"written":paused.written,"recoverable":paused.recoverable
            })
        );
        assert!(paused.paused);
        assert_eq!(extra, 0);
        assert_eq!(after.windows, Default::default());
        manager
            .submit(Command::Resume(Target::Task(id)))
            .await?
            .wait()
            .await?;
        self.paused = true;
        Ok(())
    }
}

pub(super) async fn finish(app: &Runtime, id: TaskId, phase: Phase) -> Result<()> {
    let manager = app.management();
    // 断网后运行时会撤销通告，先保留本站点计时信息。
    let trackers = app.bt_trackers(id).await?;
    let start = Instant::now();
    app.set_online(false).await?;
    let offline_ms = start.elapsed().as_millis();
    let before = manager.session().await?;
    sleep(Duration::from_secs(1)).await;
    let after = manager.session().await?;
    let snap = manager.snapshot(id).await?.task;
    let failed = trackers
        .iter()
        .filter(|s| s.consecutive_failures > 0 && s.next_at_ms.is_some())
        .count();
    let due = trackers
        .iter()
        .filter(|s| s.successes > 0 && s.next_at_ms.is_some())
        .count();
    println!(
        "BT_OFFLINE {}",
        json!({
            "ms":offline_ms,"occupied":after.network.occupied,"dialing":after.network.dialing,"streams":after.network.streams,
            "traffic_unchanged":before.bt_traffic==after.bt_traffic,"verified":snap.verified,"written":snap.written,"recoverable":snap.recoverable,
            "tracker_backoff":failed,"tracker_next":due
        })
    );
    assert_eq!(before.bt_traffic, after.bt_traffic);
    assert_eq!(after.windows, Default::default());
    if phase == Phase::Reopen {
        manager.submit(Command::Purge(id)).await?.wait().await?;
        assert!(manager.task_ids().await?.is_empty());
        eprintln!("BT_PURGED");
    }
    Ok(())
}
