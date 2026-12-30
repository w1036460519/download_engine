//! 经应用入口建档、退出和重开，独立检查数据库里的 BT 恢复数据以及对外查询结果。
use super::*;
use download_kernel::TaskId;
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;

pub(super) fn snapshot(dir: &TempDir, id: TaskId) -> Value {
    let db = Connection::open_with_flags(
        dir.path().join("application/db/tasks.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let bytes: Vec<u8> = db
        .query_row(
            "SELECT snapshot FROM task_resume WHERE task=?1",
            [id.sequence()],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn hybrid_magnet_resume_keeps_one_clock_per_url_and_keeps_manual_sites() {
    let dir = tempfile::tempdir().unwrap();
    let original = "https://127.0.0.1/announce?pass=secret";
    let manual = "udp://127.0.0.1:6969/announce";
    let uri = format!(
        "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&tr={original}",
        "ab".repeat(20),
        "cd".repeat(32)
    );
    let source = || BtSource::PublicMagnet {
        magnet: Magnet::parse(&uri).unwrap(),
        directory: dir.path().into(),
    };
    let cfg = Arc::new(settings());
    let app = open(&dir).await;
    let task = app.add_bt(source(), cfg.clone(), true).await.unwrap();
    let id = task.id();
    let update = app
        .update_bt_trackers(
            id,
            vec![original.into(), manual.into(), manual.into()],
            Some(false),
        )
        .await
        .unwrap();
    assert_eq!((update.added, update.duplicated, update.total), (1, 2, 2));
    app.shutdown().await.unwrap();

    let saved = snapshot(&dir, id);
    assert_eq!(saved["announce_after_complete"], false);
    let sites = saved["trackers"].as_array().unwrap();
    assert_eq!(sites.len(), 2);
    for (site, (url, source)) in sites.iter().zip([(original, "magnet"), (manual, "manual")]) {
        assert_eq!(site["url"], url);
        assert_eq!(site["source"], source);
        assert!(site["tier"].is_null());
        let announces = site["announces"].as_array().unwrap();
        assert_eq!(announces.len(), 1);
        for announce in announces {
            assert!(announce.get("swarm").is_none());
            assert_eq!(announce["attempted"], false);
            assert_eq!(announce.as_object().unwrap().len(), 4);
            assert!(announce.get("requests").is_none() && announce.get("traffic").is_none());
        }
    }

    let app = open(&dir).await;
    assert_eq!(
        app.saved_bt_announce_after_complete(id).await.unwrap(),
        Some(false)
    );
    assert!(app.bt_announce_after_complete(id).is_none());
    app.restore_bt(id, source(), cfg).await.unwrap();
    assert_eq!(app.bt_announce_after_complete(id), Some(false));
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn offline_merge_keeps_single_identity_when_magnet_only_declared_one() {
    use crate::encoding::{LEAF, bytes, dict, digest, file, int};
    use download_kernel::runtime::TrackerInput;

    // 先暂停导入混合种子，让磁链通过本地缓存拿到元数据，全程无需网络。
    let info = dict(&[
        (
            b"file tree",
            dict(&[(b"x", file(4, Some(digest(b"data"))))]),
        ),
        (b"length", int(4)),
        (b"meta version", int(2)),
        (b"name", bytes(b"x")),
        (b"piece length", int(LEAF)),
        (b"pieces", bytes(&Sha1::digest(b"data"))),
    ]);
    let raw = dict(&[(b"info", info.clone()), (b"piece layers", dict(&[]))]);
    for xt in [
        format!("btih:{}", hex::encode(Sha1::digest(&info))),
        format!("btmh:1220{}", hex::encode(digest(&info))),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let app = open(&dir).await;
        let cfg = Arc::new(settings());
        let mut torrent = Torrent::preview(&raw).unwrap();
        torrent.confirm_preview(hex::encode(digest(&raw))).unwrap();
        let imported = BtSource::Torrent {
            torrent,
            entries: vec![Entry::Selected {
                path: dir.path().join("import"),
                length: 4,
                share: true,
            }],
        };
        app.add_bt(imported, cfg.clone(), true).await.unwrap();
        let magnet =
            Magnet::parse(&format!("magnet:?xt=urn:{xt}&tr=http://127.0.0.1/one")).unwrap();
        let source = BtSource::PublicMagnet {
            magnet: magnet.clone(),
            directory: dir.path().into(),
        };
        let task = app.add_bt(source, cfg.clone(), true).await.unwrap();
        let id = task.id();
        if xt.starts_with("btmh") {
            assert!(task.metainfo().is_none());
        } else {
            task.bind_files(files(&dir, 4)).await.unwrap();
        }
        app.shutdown().await.unwrap();
        let bound = snapshot(&dir, id);
        assert_eq!(
            bound["trackers"][0]["announces"].as_array().unwrap().len(),
            1
        );
        let app = open(&dir).await;
        app.merge_bt_trackers(
            id,
            TrackerInput::Magnet(&magnet, dir.path()),
            cfg.tracker.clone(),
            vec!["http://127.0.0.1/two".into()],
            None,
        )
        .await
        .unwrap();
        app.shutdown().await.unwrap();
        let saved = snapshot(&dir, id);
        assert_eq!(saved["trackers"][0], bound["trackers"][0]);
        assert_eq!(saved["trackers"].as_array().unwrap().len(), 2);
        assert_eq!(
            saved["trackers"][1]["announces"],
            bound["trackers"][0]["announces"]
        );
    }
}

#[tokio::test]
async fn private_torrent_resume_preserves_tiers_and_rejects_extra_sites() {
    let dir = tempfile::tempdir().unwrap();
    let urls = ["http://127.0.0.1/one", "http://127.0.0.1/two"].map(str::to_owned);
    let source = || BtSource::Torrent {
        torrent: tracker::torrent(&urls, true),
        entries: files(&dir, 4),
    };
    let cfg = Arc::new(settings());
    let app = open(&dir).await;
    let id = app.add_bt(source(), cfg.clone(), true).await.unwrap().id();
    app.shutdown().await.unwrap();

    let saved = snapshot(&dir, id);
    let sites = saved["trackers"].as_array().unwrap();
    assert_eq!(sites.len(), 2);
    for (i, site) in sites.iter().enumerate() {
        assert_eq!(site["url"], urls[i]);
        assert_eq!(site["source"], "torrent");
        assert_eq!(site["tier"], i + 1);
        assert_eq!(site["announces"].as_array().unwrap().len(), 1);
    }

    let app = open(&dir).await;
    app.restore_bt(id, source(), cfg).await.unwrap();
    let result = app
        .update_bt_trackers(id, vec!["http://127.0.0.1/other".into()], None)
        .await;
    assert!(matches!(result, Err(Error::Blocked)));
    app.shutdown().await.unwrap();
    assert_eq!(snapshot(&dir, id)["trackers"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn offline_tracker_edits_preserve_peer_addresses_without_redialing() {
    use download_kernel::runtime::TrackerInput;
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let (site, remote) = (server().await, server().await);
    let cfg = Arc::new(settings());
    let (task, uri, _) = pending_magnet(&app, &dir, &site, &remote, cfg.clone()).await;
    let id = task.id();
    let (closed, ()) = tokio::join!(app.shutdown(), stopped(&site));
    closed.unwrap();
    let saved = snapshot(&dir, id);
    let peer = &saved["peers"][0];
    assert_eq!(peer["endpoint"], remote.local_addr().unwrap().to_string());
    assert!(peer.get("history").is_none());

    // 无驱动时的两个编辑都应保留，不能用各自读到的旧快照覆盖另一项。
    let app = open(&dir).await;
    let magnet = Magnet::parse(&uri).unwrap();
    let edit = |site: &str| {
        app.merge_bt_trackers(
            id,
            TrackerInput::Magnet(&magnet, dir.path()),
            cfg.tracker.clone(),
            vec![site.to_owned()],
            None,
        )
    };
    let (a, b) = tokio::join!(edit("http://127.0.0.1/a"), edit("http://127.0.0.1/b"));
    a.unwrap();
    b.unwrap();
    app.shutdown().await.unwrap();
    let edited = snapshot(&dir, id);
    assert_eq!(edited["peers"], saved["peers"]);
    assert_eq!(edited["trackers"].as_array().unwrap().len(), 3);

    // 授权只在新一轮发现时产生，缓存地址本身不允许建立连接。
    let app = open(&dir).await;
    let task = app
        .restore_bt(
            id,
            BtSource::PublicMagnet {
                magnet,
                directory: dir.path().into(),
            },
            cfg,
        )
        .await
        .unwrap();
    task.bind_files(files(&dir, 4)).await.unwrap();
    reply(&site, &response(&[])).await;
    quiet(&remote).await;
    let (closed, ()) = tokio::join!(app.shutdown(), stopped(&site));
    closed.unwrap();
}

#[tokio::test]
async fn scoped_resume_schedules_saved_peer_before_tracker_response() {
    let dir = tempfile::tempdir().unwrap();
    let (site, remote) = (server().await, server().await);
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();
    let cfg = Arc::new(settings());
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let mut task = app
        .add_bt(source(&dir, &site, false), cfg.clone(), false)
        .await
        .unwrap();
    let id = task.id();
    announce(&site, &remote).await;
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, BtState::Paused).await;
    drop(s);
    command(&app, Command::Resume(Target::Task(id))).await;
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    assert!(reply(&site, &response(&[])).await.contains("event=started"));
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, BtState::Paused).await;
    app.shutdown().await.unwrap();
    drop(s);
    let saved = snapshot(&dir, id);
    assert_eq!(saved["peers"].as_array().unwrap().len(), 1);
    assert_eq!(saved["trackers"].as_array().unwrap().len(), 1);
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let mut task = app
        .restore_bt(id, source(&dir, &site, false), cfg)
        .await
        .unwrap();
    wait(&mut task, BtState::Paused).await;
    quiet(&remote).await;
    quiet(&site).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    let mut s = socket(&remote, hash).await;
    assert_eq!(read(&mut s).await, [5, 0]);
    announce(&site, &remote).await;
    quiet(&remote).await;
    command(&app, Command::Remove(id)).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_resume_merges_previous_tracker_and_rechecks_peer_policy() {
    let dir = tempfile::tempdir().unwrap();
    let (site, new_site, remote) = (server().await, server().await, server().await);
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(settings()), false)
        .await
        .unwrap();
    let id = task.id();
    announce(&site, &remote).await;
    let _s = socket(
        &remote,
        tracker::torrent(&[endpoint(&site)], false).info_hash(),
    )
    .await;
    command(&app, Command::Pause(Target::Task(id))).await;
    wait(&mut task, BtState::Paused).await;
    app.shutdown().await.unwrap();
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let mut policy = tracker::settings();
    policy.peer = Arc::new(|_| false);
    let cfg = Arc::new(BtConfig {
        tracker: Some(Client::new(policy).unwrap()),
        ..settings()
    });
    let mut task = app
        .restore_bt(id, source(&dir, &new_site, false), cfg)
        .await
        .unwrap();
    wait(&mut task, BtState::Paused).await;
    command(&app, Command::Resume(Target::Task(id))).await;
    let empty = response(&[]);
    let (a, b) = tokio::join!(reply(&site, &empty), reply(&new_site, &empty));
    assert!(a.contains("event=started") && b.contains("event=started"));
    quiet(&remote).await;
    command(&app, Command::Remove(id)).await;
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_resume_schedules_peer_while_metadata_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let (site, remote) = (server().await, server().await);
    let app = Runtime::open_task_scoped(runtime_config(common::limits()), dir.path())
        .await
        .unwrap();
    let hash = [0x37; 20];
    let uri = format!(
        "magnet:?xt=urn:btih:{}&tr=http://{}/announce",
        hex::encode(hash),
        site.local_addr().unwrap()
    );
    let mut task = app
        .add_bt(
            BtSource::PublicMagnet {
                magnet: Magnet::parse(&uri).unwrap(),
                directory: dir.path().into(),
            },
            Arc::new(settings()),
            false,
        )
        .await
        .unwrap();
    let id = task.id();
    announce(&site, &remote).await;
    for attempt in 0..2 {
        let (mut s, _) = timeout(TIME, remote.accept()).await.unwrap().unwrap();
        let mut hello = [0; 68];
        s.read_exact(&mut hello).await.unwrap();
        assert_eq!(&hello[28..48], &hash);
        if attempt == 0 {
            command(&app, Command::Pause(Target::Task(id))).await;
            wait(&mut task, BtState::Paused).await;
            command(&app, Command::Resume(Target::Task(id))).await;
        }
    }
    command(&app, Command::Remove(id)).await;
    app.shutdown().await.unwrap();
}
