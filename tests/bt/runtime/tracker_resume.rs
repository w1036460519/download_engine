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
async fn hybrid_magnet_resume_groups_both_swarms_per_url_and_keeps_manual_sites() {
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
        assert_eq!(announces.len(), 2);
        for (announce, swarm) in announces.iter().zip([Swarm::V1, Swarm::V2]) {
            assert_eq!(announce["swarm"], serde_json::to_value(swarm).unwrap());
            assert_eq!(announce["attempted"], false);
            assert_eq!(announce.as_object().unwrap().len(), 5);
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
async fn offline_merge_keeps_both_bound_swarms_when_magnet_only_declared_one() {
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
        task.bind_files(files(&dir, 4)).await.unwrap();
        app.shutdown().await.unwrap();
        let bound = snapshot(&dir, id);
        assert_eq!(
            bound["trackers"][0]["announces"].as_array().unwrap().len(),
            2
        );

        // 重启后不恢复驱动，直接用原始单哈希磁链追加站点。两个站点都应保留双版本。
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
async fn offline_tracker_edits_preserve_peer_history_without_redialing() {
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
    let history = &peer["history"][0];
    assert!(history.get("sources").is_none() && history.get("delivered").is_none());
    assert!(history.get("successes").is_none() && history.get("failures").is_none());
    assert!(history["last_attempt_at_ms"].is_u64());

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
