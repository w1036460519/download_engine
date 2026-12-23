//! 真实交换数据和独占 SQLite 任务库。所有导入均暂停，不创建网络会话。
use super::*;
use crate::{
    EngineHandle,
    bt::Magnet,
    controller::{Config, Outcome, Slots, TaskInput},
    storage::{Commit, Entry},
    transfer::WindowConfig,
};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const V1: &[u8] =
    b"d4:infod6:lengthi4e4:name1:x12:piece lengthi4e6:pieces20:12345678901234567890ee";

// 两片单文件，末片仅一个字节。独立生成合法片层和整个 info 字典的完整哈希。
fn modern(hybrid: bool) -> (Vec<u8>, Hashes) {
    let first = [7u8; 16384];
    let last = [3u8];
    let mut layers = Sha256::digest(first).to_vec();
    layers.extend_from_slice(&Sha256::digest(last));
    let root = Sha256::digest(&layers);
    let mut info = b"d9:file treed1:xd0:d6:lengthi16385e11:pieces root32:".to_vec();
    info.extend_from_slice(&root);
    info.extend_from_slice(b"eee");
    if hybrid {
        info.extend_from_slice(b"6:lengthi16385e");
    }
    info.extend_from_slice(b"12:meta versioni2e4:name1:x12:piece lengthi16384e");
    if hybrid {
        info.extend_from_slice(b"6:pieces40:");
        info.extend_from_slice(&Sha1::digest(first));
        info.extend_from_slice(&Sha1::digest(last));
    }
    info.push(b'e');
    let hashes = Hashes {
        v1: hybrid.then(|| Sha1::digest(&info).into()),
        v2: Some(Sha256::digest(&info).into()),
    };
    let mut bytes = b"d4:info".to_vec();
    bytes.extend(info);
    bytes.extend_from_slice(b"12:piece layersd32:");
    bytes.extend_from_slice(&root);
    bytes.extend_from_slice(b"64:");
    bytes.extend(layers);
    bytes.extend_from_slice(b"ee");
    (bytes, hashes)
}

fn with_sources(bytes: &[u8], tiers: &[&[&str]]) -> Vec<u8> {
    let mut raw = b"d13:announce-listl".to_vec();
    for tier in tiers {
        raw.push(b'l');
        for url in *tier {
            raw.extend_from_slice(format!("{}:{url}", url.len()).as_bytes());
        }
        raw.push(b'e');
    }
    raw.extend_from_slice(b"e7:comment6:secret10:created by4:test");
    raw.extend_from_slice(&bytes[1..bytes.len() - 1]);
    raw.extend_from_slice(b"8:url-list23:https://mirror.test/abce");
    raw
}

fn database_path(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().canonicalize().unwrap().join("catalog.db")
}

fn counts(db: &Database) -> (i64, i64, i64) {
    db.conn
        .query_row(
            "SELECT (SELECT count(*) FROM task_metadata WHERE task IS NULL),
                (SELECT count(*) FROM tasks WHERE request IS NOT NULL), ?1",
            [db.pending.len() as i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

#[test]
fn exchange_preserves_exact_info_and_required_piece_layers_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(&database_path(&dir)).unwrap();
    let legacy = Hashes {
        v1: Some(Sha1::digest(&V1[7..V1.len() - 1]).into()),
        v2: None,
    };
    for (expected, hashes) in [(V1.to_vec(), legacy), modern(false), modern(true)] {
        let raw = with_sources(
            &expected,
            &[&["https://tracker.test/announce?passkey=secret"]],
        );
        assert_eq!(Torrent::preview(&raw).unwrap().trackers().len(), 1);
        db.remember_metadata(raw.into()).unwrap();
        let stored = db.cached_metadata(hashes).unwrap().unwrap();
        assert_eq!(&*stored, expected);
        let parsed = Torrent::parse(&stored).unwrap();
        assert!(parsed.trackers().is_empty());
        assert_eq!(parsed.info_hash_v1(), hashes.v1);
        assert_eq!(parsed.info_hash_v2(), hashes.v2);
        if let Some(mut v2) = hashes.v2 {
            // 前 20 个字节相同不足以命中 v2。
            v2[31] ^= 1;
            assert!(
                db.cached_metadata(Hashes {
                    v1: None,
                    v2: Some(v2)
                })
                .unwrap()
                .is_none()
            );
        }
    }
    assert_eq!(counts(&db), (3, 0, 0));
    let mut malformed = V1[..V1.len() - 1].to_vec();
    malformed.extend_from_slice(b"12:piece layersdee");
    assert_eq!(
        db.remember_metadata(malformed.into()),
        Err(Error::InvalidInput)
    );
    let mut private = V1[..V1.len() - 2].to_vec();
    private.extend_from_slice(b"7:privatei1eee");
    assert_eq!(db.remember_metadata(private.into()), Err(Error::Blocked));
    assert_eq!(counts(&db), (3, 0, 0));
}

#[test]
fn hybrid_lookup_by_either_hash_never_joins_foreign_aliases_or_overwrites_first_exchange() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(&database_path(&dir)).unwrap();
    let (bytes, hybrid) = modern(true);
    let (other, pure) = modern(false);
    db.remember_metadata(bytes.clone().into()).unwrap();
    db.remember_metadata(other.clone().into()).unwrap();
    for key in [
        hybrid,
        Hashes { v2: None, ..hybrid },
        Hashes { v1: None, ..hybrid },
    ] {
        assert_eq!(
            db.cached_metadata(key).unwrap().as_deref(),
            Some(bytes.as_slice())
        );
    }
    let mixed = Hashes {
        v1: hybrid.v1,
        v2: pure.v2,
    };
    assert_eq!(db.cached_metadata(mixed), Err(Error::Conflict));
    for hashes in [
        mixed,
        Hashes { v1: None, ..hybrid },
        Hashes { v2: None, ..hybrid },
    ] {
        let conflict = Exchange {
            hashes,
            bytes: V1.into(),
        };
        assert_eq!(store(&db.conn, &conflict), Err(Error::Conflict));
    }
    // 在存储边界提交相同身份、不同字节，确认命中时不会覆盖首份数据。
    store(
        &db.conn,
        &Exchange {
            hashes: hybrid,
            bytes: V1.into(),
        },
    )
    .unwrap();
    assert_eq!(counts(&db), (2, 0, 0));
    assert_eq!(
        db.cached_metadata(hybrid).unwrap().as_deref(),
        Some(bytes.as_slice())
    );
    assert_eq!(
        db.cached_metadata(pure).unwrap().as_deref(),
        Some(other.as_slice())
    );
}

fn preview(bytes: &[u8], tiers: &[&[&str]]) -> (Torrent, String) {
    let mut torrent = Torrent::preview(&with_sources(bytes, tiers)).unwrap();
    let request = torrent.preview_fingerprint().unwrap().to_owned();
    torrent.confirm_preview(request.clone()).unwrap();
    (torrent, request)
}

fn output(path: PathBuf, length: u64) -> Vec<Entry> {
    vec![Entry::Selected {
        path,
        length,
        share: true,
    }]
}

#[test]
fn failed_import_drops_pending_sources_without_publishing_or_erasing_shared_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = database_path(&dir);
    let mut db = Database::open(&path).unwrap();
    let hashes = Torrent::parse(V1).unwrap().catalog_hashes();
    for existing in [false, true] {
        if existing {
            db.remember_metadata(V1.into()).unwrap();
        }
        let before = counts(&db);
        let mut pending = Vec::new();
        for name in ["a", "b"] {
            let site = format!("https://{name}.test/announce?passkey=secret");
            let (torrent, request) = preview(V1, &[&[&site]]);
            let (key, layout) = torrent
                .creation_layout(output(dir.path().join(name), 4))
                .unwrap();
            let cmd = Command::AddLayout {
                key,
                layout,
                paused: true,
            };
            let id = db
                .accept(
                    &cmd,
                    Some(*torrent.into_import().unwrap()),
                    Some(TaskInput {
                        data: request.as_bytes().to_vec(),
                        policy: None,
                    }),
                )
                .unwrap();
            assert_eq!(db.find_import(&request).unwrap(), None);
            pending.push((id, request));
        }
        assert_eq!(counts(&db), (i64::from(existing), 0, 2));
        while let Some((id, request)) = pending.pop() {
            assert_eq!(db.cached_metadata(hashes).unwrap().is_some(), existing);
            db.finish(Commit {
                id,
                result: Err(Error::Conflict),
                tasks: vec![],
                remove: None,
                settings: None,
                limit: None,
                reused: vec![],
            })
            .unwrap();
            assert_eq!(db.find_import(&request).unwrap(), None);
            if !pending.is_empty() {
                // 其余操作仍须保有原内容，但不允许读取刚失败的 Tracker。
                assert_eq!(counts(&db), (i64::from(existing), 0, 1));
            }
        }
        assert_eq!(counts(&db), before);
        assert!(db.task_inputs(None).unwrap().is_empty());
        assert!(
            !db.conn
                .prepare("SELECT 1 FROM tasks WHERE input IS NOT NULL")
                .unwrap()
                .exists([])
                .unwrap()
        );
        assert_eq!(
            db.cached_metadata(hashes).unwrap().as_deref(),
            existing.then_some(V1)
        );
    }
}

async fn open(path: &Path) -> (EngineHandle, tokio::task::JoinHandle<()>) {
    let config = Config {
        slots: Slots {
            downloads: 1,
            uploads: 1,
        },
        windows: WindowConfig {
            requests: 2,
            task_requests: 1,
            bytes: 65536,
            disk_jobs: 1,
            disk_high: 32768,
            disk_low: 16384,
        },
        queue_capacity: 8.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    EngineHandle::open(config, path).await.unwrap()
}

#[tokio::test]
async fn tracker_tiers_belong_to_each_import_across_restart_and_removal() {
    let dir = tempfile::tempdir().unwrap();
    let path = database_path(&dir);
    let (bytes, hashes) = modern(true);
    let (h, worker) = open(&path).await;
    let a = "https://a.test/announce?passkey=a";
    let b = "https://b.test/announce?passkey=b";
    let c = "udp://c.test:6969/announce";
    let mut tasks = Vec::new();
    let (ab, c, b) = ([a, b], [c], [b]);
    for (name, tiers) in [
        ("one", vec![&ab[..], &c[..]]),
        ("two", vec![&c[..], &b[..]]),
    ] {
        let (torrent, request) = preview(&bytes, &tiers);
        let id = torrent
            .add(&h, output(dir.path().join(name), 16385), true)
            .await
            .unwrap()
            .id();
        tasks.push((id, request, tiers));
    }
    assert_ne!(tasks[0].0, tasks[1].0);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(counts(&db), (1, 2, 0));
    drop(db);
    let (h, worker) = open(&path).await;
    let management = h.management();
    assert!(matches!(
        management
            .restore_import(tasks[0].0, tasks[1].1.clone())
            .await,
        Err(Error::Missing)
    ));
    let magnet = Magnet::parse(&format!(
        "magnet:?xt=urn:btmh:1220{}",
        hex::encode(hashes.v2.unwrap())
    ))
    .unwrap();
    for (i, (id, request, tiers)) in tasks.into_iter().enumerate() {
        assert_eq!(
            management.find_import(request.clone()).await.unwrap(),
            Some(id)
        );
        let restored = management
            .restore_import(id, request.clone())
            .await
            .unwrap();
        let actual: Vec<Vec<_>> = restored
            .trackers()
            .iter()
            .map(|tier| tier.iter().map(url::Url::as_str).collect())
            .collect();
        assert_eq!(actual, tiers);
        let remove = if i == 0 {
            Command::Remove(id)
        } else {
            Command::Purge(id)
        };
        assert_eq!(
            h.submit(remove).await.unwrap().wait().await.unwrap(),
            Outcome::Applied
        );
        assert_eq!(management.find_import(request.clone()).await.unwrap(), None);
        assert!(matches!(
            management.restore_import(id, request).await,
            Err(Error::Missing)
        ));
        assert_eq!(
            management
                .cached_metadata(&magnet)
                .await
                .unwrap()
                .as_deref(),
            Some(bytes.as_slice())
        );
    }
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(counts(&db), (1, 0, 0));
    assert_eq!(
        db.cached_metadata(hashes).unwrap().as_deref(),
        Some(bytes.as_slice())
    );
}

#[tokio::test]
async fn restart_discards_unfinished_add_and_new_add_commits_source_import_and_policy_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = database_path(&dir);
    let file = dir.path().join("out");
    let (torrent, request) = preview(V1, &[]);
    let (key, layout) = torrent.creation_layout(output(file.clone(), 4)).unwrap();
    let command = Command::AddLayout {
        key,
        layout,
        paused: true,
    };
    let mut db = Database::open(&path).unwrap();
    let policy = crate::SharePolicy::Ratio(3.try_into().unwrap());
    let source = b"private-source-data";
    let op = db
        .accept(
            &command,
            Some(*torrent.into_import().unwrap()),
            Some(TaskInput {
                data: source.to_vec(),
                policy: Some(policy),
            }),
        )
        .unwrap();
    // 操作已受理，进程在创建输出、提交任务之前退出。
    assert!(db.task_inputs(None).unwrap().is_empty());
    drop(db);
    let (h, worker) = open(&path).await;
    let manager = h.management();
    assert!(manager.task_inputs().await.unwrap().is_empty());
    assert!(manager.task_ids().await.unwrap().is_empty());
    assert!(!file.exists());
    // 只有显式重试才能创建文件。新编号必须与失效的操作回执区分。
    let (torrent, _) = preview(V1, &[]);
    let id = torrent
        .add_with_input(
            &h,
            output(file.clone(), 4),
            true,
            Some(TaskInput {
                data: source.to_vec(),
                policy: Some(policy),
            }),
        )
        .await
        .unwrap()
        .id();
    assert_eq!(id.0, op.0);
    assert!(id.1 > op.1);
    assert_eq!(manager.task_ids().await.unwrap(), vec![id]);
    assert_eq!(manager.find_import(request).await.unwrap(), Some(id));
    assert_eq!(manager.snapshot(id).await.unwrap().task.policy, policy);
    assert_eq!(
        manager.task_inputs().await.unwrap(),
        vec![(id, source.to_vec())]
    );
    assert_eq!(
        manager.task_input(id).await.unwrap().as_deref(),
        Some(source.as_slice())
    );
    assert_eq!(
        manager.task_input(TaskId(0, id.1)).await,
        Err(Error::Missing)
    );
    assert!(file.is_file());
    h.shutdown().await.unwrap();
    worker.await.unwrap();

    let db = Database::open(&path).unwrap();
    assert!(!db.conn.table_exists(None, "operations").unwrap());
    assert_eq!(counts(&db), (1, 1, 0));
    let stored = Database::bt_torrent(&db.conn, id).unwrap().unwrap();
    assert!(stored.catalog_hashes() == Torrent::parse(V1).unwrap().catalog_hashes());
    drop(db);
    let (h, worker) = open(&path).await;
    let manager = h.management();
    assert_eq!(manager.snapshot(id).await.unwrap().task.policy, policy);
    assert_eq!(manager.task_input(id).await.unwrap(), Some(source.to_vec()));
    manager
        .submit(Command::Purge(id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(manager.task_inputs().await.unwrap().is_empty());
    assert!(!file.exists());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn repeated_add_keeps_first_private_input_after_receipt_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let path = database_path(&dir);
    let (h, worker) = open(&path).await;
    let manager = h.management();
    let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    let mut first = None;
    let policy = crate::SharePolicy::StopOnCompletion;
    for i in 0..12 {
        let input = TaskInput {
            data: vec![i],
            policy: Some(if i == 0 {
                policy
            } else {
                crate::SharePolicy::Unlimited
            }),
        };
        let id = Magnet::parse(uri)
            .unwrap()
            .attach(&h, dir.path(), i == 0, None, Some(input))
            .await
            .unwrap()
            .id();
        assert_eq!(*first.get_or_insert(id), id);
        let task = manager.snapshot(id).await.unwrap().task;
        assert!(task.paused);
        assert_eq!(task.policy, policy);
        assert_eq!(manager.task_inputs().await.unwrap(), vec![(id, vec![0])]);
    }
    let id = first.unwrap();
    manager
        .submit(Command::Remove(id))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(manager.task_inputs().await.unwrap().is_empty());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    let db = Database::open(&path).unwrap();
    assert!(
        !db.conn
            .prepare("SELECT 1 FROM tasks WHERE input IS NOT NULL")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn invalid_input_or_unwritable_source_never_commits_a_partial_add() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(&database_path(&dir)).unwrap();
    let (torrent, _) = preview(V1, &[]);
    let (key, layout) = torrent
        .creation_layout(output(dir.path().join("x"), 4))
        .unwrap();
    let command = Command::AddLayout {
        key: key.clone(),
        layout,
        paused: false,
    };
    for data in [Vec::new(), vec![0; 4 * 1024 * 1024 + 1]] {
        assert_eq!(
            db.accept(&command, None, Some(TaskInput { data, policy: None })),
            Err(Error::InvalidInput)
        );
    }
    db.conn.execute_batch("CREATE TRIGGER deny_input BEFORE UPDATE OF input ON tasks BEGIN SELECT RAISE(ABORT,'disk full'); END;").unwrap();
    let input = TaskInput {
        data: vec![1],
        policy: None,
    };
    let op = db
        .accept(&command, Some(*torrent.into_import().unwrap()), Some(input))
        .unwrap();
    let id = TaskId(op.0, op.1);
    let task = crate::storage::TaskState {
        id,
        key,
        size: 4,
        paused: false,
        priority: 0,
        manual_stop: false,
        policy: crate::SharePolicy::Unlimited,
        uploaded: 0,
        served: std::time::Duration::ZERO,
        completed: false,
        manifest: None,
        stream_end: None,
        http_length: None,
        purging: false,
    };
    assert_eq!(
        db.finish(Commit {
            id: op,
            result: Ok(Outcome::Added(id)),
            tasks: vec![task],
            remove: None,
            settings: None,
            limit: None,
            reused: vec![],
        }),
        Err(Error::Storage)
    );
    assert!(db.recover().unwrap().tasks.is_empty());
    assert_eq!(counts(&db), (0, 0, 0));
}
