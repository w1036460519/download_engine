//! 使用临时数据库验证五表建库、旧库迁移、级联清理和未知数据库拒绝。
mod claims;
use super::*;
use crate::{Direction, Limit, Protocol, SharePolicy, TaskKey};
use std::fs;

fn has(conn: &Connection, sql: &str) -> bool {
    conn.prepare(sql).unwrap().exists([]).unwrap()
}

fn tables(conn: &Connection) -> Vec<String> {
    conn.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name")
        .unwrap().query_map([], |r|r.get(0)).unwrap().collect::<Result<_,_>>().unwrap()
}

const EXPECTED: [&str; 5] = [
    "config",
    "task_files",
    "task_metadata",
    "task_resume",
    "tasks",
];

#[test]
fn new_database_keeps_its_namespace_and_enforces_foreign_keys_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.join("current.db");
    let db = Database::open(&path).unwrap();
    let namespace = db.namespace;
    assert!(namespace > 0);
    assert_eq!(db.parts_root, root.join(".parts"));
    assert_eq!(
        db.check_new_output(&root.join(".parts/internals")),
        Err(Error::Blocked)
    );
    assert_eq!(
        db.conn
            .query_row("PRAGMA application_id", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        APPLICATION_ID
    );
    assert_eq!(
        db.conn
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        VERSION
    );
    assert_eq!(tables(&db.conn), EXPECTED);
    db.conn.execute_batch(
        "INSERT INTO task_metadata(id,info_hash,exchange,fingerprint) VALUES(1,zeroblob(20),x'03','bt');
         INSERT INTO tasks(id,state) VALUES(1,x'01');
         INSERT INTO tasks(id,state,input,request,metadata_id,trackers,root,paths)
           VALUES(2,x'02',x'07','request',1,x'04','/root',x'05');
         INSERT INTO task_metadata(task,hashes) VALUES(1,zeroblob(32));
         INSERT INTO task_files VALUES(1,0,'/source',zeroblob(8),NULL,1);
         INSERT INTO task_files VALUES(2,0,NULL,zeroblob(8),zeroblob(8),0);
         INSERT INTO config(key,value,task,revision) VALUES('kernel/limit/abc',x'02',1,2);
         INSERT INTO task_resume(task,progress,metrics) VALUES(2,x'01',x'02');",
    ).unwrap();
    drop(db);
    let mut db = Database::open(&path).unwrap();
    assert_eq!(db.namespace, namespace);
    let id = TaskId(namespace, 2);
    assert_eq!(db.task_resume(id, None).unwrap(), None);
    db.task_resume(id, Some(vec![3])).unwrap();
    let conn = &db.conn;
    assert!(has(
        conn,
        "SELECT 1 FROM task_resume WHERE snapshot=x'03' AND progress=x'01' AND metrics=x'02'"
    ));
    assert!(!has(conn, "PRAGMA foreign_key_check"));
    assert!(
        conn.execute("INSERT INTO task_resume(task) VALUES(3)", [])
            .is_err()
    );
    assert!(
        conn.execute(
            "INSERT INTO task_files VALUES(2,1,'/source',zeroblob(8),NULL,1)",
            []
        )
        .is_err()
    );
    conn.execute("DELETE FROM tasks", []).unwrap();
    for table in ["task_files", "task_resume"] {
        assert!(!has(conn, &format!("SELECT 1 FROM {table}")));
    }
    assert!(!has(conn, "SELECT 1 FROM config WHERE task IS NOT NULL"));
    assert!(!has(
        conn,
        "SELECT 1 FROM task_metadata WHERE task IS NOT NULL"
    ));
    assert!(has(conn, "SELECT 1 FROM task_metadata WHERE id=1"));
}

#[test]
fn application_config_is_independent_from_internal_settings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("app.db");
    let db = Database::open(&path).unwrap();
    let namespace = db.namespace;
    assert_eq!(db.get_config(""), Err(Error::InvalidInput));
    assert_eq!(db.set_config("", None), Err(Error::InvalidInput));
    assert_eq!(db.get_config("kernel/namespace").unwrap(), None);
    db.set_config("kernel/namespace", Some(vec![0, 255]))
        .unwrap();
    db.set_config("kernel/settings", Some(vec![])).unwrap();
    drop(db);
    let mut db = Database::open(&path).unwrap();
    assert_eq!(db.namespace, namespace);
    assert!(!db.recover().unwrap().settings.paused);
    assert_eq!(
        db.get_config("kernel/namespace").unwrap(),
        Some(vec![0, 255])
    );
    assert_eq!(db.get_config("kernel/settings").unwrap(), Some(vec![]));
    db.set_config("kernel/namespace", Some(vec![1])).unwrap();
    assert_eq!(db.get_config("kernel/namespace").unwrap(), Some(vec![1]));
    db.set_config("kernel/namespace", None).unwrap();
    assert_eq!(db.get_config("kernel/namespace").unwrap(), None);
}

fn legacy(path: &Path, version: i32) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(include_str!("tests/v7.sql")).unwrap();
    if version == 8 {
        conn.execute("ALTER TABLE tracker_resume RENAME TO task_resume", [])
            .unwrap();
    }
    conn.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    conn.pragma_update(None, "user_version", version).unwrap();
    conn.execute(
        "INSERT INTO kernel(singleton,namespace,settings) VALUES(1,111,?1)",
        [encode(&Settings::default()).unwrap()],
    )
    .unwrap();
    conn
}

#[test]
fn upgrade_preserves_sources_snapshots_and_limits_without_replaying_inflight_commands() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let id = TaskId(111, 1);
    let scope = Scope::Task(id, Direction::Download);
    let task: TaskState = TaskState {
        id,
        key: TaskKey {
            protocol: Protocol::Bt,
            fingerprint: "magnet".into(),
            destination: "out".into(),
        },
        size: 0,
        paused: true,
        priority: 0,
        manual_stop: false,
        policy: SharePolicy::Unlimited,
        uploaded: 0,
        served: Duration::ZERO,
        completed: false,
        completed_at_ms: None,
        manifest: None,
        stream_end: None,
        http_length: None,
        purging: false,
    };
    for (version, application) in [(7, false), (7, true), (8, false), (8, true)] {
        let path = root.join(format!("v{version}-{application}.db"));
        let conn = legacy(&path, version);
        conn.execute("INSERT INTO tasks VALUES(1,?1)", [encode(&task).unwrap()])
            .unwrap();
        let resume = if version == 7 {
            "tracker_resume"
        } else {
            "task_resume"
        };
        conn.execute(&format!("INSERT INTO {resume} VALUES(1,x'01')"), [])
            .unwrap();
        conn.execute(
            "INSERT INTO body_limits VALUES(?1,1,3,?2)",
            params![encode(&scope).unwrap(), encode(&Limit::Blocked).unwrap()],
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO operations(id,command) VALUES(12,x'ff');
             INSERT INTO staged_layouts VALUES(12,x'01');
             INSERT INTO task_inputs(task,input) VALUES(1,x'02');
             INSERT INTO task_inputs(operation,input) VALUES(12,x'03');",
        )
        .unwrap();
        drop(conn);

        let mut db = Database::open_at(&path, application).unwrap();
        assert_eq!(
            db.parts_root,
            if application {
                root.parent().unwrap()
            } else {
                &root
            }
            .join(".parts")
        );
        assert_eq!(db.namespace, id.0);
        assert_eq!(tables(&db.conn), EXPECTED);
        assert_eq!(db.task_resume(id, None).unwrap(), Some(vec![1]));
        assert_eq!(db.task_inputs(None).unwrap(), vec![(id, vec![2])]);
        let recovery = db.recover().unwrap();
        assert_eq!(recovery.tasks.len(), 1);
        assert_eq!(recovery.limits.len(), 1);
        assert_eq!(recovery.limits[0].0, scope);
        assert_eq!(recovery.limits[0].1.limit, Limit::Blocked);
        assert_eq!(recovery.limits[0].1.revision, OperationId(111, 3));
        assert!(db.allocate_id().unwrap().1 > 12);
        db.task_resume(id, Some(vec![4])).unwrap();
        drop(db);
        let mut db = Database::open_at(&path, application).unwrap();
        assert_eq!(db.task_resume(id, None).unwrap(), Some(vec![4]));
        db.conn.execute("DELETE FROM tasks WHERE id=1", []).unwrap();
        assert!(db.recover().unwrap().limits.is_empty());
    }
}

#[test]
fn incompatible_v7_resume_table_is_rejected_before_any_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("invalid-v7.db");
    let conn = legacy(&path, 7);
    conn.execute_batch(
        "DROP TABLE tracker_resume;
         CREATE TABLE tracker_resume (task INTEGER PRIMARY KEY, snapshot BLOB NOT NULL) STRICT;",
    )
    .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert_eq!(Database::open(&path).err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn broken_legacy_task_rolls_back_schema_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("invalid-task.db");
    let conn = legacy(&path, 8);
    conn.execute("INSERT INTO tasks VALUES(1,x'00')", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert_eq!(Database::open(&path).err(), Some(Error::InvalidStore));
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test]
fn unsupported_or_foreign_store_is_rejected_without_changing_any_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    for (app, version) in (0..=VERSION + 1)
        .filter(|&version| version != VERSION)
        .map(|version| (APPLICATION_ID, version))
        .chain([(0, 0), (0, VERSION), (APPLICATION_ID + 1, VERSION)])
    {
        let path = root.join(format!("{app}-{version}.db"));
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "application_id", app).unwrap();
        conn.pragma_update(None, "user_version", version).unwrap();
        conn.execute_batch(
            "CREATE TABLE sentinel(data BLOB); INSERT INTO sentinel VALUES(x'1234');",
        )
        .unwrap();
        drop(conn);
        let before = fs::read(&path).unwrap();
        assert_eq!(Database::open(&path).err(), Some(Error::InvalidStore));
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}

fn partial_torrent(root: &Path, id: TaskId) -> (Vec<u8>, TaskState, crate::storage::Unit) {
    use crate::storage::{Entry, Manifest, Unit};
    use sha1::{Digest, Sha1};
    let file = root.join("x");
    let mut bytes = b"d4:infod6:lengthi8e4:name1:x12:piece lengthi4e6:pieces40:".to_vec();
    bytes.extend_from_slice(&Sha1::digest(b"abcd"));
    bytes.extend_from_slice(&Sha1::digest(b"efgh"));
    bytes.extend_from_slice(b"ee");
    let torrent = crate::bt::Torrent::parse(&bytes).unwrap();
    let (key, layout) = torrent
        .creation_layout(vec![Entry::Selected {
            path: file.clone(),
            length: 8,
            share: true,
        }])
        .unwrap();
    let mut manifest =
        Manifest::create(layout, Protocol::Bt, id, &root.join(".parts"), None, |_| {
            Ok(())
        })
        .unwrap();
    manifest.revision = Some(OperationId(id.0, id.1));
    fs::write(&file, b"abcd").unwrap();
    let state = TaskState {
        id,
        key,
        size: 8,
        paused: true,
        priority: 0,
        manual_stop: false,
        policy: SharePolicy::Unlimited,
        uploaded: 0,
        served: Duration::ZERO,
        completed: false,
        completed_at_ms: None,
        manifest: Some(manifest),
        stream_end: None,
        http_length: None,
        purging: false,
    };
    let first = Unit {
        range: 0..4,
        evidence: torrent.evidence(0).unwrap(),
    };
    (bytes, state, first)
}

#[test]
fn completed_unlimited_tasks_do_not_restore_managed_tasks_or_sampling_history() {
    use crate::controller::{SpeedSample, TaskMetrics};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let app = root.join("application");
    fs::create_dir(&app).unwrap();
    let mut db = Database::open_at(&app.join("idle.db"), true).unwrap();
    let id = TaskId(db.namespace, 1);
    let (_, mut state, _) = partial_torrent(&root, id);
    state.completed = true;
    state.paused = false;
    state.policy = SharePolicy::Unlimited;
    db.save(&[state]).unwrap();
    db.save_metrics(&[(
        id,
        TaskMetrics {
            speed_history: vec![SpeedSample::default()],
        },
    )])
    .unwrap();
    let recovered = db.recover().unwrap();
    assert!(recovered.tasks.is_empty() && recovered.metrics.is_empty());
    let (task, key, summary) = recovered.archived.into_iter().next().unwrap();
    assert_eq!(task, id);
    assert_eq!(summary.view.task.share, crate::Share::Stopped);
    assert!(!summary.view.task.manual_stop);
    assert_eq!(summary.view.task.policy, SharePolicy::Unlimited);
    let mut engine = crate::Engine::default();
    engine.index_completed(id, key, summary).unwrap();
    for _ in 0..2 {
        assert_eq!(engine.list_ids(), vec![id]);
        assert_eq!(
            db.completed_files(id, summary).unwrap().verified_bytes,
            vec![Some(8)]
        );
        assert_eq!(db.stored_metrics(id).unwrap().speed_history.len(), 1);
        assert!(engine.ids().is_empty());
        assert!(engine.current_disk(id).is_none());
    }
}

#[test]
fn startup_restores_speed_history_without_replacing_newer_piece_progress() {
    use crate::controller::{SpeedSample, TaskMetrics};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.join("metrics.db");
    let mut db = Database::open(&path).unwrap();
    let id = TaskId(db.namespace, 1);
    let (bytes, task, first) = partial_torrent(&root, id);
    db.remember_metadata(bytes.into()).unwrap();
    db.save(&[task]).unwrap();
    db.task_resume(id, Some(vec![0x19])).unwrap();
    let bitmap = progress::encode_progress(&db.conn, id, vec![first]).unwrap();
    progress::save(&db.conn, id, &bitmap).unwrap();
    assert!(db.recover().unwrap().metrics.is_empty());

    // 上次采样时还没有提交第一片，恢复应采用已经写入的位图。
    let stats = TaskMetrics {
        speed_history: vec![SpeedSample {
            at_ms: 500,
            download: 18,
        }],
    };
    db.save_metrics(&[(id, stats)]).unwrap();
    drop(db);

    let mut db = Database::open(&path).unwrap();
    let recovered = db.recover().unwrap();
    assert_eq!(db.task_resume(id, None).unwrap(), Some(vec![0x19]));
    assert_eq!(
        recovered.tasks[0].ranges.as_slice(),
        std::slice::from_ref(&(0..4))
    );
    assert_eq!(recovered.metrics.len(), 1);
    let metrics = &recovered.metrics[&id];
    assert_eq!(metrics.speed_history[0].download, 18);
}

#[test]
fn old_torrent_keeps_validated_pieces_and_its_own_tracker_data() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.join("torrent.db");
    let conn = legacy(&path, 8);
    let id = TaskId(111, 1);
    let (bytes, state, first) = partial_torrent(&root, id);
    let torrent = crate::bt::Torrent::parse(&bytes).unwrap();
    let file = root.join("x");
    conn.execute("INSERT INTO tasks VALUES(1,?1)", [encode(&state).unwrap()])
        .unwrap();
    conn.execute("INSERT INTO files VALUES(1,?1)", [file.to_str().unwrap()])
        .unwrap();
    conn.execute(
        "INSERT INTO bt_metadata(id,committed,v1,exchange) VALUES(17,1,?1,?2)",
        params![torrent.identity().sha1(), bytes],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO bt_inputs VALUES(1,'source',17,x'37');
         INSERT INTO task_resume VALUES(1,x'19');
         INSERT INTO operations(id,command) VALUES(3,x'ff');
         INSERT INTO bt_metadata(id,committed,v1,exchange) VALUES(18,0,zeroblob(20),x'02');
         INSERT INTO staged_bt_inputs VALUES(3,'abandoned',18,x'33');",
    )
    .unwrap();
    let mut proof = serde_json::to_value(&first).unwrap();
    proof["sha256"] = serde_json::json!(vec![0u8; 32]);
    conn.execute(
        "INSERT INTO units VALUES(1,zeroblob(8),?1)",
        [encode(&proof).unwrap()],
    )
    .unwrap();
    drop(conn);

    let mut db = Database::open(&path).unwrap();
    assert_eq!(db.units(id).unwrap(), vec![first]);
    assert_eq!(db.task_resume(id, None).unwrap(), Some(vec![0x19]));
    assert!(has(
        &db.conn,
        "SELECT 1 FROM task_resume WHERE task=1 AND length(progress)=6"
    ));
    let (exchange, trackers) = db.restore_import(id, "source").unwrap();
    assert_eq!(&*exchange.bytes, bytes);
    assert_eq!(trackers, vec![0x37]);
    assert!(!has(&db.conn, "SELECT 1 FROM task_metadata WHERE id=18"));
    let recovered = db.recover().unwrap();
    assert_eq!(
        recovered.tasks[0].ranges.as_slice(),
        std::slice::from_ref(&(0..4))
    );
}

#[test]
fn file_indices_skip_padding_and_keep_unselected_files_without_a_path() {
    use crate::storage::{Entry, Layout, Manifest};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let db = Database::open(&root.join("files.db")).unwrap();
    let id = TaskId(db.namespace, 1);
    let layout = Layout::Torrent {
        piece_length: 4,
        entries: vec![
            Entry::Selected {
                path: root.join("one"),
                length: 3,
                share: true,
            },
            Entry::Padding(1),
            Entry::Skip(6),
        ],
    };
    let manifest =
        Manifest::create(layout, Protocol::Bt, id, &db.parts_root, None, |_| Ok(())).unwrap();
    db.conn
        .execute("INSERT INTO tasks(id,state) VALUES(1,x'00')", [])
        .unwrap();
    Database::save_files(&db.conn, id, &manifest).unwrap();
    db.validate_claims(id, &manifest).unwrap();
    assert!(has(
        &db.conn,
        "SELECT 1 FROM task_files WHERE file_index=0 AND selected=1 AND path IS NOT NULL AND offset=zeroblob(8) AND size=x'0000000000000003'"
    ));
    assert!(has(
        &db.conn,
        "SELECT 1 FROM task_files WHERE file_index=1 AND selected=0 AND path IS NULL AND offset=x'0000000000000004' AND size=x'0000000000000006'"
    ));
    assert!(!has(
        &db.conn,
        "SELECT 1 FROM task_files WHERE file_index>1"
    ));
    db.conn
        .execute("UPDATE task_files SET path='/other' WHERE file_index=0", [])
        .unwrap();
    assert_eq!(db.validate_claims(id, &manifest), Err(Error::InvalidStore));
}

#[test]
fn reused_pieces_commit_with_the_import_or_magnet_binding() {
    use crate::controller::Command;

    for bind in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let mut db = Database::open(&root.join("add.db")).unwrap();
        let id = TaskId(db.namespace, 1);
        let (bytes, mut task, first) = partial_torrent(&root, id);
        let op = if bind {
            // 磁链先入库，绑定时沿用任务号，快照保持不变。
            let initial = db.allocate_id().unwrap();
            let mut manifest = task.manifest.take().unwrap();
            manifest.bt_binding = Some(task.key.fingerprint.clone());
            task.key.fingerprint = "magnet".into();
            db.save(std::slice::from_ref(&task)).unwrap();
            db.task_resume(id, Some(vec![0x01])).unwrap();
            db.remember_metadata(bytes.into()).unwrap();
            let op = db.allocate_id().unwrap();
            assert_ne!(initial, op);
            manifest.revision = Some(op);
            task.manifest = Some(manifest);
            op
        } else {
            let mut torrent = crate::bt::Torrent::preview(&bytes).unwrap();
            torrent
                .confirm_preview(torrent.preview_fingerprint().unwrap().to_owned())
                .unwrap();
            let command = Command::AddLayout {
                key: task.key.clone(),
                layout: task.manifest.as_ref().unwrap().layout.clone(),
                paused: true,
            };
            db.accept(&command, Some(*torrent.into_import().unwrap()), None)
                .unwrap()
        };
        db.finish(Commit {
            id: op,
            result: Ok(Outcome::Added(id)),
            tasks: vec![task],
            reused: vec![first.clone()],
            remove: None,
            settings: None,
            limit: None,
        })
        .unwrap();
        assert_eq!(db.units(id).unwrap(), vec![first]);
        assert!(has(
            &db.conn,
            "SELECT 1 FROM task_resume WHERE task=1 AND length(progress)=6"
        ));
        assert_eq!(db.task_resume(id, None).unwrap(), bind.then(|| vec![1]));
    }
}

#[test]
fn compact_progress_rejects_wrong_evidence_and_unused_tail_bits() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mut db = Database::open(&root.join("progress.db")).unwrap();
    let id = TaskId(db.namespace, 1);
    let (bytes, task, first) = partial_torrent(&root, id);
    db.remember_metadata(bytes.into()).unwrap();
    db.save(&[task]).unwrap();
    // 第一片的摘要不能被移到第二片，也不能用于不完整的区间。
    for range in [4..8, 0..3, 1..4] {
        let mut wrong = first.clone();
        wrong.range = range;
        assert_eq!(
            progress::encode_progress(&db.conn, id, vec![wrong]),
            Err(Error::InvalidStore)
        );
    }
    let mut raw = progress::encode_progress(&db.conn, id, vec![first.clone()]).unwrap();
    assert_eq!(raw, [b'B', 0, 0, 0, 4, 0x80]);
    raw[5] |= 1;
    progress::save(&db.conn, id, &raw).unwrap();
    let mut iter = db.restored_units(id, None).unwrap();
    assert_eq!(iter.next(), Some(Ok(first)));
    assert_eq!(iter.next(), Some(Err(Error::InvalidStore)));
    assert_eq!(iter.next(), None);
}

#[test]
fn upgrade_single_identity_backfills_pending_and_preserves_links() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("identity.db");
    let db = Database::open(&path).unwrap();
    let conn = &db.conn;
    conn.execute_batch("PRAGMA foreign_keys=OFF;
        DROP TABLE task_metadata;
        DROP TABLE tasks;
        CREATE TABLE tasks(id INTEGER PRIMARY KEY,state BLOB NOT NULL,input BLOB,request TEXT UNIQUE,metadata_id INTEGER REFERENCES task_metadata(id),trackers BLOB,root TEXT UNIQUE,paths BLOB) STRICT;
        CREATE TABLE task_metadata(id INTEGER PRIMARY KEY,task INTEGER UNIQUE REFERENCES tasks(id) ON DELETE CASCADE,fingerprint TEXT UNIQUE,v1 BLOB UNIQUE,v2 BLOB UNIQUE,exchange BLOB,hashes BLOB) STRICT;
        PRAGMA user_version=9;
        PRAGMA foreign_keys=ON;").unwrap();
    let short = [1u8; 20];
    let full = [2u8; 32];
    let key = format!("bt-hybrid:{}", "02".repeat(32));
    conn.execute(
        "INSERT INTO task_metadata(id,fingerprint,v1,v2,exchange) VALUES(1,?1,?2,?3,x'01')",
        params![key, short, full],
    )
    .unwrap();
    conn.execute("INSERT INTO tasks(id,state,input,metadata_id,request,trackers) VALUES(1,x'01',x'02',1,'preview',x'04')",[]).unwrap();
    let input = serde_json::json!({"source":{"kind":"public_magnet","uri":format!("magnet:?xt=urn:btmh:1220{}",hex::encode(full))}});
    conn.execute(
        "INSERT INTO tasks(id,state,input) VALUES(2,x'01',?1)",
        [encode(&input).unwrap()],
    )
    .unwrap();
    drop(db);
    let db = Database::open(&path).unwrap();
    assert_eq!(
        db.find_bt_hash(crate::bt::InfoHash::Sha1(short))
            .unwrap()
            .unwrap()
            .1,
        1
    );
    assert_eq!(
        db.find_bt_hash(crate::bt::InfoHash::Sha256(full))
            .unwrap()
            .unwrap()
            .1,
        2
    );
    assert!(has(
        &db.conn,
        "SELECT 1 FROM tasks WHERE id=1 AND metadata_id=1 AND request='preview'"
    ));
    assert!(!has(&db.conn, "PRAGMA foreign_key_check"));
}

#[test]
fn legacy_completion_time_survives_missing_history() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.join("tasks.db");
    let mut db = Database::open_at(&path, true).unwrap();
    let id = TaskId(db.namespace, 1);
    let (_, mut state, _) = partial_torrent(&root, id);
    state.completed = true;
    db.save(&[state]).unwrap();
    db.conn
        .execute(
            "INSERT OR REPLACE INTO task_resume(task,metrics) VALUES(?1,?2)",
            params![
                id.1,
                br#"{"completed_at_ms":12345,"total_download":8}"#.as_slice()
            ],
        )
        .unwrap();
    db.conn.pragma_update(None, "user_version", 10).unwrap();
    drop(db);
    let mut db = Database::open_at(&path, true).unwrap();
    db.conn
        .execute("UPDATE task_resume SET metrics=x'ff'", [])
        .unwrap();
    assert!(db.stored_metrics(id).unwrap().speed_history.is_empty());
    assert_eq!(
        db.recover().unwrap().archived[0]
            .2
            .view
            .task
            .completed_at_ms,
        Some(12345)
    );
}

#[cfg(unix)]
#[test]
fn sandbox_rebind_precedes_recovery_and_preserves_paused_bt_progress() {
    let dir = tempfile::tempdir().unwrap();
    let docs = dir.path().canonicalize().unwrap();
    let root = docs.join("download");
    fs::create_dir(&root).unwrap();
    let old = "/private/var/mobile/Containers/Data/Application/11111111-2222-3333-4444-555555555555/Documents/download";
    let path = crate::storage::trial::application_database(&docs).unwrap();
    let mut db = Database::open_at(&path, true).unwrap();
    let id = TaskId(db.namespace, 1);
    let (bytes, task, first) = partial_torrent(&root, id);
    db.remember_metadata(bytes.into()).unwrap();
    let mut state: TaskState = serde_json::from_str(
        &serde_json::to_string(&task)
            .unwrap()
            .replace(root.to_str().unwrap(), old),
    )
    .unwrap();
    state.uploaded = u128::MAX;
    db.save(&[state]).unwrap();
    db.conn
        .execute(
            "UPDATE tasks SET root=?1, paths=?2,input=?3 WHERE id=1",
            params![old, encode(&vec![old]).unwrap(), old.as_bytes()],
        )
        .unwrap();
    let bitmap = progress::encode_progress(&db.conn, id, vec![first]).unwrap();
    progress::save(&db.conn, id, &bitmap).unwrap();
    db.task_resume(id, Some(vec![0x19])).unwrap();
    drop(db);
    let db = Database::open_at(&path, true).unwrap();
    assert_eq!(db.first_output(id).unwrap(), Path::new(old).join("x"));
    drop(db);
    for _ in 0..2 {
        let mut db = Database::open_with_rebind(
            &path,
            true,
            Some(|raw, docs| {
                let mut p = PathBuf::from(std::str::from_utf8(raw).unwrap());
                Ok(crate::storage::rebind_path(&mut p, docs)?
                    .then(|| p.as_os_str().as_encoded_bytes().to_vec()))
            }),
        )
        .unwrap();
        assert_eq!(db.first_output(id).unwrap(), root.join("x"));
        assert_eq!(
            db.task_inputs(None).unwrap()[0].1,
            root.as_os_str().as_encoded_bytes()
        );
        let (saved, paths): (String, Vec<u8>) = db
            .conn
            .query_row("SELECT root, paths FROM tasks WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(Path::new(&saved), root);
        assert_eq!(decode::<Vec<PathBuf>>(paths).unwrap(), [root.clone()]);
        let recovery = db.recover().unwrap();
        let task = &recovery.tasks[0];
        assert!(task.blocked.is_none() && task.state.paused);
        assert_eq!(task.state.uploaded, u128::MAX);
        assert_eq!(task.state.key.destination, root.join("x").to_str().unwrap());
        assert_eq!(task.ranges.as_slice(), std::slice::from_ref(&(0..4)));
        assert_eq!(db.task_resume(id, None).unwrap(), Some(vec![0x19]));
        assert_eq!(fs::read(root.join("x")).unwrap(), b"abcd");
    }
}

#[cfg(unix)]
#[test]
fn sandbox_rebind_rolls_back_on_conflicting_owners() {
    let dir = tempfile::tempdir().unwrap();
    let docs = dir.path().canonicalize().unwrap();
    let path = crate::storage::trial::application_database(&docs).unwrap();
    let mut db = Database::open_at(&path, true).unwrap();
    let id = TaskId(db.namespace, 1);
    let (bytes, mut first, _) = partial_torrent(&docs, id);
    db.remember_metadata(bytes.into()).unwrap();
    let old =
        "/var/mobile/Containers/Data/Application/11111111-2222-3333-4444-555555555555/Documents";
    let original = serde_json::to_string(&first)
        .unwrap()
        .replace(docs.to_str().unwrap(), old);
    first.id.1 = 2;
    db.save(&[serde_json::from_str(&original).unwrap(), first])
        .unwrap();
    drop(db);
    assert!(Database::open_with_rebind(&path, true, Some(|_, _| Ok(None))).is_err());
    let db = Database::open_at(&path, true).unwrap();
    assert_eq!(db.first_output(id).unwrap(), Path::new(old).join("x"));
    let saved: Vec<u8> = db
        .conn
        .query_row("SELECT state FROM tasks WHERE id=1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(saved, original.as_bytes());
}
