use super::*;
use download_kernel::{
    Direction::{Download as Down, Upload as Up},
    Limit, PeerId, Scope, Usage,
    controller::{Phase, SavedLimit},
};

fn set(scope: Scope, expected: Option<OperationId>, limit: Limit) -> Command {
    Command::SetLimit {
        scope,
        expected,
        limit,
    }
}

fn rate(n: u64) -> Limit {
    Limit::Rate {
        bytes_per_second: n.try_into().unwrap(),
        burst: 8.try_into().unwrap(),
    }
}

#[tokio::test]
async fn app_database_reopens_without_loading_old_preferences_or_trial_data() {
    let f = Fixture::new();
    let root = f.db.parent().unwrap();
    fs::create_dir(root.join("application")).unwrap();
    let old_db = root.join("kernel-trial-v3/tasks.sqlite3");
    fs::create_dir(old_db.parent().unwrap()).unwrap();
    let prefs = root.join("application/settings.json");
    let old_settings = br#"{"seed_ratio_limit":3,"seeding_enabled":true}"#;
    fs::write(&prefs, old_settings).unwrap();
    fs::write(&old_db, b"legacy").unwrap();
    let previous = root.join("kernel-trial/tasks.sqlite3");
    fs::create_dir(previous.parent().unwrap()).unwrap();
    fs::write(&previous, b"previous trial").unwrap();
    let (h, worker) = EngineHandle::open_trial(config(), root).await.unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mode = fs::metadata(root.join("application/db")).unwrap().mode();
        assert_eq!(mode & 0o077, 0);
    }
    assert!(matches!(
        EngineHandle::open_trial(config(), root).await,
        Err(Error::Busy)
    ));
    let m = h.management();
    let http = f.create(&h, Protocol::Http).await;
    let bt = f.create(&h, Protocol::Bt).await;
    let ed = f.create(&h, Protocol::Ed2k).await;
    let rows = m.list().await.unwrap();
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [http, bt, ed]
    );
    assert_eq!(rows[0].1.task.share, Share::Unsupported);
    for (_, view) in &rows[1..] {
        assert_eq!(view.task.policy, SharePolicy::Unlimited);
        assert!(!view.task.manual_stop);
    }
    let ratio = SharePolicy::Ratio(3.try_into().unwrap());
    let slots = Slots {
        downloads: 1,
        uploads: 4,
    };
    for cmd in [
        Command::Sharing(ed, false),
        Command::Policy(bt, ratio),
        Command::SetSlots(slots),
        Command::Pause(Target::Protocol(Protocol::Ed2k)),
        Command::Pause(Target::All),
    ] {
        apply(&h, cmd).await;
    }
    let scope = Scope::Protocol(Protocol::Bt, Up);
    let revision = apply(&h, set(scope, None, rate(11))).await;
    shutdown(h, worker).await;
    assert_eq!(m.list().await, Err(Error::Closed));
    assert!(root.join("application/db/tasks.sqlite3").is_file());
    let (h, worker) = EngineHandle::open_trial(config(), root).await.unwrap();
    let m = h.management();
    let session = m.session().await.unwrap();
    assert!(session.global_paused && session.paused_protocols.contains(&Protocol::Ed2k));
    assert_eq!(session.slots, slots);
    assert_eq!(
        session.active,
        Slots {
            downloads: 0,
            uploads: 0
        }
    );
    assert_eq!(
        m.limit(scope).await.unwrap().saved,
        Some(SavedLimit {
            revision,
            limit: rate(11)
        })
    );
    for target in [
        Target::All,
        Target::Protocol(Protocol::Ed2k),
        Target::Task(ed),
    ] {
        apply(&h, Command::Resume(target)).await;
    }
    assert_eq!(m.snapshot(bt).await.unwrap().task.policy, ratio);
    let stopped = m.snapshot(ed).await.unwrap().task;
    assert_eq!(
        (stopped.policy, stopped.manual_stop, stopped.share),
        (SharePolicy::Unlimited, true, Share::Stopped)
    );
    shutdown(h, worker).await;
    assert_eq!(fs::read(old_db).unwrap(), b"legacy");
    assert_eq!(fs::read(previous).unwrap(), b"previous trial");
    assert_eq!(fs::read(prefs).unwrap(), old_settings);
}

// 旧引擎的三张表，无 application_id。v4 新建和旧库升级的列顺序不同。
fn legacy_database(root: &Path, version: i32, upgraded: bool) -> PathBuf {
    let folder = root.join("application/db");
    fs::create_dir_all(&folder).unwrap();
    let path = folder.join("tasks.sqlite3");
    let conn = Connection::open(&path).unwrap();
    let save = if version == 1 {
        "sandbox_save_path"
    } else {
        "save_path"
    };
    let tail = match (version, upgraded) {
        (4, false) => "failure_kind TEXT,http_status INTEGER,delete_files INTEGER",
        (4, true) => "delete_files INTEGER,failure_kind TEXT,http_status INTEGER",
        _ => "delete_files INTEGER",
    };
    conn.execute_batch(&format!(
        "CREATE TABLE tasks (
            id INTEGER PRIMARY KEY,app_id TEXT,protocol INTEGER,task_id TEXT,magnet_url TEXT,
            torrent_path TEXT,name TEXT,{save} TEXT,wrapper_path TEXT,status TEXT,total_size INTEGER,
            total_done INTEGER,supports_range INTEGER,download_rate_history TEXT,
            upload_rate_history TEXT,max_download_rate REAL,max_upload_rate REAL,created_at INTEGER,
            updated_at INTEGER,completed_at INTEGER,last_error TEXT,{tail},
            UNIQUE(app_id,protocol,task_id));
        CREATE TABLE task_files (
            task_id INTEGER REFERENCES tasks(id) ON DELETE CASCADE,file_index INTEGER,
            relative_path TEXT,size INTEGER,selected INTEGER,segments TEXT,
            PRIMARY KEY(task_id,file_index));
        CREATE TABLE task_extents (
            task_id INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
            format_version INTEGER,http_etag BLOB,http_content_length INTEGER,
            bt_resume_blob BLOB,updated_at INTEGER);
        INSERT INTO tasks(id,name) VALUES(1,'legacy');
        PRAGMA user_version={version};"
    )).unwrap();
    path
}

#[tokio::test]
async fn only_the_app_entry_can_replace_the_old_engine_database() {
    for (version, upgraded) in [(1, false), (2, false), (3, false), (4, false), (4, true)] {
        let f = Fixture::new();
        let root = f.db.parent().unwrap();
        let path = legacy_database(root, version, upgraded);
        let old = fs::read(&path).unwrap();
        assert_eq!(
            EngineHandle::open(config(), &path).await.err(),
            Some(Error::InvalidStore)
        );
        assert_eq!(fs::read(&path).unwrap(), old);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("BEGIN EXCLUSIVE").unwrap();
        assert_eq!(
            EngineHandle::open_trial(config(), root).await.err(),
            Some(Error::Busy)
        );
        conn.execute_batch("ROLLBACK").unwrap();
        drop(conn);
        assert_eq!(fs::read(&path).unwrap(), old);
        let (h, worker) = EngineHandle::open_trial(config(), root).await.unwrap();
        assert!(h.task_ids().await.unwrap().is_empty());
        shutdown(h, worker).await;
        let conn = Connection::open(&path).unwrap();
        assert!(!conn.table_exists(None, "task_extents").unwrap());
        assert!(conn.table_exists(None, "task_files").unwrap());
        assert!(conn.table_exists(None, "config").unwrap());
        assert!(!conn.table_exists(None, "operations").unwrap());
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");
    }
}

#[tokio::test]
async fn application_directory_leaves_foreign_database_or_damaged_file_untouched() {
    for sql in [
        "CREATE TABLE additional_user_data(id INTEGER)",
        "ALTER TABLE task_extents RENAME COLUMN bt_resume_blob TO other",
        "PRAGMA application_id=1234",
        "PRAGMA user_version=99",
        "",
    ] {
        let f = Fixture::new();
        let root = f.db.parent().unwrap();
        let path = legacy_database(root, 4, false);
        if sql.is_empty() {
            fs::write(&path, b"unrecognized user file").unwrap();
        } else {
            Connection::open(&path).unwrap().execute_batch(sql).unwrap();
        }
        let old = fs::read(&path).unwrap();
        assert_eq!(
            EngineHandle::open_trial(config(), root).await.err(),
            Some(Error::InvalidStore)
        );
        assert_eq!(fs::read(&path).unwrap(), old);
    }
}

#[tokio::test(start_paused = true)]
async fn disabling_sharing_commits_uploads_and_service_before_ack() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let bt = f.seed(&h).await;
    let up = h.upload_ready(bt, 0..4).await.unwrap();
    let req = up
        .try_reserve(DiskId(1), 0..4, Instant::now() + Duration::from_secs(10))
        .unwrap();
    let mut buffer = h.read_upload(req).await.unwrap();
    buffer.send(|bytes| Ok(bytes.len())).await.unwrap();
    drop((up, buffer));
    tokio::time::advance(Duration::from_secs(2)).await;
    apply(&h, Command::GlobalSharing(false)).await;
    let before = h.snapshot(bt).await.unwrap().task;
    assert!(before.served >= Duration::from_secs(2));
    crash(worker).await;
    drop(h);
    let (h, worker) = f.open().await;
    let after = h.snapshot(bt).await.unwrap().task;
    assert_eq!(
        (after.share, after.served, after.uploaded),
        (Share::Stopped, before.served, 4)
    );
    shutdown(h, worker).await;
}

#[tokio::test]
async fn global_and_individual_sharing_survive_restart_independently() {
    let f = Fixture::new();
    let root = f.db.parent().unwrap();
    let (h, worker) = EngineHandle::open_trial(config(), root).await.unwrap();
    let bt = f.create(&h, Protocol::Bt).await;
    apply(&h, Command::Sharing(bt, false)).await;
    apply(&h, Command::GlobalSharing(false)).await;
    let ed = f.create(&h, Protocol::Ed2k).await;
    apply(&h, Command::Pause(Target::All)).await;
    apply(&h, Command::Resume(Target::All)).await;
    shutdown(h, worker).await;
    let (h, worker) = EngineHandle::open_trial(config(), root).await.unwrap();
    assert!(!h.management().session().await.unwrap().sharing_enabled);
    assert!(h.snapshot(bt).await.unwrap().task.manual_stop);
    let inherited = h.snapshot(ed).await.unwrap().task;
    assert!(!inherited.manual_stop);
    assert_eq!(inherited.share, Share::Stopped);
    apply(&h, Command::GlobalSharing(true)).await;
    assert_eq!(h.snapshot(bt).await.unwrap().task.share, Share::Stopped);
    assert_ne!(h.snapshot(ed).await.unwrap().task.share, Share::Stopped);
    shutdown(h, worker).await;
}

#[cfg(unix)]
#[tokio::test]
async fn trial_rejects_directory_and_database_aliases_before_open() {
    use std::os::unix::fs::symlink;
    let f = Fixture::new();
    let root = f.db.parent().unwrap();
    let old = root.join("other");
    fs::create_dir(&old).unwrap();
    let app = root.join("application");
    symlink(&old, &app).unwrap();
    assert!(matches!(
        EngineHandle::open_trial(config(), root).await,
        Err(Error::InvalidStore)
    ));
    assert!(!old.join("db").exists());
    fs::remove_file(&app).unwrap();
    fs::create_dir(&app).unwrap();
    let trial = app.join("db");
    symlink(&old, &trial).unwrap();
    assert!(matches!(
        EngineHandle::open_trial(config(), root).await,
        Err(Error::InvalidStore)
    ));
    assert!(!old.join("tasks.sqlite3").exists());
    fs::remove_file(&trial).unwrap();
    fs::create_dir(&trial).unwrap();
    let db = trial.join("tasks.sqlite3");
    symlink(&f.file, &db).unwrap();
    assert!(matches!(
        EngineHandle::open_trial(config(), root).await,
        Err(Error::InvalidStore)
    ));
    fs::remove_file(&db).unwrap();
    fs::hard_link(&f.file, &db).unwrap();
    assert!(matches!(
        EngineHandle::open_trial(config(), root).await,
        Err(Error::InvalidStore)
    ));
    assert_eq!(fs::read(f.file).unwrap(), b"abcdefgh");
}

#[tokio::test]
async fn limits_keep_independent_revisions_after_log_pruning_restart_and_reset() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let bt = f.create(&h, Protocol::Bt).await;
    let ed = f.create(&h, Protocol::Ed2k).await;
    let http = f.create(&h, Protocol::Http).await;
    let scope = Scope::Task(bt, Down);
    let mut revisions = Vec::new();
    for (s, n) in [
        (Scope::Combined, 80),
        (Scope::Direction(Down), 60),
        (Scope::Protocol(Protocol::Bt, Down), 40),
        (scope, 20),
    ] {
        revisions.push(apply(&h, set(s, None, rate(n))).await);
    }
    let m = h.management();
    let report = m.traffic(bt, Down, None).await.unwrap();
    assert_eq!(report.rate_ceiling().unwrap().get(), 20);
    assert!(!report.blocked());
    for id in [ed, http] {
        assert_eq!(
            m.traffic(id, Down, None)
                .await
                .unwrap()
                .rate_ceiling()
                .unwrap()
                .get(),
            60
        );
    }
    assert_eq!(
        m.traffic(ed, Up, None)
            .await
            .unwrap()
            .rate_ceiling()
            .unwrap()
            .get(),
        80
    );
    let original = *revisions.last().unwrap();
    let stale = set(scope, Some(original), Limit::Blocked);
    let reset = apply(&h, set(scope, Some(original), Limit::Unlimited)).await;
    assert_eq!(
        m.submit(stale.clone()).await.unwrap().wait().await,
        Err(Error::Conflict)
    );
    assert_eq!(
        m.submit(set(scope, None, rate(4)))
            .await
            .unwrap()
            .wait()
            .await,
        Err(Error::Conflict)
    );
    h.bandwidth().set_limit(scope, Limit::Blocked);
    let temp = m.limit(scope).await.unwrap();
    assert_eq!(temp.current, Limit::Blocked);
    assert_eq!(
        temp.saved,
        Some(SavedLimit {
            revision: reset,
            limit: Limit::Unlimited
        })
    );
    assert!(m.traffic(bt, Down, None).await.unwrap().blocked());
    shutdown(h, worker).await;

    let cfg = Config {
        completed_history: 1.try_into().unwrap(),
        ..config()
    };
    let (h, worker) = EngineHandle::open(cfg, &f.db).await.unwrap();
    let m = h.management();
    assert!(matches!(
        m.operation(reset).await,
        Err(Error::UnknownOperation)
    ));
    assert_eq!(
        m.submit(stale).await.unwrap().wait().await,
        Err(Error::Conflict)
    );
    let report = m.traffic(bt, Down, None).await.unwrap();
    assert_eq!(report.rate_ceiling().unwrap().get(), 40);
    assert!(!report.blocked());
    assert_eq!(report.layers.last().unwrap().saved, temp.saved);
    for (layer, version) in report.layers.iter().take(3).zip(revisions) {
        assert_eq!(layer.saved.unwrap().revision, version);
    }
    let cmd = set(scope, Some(reset), rate(3));
    let updated = apply(&h, cmd.clone()).await;
    assert_eq!(
        m.retry(updated, cmd).await.unwrap().wait().await,
        Ok(Outcome::Applied)
    );
    assert_eq!(
        m.limit(scope).await.unwrap().saved.unwrap().revision,
        updated
    );
    shutdown(h, worker).await;
}

#[tokio::test]
async fn deleting_task_discards_its_limit_but_keeps_other_scopes() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let original = f.create(&h, Protocol::Ed2k).await;
    let scope = Scope::Task(original, Up);
    let global = apply(&h, set(Scope::Combined, None, rate(123))).await;
    let version = apply(&h, set(scope, None, Limit::Blocked)).await;
    apply(&h, Command::Remove(original)).await;
    let m = h.management();
    assert_eq!(m.limit(scope).await, Err(Error::Missing));
    assert_eq!(m.connections(original).await, Err(Error::Missing));
    assert_eq!(
        m.submit(set(scope, Some(version), rate(9)))
            .await
            .unwrap()
            .wait()
            .await,
        Err(Error::Missing)
    );
    let replacement = f.create(&h, Protocol::Ed2k).await;
    assert_ne!(replacement, original);
    shutdown(h, worker).await;
    let (h, worker) = f.open().await;
    let m = h.management();
    assert_eq!(
        m.limit(Scope::Task(replacement, Up)).await.unwrap().saved,
        None
    );
    assert_eq!(
        m.limit(Scope::Combined)
            .await
            .unwrap()
            .saved
            .unwrap()
            .revision,
        global
    );
    shutdown(h, worker).await;
}

#[tokio::test]
async fn unsupported_scopes_are_not_saved_and_bad_rates_fail_decoding() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let http = f.create(&h, Protocol::Http).await;
    let m = h.management();
    for scope in [Scope::Task(http, Up), Scope::Protocol(Protocol::Http, Up)] {
        assert_eq!(m.limit(scope).await, Err(Error::Unsupported));
        assert_eq!(
            m.submit(set(scope, None, Limit::Blocked))
                .await
                .unwrap()
                .wait()
                .await,
            Err(Error::Unsupported)
        );
    }
    let peer = Scope::Peer(Protocol::Bt, PeerId(1.try_into().unwrap()), Down);
    assert!(matches!(
        m.submit(set(peer, None, rate(1))).await,
        Err(Error::Unsupported)
    ));
    assert_eq!(m.traffic(http, Up, None).await, Err(Error::Unsupported));
    assert!(serde_json::from_str::<Limit>(r#"{"Rate":{"bytes_per_second":0,"burst":1}}"#).is_err());
    shutdown(h, worker).await;
    let db = Connection::open(&f.db).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM config WHERE key GLOB 'kernel/limit/*'",
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        0
    );
    assert!(!db.table_exists(None, "operations").unwrap());
}

#[tokio::test]
async fn failed_commit_keeps_prior_limit_and_never_replays_on_restart() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let scope = Scope::Combined;
    let old = apply(&h, set(scope, None, rate(8))).await;
    shutdown(h, worker).await;
    Connection::open(&f.db).unwrap().execute_batch(
        "CREATE TRIGGER fail_limit BEFORE UPDATE ON config WHEN NEW.key GLOB 'kernel/limit/*' BEGIN SELECT RAISE(ABORT,'disk full'); END;"
    ).unwrap();
    let (h, worker) = f.open().await;
    let cmd = set(scope, Some(old), Limit::Blocked);
    let receipt = h.management().submit(cmd.clone()).await.unwrap();
    assert_eq!(receipt.wait().await, Err(Error::Storage));
    worker.await.unwrap();
    assert_eq!(receipt.phase(), Phase::Unconfirmed(Error::Storage));
    {
        let db = Connection::open(&f.db).unwrap();
        let value: Vec<u8> = db
            .query_row(
                "SELECT value FROM config WHERE key GLOB 'kernel/limit/*'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_slice::<Limit>(&value).unwrap(), rate(8));
        db.execute_batch("DROP TRIGGER fail_limit").unwrap();
    }
    let (h, worker) = f.open().await;
    let m = h.management();
    assert_eq!(
        m.retry(receipt.id(), cmd.clone()).await.err(),
        Some(Error::UnknownOperation)
    );
    let view = m.limit(scope).await.unwrap();
    assert_eq!(view.current, rate(8));
    assert_eq!(view.saved.unwrap().revision, old);
    let new = apply(&h, cmd).await;
    assert_ne!(new, receipt.id());
    assert_eq!(m.limit(scope).await.unwrap().current, Limit::Blocked);
    shutdown(h, worker).await;
}

#[tokio::test]
async fn fresh_limits_are_empty_and_wrong_task_owner_is_rejected() {
    let f = Fixture::new();
    let (h, worker) = f.open().await;
    let bt = f.create(&h, Protocol::Bt).await;
    let ed = f.create(&h, Protocol::Ed2k).await;
    shutdown(h, worker).await;
    let (h, worker) = f.open().await;
    let view = h.management().limit(Scope::Task(bt, Down)).await.unwrap();
    assert_eq!(
        (view.current, view.saved, view.usage),
        (Limit::Unlimited, None, Usage::default())
    );
    apply(&h, set(view.scope, None, rate(5))).await;
    shutdown(h, worker).await;
    let db = Connection::open(&f.db).unwrap();
    let n = serde_json::to_value(ed).unwrap()[1].as_i64().unwrap();
    db.execute(
        "UPDATE config SET task=?1 WHERE key GLOB 'kernel/limit/*'",
        [n],
    )
    .unwrap();
    drop(db);
    assert!(matches!(
        EngineHandle::open(config(), &f.db).await,
        Err(Error::InvalidStore)
    ));
}
