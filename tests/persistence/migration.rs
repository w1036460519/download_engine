//! 在完整 v7/v8 表结构中放入已提交进度和未完成命令，按生产入口执行数据库升级。
use super::*;
use rusqlite::params;

async fn legacy(f: &Fixture, version: i32) -> (TaskId, OperationId, Command) {
    // 由引擎生成平台相关的绝对路径和文件清单，旧版单元额外保存本地摘要。
    let current = f.db.with_extension("new");
    let (h, worker) = EngineHandle::open(config(), &current).await.unwrap();
    let id = f.seed(&h).await;
    let mut proof = serde_json::to_value(&h.units(id).await.unwrap()[0]).unwrap();
    proof["sha256"] = serde_json::json!([0u8; 32].as_slice());
    shutdown(h, worker).await;

    let db = Connection::open(&f.db).unwrap();
    db.execute_batch(include_str!("../../src/storage/database/tests/v7.sql"))
        .unwrap();
    if version == 8 {
        db.execute_batch("ALTER TABLE tracker_resume RENAME TO task_resume")
            .unwrap();
    }
    db.pragma_update(None, "user_version", version).unwrap();
    db.pragma_update(None, "application_id", 0x514B444C)
        .unwrap();
    db.execute("ATTACH DATABASE ?1 AS current", [current.to_str().unwrap()])
        .unwrap();
    db.execute_batch(
        "INSERT INTO kernel(singleton, namespace, settings)
           SELECT 1, CAST((SELECT value FROM current.config WHERE key='kernel/namespace') AS INTEGER), value
           FROM current.config WHERE key='kernel/settings';
         INSERT INTO tasks(id,state) SELECT id,state FROM current.tasks;
         INSERT INTO files(task,path) SELECT task,path FROM current.task_files WHERE file_index=0;",
    ).unwrap();
    db.execute(
        "INSERT INTO units(task,start,proof) VALUES(?1,zeroblob(8),?2)",
        params![id.sequence(), serde_json::to_vec(&proof).unwrap()],
    )
    .unwrap();
    let cmd = Command::Purge(id);
    let operation = serde_json::from_value(serde_json::json!([
        serde_json::to_value(id).unwrap()[0],
        9000
    ]))
    .unwrap();
    db.execute(
        "INSERT INTO operations(id,command) VALUES(9000,?1)",
        [serde_json::to_vec(&cmd).unwrap()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO pending_fs(task,destination) VALUES(?1,?2)",
        params![id.sequence(), f.file.to_str().unwrap()],
    )
    .unwrap();
    (id, operation, cmd)
}

#[tokio::test]
async fn upgrade_retains_committed_progress_and_never_replays_old_commands() {
    for version in [7, 8] {
        let f = Fixture::new();
        let (id, old, cmd) = legacy(&f, version).await;
        let (h, worker) = f.open().await;
        let task = h.snapshot(id).await.unwrap().task;
        assert_eq!((task.recoverable, task.download), (8, Download::Completed));
        assert!(!task.deleting);
        assert_eq!(h.retry(old, cmd).await.err(), Some(Error::UnknownOperation));
        assert_eq!(h.units(id).await.unwrap().len(), 1);
        assert!(f.create(&h, Protocol::Http).await.sequence() > 9000);
        shutdown(h, worker).await;
        assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
        assert_eq!(fs::read(&f.file).unwrap(), b"abcdefgh");

        let db = Connection::open(&f.db).unwrap();
        let names = db.prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name"
        ).unwrap().query_map([], |row| row.get::<_,String>(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
        assert_eq!(
            names,
            [
                "config",
                "task_files",
                "task_metadata",
                "task_resume",
                "tasks"
            ]
        );
        let progress: Vec<u8> = db
            .query_row(
                "SELECT progress FROM task_resume WHERE task=?1",
                [id.sequence()],
                |row| row.get(0),
            )
            .unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&progress).unwrap();
        assert!(saved[0].get("sha256").is_none());
        assert!(saved[0].get("evidence").is_some());
    }
}

#[tokio::test]
async fn corrupt_legacy_progress_rolls_back_the_whole_upgrade() {
    let f = Fixture::new();
    legacy(&f, 7).await;
    Connection::open(&f.db)
        .unwrap()
        .execute("UPDATE units SET start=x'0000000000000001'", [])
        .unwrap();
    assert_eq!(
        EngineHandle::open(config(), &f.db).await.err(),
        Some(Error::InvalidStore)
    );
    let db = Connection::open(&f.db).unwrap();
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        7
    );
    assert!(db.table_exists(None, "tracker_resume").unwrap());
    assert!(db.table_exists(None, "units").unwrap());
    assert!(!db.table_exists(None, "task_files").unwrap());
    assert_eq!(fs::read(&f.dest).unwrap(), b"abcdefgh");
}
