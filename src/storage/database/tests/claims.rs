//! 路径归属和 SQLite 约束回归。
use super::*;
use std::fs::{self, File};

fn create_files(root: &Path) -> [PathBuf; 3] {
    let output = root.join("b");
    let parts = root.join(".1-1.parts");
    let alias = root.join("alias");
    for path in [&output, &parts] {
        let file = File::create_new(path).unwrap();
        #[cfg(windows)]
        {
            use std::{os::windows::fs::FileTimesExt, time::SystemTime};
            // 在真实卷上强制造成旧版时间键冲突，避免依赖 runner 的执行速度。
            let same = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
            file.set_times(fs::FileTimes::new().set_created(same))
                .unwrap();
        }
        file.sync_all().unwrap();
    }
    fs::hard_link(&output, &alias).unwrap();
    [output, parts, alias]
}

#[test]
fn claims_use_paths_even_for_same_creation_time_and_hard_links() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let [output, parts, alias] = create_files(&root);
    let db = Database::open(&root.join("tasks.db")).unwrap();
    db.conn
        .execute("INSERT INTO tasks(id,state) VALUES(1,x'')", [])
        .unwrap();
    let claim = |index: i64, path: &Path| {
        db.conn.execute(
            "INSERT INTO task_files(task,file_index,path,offset,selected) VALUES(1,?1,?2,zeroblob(8),1)",
            params![index, path.to_str().unwrap()],
        )
    };
    claim(0, &output).unwrap();
    claim(-1, &parts).unwrap();
    claim(1, &alias).unwrap();
    let log = crate::storage::StorageLog::default();
    log.attach_worker();
    assert_eq!(Error::from(claim(2, &output).unwrap_err()), Error::Storage);
    let events = serde_json::to_value(log.drain()).unwrap();
    assert_eq!(events[0]["op"], "sqlite");
    assert_eq!(events[0]["kind"], "ConstraintViolation");
    assert!(!events.to_string().contains(root.to_str().unwrap()));
}
