//! 真实删除失败与重新打开任务库。拒绝删除时不影响旧文件读取、新布局创建或 SQLite 写入。
use super::*;

#[cfg(unix)]
struct DenyDelete(PathBuf, fs::Permissions);

#[cfg(unix)]
impl Drop for DenyDelete {
    fn drop(&mut self) {
        fs::set_permissions(&self.0, self.1.clone()).unwrap();
    }
}

#[cfg(unix)]
fn deny_delete(file: &std::path::Path) -> Option<DenyDelete> {
    use std::os::unix::fs::PermissionsExt;
    let dir = file.parent().unwrap();
    let probe = dir.join("probe");
    fs::write(&probe, []).unwrap();
    let guard = DenyDelete(dir.to_owned(), dir.metadata().unwrap().permissions());
    fs::set_permissions(dir, fs::Permissions::from_mode(0o555)).unwrap();
    match fs::remove_file(&probe) {
        Ok(()) => None, // 特权进程能够绕过权限位，无法注入此故障。
        Err(e) => {
            assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied);
            Some(guard)
        }
    }
}

#[cfg(windows)]
type DenyDelete = fs::File;

#[cfg(windows)]
fn deny_delete(file: &std::path::Path) -> Option<DenyDelete> {
    use std::os::windows::fs::OpenOptionsExt;
    // 只共享读写，保留打开句柄直到第一次重新启动后。
    Some(
        fs::File::options()
            .read(true)
            .share_mode(3)
            .open(file)
            .unwrap(),
    )
}

async fn compact(f: &Store) -> Option<(TaskId, PathBuf, DenyDelete)> {
    let (h, w) = f.open().await;
    let dir = f.path("old");
    fs::create_dir(&dir).unwrap();
    let layout = Layout::Torrent {
        piece_length: 4,
        entries: vec![
            f.selected("old/a", 2, true),
            f.selected("b", 8, true),
            f.selected("c", 6, true),
        ],
    };
    let id = create(&h, add(Bt, "retire", layout)).await;
    let d = h.download_ready(id).await.unwrap();
    for (start, bytes) in [(8, b"ghUV"), (0, b"XYab")] {
        write(&h, &d, start, bytes).await.unwrap();
        h.verify_unit(&d, v1(start, bytes)).await.unwrap();
    }
    drop(d);
    let old = parts_path(&dir);
    assert_eq!(fs::read(&old).unwrap(), received());
    let Some(guard) = deny_delete(&old) else {
        close(h, w).await;
        return None;
    };
    apply(
        &h,
        Command::SelectBt {
            task: id,
            outputs: vec![None, None, Some(f.path("c"))],
        },
    )
    .await
    .unwrap();
    assert_eq!(fs::read(path(f)).unwrap(), record(2, b"ghUV"));
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 2);
    assert!(old.exists());
    close(h, w).await;
    assert_eq!(pending(f), 1);
    Some((id, old, guard))
}

fn pending(f: &Store) -> i64 {
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .query_row("SELECT COUNT(*) FROM retired_parts", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn failed_unlink_survives_receipt_pruning_and_a_second_failed_attempt() {
    let f = Store::new();
    let Some((id, old, guard)) = compact(&f).await else {
        return;
    };
    rusqlite::Connection::open(f.path("tasks.db"))
        .unwrap()
        .execute_batch("PRAGMA foreign_keys=ON; DELETE FROM operations WHERE outcome IS NOT NULL;")
        .unwrap();
    let (h, w) = f.open().await;
    assert!(old.exists());
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 2);
    close(h, w).await;
    assert_eq!(pending(&f), 1);
    drop(guard);
    // 整个旧目录暂时离线时，不能把文件不存在当作清理成功。
    fs::rename(f.path("old"), f.path("detached")).unwrap();
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 2);
    close(h, w).await;
    assert_eq!(pending(&f), 1);
    fs::rename(f.path("detached"), f.path("old")).unwrap();
    let (h, w) = f.open().await;
    assert!(!old.exists());
    assert_eq!(fs::read(path(&f)).unwrap(), record(2, b"ghUV"));
    assert_eq!(fs::read(f.path("old/a")).unwrap(), b"XY");
    assert_eq!(h.units(id).await.unwrap(), vec![v1(8, b"ghUV")]);
    close(h, w).await;
    assert_eq!(pending(&f), 0);
}

#[tokio::test]
async fn retry_never_deletes_a_replacement_or_an_in_place_edit() {
    for replace in [true, false] {
        let f = Store::new();
        let Some((_, old, guard)) = compact(&f).await else {
            return;
        };
        drop(guard);
        let data = if replace {
            fs::rename(&old, f.path("moved")).unwrap();
            received()
        } else {
            b"edited by owner".to_vec()
        };
        fs::write(&old, &data).unwrap();
        for _ in 0..2 {
            let (h, w) = f.open().await;
            assert_eq!(fs::read(&old).unwrap(), data);
            if replace {
                assert_eq!(fs::read(f.path("moved")).unwrap(), received());
            }
            close(h, w).await;
            assert_eq!(pending(&f), 0);
        }
    }
}

#[tokio::test]
async fn a_new_claim_revokes_cleanup_even_after_removing_the_new_owner() {
    let f = Store::new();
    let Some((id, old, guard)) = compact(&f).await else {
        return;
    };
    let (h, w) = f.open().await;
    drop(guard);
    apply(&h, Command::Remove(id)).await.unwrap();
    let alias = f.path("alias");
    fs::hard_link(&old, &alias).unwrap();
    let data = received();
    let owner = create(
        &h,
        Command::Add {
            key: TaskKey {
                protocol: Bt,
                fingerprint: "owner".into(),
                destination: "alias".into(),
            },
            size: data.len() as u64,
            paused: false,
        },
    )
    .await;
    let d = h.download_ready(owner).await.unwrap();
    let unit = v1(0, &data);
    h.checkpoint(
        &d,
        Checkpoint {
            path: alias.clone(),
            range: unit.range,
            sha256: unit.sha256,
            evidence: unit.evidence,
        },
    )
    .await
    .unwrap();
    drop(d);
    // 同一轮运行内认领再移除。只在重启时查询当前归属会错过用户保留该文件的操作。
    apply(&h, Command::Remove(owner)).await.unwrap();
    close(h, w).await;
    let (h, w) = f.open().await;
    assert_eq!(fs::read(&old).unwrap(), data);
    assert_eq!(fs::read(alias).unwrap(), data);
    close(h, w).await;
    assert_eq!(pending(&f), 0);
}

#[tokio::test]
async fn failed_queue_write_preserves_old_layout_and_missing_file_retry_is_idempotent() {
    let f = Store::new();
    let (h, w) = f.open().await;
    let id = download(&f, &h, true).await;
    let old = path(&f);
    close(h, w).await;
    let select = || Command::SelectBt {
        task: id,
        outputs: vec![None, None, Some(f.path("c"))],
    };
    let inject = |sql: &str| {
        rusqlite::Connection::open(f.path("tasks.db"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    };
    // 已部署的 v5 库没有清理表，打开时需自动建表。
    inject("DROP TABLE retired_parts");
    let (h, w) = f.open().await;
    close(h, w).await;
    assert_eq!(pending(&f), 0);
    inject(
        "CREATE TRIGGER fail_enqueue BEFORE INSERT ON retired_parts
        BEGIN SELECT RAISE(ABORT, 'cannot persist deletion'); END;",
    );
    let (h, w) = f.open().await;
    assert_eq!(apply(&h, select()).await, Err(Error::Storage));
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 16);
    assert_eq!(path(&f), old);
    assert_eq!(fs::read(&old).unwrap(), received());
    close(h, w).await;
    assert_eq!(pending(&f), 0);
    // 删除成功但销账失败相当于在两步之间退出。不得回滚已提交的布局。
    inject(
        "DROP TRIGGER fail_enqueue;
        CREATE TRIGGER fail_ack BEFORE DELETE ON retired_parts
        BEGIN SELECT RAISE(ABORT, 'cannot acknowledge deletion'); END;",
    );
    let (h, w) = f.open().await;
    apply(&h, select()).await.unwrap();
    assert!(!old.exists());
    assert_eq!(fs::read(path(&f)).unwrap(), record(2, b"ghUV"));
    close(h, w).await;
    assert_eq!(pending(&f), 1);
    inject("DROP TRIGGER fail_ack");
    let (h, w) = f.open().await;
    assert_eq!(h.snapshot(id).await.unwrap().task.recoverable, 6);
    assert_eq!(fs::read(path(&f)).unwrap(), record(2, b"ghUV"));
    close(h, w).await;
    assert_eq!(pending(&f), 0);
}
