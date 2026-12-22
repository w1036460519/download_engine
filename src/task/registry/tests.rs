use super::*;

#[test]
fn last_handle_reclaims_each_slot_without_another_add() {
    let registry = TaskRegistry::default();
    let tasks: Vec<_> = (0..1024)
        .map(|n| registry.get_or_insert_with(TaskId(1, n), || n))
        .collect();
    let id = TaskId(1, 0);
    let piece = registry.clone().get(id).unwrap();
    assert!(Arc::ptr_eq(&tasks[0], &piece));
    assert_eq!(Arc::strong_count(&piece), 2);
    assert_eq!(Arc::weak_count(&piece), 1);
    let peak = registry.0.lock().unwrap().capacity();
    drop(tasks);
    assert_eq!(Arc::strong_count(&piece), 1);
    {
        let entries = registry.0.lock().unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries.capacity() < peak);
    }
    drop(piece);
    let entries = registry.0.lock().unwrap();
    assert!(entries.is_empty());
    assert!(entries.capacity() <= 32);
}

#[test]
fn concurrent_restores_publish_only_one_instance() {
    let registry = TaskRegistry::default();
    let id = TaskId(1, 1);
    let barrier = std::sync::Barrier::new(2);
    let restore = || {
        registry.get_or_insert_with(id, || {
            barrier.wait();
        })
    };
    let (a, b) = std::thread::scope(|scope| {
        let first = scope.spawn(restore);
        let second = restore();
        (first.join().unwrap(), second)
    });
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(Arc::strong_count(&a), 2);
    assert_eq!(Arc::weak_count(&a), 1);
}

#[test]
fn delayed_drop_cannot_remove_the_next_instance() {
    let registry = TaskRegistry::default();
    let id = TaskId(1, 1);
    let old = registry.get_or_insert_with(id, || 1);
    // 模拟旧实例已无法升级，新实例抢先占用相同编号，然后旧实例才拿到锁。
    registry.0.lock().unwrap().insert(id, Weak::new());
    let new = registry.get_or_insert_with(id, || 2);
    drop(old);
    assert!(Arc::ptr_eq(&new, &registry.get(id).unwrap()));
    drop(new);
    assert!(registry.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn remove_paused_tasks_releases_both_protocols_before_shutdown() {
    use crate::{
        Direction, EngineHandle, Limit, Scope,
        bt::Torrent,
        controller::{Command, Config, Slots},
        ed2k::Link,
        storage::Entry,
        transfer::WindowConfig,
    };
    let config = Config {
        slots: Slots {
            downloads: 1,
            uploads: 1,
        },
        windows: WindowConfig {
            requests: 2,
            task_requests: 1,
            bytes: 256,
            disk_jobs: 1,
            disk_high: 128,
            disk_low: 32,
        },
        queue_capacity: 1.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = EngineHandle::open(config, dir.path().join("kernel.db"))
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for i in 0..8 {
        let info = format!(
            "d4:infod6:lengthi4e4:name4:{i:04}12:piece lengthi16384e6:pieces20:12345678901234567890ee"
        );
        let entry = Entry::Selected {
            path: dir.path().join(format!("bt{i}")),
            share: true,
            length: 4,
        };
        let bt = Torrent::parse(info.as_bytes())
            .unwrap()
            .add(&h, vec![entry], true)
            .await
            .unwrap();
        let ed2k = Link::parse(&format!("ed2k://|file|name|4|{i:032x}|/"))
            .unwrap()
            .add(&h, dir.path().join(format!("ed{i}")), true)
            .await
            .unwrap();
        tasks.push((bt, ed2k));
    }
    let counts = || [h.bt.registered_tasks(), h.ed2k.registered_tasks()];
    assert_eq!(counts(), [8, 8]);
    let bandwidth = h.bandwidth();
    let held = tasks[0].clone();
    for (bt, ed2k) in tasks {
        for id in [bt.id(), ed2k.id()] {
            let scope = Scope::Task(id, Direction::Download);
            bandwidth.set_limit(scope, Limit::Blocked);
            h.submit(Command::Remove(id))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(bandwidth.inspect(&[scope])[0].0, Limit::Unlimited);
        }
    }
    assert!(h.management().task_ids().await.unwrap().is_empty());
    // 控制器已经删除全部任务，最后一对外部句柄在此时仍持有状态。
    assert_eq!(counts(), [1, 1]);
    drop(held);
    assert_eq!(counts(), [0, 0]);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[test]
fn removing_many_tasks_trims_both_engine_indexes() {
    use crate::{Engine, Protocol, TaskKey};
    let mut engine = Engine::default();
    let ids: Vec<_> = (0..4096)
        .map(|i| {
            let key = TaskKey {
                protocol: Protocol::Bt,
                fingerprint: i.to_string(),
                destination: i.to_string(),
            };
            engine.add(key, 16, true).unwrap()
        })
        .collect();
    for id in ids {
        engine.remove(id).unwrap();
    }
    assert!(engine.tasks.is_empty() && engine.keys.is_empty());
    assert!(engine.tasks.capacity() <= 32 && engine.keys.capacity() <= 32);
}
