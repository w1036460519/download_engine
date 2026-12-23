//! 只使用临时任务库、解析器和真实调度数据结构，不创建远端或拨号。
use super::*;
use crate::{
    bt::{Metadata, Swarm, discovery::Source},
    controller::{Config, Slots},
    transfer::{DiskId, WindowConfig},
};
use std::sync::atomic::{AtomicBool, Ordering};

const META: &[u8] =
    b"d4:infod6:lengthi4e4:name1:x12:piece lengthi4e6:pieces20:12345678901234567890ee";
const LOCAL: [u8; 20] = [1; 20];

async fn open(dir: &tempfile::TempDir) -> (EngineHandle, tokio::task::JoinHandle<()>) {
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
        queue_capacity: 8.try_into().unwrap(),
        completed_history: 8.try_into().unwrap(),
    };
    EngineHandle::open(config, dir.path().join("kernel.db"))
        .await
        .unwrap()
}

fn magnet() -> Magnet {
    let hash = Torrent::parse(META).unwrap().info_hash_v1().unwrap();
    Magnet::parse(&format!(
        "magnet:?xt=urn:btih:{}&x.pe=192.0.2.5:1&x.pe=192.0.2.5:1&x.pe=192.0.2.6:2&x.pe=192.0.2.7:3&x.pe=192.0.2.8:4",
        hex::encode(hash)
    )).unwrap()
}

fn config(allowed: Arc<AtomicBool>) -> BtConfig {
    BtConfig {
        connection: bt::Config {
            peer_id: LOCAL,
            expected_peer: None,
            disk: DiskId(0),
            idle_timeout: Duration::from_secs(30),
            encryption: Default::default(),
        },
        tracker: Some(
            tracker::Client::new(tracker::Settings {
                peer_id: LOCAL,
                port: 6881.try_into().unwrap(),
                tracker: Arc::new(|_, _| false),
                peer: Arc::new(move |a| a.port() != 3 && allowed.load(Ordering::Relaxed)),
            })
            .unwrap(),
        ),
        dht: None,
        pex: Some(pex::Settings {
            peer_id: LOCAL,
            port: None,
            peer: Arc::new(|a| a.port() != 4),
            forward: Arc::new(|_, _| false),
        }),
        utp: None,
        session_timeout: Duration::from_secs(30),
    }
}

fn limits() -> Limits {
    Limits {
        connections: 0,
        per_task: 0,
        per_ip: 0,
        per_origin: 0,
        streams_per_connection: 0,
        task_streams: 0,
        sources: 8,
        routes: 0,
        dialing: 0,
        dials_per_second: 0,
        inbound: 0,
        callback_reserve: 0,
        negotiations: 0,
        probes: 0,
        tickets: 0,
        timeout: Duration::from_secs(5),
        attempt_timeout: Duration::from_secs(5),
        retry: Duration::from_secs(1),
    }
}

#[tokio::test]
async fn cached_metadata_supports_explicit_layout_while_paused_offline_or_without_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let id = magnet().add(&h, dir.path(), true).await.unwrap().id();
    h.remember_metadata(id, META.into()).await.unwrap();
    let mut registry = Registry::default();
    let config = Arc::new(config(Arc::new(AtomicBool::new(true))));
    let hash = hex::encode(magnet().info_hash_v1().unwrap());
    for (i, state) in [BtState::Paused, BtState::Offline, BtState::AwaitingLayout]
        .into_iter()
        .enumerate()
    {
        h.set_online(state != BtState::Offline).await.unwrap();
        let source = BtSource::PublicMagnet {
            magnet: Magnet::parse(&format!("magnet:?xt=urn:btih:{hash}&dn=cache-{i}")).unwrap(),
            directory: dir.path().into(),
        };
        let explicit = config.validate(&source).unwrap();
        let cached = source.cached_metadata(&h).await.unwrap();
        let bound = source
            .attach(&h, None, state == BtState::Paused, None)
            .await
            .unwrap();
        let mut task = registry
            .attach(
                &h,
                limits(),
                Attachment {
                    bound,
                    bound_magnet: false,
                    explicit,
                    cached,
                },
                config.clone(),
                None,
            )
            .await
            .unwrap();
        assert_ne!(task.id(), id);
        assert_eq!(&*task.metainfo().unwrap(), META);
        tokio::time::timeout(Duration::from_secs(3), task.wait_for(|s| *s == state))
            .await
            .unwrap()
            .unwrap();
        task.bind_files(vec![Entry::Selected {
            path: dir.path().join(format!("out-{i}")),
            length: 4,
            share: true,
        }])
        .await
        .unwrap();
        let view = h.snapshot(task.id()).await.unwrap();
        assert_eq!(view.task.selected_size, Some(4));
        assert_eq!(view.task.paused, state == BtState::Paused);
        assert_eq!(h.network().usage().recent_dials, 0);
    }
    registry.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn invalid_cache_never_grants_locations_and_known_private_content_cannot_go_public() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    // 真实任务库在运行期间独占。离线制造三种错误记录和一份合法的私有内容。
    let mut external = b"d8:announce25:https://site.example/test".to_vec();
    external.extend_from_slice(&META[1..]);
    let private = b"d4:infod6:lengthi4e4:name1:x12:piece lengthi4e6:pieces20:123456789012345678907:privatei1eee";
    let private_hash = Torrent::parse(private).unwrap().info_hash_v1().unwrap();
    let cases = [
        ([2; 20], b"broken".as_slice()),
        ([3; 20], META),
        (magnet().info_hash_v1().unwrap(), external.as_slice()),
        (private_hash, private.as_slice()),
    ];
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    for (hash, bytes) in cases {
        db.execute(
            "INSERT INTO task_metadata(v1,exchange,fingerprint) VALUES(?1,?2,hex(?1))",
            rusqlite::params![hash, bytes],
        )
        .unwrap();
    }
    drop(db);
    let (h, worker) = open(&dir).await;
    for (hash, _) in cases {
        let source = BtSource::PublicMagnet {
            magnet: Magnet::parse(&format!("magnet:?xt=urn:btih:{}", hex::encode(hash))).unwrap(),
            directory: dir.path().into(),
        };
        let cached = source.cached_metadata(&h).await;
        if hash == private_hash {
            assert!(matches!(cached, Err(BtError::Private)));
        } else {
            assert!(matches!(
                cached,
                Err(BtError::Identity | BtError::Kernel(Error::InvalidStore))
            ));
        }
    }
    assert!(h.task_ids().await.unwrap().is_empty());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn explicit_only_hybrid_uses_declared_swarms_and_requires_address_authorization() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let mut config = config(Arc::new(AtomicBool::new(true)));
    config.tracker = None;
    let source = BtSource::PublicMagnet {
        magnet: Magnet::parse(&format!(
            "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}&x.pe=192.0.2.1:443",
            hex::encode([1; 20]),
            hex::encode([2; 32])
        ))
        .unwrap(),
        directory: dir.path().into(),
    };
    let explicit = config.validate(&source).unwrap();
    config.pex = None;
    assert!(matches!(
        config.validate(&source),
        Err(BtError::Unsupported)
    ));
    let Bound::Pending(pending) = source.attach(&h, None, false, None).await.unwrap() else {
        unreachable!()
    };
    let mut session = discovery::Session::public_magnet(&pending, LOCAL);
    let live = session.live(explicit.as_ref()).unwrap();
    let peers = live.peers(h.network().epoch(), 8);
    assert_eq!(peers.len(), 2);
    assert_eq!(peers[0].address(), peers[1].address());
    assert_eq!(peers[0].sources(), [Source::Explicit(Swarm::V1)]);
    assert_eq!(peers[1].sources(), [Source::Explicit(Swarm::V2)]);
    assert_eq!(h.network().usage().recent_dials, 0);
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn explicit_peers_share_limits_and_survive_layout_binding_but_not_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let allowed = Arc::new(AtomicBool::new(true));
    let config = config(allowed.clone());
    let source = BtSource::PublicMagnet {
        magnet: magnet(),
        directory: dir.path().into(),
    };
    let explicit = config.validate(&source).unwrap();
    let Bound::Pending(pending) = source.attach(&h, None, false, None).await.unwrap() else {
        unreachable!()
    };
    let mut session = discovery::Session::public_magnet(&pending, LOCAL);
    let live = session.live(explicit.as_ref()).unwrap();
    let epoch = h.network().epoch();
    assert_eq!(live.peers(epoch, 1).len(), 1);
    let peers = live.peers(epoch, 8);
    assert_eq!(
        peers.iter().map(|p| p.address().port()).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(peers[0].sources(), [Source::Explicit(Swarm::V1)]);
    allowed.store(false, Ordering::Relaxed);
    assert!(peers[0].sources().is_empty());
    assert!(live.peers(epoch, 8).is_empty());
    allowed.store(true, Ordering::Relaxed);
    drop(live);
    let entries = vec![Entry::Selected {
        path: dir.path().join("x"),
        length: 4,
        share: true,
    }];
    session
        .bind(Metadata::parse(META.into()).unwrap(), entries.clone())
        .await
        .unwrap();
    let epoch = h.network().epoch();
    let live = session.live(explicit.as_ref()).unwrap();
    let bound = live.peers(epoch, 8);
    assert_eq!(bound.len(), 2);
    let next = h.network().network_changed().unwrap();
    assert!(live.explicit_revoked());
    assert!(bound[0].sources().is_empty());
    drop(live);
    let fresh = session.live(explicit.as_ref()).unwrap().peers(next, 8);
    assert_eq!(fresh.len(), 2);
    drop(session);
    assert!(fresh[0].sources().is_empty());

    let restored = BtSource::BoundMagnet {
        magnet: magnet(),
        directory: dir.path().into(),
        torrent: Box::new(Torrent::parse(META).unwrap()),
        entries,
    };
    let hints = config.validate(&restored).unwrap();
    let Bound::Files(task) = restored
        .attach(&h, Some(pending.id()), false, None)
        .await
        .unwrap()
    else {
        unreachable!()
    };
    let mut session = discovery::Session::new(&task, LOCAL);
    assert_eq!(
        session.live(hints.as_ref()).unwrap().peers(next, 8).len(),
        2
    );
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn task_resume_skips_identical_writes_and_retries_failed_changes() {
    let dir = tempfile::tempdir().unwrap();
    let (h, worker) = open(&dir).await;
    let id = magnet().add(&h, dir.path(), true).await.unwrap().id();
    async fn load(h: &EngineHandle, id: TaskId) -> Arc<tracker::Plan> {
        tracker::Plan::load(
            h,
            id,
            false,
            None,
            vec![crate::bt::resume::TrackerSite::magnet(
                url::Url::parse("https://tracker.example/announce").unwrap(),
            )],
            None,
            [true, false],
        )
        .await
        .unwrap()
    }
    load(&h, id).await;
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER block_update BEFORE UPDATE ON task_resume
         BEGIN SELECT RAISE(ABORT, 'unexpected update'); END;",
    )
    .unwrap();
    drop(db);
    let (h, worker) = open(&dir).await;
    let plan = load(&h, id).await;
    plan.changed();
    plan.flush(&h, id).await.unwrap();
    assert!(plan.update(&h, id, vec![], Some(false)).await.is_err());
    // 写失败不能提前更新摘要，否则下一次同值更新会错误报告成功。
    assert!(plan.update(&h, id, vec![], Some(false)).await.is_err());
    assert!(plan.announce_after_complete());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
    let db = rusqlite::Connection::open(dir.path().join("kernel.db")).unwrap();
    db.execute_batch("DROP TRIGGER block_update").unwrap();
    drop(db);
    let (h, worker) = open(&dir).await;
    plan.update(&h, id, vec![], Some(false)).await.unwrap();
    assert!(!load(&h, id).await.announce_after_complete());
    h.shutdown().await.unwrap();
    worker.await.unwrap();
}
