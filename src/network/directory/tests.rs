//! 路径有各自的授权、限期和退避，来源额度只认同任务、同版本、同端点的候选。
use super::*;
use Registration::{BtV1, BtV2, Standard};

const A: TaskId = TaskId(1, 1);
const B: TaskId = TaskId(1, 2);
const TIME: Duration = Duration::from_secs(4);

fn spec(net: &Network, path: Path, scope: u64) -> SourceSpec {
    SourceSpec {
        epoch: net.epoch(),
        endpoint: Endpoint::Bt {
            swarm: [3; 32],
            verified: None,
        },
        scope,
        routes: vec![Route {
            path,
            address: ([127, 0, 0, 1], 6881).into(),
        }],
        expires: Instant::now() + TIME,
        private: false,
        invitation: None,
    }
}

#[tokio::test(start_paused = true)]
async fn route_cooldown_is_fixed_and_builtin_bt_never_exceeds_the_first_retry_step() {
    for kind in [Standard, BtV1, BtV2] {
        for base in [TIME, Duration::from_secs(60)] {
            let net = fixture::isolated(1, 3, TIME);
            let mut spec = spec(&net, Path::Tcp, 0);
            spec.expires = Instant::now() + Duration::from_secs(3600);
            let route = spec.routes[0];
            let key = net.register(A, Protocol::Bt, spec, false, kind).unwrap();
            let mut state = net.inner.lock().unwrap();
            let binding = state.sources.get_mut(&key).unwrap();
            let expected = if kind == Standard {
                base
            } else {
                base.min(Duration::from_secs(10))
            };
            for _ in 0..12 {
                binding.fail(route, base);
                assert_eq!(binding.cooldowns[&route], Instant::now() + expected);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn shares_only_quota_not_route_authority_or_retry_deadlines() {
    let net = fixture::isolated(1, 3, TIME);
    let add = |spec, kind| net.register(A, Protocol::Bt, spec, false, kind);
    let tcp = spec(&net, Path::Tcp, 0);
    let direct = spec(&net, Path::Utp, 2);
    let punch = spec(&net, Path::Utp, 6);
    let a = add(tcp.clone(), BtV1).unwrap();
    assert_eq!(add(tcp.clone(), BtV1), Ok(a));
    assert_eq!(add(tcp.clone(), Standard), Err(NetworkError::Capacity));
    assert_eq!(add(tcp.clone(), BtV2), Err(NetworkError::Capacity));
    let mut other = tcp.clone();
    other.routes[0].address.set_port(6882);
    assert_eq!(add(other, BtV1), Err(NetworkError::Capacity));
    let mut foreign = tcp.clone();
    foreign.endpoint = Endpoint::Bt {
        swarm: [4; 32],
        verified: None,
    };
    assert_eq!(add(foreign, BtV1), Err(NetworkError::Capacity));

    let b = add(direct.clone(), BtV1).unwrap();
    let c = add(punch.clone(), BtV1).unwrap();
    assert_eq!(net.sources(A), [a, b, c]);
    assert_eq!(a.peer(), b.peer());
    assert_eq!(a.peer(), c.peer());
    assert_eq!(net.usage().sources, 1);
    {
        let mut s = net.inner.lock().unwrap();
        let f = s.sources.get_mut(&b).unwrap();
        f.fail(direct.routes[0], TIME);
        assert_eq!(f.cooldowns.len(), 1);
        for (source, expected) in [(a, tcp.routes[0]), (c, punch.routes[0])] {
            let grant = s.sources.get(&source).unwrap();
            assert!(grant.cooldowns.is_empty());
            assert!(grant.spec.routes.as_slice() == [expected]);
        }
    }
    // 另一任务的完全相同地址不能推断为可信的跨任务身份。
    let other = net
        .register(B, Protocol::Bt, tcp.clone(), false, BtV1)
        .unwrap();
    assert_ne!(a.peer(), other.peer());
    assert_eq!(net.usage().sources, 2);
    net.suspend(a.peer().unwrap(), Instant::now() + TIME)
        .unwrap();
    for source in [a, b, c] {
        assert!(matches!(
            net.claim(source, Direction::Download, None),
            Err(NetworkError::RetryAt(_))
        ));
    }
    drop(net.claim(other, Direction::Download, None).unwrap());
    net.network_changed().unwrap();
    assert_eq!(net.usage().sources, 0);
    assert_eq!(add(tcp, BtV1), Err(NetworkError::Stale));
    assert_ne!(
        add(spec(&net, Path::Tcp, 0), BtV1).unwrap().peer(),
        a.peer()
    );
}

#[tokio::test(start_paused = true)]
async fn temporary_grant_and_held_expired_route_release_one_candidate_once() {
    let net = fixture::isolated(1, 2, TIME);
    let add = |spec, kind| net.register(A, Protocol::Bt, spec, false, kind);
    let a = add(spec(&net, Path::Tcp, 0), BtV1).unwrap();
    let b = add(spec(&net, Path::Utp, 2), BtV1).unwrap();
    assert_eq!(
        add(spec(&net, Path::Utp, 6), BtV1),
        Err(NetworkError::Capacity)
    );
    let held = net.claim(b, Direction::Download, None).unwrap();
    tokio::time::advance(TIME).await;
    assert_eq!(net.sources(A), [b]);
    assert!(net.stats(a).is_none());
    assert_eq!(
        net.claim(b, Direction::Download, None).err(),
        Some(NetworkError::Stale)
    );
    let c = add(spec(&net, Path::Utp, 6), BtV1).unwrap();
    assert_eq!(net.usage().sources, 1);
    net.retire_incoming(c);
    assert!(net.stats(c).is_none());
    assert_eq!(
        add(spec(&net, Path::Tcp, 0), BtV2),
        Err(NetworkError::Capacity)
    );
    drop(held);
    assert_eq!(net.usage().sources, 0);
    let new = add(spec(&net, Path::Tcp, 0), BtV2).unwrap();
    assert_ne!(new.peer(), a.peer());
    assert_eq!(net.usage().sources, 1);
}
