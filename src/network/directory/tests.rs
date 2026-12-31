//! TCP 来源按任务和地址去重，独立授权分别计费。
use super::*;
use Registration::{Bt, Standard};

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
    for kind in [Standard, Bt] {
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
async fn tcp_registration_deduplicates_only_within_the_same_task_and_scope() {
    let net = fixture::isolated(1, 3, TIME);
    let add = |spec, kind| net.register(A, Protocol::Bt, spec, false, kind);
    let tcp = spec(&net, Path::Tcp, 0);
    let a = add(tcp.clone(), Bt).unwrap();
    assert_eq!(add(tcp.clone(), Bt), Ok(a));
    assert_eq!(add(tcp.clone(), Standard), Err(NetworkError::Capacity));

    assert_eq!(
        add(spec(&net, Path::Tcp, 1), Bt),
        Err(NetworkError::Capacity)
    );
    let mut other = tcp.clone();
    other.routes[0].address.set_port(6882);
    assert_eq!(add(other, Bt), Err(NetworkError::Capacity));
    let mut foreign = tcp.clone();
    foreign.endpoint = Endpoint::Bt {
        swarm: [4; 32],
        verified: None,
    };
    assert_eq!(add(foreign, Bt), Err(NetworkError::Capacity));

    // 另一任务的完全相同地址不能推断为可信的跨任务身份。
    let other = net
        .register(B, Protocol::Bt, tcp.clone(), false, Bt)
        .unwrap();
    assert_ne!(a.peer(), other.peer());
    assert_eq!(net.usage().sources, 2);
    net.suspend(a.peer().unwrap(), Instant::now() + TIME)
        .unwrap();
    assert!(matches!(
        net.claim(a, Direction::Download, None),
        Err(NetworkError::RetryAt(_))
    ));
    drop(net.claim(other, Direction::Download, None).unwrap());
    net.network_changed().unwrap();
    assert_eq!(net.usage().sources, 0);
    assert_eq!(add(tcp, Bt), Err(NetworkError::Stale));
    assert_ne!(add(spec(&net, Path::Tcp, 0), Bt).unwrap().peer(), a.peer());
}

#[tokio::test(start_paused = true)]
async fn held_expired_route_releases_capacity_on_drop() {
    let net = fixture::isolated(1, 2, TIME);
    let add = |spec, kind| net.register(A, Protocol::Bt, spec, false, kind);
    let a = add(spec(&net, Path::Tcp, 0), Bt).unwrap();
    let held = net.claim(a, Direction::Download, None).unwrap();
    tokio::time::advance(TIME).await;
    assert_eq!(net.sources(A), [a]);
    assert_eq!(
        net.claim(a, Direction::Download, None).err(),
        Some(NetworkError::Stale)
    );
    assert_eq!(
        add(spec(&net, Path::Tcp, 0), Standard),
        Err(NetworkError::Capacity)
    );
    drop(held);
    assert_eq!(net.usage().sources, 0);
    let new = add(spec(&net, Path::Tcp, 0), Bt).unwrap();
    assert_ne!(new.peer(), a.peer());
    assert_eq!(net.usage().sources, 1);
}
