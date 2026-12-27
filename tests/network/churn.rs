//! 在模拟时钟下批量登记和过期，使用系统单调时钟记录实际查询耗时。
use super::*;

fn measure(label: &str, mut times: Vec<Duration>) {
    times.sort_unstable();
    eprintln!(
        "{label} n={} p50={:?} p95={:?}",
        times.len(),
        times[times.len() / 2],
        times[times.len() * 95 / 100]
    );
}

#[tokio::test(start_paused = true)]
async fn expired_sources_release_capacity_but_keep_held_channels_and_renewals() {
    let count = 2048;
    let mut l = limits();
    l.sources = count / 2;
    l.task_streams = 128;
    let (h, w) = start(l, policy());
    let net = h.network();
    let a = task(&h, Bt, "swarm").await;
    let b = task(&h, Ed2k, "file").await;
    let mut held = Vec::new();
    let mut registration = Vec::new();
    for i in 0..count {
        let (id, protocol) = if i % 2 == 0 { (a, Bt) } else { (b, Ed2k) };
        let mut candidate = spec(protocol, 1);
        candidate.scope = i as u64;
        let t = std::time::Instant::now();
        let src = source(&h, id, candidate).await;
        registration.push(t.elapsed());
        if i < 128 {
            held.push(channel(&h, src).await);
        }
    }
    measure("register", registration);
    assert_eq!(net.usage().sources, count);
    let mut usage = Vec::new();
    for _ in 0..512 {
        let t = std::time::Instant::now();
        let u = net.usage();
        usage.push(t.elapsed());
        assert_eq!(u.streams, held.len());
    }
    measure("usage", usage);
    let mut renewed = spec(Bt, 1);
    renewed.scope = 512;
    renewed.expires += Duration::from_secs(30);
    let survivor = source(&h, a, renewed).await;
    advance(Duration::from_secs(91)).await;
    let t = std::time::Instant::now();
    let live = net.sources(a);
    eprintln!("first sweep {:?}", t.elapsed());
    assert_eq!(live.len(), 65);
    assert!(live.contains(&survivor));
    assert_eq!(net.sources(b).len(), 64);
    assert_eq!(net.usage().sources, 129);
    drop(held);
    assert_eq!(net.sources(a), vec![survivor]);
    assert!(net.sources(b).is_empty());
    let new = source(&h, b, spec(Ed2k, 3)).await;
    advance(Duration::from_secs(30)).await;
    assert!(net.sources(a).is_empty());
    assert_eq!(net.sources(b), vec![new]);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn mixed_connections_obey_one_physical_cap_even_with_unaccepted_sockets() {
    let mut l = limits();
    l.connections = 2;
    l.callback_reserve = 0;
    let (h, w) = start(l, policy());
    let net = h.network();
    let bt = task(&h, Bt, "bt").await;
    let ed = task(&h, Ed2k, "ed").await;
    let a = channel(&h, source(&h, bt, spec(Bt, 1)).await).await;
    let b = channel(&h, source(&h, ed, spec(Ed2k, 2)).await).await;
    let driver = Driver::script([]);
    let first = a.connect(driver.clone(), None).await.unwrap();
    let handshake = net.inbound(addr(3), None).unwrap();
    let report = net.usage();
    assert_eq!(
        (report.occupied, report.connected, report.inbound),
        (2, 1, 1)
    );
    assert_eq!(
        b.connect(driver.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(driver.count(), 1);
    assert_eq!(net.usage().recent_dials, 1);
    advance(l.attempt_timeout).await;
    assert_eq!(net.usage().occupied, 1);
    assert!(handshake.cancellation().is_cancelled());
    b.connect(driver.clone(), None).await.unwrap();
    assert_eq!(a.connection(), Some(first));
    assert_eq!(net.usage().occupied, 2);
    assert_eq!(
        net.inbound(addr(4), None).err(),
        Some(NetworkError::Capacity)
    );
    drop((a, b, handshake));
    assert_eq!(net.usage().occupied, 0);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn expired_source_is_freed_only_after_both_directions_and_last_clone_exit() {
    let mut l = limits();
    l.sources = 1;
    let (h, w) = start(l, policy());
    let net = h.network();
    let id = task(&h, Ed2k, "file").await;
    let src = source(&h, id, spec(Ed2k, 1)).await;
    let lease = h.download_ready(id).await.unwrap();
    h.verified(&lease, 0..32).await.unwrap();
    drop(lease);
    let read = channel(&h, src).await;
    let write = h.channel(src, Upload).await.unwrap();
    let clone = write.clone();
    drop((read, write));
    advance(Duration::from_secs(90)).await;
    assert_eq!(net.sources(id), vec![src]);
    assert_eq!(
        h.channel(src, Download).await.err(),
        Some(NetworkError::Stale)
    );
    assert_eq!(
        h.register_source(id, spec(Ed2k, 2)).await,
        Err(NetworkError::Capacity)
    );
    drop(clone);
    assert_eq!(net.usage().sources, 0);
    let next = source(&h, id, spec(Ed2k, 2)).await;
    assert_ne!(src, next);
    let open = channel(&h, next).await;
    net.network_changed().unwrap();
    drop(open);
    assert_eq!(net.usage().sources, 0);
    close(h, w).await;
}

#[tokio::test(start_paused = true)]
async fn mass_resume_and_network_rotation_never_reset_the_shared_dial_window() {
    let mut l = limits();
    l.dials_per_second = 8;
    l.dialing = 48; // 单独验证每秒拨号数，不让并发上限先截断本轮。
    l.connections = 64;
    let (h, w) = start(l, policy());
    let net = h.network();
    let mut jobs = Vec::new();
    for n in 1..=48 {
        let protocol = if n % 2 == 0 { Bt } else { Ed2k };
        let id = task(&h, protocol, &format!("task-{n}")).await;
        jobs.push((id, spec(protocol, n)));
    }
    apply(&h, Command::Pause(Target::All)).await;
    apply(&h, Command::Resume(Target::All)).await;
    let driver = Driver::script([]);
    let mut channels = Vec::new();
    for (id, candidate) in &jobs {
        let src = source(&h, *id, candidate.clone()).await;
        channels.push(channel(&h, src).await);
    }
    let mut attempts = Vec::new();
    for c in &channels {
        attempts.push(races::dial(c, driver.clone(), None));
    }
    let mut admitted = 0;
    for job in attempts {
        match job.await.unwrap() {
            Ok(_) => admitted += 1,
            Err(NetworkError::Capacity) => (),
            r => panic!("意外拨号结果 {r:?}"),
        }
    }
    assert_eq!((admitted, driver.count(), net.usage().occupied), (8, 8, 8));
    let epoch = net.network_changed().unwrap();
    assert!(channels.iter().all(ChannelLease::is_cancelled));
    drop(channels);
    assert_eq!(net.usage().occupied, 0);
    let (id, mut spec) = jobs.pop().unwrap();
    spec.epoch = epoch;
    let c = channel(&h, source(&h, id, spec).await).await;
    advance(Duration::from_millis(999)).await;
    assert_eq!(
        c.connect(driver.clone(), None).await,
        Err(NetworkError::Capacity)
    );
    assert_eq!(driver.count(), 8);
    advance(Duration::from_millis(1)).await;
    c.connect(driver.clone(), None).await.unwrap();
    assert_eq!((driver.count(), net.usage().recent_dials), (9, 1));
    drop(c);
    close(h, w).await;
}

/// 只使用内存握手，分批拨号后同时持有全部连接。每次换网都复用十个 BT 任务和一个 ED2K 任务，
/// 让上代来源、连接或计数残留在下一轮实际阻塞准入。
#[tokio::test(start_paused = true)]
async fn full_pool_reclaims_every_slot_across_network_rotations() {
    let mut l = limits();
    l.connections = 200;
    l.per_task = 20;
    l.task_streams = 32;
    l.sources = 32;
    l.dialing = 200;
    l.dials_per_second = 20;
    l.callback_reserve = 0;
    let (h, w) = start(l, policy());
    let net = h.network();
    let mut tasks = Vec::new();
    for i in 0..11 {
        let protocol = if i < 10 { Bt } else { Ed2k };
        tasks.push((task(&h, protocol, &format!("pool-{i}")).await, protocol));
    }
    let mut epoch = net.usage().epoch;
    for round in 0..stress::rounds() {
        // 开启 ED2K 入站时预留两个回调，其他普通连接不得占用。
        l.callback_reserve = (round % 2) * 2;
        assert_eq!(net.configure(l, policy()).unwrap(), epoch);
        let capacity = l.connections - l.callback_reserve;
        let mut leases = Vec::with_capacity(capacity);
        let driver = Driver::script([]);
        for i in 0..capacity {
            if i % l.dials_per_second == 0 {
                advance(Duration::from_secs(1)).await;
            }
            // 每个 BT 任务占满 19 个 Peer，剩余位置交给 ED2K。
            let (id, protocol) = tasks[i / 19];
            let mut candidate = spec(protocol, (i + 1) as u8);
            candidate.epoch = epoch;
            let lease = channel(&h, source(&h, id, candidate).await).await;
            lease.connect(driver.clone(), None).await.unwrap();
            leases.push(lease);
        }
        let u = net.usage();
        assert_eq!(
            (u.occupied, u.connected, u.sources, u.streams),
            (capacity, capacity, capacity, capacity)
        );
        assert_eq!(
            net.inbound(addr(201), None).err(),
            Some(NetworkError::Capacity)
        );
        assert_eq!(driver.count(), capacity);

        epoch = net.network_changed().unwrap();
        assert!(leases.iter().all(ChannelLease::is_cancelled));
        drop(leases);
        stress::assert_drained(&h).await;
        assert_eq!(net.usage().sources, 0);
    }
    close(h, w).await;
}
