//! 同一任务可并存普通与 MSE 对端，不能串用握手状态或改变带宽及分享计量。
use super::*;
use download_kernel::bt::{Encryption, ModeCounts, Payload, Policy};

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[path = "../interop/reference.rs"]
pub(crate) mod reference;

fn settings(policy: Policy, payload: Payload, prefer_mse: bool) -> Config {
    Config {
        encryption: Encryption {
            policy,
            payload,
            prefer_mse,
        },
        ..config()
    }
}

pub(super) fn required() -> Config {
    settings(Policy::Required, Payload::Rc4Only, false)
}

const BLOCK: usize = 16384;
pub(super) fn content() -> Vec<u8> {
    (0..(3 * BLOCK + 39)).map(|n| (n % 251) as u8).collect()
}

pub(super) async fn seed(f: &Fixture, data: &[u8]) -> Task {
    let task = f.task(data, BLOCK).await;
    fill_seed(task, data).await
}

pub(super) async fn fill_seed(task: Task, data: &[u8]) -> Task {
    let (mut peer, job) = outbound(&task).await;
    start(&mut peer, 0xf0, 0).await;
    for (i, part) in data.chunks(BLOCK).enumerate() {
        assert_eq!(
            read(&mut peer).await,
            request(6, i as u32, 0, part.len() as u32)
        );
        send(&mut peer, &piece(i as u32, 0, part)).await;
        assert_eq!(read(&mut peer).await, [4, 0, 0, 0, i as u8]);
    }
    assert_eq!(read(&mut peer).await, [3]);
    drop(peer);
    job.await.unwrap().unwrap();
    task
}

fn counts(mode: u8) -> ModeCounts {
    ModeCounts {
        plain: u64::from(mode == 0),
        mse_plaintext: u64::from(mode == 1),
        mse_rc4: u64::from(mode == 2),
        incomplete: 0,
    }
}

#[tokio::test]
async fn both_directions_classify_once_and_only_count_real_bytes() {
    let data = content();
    for (mode, policy, payload) in [
        (0, Policy::Disabled, Payload::PreferPlaintext),
        (1, Policy::Allowed, Payload::PreferPlaintext),
        (2, Policy::Required, Payload::Rc4Only),
        (2, Policy::Allowed, Payload::PreferRc4),
    ] {
        let a = Fixture::new().await;
        let b = Fixture::new().await;
        let source = seed(&a, &data).await;
        let dest = b.task(&data, BLOCK).await;
        let cfg = settings(policy, payload, true);
        transfer_with(&source, &dest, &b.h, cfg, cfg, None).await;
        assert_eq!(a.h.bt_handshakes().incoming, counts(mode));
        assert_eq!(b.h.bt_handshakes().outgoing, counts(mode));
        assert_eq!(dest.received_only_via_mse(), mode != 0);
        assert!(!source.received_only_via_mse());
        assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
        let n = data.len() as u128;
        assert_eq!(
            a.h.bandwidth().usage(Scope::Direction(Upload)).transferred,
            n
        );
        assert_eq!(b.h.bandwidth().usage(Scope::Direction(Down)).transferred, n);
        assert_eq!(a.h.snapshot(source.id()).await.unwrap().task.uploaded, n);
        a.close().await;
        b.close().await;
    }
}

async fn dial(task: &Task, cfg: Config) -> (TcpListener, TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = l.local_addr().unwrap();
    let task = task.clone();
    let job = tokio::spawn(async move { task.connect(address, cfg, Instant::now() + TIME).await });
    let (s, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    (l, s, job)
}

async fn incoming(task: &Task, cfg: Config) -> (TcpStream, Job) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    let (socket, _) = l.accept().await.unwrap();
    let task = task.clone();
    let job = tokio::spawn(async move { task.accept(socket, cfg, Instant::now() + TIME).await });
    (s, job)
}

#[tokio::test]
async fn mse_timeout_or_disconnect_retries_plaintext_once_on_a_fresh_connection() {
    // Transmission #6942。只在新连接发普通握手。两次尝试都计入拨号与统计。
    for stall in [false, true] {
        let f = Fixture::new().await;
        let task = f.task(b"abcd", 4).await;
        let mut cfg = settings(Policy::Allowed, Payload::PreferPlaintext, true);
        cfg.idle_timeout = Duration::from_millis(500);
        let (l, mut first, job) = dial(&task, cfg).await;
        first.read_exact(&mut [0; 96]).await.unwrap();
        if !stall {
            first.shutdown().await.unwrap();
        }
        let (mut peer, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
        let hash = task.torrent().info_hash();
        let mut raw = [0; 68];
        peer.read_exact(&mut raw).await.unwrap();
        assert_eq!(raw.as_slice(), extended(hash, OUR));
        // Transmission #6913。握手应答、位图和 unchoke 合并到同一次写入。
        let mut reply = handshake(hash, THEIR);
        reply.extend([0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1]);
        peer.write_all(&reply).await.unwrap();
        assert_eq!(read(&mut peer).await, [5, 0]);
        assert_eq!(read(&mut peer).await, [2]);
        assert_eq!(read(&mut peer).await, request(6, 0, 0, 4));
        send(&mut peer, &piece(0, 0, b"abcd")).await;
        assert_eq!(read(&mut peer).await, [4, 0, 0, 0, 0]);
        assert_eq!(read(&mut peer).await, [3]);
        drop(peer);
        job.await.unwrap().unwrap();
        assert_eq!(
            f.h.bt_handshakes().outgoing,
            ModeCounts {
                incomplete: 1,
                ..counts(0)
            }
        );
        assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), b"abcd");
        f.close().await;
    }
}

#[tokio::test]
async fn plain_first_can_retry_mse_but_never_creates_a_third_socket() {
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    let (l, mut first, job) = dial(&task, config()).await;
    let mut raw = [0; 68];
    first.read_exact(&mut raw).await.unwrap();
    assert_eq!(raw.as_slice(), extended(task.torrent().info_hash(), OUR));
    drop(first);
    let (mut second, _) = timeout(TIME, l.accept()).await.unwrap().unwrap();
    second.read_exact(&mut [0; 96]).await.unwrap();
    drop(second);
    tokio::select! {
        biased;
        _ = l.accept() => panic!("同一来源发起了第三次握手"),
        result = job => assert!(result.unwrap().is_err()),
    }
    assert_eq!(
        f.h.bt_handshakes().outgoing,
        ModeCounts {
            incomplete: 2,
            ..Default::default()
        }
    );
    f.close().await;
}

#[tokio::test]
async fn forced_and_disabled_modes_refuse_incompatible_inbound_and_never_retry_outbound() {
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    let plain = settings(Policy::Disabled, Payload::PreferPlaintext, true);
    for (cfg, bad, n) in [
        (required(), handshake(task.torrent().info_hash(), THEIR), 96),
        (plain, vec![7; 96], 68),
    ] {
        let (mut peer, job) = incoming(&task, cfg).await;
        peer.write_all(&bad).await.unwrap();
        assert_eq!(job.await.unwrap(), Err(BtError::Encryption));
        let (l, mut peer, job) = dial(&task, cfg).await;
        peer.read_exact(&mut vec![0; n]).await.unwrap();
        drop(peer);
        tokio::select! {
            biased;
            _ = l.accept() => panic!("握手策略不允许重拨"),
            result = job => assert!(result.unwrap().is_err()),
        }
    }
    let counts = ModeCounts {
        incomplete: 2,
        ..Default::default()
    };
    assert_eq!(f.h.bt_handshakes().outgoing, counts);
    assert_eq!(f.h.bt_handshakes().incoming, counts);
    f.close().await;
}

#[tokio::test]
async fn invalid_public_key_or_peer_id_cannot_trigger_fallback() {
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    for mse in [true, false] {
        let cfg = settings(Policy::Allowed, Payload::PreferPlaintext, mse);
        let (l, mut s, job) = dial(&task, cfg).await;
        s.read_exact(&mut vec![0; if mse { 96 } else { 68 }])
            .await
            .unwrap();
        let invalid = if mse {
            vec![0; 96]
        } else {
            handshake(task.torrent().info_hash(), OUR)
        };
        s.write_all(&invalid).await.unwrap();
        tokio::select! {
            biased;
            _ = l.accept() => panic!("非法密钥或身份不允许回退"),
            result = job => assert!(result.unwrap().is_err()),
        }
    }
    assert_eq!(f.h.bt_handshakes().outgoing.incomplete, 2);
    f.close().await;
}

#[tokio::test]
async fn fallback_respects_dial_rate_and_pause_cancels_handshake() {
    use download_kernel::network::{NetworkError, Policy as NetworkPolicy};
    for pause in [false, true] {
        let f = Fixture::new().await;
        let mut limits = common::limits();
        limits.dials_per_second = 1;
        f.h.network()
            .configure(limits, NetworkPolicy::default())
            .unwrap();
        let task = f.task(b"abcd", 4).await;
        let (l, mut peer, job) = dial(
            &task,
            settings(Policy::Allowed, Payload::PreferPlaintext, true),
        )
        .await;
        peer.read_exact(&mut [0; 96]).await.unwrap();
        if pause {
            let ticket =
                f.h.submit(Command::Pause(Target::Task(task.id())))
                    .await
                    .unwrap();
            timeout(TIME, ticket.wait()).await.unwrap().unwrap();
        } else {
            peer.shutdown().await.unwrap();
        }
        let result = tokio::select! {
            biased;
            _ = l.accept() => panic!("暂停或拨号受限时不得再次连接"),
            result = job => result.unwrap(),
        };
        if pause {
            assert!(result.is_err());
            assert!(f.h.snapshot(task.id()).await.unwrap().task.paused);
        } else {
            assert_eq!(result, Err(BtError::Network(NetworkError::Capacity)));
        }
        timeout(TIME, async {
            while f.h.bt_handshakes().outgoing.incomplete == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(f.h.bt_handshakes().outgoing.incomplete, 1);
        f.close().await;
    }
}

#[tokio::test]
async fn encrypted_body_waits_for_shared_tokens_and_resumes_on_hot_change() {
    use download_kernel::Limit;
    let data = content();
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let source = seed(&a, &data).await;
    let dest = b.task(&data, BLOCK).await;
    let bw = a.h.bandwidth();
    let scope = Scope::Direction(Upload);
    bw.set_limit(
        scope,
        Limit::Rate {
            bytes_per_second: 1.try_into().unwrap(),
            burst: 1.try_into().unwrap(),
        },
    );
    let release = async {
        timeout(TIME, async {
            while bw.waiting(scope) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(a.h.bt_handshakes().incoming.mse_rc4, 1);
        assert!(bw.usage(scope).transferred < BLOCK as u128);
        bw.set_limit(scope, Limit::Unlimited);
    };
    tokio::join!(
        release,
        transfer_with(&source, &dest, &b.h, required(), required(), None)
    );
    assert_eq!(bw.usage(scope).transferred, data.len() as u128);
    assert_eq!(bw.waiting(scope), 0);
    assert_eq!(fs::read(b.dir.path().join("out")).unwrap(), data);
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn local_control_budget_timeout_never_opens_a_fallback_socket() {
    use download_kernel::ControlBudget;
    use tokio_util::sync::CancellationToken;
    let f = Fixture::new().await;
    let task = f.task(b"abcd", 4).await;
    let bw = f.h.bandwidth();
    let mut budget = ControlBudget {
        bytes_per_second: 1000000.try_into().unwrap(),
        burst_bytes: 1024.try_into().unwrap(),
        messages_per_second: 1000.try_into().unwrap(),
        burst_messages: 2.try_into().unwrap(),
        max_message: 1024.try_into().unwrap(),
        max_waiters: 2.try_into().unwrap(),
    };
    // 冻结清空和换速之间的时钟，防止系统调度间隙让旧速率补满令牌。
    tokio::time::pause();
    bw.set_control(Upload, budget).unwrap();
    bw.control_message(Upload, 1024, &CancellationToken::new(), || Ok(()))
        .await
        .unwrap();
    budget.bytes_per_second = 1.try_into().unwrap();
    budget.messages_per_second = 1.try_into().unwrap();
    bw.set_control(Upload, budget).unwrap();
    tokio::time::resume();
    let mut cfg = config();
    cfg.idle_timeout = Duration::from_millis(200);
    let (l, mut peer, job) = dial(&task, cfg).await;
    tokio::select! {
        biased;
        _ = l.accept() => panic!("本地预算不足不允许重拨"),
        result = job => assert!(result.unwrap().is_err()),
    }
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(bw.control_usage(Upload).waiting, 0);
    assert_eq!(f.h.bt_handshakes().outgoing.incomplete, 1);
    f.close().await;
}
