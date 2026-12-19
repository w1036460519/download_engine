//! 虚拟时钟覆盖登录超时、空闲保活与短连接退避。
use super::*;
use download_kernel::network::NetworkError;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn welcome_does_not_extend_login_and_partial_frames_have_a_deadline() {
    let f = Fixture::new().await;
    let l = listen().await;
    let c = Client::start(&f.h, settings(&l)).await.unwrap();
    let mut s = login(&l).await;
    elapse(8).await;
    s.write_all(&packet(BASE, 0x38, &[0, 0])).await.unwrap();
    timeout(common::TIME, async {
        while f.h.bandwidth().control_usage(Down).messages.transferred != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(c.snapshot(), State::LoggingIn(_)));
    elapse(3).await;
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Timeout,
                ..
            }
        )
    })
    .await;
    eof(&mut s).await;
    elapse(2).await;
    let (mut s, _) = accept(&l, &c).await;
    s.write_all(&packet(BASE, 0x34, &[0; 8])[..6])
        .await
        .unwrap();
    timeout(common::TIME, async {
        while f.h.bandwidth().control_usage(Down).messages.transferred != 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    elapse(11).await;
    wait(&c, |s| {
        matches!(
            s,
            State::Waiting {
                reason: Ed2kError::Timeout,
                ..
            }
        )
    })
    .await;
    eof(&mut s).await;
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn idle_empty_offers_reset_on_traffic_and_do_not_need_a_reply() {
    let f = Fixture::new().await;
    let l = listen().await;
    let mut cfg = settings(&l);
    cfg.keep_alive = Some(Duration::from_secs(60));
    let c = Client::start(&f.h, cfg).await.unwrap();
    let (mut s, session) = accept(&l, &c).await;
    elapse(45).await;
    s.write_all(&packet(BASE, 0x34, &[1; 8])).await.unwrap();
    wait(
        &c,
        |s| matches!(s, State::Online(v) if v.statistics.is_some()),
    )
    .await;
    elapse(20).await;
    assert_eq!(
        f.h.bandwidth().control_usage(Upload).messages.transferred,
        1
    );
    elapse(41).await;
    assert_eq!(read(&mut s).await, (BASE, 0x15, vec![0; 4]));
    elapse(61).await;
    assert_eq!(read(&mut s).await, (BASE, 0x15, vec![0; 4]));
    assert_eq!(online(&c).await.generation, session.generation);
    assert_eq!(f.h.bandwidth().usage(Scope::Combined).transferred, 0);
    c.shutdown().await;
    f.close().await;
}

#[tokio::test]
async fn quick_disconnects_back_off_per_endpoint_and_recheck_address_authorization() {
    let f = Fixture::new().await;
    let l = listen().await;
    let mut cfg = settings(&l);
    let allowed = Arc::new(AtomicBool::new(true));
    let permission = allowed.clone();
    cfg.allow = Arc::new(move |_| permission.load(Ordering::Acquire));
    let c = Client::start(&f.h, cfg).await.unwrap();
    for (index, seconds) in [1, 2, 4, 1].into_iter().enumerate() {
        let (s, session) = accept(&l, &c).await;
        assert_eq!(session.flags, 0);
        assert!(session.statistics.is_none());
        if seconds == 4 {
            // 第三次断线前仍为短连接，第四次维持满一分钟后才清除前面的惩罚。
            allowed.store(false, Ordering::Release);
        }
        if index == 3 {
            elapse(61).await;
        }
        let at = Instant::now();
        drop(s);
        let State::Waiting { retry_at, .. } =
            wait(&c, |s| matches!(s, State::Waiting { .. })).await
        else {
            unreachable!()
        };
        assert!(retry_at >= at + Duration::from_secs(seconds));
        assert!(retry_at <= Instant::now() + Duration::from_millis(1250 * seconds));
        assert!(!f.h.network().usage().ed2k_server);
        if index == 3 {
            break;
        }
        elapse(2 * seconds).await;
        if seconds == 4 {
            wait(&c, |s| {
                matches!(
                    s,
                    State::Waiting {
                        reason: Ed2kError::Network(NetworkError::Policy),
                        ..
                    }
                )
            })
            .await;
            assert_eq!(f.h.network().usage().recent_dials, 0);
            allowed.store(true, Ordering::Release);
            elapse(2).await;
        }
    }
    c.shutdown().await;
    f.close().await;
}
