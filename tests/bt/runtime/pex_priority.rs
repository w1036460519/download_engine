//! Tracker 已有候选后来收到 PEX 引荐时，不能继续排在所有早到地址之后。
use super::*;

#[tokio::test]
async fn one_free_slot_prefers_a_new_referral_then_returns_to_tracker_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let app = open(&dir).await;
    let site = server().await;
    let mut listeners = [
        server().await,
        server().await,
        server().await,
        server().await,
        server().await,
    ];
    listeners.sort_by_key(|s| s.local_addr().unwrap());
    let addresses: Vec<_> = listeners
        .iter()
        .flat_map(|s| compact(s.local_addr().unwrap()))
        .collect();
    let [intro, first, held, ordinary, target] = listeners;
    let cfg = BtConfig {
        connection: Config {
            expected_peer: None,
            ..config()
        },
        pex: Some(pex::settings()),
        ..settings()
    };
    let mut task = app
        .add_bt(source(&dir, &site, false), Arc::new(cfg), false)
        .await
        .unwrap();
    assert!(
        reply(&site, &response(&addresses))
            .await
            .contains("event=started")
    );
    let hash = tracker::torrent(&[endpoint(&site)], false).info_hash();

    // 单任务上限为三条。同一批里的普通地址和 C 都还在队列里。
    // 先完成待释放连接的握手，避免中途断开触发 MSE 重试并继续占用名额。
    let (mut b, _) = timeout(TIME, intro.accept()).await.unwrap().unwrap();
    let mut first = socket(&first, hash).await;
    assert_eq!(read(&mut first).await, [5, 0]);
    let (_held, _) = timeout(TIME, held.accept()).await.unwrap().unwrap();
    let mut buf = [0; 68];
    timeout(TIME, b.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf.as_slice(), extended(hash, OUR));
    b.write_all(&extended(hash, [3; 20])).await.unwrap();
    assert!(read(&mut b).await.windows(11).any(|w| w == b"6:ut_pexi2e"));
    assert_eq!(read(&mut b).await, [5, 0]);
    pex::report(&mut b, target.local_addr().unwrap()).await;
    tokio::join!(quiet(&target), quiet(&ordinary));

    // 仅放开一条连接，C 的地址排序更靠后，但新引荐应先获得机会。
    drop(first);
    let mut c = socket(&target, hash).await;
    assert_eq!(read(&mut c).await, [5, 0]);
    quiet(&ordinary).await;
    drop(c);
    let mut next = socket(&ordinary, hash).await;
    assert_eq!(read(&mut next).await, [5, 0]);
    command(&app, Command::Remove(task.id())).await;
    wait(&mut task, BtState::Removed).await;
    assert_eq!(
        app.management().session().await.unwrap().network.connected,
        0
    );
    app.shutdown().await.unwrap();
}
