//! 三个内核实例只靠一条已有连接交换真实来源。中间节点不允许下载正文。
use super::*;
const HUB: [u8; 20] = [3; 20];

fn encrypted(local: [u8; 20], remote: [u8; 20]) -> Config {
    Config {
        peer_id: local,
        expected_peer: Some(remote),
        ..mse::required()
    }
}
fn accept(listener: Arc<TcpListener>, task: Task, id: [u8; 20], remote: [u8; 20]) -> Job {
    tokio::spawn(async move {
        let (s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
        task.accept(s, encrypted(id, remote), Instant::now() + TIME)
            .await
    })
}
async fn transfer(version: Swarm) {
    let server = Fixture::new().await;
    let middle = Fixture::new().await;
    let client = Fixture::new().await;
    let (source, data) = match version {
        Swarm::V1 => {
            let data = mse::content();
            (mse::seed(&server, &data).await, data)
        }
        Swarm::V2 => v2::dht_seed(&server).await,
    };
    async fn attach(f: &Fixture, version: Swarm, data: &[u8]) -> Task {
        match version {
            Swarm::V1 => f.task(data, 16384).await,
            Swarm::V2 => v2::discovery_task(f).await,
        }
    }
    let relay = attach(&middle, version, &data).await;
    let receiver = attach(&client, version, &data).await;
    stop_on_completion(&receiver, &client.h).await;
    middle
        .h
        .bandwidth()
        .set_limit(Scope::Direction(Down), Limit::Blocked);
    let seeds = Arc::new(tracker::server().await);
    let hubs = Arc::new(tracker::server().await);
    let endpoint = seeds.local_addr().unwrap();
    let entry = hubs.local_addr().unwrap();
    let _hub = Session::new(
        &relay,
        Settings {
            peer_id: HUB,
            port: entry.port().try_into().ok(),
            forward: Arc::new(|a, b| a.ip().is_loopback() && b.ip().is_loopback()),
            ..settings()
        },
    )
    .await
    .unwrap();
    let mut exchange = Session::new(
        &receiver,
        Settings {
            peer_id: THEIR,
            port: None,
            ..settings()
        },
    )
    .await
    .unwrap();
    let handshakes = crate::observe_handshakes();
    let seed_upload = accept(seeds.clone(), source.clone(), OUR, HUB);
    let first = relay.clone();
    let hub_to_seed = tokio::spawn(async move {
        first
            .connect(endpoint, encrypted(HUB, OUR), Instant::now() + TIME)
            .await
    });
    let hub_in = accept(hubs, relay.clone(), HUB, THEIR);
    let sink = receiver.clone();
    let to_hub = tokio::spawn(async move {
        sink.connect(entry, encrypted(THEIR, HUB), Instant::now() + TIME)
            .await
    });
    let peer = candidates(&mut exchange, 1).await.pop().unwrap();
    assert_eq!(peer.address(), endpoint);
    assert_eq!(peer.swarm(), version);
    assert_eq!(handshakes("Rc4"), (2, 2));
    let second = accept(seeds, source, OUR, THEIR);
    peer.connect(encrypted(THEIR, OUR), Instant::now() + TIME)
        .await
        .unwrap();
    assert_eq!(fs::read(client.dir.path().join("out")).unwrap(), data);
    assert_eq!(handshakes("Rc4"), (1, 1));
    assert_eq!(
        middle
            .h
            .bandwidth()
            .usage(Scope::Direction(Down))
            .transferred,
        0
    );
    command(&middle, Command::Pause(Target::Task(relay.id()))).await;
    for job in [seed_upload, hub_to_seed, hub_in, to_hub, second] {
        let result = timeout(TIME, job).await.unwrap().unwrap();
        assert!(
            matches!(result, Ok(()) | Err(BtError::Cancelled)),
            "{result:?}"
        );
    }
    client.close().await;
    middle.close().await;
    server.close().await;
}

#[tokio::test]
async fn v1_mse_download_from_exchanged_endpoint() {
    transfer(Swarm::V1).await;
}
#[tokio::test]
async fn v2_mse_download_from_exchanged_endpoint() {
    transfer(Swarm::V2).await;
}
