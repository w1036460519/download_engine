//! 保留同一用户的两条独立路径。回环索引不掌握下载端的内部节点句柄。
use super::*;
use crate::runtime as app;
use download_kernel::runtime::{Ed2kCallback, Ed2kConfig, Ed2kKad, Ed2kState};

async fn datagram(socket: &UdpSocket) -> (Vec<u8>, SocketAddr) {
    let mut buf = [0; 512];
    let (n, addr) = timeout(common::TIME, socket.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    (buf[..n].to_vec(), addr)
}

#[tokio::test]
async fn runtime_retries_same_kad_user_through_buddy_after_direct_callback_fails() {
    let dir = tempfile::tempdir().unwrap();
    let rt = app::open(&dir).await;
    let index = UdpSocket::bind(listen()).await.unwrap();
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let via = UdpSocket::bind(listen()).await.unwrap();
    let listener = Arc::new(TcpListener::bind(listen()).await.unwrap());
    let port = tcp(&listener).port().try_into().unwrap();
    let connection = Config {
        port,
        expected_user: None,
        ..config()
    };
    let seed = TcpListener::bind(listen()).await.unwrap();
    let proof_cfg = Ed2kConfig {
        connection,
        direct: vec![tcp(&seed)],
        ..app::settings()
    };
    let mut proof = rt
        .add_ed2k(
            app::link(b"proof"),
            dir.path().join("proof"),
            Arc::new(proof_cfg),
            false,
        )
        .await
        .unwrap();
    app::serve(&seed, b"proof").await;
    app::wait(&mut proof, Ed2kState::Sharing).await;

    let l = listener.clone();
    let cfg = Ed2kConfig {
        connection,
        kad: Some(Arc::new(Ed2kKad {
            local: listen(),
            settings: Settings {
                tcp_port: port,
                ..config_for(LOCAL, vec![address(&index)])
            },
        })),
        incoming: Some(Arc::new(move |target| {
            let Ed2kCallback::Kad(c) = target else {
                panic!("unexpected server")
            };
            assert_eq!(c.user_hash(), USER);
            let l = l.clone();
            Box::pin(async move {
                match c.path() {
                    Path::UdpCallback => Err(io::ErrorKind::TimedOut.into()),
                    Path::Buddy => incoming(&l).await,
                    _ => panic!("unexpected path"),
                }
            })
        })),
        ..app::settings()
    };
    let mut task = rt
        .add_ed2k(
            app::link(FILE),
            dir.path().join("out"),
            Arc::new(cfg),
            false,
        )
        .await
        .unwrap();
    let (boot, addr) = datagram(&index).await;
    assert_eq!(boot, [0xe4, 1]);
    // Kad 已经绑定。经同一实际 TCP 端口完成上传握手，提供可达性证据。
    let mut remote = TcpStream::connect(tcp(&listener)).await.unwrap();
    let stream = incoming(&listener).await.unwrap();
    let handle = tokio::spawn(async move { proof.accept(stream).await });
    remote.write_all(&hello(false)).await.unwrap();
    assert_eq!(read(&mut remote).await.1, 0x4c);
    drop(remote);
    let _ = timeout(common::TIME, handle).await.unwrap().unwrap();

    index.send_to(&bootstrap(SEED, &[]), addr).await.unwrap();
    let hash = digest(FILE);
    for _ in 0..2 {
        let (request, from) = datagram(&index).await;
        assert_eq!(from, addr);
        assert_eq!(&request[..3], &[0xe4, 0x21, 2]);
        index.send_to(&found(&request, &[]), addr).await.unwrap();
    }
    assert_eq!(
        datagram(&index).await,
        (query(hash, FILE.len() as u64), addr)
    );
    index
        .send_to(&result(hash, &[direct(&udp), buddy(&via, BUDDY_ID)]), addr)
        .await
        .unwrap();
    let (first, from) = datagram(&udp).await;
    assert_eq!(from, addr);
    assert_eq!(&first[..2], &[0xc5, 0x95]);
    let mut expected = vec![0xe4, 0x52];
    expected.extend(BUDDY_ID);
    expected.extend(wire_id(hash));
    expected.extend(port.get().to_le_bytes());
    assert_eq!(datagram(&via).await, (expected, addr));
    let mut conn = TcpStream::connect(tcp(&listener)).await.unwrap();
    conn.write_all(&hello_extended(false, 0, USER))
        .await
        .unwrap();
    assert_eq!(read(&mut conn).await.1, 0x4c);
    app::send(&mut conn, FILE).await;
    app::wait(&mut task, Ed2kState::Sharing).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), FILE);
    rt.shutdown().await.unwrap();
}
