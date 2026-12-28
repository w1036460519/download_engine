//! macOS arm64 独立互通测试。只有参考端链接仓库外的 libtorrent 静态库。
use super::*;
use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command as Process, Stdio},
};

pub(crate) fn compile(dir: &Path) -> PathBuf {
    let binary = dir.join("reference-peer");
    let status = Process::new("clang++")
        .args([
            "-std=c++17",
            "-DTORRENT_ABI_VERSION=2",
            "-DTORRENT_USE_OPENSSL",
            "-DTORRENT_USE_LIBCRYPTO",
            "-DTORRENT_SSL_PEERS",
            "-DTORRENT_USE_RTC=0",
            "-DTORRENT_USE_I2P=0",
            "-DBOOST_ASIO_NO_DEPRECATED",
            "-I../tools/libtorrent/arm64-osx/include",
            "tests/interop/libtorrent.cpp",
            "-L../tools/libtorrent/arm64-osx/lib",
            "-ltorrent-rasterbar",
            "-lssl",
            "-lcrypto",
            "-framework",
            "CoreFoundation",
            "-framework",
            "SystemConfiguration",
            "-o",
        ])
        .arg(&binary)
        .status()
        .unwrap();
    assert!(status.success());
    binary
}

pub(crate) struct Client(Child);
async fn launch(binary: &Path, dir: &Path, mode: u8, target: u16) -> (Client, u16) {
    launch_mode(binary, dir, &mode.to_string(), target).await
}
pub(crate) async fn launch_mode(
    binary: &Path,
    dir: &Path,
    mode: &str,
    target: u16,
) -> (Client, u16) {
    let mut client = Client(
        Process::new(binary)
            .current_dir(dir)
            .arg(mode)
            .arg(target.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let out = client.0.stdout.take().unwrap();
    let port = tokio::task::spawn_blocking(move || {
        let line = BufReader::new(out).lines().next().unwrap().unwrap();
        line.parse::<u16>().unwrap()
    })
    .await
    .unwrap();

    (client, port)
}
impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn libtorrent_both_directions_and_all_three_handshake_modes() {
    let build = tempfile::tempdir().unwrap();
    let binary = compile(build.path());
    let data = content();
    for mode in 0..=2 {
        for incoming in [false, true] {
            eprintln!("互通测试 mode={mode}, incoming={incoming}");
            let f = Fixture::new().await;
            let dir = tempfile::tempdir().unwrap();
            fs::write(dir.path().join("test.torrent"), single(&data, BLOCK)).unwrap();
            let task = if incoming {
                seed(&f, &data).await
            } else {
                fs::write(dir.path().join("x"), &data).unwrap();
                let t = f.task(&data, BLOCK).await;
                stop_on_completion(&t, &f.h).await;
                t
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let target = if incoming {
                listener.local_addr().unwrap().port()
            } else {
                0
            };
            let (mut client, port) = launch(&binary, dir.path(), mode, target).await;
            let mut cfg = settings(
                if mode == 0 {
                    Policy::Disabled
                } else {
                    Policy::Required
                },
                if mode == 2 {
                    Payload::Rc4Only
                } else {
                    Payload::PreferPlaintext
                },
                true,
            );
            cfg.expected_peer = None;
            let handshakes = crate::observe_handshakes();
            let deadline = Instant::now() + TIME;
            if incoming {
                let (socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
                task.accept(socket, cfg, deadline).await.unwrap();
                assert_eq!(handshakes(mode_name(mode)), (1, 0));
            } else {
                task.connect(([127, 0, 0, 1], port).into(), cfg, deadline)
                    .await
                    .unwrap();
                assert_eq!(handshakes(mode_name(mode)), (0, 1));
            }
            assert!(client.0.wait().unwrap().success());
            assert_eq!(fs::read(dir.path().join("x")).unwrap(), data);
            assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), data);
            f.close().await;
        }
    }
}

fn v2_sample(data: &[u8]) -> Vec<u8> {
    use crate::encoding::{bytes, dict, digest, file, int, pair};
    let leaves: Vec<_> = data.chunks(BLOCK).map(digest).collect();
    assert_eq!(leaves.len(), 4);
    let root = pair(pair(leaves[0], leaves[1]), pair(leaves[2], leaves[3]));
    let tree = dict(&[(b"x", file(data.len(), Some(root)))]);
    let info = dict(&[
        (b"file tree", tree),
        (b"meta version", int(2)),
        (b"name", bytes(b"x")),
        (b"piece length", int(BLOCK)),
    ]);
    dict(&[
        (b"info", info),
        (b"piece layers", dict(&[(&root, bytes(&leaves.concat()))])),
    ])
}

// 用真实的扩展握手、原始 info 以及 BEP 52 片层完成建档，然后重连同一来源下载正文。
#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn magnet_fetch_then_transfer_against_libtorrent() {
    use download_kernel::bt::Swarm;
    let build = tempfile::tempdir().unwrap();
    let binary = compile(build.path());
    let data = content();
    for initial in [Swarm::V1, Swarm::V2] {
        eprintln!("磁力互通 {initial:?}");
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        let meta = match initial {
            Swarm::V1 => single(&data, BLOCK),
            Swarm::V2 => v2_sample(&data),
        };
        fs::write(dir.path().join("test.torrent"), &meta).unwrap();
        fs::write(dir.path().join("x"), &data).unwrap();
        let t = Torrent::parse(&meta).unwrap();
        let xt = match initial {
            Swarm::V1 => format!("btih:{}", hex::encode(t.info_hash_v1().unwrap())),
            Swarm::V2 => format!("btmh:1220{}", hex::encode(t.info_hash_v2().unwrap())),
        };
        let pending = magnet::add(&f, &format!("magnet:?xt=urn:{xt}"), false).await;
        let (mut client, port) = launch(&binary, dir.path(), 2, 0).await;
        let address = ([127, 0, 0, 1], port).into();
        let cfg = Config {
            expected_peer: None,
            ..required()
        };
        let handshakes = crate::observe_handshakes();
        let fetched = pending
            .fetch(address, initial, cfg, Instant::now() + TIME)
            .await
            .unwrap();
        assert_eq!(fetched.metainfo(), meta);
        let task = pending
            .bind(
                fetched.into_torrent(),
                vec![f.selected("out", data.len() as u64)],
            )
            .await
            .unwrap();
        assert_eq!(task.id(), pending.id());
        stop_on_completion(&task, &f.h).await;
        task.connect(address, cfg, Instant::now() + TIME)
            .await
            .unwrap();
        assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), data);
        assert_eq!(handshakes("Rc4").1, 2);
        assert_eq!(
            f.h.snapshot(task.id()).await.unwrap().task.download,
            Download::Completed
        );
        assert_eq!(
            f.h.bandwidth().usage(Scope::Direction(Down)).transferred,
            data.len() as u128
        );
        assert!(client.0.wait().unwrap().success());
        f.close().await;
    }
}

// 两端均为新内核。独立 libtorrent 进程仅处理 KRPC，不参与 TCP 连接和文件传输。
#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn libtorrent_dht_stores_announced_source_for_another_client() {
    use download_kernel::bt::Swarm;
    use std::net::{Ipv4Addr, SocketAddrV4};
    let dir = tempfile::tempdir().unwrap();
    let binary = compile(dir.path());
    for swarm in [Swarm::V1, Swarm::V2] {
        let f = Fixture::new().await;
        let (source, data) = match swarm {
            Swarm::V1 => {
                let data = content();
                (seed(&f, &data).await, data)
            }
            Swarm::V2 => crate::v2::dht_seed(&f).await,
        };
        // 每种寻址方式都从无路由、无登记的新进程开始。
        let (mut router, port) = launch_mode(&binary, dir.path(), "dht", 0).await;
        crate::dht::transfer_via(
            &f,
            &source,
            &data,
            swarm,
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
        )
        .await;
        drop(router.0.stdin.take());
        assert!(router.0.wait().unwrap().success());
        f.close().await;
    }
}

// 参考进程只知道没有正文的中间节点。实际做种端的临时端口只能经 ut_pex 获得。
#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn libtorrent_downloads_from_rust_pex_referral_over_mse() {
    use download_kernel::{
        Limit,
        bt::pex::{Session, Settings},
    };
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let binary = compile(dir.path());
    let data = content();
    fs::write(dir.path().join("test.torrent"), single(&data, BLOCK)).unwrap();
    let server = Fixture::new().await;
    let middle = Fixture::new().await;
    let seed = seed(&server, &data).await;
    let relay = middle.task(&data, BLOCK).await;
    middle
        .h
        .bandwidth()
        .set_limit(Scope::Direction(Down), Limit::Blocked);
    let seed_port = tracker::server().await;
    let entry = tracker::server().await;
    let address = seed_port.local_addr().unwrap();
    let port = entry.local_addr().unwrap().port();
    let _session = Session::new(
        &relay,
        Settings {
            peer_id: THEIR,
            port: port.try_into().ok(),
            peer: Arc::new(|_| false),
            forward: Arc::new(move |to, peer| to.ip().is_loopback() && peer == address),
        },
    )
    .await
    .unwrap();
    let relay_cfg = Config {
        peer_id: THEIR,
        expected_peer: None,
        ..required()
    };
    let seed_cfg = Config {
        expected_peer: None,
        ..required()
    };
    let end = Instant::now() + Duration::from_secs(24);
    let t = relay.clone();
    let handshakes = crate::observe_handshakes();
    let to_seed = tokio::spawn(async move { t.connect(address, relay_cfg, end).await });
    let (s, _) = timeout(TIME, seed_port.accept()).await.unwrap().unwrap();
    let t = seed.clone();
    let first = tokio::spawn(async move { t.accept(s, seed_cfg, end).await });
    let (mut reference, _) = launch_mode(&binary, dir.path(), "pex", port).await;
    let (s, _) = timeout(TIME, entry.accept()).await.unwrap().unwrap();
    let t = relay.clone();
    let introduction = tokio::spawn(async move { t.accept(s, relay_cfg, end).await });
    let (s, _) = timeout(TIME, seed_port.accept())
        .await
        .expect("参考端未连接经 PEX 通告的做种地址")
        .unwrap();
    seed.accept(s, seed_cfg, end).await.unwrap();
    assert!(reference.0.wait().unwrap().success());
    assert_eq!(fs::read(dir.path().join("x")).unwrap(), data);
    assert_eq!(
        middle
            .h
            .bandwidth()
            .usage(Scope::Direction(Down))
            .transferred,
        0
    );
    assert_eq!(handshakes("Rc4").0, 3);
    middle
        .h
        .submit(Command::Pause(Target::Task(relay.id())))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    for job in [to_seed, first, introduction] {
        let result = timeout(TIME, job).await.unwrap().unwrap();
        assert!(
            matches!(result, Ok(()) | Err(BtError::Cancelled)),
            "{result:?}"
        );
    }
    middle.close().await;
    server.close().await;
}

// 反向验证参考进程的真实 ut_pex 初始列表、地址标志和空列表字段。
#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn rust_accepts_libtorrent_pex_and_retires_it_after_disconnect() {
    use download_kernel::bt::pex::{Session, Settings};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let binary = compile(dir.path());
    fs::write(dir.path().join("test.torrent"), single(b"data", 4)).unwrap();
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let source = a.task(b"data", 4).await;
    let dest = b.task(b"data", 4).await;
    let listener = tracker::server().await;
    let target = listener.local_addr().unwrap();
    let (mut hub, port) = launch_mode(&binary, dir.path(), "pex-hub", target.port()).await;
    let (socket, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    let origin = Config {
        expected_peer: None,
        ..required()
    };
    let handshakes = crate::observe_handshakes();
    let first =
        tokio::spawn(async move { source.accept(socket, origin, Instant::now() + TIME).await });
    timeout(TIME, async {
        while handshakes("Rc4").0 == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut session = Session::new(
        &dest,
        Settings {
            peer_id: THEIR,
            port: None,
            peer: Arc::new(|a| a.ip().is_loopback()),
            forward: Arc::new(|_, _| false),
        },
    )
    .await
    .unwrap();
    let cfg = Config {
        peer_id: THEIR,
        ..origin
    };
    let deadline = Instant::now() + TIME;
    let second = tokio::spawn(async move {
        dest.connect(([127, 0, 0, 1], port).into(), cfg, deadline)
            .await
    });
    let candidate = loop {
        let mut snapshot = session.next(deadline).await.unwrap();
        if let Some(peer) = snapshot.pop() {
            assert!(snapshot.is_empty());
            break peer;
        }
    };
    assert_eq!(candidate.address(), target);
    assert_eq!(handshakes("Rc4").1, 1);
    let usage = b.h.network().usage();
    assert_eq!((usage.connected, usage.dialing), (1, 0));
    drop(hub.0.stdin.take());
    assert!(hub.0.wait().unwrap().success());
    for job in [first, second] {
        let status = timeout(TIME, job).await.unwrap().unwrap();
        assert!(
            matches!(
                status,
                Ok(()) | Err(BtError::Io(io::ErrorKind::ConnectionReset))
            ),
            "{status:?}"
        );
    }
    assert!(session.peers().unwrap().is_empty());
    assert_eq!(
        candidate.connect(cfg, deadline).await,
        Err(BtError::Cancelled)
    );
    a.close().await;
    b.close().await;
}

#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn libtorrent_utp_only_both_directions_with_mse() {
    let build = tempfile::tempdir().unwrap();
    let binary = compile(build.path());
    let data = content();
    for incoming in [false, true] {
        let f = Fixture::new().await;
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("test.torrent"), single(&data, BLOCK)).unwrap();
        let task = if incoming {
            seed(&f, &data).await
        } else {
            fs::write(dir.path().join("x"), &data).unwrap();
            let t = f.task(&data, BLOCK).await;
            stop_on_completion(&t, &f.h).await;
            t
        };
        let ep = crate::utp::bind(&f).await;
        let target = if incoming { ep.local_addr().port() } else { 0 };
        let (mut client, port) = launch_mode(&binary, dir.path(), "utp", target).await;
        let cfg = Config {
            expected_peer: None,
            ..required()
        };
        let deadline = Instant::now() + TIME;
        let result = if incoming {
            task.accept_utp(&ep, cfg, deadline).await
        } else {
            task.connect_utp(
                &ep,
                ([127, 0, 0, 1], port).into(),
                download_kernel::bt::Swarm::V1,
                cfg,
                deadline,
            )
            .await
        };
        assert_eq!(
            result,
            Ok(()),
            "入站 {incoming}，重传 {}",
            ep.retransmissions()
        );
        assert!(client.0.wait().unwrap().success());
        assert_eq!(fs::read(dir.path().join("x")).unwrap(), data);
        assert_eq!(fs::read(f.dir.path().join("out")).unwrap(), data);
        ep.shutdown().await;
        f.close().await;
    }
}

#[tokio::test]
#[ignore = "依赖 macOS arm64 参考客户端和 C++ 工具链，按 README 单独执行"]
async fn libtorrent_pure_v2_utp_download_then_seed_on_shared_listener() {
    use crate::{runtime as app, tracker};
    use download_kernel::runtime::{BtConfig, BtSource, BtState, BtUtp};
    use std::sync::Arc;
    let build = tempfile::tempdir().unwrap();
    let binary = compile(build.path());
    let data = content();
    let meta = v2_sample(&data);
    let source = tempfile::tempdir().unwrap();
    let dest = tempfile::tempdir().unwrap();
    for dir in [&source, &dest] {
        fs::write(dir.path().join("test.torrent"), &meta).unwrap();
    }
    fs::write(source.path().join("x"), &data).unwrap();
    let (seed, remote) = launch_mode(&binary, source.path(), "utp", 0).await;

    let dir = tempfile::tempdir().unwrap();
    let mut rt = app::open(&dir).await;
    let site = tracker::server().await;
    let torrent = tracker::metainfo_with_trackers(&[tracker::endpoint(&site)], false, meta);
    assert!(torrent.info_hash_v1().is_none());
    let cfg = Arc::new(BtConfig {
        connection: Config {
            expected_peer: None,
            ..required()
        },
        utp: Some(Arc::new(BtUtp::new(
            ([127, 0, 0, 1], 0).into(),
            Arc::new(|a| a.ip().is_loopback()),
        ))),
        ..app::settings()
    });
    rt.listen_bt_utp(cfg.clone()).await.unwrap();
    let addr = rt.bt_utp_addr().await.unwrap();
    let mut task = rt
        .add_bt(
            BtSource::Torrent {
                torrent,
                entries: app::files(&dir, data.len() as u64),
            },
            cfg,
            false,
        )
        .await
        .unwrap();
    let peer = tracker::compact(([127, 0, 0, 1], remote).into());
    assert!(
        tracker::reply(&site, &tracker::response(&peer))
            .await
            .contains("event=started")
    );
    app::finished(&site).await;
    app::wait(&mut task, BtState::Seeding).await;
    assert_eq!(fs::read(dir.path().join("out")).unwrap(), data);
    drop(seed);

    // 参考下载端没有 Tracker、DHT 或 TCP 路径，仅知道原有共享 µTP 端口。
    let (mut client, _) = launch_mode(&binary, dest.path(), "utp", addr.port()).await;
    let status = tokio::task::spawn_blocking(move || client.0.wait().unwrap())
        .await
        .unwrap();
    assert!(status.success(), "{:?}", task.last_error());
    assert_eq!(fs::read(dest.path().join("x")).unwrap(), data);
    assert_eq!(rt.bt_utp_addr().await, Some(addr));
    assert_eq!(
        rt.management()
            .snapshot(task.id())
            .await
            .unwrap()
            .task
            .uploaded,
        data.len() as u128
    );
    let (result, ()) = tokio::join!(rt.shutdown(), app::stopped(&site));
    result.unwrap();
}
