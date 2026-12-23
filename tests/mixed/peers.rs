//! 每路对端先验证握手及首片，再在统一时点提交末块或反向请求。
use super::*;

pub(super) struct Peer<E> {
    pub socket: TcpStream,              // 测试对端持有的连接
    pub job: JoinHandle<Result<(), E>>, // 内核侧传输结果
}

impl<E: std::fmt::Debug + PartialEq> Peer<E> {
    pub async fn revoked(mut self, error: E) {
        assert_eq!(self.job.await.unwrap(), Err(error));
        // 关闭时对端可能还有尚未被读取的下载正文，TCP 允许此时返回 RST。
        match self.socket.read(&mut [0; 1]).await {
            Ok(0) => (),
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => (),
            other => panic!("已撤销的连接仍可读取或未正常关闭，{other:?}"),
        }
    }
}

pub(super) struct Connections {
    pub http: Peer<HttpError>,    // HTTP 来源
    pub bt_down: Peer<BtError>,   // BT 来源
    pub ed_down: Peer<Ed2kError>, // ED2K 来源
    pub bt_up: Peer<BtError>,     // 请求下载中已验证 BT 片的节点
    pub ed_up: Peer<Ed2kError>,   // 请求下载中已验证 ED2K 片的节点
}

impl Connections {
    pub async fn offer(&mut self, root: ed::Hash) {
        self.http.socket.write_all(&LAST_HTTP).await.unwrap();
        bt::send(&mut self.bt_down.socket, &bt::piece(1, 0, &LAST_BT)).await;
        self.ed_down
            .socket
            .write_all(&ed::response(root, ed::PART as u32, &LAST_ED))
            .await
            .unwrap();
        bt::send(&mut self.bt_up.socket, &bt::request(6, 0, 0, BLOCK as u32)).await;
        let ask = ed::ranges(root, 0, BLOCK as u32);
        self.ed_up
            .socket
            .write_all(&ed::packet(ed::BASE, 0x47, &ask))
            .await
            .unwrap();
    }
}

impl Fixture {
    pub(super) async fn http_source(&self, resume: bool) -> Peer<HttpError> {
        let (client, h, id) = (self.client.clone(), self.h.clone(), self.http);
        let url = format!("http://{}/file", self.listener.local_addr().unwrap());
        let job =
            tokio::spawn(
                async move { client.run(&h, id, &url, DISK, Instant::now() + TIME).await },
            );
        let (mut socket, _) = self.listener.accept().await.unwrap();
        socket.set_nodelay(true).unwrap();
        let size = BLOCK * 2;
        let reply = if resume {
            format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {BLOCK}\r\nContent-Range: bytes {BLOCK}-{}/{size}\r\nETag: \"mix\"\r\n\r\n",
                size - 1
            )
        } else {
            format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nETag: \"mix\"\r\n\r\n")
        };
        let get = http::exchange(&mut socket, &reply).await;
        assert!(get.starts_with("GET /file HTTP/1.1\r\n"));
        if resume {
            assert!(get.contains(&format!(
                "\r\nRange: bytes={BLOCK}-\r\nIf-Range: \"mix\"\r\n"
            )));
        } else {
            assert!(!get.contains("Range:"));
            socket.write_all(&[b'H'; BLOCK]).await.unwrap();
            // 第一块只有 16 KiB，HTTP 在暂停前尚未达到刷盘阈值。
            while self.h.snapshot(id).await.unwrap().task.written < BLOCK as u64 {
                tokio::task::yield_now().await;
            }
        }
        Peer { socket, job }
    }

    pub(super) async fn bt_source(&self, resume: bool) -> Peer<BtError> {
        let (mut socket, job) = bt::outbound(&self.bt).await;
        bt::start(&mut socket, 0xc0, if resume { 0x80 } else { 0 }).await;
        if !resume {
            assert_eq!(
                bt::read(&mut socket).await,
                bt::request(6, 0, 0, BLOCK as u32)
            );
            bt::send(&mut socket, &bt::piece(0, 0, &FIRST_BT)).await;
            assert_eq!(bt::read(&mut socket).await, [4, 0, 0, 0, 0]);
        }
        assert_eq!(
            bt::read(&mut socket).await,
            bt::request(6, 1, 0, BLOCK as u32)
        );
        Peer { socket, job }
    }

    pub(super) async fn bt_requester(&self, idle_timeout: Duration) -> Peer<BtError> {
        let (listener, addr) = http::listen().await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let (incoming, _) = listener.accept().await.unwrap();
        let task = self.bt.clone();
        let hash = task.torrent().info_hash();
        let id = [3; 20];
        let job = tokio::spawn(async move {
            task.accept(
                incoming,
                download_kernel::bt::Config {
                    idle_timeout,
                    expected_peer: Some(id),
                    ..bt::config()
                },
                Instant::now() + TIME,
            )
            .await
        });
        socket.write_all(&bt::handshake(hash, id)).await.unwrap();
        let mut reply = [0; 68];
        socket.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply.as_slice(), bt::handshake(hash, bt::OUR));
        assert_eq!(bt::read(&mut socket).await, [5, 0x80]);
        bt::send(&mut socket, &[2]).await;
        assert_eq!(bt::read(&mut socket).await, [1]);
        Peer { socket, job }
    }

    pub(super) async fn ed_source(&self) -> Peer<Ed2kError> {
        let (mut socket, job) = ed::dial(&self.ed).await;
        ed::identify(&mut socket, self.root).await;
        assert_eq!(
            ed::read(&mut socket).await,
            (ed::BASE, 0x4f, self.root.to_vec())
        );
        let mut status = self.root.to_vec();
        status.extend([0, 0]);
        socket
            .write_all(&ed::packet(ed::BASE, 0x50, &status))
            .await
            .unwrap();
        assert_eq!(
            ed::read(&mut socket).await,
            (ed::BASE, 0x51, self.root.to_vec())
        );
        let mut set = self.root.to_vec();
        set.extend([2, 0]);
        set.extend(self.hashes.as_flattened());
        socket
            .write_all(&ed::packet(ed::BASE, 0x52, &set))
            .await
            .unwrap();
        assert_eq!(
            ed::read(&mut socket).await,
            (ed::BASE, 0x54, self.root.to_vec())
        );
        socket
            .write_all(&ed::packet(ed::BASE, 0x55, &[]))
            .await
            .unwrap();
        let chunk = vec![b'E'; self.capacity * BLOCK];
        for start in (0..ed::PART).step_by(chunk.len()) {
            let end = ed::PART.min(start + chunk.len());
            let ask = ed::ranges(self.root, start as u32, end as u32);
            assert_eq!(ed::read(&mut socket).await, (ed::BASE, 0x47, ask));
            socket
                .write_all(&ed::response(
                    self.root,
                    start as u32,
                    &chunk[..end - start],
                ))
                .await
                .unwrap();
        }
        let tail = ed::ranges(self.root, ed::PART as u32, (ed::PART + BLOCK) as u32);
        assert_eq!(ed::read(&mut socket).await, (ed::BASE, 0x47, tail));
        Peer { socket, job }
    }

    pub(super) async fn ed_requester(&self) -> Peer<Ed2kError> {
        // 两个方向以未压缩的相同块长比较，压缩模式另有 E1 的互传与计量测试。
        let cfg = download_kernel::ed2k::Config {
            expected_user: Some([3; 16]),
            crypt: Default::default(),
            compression: false,
            ..ed::config()
        };
        let (mut socket, job) = ed::inbound_with(&self.ed, cfg).await;
        socket
            .write_all(&ed::packet(ed::BASE, 0x4f, &self.root))
            .await
            .unwrap();
        let mut partial = self.root.to_vec();
        partial.extend([2, 0, 1]);
        assert_eq!(ed::read(&mut socket).await, (ed::BASE, 0x50, partial));
        socket
            .write_all(&ed::packet(ed::BASE, 0x54, &self.root))
            .await
            .unwrap();
        let (tag, op, _) = ed::read(&mut socket).await;
        assert_eq!((tag, op), (ed::EXT, 0x60));
        assert_eq!(ed::read(&mut socket).await, (ed::BASE, 0x55, vec![]));
        Peer { socket, job }
    }
}
