//! 混合种子的两个握手地址共享任务，数据分片必须同时满足两套独立构造的摘要。
use super::{encoding::*, *};
use download_kernel::{bt::Swarm, storage::Evidence};

#[path = "hybrid/boundaries.rs"]
mod boundaries;
#[path = "hybrid/integrity.rs"]
mod integrity;
#[path = "hybrid/metadata.rs"]
mod metadata;
#[path = "hybrid/sessions.rs"]
mod sessions;

fn list(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = vec![b'l'];
    for item in items {
        out.extend(item);
    }
    out.push(b'e');
    out
}

fn entry(path: &[&[u8]], length: usize) -> Vec<u8> {
    let components: Vec<_> = path.iter().map(|name| bytes(name)).collect();
    dict(&[(b"length", int(length)), (b"path", list(&components))])
}

fn pad(length: usize) -> Vec<u8> {
    dict(&[
        (b"attr", bytes(b"p")),
        (b"length", int(length)),
        (
            b"path",
            list(&[bytes(b".pad"), bytes(length.to_string().as_bytes())]),
        ),
    ])
}

fn padded_sha1(data: &[u8], padded: bool) -> [u8; 20] {
    let mut buf = data.to_vec();
    if padded {
        buf.resize(SIZE, 0);
    }
    Sha1::digest(buf).into()
}

fn metainfo(info: &[u8], layers: Vec<u8>) -> Vec<u8> {
    dict(&[(b"info", info.to_vec()), (b"piece layers", layers)])
}

pub(super) async fn discovery_task(f: &Fixture) -> Task {
    Sample::new(true).add(f).await
}

pub(super) fn discovery_torrent(site: &str) -> Torrent {
    Torrent::parse(&dict(&[
        (b"announce", bytes(site.as_bytes())),
        (b"info", Sample::new(true).info()),
        (b"piece layers", dict(&[])),
    ]))
    .unwrap()
}

struct Sample {
    entries: Vec<Vec<u8>>, // v1 文件顺序，包括显式填充
    hashes: [[u8; 20]; 2], // 两片 v1 摘要
    data: Vec<u8>,         // 第二个非空文件的真实内容
    root: Hash,            // 第二个文件的根
}
impl Sample {
    fn new(tail: bool) -> Self {
        let mut data = vec![7; LEAF];
        data.extend(b"end");
        let root = pair(digest(&data[..LEAF]), digest(b"end"));
        let mut entries = vec![
            entry(&[b"clips", b"a"], 3),
            pad(SIZE - 3),
            entry(&[b"clips.0"], 0),
            entry(&[b"clips.zip"], data.len()),
        ];
        if tail {
            entries.push(pad(SIZE - data.len()));
        }
        Self {
            entries,
            hashes: [padded_sha1(b"abc", true), padded_sha1(&data, tail)],
            data,
            root,
        }
    }
    fn info(&self) -> Vec<u8> {
        let tree = dict(&[
            (b"clips", dict(&[(b"a", file(3, Some(digest(b"abc"))))])),
            (b"clips.0", file(0, None)),
            (b"clips.zip", file(self.data.len(), Some(self.root))),
        ]);
        dict(&[
            (b"file tree", tree),
            (b"files", list(&self.entries)),
            (b"meta version", int(2)),
            (b"name", bytes(b"archive")),
            (b"piece length", int(SIZE)),
            (b"pieces", bytes(&self.hashes.concat())),
        ])
    }
    fn parse(&self) -> Result<Torrent, BtError> {
        Torrent::parse(&metainfo(&self.info(), dict(&[])))
    }
    async fn add(&self, f: &Fixture) -> Task {
        self.parse()
            .unwrap()
            .add(
                &f.h,
                vec![
                    f.selected("one", 3),
                    f.selected("empty", 0),
                    f.selected("two", self.data.len() as u64),
                ],
                false,
            )
            .await
            .unwrap()
    }
    fn proof(&self, kind: u8) -> Vec<u8> {
        let fields = [0, 0, 2, 0];
        if kind == 22 {
            message(
                kind,
                self.root,
                fields,
                &[digest(&self.data[..LEAF]), digest(b"end")],
            )
        } else {
            message(kind, self.root, fields, &[])
        }
    }
    async fn second(&self, s: &mut TcpStream, v2: bool) {
        if v2 {
            assert_eq!(read(s).await, self.proof(21));
            send(s, &self.proof(22)).await;
        }
        for (begin, data) in [(0, &self.data[..LEAF]), (LEAF as u32, &self.data[LEAF..])] {
            assert_eq!(read(s).await, request(6, 1, begin, data.len() as u32));
            send(s, &piece(1, begin, data)).await;
        }
    }
    async fn seed(&self, f: &Fixture) -> Task {
        let t = self.add(f).await;
        let (mut s, job) = open(&t, Swarm::V1, Swarm::V1).await;
        start(&mut s, 0xc0, 0).await;
        assert_eq!(read(&mut s).await, request(6, 0, 0, 3));
        send(&mut s, &piece(0, 0, b"abc")).await;
        assert_eq!(read(&mut s).await, [4, 0, 0, 0, 0]);
        self.second(&mut s, false).await;
        assert_eq!(read(&mut s).await, [4, 0, 0, 0, 1]);
        assert_eq!(read(&mut s).await, [3]);
        drop(s);
        job.await.unwrap().unwrap();
        t
    }
}

fn address(t: &Task, swarm: Swarm) -> [u8; 20] {
    match swarm {
        Swarm::V1 => t.torrent().info_hash_v1().unwrap(),
        Swarm::V2 => t.torrent().info_hash_v2().unwrap()[..20]
            .try_into()
            .unwrap(),
    }
}

async fn open(t: &Task, initial: Swarm, answer: Swarm) -> (TcpStream, Job) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = t.clone();
    let job = tokio::spawn(async move {
        let end = Instant::now() + TIME;
        match initial {
            Swarm::V1 => task.connect(addr, config(), end).await,
            Swarm::V2 => task.connect_via(initial, addr, config(), end).await,
        }
    });
    let (mut s, _) = timeout(TIME, listener.accept()).await.unwrap().unwrap();
    s.set_nodelay(true).unwrap();
    let mut received = [0; 68];
    timeout(TIME, s.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    let mut wanted = extended(address(t, initial), OUR);
    if initial == Swarm::V1 {
        wanted[27] = 0x10;
    }
    assert_eq!(received[..], wanted);
    s.write_all(&handshake(address(t, answer), THEIR))
        .await
        .unwrap();
    (s, job)
}
