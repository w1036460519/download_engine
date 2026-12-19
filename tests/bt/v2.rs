//! 独立生成 BEP 52 元数据、哈希树和报文，避免用被测编码器证明自身正确。
use super::encoding::*;
use super::*;
use download_kernel::storage::Evidence;

fn torrent(tree: Vec<u8>, size: usize, layers: Vec<u8>) -> Vec<u8> {
    let info = dict(&[
        (b"file tree", tree),
        (b"meta version", int(2)),
        (b"name", bytes(b"sample")),
        (b"piece length", int(size)),
    ]);
    dict(&[(b"info", info), (b"piece layers", layers)])
}

pub(super) async fn discovery_task(f: &Fixture) -> Task {
    Sample::new().add(f).await
}

pub(super) async fn dht_seed(f: &Fixture) -> (Task, Vec<u8>) {
    let sample = Sample::new();
    (sample.complete(f).await, sample.data)
}

struct Sample {
    data: Vec<u8>,     // 五个叶块，末块仅三个字节
    leaves: [Hash; 8], // 最后三个是平衡树所需的零摘要
    pieces: [Hash; 4], // 最后一个纯填充片不能写入元数据
    root: Hash,
}
impl Sample {
    fn new() -> Self {
        let mut data = Vec::new();
        let mut leaves = [[0; 32]; 8];
        for (i, h) in leaves[..5].iter_mut().enumerate() {
            let buf = vec![b'a' + i as u8; if i == 4 { 3 } else { LEAF }];
            *h = digest(&buf);
            data.extend(buf);
        }
        let pieces = std::array::from_fn(|i| pair(leaves[i * 2], leaves[i * 2 + 1]));
        let root = pair(pair(pieces[0], pieces[1]), pair(pieces[2], pieces[3]));
        Self {
            data,
            leaves,
            pieces,
            root,
        }
    }
    fn metainfo(&self) -> Vec<u8> {
        torrent(
            dict(&[(b"x", file(self.data.len(), Some(self.root)))]),
            SIZE,
            dict(&[(&self.root, bytes(&self.pieces[..3].concat()))]),
        )
    }
    async fn add(&self, f: &Fixture) -> Task {
        Torrent::parse(&self.metainfo())
            .unwrap()
            .add(&f.h, vec![f.selected("out", self.data.len() as u64)], false)
            .await
            .unwrap()
    }
    fn query(&self, kind: u8, i: usize) -> Vec<u8> {
        message(kind, self.root, [0, 2 * i as u32, 2, 2], &[])
    }
    fn response(&self, i: usize) -> Vec<u8> {
        let other = if i < 2 { 2 } else { 0 };
        let mut out = self.query(22, i);
        for node in [
            self.leaves[i * 2],
            self.leaves[i * 2 + 1],
            self.pieces[i ^ 1],
            pair(self.pieces[other], self.pieces[other + 1]),
        ] {
            out.extend(node);
        }
        out
    }
    async fn serve(&self, s: &mut TcpStream, i: usize, decline: bool) {
        assert_eq!(read(s).await, self.query(21, i));
        let msg = if decline {
            self.query(23, i)
        } else {
            self.response(i)
        };
        send(s, &msg).await;
        let data = &self.data[i * SIZE..((i + 1) * SIZE).min(self.data.len())];
        for (block, bytes) in data.chunks(LEAF).enumerate() {
            let offset = (block * LEAF) as u32;
            assert_eq!(
                read(s).await,
                request(6, i as u32, offset, bytes.len() as u32)
            );
            send(s, &piece(i as u32, offset, bytes)).await;
        }
        assert_eq!(read(s).await, [4, 0, 0, 0, i as u8]);
    }
    async fn complete(&self, f: &Fixture) -> Task {
        let t = self.add(f).await;
        let (mut s, job) = outbound(&t).await;
        start(&mut s, 0xe0, 0).await;
        for i in 0..3 {
            self.serve(&mut s, i, i == 1).await;
        }
        assert_eq!(read(&mut s).await, [3]);
        drop(s);
        job.await.unwrap().unwrap();
        t
    }
}

#[path = "v2/exchange.rs"]
mod exchange;
#[path = "v2/metadata.rs"]
mod metadata;
#[path = "v2/proofs.rs"]
mod proofs;
