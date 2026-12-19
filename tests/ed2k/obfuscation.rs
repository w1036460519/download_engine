//! 独立组帧的回环对端。协商字段、Hello、正文及取消共享连续的方向状态。
use super::*;
use download_kernel::{
    Limit,
    ed2k::PeerCrypt,
    network::{Failure, NetworkError},
};
use md5::{Digest, Md5};
use rc4::{KeyInit, Rc4, StreamCipher};

fn cipher(user: Hash, tag: u8, salt: &[u8]) -> Rc4 {
    let mut material = Vec::from(user);
    material.push(tag);
    material.extend(salt);
    let mut c = Rc4::new_from_slice(&Md5::digest(&material)).unwrap();
    c.apply_keystream(&mut [0; 1024]);
    c
}

async fn receive(s: &mut TcpStream, c: &mut Rc4, n: usize) -> Vec<u8> {
    let mut bytes = vec![0; n];
    timeout(common::TIME, s.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    c.apply_keystream(&mut bytes);
    bytes
}

pub(super) async fn frame(s: &mut TcpStream, c: &mut Rc4) -> Vec<u8> {
    let mut data = receive(s, c, 5).await;
    let n = u32::from_le_bytes(data[1..].try_into().unwrap()) as usize;
    assert!((1..=BLOCK_SIZE + 64).contains(&n));
    data.extend(receive(s, c, n).await);
    data
}

pub(super) async fn request(s: &mut TcpStream, user: Hash) -> (Rc4, Rc4) {
    let mut prefix = [0; 5];
    timeout(common::TIME, s.read_exact(&mut prefix))
        .await
        .unwrap()
        .unwrap();
    assert!(![0xe3, 0xc5, 0xd4].contains(&prefix[0]));
    let mut rx = cipher(user, 34, &prefix[1..]);
    let data = receive(s, &mut rx, 7).await;
    assert_eq!(data[..6], [0xc4, 0x6f, 0x5e, 0x83, 0, 0]);
    let _ = receive(s, &mut rx, data[6] as usize).await;
    (rx, cipher(user, 203, &prefix[1..]))
}

async fn pair() -> (TcpStream, TcpStream) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    (s, l.accept().await.unwrap().0)
}

fn require() -> Config {
    Config {
        crypt: PeerCrypt::Required,
        ..config()
    }
}

fn mark(mut msg: Vec<u8>, flags: u8) -> Vec<u8> {
    let pos = msg.len() - 10;
    msg[pos..pos + 4].copy_from_slice(&(16 | (u32::from(flags) << 7)).to_le_bytes());
    msg
}

#[tokio::test]
async fn outbound_checks_max_padding_then_receives_split_compressed_frames_under_one_budget() {
    let f = Fixture::new().await;
    let content = [b'a'; 1024];
    let hash = digest(&content);
    let t = f.small(&content).await;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bw = f.h.bandwidth();
    let peer = async {
        let (mut s, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
        let (mut rx, mut tx) = request(&mut s, [2; 16]).await;
        let mut reply = vec![0xc4, 0x6f, 0x5e, 0x83, 0, 255];
        reply.extend(0..255);
        tx.apply_keystream(&mut reply);
        for fragment in reply.chunks(9) {
            s.write_all(fragment).await.unwrap();
        }
        let hello_frame = frame(&mut s, &mut rx).await;
        assert!(
            hello_frame
                .windows(8)
                .any(|w| w == [3, 1, 0, 0xfe, 0x90, 3, 0, 0])
        );
        let mut reply = mark(hello(true), 7);
        tx.apply_keystream(&mut reply);
        s.write_all(&reply).await.unwrap();
        assert_eq!(frame(&mut s, &mut rx).await, packet(BASE, 0x58, &hash));
        let mut name = hash.to_vec();
        name.extend([1, 0, b'x']);
        let mut reply = packet(BASE, 0x59, &name);
        tx.apply_keystream(&mut reply);
        s.write_all(&reply).await.unwrap();
        assert_eq!(frame(&mut s, &mut rx).await, packet(BASE, 0x54, &hash));
        let mut ok = packet(BASE, 0x55, &[]);
        tx.apply_keystream(&mut ok);
        s.write_all(&ok).await.unwrap();
        assert_eq!(
            frame(&mut s, &mut rx).await,
            packet(BASE, 0x47, &ranges(hash, 0, 1024))
        );
        let z = hex::decode("789c4b4c1c05a360148c540000f3788410").unwrap();
        let mut packets = Vec::new();
        for byte in &z {
            let mut part = hash.to_vec();
            part.extend(0u32.to_le_bytes());
            part.extend((z.len() as u32).to_le_bytes());
            part.push(*byte);
            packets.extend(packet(EXT, 0x40, &part));
        }
        bw.set_limit(Scope::Combined, Limit::Blocked);
        let before = bw.control_usage(Down).messages.transferred;
        tx.apply_keystream(&mut packets);
        s.write_all(&packets).await.unwrap();
        timeout(common::TIME, async {
            while bw.control_usage(Down).messages.transferred == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(bw.usage(Scope::Direction(Down)).transferred, 0);
        assert!(f.bytes().is_empty());
        bw.set_limit(Scope::Combined, Limit::Unlimited);
        assert_eq!(frame(&mut s, &mut rx).await, packet(BASE, 0x56, &[]));
        assert_eq!(
            bw.usage(Scope::Direction(Down)).transferred,
            z.len() as u128
        );
    };
    let (result, ()) = tokio::join!(
        t.connect(l.local_addr().unwrap(), require(), Instant::now() + TIME),
        peer
    );
    result.unwrap();
    assert_eq!(f.bytes(), content);
    f.close().await;
}

#[tokio::test]
async fn inbound_keeps_coalesced_hello_and_uploads_across_multiple_cipher_chunks() {
    let f = Fixture::new().await;
    let data: Vec<u8> = (0..13000).map(|i| i as u8).collect();
    let hash = digest(&data);
    let t = seed(&f, &data).await;
    let (mut s, incoming) = pair().await;
    let peer = async {
        let salt = [1, 2, 3, 4];
        let mut tx = cipher([1; 16], 34, &salt);
        let mut rx = cipher([1; 16], 203, &salt);
        let mut bytes = vec![0x36, 1, 2, 3, 4, 0xc4, 0x6f, 0x5e, 0x83, 0, 0, 0];
        bytes.extend(mark(hello(false), 7));
        bytes.extend(packet(BASE, 0x54, &hash));
        tx.apply_keystream(&mut bytes[5..]);
        s.write_all(&bytes[..3]).await.unwrap();
        s.write_all(&bytes[3..]).await.unwrap();
        let answer = receive(&mut s, &mut rx, 6).await;
        assert_eq!(answer[..5], [0xc4, 0x6f, 0x5e, 0x83, 0]);
        let _ = receive(&mut s, &mut rx, answer[5] as usize).await;
        let hello_frame = frame(&mut s, &mut rx).await;
        assert_eq!(hello_frame[5], 0x4c);
        assert_eq!(frame(&mut s, &mut rx).await[5], 0x60);
        assert_eq!(frame(&mut s, &mut rx).await, packet(BASE, 0x55, &[]));
        let mut req = packet(BASE, 0x47, &ranges(hash, 0, data.len() as u32));
        tx.apply_keystream(&mut req);
        s.write_all(&req).await.unwrap();
        for (index, chunk) in data.chunks(10_240).enumerate() {
            let offset = (index * 10_240) as u32;
            let received = frame(&mut s, &mut rx).await;
            assert_eq!(received.len(), chunk.len() + 30);
            assert_eq!(received, response(hash, offset, chunk));
        }
        let mut end = packet(BASE, 0x56, &[]);
        tx.apply_keystream(&mut end);
        s.write_all(&end).await.unwrap();
    };
    // 禁用压缩以强制产生跨越多个 4 KiB 边界的正文写入。
    let cfg = Config {
        compression: false,
        ..require()
    };
    let (result, ()) = tokio::join!(t.accept(incoming, cfg, Instant::now() + TIME), peer);
    result.unwrap();
    assert_eq!(
        f.h.snapshot(t.id()).await.unwrap().task.uploaded,
        data.len() as u128
    );
    f.close().await;
}

#[tokio::test]
async fn missing_hash_and_conflicting_inbound_modes_never_open_a_file_session() {
    let f = Fixture::new().await;
    let t = f.small(b"x").await;
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = Config {
        expected_user: None,
        ..require()
    };
    assert_eq!(
        t.connect(l.local_addr().unwrap(), cfg, Instant::now() + TIME)
            .await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(f.h.network().usage().recent_dials, 0);
    f.close().await;

    let f = Fixture::new().await;
    let t = seed(&f, b"x").await;
    for (crypt, marker) in [(PeerCrypt::Required, 0xe3), (PeerCrypt::Disabled, 0x36)] {
        let (mut s, stream) = pair().await;
        s.write_all(&[marker]).await.unwrap();
        let cfg = Config { crypt, ..config() };
        assert_eq!(
            t.accept(stream, cfg, Instant::now() + TIME).await,
            Err(Ed2kError::Capability)
        );
    }
    let (mut s, stream) = pair().await;
    s.write_all(&mark(hello(false), 7)).await.unwrap();
    assert_eq!(
        t.accept(stream, config(), Instant::now() + TIME).await,
        Err(Ed2kError::Capability)
    );
    assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(f.h.snapshot(t.id()).await.unwrap().task.uploaded, 0);
    f.close().await;
}

#[tokio::test]
async fn invalid_selection_or_sync_never_retries_in_plaintext() {
    for offset in [0, 4] {
        let f = Fixture::new().await;
        let t = f.small(b"x").await;
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = async {
            let (mut s, _) = timeout(common::TIME, l.accept()).await.unwrap().unwrap();
            let (_, mut tx) = request(&mut s, [2; 16]).await;
            let mut answer = [0xc4, 0x6f, 0x5e, 0x83, 0, 0];
            answer[offset] ^= 1;
            tx.apply_keystream(&mut answer);
            s.write_all(&answer).await.unwrap();
            assert_eq!(s.read(&mut [0]).await.unwrap(), 0);
        };
        let cfg = Config {
            crypt: PeerCrypt::Preferred,
            ..config()
        };
        let (result, ()) = tokio::join!(
            t.connect(l.local_addr().unwrap(), cfg, Instant::now() + TIME),
            peer
        );
        assert_eq!(
            result,
            Err(Ed2kError::Network(NetworkError::Failed(
                Failure::Credentials
            )))
        );
        assert_eq!(f.h.network().usage().recent_dials, 1);
        assert!(f.bytes().is_empty());
        f.close().await;
    }
}

#[tokio::test]
async fn pause_releases_inbound_capacity_during_a_partial_obfuscation_header() {
    let f = Fixture::new().await;
    let t = seed(&f, b"checked").await;
    let (mut s, stream) = pair().await;
    let before = f.h.bandwidth().control_usage(Down).bytes.transferred;
    s.write_all(&[0x36, 1, 2]).await.unwrap();
    let cancel = async {
        timeout(common::TIME, async {
            while f.h.bandwidth().control_usage(Down).bytes.transferred == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        f.h.submit(Command::Pause(Target::Task(t.id())))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
    };
    let (result, ()) = tokio::join!(t.accept(stream, require(), Instant::now() + TIME), cancel);
    assert_eq!(result, Err(Ed2kError::Cancelled));
    assert_eq!(f.h.network().usage().inbound, 0);
    f.close().await;
}

#[tokio::test]
async fn disabled_peers_emit_no_obfuscation_bits_and_still_transfer() {
    let f = Fixture::new().await;
    let t = seed(&f, b"clear").await;
    let (mut s, stream) = pair().await;
    let plain = async {
        s.write_all(&hello(false)).await.unwrap();
        let (_, op, answer) = read(&mut s).await;
        assert_eq!(op, 0x4c);
        assert!(answer.windows(8).any(|w| w == [3, 1, 0, 0xfe, 16, 0, 0, 0]));
        let hash = digest(b"clear");
        s.write_all(&packet(BASE, 0x54, &hash)).await.unwrap();
        assert_eq!(read(&mut s).await.1, 0x60);
        assert_eq!(read(&mut s).await.1, 0x55);
        s.write_all(&packet(BASE, 0x47, &ranges(hash, 0, 5)))
            .await
            .unwrap();
        let (tag, op, data) = read(&mut s).await;
        assert_eq!(packet(tag, op, &data), response(hash, 0, b"clear"));
        s.write_all(&packet(BASE, 0x56, &[])).await.unwrap();
    };
    let cfg = Config {
        crypt: PeerCrypt::Disabled,
        ..config()
    };
    let (result, ()) = tokio::join!(t.accept(stream, cfg, Instant::now() + TIME), plain);
    result.unwrap();
    f.close().await;
}
