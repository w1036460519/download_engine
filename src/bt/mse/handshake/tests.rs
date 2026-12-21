//! 手工分隔握手字段，验证初始载荷、正文切换和填充的确切边界。

use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[test]
fn select_exactly_one_offered_mode_and_reject_unknown_answers() {
    for invalid in [0, CLEAR | RC4, 4, 0x10001, u32::MAX] {
        assert_eq!(
            Payload::PreferPlaintext.validate(invalid),
            Err(BtError::Encryption)
        );
    }
    assert_eq!(Payload::Rc4Only.validate(CLEAR), Err(BtError::Encryption));
    assert_eq!(Payload::Rc4Only.choose(CLEAR), Err(BtError::Encryption));
    assert_eq!(Payload::PreferPlaintext.choose(4), Err(BtError::Encryption));
    assert_eq!(Payload::PreferRc4.choose(7), Ok(RC4));
    assert_eq!(Payload::PreferPlaintext.choose(7), Ok(CLEAR));
}

use crate::ControlBudget;
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

fn budget() -> Bandwidth {
    let b = Bandwidth::new();
    for dir in [Download, Upload] {
        b.set_control(
            dir,
            ControlBudget {
                bytes_per_second: 10000000.try_into().unwrap(),
                burst_bytes: 4096.try_into().unwrap(),
                messages_per_second: 10000.try_into().unwrap(),
                burst_messages: 100.try_into().unwrap(),
                max_message: 1024.try_into().unwrap(),
                max_waiters: 2.try_into().unwrap(),
            },
        )
        .unwrap();
    }
    b
}

async fn pair() -> (TcpStream, TcpStream) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
    (a, l.accept().await.unwrap().0)
}

#[derive(Clone, Copy)]
enum Change {
    Valid(usize), // 初始载荷结束偏移
    Key,          // 绑定其他种子
    Hash,         // 普通握手与协商阶段使用不同标识
    Check,        // 确认字段错误
    Pad,          // 超长加密填充
    Sync,         // 超长公钥填充
}

async fn exercise(change: Change) -> Result<()> {
    let (mut peer, socket) = pair().await;
    let workers = Workers::default();
    let budget = budget();
    let hash = [9; 20];
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(PROTOCOL);
    hello[28..48].copy_from_slice(&hash);
    let send = async {
        let (private, public) = workers.generate().await.unwrap();
        peer.write_all(&public).await.unwrap();
        let mut remote = [0; 96];
        peer.read_exact(&mut remote).await.unwrap();
        let secret = workers
            .agree(private, crypto::public_key(&remote).unwrap())
            .await
            .unwrap();
        let (_, mut tx) = secret.ciphers(&hash, false).unwrap();
        let marker = secret.sync();
        let mut data =
            vec![marker[0].wrapping_add(1); MAX_PAD + usize::from(matches!(change, Change::Sync))];
        data.extend(marker);
        let mut masked = secret.masked(&hash);
        if matches!(change, Change::Key) {
            masked[1] ^= 1;
        }
        data.extend(masked);
        let start = data.len();
        data.extend([u8::from(matches!(change, Change::Check)); 8]);
        data.extend(CLEAR.to_be_bytes());
        let pad = MAX_PAD + usize::from(matches!(change, Change::Pad));
        data.extend((pad as u16).to_be_bytes());
        data.extend(vec![0x44; pad]);
        let initial = match change {
            Change::Valid(n) => n,
            _ => 68,
        };
        data.extend((initial as u16).to_be_bytes());
        let end = data.len() + initial;
        let mut request = hello;
        if matches!(change, Change::Hash) {
            request[28] ^= 1;
        }
        data.extend(request);
        data.extend([0, 0, 0, 1, 2]);
        tx.apply_keystream(&mut data[start..end]);
        peer.write_all(&data).await.unwrap();
    };
    let receive = async {
        let mut socket = crate::network::direct::Stream::bt_tcp(socket, &budget);
        let mut channel = Channel::new(&mut socket, &budget, &workers);
        let got = channel
            .exchange(&hello, true, [Some(hash), None], Encryption::default())
            .await?;
        assert_eq!(got, hello);
        let negotiated = channel.finish(Swarm::V1);
        assert_eq!(negotiated.mode, Mode::Header);
        let (mut input, _) = negotiated.split(socket.into_split().0);
        let mut first = [0; 5];
        input.read_exact(&mut first).await?;
        assert_eq!(first, [0, 0, 0, 1, 2]);
        Ok(())
    };
    tokio::join!(send, receive).1
}

#[tokio::test]
async fn initial_payload_may_end_anywhere_including_the_first_control_frame() {
    for n in [0, 20, 68, 70, 73] {
        timeout(Duration::from_secs(5), exercise(Change::Valid(n)))
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn reject_unknown_swarm_inconsistent_hash_bad_vc_or_oversize_padding() {
    for change in [
        Change::Key,
        Change::Hash,
        Change::Check,
        Change::Pad,
        Change::Sync,
    ] {
        let err = if matches!(change, Change::Hash) {
            BtError::Handshake
        } else {
            BtError::Encryption
        };
        assert_eq!(
            timeout(Duration::from_secs(5), exercise(change))
                .await
                .unwrap(),
            Err(err)
        );
    }
}
