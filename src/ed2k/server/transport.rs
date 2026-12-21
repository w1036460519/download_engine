//! 同一连接从握手到在线命令连续读写。Server 先交换公钥，不能套用 Peer 的用户哈希前缀。
use crate::{
    Bandwidth, Direction,
    ed2k::{
        Ed2kError, Result,
        obfuscation::{REQUEST, RESERVED, RESPONSE, SYNC, cipher},
    },
    network::{
        ServerAttempt,
        direct::{
            ReadHalf,
            cipher::{self, Decoder, Input},
            dh,
        },
    },
};
use crypto_bigint::{U768, const_monty_params};
use std::io;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::{TcpStream, tcp::OwnedWriteHalf},
};

const_monty_params!(
    ServerPrime,
    U768,
    "F2BF52C55F587ADD5371A936E886EB3C6217A33EC34CB40DC73A41A643AFFCE721FC286366535BDBCE259F2286DA4A91B207CBAA5255D4F61CCEAED45AD5E0747DF7781828105F340F762387F88B289142FB42688F05150F548B5F436AF70DF3"
);

const HELLO: usize = 1 + 96 + 1;

pub(super) fn fits(bw: &Bandwidth) -> bool {
    bw.fits_control(Direction::Upload, HELLO) && bw.fits_control(Direction::Download, 96)
}

fn failure(error: dh::Failure) -> Ed2kError {
    match error {
        dh::Failure::Invalid => Ed2kError::Handshake,
        dh::Failure::Cancelled => Ed2kError::Cancelled,
    }
}

pub(super) struct Transport {
    pub input: Input,
    pub output: Output,
}

pub(super) struct Output {
    socket: OwnedWriteHalf,
    encoder: Option<Box<cipher::Output>>,
}

impl Output {
    pub async fn writable(&self) -> io::Result<()> {
        self.socket.writable().await
    }

    // 授权、实际短写与流游标提交同步进行。未发送的帧可在等待期间被撤销。
    pub fn try_write(&mut self, link: &ServerAttempt<'_>, bytes: &[u8]) -> io::Result<usize> {
        let send = |data: &[u8]| link.try_write(self.socket.as_ref(), data);
        match &mut self.encoder {
            Some(encoder) => encoder.write(&[], bytes, send),
            None => send(bytes),
        }
    }

    // 仅握手和登录使用。在线命令另在每次短写前复核任务授权。
    pub async fn send(
        &mut self,
        link: &ServerAttempt<'_>,
        bw: &Bandwidth,
        mut bytes: &[u8],
    ) -> Result<()> {
        bw.control_message(Direction::Upload, bytes.len(), &link.cancel, || Ok(()))
            .await?;
        while !bytes.is_empty() {
            self.writable().await?;
            match self.try_write(link, bytes) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

async fn receive(
    input: &mut (impl AsyncRead + Unpin),
    link: &ServerAttempt<'_>,
    bw: &Bandwidth,
    bytes: &mut [u8],
) -> Result<()> {
    if !bytes.is_empty() {
        bw.control_message(Direction::Download, bytes.len(), &link.cancel, || Ok(()))
            .await?;
        input.read_exact(bytes).await?;
    }
    Ok(())
}

fn random(bytes: &mut [u8]) -> Result<()> {
    getrandom::fill(bytes).map_err(|_| Ed2kError::Io(io::ErrorKind::Other))
}

impl Transport {
    pub async fn open(
        tcp: TcpStream,
        link: &ServerAttempt<'_>,
        bw: &Bandwidth,
        workers: Option<&crate::network::direct::CryptoWorkers>,
    ) -> Result<Self> {
        tcp.set_nodelay(true)?;
        let (mut rx, tx) = tcp.into_split();
        let mut output = Output {
            socket: tx,
            encoder: None,
        };
        let Some(workers) = workers else {
            return Ok(Self {
                input: Input::new(ReadHalf::Tcp(rx.into()), Decoder::default()),
                output,
            });
        };
        let (private, public) = workers.generate::<ServerPrime>().await.map_err(failure)?;
        let mut request = [0; HELLO + 15];
        random(&mut request[..1])?;
        if RESERVED.contains(&request[0]) {
            request[0] = 1;
        }
        request[1..97].copy_from_slice(&public);
        random(&mut request[97..])?;
        request[97] &= 15;
        // 最小首包也含长度字节。小预算下可发零填充，不拆分收费。
        if !bw.fits_control(Direction::Upload, HELLO + usize::from(request[97])) {
            request[97] = 0;
        }
        output
            .send(link, bw, &request[..HELLO + usize::from(request[97])])
            .await?;

        let mut remote = [0; 96];
        receive(&mut rx, link, bw, &mut remote).await?;
        let peer = dh::public_key(&remote).map_err(failure)?;
        let secret = workers.agree(private, peer).await.map_err(failure)?;
        let decoder = Decoder::new(cipher(&secret[..], RESPONSE, &[])?, None);
        output.encoder = Some(Box::new(cipher::Output::new(cipher(
            &secret[..],
            REQUEST,
            &[],
        )?)));
        drop(secret);
        let mut input = Input::new(ReadHalf::Tcp(rx.into()), decoder);

        // 公钥之后的协商、填充和普通帧共用流，严禁越过填充预读下一帧。
        let mut method = [0; 7];
        receive(&mut input, link, bw, &mut method).await?;
        if method[..4] != SYNC || method[4..6] != [0, 0] {
            return Err(Ed2kError::Handshake);
        }
        receive(
            &mut input,
            link,
            bw,
            &mut [0; 255][..usize::from(method[6])],
        )
        .await?;
        let mut ack = [0; 6 + 15];
        ack[..4].copy_from_slice(&SYNC);
        random(&mut ack[5..])?;
        ack[5] &= 15;
        output
            .send(link, bw, &ack[..6 + usize::from(ack[5])])
            .await?;
        Ok(Self { input, output })
    }
}
