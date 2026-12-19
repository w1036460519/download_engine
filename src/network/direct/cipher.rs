//! BT MSE 与 ED2K TCP 共用的 RC4 流。协议分别协商，收发游标仅按实际传输字节推进。
use crate::network::direct::{Encoder, ReadHalf, WriteHalf};
use rc4::{Rc4, StreamCipher};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};
use zeroize::Zeroizing;

#[derive(Default)]
pub(crate) struct Decoder {
    cipher: Option<Box<Rc4>>, // 独立接收状态
    remaining: Option<usize>, // 选择明文时仅解密初始载荷，其长度可以跨越握手边界
}

impl Decoder {
    pub(crate) fn new(cipher: Box<Rc4>, remaining: Option<usize>) -> Self {
        Self {
            cipher: Some(cipher),
            remaining,
        }
    }

    pub(crate) fn apply(&mut self, bytes: &mut [u8]) {
        if let Some(cipher) = self.cipher.as_mut() {
            let n = bytes.len().min(self.remaining.unwrap_or(usize::MAX));
            cipher.apply_keystream(&mut bytes[..n]);
            if let Some(left) = &mut self.remaining {
                *left -= n;
                if *left == 0 {
                    self.cipher = None;
                }
            }
        }
    }
}

pub(crate) struct Input {
    socket: ReadHalf, // 控制帧和正文共享同一接收端
    decoder: Decoder, // 只推进已成功读取的字节
}
impl Input {
    pub(crate) fn new(socket: ReadHalf, decoder: Decoder) -> Self {
        Self { socket, decoder }
    }
    pub(crate) async fn readable(&self) -> io::Result<()> {
        self.socket.readable().await
    }
    pub(crate) fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.socket.try_read(buf)?;
        self.decoder.apply(&mut buf[..n]);
        Ok(n)
    }
}

impl AsyncRead for Input {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let input = self.get_mut();
        let start = buf.filled().len();
        std::task::ready!(Pin::new(&mut input.socket).poll_read(cx, buf))?;
        input.decoder.apply(&mut buf.filled_mut()[start..]);
        Poll::Ready(Ok(()))
    }
}

const CHUNK: usize = 4096;

pub(crate) struct Output {
    cipher: Box<Rc4>,             // 写端独立，所有帧按实际写入顺序推进
    keys: Zeroizing<[u8; CHUNK]>, // 只缓存密钥流，不缓存未授权的正文
    pos: usize,                   // 下一个实际发送字节对应的密钥流位置
}

impl Output {
    pub(crate) fn new(cipher: Box<Rc4>) -> Self {
        Self {
            cipher,
            keys: Zeroizing::new([0; CHUNK]),
            pos: CHUNK,
        }
    }

    // 不在套接字写入之前提交游标。即使取消整个帧，尚未使用的密钥仍与下一帧同步。
    pub(crate) fn write(
        &mut self,
        header: &[u8],
        data: &[u8],
        send: impl FnOnce(&[u8]) -> io::Result<usize>,
    ) -> io::Result<usize> {
        if self.pos == CHUNK {
            self.keys.fill(0);
            self.cipher.apply_keystream(&mut *self.keys);
            self.pos = 0;
        }
        let len = (header.len() + data.len()).min(CHUNK - self.pos);
        let mut bytes = [0u8; CHUNK];
        let h = len.min(header.len());
        bytes[..h].copy_from_slice(&header[..h]);
        bytes[h..len].copy_from_slice(&data[..len - h]);
        for (out, key) in bytes[..len].iter_mut().zip(&self.keys[self.pos..]) {
            *out ^= key;
        }
        let n = send(&bytes[..len])?;
        self.pos += n;
        Ok(n)
    }
}
impl Encoder for Output {
    fn try_write(&mut self, socket: &WriteHalf, header: &[u8], data: &[u8]) -> io::Result<usize> {
        self.write(header, data, |encrypted| socket.try_write(encrypted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rc4::KeyInit;

    fn cipher() -> Box<Rc4> {
        Box::new(Rc4::new_from_slice(&[0xa3; 20]).unwrap())
    }

    #[test]
    fn would_block_and_partial_headers_never_consume_unsent_keys() {
        let mut output = Output::new(cipher());
        let mut expected = Vec::new();
        let mut wire = Vec::new();
        // 写端未就绪时取消整帧，下一帧必须从原位置开始。随后反复切开帧头和正文。
        let err = output.write(
            &[3; 13],
            &[9; 64],
            |_| Err(io::ErrorKind::WouldBlock.into()),
        );
        assert_eq!(err.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        for tag in 0..4 {
            let header = [tag; 13];
            let body = vec![tag + 10; CHUNK + 37];
            expected.extend(header);
            expected.extend(&body);
            let (mut h, mut b) = (header.as_slice(), body.as_slice());
            while !h.is_empty() || !b.is_empty() {
                let n = output
                    .write(h, b, |bytes| {
                        let n = bytes.len().min(if h.is_empty() { 177 } else { 5 });
                        wire.extend_from_slice(&bytes[..n]);
                        Ok(n)
                    })
                    .unwrap();
                let prefix = h.len().min(n);
                h = &h[prefix..];
                b = &b[n - prefix..];
            }
        }
        cipher().apply_keystream(&mut expected);
        assert_eq!(wire, expected);
    }

    #[test]
    fn plaintext_transition_can_split_handshake_and_first_frame() {
        let plain: Vec<_> = (0..86).collect();
        for initial in [0, 19, 68, 70, 86] {
            let mut data = plain.clone();
            cipher().apply_keystream(&mut data[..initial]);
            let mut decoder = Decoder::new(cipher(), Some(initial));
            for chunk in data.chunks_mut(17) {
                decoder.apply(chunk);
            }
            assert_eq!(data, plain);
            assert!(decoder.cipher.is_none());
        }
    }
}
