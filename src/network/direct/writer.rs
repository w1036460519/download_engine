//! BT 与 ED2K 共用的 流式写入边界。协议层负责编码，写入层只区分控制字节和正文。
use super::WriteHalf;
use crate::{Bandwidth, Direction::Upload, Error, transfer::RequestLease};
use std::{io, sync::Arc, time::Duration};
use tokio::io::AsyncWriteExt;
use tokio::{
    sync::{Mutex, MutexGuard},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

// 变换只在许可生效的同步写入边界运行。发生短写时仅提交内核已接收的前缀。
pub(crate) trait Encoder: Send + Sync {
    fn try_write(&mut self, socket: &WriteHalf, header: &[u8], data: &[u8]) -> io::Result<usize>;
}

struct Output {
    socket: WriteHalf,                 // 所有帧共用的写端
    encoder: Option<Box<dyn Encoder>>, // 连接独占的流状态
}

impl Output {
    async fn write_all(&mut self, mut data: &[u8]) -> io::Result<()> {
        let Some(encoder) = self.encoder.as_mut() else {
            return self.socket.write_all(data).await;
        };
        while !data.is_empty() {
            self.socket.writable().await?;
            match encoder.try_write(&self.socket, &[], data) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => data = &data[n..],
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn try_write(&mut self, header: &[u8], data: &[u8]) -> io::Result<usize> {
        match self.encoder.as_mut() {
            Some(encoder) => encoder.try_write(&self.socket, header, data),
            None => self
                .socket
                .try_write_vectored(&[io::IoSlice::new(header), io::IoSlice::new(data)]),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Writer {
    socket: Arc<Mutex<Output>>,   // 帧写完前禁止其他报文插入
    pub(crate) budget: Bandwidth, // 所有方向共用同一引擎的预算
    idle: Duration,               // 仅约束等待套接字就绪的时间
}

impl Writer {
    pub(crate) fn with_encoder(
        output: WriteHalf,
        budget: Bandwidth,
        idle: Duration,
        encoder: Option<Box<dyn Encoder>>,
    ) -> Self {
        Self {
            socket: Arc::new(Mutex::new(Output {
                socket: output,
                encoder,
            })),
            budget,
            idle,
        }
    }

    async fn lock(
        &self,
        size: usize,
        cancel: &CancellationToken,
    ) -> io::Result<MutexGuard<'_, Output>> {
        self.budget
            .control_message(Upload, size, cancel, || Ok(()))
            .await?;
        Ok(self.socket.lock().await)
    }

    // 等待本地预算和其他帧写完由外层会话总时限约束。拿到锁后再次确认请求仍获准。
    pub(crate) async fn control<E>(
        &self,
        data: &[u8],
        request: Option<&RequestLease>,
    ) -> Result<(), E>
    where
        E: From<io::Error> + From<Error>,
    {
        let mut socket = self.lock(data.len(), &CancellationToken::new()).await?;
        if let Some(window) = request {
            window.check_start()?;
        }
        timeout(self.idle, socket.write_all(data))
            .await
            .map_err(|_| Error::TimedOut)??;
        Ok(())
    }

    /// 仅用于协议层已校验长度的流式控制帧。预算分段竞争，写锁覆盖整帧，
    /// 防止上传或其他通告插入字节流。中途出错由会话断开连接。
    pub(crate) async fn stream_control<E>(&self, data: &[u8]) -> Result<(), E>
    where
        E: From<io::Error> + From<Error>,
    {
        let mut frame = self.budget.control_frame(Upload, data.len());
        let mut socket = self.socket.lock().await;
        while let Some(range) = frame.next().await? {
            timeout(self.idle, socket.write_all(&data[range]))
                .await
                .map_err(|_| Error::TimedOut)??;
        }
        Ok(())
    }

    // 可撤销的可选通告。等到额度和串行写锁后复核收件人及地址，已经开始的帧必须写完。
    pub(crate) async fn optional_control(
        &self,
        data: &[u8],
        cancel: &CancellationToken,
        obsolete: impl Future<Output = ()>,
        allowed: impl FnOnce() -> bool,
    ) -> io::Result<bool> {
        let mut socket = tokio::select! {
            biased;
            _ = cancel.cancelled()=>return Ok(false),
            _ = obsolete=>return Ok(false),
            result=self.lock(data.len(),cancel)=>match result {
                Err(e) if e.kind()==io::ErrorKind::InvalidInput=>return Err(io::ErrorKind::WouldBlock.into()),
                result=>result?,
            },
        };
        if cancel.is_cancelled() || !allowed() {
            return Ok(false);
        }
        timeout(self.idle, socket.write_all(data)).await??;
        Ok(true)
    }

    pub(crate) async fn frame<'a>(
        &'a self,
        header: &'a [u8],
        cancel: &CancellationToken,
    ) -> io::Result<Frame<'a>> {
        let socket = self.lock(header.len(), cancel).await?;
        Ok(Frame {
            socket,
            header,
            idle: self.idle,
        })
    }
}

pub(crate) struct Frame<'a> {
    socket: MutexGuard<'a, Output>, // 由本帧独占的写端
    header: &'a [u8],               // 短写后待补的帧头
    idle: Duration,                 // 每次等待写就绪的上限
}

impl Frame<'_> {
    pub(crate) async fn writable(&self) -> io::Result<()> {
        timeout(self.idle, self.socket.socket.writable()).await?
    }

    // 有正文许可才尝试连同帧头一次写出。只结算正文，未写出的许可由限速器归还。
    // started 存在调用方，future 取消后仍可判断连接是否留有半帧。
    pub(crate) fn try_write(&mut self, payload: &[u8], started: &mut bool) -> io::Result<usize> {
        let n = self.socket.try_write(self.header, payload)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        *started = true;
        let control = n.min(self.header.len());
        self.header = &self.header[control..];
        Ok(n - control)
    }
}
