//! 字节流边界。读写双方都只操作有界缓冲。上层取得正文令牌后才消费或提交字节。
use super::{Driver, Key, Router};
use futures_util::task::AtomicWaker;
use std::{
    collections::VecDeque,
    future::poll_fn,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, ReadBuf},
    sync::Notify,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Buffers {
    pub ready: VecDeque<u8>,          // 仅已按序接收的数据
    pub pending: VecDeque<u8>,        // 已扣正文许可，等待按 MTU 分包
    pub credit: usize,                // 本次窗口允许继续入队的字节
    pub eof: bool,                    // 已按序收到 FIN
    pub closing: bool,                // 写端不再接受新字节
    pub error: Option<io::ErrorKind>, // 向两个方向传递相同的终止原因
}
#[derive(Default)]
pub(super) struct Pipe {
    pub buffers: Mutex<Buffers>, // 只在内存读写时持有
    pub reader: AtomicWaker,     // 唯一的解码端
    pub writer: AtomicWaker,     // 所有发送帧共用的写锁保证只有一个等待者
    pub changed: Notify,         // 读出数据、提交新字节和正常关闭时通知传输任务
    pub stop: CancellationToken, // 强制关闭时立即取消所有等待
    done: CancellationToken,     // 正常关闭或错误退出时唤醒等待方
    pub crossed: OnceLock<u16>,  // 交叉 SYN 改选远端发起的流时，记录唯一的新接收编号
}
impl Pipe {
    pub fn finish(&self, result: io::Result<()>) {
        let mut b = self.buffers.lock().unwrap();
        b.eof = true;
        b.closing = true;
        b.error = result.err().map(|e| e.kind());
        drop(b);
        self.reader.wake();
        self.writer.wake();
        self.done.cancel();
    }
}

struct Owner {
    router: Arc<Router>,            // 当前端口，关闭时解除分派
    key: Key,                       // 远端地址和接收编号
    pipe: Arc<Pipe>,                // 只要还有读写方就保留连接
    initial: Mutex<Option<Driver>>, // 获得拨号或入站额度后才开始握手
}
impl Owner {
    fn current_key(&self) -> Key {
        (
            self.key.0,
            self.pipe.crossed.get().copied().unwrap_or(self.key.1),
        )
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        let mut routes = self.router.routes.lock().unwrap();
        self.pipe.stop.cancel();
        routes.live.remove(&self.current_key());
    }
}

#[derive(Clone)]
pub(crate) struct Stream(Arc<Owner>);
impl Stream {
    pub(super) fn new(driver: Driver) -> Self {
        Self(Arc::new(Owner {
            router: driver.router.clone(),
            key: driver.key,
            pipe: driver.pipe.clone(),
            initial: Mutex::new(Some(driver)),
        }))
    }
    /// 仅在上层确认 BT 身份和连接许可后调用，端口撤销和换网仍会中止本流。
    pub(crate) fn retain_bt(&self) {
        if let Some(route) = self
            .0
            .router
            .routes
            .lock()
            .unwrap()
            .live
            .get_mut(&self.0.current_key())
        {
            route.retained = true;
        }
    }

    /// 仅打洞拨号从发起方转为应答方时为真。上层必须按应答方顺序执行 BT 和 MSE 握手。
    pub(crate) fn accepted_syn(&self) -> bool {
        self.0.pipe.crossed.get().is_some()
    }

    pub(crate) fn remote(&self) -> SocketAddr {
        self.0.key.0
    }
    pub(crate) fn local(&self) -> io::Result<SocketAddr> {
        self.0.router.socket.local_addr()
    }
    pub(crate) async fn start(&self) -> io::Result<()> {
        self.start_with(|| {}).await
    }

    /// 在首次 SYN 实际发出后同步通知一次。准入拒绝、排队取消和重传不会触发。
    pub(crate) async fn start_with(&self, sent: impl FnOnce()) -> io::Result<()> {
        let mut driver = self
            .0
            .initial
            .lock()
            .unwrap()
            .take()
            .ok_or(io::ErrorKind::AlreadyExists)?;
        let stop = self.0.router.stop.clone();
        tokio::select! {
            biased;
            _=stop.cancelled()=>return Err(io::ErrorKind::Interrupted.into()),
            result=driver.start(sent)=>result?,
        }
        let pipe = self.0.pipe.clone();
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _=stop.cancelled()=>Err(io::ErrorKind::Interrupted.into()),
                _=pipe.stop.cancelled()=>Err(io::ErrorKind::Interrupted.into()),
                result=driver.run()=>result,
            };
            pipe.finish(result);
        });
        Ok(())
    }

    pub(crate) async fn close(&self) -> io::Result<()> {
        let pipe = &self.0.pipe;
        pipe.buffers.lock().unwrap().closing = true;
        pipe.changed.notify_one();
        pipe.done.cancelled().await;
        if let Some(e) = pipe.buffers.lock().unwrap().error {
            return Err(e.into());
        }
        Ok(())
    }
    pub(crate) fn try_read(&self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let pipe = &self.0.pipe;
        let mut b = pipe.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Err(e.into());
        }
        if b.ready.is_empty() && !b.eof {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let n = buf.len().min(b.ready.len());
        for (dst, byte) in buf.iter_mut().zip(b.ready.drain(..n)) {
            *dst = byte;
        }
        drop(b);
        pipe.changed.notify_one();
        Ok(n)
    }
    pub(crate) async fn readable(&self) -> io::Result<()> {
        let pipe = &self.0.pipe;
        poll_fn(|cx| {
            pipe.reader.register(cx.waker());
            let b = pipe.buffers.lock().unwrap();
            if let Some(e) = b.error {
                Poll::Ready(Err(e.into()))
            } else if b.eof || !b.ready.is_empty() {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }
    pub(crate) async fn writable(&self) -> io::Result<()> {
        let pipe = &self.0.pipe;
        poll_fn(|cx| {
            pipe.writer.register(cx.waker());
            let b = pipe.buffers.lock().unwrap();
            if let Some(e) = b.error {
                Poll::Ready(Err(e.into()))
            } else if b.closing {
                Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
            } else if b.credit != 0 {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }
    pub(crate) fn try_write(&self, header: &[u8], data: &[u8]) -> io::Result<usize> {
        let pipe = &self.0.pipe;
        let mut b = pipe.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Err(e.into());
        }
        if b.closing {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if b.credit == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let n = b.credit.min(header.len() + data.len());
        b.pending.extend(header.iter().chain(data).take(n));
        b.credit -= n;
        drop(b);
        pipe.changed.notify_one();
        Ok(n)
    }
    pub(crate) async fn write_all(&self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            self.writable().await?;
            match self.try_write(&[], bytes) {
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.pipe.reader.register(cx.waker());
        match self.try_read(buf.initialize_unfilled()) {
            Ok(n) => {
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}
