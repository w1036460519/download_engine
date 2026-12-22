//! 只推送失效信号，详情由已鉴权的管理请求读取。每个订阅者独立合并未消费的变化。
use super::IO_TIMEOUT;
use std::{io, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Semaphore, watch},
    time::timeout,
};

// 订阅也计入监听器的 32 个连接，避免长连接占满普通管理请求的名额。
const MAX_SUBSCRIBERS: usize = 8;
const KEEP_ALIVE: Duration = Duration::from_secs(30);
// 响应以断开连接作为消息边界。首帧与响应头一起写出，客户端收到后即可同步快照。
const READY: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
    Cache-Control: no-store\r\nConnection: close\r\n\r\ndata: ready\n\n";
const CHANGED: &[u8] = b"data: changed\n\n";
const COMMENT: &[u8] = b": keep-alive\n\n";
const BUSY: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

pub(super) struct Events {
    source: watch::Receiver<()>,
    slots: Semaphore,
}

impl Events {
    pub(super) fn new(source: watch::Receiver<()>) -> Self {
        Self {
            source,
            slots: Semaphore::new(MAX_SUBSCRIBERS),
        }
    }

    pub(super) async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        stream: &mut BufReader<S>,
    ) -> io::Result<()> {
        let Ok(_slot) = self.slots.try_acquire() else {
            return timeout(IO_TIMEOUT, stream.get_mut().write_all(BUSY)).await?;
        };
        let mut events = self.source.clone();
        // 首次同步覆盖此前的变化。从写 ready 之前开始观察，避免漏掉建立连接期间的更新。
        events.mark_unchanged();
        timeout(IO_TIMEOUT, stream.get_mut().write_all(READY)).await??;
        loop {
            let frame = tokio::select! {
                biased;
                // EOF、读错误或额外请求均结束专用流，无需等到下次事件或保活。
                input = stream.fill_buf() => return input.map(|_| ()),
                result = timeout(KEEP_ALIVE, events.changed()) => match result {
                    Ok(Ok(())) => CHANGED,
                    Ok(Err(_)) => return Ok(()),
                    Err(_) => COMMENT,
                },
            };
            // 不为慢客户端维护消息队列。写入阻塞期间的变化由 watch 合并，超时即释放名额。
            timeout(IO_TIMEOUT, stream.get_mut().write_all(frame)).await??;
        }
    }
}

#[cfg(test)]
mod tests;
