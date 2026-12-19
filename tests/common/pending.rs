//! 让测试请求真实进入队列，用轮询结果检查等待状态，不依赖固定休眠。
use std::{future::Future, task::Poll};

pub(crate) async fn pending<T>(mut f: std::pin::Pin<&mut impl Future<Output = T>>) {
    std::future::poll_fn(|cx| {
        assert!(f.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}
