//! 引擎级握手计算许可。取消异步等待后，阻塞作业继续持有名额直至计算结束。
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(crate) struct CryptoWorkers(Arc<Semaphore>);
impl Default for CryptoWorkers {
    fn default() -> Self {
        let n = std::thread::available_parallelism().map_or(1, usize::from);
        Self(Arc::new(Semaphore::new(n.min(4))))
    }
}
impl CryptoWorkers {
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        let permit = self.0.clone().acquire_owned().await.ok()?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work()
        })
        .await
        .ok()
    }
}
