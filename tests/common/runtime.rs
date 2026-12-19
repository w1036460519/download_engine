//! 按协议配置回环测试的资源上限，共用应用启动和管理入口。
use crate::common;
use download_kernel::{
    controller::Command,
    http,
    network::{Limits, Policy},
    runtime::{RetryPolicy, Runtime},
    transfer::WindowConfig,
};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

pub(super) fn settings(
    network: Limits,
    windows: WindowConfig,
    timeout: Duration,
) -> download_kernel::runtime::Config {
    download_kernel::runtime::Config {
        controller: common::controller(windows),
        network,
        policy: Policy::default(),
        control_download: common::control(),
        control_upload: common::control(),
        http: http::Client::new(http::Config {
            block_size: 4096.try_into().unwrap(),
            max_redirects: 0,
            idle_timeout: timeout,
            policy: Arc::new(|_, _| false),
        })
        .unwrap(),
        http_jobs: 1.try_into().unwrap(),
        retry: RetryPolicy {
            max_retries: 0,
            initial_delay: timeout,
            max_delay: timeout,
            attempt_timeout: timeout,
        },
    }
}
pub(super) async fn command(app: &Runtime, cmd: Command) {
    timeout(
        common::TIME,
        app.management().submit(cmd).await.unwrap().wait(),
    )
    .await
    .unwrap()
    .unwrap();
}
