//! 列表和详情共用同一映射。只公开固定状态、错误分类和 HTTP 响应码。
//! 不序列化协议错误、系统时间点、任务来源或对端返回的文本。
use super::value;
use download_kernel::{
    Error,
    bt::{BtError, discovery},
    ed2k::Ed2kError,
    http::HttpError,
    network::{Failure, NetworkError},
    runtime::{BtState, DriverState, Ed2kState, HttpState, TaskStatus},
};
use serde_json::Value;
use std::io::ErrorKind;

pub(super) fn summary(task: TaskStatus) -> Result<Value, Error> {
    let mut item = Value::Object(Default::default());
    item["task_id"] = value(task.id)?;
    item["view"] = value(task.view)?;
    // 调度前没有协议驱动，外部状态仍由已保存的任务与暂停意图决定。
    if matches!(
        task.driver,
        DriverState::Http(HttpState::AwaitingSource)
            | DriverState::Bt(BtState::AwaitingSource)
            | DriverState::Ed2k(Ed2kState::AwaitingSource)
    ) {
        let view = task.view;
        item["state"] = if view.task.download == download_kernel::Download::Completed {
            "Completed"
        } else if view.task.paused || view.global_paused || view.protocol_paused {
            "Paused"
        } else {
            "Queued"
        }
        .into();
    } else {
        apply_state(&mut item, task.driver);
    }
    Ok(item)
}

fn apply_state(item: &mut Value, driver: DriverState) {
    use DriverState::{Bt, Ed2k, Http};
    let state = match driver {
        Http(HttpState::AwaitingSource)
        | Bt(BtState::AwaitingSource)
        | Ed2k(Ed2kState::AwaitingSource) => "AwaitingSource",
        Http(HttpState::Queued) | Bt(BtState::Queued) | Ed2k(Ed2kState::Queued) => "Queued",
        Http(HttpState::Paused) | Bt(BtState::Paused) | Ed2k(Ed2kState::Paused) => "Paused",
        Http(HttpState::Offline) | Bt(BtState::Offline) | Ed2k(Ed2kState::Offline) => "Offline",
        Http(HttpState::Blocked) | Bt(BtState::Blocked) | Ed2k(Ed2kState::Blocked) => "Blocked",
        Http(HttpState::Completed) | Bt(BtState::Completed) | Ed2k(Ed2kState::Completed) => {
            "Completed"
        }
        Http(HttpState::Closed) | Bt(BtState::Closed) | Ed2k(Ed2kState::Closed) => "Closed",
        Http(HttpState::Removed) | Bt(BtState::Removed) | Ed2k(Ed2kState::Removed) => "Removed",
        Http(HttpState::Running) => "Running",
        Bt(BtState::Resolving) => "Resolving",
        Bt(BtState::AwaitingLayout) => "AwaitingLayout",
        Bt(BtState::Downloading) | Ed2k(Ed2kState::Downloading) => "Downloading",
        Bt(BtState::Seeding) => "Seeding",
        Ed2k(Ed2kState::Sharing) => "Sharing",
        // 等待重试时，分类只说明最近一次请求的结果，不能把任务标为终止失败。
        Http(HttpState::Waiting { reason, .. }) | Http(HttpState::Failed(reason)) => {
            if let HttpError::Status(status) | HttpError::RetryAfter { status, .. } = reason {
                item["http_status"] = status.into();
            }
            item["failure_kind"] = http_kind(reason).into();
            if matches!(driver, Http(HttpState::Waiting { .. })) {
                "Waiting"
            } else {
                "Failed"
            }
        }
        Bt(BtState::Failed(reason)) => {
            item["failure_kind"] = match reason {
                discovery::Failure::Peer(BtError::Network(e)) => network_kind(e),
                discovery::Failure::Peer(BtError::Timeout) => "network_timeout",
                discovery::Failure::Peer(BtError::HandshakeInterrupted) => "connection",
                discovery::Failure::Peer(BtError::Io(e)) => io_kind(e),
                discovery::Failure::Peer(BtError::Kernel(e)) => kernel_kind(e),
                _ => "torrent",
            }
            .into();
            "Failed"
        }
        Ed2k(Ed2kState::Failed(reason)) => {
            item["failure_kind"] = match reason {
                Ed2kError::Network(e) => network_kind(e),
                Ed2kError::Timeout => "network_timeout",
                Ed2kError::Io(e) => io_kind(e),
                Ed2kError::Kernel(e) => kernel_kind(e),
                _ => "kernel",
            }
            .into();
            "Failed"
        }
    };
    item["state"] = state.into();
}

fn http_kind(reason: HttpError) -> &'static str {
    match reason {
        HttpError::Status(_) | HttpError::RetryAfter { .. } => "http_status",
        HttpError::Network(e) => network_kind(e),
        HttpError::Kernel(e) => kernel_kind(e),
        HttpError::Io(e) => io_kind(e),
        HttpError::Timeout => "network_timeout",
        HttpError::Incomplete => "unexpected_eof",
        HttpError::Header | HttpError::Encoding | HttpError::Range | HttpError::Redirect => {
            "invalid_response"
        }
        HttpError::Policy | HttpError::Address | HttpError::Cancelled => "kernel",
    }
}

fn kernel_kind(reason: Error) -> &'static str {
    match reason {
        Error::Storage | Error::InvalidStore | Error::FileChanged => "disk_io",
        Error::TimedOut => "network_timeout",
        _ => "kernel",
    }
}

fn network_kind(reason: NetworkError) -> &'static str {
    match reason {
        NetworkError::Control(e) => kernel_kind(e),
        NetworkError::Failed(Failure::Timeout) => "network_timeout",
        NetworkError::Failed(Failure::Refused | Failure::Unreachable) => "connection",
        _ => "network",
    }
}

fn io_kind(reason: ErrorKind) -> &'static str {
    match reason {
        ErrorKind::TimedOut => "network_timeout",
        ErrorKind::UnexpectedEof => "unexpected_eof",
        ErrorKind::ConnectionRefused
        | ErrorKind::HostUnreachable
        | ErrorKind::NetworkUnreachable => "connection",
        _ => "network",
    }
}

#[cfg(test)]
mod tests;
