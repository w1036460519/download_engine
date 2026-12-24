//! 轻取自研下载内核。每个引擎独立管理任务和带宽。
#![forbid(unsafe_code)]

mod backoff;
mod bandwidth;
pub mod bt;
pub mod controller;
pub mod diagnostics;
pub mod ed2k;
pub mod http;
mod integrity;
pub mod link;
mod model;
pub mod network;
pub mod runtime;
pub mod storage;
mod task;
pub mod transfer;

pub use bandwidth::{
    Bandwidth, BtTraffic, ControlBudget, ControlUsage, Limit, PeerId, Scope, SocketBytes, Usage,
};
pub use controller::{EngineHandle, Management};
pub use model::{
    Direction, Download, Error, Protocol, Share, SharePolicy, Snapshot, TaskId, TaskKey,
};
pub use task::{Engine, Run};
