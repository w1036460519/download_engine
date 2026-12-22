//! 应用层读模型。统计只代表本次运行，保存的上限与驱动的临时覆盖分别显示。
use super::{OperationId, Slots};
use crate::{ControlUsage, Limit, Protocol, Scope, Usage, network, transfer::WindowUsage};
use std::{collections::HashSet, num::NonZeroU64};

/// 同一作用域最后一次成功更新的操作号。即使操作日志已裁剪，也可用作下次写入的预期版本。
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct SavedLimit {
    pub revision: OperationId,
    pub limit: Limit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct LimitView {
    pub scope: Scope,
    pub saved: Option<SavedLimit>,
    pub current: Limit,
    pub usage: Usage,
    pub waiting: usize,
}

/// 从总量到单个任务，指定物理连接时还包括它实际绑定的 Peer。不会预留带宽。
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct TrafficView {
    pub layers: Vec<LimitView>,
}

impl TrafficView {
    /// 显式禁止与令牌暂时耗尽分别显示。
    pub fn blocked(&self) -> bool {
        self.layers
            .iter()
            .any(|view| view.current == Limit::Blocked)
    }

    /// 所有速率约束中最低的每秒字节数。None 表示没有数值上限，另查 blocked()。
    /// 共享层还要与其他任务竞争，这个值不代表实际吞吐量。
    pub fn rate_ceiling(&self) -> Option<NonZeroU64> {
        self.layers
            .iter()
            .filter_map(|view| match view.current {
                Limit::Rate {
                    bytes_per_second, ..
                } => Some(bytes_per_second),
                _ => None,
            })
            .min()
    }
}

/// 运行状态与资源用量。分项独立采样，不持有任何许可。
#[derive(Clone, Debug, serde::Serialize)]
pub struct SessionView {
    pub online: bool,
    pub global_paused: bool,
    /// 即使此项为 true，单任务手动停止、暂停和分享目标仍可阻止上传。
    pub sharing_enabled: bool,
    pub paused_protocols: HashSet<Protocol>,
    pub slots: Slots,
    pub active: Slots,
    pub windows: WindowUsage,
    pub network: network::Usage,
    pub bt_traffic: crate::BtTraffic,
    pub bt_quality: Box<crate::bt::quality::Snapshot>,
    pub control_download: ControlUsage,
    pub control_upload: ControlUsage,
}
