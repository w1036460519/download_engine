//! MSE/PE 仅为兼容旧客户端的传输混淆。对端身份、元数据和分片仍需独立验证。
mod crypto;
mod handshake;

pub(super) use crate::network::direct::cipher::Input;
pub(super) use crypto::Workers;
pub(super) use handshake::{Channel, Negotiated};
use std::sync::{Arc, Mutex};

/// 决定本连接允许的握手方式。入站与出站可以在各自的 Config 中独立设置。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Policy {
    Disabled, // 仅允许普通握手
    #[default]
    Allowed, // 允许两种握手，出站遇到早期断开或超时最多换一种方式重拨一次
    Required, // 必须完成 MSE，禁止回落到普通握手
}

/// 只约束 MSE 协商后的正文。要求持续 RC4 时，必须同时指定 Required。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Payload {
    #[default]
    PreferPlaintext, // 接受两种模式，入站优先明文
    PreferRc4, // 接受两种模式，入站优先 RC4
    Rc4Only,   // 只提供及接受 RC4
}

/// BT 连接的传输策略。默认允许 MSE，无来源提示时出站先发普通握手。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Encryption {
    pub policy: Policy,   // 是否允许普通握手及重拨
    pub payload: Payload, // MSE 正文能力
    pub prefer_mse: bool, // 仅在允许两种方式时决定出站首选
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Mode {
    Plain,  // 普通 BT
    Header, // 仅混淆握手
    Rc4,    // 握手及后续字节持续使用 RC4
}

/// 同方向原生 TCP 连接的累计次数。比例分母只包含已完成的三类握手。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModeCounts {
    pub plain: u64,         // 普通握手
    pub mse_plaintext: u64, // MSE 后正文为明文
    pub mse_rc4: u64,       // MSE 后正文为 RC4
    pub incomplete: u64,    // 已进入握手但失败、超时或被撤销
}

/// 当前引擎的 BT 握手结果。入站与出站按 TCP 建连方向划分，双向传输只计一次。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Handshakes {
    pub incoming: ModeCounts, // 对端发起
    pub outgoing: ModeCounts, // 本地发起
}

#[derive(Clone, Default)]
pub(super) struct Counters(Arc<Mutex<Handshakes>>);

impl crate::EngineHandle {
    /// 返回本次引擎运行中已结束的 BT 握手计数。无任务标识和对端地址，不持久化。
    pub fn bt_handshakes(&self) -> Handshakes {
        *self.bt.handshakes.0.lock().unwrap()
    }
}

// 最外层网络许可可能直接丢弃握手 future。由唯一的守卫在退出时记录结果，避免漏记取消。
pub(super) struct Attempt<'a> {
    pub counters: &'a Counters, // 当前引擎
    pub incoming: bool,         // TCP 方向
    pub mode: Option<Mode>,     // Peer ID 与种子标识均匹配后才赋值
}
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let mut tally = self.counters.0.lock().unwrap();
        let counts = if self.incoming {
            &mut tally.incoming
        } else {
            &mut tally.outgoing
        };
        let n = match self.mode {
            Some(Mode::Plain) => &mut counts.plain,
            Some(Mode::Header) => &mut counts.mse_plaintext,
            Some(Mode::Rc4) => &mut counts.mse_rc4,
            None => &mut counts.incomplete,
        };
        *n = n.saturating_add(1);
    }
}
