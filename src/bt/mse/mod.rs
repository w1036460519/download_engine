//! MSE/PE 仅为兼容旧客户端的传输混淆。对端身份、元数据和分片仍需独立验证。
mod crypto;
mod handshake;

pub(super) use crate::network::direct::cipher::Input;
pub(super) use crypto::Workers;
pub(super) use handshake::{Channel, Negotiated};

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
