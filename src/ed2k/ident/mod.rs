//! 可选的 ED2K SecureIdent v1。仅为本次文件连接生成信用索引，不改变连接、文件和队列授权。
mod key;

use super::{
    Config, Ed2kError, Hash, Result, Task,
    wire::{Frame, Op, PUBLIC_KEY, SEC_IDENT, SIGNATURE},
};
use crate::{EngineHandle, Error, network::direct::CryptoWorkers};
use key::{Local, Remote};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::OnceCell;

/// 两次成功证明是否能引用同一份 ED2K 信用。不得用于账号、跨协议节点合并或访问授权。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CreditId([u8; 32]);

/// 仅反映当前连接的识别结果。新连接必须重新证明。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IdentState {
    #[default]
    Unavailable, // 未启用或没有共同版本
    Pending,            // 已发出本轮挑战
    Verified(CreditId), // 仅此状态包含信用索引
    Failed,             // 本轮证明无效，无信用
}

#[derive(Default, Clone)]
pub(super) struct Registry(Arc<OnceCell<Arc<Local>>>);

impl Registry {
    fn local(&self, config: Config) -> Option<&Arc<Local>> {
        self.0.get().filter(|local| local.user == config.user_hash)
    }

    pub fn enabled(&self, config: Config) -> bool {
        self.local(config).is_some()
    }
}

/// 为本引擎显式启用一个 ED2K 专用身份。返回的用户哈希用于 Config、Server 和 Kad。
/// 指定应用私有目录内的绝对文件路径。仅在文件不存在时创建，不覆盖损坏文件。
/// 同一引擎重复使用同一路径返回相同用户，切换路径返回 Conflict。重启后须再次显式启用。
/// SecureIdent v1 是旧式协议证明，不能用作安全认证。
pub async fn enable_secure_ident(handle: &EngineHandle, path: impl Into<PathBuf>) -> Result<Hash> {
    let path = path.into();
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(Error::InvalidInput.into());
    }
    let slot = &handle.ed2k.ident.0;
    let local = slot
        .get_or_try_init(|| async {
            let file = path.clone();
            handle
                .crypto
                .run(move || Local::open(file))
                .await
                .ok_or(Ed2kError::Cancelled)?
                .map(Arc::new)
        })
        .await?;
    if local.path != path {
        return Err(Error::Conflict.into());
    }
    Ok(local.user)
}

pub(super) struct Exchange {
    local: Arc<Local>,
    remote: Option<Arc<Remote>>,
    workers: CryptoWorkers,
    user: Hash,
    challenge: u32,
    request: Option<u32>,
    signed: bool,
    pub state: IdentState,
    pub until: tokio::time::Instant,
}

fn sized(data: &[u8]) -> Vec<u8> {
    let mut bytes = vec![data.len() as u8];
    bytes.extend(data);
    bytes
}

impl Exchange {
    pub fn start(task: &Task, config: Config, user: Hash) -> Result<Self> {
        let local = task
            .h
            .ed2k
            .ident
            .local(config)
            .ok_or(Ed2kError::Handshake)?
            .clone();
        let mut challenge = 0;
        while challenge == 0 {
            challenge = getrandom::u32().map_err(|_| Ed2kError::Handshake)?;
        }
        Ok(Self {
            local,
            remote: None,
            workers: task.h.crypto.clone(),
            user,
            challenge,
            request: None,
            signed: false,
            state: IdentState::Pending,
            until: tokio::time::Instant::now() + config.idle_timeout,
        })
    }

    pub fn challenge(&self) -> Vec<u8> {
        // 不维护远端公钥缓存。每次都请求公钥和签名，不借用旧 TCP 的验证状态。
        let mut data = vec![2];
        data.extend(self.challenge.to_le_bytes());
        data
    }

    // 两端可同时挑战，公钥和挑战的到达顺序不固定。每条连接最多签名、验签各一次。
    pub async fn receive(&mut self, frame: Frame) -> Result<Vec<(Op, Vec<u8>)>> {
        let mut reply = Vec::new();
        if self.state == IdentState::Failed {
            return Ok(reply);
        }
        let data = frame.data.as_slice();
        match frame.op {
            SEC_IDENT if data.len() == 5 && self.request.is_none() => {
                let mut c = super::wire::Cursor(data);
                let kind = c.byte()?;
                let nonce = c.word()?;
                if !matches!(kind, 1 | 2) || nonce == 0 {
                    return self.failed();
                }
                self.request = Some(nonce);
                if kind == 2 {
                    reply.push((PUBLIC_KEY, sized(&self.local.public)));
                }
            }
            PUBLIC_KEY
                if self.remote.is_none()
                    && (2..=81).contains(&data.len())
                    && usize::from(data[0]) + 1 == data.len() =>
            {
                let Some(remote) = Remote::parse(&data[1..]) else {
                    return self.failed();
                };
                if self.local.public == data[1..] {
                    return self.failed();
                }
                self.remote = Some(Arc::new(remote));
            }
            SIGNATURE if self.state == IdentState::Pending && data.len() == 49 && data[0] == 48 => {
                let Some(remote) = self.remote.clone() else {
                    return self.failed();
                };
                let (local, user, nonce) = (self.local.clone(), self.user, self.challenge);
                let result = self
                    .workers
                    .run(move || remote.verify(&local.public, user, nonce, &frame.data[1..]))
                    .await
                    .ok_or(Ed2kError::Cancelled)?;
                let Some(id) = result else {
                    return self.failed();
                };
                self.state = IdentState::Verified(id);
            }
            _ => return self.failed(),
        }
        if !self.signed
            && let (Some(remote), Some(nonce)) = (self.remote.clone(), self.request)
        {
            let local = self.local.clone();
            let sig = self
                .workers
                .run(move || local.sign(&remote, nonce))
                .await
                .ok_or(Ed2kError::Cancelled)??;
            self.signed = true;
            reply.push((SIGNATURE, sized(&sig)));
        }
        Ok(reply)
    }

    fn failed(&mut self) -> Result<Vec<(Op, Vec<u8>)>> {
        self.state = IdentState::Failed;
        Ok(Vec::new())
    }
}
