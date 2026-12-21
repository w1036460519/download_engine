//! 正常连接与最终确认共用发包边界。收尾记录不持有任务、文件、正文或连接名额。
use super::{
    Key, Router,
    wire::{Kind, Packet},
};
use crate::Direction;
use bytes::Bytes;
use std::{io, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub(super) struct Receipt {
    pub key: Key,         // 地址与本地接收编号
    pub generation: u64,  // 暂停后拒绝旧包
    pub expires: Instant, // 不允许重复 FIN 延长期限
    pub id: u16,          // 对端接收编号
    pub seq: u16,         // 当时的下一个发送序号
    pub ack: u16,         // 已提交的 FIN 序号
}
impl Router {
    pub(super) fn remember(&self, receipt: Receipt) {
        let mut recent = self.closed.lock().unwrap();
        if recent.len() == 128 {
            recent.pop_front();
        }
        recent.push_back(receipt);
    }
    pub(super) fn recent(&self, key: Key, generation: u64) -> Option<Receipt> {
        let mut recent = self.closed.lock().unwrap();
        let now = Instant::now();
        while recent.front().is_some_and(|r| r.expires <= now) {
            recent.pop_front();
        }
        recent
            .iter()
            .find(|r| r.key == key && r.generation == generation)
            .copied()
    }

    // 仅答复完全匹配的重复 FIN。控制队列忙时丢弃，不能阻塞其它会话的收包。
    pub(super) async fn repeat_ack(&self, r: Receipt, delay: u32) {
        let state = Packet {
            kind: Kind::State,
            id: r.id,
            seq: r.seq,
            ack: r.ack,
            stamp: 0,
            delay,
            sack: 0,
            window: 0,
            body: Bytes::new(),
        };
        let _ = tokio::time::timeout(
            Duration::from_millis(10),
            self.send(r.key, r.generation, None, &state),
        )
        .await;
    }

    pub(super) async fn send(
        &self,
        key: Key,
        generation: u64,
        active: Option<&CancellationToken>,
        packet: &Packet,
    ) -> io::Result<()> {
        let mut bytes = packet.encode();
        let stop = active.unwrap_or(&self.stop);
        loop {
            self.socket.writable().await?;
            let result = self
                .budget
                .control_message(
                    Direction::Upload,
                    bytes.len() - packet.body.len(),
                    stop,
                    || {
                        if !self.allowed(key.0) {
                            return Err(io::ErrorKind::PermissionDenied.into());
                        }
                        // 关闭与实际发送串行。已有新路由时禁止重放旧连接的终止确认。
                        let routes = self.routes.lock().unwrap();
                        let state = self.net.inner.lock().unwrap();
                        let retained = active.is_some()
                            && routes.live.get(&key).is_some_and(|route| {
                                route.retained && route.generation == generation
                            });
                        if self.stop.is_cancelled()
                            || stop.is_cancelled()
                            || !retained && (state.bt_paused || state.bt_generation != generation)
                            || routes.live.contains_key(&key) != active.is_some()
                        {
                            return Err(io::ErrorKind::Interrupted.into());
                        }
                        bytes[4..8].copy_from_slice(&self.stamp(Instant::now()).to_be_bytes());
                        self.socket
                            .try_send_to(&bytes, key.0)
                            .map(|n| self.budget.sockets.peer_utp.sent(n))
                    },
                )
                .await;
            match result {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(2)).await
                }
                v => return v,
            }
        }
    }
}
