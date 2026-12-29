//! 已握手连接在暂停期间仍接收扩展编号变更及引荐撤回。只维护状态，不发起传输。
use super::{BtError, Result, Session, Upload, extension, pex};

impl Session<'_> {
    pub(super) async fn extended(&mut self, id: u8, body: &[u8]) -> Result<()> {
        let paused = self.parked || self.gate.paused() || self.gate.changed();
        if paused && !matches!(id, 0 | extension::PEX) {
            return Ok(());
        }
        let ext = self.extensions.as_mut().ok_or(BtError::Wire)?;
        match id {
            // BEP 10 以增量更新同一张编号表，不能漏掉暂停期间的停用或改号。
            // 发送端和会合队列仍受当前连接的暂停信号约束。
            0 => {
                ext.update_with_holepunch(
                    body,
                    self.pex.as_ref().and_then(pex::Channel::settings).is_some(),
                    self.pex.as_ref().is_some_and(pex::Channel::can_punch),
                )?;
                crate::bt::bt_log!(
                    "peer.extensions task={} conn={:?} pex={} holepunch={}",
                    self.task.id.1,
                    self.link.main.connection(),
                    ext.pex.is_some(),
                    ext.holepunch.is_some()
                );
                if let Some(channel) = &self.pex {
                    channel.negotiate(ext);
                }
            }
            extension::HOLEPUNCH => {
                if let Some(channel) = &self.pex {
                    channel.holepunch(body)?;
                }
            }
            extension::PEX => {
                if let Some(channel) = &mut self.pex {
                    channel.receive(body, paused, &mut self.trace)?;
                }
            }
            extension::LOCAL => {
                let extension::Message::Request(index) = extension::parse(body)? else {
                    return Err(BtError::Wire);
                };
                let serving = !self.task.blocked(self.link.source, Upload)
                    && self.link.upload().is_some_and(|c| !c.is_cancelled());
                let response = ext.answer(index, serving.then_some(&self.task.torrent().info))?;
                if let Some(channel) = self.link.upload().filter(|_| serving) {
                    tokio::select! {
                        biased;
                        _ = channel.cancelled() => return Err(BtError::Cancelled),
                        res = self.control(response) => res?,
                    }
                } else {
                    self.control(response).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}
