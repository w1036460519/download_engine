//! 下载协商、远端排名和反向文件请求。传输会话只公开当前任务获准分享的分片。
use super::*;

impl Session<'_> {
    async fn sharing(&self) -> Result<bool> {
        Ok(matches!(
            self.task.h.snapshot(self.task.id).await?.task.share,
            Share::Serving | Share::Available
        ))
    }

    pub(super) async fn begin(&mut self) -> Result<()> {
        self.stage = Stage::Name;
        let mut data = self.task.file.hash.to_vec();
        if self.caps.extended > 0 {
            data.extend(self.task.status(self.sharing().await?));
            if self.caps.extended > 1 {
                data.extend([0; 2]);
            }
        }
        self.send(NAME_REQ, &data).await
    }

    async fn ready(&mut self) -> Result<()> {
        if !self.task.needed(&self.remote) {
            return Err(Ed2kError::Unavailable);
        }
        if self.task.hashes().is_none() {
            self.stage = Stage::Hashes;
            self.send(HASH_REQ, &self.task.file.hash).await
        } else {
            self.ask_again().await
        }
    }

    fn queued(&mut self, rank: Option<u32>, reset: bool) -> Result<()> {
        let grant = self.link.main.ed2k_hints().map_err(|_| Cancelled)?;
        let retry_at = if reset {
            Instant::now() + crate::ed2k::queue::INTERVAL
        } else {
            self.reask.ok_or(Wire)?
        };
        self.reask = Some(retry_at);
        self.stage = Stage::Queue;
        self.peer.set(PeerState::Queued(rank));
        if reset || rank.is_some() {
            crate::ed2k::diagnostics::record(
                Some(self.task.id()),
                "queue",
                false,
                format_args!(
                    "source={} rank={rank:?} retry_s={}",
                    self.peer.source.serial(),
                    retry_at.saturating_duration_since(Instant::now()).as_secs()
                ),
            );
        }
        // 回调仍在本连接上按时重询。不能把远端临时端口交给 TCP/UDP 直连队列。
        if self.caps.callback {
            return Ok(());
        }
        self.task.queue().record(
            crate::ed2k::QueuePosition {
                udp: crate::ed2k::queue::endpoint(self.peer.address, self.caps),
                address: self.peer.address,
                user_hash: self.caps.user,
                rank,
                retry_at,
            },
            grant,
            self.peer.epoch,
            self.peer.source,
            self.caps.udp_version,
        );
        Ok(())
    }

    pub(super) async fn ask_again(&mut self) -> Result<()> {
        self.send(START, &self.task.file.hash).await?;
        self.queued(None, true)?;
        if let Some(sx) = &mut self.peer.sx {
            sx.request(self.task, self.caps, &self.link, &self.writer)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn negotiate(&mut self, frame: Frame) -> Result<()> {
        let file = self.task.file;
        match frame.op {
            NO_FILE | END => {
                frame.file(file.hash)?.end()?;
                if self.link.direction == Download && !self.caps.callback {
                    self.task.queue().leave(self.peer.address);
                }
                return Err(Ed2kError::Unavailable);
            }
            NAME if self.stage == Stage::Name => {
                let mut c = frame.file(file.hash)?;
                c.string()?;
                c.end()?;
                if file.parts() == 1 {
                    self.remote[0] = true;
                    self.ready().await?;
                } else {
                    self.stage = Stage::Status;
                    self.send(STATE_REQ, &file.hash).await?;
                }
            }
            STATE if self.stage == Stage::Status => {
                let mut c = frame.file(file.hash)?;
                let n = c.short()? as usize;
                if n == 0 {
                    self.remote.fill(true);
                } else {
                    if n != file.status_count() {
                        return Err(Wire);
                    }
                    let bits = c.take(n.div_ceil(8))?;
                    for (i, yes) in self.remote.iter_mut().enumerate() {
                        *yes = bits[i / 8] & (1 << (i % 8)) != 0;
                    }
                }
                c.end()?;
                self.ready().await?;
            }
            HASHES if self.stage == Stage::Hashes => {
                let mut c = frame.file(file.hash)?;
                if c.short()? as usize != file.count() {
                    return Err(Ed2kError::HashSet);
                }
                self.task.install(c.0).await?;
                self.ready().await?;
            }
            RANK | RANK_EXT if self.stage == Stage::Queue => {
                let mut c = Cursor(&frame.data);
                let rank = if frame.op == RANK {
                    c.word()?
                } else {
                    let n = c.short()?;
                    if !c.0.is_empty() {
                        c.take(10)?;
                    }
                    n.into()
                };
                c.end()?;
                self.queued(Some(rank), false)?;
            }
            ACCEPT if self.stage == Stage::Queue && frame.data.is_empty() => {
                if !self.caps.callback {
                    self.task.queue().leave(self.peer.address);
                }
                self.reask = None;
                if let Some(sx) = &self.peer.sx {
                    sx.active(self.peer.source, self.caps);
                }
                crate::ed2k::diagnostics::record(
                    Some(self.task.id()),
                    "accepted",
                    false,
                    format_args!(
                        "source={} callback={}",
                        self.peer.source.serial(),
                        self.caps.callback
                    ),
                );
                self.budget.renew();
                self.stage = Stage::Active
            }
            OUT if self.stage == Stage::Active && frame.data.is_empty() => {
                self.work = None;
                if let Some(sx) = &self.peer.sx {
                    sx.withdraw(self.peer.source);
                }
                self.queued(None, true)?;
            }
            _ => return Err(Wire),
        }
        self.phase_end = Instant::now() + self.config.idle_timeout;
        Ok(())
    }

    // 回复文件信息也要检查该任务的分享许可。一个连接不能枚举本机其他文件。
    pub(super) async fn respond(&mut self, frame: Frame) -> Result<()> {
        let file = self.task.file;
        let asked = frame.data.get(..16).ok_or(Wire)?;
        if asked != file.hash || !self.sharing().await? {
            return self.send(NO_FILE, asked).await;
        }
        if self.link.upload().is_none() {
            use crate::network::NetworkError;
            let up = match self.task.h.channel(self.link.source, Upload).await {
                Ok(up) => up,
                Err(
                    NetworkError::Capacity
                    | NetworkError::Control(Error::SharingStopped | Error::NotVerified),
                ) => return self.send(NO_FILE, asked).await,
                Err(e) => return Err(e.into()),
            };
            up.join_download(&self.link.main)?;
            self.link.up = Some(up);
        }
        let channel = self.link.upload().ok_or(Cancelled)?;
        let mut c = frame.file(file.hash)?;
        let mut data = file.hash.to_vec();
        match frame.op {
            NAME_REQ => {
                // 本机未声明扩展请求，仍允许对端附带边界正确的分片图和完整源计数。
                if !c.0.is_empty() {
                    let count = c.short()? as usize;
                    if count != 0 && count != file.status_count() {
                        return Err(Wire);
                    }
                    c.take(count.div_ceil(8))?;
                    if !c.0.is_empty() {
                        c.short()?;
                    }
                }
                c.end()?;
                let name = self.task.name().as_bytes();
                data.extend((name.len() as u16).to_le_bytes());
                data.extend(name);
                self.send(NAME, &data).await?;
            }
            STATE_REQ => {
                c.end()?;
                data.extend(self.task.status(true));
                self.send(STATE, &data).await?;
            }
            HASH_REQ => {
                c.end()?;
                let hashes = self.task.hashes().ok_or(Ed2kError::HashSet)?;
                data.extend((file.count() as u16).to_le_bytes());
                data.extend(hashes[..file.count()].as_flattened());
                self.send(HASHES, &data).await?;
            }
            START => {
                c.end()?;
                if self.blocked(Upload) {
                    return self.send(OUT, &[]).await;
                }
                self.uploads.start(
                    self.task,
                    self.link.source,
                    channel,
                    self.caps.compression,
                    self.caps.mule,
                )?;
            }
            REQUEST | REQUEST64 => {
                let ranges = block::requested(&frame, file, self.caps.large)?;
                self.uploads.request(self.task, ranges)?;
            }
            _ => return Err(Wire),
        }
        // 仅当前文件的有效请求延长上传空闲期限。忽略的扩展帧、拒绝的请求
        // 以及下载中的反向查询都不能替对端续期。
        if self.stage == Stage::Serving {
            self.phase_end = Instant::now() + self.config.idle_timeout;
        }
        Ok(())
    }
}
