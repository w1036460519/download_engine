//! 主动选择一个经路由验证的 Buddy。只使用独占 TCP 控制通道，无任何文件读写许可。
use super::{
    Addr, CallbackListener, Contact, Core, Id, PeerPolicy, Tracking,
    invitation::{Hint, Reply},
    rpc::Calls,
    valid,
    wire::{self as kad, Answer, Request, source::Kind},
};
use crate::{
    Bandwidth, Error,
    ed2k::{
        Config, Ed2kError, Result, connect,
        wire::{self, Cursor},
    },
    network::{NetworkError, ipv4_scope},
};
use std::time::Duration;
use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until, timeout_at},
};

const PING: wire::Op = (0xc5, 0x9f);
const PONG: wire::Op = (0xc5, 0xa0);
const CALLBACK: wire::Op = (0xc5, 0x99);
const SEND_EVERY: Duration = Duration::from_secs(600);
const REPLY_GAP: Duration = Duration::from_secs(180);
const SILENCE: Duration = Duration::from_secs(1500);

struct Buddy {
    connected: Instant, // 从握手完成起计时，调度延迟不能延长存活期
    id: Id,
    file: Id,
    via: Contact,
    allowed: PeerPolicy,
    peer: PeerPolicy,
    tx: mpsc::Sender<Hint>,
    budget: Bandwidth,
}

impl Buddy {
    fn allowed(&self) -> bool {
        let udp = self.via.address;
        let tcp = Addr::new(*udp.ip(), self.via.tcp_port);
        (self.allowed)(udp) && (self.allowed)(tcp) && (self.peer)(tcp)
    }

    fn forward(&self, data: &[u8]) -> Result<bool> {
        let mut c = Cursor(data);
        let id = kad::id(&mut c)?;
        let file = kad::id(&mut c)?;
        let address = Addr::new(c.word()?.into(), c.short()?);
        c.end()?;
        if id != self.id
            || file != self.file
            || !valid(address)
            || ipv4_scope(*address.ip()) != ipv4_scope(*self.via.address.ip())
            || !(self.peer)(address)
        {
            return Ok(false);
        }
        let _ = self.tx.try_send(Hint {
            address,
            user: None,
            options: None,
            received: Instant::now(),
        });
        Ok(true)
    }

    async fn run(self, socket: crate::ed2k::obfuscation::Socket) -> Result<()> {
        let (mut reader, writer) = socket.into_split(self.budget.clone(), SILENCE);
        let mut next = self.connected + SEND_EVERY;
        let mut reply_at = Instant::now();
        let mut received = self.connected;
        let mut waiting = false;
        loop {
            // 保留读到一半的帧。发送 Ping 不延长接收期限，也不重置帧读取。
            let frame = wire::read(&mut reader, &self.budget);
            tokio::pin!(frame);
            let frame = loop {
                tokio::select! {
                    biased;
                    _=sleep_until(received+SILENCE)=>return Err(Ed2kError::Timeout),
                    _=sleep_until(next)=>{
                        if !self.allowed() {return Err(Ed2kError::Cancelled);}
                        timeout_at(received+SILENCE,wire::message(&writer,PING,&[]))
                            .await.map_err(|_|Ed2kError::Timeout)??;
                        waiting=true;
                        next=Instant::now()+SEND_EVERY;
                    }
                    r=&mut frame=>break r?.ok_or(Ed2kError::Cancelled)?,
                }
            };
            if !self.allowed() || frame.body != 0 {
                return Err(Ed2kError::Cancelled);
            }
            let now = Instant::now();
            match frame.op {
                CALLBACK if self.forward(&frame.data)? => received = now,
                PING if frame.data.is_empty() && now >= reply_at => {
                    received = now;
                    reply_at = now + REPLY_GAP;
                    timeout_at(received + SILENCE, wire::message(&writer, PONG, &[]))
                        .await
                        .map_err(|_| Ed2kError::Timeout)??;
                }
                PONG if frame.data.is_empty() && waiting => {
                    waiting = false;
                    received = now;
                }
                _ => (),
            }
        }
    }
}

impl Tracking {
    /// 通过当前路由表内一个已验证的 Kad 节点建立标准 Buddy 控制连接。
    /// 配置中的预期用户仅检查 Buddy。对文件请求者的审核由邀请处理方独立执行。
    /// 成功后才允许以该 Buddy 发布本任务。丢弃监听器、撤销分享、失联或到期即停用。
    pub async fn buddy(
        &self,
        via: Contact,
        config: Config,
        deadline: Instant,
    ) -> Result<CallbackListener<'_>> {
        let core = self.node.core()?;
        let tcp = Addr::new(*via.address.ip(), via.tcp_port);
        if config.user_hash != self.user || config.port.get() != core.local.tcp_port {
            return Err(Error::Conflict.into());
        }
        if !core.allowed(via.address)
            || !core.allowed(tcp)
            || !(self.allow)(tcp)
            || !core.table.lock().unwrap().verified(via)
        {
            return Err(NetworkError::Policy.into());
        }
        let id = core.local.id.map(|b| !b);
        if id == [0; 16] {
            return Err(Ed2kError::Capability);
        }
        let wire_id = std::array::from_fn(|i| id[i ^ 3]);
        let listener = self.listen(
            &core,
            Kind::Buddy {
                via: via.address,
                wire_id,
            },
            deadline,
        )?;
        let establish = self.establish(&core, via, id, config, &listener, deadline);
        let (link, stream) = tokio::select! {
            biased;
            _=listener.stop.cancelled()=>return Err(Ed2kError::Cancelled),
            r=timeout_at(deadline,establish)=>r.map_err(|_|Ed2kError::Timeout)??,
        };
        let job = Buddy {
            connected: Instant::now(),
            id,
            file: self.task.file.hash,
            via,
            allowed: core.settings.allow.clone(),
            peer: self.allow.clone(),
            tx: core.buddy_ready(listener.generation)?,
            budget: core.budget.clone(),
        };
        let stop = listener.stop.clone();
        tokio::spawn(async move {
            let _guard = stop.clone().drop_guard();
            tokio::select! {
                biased;
                _=stop.cancelled()=>(),
                _=link.main.cancelled()=>(),
                _=timeout_at(deadline,job.run(stream))=>(),
            }
        });
        Ok(listener)
    }

    async fn establish(
        &self,
        core: &Core,
        via: Contact,
        id: Id,
        mut config: Config,
        listener: &CallbackListener<'_>,
        deadline: Instant,
    ) -> Result<(
        crate::network::direct::Link,
        crate::ed2k::obfuscation::Socket,
    )> {
        let round = core.lease.file_round(self.task.id, true)?;
        let calls = Calls::new(core, &round);
        let request = Request::FindBuddy {
            buddy: id,
            user: self.user,
            port: config.port.get(),
        };
        let Answer::Buddy {
            user,
            port,
            options,
            ..
        } = calls.request(via.address, request, Some(via)).await?
        else {
            return Err(Ed2kError::Wire);
        };
        if port != via.tcp_port
            || user == [0; 16]
            || user == self.user
            || config.expected_user.is_some_and(|h| h != user)
        {
            return Err(Ed2kError::Handshake);
        }
        config.expected_user = Some(user);
        let address = Addr::new(*via.address.ip(), port);
        let node = core.settings.allow.clone();
        let peer = self.allow.clone();
        let reply = Reply {
            options: Some(options),
            address,
            allow: std::sync::Arc::new(move |a| node(a) && node(via.address) && peer(a)),
            udp: core.local.address.port(),
            stop: listener.stop.clone(),
            until: deadline,
        };
        let (link, stream, caps) = self
            .task
            .open_reply(
                config,
                address.into(),
                connect::Reply::Kad(reply),
                round.epoch,
                deadline,
            )
            .await?;
        if caps.kad_port != via.address.port() || caps.kad_version == 0 {
            return Err(Ed2kError::Handshake);
        }
        Ok((link, stream))
    }
}
