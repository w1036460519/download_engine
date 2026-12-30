//! 一个对端一次只保留一个在途请求。托管会话按任务共享分块，完整校验后才解析。
use super::{MagnetTask, Metadata, layers::Plan};
use crate::{
    Direction::Download,
    Error,
    bt::{
        BLOCK,
        BtError::{self, MetadataRejected, Wire},
        Config, Result, UtpEndpoint, bt_log,
        connect::{Connector, Link},
        extension::{self, Extensions, Message},
        merkle::Hash,
        proof::Query,
        wire::{Bits, Event, Reader},
    },
    network::{
        Endpoint,
        direct::{Target, Writer},
    },
};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout},
};

#[derive(Clone, Copy)]
struct Destination<'a> {
    adaptive: Option<crate::bt::adaptive::PeerTiming>,
    status: Option<&'a Arc<crate::network::PeerStatus>>,
    address: SocketAddr,          // 原始候选地址
    epoch: u64,                   // 重拨不可跨越网络版本
    utp: Option<&'a UtpEndpoint>, // 片层补取也使用相同传输
}

#[derive(Clone, Copy)]
enum Expected<'a> {
    Hello,
    Idle(u8),
    Shared(
        usize,
        Option<(&'a super::shared::Lease<'a>, crate::bt::InfoHash)>,
    ),
    Info {
        index: usize,
        total: usize,
        length: usize,
    },
    Hashes,
}

#[derive(Default)]
enum Availability {
    #[default]
    Unknown,
    None,
    All,
    Bits(Bits),
}
#[derive(Default)]
struct Initial {
    availability: Availability,
    fast: Option<crate::bt::fast::FastExtension>,
    have: Vec<u32>,
    unchoked: bool,
    interested: bool,
    overflow: bool,
}

struct Peer {
    local: Option<SocketAddr>,
    initial: Initial,
    remote_id: [u8; 20],
    conn: u32,
    mode: crate::bt::mse::Mode,
    utp: Option<crate::network::utp::Stream>, // 在退出前确认已发出的字节
    reader: Reader,                           // 控制帧与 MSE 解密状态共用原有会话编解码器
    writer: Writer,                           // 与正文连接共用控制预算
    extensions: Extensions,                   // 按本次连接而非任务分配编号
    link: Link,                               // 持有通道直到所有解析工作完成
    config: Config,                           // 仅本次会话有效的超时及握手选项
}

enum SharedResult<'a> {
    Commit(Vec<u8>, super::shared::Winner<'a>),
    Handoff(usize),
}
impl Peer {
    fn handoff(
        self,
        dest: Destination<'_>,
        count: usize,
        task: crate::TaskId,
        identity: crate::bt::InfoHash,
    ) -> Option<Box<crate::bt::Handoff>> {
        let mut initial = self.initial;
        if initial.overflow {
            return None;
        }
        let mut remote = match initial.availability {
            Availability::Bits(bits) => bits,
            Availability::All => Bits::all(count),
            _ if initial.have.is_empty() => return None,
            _ => Bits::new(count),
        };
        if let Some(f) = &mut initial.fast {
            f.validate(count);
        }
        if !remote.fits(count) {
            return None;
        }
        for index in initial.have {
            if index as usize >= count {
                return None;
            }
            remote.set(index);
        }
        if remote.count() == 0 {
            return None;
        }
        // 原磁链许可随 link 释放。只交接已经完成握手的字节流和协议状态。
        Some(crate::bt::Handoff::new(
            task,
            identity,
            dest.address,
            dest.epoch,
            self.local,
            crate::bt::session::Established {
                reader: self.reader,
                fast: initial.fast,
                writer: self.writer,
                remote,
                choked: !initial.unchoked,
                peer_interested: initial.interested,
                extensions: Some(self.extensions),
                conn: self.conn,
                mode: self.mode,
                remote_id: self.remote_id,
            },
        ))
    }

    async fn finish(&self) -> Result<()> {
        if let Some(s) = &self.utp {
            tokio::select! {
                biased;
                _=self.link.main.cancelled()=>return Err(BtError::Cancelled),
                res=timeout(self.config.idle_timeout,s.close())=>res.map_err(|_|BtError::Timeout)??,
            }
        }
        Ok(())
    }

    async fn send(&self, bytes: &[u8]) -> Result<()> {
        self.writer.control::<BtError>(bytes, None).await
    }

    // 无关帧不会重置等待当前答复的时限。未验证完整元数据前一律拒绝反向请求。
    async fn response(&mut self, expected: Expected<'_>) -> Result<Event> {
        let idle = self.config.idle_timeout;
        timeout(idle, async {
            loop {
                let event=match expected {
                    Expected::Idle(byte)=>self.reader.decode(None,Some(byte)).await?,
                    _=>self.reader.metadata().await?,
                };
                match event {
                    Event::KeepAlive => {}
                    Event::Bitfield(bits) => self.initial.availability=Availability::Bits(bits),
                    Event::HaveAll => self.initial.availability=Availability::All,
                    Event::HaveNone => self.initial.availability=Availability::None,
                    Event::AllowedFast(i) => {self.initial.fast.as_mut().ok_or(Wire)?.allow(i);}
                    Event::Have(i) => {
                        // 验证前禁止按不可信的 Piece 编号分配内存。
                        if self.initial.have.len() < 1024 { self.initial.have.push(i); }
                        else { self.initial.overflow = true; }
                    }
                    Event::Choke(stop) => self.initial.unchoked = !stop,
                    Event::Interested(want) => self.initial.interested = want,
                    Event::Extended(0, body) => {
                        // 只记住对方声明的能力。公开性验证前不声明、不处理 PEX。
                        if self.extensions.update(&body,true).is_err(){
                            self.extensions.update(&body,false)?;
                        }
                        if let Expected::Shared(_,Some((lease,id)))=expected && let Some(n)=self.extensions.size {
                            lease.observe(n,id);
                        }
                        if matches!(expected, Expected::Hello) {
                            return Ok(Event::Extended(0, body));
                        }
                        self.extensions.id()?;
                    }
                    Event::Extended(extension::LOCAL, body) => {
                        match extension::parse(&body) {
                            Ok(Message::Request(index)) => {
                                let reject = self.extensions.answer(index, None)?;
                                self.send(&reject).await?;
                            }
                            Ok(Message::Data(piece, size, data))
                                if matches!(expected,Expected::Shared(i,_) if i==piece && size<=crate::bt::bencode::MAX_BYTES && size.saturating_sub(i*BLOCK).min(BLOCK)==data.len()) ||
                                 matches!(expected, Expected::Info { index, total, length }
                                    if piece == index && size == total && data.len() == length) =>
                            {
                                self.reader.skipped = 0;
                                return Ok(Event::Extended(extension::LOCAL, body));
                            }
                            Ok(Message::Reject(piece))
                                if matches!(expected, Expected::Shared(index,_)|Expected::Info { index, .. } if piece == index) =>
                            {
                                return Err(MetadataRejected);
                            }
                            _ => self.reader.skip_invalid()?,
                        }
                    }
                    Event::Extended(_, _) => {}
                    Event::HashRequest(q) => self.send(&q.frame(23, &[])).await?,
                    Event::Eof => return Err(MetadataRejected),
                    event @ Event::HashResponse(_, _) => return Ok(event),
                    _ => return Err(Wire),
                }
 if matches!(expected,Expected::Idle(_)){return Ok(Event::KeepAlive)}
            }
        })
        .await
        .map_err(|_| BtError::Timeout)?
    }

    async fn start(&mut self) -> Result<()> {
        if self.reader.fast {
            self.send(&crate::bt::wire::frame(15, &[])).await?;
        }
        self.send(&extension::hello(None, None)).await?;
        if !matches!(self.response(Expected::Hello).await?, Event::Extended(0, _)) {
            return Err(Wire);
        }
        Ok(())
    }

    async fn shared<'a>(
        &mut self,
        a: &'a crate::bt::discovery::Activity,
        managed: bool,
        pool: &'a super::MetadataPool,

        id: crate::bt::InfoHash,
    ) -> Result<SharedResult<'a>> {
        use super::shared::Action;
        use crate::bt::adaptive::Operation;
        use tokio::io::AsyncReadExt;
        let handshake = if managed {
            a.peer.timing.lock().unwrap().budget(Operation::Handshake)
        } else {
            self.config.idle_timeout
        };
        timeout(handshake, self.start())
            .await
            .map_err(|_| BtError::Timeout)??;
        self.extensions.id()?;
        let mut change = pool.changed.subscribe();
        let mut reported = None;
        loop {
            change.borrow_and_update();
            match pool.next(a.peer.id, reported.or(self.extensions.size), id) {
                Action::Handoff(count) => return Ok(SharedResult::Handoff(count)),
                Action::Finish(bytes, winner) => {
                    a.state.running(crate::network::PeerOperation::Metadata);
                    return Ok(SharedResult::Commit(bytes, winner));
                }
                Action::Wait(until) => {
                    a.state.idle(!self.initial.unchoked);
                    // 只允许在帧边界取消读取，保证交接时解密和帧状态一致。
                    tokio::select! {
                      _=change.changed()=>{},
                      _=async{if let Some(t)=until{tokio::time::sleep_until(t).await}},if until.is_some()=>{},
                      first=self.reader.input.read_u8()=>{self.response(Expected::Idle(first?)).await?;}
                    }
                }
                Action::Fetch(lease) => {
                    a.state.running(crate::network::PeerOperation::Metadata);
                    let index = lease.index;
                    let budget = if managed {
                        a.peer.timing.lock().unwrap().budget(Operation::Metadata)
                    } else {
                        std::time::Duration::from_secs(5)
                    };
                    self.send(&self.extensions.request(index)?).await?;
                    let sent = Instant::now();
                    let event = timeout(
                        budget,
                        self.response(Expected::Shared(index, Some((&lease, id)))),
                    )
                    .await
                    .map_err(|_| BtError::Timeout)??;
                    let Event::Extended(extension::LOCAL, body) = event else {
                        return Err(Wire);
                    };
                    let Message::Data(_, total, data) = extension::parse(&body)? else {
                        return Err(Wire);
                    };
                    let elapsed = sent.elapsed();
                    if lease.commit(total, data, id) {
                        a.peer.timing.lock().unwrap().success(elapsed);
                        reported = Some(total);
                    }
                }
            }
        }
    }
    async fn info(&mut self, budget: &Arc<Semaphore>) -> Result<(Vec<u8>, OwnedSemaphorePermit)> {
        self.start().await?;
        let mut raw = Vec::new();
        let size = if let Some(n) = self.extensions.size {
            self.extensions.id()?;
            n
        } else {
            self.extensions.id().map_err(|_| BtError::MetadataSize)?;
            self.send(&self.extensions.request(0)?).await?;
            let Event::Extended(extension::LOCAL, body) =
                self.response(Expected::Shared(0, None)).await?
            else {
                return Err(Wire);
            };
            let Message::Data(_, n, data) = extension::parse(&body)? else {
                return Err(Wire);
            };
            raw.extend_from_slice(data);
            n
        };
        let permit = budget
            .clone()
            .acquire_many_owned(size as u32)
            .await
            .map_err(|_| BtError::Cancelled)?;
        for index in usize::from(!raw.is_empty())..size.div_ceil(BLOCK) {
            self.send(&self.extensions.request(index)?).await?;
            let length = (size - raw.len()).min(BLOCK);
            let expected = Expected::Info {
                index,
                total: size,
                length,
            };
            let Event::Extended(extension::LOCAL, body) = self.response(expected).await? else {
                return Err(Wire);
            };
            if raw.capacity() - raw.len() < length {
                raw.reserve_exact((raw.len().max(BLOCK)).min(size - raw.len()));
            }
            raw.extend_from_slice(&body[body.len() - length..]);
        }
        Ok((raw, permit))
    }

    async fn hashes(&mut self, query: Query) -> Result<Vec<Hash>> {
        self.send(&query.frame(21, &[])).await?;
        let Event::HashResponse(received, hashes) = self.response(Expected::Hashes).await? else {
            return Err(Wire);
        };
        if query != received {
            return Err(Wire);
        }
        hashes.ok_or(MetadataRejected)
    }

    async fn layers(&mut self, plan: &mut Plan) -> Result<()> {
        let (layers, bytes) = plan.output();
        for layer in layers {
            layer.begin(bytes);
            for query in layer.queries() {
                let nodes = self.hashes(query).await?;
                layer.append(bytes, query, &nodes)?;
            }
        }
        Ok(())
    }
}

impl MagnetTask {
    async fn open(&self, dest: Destination<'_>, config: Config, deadline: Instant) -> Result<Peer> {
        let connector = Connector::new(&self.h, self.magnet.identity, config, false)?
            .via(dest.utp)
            .timing(dest.adaptive);
        let target = Target {
            address: dest.address,
            stream: None,
            direction: Download,
            endpoint: Endpoint::Bt {
                swarm: self.magnet.source,
                verified: None,
            },
            epoch: dest.epoch,
            deadline,
            idle: config.idle_timeout,
        };
        let (link, socket, negotiated) = target
            .open(
                &self.h,
                self.id,
                crate::controller::SourcePhase::Magnet,
                connector,
            )
            .await?;
        if !negotiated.extended {
            return Err(MetadataRejected);
        }

        let utp = socket.utp();
        if let Some(status) = dest.status {
            link.main
                .register_bt(config.peer_id, negotiated.peer_id, 0, status.clone())?;
            status.running(crate::network::PeerOperation::Metadata);
        }
        let conn = crate::bt::diagnostics::connected(self.id, &negotiated, utp.is_some(), true);
        let remote_id = negotiated.peer_id;
        let mode = negotiated.mode;
        let local = socket.local_addr().ok();
        let (input, output) = socket.into_split();
        let fast = negotiated.fast;
        let (input, encoder) = negotiated.split(input);
        let reader = Reader {
            fast,
            input,
            tree: self.magnet.identity.sha256().is_some(),
            budget: self.h.bandwidth(),
            first: true,
            frame_kind: None,
            skipped: 0,
        };
        let writer = Writer::with_encoder(output, self.h.bandwidth(), config.idle_timeout, encoder);
        Ok(Peer {
            local,
            initial: Initial {
                fast: fast.then(Default::default),
                ..Initial::default()
            },
            conn,
            remote_id,
            mode,
            utp,
            reader,
            writer,
            link,
            extensions: Extensions::default(),
            config,
        })
    }

    /// 向明确授权的指定对端请求元数据和必要的片层。调用方负责筛选地址和资源隐私。
    /// deadline 覆盖所有阶段。私有资源、断开、校验失败或撤销时不创建任何文件。
    pub async fn fetch(
        &self,
        address: SocketAddr,

        config: Config,
        deadline: Instant,
    ) -> Result<Metadata> {
        self.fetch_at(
            address,
            config,
            deadline,
            self.h.network().epoch(),
            None,
            None,
        )
        .await
    }

    /// 通过授权的 µTP 地址获取完整元数据。
    pub async fn fetch_utp(
        &self,
        endpoint: &UtpEndpoint,
        address: SocketAddr,

        config: Config,
        deadline: Instant,
    ) -> Result<Metadata> {
        self.fetch_at(
            address,
            config,
            deadline,
            self.h.network().epoch(),
            Some(endpoint),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::bt) async fn fetch_at(
        &self,
        address: SocketAddr,

        config: Config,
        deadline: Instant,
        epoch: u64,
        utp: Option<&UtpEndpoint>,
        activity: Option<&Arc<crate::bt::discovery::Activity>>,
    ) -> Result<Metadata> {
        let status = activity.map(|a| &a.state);
        let dest = Destination {
            adaptive: activity
                .filter(|_| self.h.network().task_scoped())
                .map(|a| *a.peer.timing.lock().unwrap()),
            status,
            address,
            epoch,
            utp,
        };
        if let Some(ep) = utp {
            ep.check(&self.h.network())?;
        }
        if deadline <= Instant::now() {
            return Err(BtError::Timeout);
        }
        let transfer = async {
            // 慢拨号只占用网络名额。握手通过后才竞争元数据内存，未取得许可绝不请求元数据。
            let budget = &self.h.bt.metadata.0;
            let state = self.h.snapshot(self.id).await?;
            if state.task.selected_size.is_some() {
                return Err(Error::Conflict.into());
            }
            if state.paused_or_deleting() {
                return Err(Error::Paused.into());
            }
            let mut peer = self.open(dest, config, deadline).await?;
            if let Some(a) = activity {
                a.peer.timing.lock().unwrap().connected();
            }
            bt_log!(
                "metadata.handshake task={} utp={}",
                self.id.1,
                utp.is_some()
            );
            let channel = peer.link.main.clone();
            let magnet = Arc::clone(&self.magnet);
            let mut winner = None;
            if let Some(a) = activity
                && let Some(pool) = &a.metadata
            {
                let result = tokio::select! {
                  _=channel.cancelled()=>return Err(BtError::Cancelled),
                  res=peer.shared(a,dest.adaptive.is_some(),pool,magnet.identity)=>res?,
                };
                match result {
                    SharedResult::Commit(v, g) => winner = Some((v, g)),
                    SharedResult::Handoff(count) => {
                        if utp.is_none()
                            && let Some(h) = peer.handoff(dest, count, self.id, magnet.identity)
                        {
                            pool.retain(h)
                        }
                        return Err(BtError::Cancelled);
                    }
                }
            }
            let (raw, permit, mut guard) = if let Some((v, g)) = winner {
                (v, None, Some(g))
            } else {
                let (v, p) = tokio::select! {_=channel.cancelled()=>return Err(BtError::Cancelled), result=peer.info(budget)=>result?};
                (v, Some(p), None)
            };
            let (mut plan, permit) = tokio::select! {
                biased;
                _ = channel.cancelled()=>return Err(BtError::Cancelled),
                result = async {
                    tokio::task::spawn_blocking(move || Plan::new(&magnet,raw).map(|p| (p,permit)))
                        .await.map_err(|_| BtError::Cancelled)?
                } => result?,
            };
            let magnet = Arc::clone(&self.magnet);
            tokio::select! {
                biased;
                _ = channel.cancelled()=>Err(BtError::Cancelled),
                result = async {
                    peer.layers(&mut plan).await?;
                    peer.finish().await?;
                    let mut metadata = tokio::task::spawn_blocking(move || {
                        let _permit=permit;
                        plan.finish(&magnet)
                    }).await.map_err(|_|BtError::Cancelled)??;
                    if status.is_some() && utp.is_none() && !metadata.torrent().is_private() {
                        let count = metadata.torrent().hashes.len();
                        metadata.handoff.extend(peer.handoff(dest,count,self.id,metadata.torrent().identity()));
                    }
                    if let Some(g)=&mut guard{g.published=true;} Ok(metadata)
                }=>result,
            }
        };
        crate::bt::utp::run_until(utp, deadline, transfer).await
    }
}
