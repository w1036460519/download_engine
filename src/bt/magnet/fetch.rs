//! 一个对端一次只保留一个在途请求。失败不拼接来自不同版本或不同对端的未认证前缀。
use super::{MagnetTask, Metadata, layers::Plan};
use crate::{
    Direction::Download,
    Error,
    bt::{
        BLOCK,
        BtError::{self, MetadataRejected, Wire},
        Config, Result, Swarm, UtpEndpoint, bt_log,
        connect::{Connector, Link},
        extension::{self, Extensions, Message},
        merkle::Hash,
        proof::Query,
        wire::{Event, Reader},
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
    address: SocketAddr,          // 原始候选地址
    epoch: u64,                   // 重拨不可跨越网络版本
    utp: Option<&'a UtpEndpoint>, // 片层补取也使用相同传输
}

struct Peer {
    utp: Option<crate::network::utp::Stream>, // 在退出前确认已发出的字节
    reader: Reader,                           // 控制帧与 MSE 解密状态共用原有会话编解码器
    writer: Writer,                           // 与正文连接共用控制预算
    extensions: Extensions,                   // 按本次连接而非任务分配编号
    link: Link,                               // 持有通道直到所有解析工作完成
    config: Config,                           // 仅本次会话有效的超时及握手选项
}

impl Peer {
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
    async fn response(&mut self, hello: bool) -> Result<Event> {
        let idle = self.config.idle_timeout;
        timeout(idle, async {
            loop {
                match self.reader.next(None).await? {
                    Event::KeepAlive
                    | Event::Bitfield(_)
                    | Event::Have(_)
                    | Event::Choke(_)
                    | Event::Interested(_) => {}
                    Event::Extended(0, body) => {
                        self.extensions.update(&body, false)?;
                        if hello {
                            return Ok(Event::Extended(0, body));
                        }
                        self.extensions.id()?;
                    }
                    Event::Extended(extension::LOCAL, body) => match extension::parse(&body)? {
                        Message::Request(index) => {
                            let reject = self.extensions.answer(index, None)?;
                            self.send(&reject).await?;
                        }
                        _ => return Ok(Event::Extended(extension::LOCAL, body)),
                    },
                    Event::Extended(_, _) => {}
                    Event::HashRequest(q) => self.send(&q.frame(23, &[])).await?,
                    Event::Eof => return Err(MetadataRejected),
                    event @ Event::HashResponse(_, _) => return Ok(event),
                    _ => return Err(Wire),
                }
            }
        })
        .await
        .map_err(|_| BtError::Timeout)?
    }

    async fn start(&mut self) -> Result<()> {
        self.send(&extension::hello(None, None)).await?;
        if !matches!(self.response(true).await?, Event::Extended(0, _)) {
            return Err(Wire);
        }
        Ok(())
    }

    async fn info(&mut self, budget: &Arc<Semaphore>) -> Result<(Vec<u8>, OwnedSemaphorePermit)> {
        self.start().await?;
        // 首次握手必须给出总大小，不能用第 0 块响应中的 total_size 探测。
        let size = self.extensions.size.ok_or(BtError::MetadataSize)?;
        self.extensions.id()?;
        let permit = budget
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let mut raw = Vec::new();
        for index in 0..size.div_ceil(BLOCK) {
            self.send(&self.extensions.request(index)?).await?;
            let Event::Extended(extension::LOCAL, body) = self.response(false).await? else {
                return Err(Wire);
            };
            match extension::parse(&body)? {
                Message::Data(piece, total, bytes)
                    if piece == index
                        && total == size
                        && bytes.len() == (size - raw.len()).min(BLOCK) =>
                {
                    raw.extend_from_slice(bytes);
                }
                Message::Reject(piece) if piece == index => return Err(MetadataRejected),
                _ => return Err(Wire),
            }
        }
        Ok((raw, permit))
    }

    async fn hashes(&mut self, query: Query) -> Result<Vec<Hash>> {
        self.send(&query.frame(21, &[])).await?;
        let Event::HashResponse(received, hashes) = self.response(false).await? else {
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
    async fn open(
        &self,
        dest: Destination<'_>,
        swarm: Swarm,
        v2: Option<Hash>,
        config: Config,
        deadline: Instant,
    ) -> Result<Peer> {
        let connector =
            Connector::new(&self.h, swarm, self.magnet.v1, v2, config, false)?.via(dest.utp);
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
        let swarm = negotiated.swarm;
        let utp = socket.utp();
        crate::bt::diagnostics::connected(self.id, &negotiated, utp.is_some(), true);
        let (input, output) = socket.into_split();
        let (input, encoder) = negotiated.split(input);
        let reader = Reader {
            input,
            swarm,
            budget: self.h.bandwidth(),
            first: true,
        };
        let writer = Writer::with_encoder(output, self.h.bandwidth(), config.idle_timeout, encoder);
        Ok(Peer {
            utp,
            reader,
            writer,
            link,
            extensions: Extensions::default(),
            config,
        })
    }

    /// 向明确授权的指定对端请求元数据和必要的片层。调用方负责筛选地址和资源隐私。
    /// swarm 指定初始寻址版本，deadline 覆盖所有阶段。私有资源、断开、校验失败或撤销时不创建任何文件。
    /// 仅有 v1 地址的混合种子若仍需要片层，将按已验证的 info 向同一端点额外尝试一次 v2。
    pub async fn fetch(
        &self,
        address: SocketAddr,
        swarm: Swarm,
        config: Config,
        deadline: Instant,
    ) -> Result<Metadata> {
        self.fetch_at(
            address,
            swarm,
            config,
            deadline,
            self.h.network().epoch(),
            None,
        )
        .await
    }

    /// 通过授权的 µTP 地址获取完整元数据，必要时仍在同一端口上建立 v2 会话。
    pub async fn fetch_utp(
        &self,
        endpoint: &UtpEndpoint,
        address: SocketAddr,
        swarm: Swarm,
        config: Config,
        deadline: Instant,
    ) -> Result<Metadata> {
        self.fetch_at(
            address,
            swarm,
            config,
            deadline,
            self.h.network().epoch(),
            Some(endpoint),
        )
        .await
    }

    pub(in crate::bt) async fn fetch_at(
        &self,
        address: SocketAddr,
        swarm: Swarm,
        config: Config,
        deadline: Instant,
        epoch: u64,
        utp: Option<&UtpEndpoint>,
    ) -> Result<Metadata> {
        let dest = Destination {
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
            if budget.available_permits() == 0 {
                return Err(Error::Busy.into());
            }
            let state = self.h.snapshot(self.id).await?;
            if state.task.selected_size.is_some() {
                return Err(Error::Conflict.into());
            }
            if state.paused_or_deleting() {
                return Err(Error::Paused.into());
            }
            let mut peer = self
                .open(dest, swarm, self.magnet.v2, config, deadline)
                .await?;
            bt_log!(
                "metadata.handshake task={} swarm={swarm:?} utp={}",
                self.id.1,
                utp.is_some()
            );
            let channel = peer.link.main.clone();
            let magnet = Arc::clone(&self.magnet);
            let (mut plan, permit) = tokio::select! {
                biased;
                _ = channel.cancelled()=>return Err(BtError::Cancelled),
                result = async {
                    let (raw, permit) = peer.info(budget).await?;
                    tokio::task::spawn_blocking(move || Plan::new(&magnet,raw).map(|p| (p,permit)))
                        .await.map_err(|_| BtError::Cancelled)?
                } => result?,
            };
            let redial = !plan.layers.is_empty() && peer.reader.swarm != Swarm::V2;
            drop(channel);
            if redial {
                peer.finish().await?;
                drop(peer);
                peer = self
                    .open(dest, Swarm::V2, plan.v2, config, deadline)
                    .await?;
            }
            let channel = peer.link.main.clone();
            let magnet = Arc::clone(&self.magnet);
            tokio::select! {
                biased;
                _ = channel.cancelled()=>Err(BtError::Cancelled),
                result = async {
                    if redial {
                        peer.start().await?;
                        peer.extensions.id()?;
                    }
                    peer.layers(&mut plan).await?;
                    peer.finish().await?;
                    tokio::task::spawn_blocking(move || {
                        let _permit=permit;
                        plan.finish(&magnet)
                    }).await.map_err(|_|BtError::Cancelled)?
                }=>result,
            }
        };
        crate::bt::utp::run_until(utp, deadline, transfer).await
    }
}
