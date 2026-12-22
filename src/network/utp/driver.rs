//! 单连接的传输任务。握手前不应答入站 SYN，关闭等待已经提交的字节获得确认。
use super::send::Receipt;
use super::{
    Arrival, Key, Punch, Router,
    flow::{Receive, SendWindow},
    stream::Pipe,
    wire::{Kind, MSS, Packet},
};
use bytes::Bytes;
use futures_util::FutureExt;
use std::{
    io,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until, timeout},
};

pub(super) struct Driver {
    pub router: Arc<Router>,          // 当前网络上的共享 UDP 套接字
    pub key: Key,                     // 远端地址和本地接收编号
    pub pipe: Arc<Pipe>,              // 对接 BT 有界字节流
    generation: u64,                  // 握手后托管路由保留初始代号
    inbound: mpsc::Receiver<Arrival>, // 仅接收地址和编号匹配的包
    syn: Option<Arrival>,             // 入站首次请求
    punch: Option<Punch>,             // 只在 BEP 55 的 SYN 协商阶段持有
    send_id: u16,                     // 对端接收编号
    tx: SendWindow,                   // 出站队列与拥塞状态
    rx: Receive,                      // 乱序和累计确认
    delay: u32,                       // 最近收到的单向延迟样本
    advertised: usize,                // 上次实际发出的接收窗口
    fin: bool,                        // 已发送本机 FIN 或已允许确认对端 FIN
    probe: Instant,                   // 零窗口探测时间
}
impl Driver {
    pub fn new(
        router: Arc<Router>,
        key: Key,
        generation: u64,
        inbound: mpsc::Receiver<Arrival>,
        syn: Option<Arrival>,
        punch: Option<Punch>,
    ) -> Self {
        Self {
            router,
            key,
            generation,
            inbound,
            syn,
            punch,
            pipe: Default::default(),
            send_id: key.1,
            tx: SendWindow::new(1, 0),
            rx: Receive::new(0),
            delay: 0,
            advertised: 0,
            fin: false,
            probe: Instant::now() + Duration::from_secs(1),
        }
    }
    fn window(&self) -> usize {
        self.rx.free(self.pipe.buffers.lock().unwrap().ready.len())
    }
    fn measure(&mut self, arrival: &Arrival) {
        self.delay = self
            .router
            .stamp(arrival.at)
            .wrapping_sub(arrival.packet.stamp);
    }
    async fn send(&mut self, kind: Kind, seq: u16, body: Bytes) -> io::Result<()> {
        let window = self.window();
        let packet = Packet {
            kind,
            seq,
            body,
            id: self.send_id,
            stamp: 0,
            delay: self.delay,
            window: window as u32,
            // 对端仍需确认本机的末帧。若尚未送完，只确认 FIN 之前的连续数据。
            ack: if self.rx.eof && !self.fin {
                self.rx.ack.wrapping_sub(1)
            } else {
                self.rx.ack
            },
            sack: self.rx.sack(),
        };
        self.router
            .send(self.key, self.generation, Some(&self.pipe.stop), &packet)
            .await?;
        self.advertised = window;
        Ok(())
    }
    async fn state(&mut self) -> io::Result<()> {
        self.send(Kind::State, self.tx.next, Bytes::new()).await
    }
    pub fn update_credit(&self) {
        let mut b = self.pipe.buffers.lock().unwrap();
        let credit = self
            .tx
            .credit()
            .max(usize::from(self.tx.remote == 0 && self.tx.is_empty()));
        b.credit = credit.saturating_sub(b.pending.len());
        let wake = b.credit != 0;
        drop(b);
        if wake {
            self.pipe.writer.wake();
        }
    }
    async fn acknowledge_syn(&mut self, syn: Arrival) -> io::Result<()> {
        self.measure(&syn);
        self.send_id = syn.packet.id;
        self.rx = Receive::new(syn.packet.seq);
        let initial = getrandom::u32().map_err(|_| io::ErrorKind::Other)? as u16;
        self.tx = SendWindow::new(initial, syn.packet.window);
        self.state().await
    }

    async fn initiate(&mut self, sent: impl FnOnce()) -> io::Result<()> {
        let mut first_send = Some(sent);
        let mut punch = self.punch.take();
        let seq = punch.as_ref().map_or(1, |p| p.sequence);
        let mut saw_syn = false;
        for seconds in [1, 2, 4, 8] {
            self.send(Kind::Syn, seq, Bytes::new()).await?;
            if let Some(sent) = first_send.take() {
                sent();
            }
            let reply = timeout(Duration::from_secs(seconds), async {
                while let Some(p) = self.inbound.recv().await {
                    if p.generation != self.generation {
                        return Err(io::ErrorKind::Interrupted);
                    }
                    match p.packet.kind {
                        Kind::Reset => return Ok(p),
                        Kind::State if p.packet.ack == seq => return Ok(p),
                        Kind::Syn => {
                            let Some(crossing) = &punch else { continue };
                            let first = !saw_syn;
                            saw_syn = true;
                            if crossing.prefer_remote(&p) {
                                return Ok(p);
                            }
                            // 首包可能比对端的 CONNECT 先到。仅在首个重传周期内
                            // 尝试补发一次，额度不足时继续收包，沿用原定时器。
                            if first && seconds == 1 {
                                let _ = self.send(Kind::Syn, seq, Bytes::new()).now_or_never();
                            }
                        }
                        _ => {}
                    }
                }
                Err(io::ErrorKind::Interrupted)
            })
            .await;
            let Ok(response) = reply else {
                continue;
            };
            let mut response = response?;
            let mut queued = None;
            if let Some(punch) = &mut punch {
                if !saw_syn {
                    queued = punch
                        .wait_for_crossing(&mut self.inbound, &mut response)
                        .await?;
                }
                if response.packet.kind == Kind::Syn {
                    self.key = punch.adopt(&self.pipe, &response)?;
                    return self.acknowledge_syn(response).await;
                }
            }
            if response.packet.kind == Kind::Reset {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            self.measure(&response);
            self.send_id = self.key.1.wrapping_add(1);
            // 与 libtorrent 一致，纯 STATE 中的 seq 是对端下一次发送的数据序号。
            self.rx = Receive::new(response.packet.seq.wrapping_sub(1));
            self.tx = SendWindow::new(seq.wrapping_add(1), response.packet.window);
            if let Some(next) = queued {
                self.receive(next).await?;
            }
            return Ok(());
        }
        Err(io::ErrorKind::TimedOut.into())
    }

    pub async fn start(&mut self, sent: impl FnOnce()) -> io::Result<()> {
        match self.syn.take() {
            Some(syn) => self.acknowledge_syn(syn).await?,
            None => self.initiate(sent).await?,
        }
        self.update_credit();
        Ok(())
    }

    async fn receive(&mut self, item: Arrival) -> io::Result<()> {
        if item.generation != self.generation {
            return Err(io::ErrorKind::Interrupted.into());
        }
        // 切换到交叉 SYN 选定的接收编号后，队列中可能仍有旧路径的 ACK 或 RESET。
        if item.packet.kind != Kind::Syn && item.packet.id != self.key.1 {
            return Ok(());
        }
        self.measure(&item);
        let p = item.packet;
        match p.kind {
            Kind::Reset => return Err(io::ErrorKind::ConnectionReset.into()),
            Kind::Syn => {
                if p.id == self.send_id && p.seq == self.rx.ack {
                    self.state().await?;
                }
                return Ok(());
            }
            _ => {}
        }
        self.tx.acknowledge(&p);
        if matches!(p.kind, Kind::Data | Kind::Fin) {
            self.rx
                .insert(p, &mut self.pipe.buffers.lock().unwrap().ready)?;
            if !self.rx.eof || self.fin {
                self.state().await?;
            }
            self.pipe.buffers.lock().unwrap().eof = self.rx.eof;
            self.pipe.reader.wake();
        }
        if self.tx.remote > 0 {
            self.probe = Instant::now() + Duration::from_secs(1);
        }
        Ok(())
    }

    // 先完成已授权的正文和控制帧，所有数据得到累计确认后才发送 FIN。
    async fn emit(&mut self) -> io::Result<bool> {
        if let Some((seq, kind, bytes)) = self.tx.retry()? {
            self.send(kind, seq, bytes).await?;
            self.tx.resent(seq);
            self.router.resends.fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        }
        let probe = self.tx.remote == 0 && self.tx.is_empty() && Instant::now() >= self.probe;
        let amount = if probe { 1 } else { self.tx.credit().min(MSS) };
        let (kind, body) = {
            let mut b = self.pipe.buffers.lock().unwrap();
            if !b.pending.is_empty() && amount > 0 {
                let n = amount.min(b.pending.len());
                (
                    Kind::Data,
                    Bytes::from(b.pending.drain(..n).collect::<Vec<u8>>()),
                )
            } else if b.closing
                && b.pending.is_empty()
                && self.tx.is_empty()
                && !self.fin
                && !self.rx.eof
            {
                (Kind::Fin, Bytes::new())
            } else {
                return Ok(false);
            }
        };
        self.send(kind, self.tx.next, body.clone()).await?;
        if probe {
            self.probe = Instant::now() + Duration::from_secs(1);
        }
        self.tx.sent(kind, body);
        self.fin = kind == Kind::Fin;
        Ok(true)
    }

    pub async fn run(&mut self) -> io::Result<()> {
        loop {
            // 双方同时发送 FIN 时，对端可能收到本机 STATE 后直接退出。
            // emit 只在所有正文都已确认后发送 FIN，交叉关闭无须再等空 FIN 的 ACK。
            if self.rx.eof && (self.tx.is_empty() || self.fin) {
                let drained = {
                    let b = self.pipe.buffers.lock().unwrap();
                    b.closing && b.pending.is_empty()
                };
                if drained {
                    // 向上交付 EOF 后，应用仍可能发送最后一片的 HAVE，等它获得确认再确认 FIN。
                    if !self.fin {
                        self.fin = true;
                        self.state().await?;
                    }
                    self.router.remember(Receipt {
                        key: self.key,
                        generation: self.generation,
                        expires: Instant::now() + Duration::from_secs(15),
                        id: self.send_id,
                        seq: self.tx.next,
                        ack: self.rx.ack,
                    });
                    return Ok(());
                }
            }
            if self.tx.finished {
                return Ok(());
            }
            let emitted = self.emit().await?;
            self.update_credit();
            if emitted {
                continue;
            }
            let space = self.window();
            if space > self.advertised && (self.advertised == 0 || space - self.advertised >= MSS) {
                self.state().await?;
            }
            let mut due = self.tx.deadline();
            if self.tx.remote == 0
                && self.tx.is_empty()
                && !self.pipe.buffers.lock().unwrap().pending.is_empty()
            {
                due = Some(self.probe);
            }
            tokio::select! {
                result=self.inbound.recv()=>self.receive(result.ok_or(io::ErrorKind::Interrupted)?).await?,
                _=self.pipe.changed.notified()=>{},
                _=async{if let Some(due)=due{sleep_until(due).await;}},if due.is_some()=>{}
            }
        }
    }
}
