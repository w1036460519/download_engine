//! 连接内的两个滑动窗口。最多保留 64 个发送序号，序号比较始终在半个序号空间内完成。
use super::{
    congestion::Control,
    wire::{Kind, MAX_PACKET, MSS, Packet},
};
use bytes::Bytes;
use std::{
    collections::{HashMap, VecDeque},
    io,
};
use tokio::time::Instant;

pub(super) const CAPACITY: usize = 64 * 1024;
pub(super) const MAX_FLIGHT: usize = 64;

pub(super) struct Receive {
    pub ack: u16,              // 已向有序流提交的最后序号
    pub eof: bool,             // FIN 及其之前的数据均已就绪
    last: Option<u16>,         // 可能先于中间包到达的 FIN
    held: HashMap<u16, Bytes>, // 乱序数据共用接收窗口
    bytes: usize,              // 乱序缓存字节数
}

impl Receive {
    pub fn new(ack: u16) -> Self {
        Self {
            ack,
            eof: false,
            last: None,
            held: HashMap::new(),
            bytes: 0,
        }
    }
    pub fn free(&self, ready: usize) -> usize {
        CAPACITY.saturating_sub(ready + self.bytes)
    }
    pub fn sack(&self) -> u64 {
        let mut mask = 0;
        for seq in self.held.keys() {
            let bit = seq.wrapping_sub(self.ack).wrapping_sub(2);
            if bit < 64 {
                mask |= 1u64 << bit;
            }
        }
        mask
    }
    pub fn insert(&mut self, packet: Packet, ready: &mut VecDeque<u8>) -> io::Result<()> {
        let ahead = packet.seq.wrapping_sub(self.ack);
        if self.eof
            || ahead == 0
            || ahead > MAX_FLIGHT as u16
            || self.held.contains_key(&packet.seq)
        {
            return Ok(());
        }
        if let Some(end) = self.last
            && ahead > end.wrapping_sub(self.ack)
        {
            return Ok(());
        }
        // 在乱序缓存中给最早缺失的一包保留空间，避免满窗后永远不能补洞。
        let reserve = if ahead == 1 { 0 } else { MAX_PACKET };
        if self.free(ready.len()) < packet.body.len() + reserve {
            return Ok(());
        }
        if packet.kind == Kind::Fin {
            if self.last.is_some_and(|seq| seq != packet.seq)
                || self
                    .held
                    .keys()
                    .any(|seq| seq.wrapping_sub(self.ack) > ahead)
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            self.last = Some(packet.seq);
        }
        self.bytes += packet.body.len();
        self.held.insert(packet.seq, packet.body);
        while let Some(block) = self.held.remove(&self.ack.wrapping_add(1)) {
            self.ack = self.ack.wrapping_add(1);
            self.bytes -= block.len();
            ready.extend(block);
            if self.last == Some(self.ack) {
                self.eof = true;
                break;
            }
        }
        Ok(())
    }
}

pub(super) struct Segment {
    pub seq: u16,     // 重传时保持不变
    pub kind: Kind,   // 数据或结束标记
    pub bytes: Bytes, // 只有新数据第一次入队时才消耗正文许可
    sent: Instant,    // 最近成功发包时刻
    retries: u8,      // 已重传次数
    received: bool,   // 先被 SACK 确认，等待累计确认推进
    fast: bool,       // 有足够的后续确认表明该包丢失
}

pub(super) struct SendWindow {
    pub next: u16,             // 下一包的序号，STATE 不推进
    pub control: Control,      // 此连接独立的时延估计
    pub remote: usize,         // 最近通告的剩余窗口
    pub finished: bool,        // FIN 已得到累计确认
    flight: VecDeque<Segment>, // 未累计确认的原始包
    duplicates: u8,            // 同一缺口的纯重复确认
    outstanding: usize,        // 尚未确认的字节数，排除已选择确认的数据
}
impl SendWindow {
    pub fn new(next: u16, window: u32) -> Self {
        Self {
            next,
            remote: window as usize,
            control: Default::default(),
            finished: false,
            flight: VecDeque::new(),
            duplicates: 0,
            outstanding: 0,
        }
    }
    pub fn credit(&self) -> usize {
        if self.flight.len() >= MAX_FLIGHT {
            return 0;
        }
        self.control
            .limit
            .min(self.remote)
            .saturating_sub(self.outstanding)
    }
    pub fn is_empty(&self) -> bool {
        self.flight.is_empty()
    }
    pub fn sent(&mut self, kind: Kind, bytes: Bytes) {
        self.outstanding += bytes.len();
        self.flight.push_back(Segment {
            seq: self.next,
            kind,
            bytes,
            sent: Instant::now(),
            retries: 0,
            received: false,
            fast: false,
        });
        self.next = self.next.wrapping_add(1);
    }
    pub fn acknowledge(&mut self, packet: &Packet) {
        let base = self
            .next
            .wrapping_sub(self.flight.len() as u16)
            .wrapping_sub(1);
        let advance = usize::from(packet.ack.wrapping_sub(base));
        // 已经选择确认过的包不能成为下一个缺口，否则队首会失去重传期限。
        if advance > self.flight.len() || self.flight.get(advance).is_some_and(|seg| seg.received) {
            return;
        }
        if advance == 0
            && packet.kind == Kind::State
            && packet.window as usize == self.remote
            && !self.flight.is_empty()
        {
            self.duplicates = self.duplicates.saturating_add(1);
        } else if advance != 0 {
            self.duplicates = 0;
        }
        self.remote = packet.window as usize;
        let mut bytes = 0;
        let mut later = 0;
        let now = Instant::now();
        for (i, item) in self.flight.iter_mut().enumerate().rev() {
            let bit = item.seq.wrapping_sub(packet.ack).wrapping_sub(2);
            if !item.received && (i < advance || bit < 64 && packet.sack & (1u64 << bit) != 0) {
                item.received = true;
                bytes += item.bytes.len();
                if item.retries == 0 {
                    self.control.sample(now - item.sent);
                }
            }
            if item.received {
                later += 1;
            } else if item.retries == 0 && (later >= 3 || (i == 0 && self.duplicates >= 3)) {
                item.fast = true;
            }
        }
        self.control.acknowledged(
            packet.delay,
            bytes,
            self.outstanding + MSS / 2 >= self.control.limit,
        );
        self.outstanding -= bytes;
        for item in self.flight.drain(..advance) {
            if item.kind == Kind::Fin {
                self.finished = true;
            }
        }
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.flight
            .iter()
            .filter(|s| !s.received)
            .map(|s| {
                if s.fast {
                    Instant::now()
                } else {
                    s.sent + self.control.rto
                }
            })
            .min()
    }
    pub fn retry(&mut self) -> io::Result<Option<(u16, Kind, Bytes)>> {
        let now = Instant::now();
        let Some(seg) = self
            .flight
            .iter_mut()
            .find(|s| !s.received && (s.fast || now >= s.sent + self.control.rto))
        else {
            return Ok(None);
        };
        if seg.retries >= 6 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.control.loss(!seg.fast);
        seg.retries += 1;
        seg.fast = false;
        Ok(Some((seg.seq, seg.kind, seg.bytes.clone())))
    }

    // 等待套接字或控制消息额度的时间不能算作重传后的网络等待。
    pub fn resent(&mut self, seq: u16) {
        if let Some(seg) = self.flight.iter_mut().find(|s| s.seq == seq) {
            seg.sent = Instant::now();
        }
    }
}
