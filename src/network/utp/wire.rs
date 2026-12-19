//! BEP 29 v1 线格式。序号按数据包递增，选择确认的最低位对应累计确认号加二。
use bytes::Bytes;
pub(super) const HEADER: usize = 20;
pub(super) const MAX_PACKET: usize = 2048;
pub(super) const MSS: usize = 1150;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Kind {
    Data,
    Fin,
    State,
    Reset,
    Syn,
}

#[derive(Debug, Clone)]
pub(super) struct Packet {
    pub kind: Kind,  // 只有 SYN、DATA 和 FIN 消耗序号
    pub id: u16,     // 只在来源地址和本机端口内有意义
    pub stamp: u32,  // 对端的微秒时间戳，允许回绕
    pub delay: u32,  // 对端返回的最近单向延迟样本
    pub window: u32, // 剩余接收字节
    pub seq: u16,    // 当前包的序号
    pub ack: u16,    // 最后连续收到的序号
    pub sack: u64,   // 本实现只发出最多 64 个在途包
    pub body: Bytes, // 重传沿用原始边界和字节
}
impl Packet {
    pub fn parse(raw: &[u8]) -> Option<Self> {
        if !(HEADER..=MAX_PACKET).contains(&raw.len()) || raw[0] & 15 != 1 {
            return None;
        }
        let kind = match raw[0] >> 4 {
            0 => Kind::Data,
            1 => Kind::Fin,
            2 => Kind::State,
            3 => Kind::Reset,
            4 => Kind::Syn,
            _ => return None,
        };
        let mut next = raw[1];
        let mut pos = HEADER;
        let mut mask = None;
        let mut links = 0;
        while next != 0 {
            links += 1;
            if links > 8 {
                return None;
            }
            let tag = next;
            next = *raw.get(pos)?;
            let len = *raw.get(pos + 1)? as usize;
            pos += 2;
            let field = raw.get(pos..pos + len)?;
            pos += len;
            if tag == 1 {
                // libtorrent 等实现可能送来不足四字节的选择确认，窗口外的位没有意义。
                if mask.is_some() || len == 0 {
                    return None;
                }
                let mut data = [0u8; 8];
                let n = len.min(8);
                data[..n].copy_from_slice(&field[..n]);
                mask = Some(u64::from_le_bytes(data));
            }
        }
        if (kind == Kind::Data && pos == raw.len())
            || (!matches!(kind, Kind::Data | Kind::Fin) && pos != raw.len())
        {
            return None;
        }
        Some(Self {
            kind,
            id: u16::from_be_bytes([raw[2], raw[3]]),
            stamp: u32::from_be_bytes(raw[4..8].try_into().ok()?),
            delay: u32::from_be_bytes(raw[8..12].try_into().ok()?),
            window: u32::from_be_bytes(raw[12..16].try_into().ok()?),
            seq: u16::from_be_bytes([raw[16], raw[17]]),
            ack: u16::from_be_bytes([raw[18], raw[19]]),
            sack: mask.unwrap_or(0),
            body: Bytes::copy_from_slice(&raw[pos..]),
        })
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut raw = Vec::with_capacity(HEADER + 10 + self.body.len());
        raw.extend([(self.kind as u8) << 4 | 1, u8::from(self.sack != 0)]);
        raw.extend(self.id.to_be_bytes());
        raw.extend(self.stamp.to_be_bytes());
        raw.extend(self.delay.to_be_bytes());
        raw.extend(self.window.to_be_bytes());
        raw.extend(self.seq.to_be_bytes());
        raw.extend(self.ack.to_be_bytes());
        if self.sack != 0 {
            let n = if self.sack > u32::MAX as u64 { 8 } else { 4 };
            raw.extend([0, n as u8]);
            raw.extend(&self.sack.to_le_bytes()[..n]);
        }
        raw.extend(&self.body);
        raw
    }
}
