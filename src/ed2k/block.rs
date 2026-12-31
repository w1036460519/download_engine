//! 区间使用半开边界。块可跨多个 TCP 帧，解码输出限定在已经预留的窗口内。
use super::{
    BLOCK_SIZE,
    Ed2kError::{self, Compression, Wire},
    Hash, PART_SIZE, Result,
    link::File,
    wire::*,
};
use crate::network::direct::cipher::Input;
use crate::transfer::RequestLease;
use std::{io, ops::Range};
use zlib_rs::{Inflate, InflateFlush, Status};

fn offset(out: &mut Vec<u8>, v: u64, wide: bool) {
    if wide {
        out.extend(v.to_le_bytes())
    } else {
        out.extend((v as u32).to_le_bytes())
    }
}

pub(super) fn request(hash: Hash, r: &Range<u64>) -> (Op, Vec<u8>) {
    let wide = r.end > u32::MAX as u64;
    let mut out = hash.to_vec();
    for v in [r.start, 0, 0, r.end, 0, 0] {
        offset(&mut out, v, wide);
    }
    (if wide { REQUEST64 } else { REQUEST }, out)
}

pub(super) fn requested(frame: &Frame, file: File, large: bool) -> Result<Vec<Range<u64>>> {
    let mut c = frame.file(file.hash)?;
    let wide = frame.op == REQUEST64;
    if wide && !large {
        return Err(Ed2kError::Capability);
    }
    let mut starts = [0; 3];
    for v in &mut starts {
        *v = c.offset(wide)?;
    }
    let mut ranges = Vec::new();
    for start in starts {
        let end = c.offset(wide)?;
        if start == 0 && end == 0 {
            continue;
        }
        if start >= end
            || end > file.size
            || end - start > BLOCK_SIZE as u64
            || start / PART_SIZE != (end - 1) / PART_SIZE
            || ranges
                .iter()
                .any(|r: &Range<u64>| r.start < end && start < r.end)
        {
            return Err(Wire);
        }
        ranges.push(start..end);
    }
    c.end()?;
    if ranges.is_empty() {
        return Err(Wire);
    }
    Ok(ranges)
}

pub(super) fn response(
    hash: Hash,
    r: &Range<u64>,
    compressed: Option<usize>,
    body: usize,
) -> Vec<u8> {
    let wide = r.end > u32::MAX as u64;
    let mut data = hash.to_vec();
    offset(&mut data, r.start, wide);
    let op = if let Some(total) = compressed {
        data.extend((total as u32).to_le_bytes());
        if wide { ZPART64 } else { ZPART }
    } else {
        offset(&mut data, r.end, wide);
        if wide { SEND64 } else { SEND }
    };
    packet(op, &data, body)
}

pub(super) struct Pending {
    pub sent: tokio::time::Instant,
    pub window: RequestLease,
    pub data: Vec<u8>,
    z: Option<Packed>,
}
struct Packed {
    decoder: Inflate,
    total: usize,
}
impl Pending {
    pub fn new(window: RequestLease) -> Self {
        let range = window.interval();
        Self {
            window,
            sent: tokio::time::Instant::now(),
            data: vec![0; (range.end - range.start) as usize],
            z: None,
        }
    }

    pub async fn read(
        &mut self,
        frame: &Frame,
        input: &mut Input,
        file: File,
        compression: bool,
        large: bool,
        idle: std::time::Duration,
    ) -> Result<bool> {
        let wide = matches!(frame.op, SEND64 | ZPART64);
        if wide && !large {
            return Err(Ed2kError::Capability);
        }
        let mut c = frame.file(file.hash)?;
        let start = c.offset(wide)?;
        let range = self.window.interval();
        if matches!(frame.op, ZPART | ZPART64) {
            let total = c.word()? as usize;
            c.end()?;
            if !compression
                || start != range.start
                || total == 0
                || total > self.data.len() + 1024
                || self.window.remaining() != range
            {
                return Err(Compression);
            }
            let z = self.z.get_or_insert_with(|| Packed {
                decoder: Inflate::new(true, 15),
                total,
            });
            if total != z.total || z.decoder.total_in() as usize + frame.body > total {
                return Err(Compression);
            }
            let mut scratch = [0; 8192];
            let mut left = frame.body;
            while left != 0 {
                tokio::time::timeout(idle, input.readable())
                    .await
                    .map_err(|_| Ed2kError::Timeout)??;
                let got = self
                    .window
                    .packed_read(left.min(scratch.len()), |grant| {
                        input.try_read(&mut scratch[..grant])
                    })
                    .await;
                let n = match got {
                    Ok(0) => return Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof)),
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e.into()),
                };
                left -= n;
                let before = z.decoder.total_in();
                let at = z.decoder.total_out() as usize;
                let status = z
                    .decoder
                    .decompress(&scratch[..n], &mut self.data[at..], InflateFlush::NoFlush)
                    .map_err(|_| Compression)?;
                if z.decoder.total_in() - before != n as u64 {
                    return Err(Compression);
                }
                let done = z.decoder.total_in() == total as u64;
                if (status == Status::StreamEnd) != done {
                    return Err(Compression);
                }
                if done {
                    if z.decoder.total_out() != self.data.len() as u64 {
                        return Err(Compression);
                    }
                    self.window.finish_packed(self.data.len())?;
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let end = c.offset(wide)?;
        c.end()?;
        if self.z.is_some()
            || start != self.window.remaining().start
            || end > range.end
            || start.checked_add(frame.body as u64) != Some(end)
        {
            return Err(Wire);
        }
        let mut pos = (start - range.start) as usize;
        let stop = pos + frame.body;
        while pos < stop {
            tokio::time::timeout(idle, input.readable())
                .await
                .map_err(|_| Ed2kError::Timeout)??;
            match self
                .window
                .transfer(stop - pos, |grant| {
                    input.try_read(&mut self.data[pos..pos + grant])
                })
                .await
            {
                Ok(0) => return Err(Ed2kError::Io(io::ErrorKind::UnexpectedEof)),
                Ok(n) => pos += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(self.window.remaining().is_empty())
    }
}
