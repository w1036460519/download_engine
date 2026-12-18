//! 文件、真实下载区间和协议扩展。
use serde::{Deserialize, Serialize};
use std::{ops::Range, path::PathBuf};

/// 单个任务文件，BT 使用元数据中的原始索引。
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct TaskFile {
    /// 文件索引，HTTP 固定为 0。
    pub index: u32,
    /// 相对于任务实际保存目录的文件路径。
    pub relative_path: PathBuf,
    /// 文件字节数，未知时为 None。
    pub size: Option<u64>,
    /// 用户是否选择下载该文件。
    pub selected: bool,
    /// 文件内的覆盖区间。None 表示尚无区间信息，空列表可表示零字节文件。
    /// BT 仅记录已校验的 piece，恢复时仍由 libtorrent 校验。
    pub segments: Option<Vec<Segment>>,
}

impl TaskFile {
    /// 区间信息缺失时返回 None，让调用方区分“未知”和“已下载 0 字节”。
    pub(crate) fn downloaded_bytes(&self) -> Option<u64> {
        self.segments.as_ref().map(|segments| {
            segments
                .iter()
                .filter(|segment| segment.status == SegmentStatus::Downloaded)
                .map(|segment| segment.end.saturating_sub(segment.start))
                .sum()
        })
    }
}

/// 相对单个文件起点的字节区间 `[start, end)`，长度为 `end - start`。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Segment {
    /// 起始字节偏移。
    pub start: u64,
    /// 下一段的起始字节偏移。
    pub end: u64,
    /// 该区间是否已经下载。
    pub status: SegmentStatus,
}

/// 续传只消费持久化为 Downloaded 的区间。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SegmentStatus {
    Pending,
    Downloaded,
}

/// 任务表之外的协议恢复数据，与文件区间一起提交到 SQLite。
#[derive(Clone, Default)]
pub(crate) struct TaskExtents {
    /// HTTP 强 ETag，保留原始响应头字节。
    pub http_etag: Option<Vec<u8>>,
    /// 检查点对应的资源总字节数，需与强 ETag 一同校验。
    pub http_content_length: Option<u64>,
    /// 为 libtorrent 的二进制恢复数据保留。当前引擎恢复时重新校验文件。
    pub bt_resume_blob: Option<Vec<u8>>,
}

/// 将乱序的已下载区间裁剪到 `[0, size)`，合并相邻或重叠部分，
/// 用 Pending 补齐空隙，使每个字节恰好计入一个区间。
pub(crate) fn cover(size: u64, mut ranges: Vec<Range<u64>>) -> Vec<Segment> {
    ranges.sort_unstable_by_key(|r| r.start);
    let mut segments: Vec<Segment> = Vec::new();
    // offset 始终是第一个尚未覆盖的字节，完全落在它之前的区间可直接跳过。
    let mut offset = 0;
    for range in ranges {
        let end = range.end.min(size);
        if range.start >= end || end <= offset {
            continue;
        }
        if range.start > offset {
            segments.push(Segment {
                start: offset,
                end: range.start,
                status: SegmentStatus::Pending,
            });
        }
        if let Some(last) = segments
            .last_mut()
            .filter(|s| s.status == SegmentStatus::Downloaded)
        {
            last.end = end;
        } else {
            segments.push(Segment {
                start: range.start,
                end,
                status: SegmentStatus::Downloaded,
            });
        }
        offset = end;
    }
    if offset < size {
        segments.push(Segment {
            start: offset,
            end: size,
            status: SegmentStatus::Pending,
        });
    }
    segments
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_small_range_pairs_form_a_contiguous_cover_without_double_counting() {
        // 穷举空、乱序、相邻、重叠、越界和反向区间，对照逐字节的朴素实现。
        for size in 0..=6 {
            let ranges: Vec<_> = (0..=7).flat_map(|a| (0..=7).map(move |b| a..b)).collect();
            for a in &ranges {
                for b in &ranges {
                    let result = cover(size, vec![a.clone(), b.clone()]);
                    let mut next = 0;
                    let mut last = None;
                    for segment in result {
                        assert_eq!(segment.start, next);
                        assert!(segment.end > next && segment.end <= size);
                        assert_ne!(last, Some(segment.status));
                        for offset in segment.start..segment.end {
                            assert_eq!(
                                segment.status == SegmentStatus::Downloaded,
                                a.contains(&offset) || b.contains(&offset)
                            );
                        }
                        next = segment.end;
                        last = Some(segment.status);
                    }
                    assert_eq!(next, size);
                }
            }
        }
    }
}
