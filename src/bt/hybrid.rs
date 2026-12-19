//! BEP 52 混合种子。先独立解析两套元数据，再在创建任务和文件前逐一确认映射。
use super::{BtError::Metainfo, File, Result, Torrent};

pub(super) fn validate(
    legacy: &Torrent,
    modern: &[File],
    length: u64,
    pieces: usize,
    multi: bool,
) -> Result<()> {
    if legacy.hashes.len() != pieces || legacy.length < length || legacy.hash == legacy.swarm[..20]
    {
        return Err(Metainfo);
    }
    // 同一份 info 中，v1 多文件的 name 是外层目录，v2 的文件树从相对路径开始。
    // 以 bencode 字典本身的顺序逐项匹配，绝不重新排序后再比较。
    let mut files = legacy.files.iter().filter(|file| !file.padding);
    for actual in modern {
        let expected = files.next().ok_or(Metainfo)?;
        let path = expected.path.get(usize::from(multi)..).ok_or(Metainfo)?;
        // 零长文件没有片或哈希树，可位于填充前后，但名称和相对顺序必须匹配。
        if path != actual.path
            || expected.length != actual.length
            || (actual.length != 0 && expected.span != actual.span)
        {
            return Err(Metainfo);
        }
    }
    if files.next().is_some() {
        return Err(Metainfo);
    }
    // v1 解析已限制每个填充恰好到达片尾。最后一片允许有或没有显式尾填充。
    Ok(())
}
