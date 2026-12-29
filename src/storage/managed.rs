//! 每个任务一个磁盘写入者。只有阻塞工作线程等待文件锁，控制器读取不可变布局和已写字节数。
use super::{
    Evidence, Manifest, StorageResult, files,
    layout::OwnedFile,
    parts::{Parts, Record, Records},
};
mod cross;
mod http;
mod resume;
mod writers;
use super::units::LayoutCheck;
use crate::{Error, Protocol, bt::Torrent, task::Ranges};
use serde::{Deserialize, Serialize};
use sha1::Digest;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    sync::{Arc, Mutex, atomic::Ordering},
};
pub(crate) use writers::TaskWriters;

/// 协议层提供完整单元的逻辑边界和校验证据。末片可以短于标准片。
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Unit {
    pub range: Range<u64>,  // 包括跨文件片所需的私有区和虚拟零字节
    pub evidence: Evidence, // v2 证明和 ED2K 哈希集的信任根由相应协议提供
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct StreamEnd {
    pub length: u64,
}

impl OwnedFile {
    fn truncate_sync(&self, length: u64, writers: &mut TaskWriters) -> Result<(), Error> {
        self.with_writer(writers, length, |file| {
            file.set_len(length)
                .storage_at("truncate", &self.path, length, 0)?;
            file.sync_all().storage("sync", &self.path)
        })
    }

    pub(super) fn open_at(&self, offset: u64, write: bool) -> Result<File, Error> {
        if !self.check()? {
            return Err(Error::FileChanged);
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(write)
            .open(&self.path)
            .storage(if write { "open_write" } else { "open_read" }, &self.path)?;
        file.seek(SeekFrom::Start(offset))
            .storage_at("seek", &self.path, offset, 0)?;
        Ok(file)
    }
}

#[derive(Default)]
struct Ledger {
    selected: Ranges,
    written: Ranges,
    sealed: BTreeMap<u64, Unit>,
    pieces: Option<resume::PieceMap>,
    stream_bytes: u64,
    // 仅跟踪本轮已写入或由完成位图恢复的整片，不扫描目录认领其他文件。
    piece_files: BTreeSet<u32>,
    records: Records,
    stream_sealed: bool,
}

pub(crate) struct Managed {
    bt_proof: Option<crate::integrity::ProofKind>, // 由原始任务约束，早于协议会话重新绑定生效
    written: std::sync::atomic::AtomicU64,
    pub manifest: Manifest,
    cross: Parts,
    snapshot: bool, // 仅从数据库加载，尚未检查下载目录。
    ledger: Mutex<Ledger>,
    // 详情只短暂持有这把锁复制游标，不等待文件读写或刷盘。
    http: Mutex<Option<crate::http::HttpLayout>>,
}

impl Managed {
    /// v1 的显式填充占用种子文件编号，v2 和混合种子使用不含对齐区的文件树。
    pub(crate) fn explicit_padding(&self) -> bool {
        matches!(self.bt_proof, Some(crate::integrity::ProofKind::Sha1))
    }

    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Acquire)
    }

    // 播放查询不得让控制器等待磁盘写锁。写入繁忙时由读取方稍后再查。
    pub(crate) fn http_available(&self, offset: u64) -> Result<u64, Error> {
        match self.ledger.try_lock() {
            Ok(state) => Ok(state.written.available_from(offset)),
            Err(std::sync::TryLockError::WouldBlock) => Ok(0),
            Err(_) => Err(Error::Storage),
        }
    }

    fn record_write(&self, state: &mut Ledger, range: Range<u64>) {
        for (part, span) in self.manifest.slices(range.clone()) {
            if part.selected {
                state.selected.insert(span);
            }
        }
        state.written.insert(range);
        self.written.store(state.selected.bytes, Ordering::Release);
    }

    pub fn detached(manifest: Manifest) -> Self {
        Self {
            cross: Parts::default(),
            manifest,
            bt_proof: None,
            snapshot: true,
            written: Default::default(),
            http: Default::default(),
            ledger: Default::default(),
        }
    }

    pub(super) fn reselected(
        &self,
        manifest: Manifest,
        key: &crate::TaskKey,
    ) -> Result<Self, Error> {
        let meta = self
            .ledger
            .lock()
            .map_err(|_| Error::Storage)?
            .pieces
            .as_ref()
            .map(|p| Arc::clone(&p.meta));
        Self::open(manifest, key, LayoutCheck::Resume, meta)
    }

    pub(super) fn open(
        manifest: Manifest,
        key: &crate::TaskKey,
        mode: LayoutCheck,
        meta: Option<Arc<Torrent>>,
    ) -> Result<Self, Error> {
        let bt_proof = match (
            crate::integrity::magnet_key(key),
            manifest.bt_binding.as_deref(),
        ) {
            (true, Some(value)) => {
                Some(crate::integrity::ProofKind::parse(value).ok_or(Error::InvalidStore)?)
            }
            (false, None) => crate::integrity::ProofKind::required(key),
            _ => return Err(Error::InvalidStore),
        };
        let pieces = if let Some(meta) = meta {
            if meta.fingerprint() != *manifest.bt_binding.as_ref().unwrap_or(&key.fingerprint)
                || !matches!(manifest.layout, super::Layout::Torrent { piece_length, .. } if piece_length == meta.piece_length())
            {
                return Err(Error::InvalidStore);
            }
            Some(resume::PieceMap::new(meta, manifest.length)?)
        } else {
            None
        };
        let snapshot = mode == LayoutCheck::Snapshot;
        let cross = Parts::new(&manifest);
        // 旧单体文件需要读取记录头。每片一个文件的布局不依赖文件长度。
        let records = if !snapshot && let Some(file) = &manifest.cross_file {
            cross.load(file, files::checked_metadata(&file.path)?.len())?
        } else {
            Records::default()
        };
        Ok(Self {
            cross,
            manifest,
            bt_proof,
            snapshot,
            written: Default::default(),
            http: Default::default(),
            ledger: Mutex::new(Ledger {
                pieces,
                records,
                ..Default::default()
            }),
        })
    }

    /// 只在开始或恢复时检查。文件都在时保留本次运行中已经写完的 Block。
    pub(crate) fn files_present(&self) -> Result<bool, Error> {
        if self.snapshot {
            return Ok(false);
        }
        for file in self.manifest.files() {
            if !file.check()? {
                return Ok(false);
            }
        }
        if let Some(dir) = &self.manifest.parts_dir {
            let state = self.ledger.lock().map_err(|_| Error::Storage)?;
            for index in &state.piece_files {
                let file = OwnedFile {
                    path: dir.join(index.to_string()),
                };
                if !file.check()? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    // 改选时直接继承仍然需要的普通片。
    pub(super) fn inherit_unchanged(&self, old: &Self, unit: &Unit) -> Result<(), Error> {
        let sealed = old
            .ledger
            .lock()
            .map_err(|_| Error::Storage)?
            .covering(unit.range.start)?
            .ok_or(Error::NotVerified)?;
        if sealed != *unit || old.cross.record(&unit.range)?.is_some() {
            return Err(Error::NotVerified);
        }
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.record_write(&mut state, unit.range.clone());
        state.seal(unit)
    }

    // 文件封存和 SQLite 回执之间发生暂停或事务失败时，允许驱动重试同一证据，不能覆盖旧片。
    pub fn sealed_unit(&self, start: u64) -> Result<Option<Unit>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        Ok(state.covering(start)?.filter(|u| u.range.start == start))
    }

    pub fn write(
        &self,
        range: Range<u64>,
        data: &[u8],
        writers: &mut TaskWriters,
    ) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if state.stream_sealed {
            return Err(Error::Completed);
        }
        if range.is_empty()
            || range.end - range.start != data.len() as u64
            || (!self.manifest.stream() && range.end > self.manifest.length)
        {
            return Err(Error::InvalidInput);
        }
        // 已知长度的 HTTP 各片独立前进，未知长度流仍严格顺序追加。
        let piece = if self.manifest.stream() {
            self.http_write_index(&range)?
        } else {
            None
        };
        if state.overlaps(&range)
            || (self.manifest.stream() && piece.is_none() && range.start != state.stream_bytes)
        {
            return Err(Error::Conflict);
        }
        if let Some(record) = self.cross.record(&range)? {
            if self
                .manifest
                .slices(range.clone())
                .any(|(p, _)| !p.selected && !p.skipped)
            {
                return Err(Error::InvalidInput);
            }
            self.write_cross(&mut state, record, data, writers)?;
            state.written.insert(range);
            return Ok(());
        }
        if self
            .manifest
            .slices(range.clone())
            .any(|(p, _)| p.file.is_none())
        {
            return Err(Error::InvalidInput);
        }
        // 所有区间写入成功后才推进进度。
        for (part, span) in self.manifest.slices(range.clone()) {
            let from = span.start;
            let to = span.end;
            let file = part.file.as_ref().ok_or(Error::InvalidInput)?;
            let offset = from - part.span.start;
            let chunk = &data[(from - range.start) as usize..(to - range.start) as usize];
            file.with_writer(writers, offset, |output| {
                output
                    .write_all(chunk)
                    .storage_at("write", &file.path, offset, to - from)
            })?;
        }
        if let Some(index) = piece {
            let mut layout = self.http.lock().map_err(|_| Error::Storage)?;
            layout.as_mut().ok_or(Error::Stale)?.pieces[index].written = range.end;
        } else if self.manifest.stream() {
            state.stream_bytes = range.end;
        }
        self.record_write(&mut state, range);
        Ok(())
    }

    // 分段读取，虚拟填充直接参与哈希。校验工作不按远端给出的片长分配等长缓冲。
    fn scan(
        &self,
        state: &Ledger,
        range: Range<u64>,
        sync: bool,
        mut consume: impl FnMut(&[u8]),
    ) -> Result<(), Error> {
        let mut bytes = [0u8; 64 * 1024];
        if let Some(record) = self.cross.record(&range)? {
            let (file, offset) = self.cross_source(state, record)?;
            return read_chunks(
                &file,
                offset,
                range.end - range.start,
                sync,
                &mut bytes,
                consume,
            );
        }
        for (part, r) in self.manifest.slices(range) {
            if part.skipped {
                return Err(Error::NotVerified);
            }
            if let Some(file) = &part.file {
                read_chunks(
                    file,
                    r.start - part.span.start,
                    r.end - r.start,
                    sync,
                    &mut bytes,
                    &mut consume,
                )?;
            } else {
                bytes.fill(0);
                let mut remaining = r.end - r.start;
                while remaining > 0 {
                    let n = remaining.min(bytes.len() as u64) as usize;
                    consume(&bytes[..n]);
                    remaining -= n as u64;
                }
            }
        }
        Ok(())
    }

    pub fn read(&self, range: Range<u64>) -> Result<Vec<u8>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if !self.manifest.eligible(range.clone()) {
            return Err(Error::SharingStopped);
        }
        // 只核对内存中的已封存区间，上传时仅读取请求的字节。
        let mut cursor = range.start;
        while cursor < range.end {
            cursor = state.covering(cursor)?.ok_or(Error::NotVerified)?.range.end;
        }
        let mut output = Vec::new();
        let len = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidInput)?;
        output.try_reserve_exact(len).map_err(|_| Error::Busy)?;
        self.scan(&state, range, false, |bytes| {
            output.extend_from_slice(bytes)
        })?;
        Ok(output)
    }

    // 核对协议证据和逻辑范围，恢复跨文件片时定位对应的私有文件。
    fn validate_unit(
        &self,
        state: &mut Ledger,
        protocol: Protocol,
        unit: &Unit,
        recover: bool,
    ) -> Result<Option<(OwnedFile, u64)>, Error> {
        if self
            .bt_proof
            .is_some_and(|kind| !kind.accepts(&unit.evidence))
        {
            return Err(Error::NotVerified);
        }
        if unit.range.is_empty()
            || (!self.manifest.stream() && unit.range.end > self.manifest.length)
            || (self.manifest.stream()
                && (protocol != Protocol::Http
                    || (!recover && unit.range.end > state.stream_bytes)))
            || unit.evidence.protocol()? != protocol
        {
            return Err(Error::InvalidInput);
        }
        if let Some(pieces) = &state.pieces
            && !pieces.matches(unit)?
        {
            return Err(if recover {
                Error::InvalidStore
            } else {
                Error::NotVerified
            });
        }
        if state.overlaps(&unit.range) {
            return Err(Error::Conflict);
        }
        if let Some((_, old)) = state.sealed.first_key_value()
            && !old.evidence.compatible(&unit.evidence)
        {
            return Err(Error::Conflict);
        }
        if matches!(unit.evidence, Evidence::BtSha1 { .. }) {
            self.cross.check_unit(&unit.range)?;
        }
        let mut selected = false;
        for (part, r) in self.manifest.slices(unit.range.clone()) {
            selected |= part.selected;
            if !recover && (part.file.is_some() || part.skipped) && !state.written.contains(&r) {
                return Err(Error::NotVerified);
            }
        }
        if !selected {
            return Err(Error::InvalidInput);
        }
        if self.snapshot {
            return Ok(None); // 启动快照只看完成位图。
        }
        let Some(record) = self.cross.record(&unit.range)? else {
            return Ok(None);
        };
        if recover {
            self.restore_cross(state, record)?;
        }
        self.cross_source(state, record).map(Some)
    }

    /// 下载时使用任务的写句柄。恢复时没有下载名额，只从已有整片校验并补写输出。
    pub fn verify(
        &self,
        protocol: Protocol,
        unit: &Unit,
        writers: Option<&mut TaskWriters>,
    ) -> Result<(), Error> {
        self.seal_unit(protocol, unit, writers, false)
    }
    fn seal_unit(
        &self,
        protocol: Protocol,
        unit: &Unit,
        writers: Option<&mut TaskWriters>,
        buffered: bool,
    ) -> Result<(), Error> {
        let recover = writers.is_none();
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if state
            .covering(unit.range.start)?
            .is_some_and(|s| s == *unit)
        {
            return Ok(());
        }
        let source = self.validate_unit(&mut state, protocol, unit, recover)?;
        if protocol == Protocol::Http {
            // HTTP 断点与数据写入使用同一文件句柄，避免每个区间都重新打开文件。
            if let Some(writers) = writers {
                for (part, span) in self.manifest.slices(unit.range.clone()) {
                    let file = part.file.as_ref().ok_or(Error::InvalidStore)?;
                    file.with_writer(writers, span.end - part.span.start, |output| {
                        output.sync_all().storage("sync", &file.path)
                    })?;
                }
            }
        } else {
            if source.is_some()
                && let Some(writers) = writers
            {
                self.fill_padding(&mut state, &unit.range, writers)?;
            }
            if buffered {
                // 正文已在内存校验。保留跨文件私有区及输出文件的同步屏障。
                let sync = |file: &OwnedFile, offset: u64| {
                    file.open_at(offset, true)?
                        .sync_all()
                        .storage("sync", &file.path)
                };
                if let Some((file, offset)) = &source {
                    sync(file, *offset)?;
                } else {
                    for (part, span) in self.manifest.slices(unit.range.clone()) {
                        if let Some(file) = &part.file {
                            sync(file, span.start - part.span.start)?;
                        }
                    }
                }
            } else {
                self.check_content(&state, unit, recover)?;
            }
        }
        if let Some((file, offset)) = &source {
            self.project(file, *offset, &unit.range, recover)?;
        }
        state.seal(unit)?;
        if recover || source.is_some() {
            self.record_write(&mut state, unit.range.clone());
        }
        Ok(())
    }

    // 新下载的片和需要从私有文件补写到输出的片按协议校验。
    fn check_content(&self, state: &Ledger, unit: &Unit, recover: bool) -> Result<(), Error> {
        Self::check_chunks(unit, recover, |consume| {
            self.scan(state, unit.range.clone(), !recover, consume)
        })
    }

    fn check_chunks(
        unit: &Unit,
        recover: bool,
        scan: impl FnOnce(&mut dyn FnMut(&[u8])) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let piece = match unit.evidence {
            Evidence::BtSha1 { piece }
            | Evidence::BtHybrid { piece, .. }
            | Evidence::BtHybridPiece { piece, .. } => Some(piece),
            _ => None,
        };
        let mut sha1 = piece.map(|_| sha1::Sha1::new());
        let mut merkle = match unit.evidence {
            Evidence::BtMerklePiece { root, height }
            | Evidence::BtHybridPiece { root, height, .. } => {
                if height > crate::integrity::merkle::MAX_HEIGHT
                    || unit.range.end - unit.range.start > (16_384u64 << height)
                {
                    return Err(Error::InvalidInput);
                }
                Some((crate::integrity::merkle::Leaves::default(), height, root))
            }
            _ => None,
        };
        let mut md4 = match unit.evidence {
            Evidence::Ed2k { part } => Some((md4::Md4::new(), part)),
            _ => None,
        };
        scan(&mut |chunk| {
            if let Some((tree, _, _)) = &mut merkle {
                tree.update(chunk);
            }
            if let Some((h, _)) = &mut md4 {
                h.update(chunk);
            }
            if let Some(h) = &mut sha1 {
                h.update(chunk);
            }
        })?;
        // v1 补齐的是原始字节，v2 补齐的是空叶摘要。只扫描一次真实文件，两条计算路径不共享填充。
        if let Evidence::BtHybridPiece { mut padding, .. } = unit.evidence {
            if padding > crate::integrity::MAX_PADDING {
                return Err(Error::InvalidInput);
            }
            let h = sha1.as_mut().ok_or(Error::InvalidInput)?;
            static ZERO: [u8; 16 * 1024] = [0; 16 * 1024];
            while padding > 0 {
                let n = padding.min(ZERO.len() as u32);
                h.update(&ZERO[..n as usize]);
                padding -= n;
            }
        }
        let bad_sha1 = sha1.map(|h| <[u8; 20]>::from(h.finalize())) != piece;
        let bad_tree = merkle.is_some_and(|(tree, height, root)| !tree.matches(height, root));
        // 恢复时单套证据损坏只使该片失效，不能让整个任务库无法打开。
        if !recover
            && matches!(unit.evidence, Evidence::BtHybridPiece { .. })
            && bad_sha1 != bad_tree
        {
            return Err(Error::HashConflict);
        }
        if bad_sha1
            || bad_tree
            || md4.is_some_and(|(h, expected)| <[u8; 16]>::from(h.finalize()) != expected)
        {
            return Err(Error::NotVerified);
        }
        Ok(())
    }

    pub fn finish(&self, writers: &mut TaskWriters) -> Result<Option<StreamEnd>, Error> {
        if !self.manifest.stream() {
            return Ok(None);
        }
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        let length = match self.http.lock().map_err(|_| Error::Storage)?.as_ref() {
            Some(layout) if layout.complete() && state.written.contains(&(0..layout.length())) => {
                layout.length()
            }
            Some(_) => return Err(Error::NotVerified),
            None => state.stream_bytes,
        };
        let owned = self.manifest.files().next().ok_or(Error::InvalidStore)?;
        owned.truncate_sync(length, writers)?;
        state.stream_sealed = true;
        self.written.store(length, Ordering::Release);
        Ok(Some(StreamEnd { length }))
    }
}

fn read_chunks(
    owned: &OwnedFile,
    mut offset: u64,
    mut remaining: u64,
    sync: bool,
    bytes: &mut [u8],
    mut consume: impl FnMut(&[u8]),
) -> Result<(), Error> {
    let mut file = owned.open_at(offset, sync)?;
    if sync {
        file.sync_all()
            .storage_at("sync", &owned.path, offset, remaining)?;
    }
    while remaining > 0 {
        let n = remaining.min(bytes.len() as u64) as usize;
        match file.read_exact(&mut bytes[..n]) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(Error::NotVerified);
            }
            result => result.storage_at("read", &owned.path, offset, n as u64)?,
        }
        consume(&bytes[..n]);
        remaining -= n as u64;
        offset += n as u64;
    }
    Ok(())
}

/// 只有已通过整片摘要的不可变块序列能进入批量写入接口。
pub(crate) struct VerifiedBlocks {
    unit: Unit,
    blocks: Vec<(u32, Box<[u8]>)>,
}
impl VerifiedBlocks {
    pub(crate) fn check(unit: Unit, blocks: Vec<(u32, Box<[u8]>)>) -> Result<Self, Error> {
        Managed::check_chunks(&unit, false, |consume| {
            let mut at = 0u64;
            let len = unit.range.end - unit.range.start;
            let zero = [0; 16384];
            for (offset, data) in &blocks {
                let begin = u64::from(*offset);
                if begin < at || begin + data.len() as u64 > len {
                    return Err(Error::InvalidInput);
                }
                while at < begin {
                    let n = (begin - at).min(zero.len() as u64) as usize;
                    consume(&zero[..n]);
                    at += n as u64;
                }
                consume(data);
                at += data.len() as u64;
            }
            while at < len {
                let n = (len - at).min(zero.len() as u64) as usize;
                consume(&zero[..n]);
                at += n as u64;
            }
            Ok(())
        })?;
        Ok(Self { unit, blocks })
    }
    pub(crate) fn unit(&self) -> &Unit {
        &self.unit
    }
    pub(crate) fn save(&self, disk: &Managed, writers: &mut TaskWriters) -> Result<(), Error> {
        super::diagnostics::bt_save(|| self.write_verified(disk, writers))
    }
    fn write_verified(&self, disk: &Managed, writers: &mut TaskWriters) -> Result<(), Error> {
        if disk.sealed_unit(self.unit.range.start)?.as_ref() == Some(&self.unit) {
            return Ok(());
        }
        // 仅允许补零虚拟填充区，真实文件不可留下未写入的缺口。
        let mut blocks = self.blocks.iter().peekable();
        for (part, span) in disk.manifest.slices(self.unit.range.clone()) {
            if !part.selected && !part.skipped {
                continue;
            }
            let mut pos = span.start;
            while pos < span.end {
                let (begin, data) = blocks.next().ok_or(Error::InvalidInput)?;
                let end = pos + data.len() as u64;
                if self.unit.range.start + u64::from(*begin) != pos || end > span.end {
                    return Err(Error::InvalidInput);
                }
                disk.write(pos..end, data, writers)?;
                pos = end;
            }
        }
        if blocks.next().is_some() {
            return Err(Error::InvalidInput);
        }
        disk.seal_unit(Protocol::Bt, &self.unit, Some(writers), true)
    }
}
