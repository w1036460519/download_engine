//! 每个任务一个磁盘写入者。只有阻塞工作线程等待文件锁，控制器读取不可变布局和撤权标记。
use super::{
    Evidence, Manifest, StorageResult, files,
    layout::OwnedFile,
    parts::{Parts, Records},
};
mod cross;
mod resume;
use super::units::LayoutCheck;
use crate::{Error, Protocol, task::Ranges};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

/// 协议校验层提供完整单元的逻辑边界、期望内容摘要和协议证据。末片可以短于标准片。
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Unit {
    pub range: Range<u64>,  // 包括跨文件片所需的私有区和虚拟零字节
    pub sha256: [u8; 32],   // 与协议层已验证正文一致的摘要
    pub evidence: Evidence, // v2 证明和 ED2K 哈希集的信任根由相应协议提供
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct StreamEnd {
    pub length: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct Stamp(u64, SystemTime);

impl OwnedFile {
    fn stamp(&self) -> Result<Stamp, Error> {
        let meta = files::checked_metadata(&self.path)?;
        Ok(Stamp(
            meta.len(),
            meta.modified().storage("modified", &self.path)?,
        ))
    }

    fn truncate_sync(&self, length: u64, version: &mut Option<Stamp>) -> Result<(), Error> {
        let file = self.open_at(0, true)?;
        let result = file
            .set_len(length)
            .storage_at("truncate", &self.path, length, 0)
            .and_then(|()| file.sync_all().storage("sync", &self.path));
        drop(file);
        *version = Some(self.stamp()?);
        result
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

/// 断点表示已经提交的进度。跨会话恢复后，首次向外发送前才核对该单元的正文。
#[derive(Clone)]
struct Sealed {
    unit: Unit,
    check_before_upload: bool,
}

#[derive(Default)]
struct Ledger {
    selected: Ranges,
    written: Ranges,
    sealed: BTreeMap<u64, Sealed>,
    stream_bytes: u64,
    versions: Vec<Option<Stamp>>,
    cross_version: Option<Stamp>,
    records: Records,
    stream_sealed: bool,
}

pub(crate) struct Managed {
    bt_proof: Option<crate::integrity::ProofKind>, // 由原始任务约束，早于协议会话重新绑定生效
    written: std::sync::atomic::AtomicU64,
    pub manifest: Manifest,
    cross: Parts,
    invalid: AtomicBool,
    ledger: std::sync::Arc<Mutex<Ledger>>,
}

impl Managed {
    pub fn written(&self) -> u64 {
        if self.revoked() {
            0
        } else {
            self.written.load(Ordering::Acquire)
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

    pub fn relocated(&self, path: std::path::PathBuf) -> Result<Self, Error> {
        let mut manifest = self.manifest.clone();
        manifest.relocate(path)?;
        Ok(Self {
            cross: Parts::new(&manifest),
            manifest,
            bt_proof: self.bt_proof,
            ledger: self.ledger.clone(),
            written: self.written().into(),
            invalid: self.revoked().into(),
        })
    }

    pub fn revoke(&self) {
        self.invalid.store(true, Ordering::Release);
    }
    pub fn detached(manifest: Manifest) -> Self {
        Self {
            cross: Parts::default(),
            manifest,
            bt_proof: None,
            invalid: true.into(),
            written: Default::default(),
            ledger: Default::default(),
        }
    }

    pub fn new(manifest: Manifest, key: &crate::TaskKey) -> Result<Self, Error> {
        Self::open(manifest, key, LayoutCheck::Repair)
    }

    pub(super) fn open(
        manifest: Manifest,
        key: &crate::TaskKey,
        mode: LayoutCheck,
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
        // 引擎启动阶段仅重建数据库范围，版本与 .parts 索引在该任务首次调度时取得。
        if mode == LayoutCheck::Snapshot {
            return Ok(Self {
                cross: Parts::new(&manifest),
                manifest,
                bt_proof,
                written: Default::default(),
                invalid: false.into(),
                ledger: Default::default(),
            });
        }
        let versions = manifest
            .parts
            .iter()
            .map(|part| {
                let stamp = part.file.as_ref().map(OwnedFile::stamp).transpose()?;
                if mode == LayoutCheck::Repair
                    && stamp.is_some_and(|s| s.0 > part.span.end.saturating_sub(part.span.start))
                {
                    return Err(Error::FileChanged);
                }
                Ok(stamp)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let cross_version = manifest
            .cross_file
            .as_ref()
            .map(OwnedFile::stamp)
            .transpose()?;
        let cross = Parts::new(&manifest);
        let records = if let Some(file) = &manifest.cross_file {
            let stamp = cross_version.ok_or(Error::InvalidStore)?;
            let records = cross.load(file, stamp.0)?;
            if file.stamp()? != stamp {
                return Err(Error::FileChanged);
            }
            records
        } else {
            Records::default()
        };
        Ok(Self {
            cross,
            manifest,
            bt_proof,
            invalid: false.into(),
            written: Default::default(),
            ledger: std::sync::Arc::new(Mutex::new(Ledger {
                versions,
                cross_version,
                records,
                ..Default::default()
            })),
        })
    }

    pub(crate) fn check_versions(&self) -> Result<(), Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)
    }

    // 改选只会保留原有普通片或丢弃它。两代文件路径和版本在切换前后统一复核。
    pub(super) fn inherit_unchanged(&self, old: &Self, unit: &Unit) -> Result<(), Error> {
        let sealed = old
            .ledger
            .lock()
            .map_err(|_| Error::Storage)?
            .sealed
            .get(&unit.range.start)
            .cloned()
            .ok_or(Error::NotVerified)?;
        if sealed.unit != *unit || old.cross.record(&unit.range)?.is_some() {
            return Err(Error::NotVerified);
        }
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.record_write(&mut state, unit.range.clone());
        state.sealed.insert(unit.range.start, sealed);
        Ok(())
    }

    pub fn revoked(&self) -> bool {
        self.invalid.load(Ordering::Acquire)
    }

    fn check_stamp(&self, file: &OwnedFile, expected: Option<Stamp>) -> Result<(), Error> {
        match file.stamp() {
            Ok(stamp) if Some(stamp) == expected => Ok(()),
            Err(Error::Storage) => Err(Error::Storage),
            _ => {
                self.revoke();
                Err(Error::FileChanged)
            }
        }
    }

    fn current(&self, state: &Ledger, range: Option<&Range<u64>>) -> Result<(), Error> {
        if self.revoked() || state.versions.is_empty() {
            return Err(Error::FileChanged);
        }
        if let Some(file) = &self.manifest.cross_file
            && range
                .map(|r| self.cross.record(r))
                .transpose()?
                .is_none_or(|r| r.is_some())
        {
            self.check_stamp(file, state.cross_version)?;
        }
        // 跨界片任意一端变化都要撤权。只复核本次访问涉及的整个校验单元。
        let parts = &self.manifest.parts;
        let indices = if let Some(r) = range {
            let start = state
                .sealed
                .range(..=r.start)
                .next_back()
                .filter(|(_, u)| u.unit.range.end > r.start)
                .map_or(r.start, |(_, u)| u.unit.range.start);
            let end = state
                .sealed
                .range(..r.end)
                .next_back()
                .map_or(r.end, |(_, u)| r.end.max(u.unit.range.end));
            parts.partition_point(|p| p.span.end <= start)
                ..parts.partition_point(|p| p.span.start < end)
        } else {
            0..parts.len()
        };
        for i in indices {
            if let Some(file) = &parts[i].file {
                self.check_stamp(file, state.versions[i])?;
            }
        }
        Ok(())
    }

    // 文件封存和 SQLite 回执之间发生暂停或事务失败时，允许驱动重试同一证据，不能覆盖旧片。
    pub fn sealed_unit(&self, start: u64) -> Result<Option<Unit>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        Ok(state.sealed.get(&start).map(|s| s.unit.clone()))
    }

    // 发送前只做版本复核。磁盘正忙时让出字节额度，不能在限速器的回调中等锁。
    pub fn check_send(&self, range: &Range<u64>) -> Result<(), Error> {
        let state = self.ledger.try_lock().map_err(|_| Error::Busy)?;
        self.current(&state, Some(range))
    }

    // 断点事务提交后才允许截断。取消时可能存在已落盘、尚未获得断点的尾部。
    pub fn prepare_stream(&self, offset: u64) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)?;
        if !self.manifest.stream() {
            return Err(Error::InvalidInput);
        }
        let owned = self.manifest.files().next().ok_or(Error::InvalidStore)?;
        if owned.stamp()?.0 < offset || (offset > 0 && !state.written.contains(&(0..offset))) {
            return Err(Error::FileChanged);
        }
        owned.truncate_sync(offset, &mut state.versions[0])?;
        state.sealed.retain(|_, u| u.unit.range.end <= offset);
        state.stream_bytes = offset;
        state.stream_sealed = false;
        state.selected = Ranges::default();
        state.written = Ranges::default();
        if offset > 0 {
            self.record_write(&mut state, 0..offset);
        } else {
            self.written.store(0, Ordering::Release);
        }
        Ok(())
    }

    pub fn write(&self, range: Range<u64>, data: &[u8]) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, Some(&range))?;
        if state.stream_sealed {
            return Err(Error::Completed);
        }
        if range.is_empty()
            || range.end - range.start != data.len() as u64
            || (!self.manifest.stream() && range.end > self.manifest.length)
        {
            return Err(Error::InvalidInput);
        }
        if state
            .sealed
            .range(..range.end)
            .next_back()
            .is_some_and(|(_, u)| u.unit.range.end > range.start)
            || (self.manifest.stream() && range.start != state.stream_bytes)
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
            let file = self.parts_file()?;
            let result = state.records.write(file, record, data);
            state.cross_version = Some(file.stamp()?);
            result?;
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
        // 逐文件记录实际版本。短写后只更新版本以允许原位重试，不推进已写进度。
        let parts = &self.manifest.parts;
        let start = parts.partition_point(|p| p.span.end <= range.start);
        for (i, part) in parts.iter().enumerate().skip(start) {
            if part.span.start >= range.end {
                break;
            }
            let from = range.start.max(part.span.start);
            let to = range.end.min(part.span.end);
            if from >= to {
                continue;
            }
            let file = part.file.as_ref().ok_or(Error::InvalidInput)?;
            let offset = from - part.span.start;
            let mut output = file.open_at(offset, true)?;
            let chunk = &data[(from - range.start) as usize..(to - range.start) as usize];
            let result = output
                .write_all(chunk)
                .storage_at("write", &file.path, offset, to - from);
            // Windows 可能在最后一个写入句柄关闭时才更新修改时间。
            drop(output);
            state.versions[i] = Some(file.stamp()?);
            result?;
        }
        if self.manifest.stream() {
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
            return read_chunks(
                self.parts_file()?,
                state.records.offset(record)?,
                range.end - range.start,
                sync,
                &mut bytes,
                consume,
            );
        }
        for (i, part, r) in self.manifest.indexed_slices(range) {
            if part.skipped {
                return Err(Error::NotVerified);
            }
            if let Some(file) = &part.file {
                // 已复核的长度不足表示这一片还未落盘。真实 I/O 失败仍需保留原有证据。
                if state.versions[i].is_some_and(|stamp| stamp.0 < r.end - part.span.start) {
                    return Err(Error::NotVerified);
                }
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
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, Some(&range))?;
        if !self.manifest.eligible(range.clone()) {
            return Err(Error::SharingStopped);
        }
        self.check_upload(&mut state, &range)?;
        let mut output = Vec::new();
        let len = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidInput)?;
        output.try_reserve_exact(len).map_err(|_| Error::Busy)?;
        self.scan(&state, range.clone(), false, |bytes| {
            output.extend_from_slice(bytes)
        })?;
        self.current(&state, Some(&range))?;
        Ok(output)
    }

    // 只检查数据库证据和逻辑范围。此处不访问实际文件。
    fn validate_unit(
        &self,
        state: &Ledger,
        protocol: Protocol,
        unit: &Unit,
        recover: bool,
    ) -> Result<Option<u64>, Error> {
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
        if let Some((_, old)) = state.sealed.range(..unit.range.end).next_back()
            && old.unit.range.end > unit.range.start
        {
            return Err(Error::Conflict);
        }
        if let Some((_, old)) = state.sealed.first_key_value()
            && !old.unit.evidence.compatible(&unit.evidence)
        {
            return Err(Error::Conflict);
        }
        if matches!(unit.evidence, Evidence::BtV1 { .. }) {
            self.cross.check_unit(&unit.range)?;
        }
        let record = self.cross.record(&unit.range)?;
        let base = if state.versions.is_empty() {
            None // 数据库快照阶段尚未打开 .parts
        } else {
            record.map(|r| state.records.offset(r)).transpose()?
        };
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
        Ok(base)
    }

    pub fn verify(&self, protocol: Protocol, unit: &Unit, recover: bool) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, Some(&unit.range))?;
        if state
            .sealed
            .get(&unit.range.start)
            .is_some_and(|s| s.unit == *unit)
        {
            return Ok(());
        }
        let base = self.validate_unit(&state, protocol, unit, recover)?;
        if let Some(base) = base
            && !recover
        {
            self.fill_padding(&mut state, base, &unit.range)?;
        }
        self.check_content(&state, unit, recover)?;
        if let Some(offset) = base {
            self.project(&mut state, offset, &unit.range, recover)?;
            self.current(&state, Some(&unit.range))?;
        }
        state.sealed.insert(
            unit.range.start,
            Sealed {
                unit: unit.clone(),
                check_before_upload: false,
            },
        );
        if recover || base.is_some() {
            self.record_write(&mut state, unit.range.clone());
        }
        Ok(())
    }

    // 新下载、运行时修复、首次上传复用同一套协议证据。只读校验不会补写文件。
    fn check_content(&self, state: &Ledger, unit: &Unit, recover: bool) -> Result<(), Error> {
        let piece = match unit.evidence {
            Evidence::BtV1 { piece }
            | Evidence::BtHybrid { piece, .. }
            | Evidence::BtHybridPiece { piece, .. } => Some(piece),
            _ => None,
        };
        let mut sha1 = piece.map(|_| sha1::Sha1::new());
        let mut merkle = match unit.evidence {
            Evidence::BtV2Piece { root, height } | Evidence::BtHybridPiece { root, height, .. } => {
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
        let mut sha256 = Sha256::new();
        self.scan(state, unit.range.clone(), !recover, |chunk| {
            sha256.update(chunk);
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
        self.current(state, Some(&unit.range))?;
        let digest: [u8; 32] = sha256.finalize().into();
        if digest != unit.sha256 {
            return Err(Error::NotVerified);
        }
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
        let bad_v1 = sha1.map(|h| <[u8; 20]>::from(h.finalize())) != piece;
        let bad_v2 = merkle.is_some_and(|(tree, height, root)| !tree.matches(height, root));
        // 恢复时单套证据损坏只使该片失效，不能让整个任务库无法打开。
        if !recover && matches!(unit.evidence, Evidence::BtHybridPiece { .. }) && bad_v1 != bad_v2 {
            return Err(Error::HashConflict);
        }
        if bad_v1
            || bad_v2
            || md4.is_some_and(|(h, expected)| <[u8; 16]>::from(h.finalize()) != expected)
        {
            return Err(Error::NotVerified);
        }
        Ok(())
    }

    pub fn finish(&self, recovered: Option<StreamEnd>) -> Result<Option<StreamEnd>, Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)?;
        if self.manifest.stream() {
            let length = recovered.map_or(state.stream_bytes, |end| end.length);
            let owned = self.manifest.files().next().ok_or(Error::InvalidStore)?;
            if recovered.is_none() {
                owned.truncate_sync(length, &mut state.versions[0])?;
            }
            if owned.stamp()?.0 != length {
                return Err(Error::FileChanged);
            }
            let mut hash = Sha256::new();
            self.scan(&state, 0..length, false, |chunk| hash.update(chunk))?;
            let digest = hash.finalize().into();
            if recovered.is_some_and(|end| end.digest != digest) {
                return Err(Error::FileChanged);
            }
            self.current(&state, None)?;
            state.stream_sealed = true;
            self.written.store(length, Ordering::Release);
            return Ok(Some(StreamEnd { length, digest }));
        }
        for part in &self.manifest.parts {
            if part.selected {
                let file = part.file.as_ref().ok_or(Error::InvalidStore)?;
                if file.stamp()?.0 != part.span.end - part.span.start {
                    return Err(Error::NotVerified);
                }
            }
        }
        Ok(None)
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
        file.read_exact(&mut bytes[..n])
            .storage_at("read", &owned.path, offset, n as u64)?;
        consume(&bytes[..n]);
        remaining -= n as u64;
        offset += n as u64;
    }
    Ok(())
}
