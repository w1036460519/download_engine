//! 每个任务一个磁盘写入者。只有阻塞工作线程等待文件锁，控制器读取不可变布局和撤权标记。
use super::{Evidence, Identity, Manifest, layout::OwnedFile, parts::Parts};
mod cross;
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
        let meta = self
            .path
            .symlink_metadata()
            .map_err(|_| Error::FileChanged)?;
        if Identity::of(&meta)? != self.identity {
            return Err(Error::FileChanged);
        }
        Ok(Stamp(
            meta.len(),
            meta.modified().map_err(|_| Error::Storage)?,
        ))
    }

    pub(super) fn open_at(&self, offset: u64, write: bool) -> Result<File, Error> {
        if !self.check()? {
            return Err(Error::FileChanged);
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(write)
            .open(&self.path)
            .map_err(|_| Error::Storage)?;
        if Identity::of(&file.metadata().map_err(|_| Error::Storage)?)? != self.identity {
            return Err(Error::FileChanged);
        }
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| Error::Storage)?;
        Ok(file)
    }
}

#[derive(Default)]
struct Ledger {
    selected: Ranges,
    written: Ranges,
    sealed: BTreeMap<u64, Unit>,
    stream_bytes: u64,
    versions: Vec<Option<Stamp>>,
    cross_version: Option<Stamp>,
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
        let versions = manifest
            .parts
            .iter()
            .map(|part| {
                let stamp = part.file.as_ref().map(OwnedFile::stamp).transpose()?;
                if stamp.is_some_and(|s| s.0 > part.span.end.saturating_sub(part.span.start)) {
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
        Ok(Self {
            cross: Parts::new(&manifest),
            manifest,
            bt_proof,
            invalid: false.into(),
            written: Default::default(),
            ledger: std::sync::Arc::new(Mutex::new(Ledger {
                versions,
                cross_version,
                ..Default::default()
            })),
        })
    }

    pub(super) fn check_versions(&self) -> Result<(), Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)
    }

    // 改选只会保留原有普通片或丢弃它。两代文件身份和版本在切换前后统一复核。
    pub(super) fn inherit_unchanged(&self, old: &Self, unit: &Unit) -> Result<(), Error> {
        if old.sealed_unit(unit.range.start)?.as_ref() != Some(unit)
            || old.cross.offset(&unit.range)?.is_some()
        {
            return Err(Error::NotVerified);
        }
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.record_write(&mut state, unit.range.clone());
        state.sealed.insert(unit.range.start, unit.clone());
        Ok(())
    }

    pub fn revoked(&self) -> bool {
        self.invalid.load(Ordering::Acquire)
    }

    fn current(&self, state: &Ledger, range: Option<&Range<u64>>) -> Result<(), Error> {
        if self.revoked() {
            return Err(Error::FileChanged);
        }
        if let Some(file) = &self.manifest.cross_file
            && range
                .map(|r| self.cross.offset(r))
                .transpose()?
                .is_none_or(|r| r.is_some())
            && file.stamp().ok() != state.cross_version
        {
            self.invalid.store(true, Ordering::Release);
            return Err(Error::FileChanged);
        }
        // 跨界片任意一端变化都要撤权。只复核本次访问涉及的整个校验单元。
        let parts = &self.manifest.parts;
        let indices = if let Some(r) = range {
            let start = state
                .sealed
                .range(..=r.start)
                .next_back()
                .filter(|(_, u)| u.range.end > r.start)
                .map_or(r.start, |(_, u)| u.range.start);
            let end = state
                .sealed
                .range(..r.end)
                .next_back()
                .map_or(r.end, |(_, u)| r.end.max(u.range.end));
            parts.partition_point(|p| p.span.end <= start)
                ..parts.partition_point(|p| p.span.start < end)
        } else {
            0..parts.len()
        };
        for i in indices {
            if let Some(file) = &parts[i].file
                && file.stamp().ok() != state.versions[i]
            {
                self.invalid.store(true, Ordering::Release);
                return Err(Error::FileChanged);
            }
        }
        Ok(())
    }

    // 文件封存和 SQLite 回执之间发生暂停或事务失败时，允许驱动重试同一证据，不能覆盖旧片。
    pub fn sealed_unit(&self, start: u64) -> Result<Option<Unit>, Error> {
        let state = self.ledger.lock().map_err(|_| Error::Storage)?;
        Ok(state.sealed.get(&start).cloned())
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
        let file = owned.open_at(0, true)?;
        if owned.stamp()?.0 < offset || (offset > 0 && !state.written.contains(&(0..offset))) {
            return Err(Error::FileChanged);
        }
        file.set_len(offset).map_err(|_| Error::Storage)?;
        file.sync_all().map_err(|_| Error::Storage)?;
        state.versions[0] = Some(owned.stamp()?);
        state.sealed.retain(|_, u| u.range.end <= offset);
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
            .is_some_and(|(_, u)| u.range.end > range.start)
            || (self.manifest.stream() && range.start != state.stream_bytes)
        {
            return Err(Error::Conflict);
        }
        if let Some(base) = self.cross.offset(&range)? {
            if self
                .manifest
                .slices(range.clone())
                .any(|(p, _)| !p.selected && !p.skipped)
            {
                return Err(Error::InvalidInput);
            }
            self.write_slot(&mut state, base, data)?;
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
        for (p, r) in self.manifest.slices(range.clone()) {
            let file = p.file.as_ref().ok_or(Error::InvalidInput)?;
            let mut output = file.open_at(r.start - p.span.start, true)?;
            let data = &data[(r.start - range.start) as usize..(r.end - range.start) as usize];
            output.write_all(data).map_err(|_| Error::Storage)?;
        }
        // 只刷新本次实际写入的文件，不能把其他文件的外部变化认作本机写入。
        let parts = &self.manifest.parts;
        let start = parts.partition_point(|p| p.span.end <= range.start);
        let end = parts.partition_point(|p| p.span.start < range.end);
        for (part, stamp) in parts[start..end]
            .iter()
            .zip(&mut state.versions[start..end])
        {
            if let Some(file) = &part.file {
                *stamp = Some(file.stamp()?);
            }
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
        range: Range<u64>,
        sync: bool,
        mut consume: impl FnMut(&[u8]),
    ) -> Result<(), Error> {
        let mut bytes = [0u8; 64 * 1024];
        if let Some(offset) = self.cross.offset(&range)? {
            let mut file = self.slot_file()?.open_at(offset, sync)?;
            if sync {
                file.sync_all().map_err(|_| Error::Storage)?;
            }
            return read_chunks(&mut file, range.end - range.start, &mut bytes, consume);
        }
        for (part, r) in self.manifest.slices(range) {
            if part.skipped {
                return Err(Error::NotVerified);
            }
            let reader = part
                .file
                .as_ref()
                .map(|f| f.open_at(r.start - part.span.start, sync))
                .transpose()?;
            if sync && let Some(file) = &reader {
                file.sync_all().map_err(|_| Error::Storage)?;
            }
            if let Some(mut file) = reader {
                read_chunks(&mut file, r.end - r.start, &mut bytes, &mut consume)?;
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
        self.current(&state, Some(&range))?;
        if !self.manifest.eligible(range.clone()) {
            return Err(Error::SharingStopped);
        }
        let mut output = Vec::new();
        let len = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidInput)?;
        output.try_reserve_exact(len).map_err(|_| Error::Busy)?;
        self.scan(range.clone(), false, |bytes| {
            output.extend_from_slice(bytes)
        })?;
        self.current(&state, Some(&range))?;
        Ok(output)
    }

    pub fn verify(&self, protocol: Protocol, unit: &Unit, recover: bool) -> Result<(), Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        if self
            .bt_proof
            .is_some_and(|kind| !kind.accepts(&unit.evidence))
        {
            return Err(Error::NotVerified);
        }
        self.current(&state, Some(&unit.range))?;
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
            && old.range.end > unit.range.start
        {
            return if old == unit {
                Ok(())
            } else {
                Err(Error::Conflict)
            };
        }
        if let Some((_, old)) = state.sealed.first_key_value()
            && !old.evidence.compatible(&unit.evidence)
        {
            return Err(Error::Conflict);
        }
        if matches!(unit.evidence, Evidence::BtV1 { .. }) {
            self.cross.check_unit(&unit.range, self.manifest.length)?;
        }
        let base = self.cross.offset(&unit.range)?;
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
        if let Some(base) = base
            && !recover
        {
            self.fill_padding(&mut state, base, &unit.range)?;
        }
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
        self.scan(unit.range.clone(), !recover, |chunk| {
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
        self.current(&state, Some(&unit.range))?;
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
        if let Some(offset) = base {
            self.project(&mut state, offset, &unit.range, recover)?;
            self.current(&state, Some(&unit.range))?;
        }
        state.sealed.insert(unit.range.start, unit.clone());
        if recover || base.is_some() {
            self.record_write(&mut state, unit.range.clone());
        }
        Ok(())
    }

    pub fn finish(&self, recovered: Option<StreamEnd>) -> Result<Option<StreamEnd>, Error> {
        let mut state = self.ledger.lock().map_err(|_| Error::Storage)?;
        self.current(&state, None)?;
        if self.manifest.stream() {
            let length = recovered.map_or(state.stream_bytes, |end| end.length);
            let owned = self.manifest.files().next().ok_or(Error::InvalidStore)?;
            let file = owned.open_at(0, recovered.is_none())?;
            if recovered.is_none() {
                file.set_len(length).map_err(|_| Error::Storage)?;
                file.sync_all().map_err(|_| Error::Storage)?;
                state.versions[0] = Some(owned.stamp()?);
            }
            if owned.stamp()?.0 != length {
                return Err(Error::FileChanged);
            }
            let mut hash = Sha256::new();
            self.scan(0..length, false, |chunk| hash.update(chunk))?;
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
    file: &mut File,
    mut remaining: u64,
    bytes: &mut [u8],
    mut consume: impl FnMut(&[u8]),
) -> Result<(), Error> {
    while remaining > 0 {
        let n = remaining.min(bytes.len() as u64) as usize;
        file.read_exact(&mut bytes[..n]).map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Error::FileChanged
            } else {
                Error::Storage
            }
        })?;
        consume(&bytes[..n]);
        remaining -= n as u64;
    }
    Ok(())
}
