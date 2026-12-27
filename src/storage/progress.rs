//! 只保存已校验并成功写入的进度。正在下载的片属于运行期，重新启动后一律可重领。
use super::{
    Database, Evidence, TaskState, Unit,
    database::{decode, encode},
};
use crate::{Error, TaskId, bt::Torrent, http::HttpLayout};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::sync::Arc;

/// 固定片的恢复数据为协议标记、4 字节大端标准片长、按片号从高位到低位排列的位图。
/// BT 和 ED2K 的校验证据已经在元数据中，不再为每片复制一份。
const HEADER: usize = 5;

fn saved(conn: &Connection, id: TaskId) -> Result<Option<Vec<u8>>, Error> {
    Ok(conn
        .query_row(
            "SELECT progress FROM task_resume WHERE task=?1 AND progress IS NOT NULL",
            [id.1],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn save(conn: &Connection, id: TaskId, bytes: &[u8]) -> Result<(), Error> {
    conn.execute(
        "INSERT INTO task_resume(task,progress) VALUES(?1,?2)
        ON CONFLICT(task) DO UPDATE SET progress=excluded.progress",
        params![id.1, bytes],
    )?;
    Ok(())
}

pub(super) fn state(conn: &Connection, id: TaskId) -> Result<TaskState, Error> {
    decode(
        conn.query_row("SELECT state FROM tasks WHERE id=?1", [id.1], |row| {
            row.get(0)
        })?,
    )
}

/// 迭代器只持有位图和协议元数据，不持有数据库连接。每次只还原一个已提交单元。
pub(crate) type RestoredUnits = Box<dyn Iterator<Item = Result<Unit, Error>> + Send>;

enum Pieces {
    Bt(Arc<Torrent>),
    Ed2k(Vec<u8>),
}

impl Pieces {
    fn load(
        conn: &Connection,
        id: TaskId,
        tag: u8,
        meta: Option<Arc<Torrent>>,
    ) -> Result<Option<Self>, Error> {
        match tag {
            b'B' => match meta {
                Some(meta) => Ok(Some(Self::Bt(meta))),
                None => Ok(Database::bt_torrent(conn, id)?.map(|t| Self::Bt(Arc::new(t)))),
            },
            b'E' => Ok(conn
                .query_row(
                    "SELECT hashes FROM task_metadata WHERE task=?1 AND hashes IS NOT NULL",
                    [id.1],
                    |r| r.get(0),
                )
                .optional()?
                .map(Self::Ed2k)),
            _ => Err(Error::InvalidStore),
        }
    }

    fn size(&self) -> u32 {
        match self {
            Self::Bt(t) => t.piece_length(),
            Self::Ed2k(_) => crate::ed2k::PART_SIZE as u32,
        }
    }

    fn unit(&self, index: usize, length: u64) -> Result<Unit, Error> {
        match self {
            Self::Bt(meta) => Unit::from_torrent(meta, index),
            Self::Ed2k(hashes) => {
                let part = hashes
                    .as_chunks::<16>()
                    .0
                    .get(index)
                    .ok_or(Error::InvalidStore)?;
                let start = index as u64 * crate::ed2k::PART_SIZE;
                Ok(Unit {
                    range: start..length.min(start + crate::ed2k::PART_SIZE),
                    evidence: Evidence::Ed2k { part: *part },
                })
            }
        }
    }
}

impl Unit {
    pub(super) fn from_torrent(meta: &Torrent, index: usize) -> Result<Self, Error> {
        let n = u32::try_from(index).map_err(|_| Error::InvalidStore)?;
        Ok(Self {
            range: meta.span(n).map_err(|_| Error::InvalidStore)?,
            evidence: meta.evidence(n).map_err(|_| Error::InvalidStore)?,
        })
    }
}

/// 只遍历置位的片号，跳过整字节的空洞。网络位图和数据库位图都从高位开始。
pub(super) fn indices(bytes: impl Iterator<Item = u8>) -> impl Iterator<Item = usize> {
    bytes.enumerate().flat_map(|(i, mut bits)| {
        std::iter::from_fn(move || {
            if bits == 0 {
                return None;
            }
            let bit = bits.leading_zeros();
            bits &= !(0x80 >> bit);
            Some(i * 8 + bit as usize)
        })
    })
}

fn location(raw: &[u8], start: u64) -> Result<(usize, u8), Error> {
    let bytes = raw.get(1..HEADER).ok_or(Error::InvalidStore)?;
    let size = u64::from(u32::from_be_bytes(bytes.try_into().unwrap()));
    if size == 0 || !start.is_multiple_of(size) {
        return Err(Error::InvalidStore);
    }
    let index = start / size;
    let byte = usize::try_from(index / 8).map_err(|_| Error::InvalidStore)?;
    Ok((HEADER + byte, 0x80 >> (index % 8)))
}

/// 低层自定义布局直接存储校验证据。HTTP 驱动的固定分片使用 save_http。
fn insert(units: &mut Vec<Unit>, unit: Unit) -> Result<(), Error> {
    let i = units.partition_point(|u| u.range.start < unit.range.start);
    if units.get(i) == Some(&unit) {
        return Ok(());
    }
    if units.get(i).is_some_and(|u| u.range.start < unit.range.end) {
        return Err(Error::Conflict);
    }
    if i != 0 {
        let prev = &mut units[i - 1];
        if prev.range.end > unit.range.start {
            return Err(Error::Conflict);
        }
        if prev.range.end == unit.range.start
            && matches!(unit.evidence, Evidence::Http { .. })
            && prev.evidence == unit.evidence
        {
            prev.range.end = unit.range.end;
            return Ok(());
        }
    }
    units.insert(i, unit);
    Ok(())
}

pub(super) fn encode_progress(
    conn: &Connection,
    id: TaskId,
    units: Vec<Unit>,
) -> Result<Vec<u8>, Error> {
    let tag = match units.first().map(|u| &u.evidence) {
        None | Some(Evidence::Http { .. }) => None,
        Some(Evidence::Ed2k { .. }) => Some(b'E'),
        Some(_) => Some(b'B'),
    };
    if let Some(tag) = tag
        && let Some(source) = Pieces::load(conn, id, tag, None)?
    {
        let size = source.size();
        let length = state(conn, id)?.size;
        let count = length.div_ceil(u64::from(size));
        // 位图上限由协议元数据决定，避免旧任务的错误长度引起超额分配。
        let last = usize::try_from(count.checked_sub(1).ok_or(Error::InvalidStore)?)
            .map_err(|_| Error::InvalidStore)?;
        source.unit(last, length)?;
        let bytes = usize::try_from(count.div_ceil(8)).map_err(|_| Error::InvalidStore)?;
        let mut raw = vec![tag];
        raw.extend_from_slice(&size.to_be_bytes());
        raw.resize(HEADER + bytes, 0);
        for unit in units {
            let (byte, mask) = location(&raw, unit.range.start)?;
            let index = unit.range.start / u64::from(size);
            // 旧库升级或重新关联已有片时，先核对原区间及协议证据，避免错误记录被压缩成完成位。
            if index >= count || source.unit(index as usize, length)? != unit {
                return Err(Error::InvalidStore);
            }
            raw[byte] |= mask;
        }
        return Ok(raw);
    }
    let mut merged = Vec::new();
    for unit in units {
        insert(&mut merged, unit)?;
    }
    encode(&merged)
}

impl Database {
    pub fn store_unit(&mut self, id: TaskId, unit: Unit) -> Result<(), Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        let tx = self.conn.transaction()?;
        let head: Option<Vec<u8>> = tx
            .query_row(
                "SELECT substr(progress,1,5) FROM task_resume
            WHERE task=?1 AND progress IS NOT NULL",
                [id.1],
                |r| r.get(0),
            )
            .optional()?;
        match head {
            Some(raw) if matches!(raw.first(), Some(b'B' | b'E')) => {
                // 同一任务的提交由控制器串行执行，每次只修改包含当前片的一个字节。
                let (byte, mask) = location(&raw, unit.range.start)?;
                let mut blob = tx.blob_open("main", "task_resume", "progress", id.1, false)?;
                let mut current = [0];
                blob.read_at_exact(&mut current, byte)?;
                blob.write_at(&[current[0] | mask], byte)?;
                blob.close()?;
            }
            Some(_) => {
                let mut units: Vec<Unit> = read_units(&tx, id, None)?.collect::<Result<_, _>>()?;
                insert(&mut units, unit)?;
                save(&tx, id, &encode(&units)?)?;
            }
            None => save(&tx, id, &encode_progress(&tx, id, vec![unit])?)?,
        }
        tx.commit()?;
        Ok(())
    }

    #[cfg(test)]
    pub fn units(&self, id: TaskId) -> Result<Vec<Unit>, Error> {
        self.restored_units(id, None)?.collect()
    }

    pub(crate) fn restored_units(
        &self,
        id: TaskId,
        layout: Option<(u64, Arc<Torrent>)>,
    ) -> Result<RestoredUnits, Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        read_units(&self.conn, id, layout)
    }

    pub(super) fn remove_progress(
        tx: &Transaction<'_>,
        id: TaskId,
        starts: &[u64],
    ) -> Result<(), Error> {
        if starts.is_empty() {
            return Ok(());
        }
        let Some(mut raw) = saved(tx, id)? else {
            return Ok(());
        };
        if matches!(raw.first(), Some(b'B' | b'E')) {
            for &start in starts {
                let (byte, mask) = location(&raw, start)?;
                *raw.get_mut(byte).ok_or(Error::InvalidStore)? &= !mask;
            }
        } else {
            let mut units: Vec<Unit> = decode(raw)?;
            let removed: std::collections::HashSet<_> = starts.iter().copied().collect();
            units.retain(|u| !removed.contains(&u.range.start));
            raw = encode(&units)?;
        }
        save(tx, id, &raw)
    }

    pub(crate) fn save_http(&self, id: TaskId, layout: &HttpLayout) -> Result<(), Error> {
        if id.0 != self.namespace {
            return Err(Error::Missing);
        }
        save(&self.conn, id, &encode(layout)?)
    }

    pub(crate) fn load_http(&self, id: TaskId, length: u64) -> Result<Option<HttpLayout>, Error> {
        let Some(raw) = saved(&self.conn, id)? else {
            return Ok(None);
        };
        let mut layout: HttpLayout = if raw.first() == Some(&b'[') {
            // 旧库仅记录连续前缀，将它作为一个固定片恢复。
            let units: Vec<Unit> = decode(raw)?;
            let Some(first) = units.first() else {
                return Ok(None);
            };
            let mut layout = HttpLayout::new(length, 1, first.evidence.clone());
            for u in units {
                if u.range.start != layout.pieces[0].next
                    || u.range.is_empty()
                    || u.range.end >= length
                    || u.evidence != layout.evidence
                {
                    break;
                }
                layout.pieces[0].next = u.range.end;
            }
            layout
        } else {
            decode(raw)?
        };
        layout.restore(length)?;
        Ok(Some(layout))
    }
}

fn read_units(
    conn: &Connection,
    id: TaskId,
    layout: Option<(u64, Arc<Torrent>)>,
) -> Result<RestoredUnits, Error> {
    let Some(raw) = saved(conn, id)? else {
        return Ok(Box::new(std::iter::empty()));
    };
    if raw.first() == Some(&b'{') {
        let layout: HttpLayout = decode(raw)?;
        let units: Vec<_> = layout.units().collect();
        return Ok(Box::new(units.into_iter().map(Ok)));
    }
    if raw.first() == Some(&b'[') {
        let units: Vec<Unit> = decode(raw)?;
        return Ok(Box::new(units.into_iter().map(Ok)));
    }
    if raw.len() < HEADER {
        return Err(Error::InvalidStore);
    }
    let (length, meta) = if let Some((length, meta)) = layout {
        (length, Some(meta))
    } else {
        (state(conn, id)?.size, None)
    };
    let pieces = Pieces::load(conn, id, raw[0], meta)?.ok_or(Error::InvalidStore)?;
    let size = pieces.size();
    let count = length.div_ceil(u64::from(size));
    if raw[1..HEADER] != size.to_be_bytes() || (raw.len() - HEADER) as u64 != count.div_ceil(8) {
        return Err(Error::InvalidStore);
    }
    Ok(Box::new(indices(raw.into_iter().skip(HEADER)).map(
        move |index| {
            if index as u64 >= count {
                return Err(Error::InvalidStore);
            }
            pieces.unit(index, length)
        },
    )))
}

/// 旧记录中的本地摘要不再参与协议校验。只转换已提交的任务，不恢复命令。
pub(super) fn migrate(tx: &Transaction<'_>) -> Result<(), Error> {
    let mut tasks =
        tx.prepare("SELECT state FROM tasks WHERE id IN (SELECT DISTINCT task FROM units)")?;
    let mut rows = tasks.query([])?;
    let mut proofs = tx.prepare("SELECT start,proof FROM units WHERE task=?1 ORDER BY start")?;
    while let Some(row) = rows.next()? {
        let task: TaskState = decode(row.get(0)?)?;
        let mut loaded = Vec::new();
        let mut data = proofs.query([task.id.1])?;
        while let Some(row) = data.next()? {
            let unit: Unit = decode(row.get(1)?)?;
            if unit.range.start != u64::from_be_bytes(row.get(0)?) {
                return Err(Error::InvalidStore);
            }
            loaded.push(unit);
        }
        save(tx, task.id, &encode_progress(tx, task.id, loaded)?)?;
    }
    Ok(())
}
