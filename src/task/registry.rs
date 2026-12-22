//! 协议任务的共享状态只跟随实际使用者存活。注册表本身不延长选片表、排队状态的寿命。
use crate::TaskId;
use std::{
    collections::HashMap,
    hash::Hash,
    ops::Deref,
    sync::{Arc, Mutex, Weak},
};

/// 批量移除后分级收缩任务索引。小表保留少量空槽，避免任务反复启停时来回分配。
pub(crate) fn trim<K: Eq + Hash, V>(map: &mut HashMap<K, V>) {
    if map.capacity() > 32 && map.len() < map.capacity() / 4 {
        map.shrink_to_fit();
    }
}

type Entries<T> = HashMap<TaskId, Weak<Registered<T>>>;

pub(crate) struct TaskRegistry<T>(Arc<Mutex<Entries<T>>>);

impl<T> Default for TaskRegistry<T> {
    fn default() -> Self {
        Self(Default::default())
    }
}

impl<T> Clone for TaskRegistry<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> TaskRegistry<T> {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    pub(crate) fn get(&self, id: TaskId) -> Option<Arc<Registered<T>>> {
        self.0.lock().unwrap().get(&id)?.upgrade()
    }

    pub(crate) fn get_or_insert_with(
        &self,
        id: TaskId,
        create: impl FnOnce() -> T,
    ) -> Arc<Registered<T>> {
        if let Some(active) = self.get(id) {
            return active;
        }
        // 大种子的选片表在锁外构建。若并发恢复已抢先注册，先解锁再丢弃未使用的状态。
        let value = create();
        let mut entries = self.0.lock().unwrap();
        if let Some(active) = entries.get(&id).and_then(Weak::upgrade) {
            return active;
        }
        let active = Arc::new(Registered {
            registry: self.clone(),
            id,
            value,
        });
        entries.insert(id, Arc::downgrade(&active));
        active
    }
}

pub(crate) struct Registered<T> {
    registry: TaskRegistry<T>,
    id: TaskId,
    value: T,
}

impl<T> Deref for Registered<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> Drop for Registered<T> {
    fn drop(&mut self) {
        let mut entries = self.registry.0.lock().unwrap();
        // 强引用归零后到取得锁之前，同一任务可能已经绑定新状态。只允许删除原实例。
        if entries
            .get(&self.id)
            .is_some_and(|old| std::ptr::eq(old.as_ptr(), self))
        {
            entries.remove(&self.id);
            trim(&mut entries);
        }
    }
}

#[cfg(test)]
mod tests;
