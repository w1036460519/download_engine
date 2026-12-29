//! BEP 6。授权仅在当前连接有效，不能代替对端的资源位图。
pub(super) const BIT: u8 = 0x04;
const LIMIT: usize = 30;

#[derive(Default)]
pub(super) struct FastExtension {
    allowed: Vec<u32>,
}

pub(super) enum Scope<'a> {
    All,
    Allowed(&'a [u32]),
}

impl FastExtension {
    pub fn allow(&mut self, index: u32) -> bool {
        if self.allowed.len() >= LIMIT || self.permits(index) {
            return false;
        }
        self.allowed.push(index);
        true
    }
    pub fn first(&self) -> Option<u32> {
        self.allowed.first().copied()
    }
    pub fn permits(&self, index: u32) -> bool {
        self.allowed.contains(&index)
    }
    pub fn reject(&mut self, index: u32) {
        self.allowed.retain(|&i| i != index);
    }
    pub fn validate(&mut self, count: usize) {
        self.allowed.retain(|&i| (i as usize) < count);
    }
    pub fn scope(&self) -> Option<Scope<'_>> {
        (!self.allowed.is_empty()).then_some(Scope::Allowed(&self.allowed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grants_are_bounded_unique_and_filtered_after_metadata() {
        let mut f = FastExtension::default();
        for i in 0..30 {
            assert!(f.allow(i));
            assert!(!f.allow(i));
        }
        assert!(!f.allow(30));
        f.validate(3);
        assert_eq!(f.allowed, [0, 1, 2]);
        f.reject(1);
        assert!(!f.permits(1));
        assert!(f.allow(1));
        assert!(!FastExtension::default().permits(1));
    }
}
