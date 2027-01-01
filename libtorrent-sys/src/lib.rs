//! Private C++ bridge. No pointers or C++ exceptions cross the Rust boundary.
#![cfg(feature = "link")]

unsafe extern "C" {
    fn download_lt_session_check() -> i32;
}

pub fn session_check() -> bool {
    // SAFETY: no arguments, borrowed memory, callbacks, or resources kept by C++.
    unsafe { download_lt_session_check() == 0 }
}

#[cfg(test)]
mod tests {
    #[test]
    fn session_can_be_recreated() {
        assert!(super::session_check());
        assert!(super::session_check());
    }
}
