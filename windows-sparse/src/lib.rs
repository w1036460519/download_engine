//! 将 Windows 的同步文件控制调用限制在平台边界。内核本身禁止 unsafe。
#![cfg(windows)]

use std::{fs::File, io, os::windows::io::AsRawHandle, ptr};
use windows_sys::Win32::System::{IO::DeviceIoControl, Ioctl::FSCTL_SET_SPARSE};

/// 在新建的文件句柄上直接请求稀疏模式。卷不支持或权限不足时保留原句柄。
pub fn enable(file: &File) -> io::Result<()> {
    let mut returned = 0;
    // SAFETY: 句柄由 file 持有，调用期间有效。FSCTL_SET_SPARSE 接受空输入表示启用，
    // 无输出缓冲区。提供有效的返回字节数指针，空 OVERLAPPED 使用同步调用。
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            ptr::null(),
            0,
            ptr::null_mut(),
            0,
            &mut returned,
            ptr::null_mut(),
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
