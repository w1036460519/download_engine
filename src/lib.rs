//! 轻取下载核心。各下载协议由独立引擎实现。

pub mod http;

mod api;
mod config;
mod error;
mod ffi;
mod listener;
mod logging;
mod manager;
mod service;
mod storage;
mod task;
mod torrent;
mod transfer;
