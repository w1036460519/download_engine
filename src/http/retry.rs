//! 服务器要求稍后再试时，等待期间释放连接名额，暂停和删除不必等计时结束。
use super::{CancellationToken, DownloadError, HttpEngine};
use reqwest::{Response, Url, header::RETRY_AFTER};
use std::{
    ops::Range,
    time::{Duration, SystemTime},
};
use tokio::sync::OwnedSemaphorePermit;

fn retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    Some(
        SystemTime::from(date)
            .duration_since(now)
            .unwrap_or_default(),
    )
}

pub(super) fn delay(response: &Response, attempt: u32) -> Duration {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| retry_after(v, SystemTime::now()))
        .unwrap_or_else(|| Duration::from_secs(1 << attempt.min(4)))
}

pub(super) async fn wait(delay: Duration, cancel: &CancellationToken) -> Result<(), DownloadError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DownloadError::Cancelled),
        _ = tokio::time::sleep(delay) => Ok(()),
    }
}

impl HttpEngine {
    /// 探测和整文件 GET 只重试临时状态码。分片另有自己的计数器，不能叠加两层重试。
    pub(super) async fn request_headers(
        &self,
        url: Url,
        range: Option<Range<u64>>,
        cancel: &CancellationToken,
    ) -> Result<(Response, OwnedSemaphorePermit), DownloadError> {
        let mut attempt = 0;
        loop {
            let permit = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                permit = self.requests.clone().acquire_owned() => permit.expect("引擎信号量未关闭"),
            };
            let response = self.send(url.clone(), range.clone(), None, cancel).await?;
            let status = response.status();
            if !DownloadError::HttpStatus(status).retryable() {
                return Ok((response, permit));
            }
            if attempt == self.retries {
                return Err(DownloadError::HttpStatus(status));
            }
            let delay = delay(&response, attempt);
            drop(response);
            drop(permit);
            attempt += 1;
            tracing::warn!(
                operation = "http_header_retry", task = %crate::logging::task_tag(url.as_str()),
                probe = range.is_some(), status = status.as_u16(), retry = attempt, limit = self.retries,
                wait_ms = delay.as_millis(), "服务器暂时不可用，等待后重新请求"
            );
            wait(delay, cancel).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancellation_interrupts_server_delay() {
        let cancel = CancellationToken::new();
        let delay = wait(Duration::from_secs(3600), &cancel);
        tokio::pin!(delay);
        tokio::select! {
            biased;
            _ = &mut delay => panic!("等待提前结束"),
            _ = tokio::task::yield_now() => cancel.cancel(),
        }
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), delay).await,
            Ok(Err(DownloadError::Cancelled))
        ));
    }

    #[test]
    fn automatic_retry_and_resume_have_different_rules() {
        for code in [401, 403, 404, 429, 500, 501, 502, 503, 504] {
            let error = DownloadError::HttpStatus(reqwest::StatusCode::from_u16(code).unwrap());
            assert_eq!(
                error.retryable(),
                matches!(code, 429 | 500 | 502 | 503 | 504)
            );
            assert!(error.can_keep_ranges());
        }
        let disk = DownloadError::Disk(std::io::ErrorKind::StorageFull.into());
        assert!(!disk.can_keep_ranges() && !disk.retryable());
        assert_eq!(disk.failure_kind(), "disk_full");
    }

    #[test]
    fn delay_accepts_seconds_and_http_date() {
        let now = SystemTime::UNIX_EPOCH;
        assert_eq!(retry_after("12", now), Some(Duration::from_secs(12)));
        assert_eq!(
            retry_after("Thu, 01 Jan 1970 00:00:08 GMT", now),
            Some(Duration::from_secs(8))
        );
        assert_eq!(retry_after("bad", now), None);
    }
}
