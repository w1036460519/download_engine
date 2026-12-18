//! 服务返回给 App 的响应模型。

use serde::Serialize;

use crate::{
    error::{TaskError, TaskResult},
    task::Task,
    transfer::TaskFileFfi,
};

#[derive(Serialize)]
pub(crate) struct ParsedTaskFfi {
    /// 添加任务时原样传回，避免重定向或再次解析导致两次操作指向不同资源。
    task_id: String,
    name: String,
    /// 字节数。磁力链接尚未拿到元数据，或 HTTP 未返回长度时为 null。
    total_size: Option<u64>,
    /// HTTP 服务器是否支持按字节范围读取，决定能否分片下载。
    supports_range: bool,
    files: Vec<TaskFileFfi>,
    /// 命中本机种子归档时返回可读路径，可直接用于添加任务。
    torrent_path: Option<std::path::PathBuf>,
}

impl ParsedTaskFfi {
    pub(crate) fn new(parsed: Task, torrent_path: Option<std::path::PathBuf>) -> Self {
        let files = parsed
            .files
            .iter()
            .map(|file| file.snapshot(&parsed.task_id))
            .collect();
        Self {
            task_id: parsed.task_id,
            name: parsed.name,
            total_size: parsed.total_size,
            supports_range: parsed.supports_range,
            files,
            torrent_path,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct ApiResponse<T> {
    /// HTTP 200 只说明请求已处理。业务结果看这里，0 成功，1 服务异常，3 参数有误，5 操作失败。
    code: u8,
    /// 供调用方展示，可能包含第三方返回的原文，不能整段写入日志。
    msg: String,
    /// 暂停、删除等操作成功时也会返回 null。
    data: Option<T>,
}

impl<T> From<TaskResult<T>> for ApiResponse<T> {
    fn from(result: TaskResult<T>) -> Self {
        match result {
            Ok(data) => Self {
                code: 0,
                msg: String::new(),
                data: Some(data),
            },
            Err(error) => Self {
                code: match error {
                    TaskError::Service(_) => 1,
                    TaskError::InvalidInput(_) => 3,
                    TaskError::NotFound | TaskError::Failed(_) => 5,
                },
                msg: error.to_string(),
                data: None,
            },
        }
    }
}

impl<T> ApiResponse<T> {
    pub fn error_code(&self) -> Option<u8> {
        (self.code != 0).then_some(self.code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_keep_the_app_contract() {
        for (error, code) in [
            (TaskError::Service("服务错误".into()), 1),
            (TaskError::InvalidInput("参数错误".into()), 3),
            (TaskError::Failed("操作失败".into()), 5),
            (TaskError::NotFound, 5),
        ] {
            let message = error.to_string();
            let response: ApiResponse<()> = Err(error).into();
            assert_eq!(
                serde_json::to_value(response).unwrap(),
                serde_json::json!({"code":code, "msg":message, "data":null})
            );
        }
    }
}
