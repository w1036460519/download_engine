-- 与任务绑定的限速随任务移除。版本保留最后一次成功设置的操作序号，独立于回执历史。
CREATE TABLE body_limits (
    scope BLOB PRIMARY KEY,
    task INTEGER REFERENCES tasks(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL CHECK (revision > 0),
    setting BLOB NOT NULL
) STRICT;
CREATE INDEX body_limits_task ON body_limits(task) WHERE task IS NOT NULL;
