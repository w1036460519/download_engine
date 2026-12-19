-- application_id 和 user_version 由建库事务同时写入。自增序号在删除历史后仍不重用。
CREATE TABLE kernel (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    namespace INTEGER NOT NULL CHECK (namespace > 0),
    settings BLOB NOT NULL,
    finished INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE tasks (
    id INTEGER PRIMARY KEY CHECK (id > 0),
    state BLOB NOT NULL
) STRICT;

CREATE TABLE operations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    command BLOB NOT NULL,
    outcome BLOB,
    finished INTEGER UNIQUE,
    CHECK ((outcome IS NULL) = (finished IS NULL))
) STRICT;

-- K6 的任务只含一个已知长度文件。文件身份和路径都必须在库内唯一。
CREATE TABLE files (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    path TEXT NOT NULL UNIQUE,
    identity BLOB NOT NULL UNIQUE
) STRICT;

-- 大端固定宽度保留 u64 的完整范围，SQLite 的 BLOB 排序即为偏移顺序。
CREATE TABLE checkpoints (
    task INTEGER NOT NULL REFERENCES files(task) ON DELETE CASCADE,
    start BLOB NOT NULL CHECK(length(start) = 8),
    stop BLOB NOT NULL CHECK(length(stop) = 8 AND start < stop),
    version INTEGER NOT NULL CHECK(version = 1),
    digest BLOB NOT NULL CHECK(length(digest) = 32),
    evidence BLOB NOT NULL,
    PRIMARY KEY (task, start)
) STRICT;

-- 文件发布分为记录意图、文件系统操作和更新清单三个步骤。
-- 保留文件的删除只涉及库内状态，由 operations 中的待执行命令恢复。
CREATE TABLE pending_fs (
    task INTEGER PRIMARY KEY REFERENCES files(task) ON DELETE CASCADE,
    destination TEXT NOT NULL UNIQUE
) STRICT;
