-- 内核配置保留 kernel/ 前缀，宿主配置使用 app/。任务限速随任务级联删除。
CREATE TABLE config (
    key TEXT PRIMARY KEY,
    value BLOB NOT NULL,
    task INTEGER REFERENCES tasks(id) ON DELETE CASCADE,
    revision INTEGER CHECK (revision >= 0)
) STRICT;
CREATE INDEX config_task ON config(task) WHERE task IS NOT NULL;

-- 输入参数只属于首次成功创建的任务。私有 Tracker 与目录授权不随元数据共享。
CREATE TABLE tasks (
    id INTEGER PRIMARY KEY CHECK (id > 0),
    state BLOB NOT NULL,
    input BLOB CHECK(length(input) BETWEEN 1 AND 4194304),
    request TEXT UNIQUE,
    info_hash BLOB UNIQUE CHECK(info_hash IS NULL OR length(info_hash) IN (20,32)),
    metadata_id INTEGER REFERENCES task_metadata(id),
    trackers BLOB,
    root TEXT UNIQUE,
    paths BLOB,
    CHECK ((root IS NULL) = (paths IS NULL)),
    CHECK ((request IS NULL) = (trackers IS NULL)),
    CHECK (request IS NULL OR metadata_id IS NOT NULL)
) STRICT;

-- 真实文件按原始顺序从零编号，跳过填充。未分配路径时为 NULL，旧版整片文件保留 -1。
-- 逻辑偏移和大小使用大端 u64，未知长度的 HTTP 流在确定长度前不填大小。
CREATE TABLE task_files (
    task INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL CHECK (file_index >= -1),
    path TEXT UNIQUE,
    offset BLOB NOT NULL CHECK (length(offset) = 8),
    size BLOB CHECK (length(size) = 8),
    selected INTEGER NOT NULL CHECK (selected IN (0,1)),
    PRIMARY KEY (task, file_index),
    CHECK (selected = 0 OR path IS NOT NULL)
) STRICT;

-- BT 元数据供相同内容共用。ED2K 哈希集直接归任务，任务删除时一并清理。
CREATE TABLE task_metadata (
    id INTEGER PRIMARY KEY,
    task INTEGER UNIQUE REFERENCES tasks(id) ON DELETE CASCADE,
    fingerprint TEXT UNIQUE,
    info_hash BLOB UNIQUE CHECK(info_hash IS NULL OR length(info_hash) IN (20,32)),
    exchange BLOB CHECK(length(exchange) BETWEEN 1 AND 16777216),
    hashes BLOB CHECK(length(hashes) BETWEEN 32 AND 1048560 AND length(hashes) % 16 = 0),
    CHECK ((task IS NULL AND hashes IS NULL AND fingerprint IS NOT NULL AND exchange IS NOT NULL
            AND info_hash IS NOT NULL)
        OR (task IS NOT NULL AND hashes IS NOT NULL AND fingerprint IS NULL
            AND info_hash IS NULL AND exchange IS NULL))
) STRICT;

-- 三类数据各自更新，避免高频进度刷新重写其他协议状态。
CREATE TABLE task_resume (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    snapshot BLOB,
    progress BLOB,
    metrics BLOB
) STRICT;
