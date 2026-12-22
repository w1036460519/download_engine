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

-- 受理期间归操作，提交时将同一条记录转给任务。来源可能含私有参数，不进入回执历史。
CREATE TABLE task_inputs (
    task INTEGER UNIQUE REFERENCES tasks(id) ON DELETE CASCADE,
    operation INTEGER UNIQUE REFERENCES operations(id) ON DELETE CASCADE,
    input BLOB NOT NULL CHECK(length(input) BETWEEN 1 AND 4194304),
    initial_policy BLOB CHECK(task IS NULL OR initial_policy IS NULL),
    CHECK((task IS NULL) <> (operation IS NULL))
) STRICT;

-- 单文件任务独占已规范化的输出路径。
CREATE TABLE files (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    path TEXT NOT NULL UNIQUE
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

-- 跨文件单元按任务逻辑偏移保存，授权来自独立的文件清单。
CREATE TABLE units (
    task INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    start BLOB NOT NULL CHECK(length(start)=8),
    proof BLOB NOT NULL,
    PRIMARY KEY(task,start)
) STRICT;

-- 单文件沿用 files，多文件布局按绝对路径登记输出及整片文件。
CREATE TABLE layout_claims (
    task INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    path TEXT PRIMARY KEY
) STRICT;
CREATE INDEX claims_by_task ON layout_claims(task);

-- 建档先保存独占创建的空文件清单。提交任务及操作回执的事务同时释放临时记录。
CREATE TABLE staged_layouts (
    operation INTEGER PRIMARY KEY REFERENCES operations(id) ON DELETE CASCADE,
    manifest BLOB NOT NULL
) STRICT;

-- 哈希集只包含按顺序拼接的二进制 MD4。版本由表结构确定，与文件实例同时删除。
CREATE TABLE ed2k_sets (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    hashes BLOB NOT NULL CHECK(length(hashes) BETWEEN 32 AND 1048560 AND length(hashes) % 16 = 0)
) STRICT;

-- 与任务绑定的限速随任务移除。版本保留最后一次成功设置的操作序号，独立于回执历史。
CREATE TABLE body_limits (
    scope BLOB PRIMARY KEY,
    task INTEGER REFERENCES tasks(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL CHECK (revision > 0),
    setting BLOB NOT NULL
) STRICT;
CREATE INDEX body_limits_task ON body_limits(task) WHERE task IS NOT NULL;

-- 管理层的 Tracker 快照随任务生命周期清理，独立于共享的 BT 元数据。
CREATE TABLE tracker_resume (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    snapshot BLOB NOT NULL
) STRICT;

-- 一个内容只有一份交换数据，混合种子的两套完整哈希指向同一行。
CREATE TABLE bt_metadata (
    id INTEGER PRIMARY KEY,
    committed INTEGER NOT NULL DEFAULT 0 CHECK(committed IN (0,1)),
    v1 BLOB UNIQUE CHECK(v1 IS NULL OR length(v1)=20),
    v2 BLOB UNIQUE CHECK(v2 IS NULL OR length(v2)=32),
    exchange BLOB NOT NULL CHECK(length(exchange) BETWEEN 1 AND 16777216),
    CHECK(v1 IS NOT NULL OR v2 IS NOT NULL)
) STRICT;

-- 待办只属于尚未完成的操作。重启恢复操作时不再需要原始文件。
CREATE TABLE staged_bt_inputs (
    operation INTEGER PRIMARY KEY REFERENCES operations(id) ON DELETE CASCADE,
    request TEXT NOT NULL UNIQUE,
    metadata INTEGER NOT NULL REFERENCES bt_metadata(id),
    trackers BLOB NOT NULL
) STRICT;

CREATE TABLE bt_inputs (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    request TEXT NOT NULL UNIQUE,
    metadata INTEGER NOT NULL REFERENCES bt_metadata(id),
    trackers BLOB NOT NULL
) STRICT;

CREATE TABLE bt_directories (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    root TEXT NOT NULL UNIQUE,
    paths BLOB NOT NULL
) STRICT;
