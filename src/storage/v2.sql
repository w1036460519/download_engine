-- v1 的单文件断点原样保留。跨文件单元按任务逻辑偏移保存，授权来自独立的文件清单。
CREATE TABLE units (
    task INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    start BLOB NOT NULL CHECK(length(start)=8),
    proof BLOB NOT NULL,
    PRIMARY KEY(task,start)
) STRICT;

-- 单文件沿用 files，其他物理条目也独占路径及文件身份，防止通过硬链接重复认领。
CREATE TABLE layout_claims (
    task INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    path TEXT PRIMARY KEY,
    identity BLOB NOT NULL UNIQUE
) STRICT;
CREATE INDEX claims_by_task ON layout_claims(task);

-- 建档先保存独占创建的空文件身份。提交任务及操作回执的事务同时释放临时记录。
CREATE TABLE staged_layouts (
    operation INTEGER PRIMARY KEY REFERENCES operations(id) ON DELETE CASCADE,
    manifest BLOB NOT NULL
) STRICT;
