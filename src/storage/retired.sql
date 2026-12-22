-- 已切换布局的旧整片文件独立于任务和操作回执。移除原任务或裁剪回执不能丢失删除凭据。
CREATE TABLE IF NOT EXISTS retired_parts (
    id INTEGER PRIMARY KEY CHECK(id > 0),
    task INTEGER NOT NULL CHECK(task > 0),
    path TEXT NOT NULL UNIQUE,
    identity BLOB NOT NULL UNIQUE,
    stamp BLOB NOT NULL
) STRICT;

-- 一旦重新认领路径或同一文件的硬链接，就在同一个事务中撤销删除授权。
-- 仅在启动时查询仍然存活的归属无法保护曾被认领、随后移除并保留的文件。
CREATE TRIGGER IF NOT EXISTS claim_single AFTER INSERT ON files
BEGIN
    DELETE FROM retired_parts WHERE path=NEW.path OR identity=NEW.identity;
END;
CREATE TRIGGER IF NOT EXISTS move_single AFTER UPDATE OF path,identity ON files
BEGIN
    DELETE FROM retired_parts WHERE path=NEW.path OR identity=NEW.identity;
END;
CREATE TRIGGER IF NOT EXISTS claim_layout AFTER INSERT ON layout_claims
BEGIN
    DELETE FROM retired_parts WHERE path=NEW.path OR identity=NEW.identity;
END;
CREATE TRIGGER IF NOT EXISTS move_layout AFTER UPDATE OF path,identity ON layout_claims
BEGIN
    DELETE FROM retired_parts WHERE path=NEW.path OR identity=NEW.identity;
END;
