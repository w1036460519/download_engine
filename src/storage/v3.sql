-- 哈希集只包含按顺序拼接的二进制 MD4。版本由表结构确定，与文件实例同时删除。
CREATE TABLE ed2k_sets (
    task INTEGER PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    hashes BLOB NOT NULL CHECK(length(hashes) BETWEEN 32 AND 1048560 AND length(hashes) % 16 = 0)
) STRICT;
