//! 仅使用临时数据库，验证新库一次建成、重开不变且不改写其他版本。
use super::*;
use std::fs;

fn has(conn: &Connection, sql: &str) -> bool {
    conn.prepare(sql).unwrap().exists([]).unwrap()
}

#[test]
fn new_v7_database_keeps_its_namespace_and_enforces_foreign_keys_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("current.db");
    let db = Database::open(&path, 8).unwrap();
    let namespace = db.namespace;
    assert!(namespace > 0);
    assert_eq!(
        db.conn
            .query_row("PRAGMA application_id", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        APPLICATION_ID
    );
    assert_eq!(
        db.conn
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        7
    );
    assert!(!db.conn.table_exists(None, "retired_parts").unwrap());
    for table in ["files", "layout_claims"] {
        assert!(!db.conn.column_exists(None, table, "identity").unwrap());
    }
    db.conn
        .execute_batch(
            "INSERT INTO tasks VALUES(1,x'01'),(2,x'02');
         INSERT INTO files VALUES(1,'/source');
         INSERT INTO checkpoints VALUES(1,zeroblob(8),x'0000000000000001',1,zeroblob(32),x'22');
         INSERT INTO pending_fs VALUES(1,'/destination');
         INSERT INTO layout_claims VALUES(2,'/selected');
         INSERT INTO units VALUES(2,zeroblob(8),x'44');
         INSERT INTO operations(command) VALUES(x'45');
         INSERT INTO task_inputs(task,input) VALUES(1,x'71');
         INSERT INTO task_inputs(operation,input) VALUES(1,x'72');
         INSERT INTO staged_layouts VALUES(1,x'46');
         INSERT INTO ed2k_sets VALUES(1,zeroblob(32));
         INSERT INTO body_limits VALUES(x'01',1,1,x'02');
         INSERT INTO tracker_resume VALUES(2,x'01');
         INSERT INTO bt_metadata(id,committed,v1,exchange) VALUES(1,1,zeroblob(20),x'03');
         INSERT INTO bt_inputs VALUES(2,'request',1,x'04');
         INSERT INTO bt_directories VALUES(2,'/claimed-root',x'05');
         INSERT INTO staged_bt_inputs VALUES(1,'pending',1,x'06');",
        )
        .unwrap();
    drop(db);
    let db = Database::open(&path, 8).unwrap();
    assert_eq!(db.namespace, namespace);
    let conn = &db.conn;
    assert!(!has(conn, "PRAGMA foreign_key_check"));
    assert!(
        conn.execute("INSERT INTO files VALUES(3,'/unowned')", [])
            .is_err()
    );
    let tables = [
        "task_inputs",
        "files",
        "checkpoints",
        "pending_fs",
        "layout_claims",
        "units",
        "ed2k_sets",
        "body_limits",
        "tracker_resume",
        "bt_inputs",
        "bt_directories",
        "staged_layouts",
        "staged_bt_inputs",
    ];
    for table in tables {
        assert!(has(conn, &format!("SELECT 1 FROM {table}")));
    }
    conn.execute_batch("DELETE FROM tasks; DELETE FROM operations;")
        .unwrap();
    for table in tables {
        assert!(!has(conn, &format!("SELECT 1 FROM {table}")));
    }
    assert!(has(conn, "SELECT 1 FROM bt_metadata WHERE committed=1"));
}

#[test]
fn unsupported_or_foreign_store_is_rejected_without_changing_any_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    for (app, version) in (0..=8)
        .filter(|&version| version != VERSION)
        .map(|version| (APPLICATION_ID, version))
        .chain([(0, 0), (0, VERSION), (APPLICATION_ID + 1, VERSION)])
    {
        let path = root.join(format!("{app}-{version}.db"));
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "application_id", app).unwrap();
        conn.pragma_update(None, "user_version", version).unwrap();
        conn.execute_batch(
            "CREATE TABLE sentinel(data BLOB); INSERT INTO sentinel VALUES(x'1234');",
        )
        .unwrap();
        drop(conn);
        let before = fs::read(&path).unwrap();
        assert_eq!(Database::open(&path, 8).err(), Some(Error::InvalidStore));
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}
