#![cfg(feature = "native-storage")]

use relay_core::*;
#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn write(id: &str, value: Value) -> Mutation {
    Mutation::Upsert {
        collection: "docs".into(),
        document: Document {
            id: id.into(),
            body: json!({"n":value,"group":"A"}),
        },
    }
}
fn definition(name: &str, unique: bool) -> IndexDefinition {
    IndexDefinition {
        name: name.into(),
        fields: vec![
            IndexField {
                field: "group".into(),
                kind: IndexKind::Text,
            },
            IndexField {
                field: "n".into(),
                kind: IndexKind::Signed,
            },
        ],
        unique,
    }
}
async fn all(tenant: &Tenant<'_>, name: &str) -> Vec<String> {
    let mut scan = tenant
        .scan_index(
            "docs".into(),
            name.into(),
            IndexPredicate::Prefix(vec![json!("A")]),
        )
        .await
        .unwrap();
    let mut rows = vec![];
    loop {
        let page = scan.next_page(7).await.unwrap();
        if page.is_empty() {
            return rows;
        }
        rows.extend(page.into_iter().map(|r| r.document.id));
    }
}

#[tokio::test]
async fn online_index_build_unique_rollback_pinned_pages_and_sqlite_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut options = Options::new(dir.path());
    options.native_storage = true;
    let db = Database::open(options.clone()).await.unwrap();
    let (_, key) = db.provision_tenant("alpha".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    #[cfg(feature = "sqlite-backend")]
    let sqlite = Connection::open_in_memory().unwrap();
    #[cfg(feature = "sqlite-backend")]
    sqlite
        .execute_batch(
            "CREATE TABLE d(id TEXT PRIMARY KEY,n INTEGER,g TEXT);CREATE INDEX ord ON d(g,n,id)",
        )
        .unwrap();
    #[cfg(not(feature = "sqlite-backend"))]
    let mut order = Vec::new();
    for i in 0..37i64 {
        let id = format!("d{i:02}");
        let n = (i * 13) % 37 - 18;
        tenant.transact(vec![write(&id, json!(n))]).await.unwrap();
        #[cfg(feature = "sqlite-backend")]
        sqlite
            .execute("INSERT INTO d VALUES(?1,?2,'A')", params![id, n])
            .unwrap();
        #[cfg(not(feature = "sqlite-backend"))]
        order.push((n, id));
    }
    tenant
        .define_index("docs".into(), definition("ordered", false), false)
        .await
        .unwrap();
    #[cfg(feature = "sqlite-backend")]
    let mut stmt = sqlite
        .prepare("SELECT id FROM d WHERE g='A' ORDER BY g,n,id")
        .unwrap();
    #[cfg(feature = "sqlite-backend")]
    let expected: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    #[cfg(not(feature = "sqlite-backend"))]
    let expected: Vec<String> = {
        order.sort_unstable();
        order.into_iter().map(|(_, id)| id).collect()
    };
    assert_eq!(all(&tenant, "ordered").await, expected);
    let mut cursor = tenant
        .scan_index(
            "docs".into(),
            "ordered".into(),
            IndexPredicate::Range {
                lower: vec![json!("A"), json!(-2)],
                upper: vec![json!("A"), json!(3)],
            },
        )
        .await
        .unwrap();
    let mut range = cursor.next_page(1).await.unwrap();
    tenant
        .transact(vec![write("later", json!(0))])
        .await
        .unwrap();
    range.extend(cursor.next_page(10).await.unwrap());
    assert_eq!(
        range
            .iter()
            .map(|r| r.document.body["n"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [-2, -1, 0, 1, 2]
    );
    drop(cursor);
    // Failed backfill releases the build fence and preserves every existing index.
    assert!(
        tenant
            .define_index("docs".into(), definition("unique", true), false)
            .await
            .is_err()
    );
    tenant
        .transact(vec![Mutation::Delete {
            collection: "docs".into(),
            id: "later".into(),
        }])
        .await
        .unwrap();
    tenant
        .define_index("docs".into(), definition("unique", true), false)
        .await
        .unwrap();
    let previous = tenant.event_head().await.unwrap();
    assert!(matches!(
        tenant
            .transact(vec![
                write("new", json!(123)),
                write("collision", json!(123))
            ])
            .await,
        Err(Error::Conflict)
    ));
    assert!(
        tenant
            .get("docs".into(), "new".into())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        tenant.event_head().await.unwrap().sequence,
        previous.sequence
    );
    tenant
        .transact(vec![
            write("new", json!(123)),
            write("new", json!(124)),
            write("other", json!(123)),
        ])
        .await
        .unwrap();
    assert!(matches!(
        tenant
            .transact(vec![write("bad", json!("wrong type"))])
            .await,
        Err(Error::Invalid(_))
    ));
    tenant
        .transact(vec![write("missing", Value::Null)])
        .await
        .unwrap();
    assert_eq!(
        tenant
            .verify_index("docs".into(), "unique".into())
            .await
            .unwrap(),
        39
    );
    tenant
        .define_index("docs".into(), definition("unique", true), true)
        .await
        .unwrap();
    let expected = all(&tenant, "unique").await;
    db.close().await.unwrap();
    let db = Database::open(options).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    assert_eq!(all(&tenant, "unique").await, expected);
    assert_eq!(
        tenant
            .verify_index("docs".into(), "ordered".into())
            .await
            .unwrap(),
        39
    );
}

#[tokio::test]
async fn index_paging_rechecks_credential() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    let db = Database::open(opts).await.unwrap();
    let (_, key) = db.provision_tenant("a".into()).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    owner
        .define_index("docs".into(), definition("n", false), false)
        .await
        .unwrap();
    let grant = db
        .issue_credential(
            "a".into(),
            "default".into(),
            Role::Reader,
            Some("docs".into()),
            300,
        )
        .await
        .unwrap();
    let reader = db.authenticate(&grant.api_key).await.unwrap();
    let mut cursor = reader
        .scan_index("docs".into(), "n".into(), IndexPredicate::Prefix(vec![]))
        .await
        .unwrap();
    assert!(matches!(
        reader.verify_index("other".into(), "n".into()).await,
        Err(Error::Forbidden)
    ));
    db.revoke_credential(grant.id).await.unwrap();
    assert!(matches!(
        cursor.next_page(10).await,
        Err(Error::Unauthorized)
    ));
}
