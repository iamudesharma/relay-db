#![cfg(feature = "agent-declarative-execution")]

use relay_core::{Database, Error, Options, Role, Tenant, durable_jobs::JobRequest};
use serde_json::{Value, json};

const COLLECTION: &str = "project";
const TENANT: &str = "declared";

async fn request(actor: &Tenant<'_>, namespace: &str, body: Value) -> relay_core::Result<Value> {
    let request = serde_json::from_value::<JobRequest>(json!({"op":namespace,"request":body}))?;
    let response = Box::pin(actor.durable_job(COLLECTION.into(), request)).await?;
    let value = serde_json::to_value(response)?;
    Ok(if namespace == "task_checkpoint" {
        value["checkpoint"].clone()
    } else {
        value
    })
}

async fn task(actor: &Tenant<'_>, body: Value) -> relay_core::Result<Value> {
    request(actor, "task_checkpoint", body).await
}

async fn ledger(actor: &Tenant<'_>, body: Value) -> relay_core::Result<Value> {
    request(actor, "tool_execution", body).await
}

fn define(key: &str, ttl: u32, steps: Value) -> Value {
    json!({"op":"start_declared","idempotency_key":key,"context":{},"definition":{
        "version":1,"ttl_seconds":ttl,"max_context_bytes":8192,
        "max_context_tokens":2048,"max_tool_attempts":1,"max_delegations":1,"steps":steps
    }})
}

fn task_action(task: &Value, key: &str, action: Value) -> Value {
    json!({"op":"transition","id":task["id"],"expected_version":task["version"],
        "operation_key":key,"action":action})
}

fn call_action(call: &Value, key: &str, action: Value) -> Value {
    json!({"op":"transition","id":call["id"],"expected_revision":call["revision"],
        "operation_key":key,"action":action})
}

fn dispatch(task: &Value) -> Value {
    json!({"op":"request","task_id":task["id"],"task_version":task["version"],
        "call_key":"compute","operation":"safe-local","arguments":{"bounded":true},"ttl_seconds":60})
}

async fn writer(db: &Database, tenant: &str) -> (String, String) {
    let id = db
        .create_agent_identity(tenant.into(), "default".into(), None)
        .await
        .unwrap()
        .id;
    let key = db
        .issue_agent_identity_credential(
            tenant.into(),
            "default".into(),
            id.clone(),
            Role::Writer,
            Some(COLLECTION.into()),
            300,
        )
        .await
        .unwrap()
        .api_key;
    (id, key)
}

async fn setup(
    native: bool,
) -> (
    tempfile::TempDir,
    Options,
    Database,
    String,
    String,
    String,
    String,
) {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await.unwrap();
    let (_, admin_key) = db.provision_tenant(TENANT.into()).await.unwrap();
    let (id, key) = writer(&db, TENANT).await;
    let (peer_id, peer_key) = writer(&db, TENANT).await;
    let admin = db.authenticate(&admin_key).await.unwrap();
    for id in [id, peer_id.clone()] {
        ledger(
            &admin,
            json!({"op":"set_policy","agent_id":id,"operation":"safe-local",
                "approval_required":false,"max_attempts":2,"allow_retry":true,"enabled":true
            }),
        )
        .await
        .unwrap();
    }
    (root, options, db, admin_key, key, peer_id, peer_key)
}

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

#[tokio::test]
async fn committed_receipts_control_progress() {
    for native in backends() {
        Box::pin(progress(native)).await;
    }
}

async fn progress(native: bool) {
    let (_root, options, db, admin_key, key, _, peer_key) = setup(native).await;
    let owner = db.authenticate(&key).await.unwrap();
    let peer = db.authenticate(&peer_key).await.unwrap();
    let admin = db.authenticate(&admin_key).await.unwrap();
    db.provision_tenant("foreign".into()).await.unwrap();
    let (_, foreign_key) = writer(&db, "foreign").await;
    let foreign = db.authenticate(&foreign_key).await.unwrap();

    for decision in [false, true] {
        let start = define(
            if decision { "true" } else { "false" },
            120,
            json!([
                {"kind":"model","key":"compute","operation":"safe-local","skip_next_unless":"proceed"},
                {"kind":"approval","key":"approve"}
            ]),
        );
        let created = task(&owner, start.clone()).await.unwrap();
        assert_eq!(task(&owner, start.clone()).await.unwrap(), created);
        let mut changed = start;
        changed["definition"]["max_tool_attempts"] = json!(2);
        assert!(matches!(
            task(&owner, changed).await,
            Err(Error::IdempotencyConflict)
        ));
        for actor in [&peer, &foreign] {
            assert!(matches!(
                task(actor, json!({"op":"inspect","id":created["id"]})).await,
                Err(Error::NotFound)
            ));
        }
        assert!(matches!(
            task(
                &owner,
                task_action(&created, "bypass", json!({"action":"complete"}))
            )
            .await,
            Err(Error::Conflict)
        ));
        let context = |max_context_tokens| {
            owner.unified_agent_context(serde_json::from_value(json!({
                "task":{"collection":COLLECTION,"id":created["id"],"expected_version":created["version"]},
                "max_result_bytes":8192,"max_context_tokens":max_context_tokens
            })).unwrap())
        };
        assert!(matches!(
            Box::pin(context(2049)).await,
            Err(Error::GraphOverload(
                relay_core::GraphOverloadReason::ContextTokens
            ))
        ));
        assert!(Box::pin(context(2048)).await.unwrap().complete);

        let invalid_approval = task_action(
            &created,
            "invalid-approval",
            json!({
                "action":"advance_declared","evidence":{"kind":"approval"}
            }),
        );
        assert!(matches!(
            task(&admin, invalid_approval).await,
            Err(Error::Conflict)
        ));
        let mut prohibited = dispatch(&created);
        prohibited["call_key"] = json!("different");
        assert!(matches!(
            ledger(&owner, prohibited).await,
            Err(Error::Forbidden)
        ));
        let mut checkpoint_query = json!({
            "task":{"collection":COLLECTION,"id":created["id"],"expected_version":created["version"]},
            "max_result_bytes":8192,"max_context_tokens":2048,
            "checkpoint":{"op":"save","ttl_seconds":60}
        });
        let checkpoint = Box::pin(
            owner.unified_agent_context(serde_json::from_value(checkpoint_query.clone()).unwrap()),
        )
        .await
        .unwrap()
        .checkpoint
        .unwrap();
        let pending = ledger(&owner, dispatch(&created)).await.unwrap()["call"].clone();
        checkpoint_query["checkpoint"] = json!({"op":"resume","id":checkpoint.id});
        assert!(matches!(
            Box::pin(
                owner.unified_agent_context(serde_json::from_value(checkpoint_query).unwrap())
            )
            .await,
            Err(Error::ResyncRequired)
        ));
        let started = ledger(
            &owner,
            call_action(
                &pending,
                "run",
                json!({"action":"start","lease_seconds":60}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(started["execute"], true);
        let running = &started["call"];
        assert!(matches!(
            ledger(
                &owner,
                call_action(
                    running,
                    "wrong-attempt",
                    json!({
                        "action":"complete","attempt":2,"result":{"proceed":decision}
                    })
                )
            )
            .await,
            Err(Error::Conflict)
        ));

        let completed = ledger(
            &owner,
            call_action(
                running,
                "commit",
                json!({
                    "action":"complete","attempt":1,"result":{"proceed":decision}
                }),
            ),
        )
        .await
        .unwrap()["call"]
            .clone();
        let advance = |revision: Value| {
            task_action(
                &created,
                "consume",
                json!({"action":"advance_declared","evidence":{
                    "kind":"ledger","id":completed["id"],"revision":revision
                }}),
            )
        };
        assert!(matches!(
            task(&owner, advance(json!(1))).await,
            Err(Error::Conflict)
        ));
        let advanced = task(&owner, advance(completed["revision"].clone()))
            .await
            .unwrap();
        assert_eq!(
            advanced["execution"]["receipts"][0]["revision"],
            completed["revision"]
        );
        if !decision {
            assert_eq!(advanced["state"], "completed");
            assert_eq!(advanced["execution"]["receipts"][1]["kind"], "skipped");
            continue;
        }
        assert_eq!(advanced["state"], "active");
        let authorize = task_action(
            &advanced,
            "approval",
            json!({"action":"advance_declared","evidence":{"kind":"approval"}}),
        );
        assert!(matches!(
            task(&owner, authorize.clone()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            task(&peer, authorize.clone()).await,
            Err(Error::NotFound)
        ));
        db.close().await.unwrap();
        let db = Database::open(options).await.unwrap();
        let same_owner = db.authenticate(&key).await.unwrap();
        let same_admin = db.authenticate(&admin_key).await.unwrap();
        assert_eq!(
            task(&same_owner, json!({"op":"inspect","id":advanced["id"]}))
                .await
                .unwrap(),
            advanced
        );
        let terminal = task(&same_admin, authorize.clone()).await.unwrap();
        assert_eq!(terminal["state"], "completed");
        assert_eq!(task(&same_admin, authorize).await.unwrap(), terminal);
        let credential = db
            .issue_agent_identity_credential(
                TENANT.into(),
                "default".into(),
                terminal["owner_agent_id"].as_str().unwrap().into(),
                Role::Reader,
                Some(COLLECTION.into()),
                300,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&credential.api_key).await.unwrap();
        let inspect = json!({"op":"inspect","id":terminal["id"]});
        assert_eq!(task(&reader, inspect.clone()).await.unwrap(), terminal);
        db.revoke_credential(credential.id).await.unwrap();
        assert!(matches!(
            task(&reader, inspect).await,
            Err(Error::Unauthorized)
        ));
        db.close().await.unwrap();
        return;
    }
}

#[tokio::test]
async fn dispatch_and_delegation_have_one_winner() {
    for native in backends() {
        Box::pin(dispatch_race(native)).await;
    }
}

async fn dispatch_race(native: bool) {
    let (_root, _, db, _, key, peer_id, peer_key) = setup(native).await;
    let owner = db.authenticate(&key).await.unwrap();
    let peer = db.authenticate(&peer_key).await.unwrap();
    for order in 0..6 {
        let selected = task(
            &owner,
            define(
                &format!("race-{order}"),
                120,
                json!([{"kind":"tool","key":"compute","operation":"safe-local"}]),
            ),
        )
        .await
        .unwrap();
        let offer = task_action(
            &selected,
            "offer",
            json!({"action":"offer","agent_id":peer_id}),
        );
        let (offered, reserved) = if order % 2 == 0 {
            tokio::join!(task(&owner, offer), ledger(&owner, dispatch(&selected)))
        } else {
            let (reserved, offered) =
                tokio::join!(ledger(&owner, dispatch(&selected)), task(&owner, offer));
            (offered, reserved)
        };
        assert_ne!(offered.is_ok(), reserved.is_ok());
        if let Ok(offered) = offered {
            let accepted = task(
                &peer,
                task_action(&offered, "accept", json!({"action":"accept"})),
            )
            .await
            .unwrap();
            assert_eq!(accepted["execution"]["delegations"], 1);
            assert!(matches!(
                task(
                    &peer,
                    task_action(
                        &accepted,
                        "recurse",
                        json!({
                            "action":"offer","agent_id":selected["owner_agent_id"]
                        })
                    )
                )
                .await,
                Err(Error::Conflict)
            ));
            assert!(ledger(&peer, dispatch(&accepted)).await.is_ok());
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn expired_attempt_remains_reconcilable() {
    for native in backends() {
        Box::pin(retention(native)).await;
    }
}

async fn retention(native: bool) {
    let (_root, options, db, admin_key, key, _, _) = setup(native).await;
    let admin = db.authenticate(&admin_key).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    let start = |key| {
        define(
            key,
            2,
            json!([{"kind":"tool","key":"compute","operation":"safe-local"}]),
        )
    };
    let uncertain = task(&owner, start("uncertain")).await.unwrap();
    let settled = task(&owner, start("settled")).await.unwrap();
    let pending = ledger(&owner, dispatch(&uncertain)).await.unwrap()["call"].clone();
    let second = ledger(&owner, dispatch(&settled)).await.unwrap()["call"].clone();
    let running = ledger(
        &owner,
        call_action(
            &pending,
            "run",
            json!({"action":"start","lease_seconds":60}),
        ),
    )
    .await
    .unwrap()["call"]
        .clone();
    let running_second = ledger(
        &owner,
        call_action(&second, "run", json!({"action":"start","lease_seconds":60})),
    )
    .await
    .unwrap()["call"]
        .clone();
    let failed = ledger(
        &owner,
        call_action(
            &running_second,
            "fail",
            json!({
                "action":"fail","attempt":1,"code":"verified-no-effect"
            }),
        ),
    )
    .await
    .unwrap()["call"]
        .clone();
    assert!(matches!(
        ledger(
            &owner,
            call_action(&failed, "retry", json!({"action":"retry"}))
        )
        .await,
        Err(Error::Conflict)
    ));
    let cancelled = task(
        &owner,
        task_action(&uncertain, "cancel", json!({"action":"cancel"})),
    )
    .await
    .unwrap();
    assert_eq!(cancelled["state"], "cancelled");
    assert!(matches!(
        ledger(
            &owner,
            call_action(
                &running,
                "late",
                json!({
                    "action":"complete","attempt":1,"result":{}
                })
            )
        )
        .await,
        Err(Error::VersionConflict)
    ));
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let retired = json!({"op":"retire_page","limit":1});
    assert!(matches!(
        ledger(&owner, retired.clone()).await,
        Err(Error::Forbidden)
    ));
    let first = ledger(&admin, retired.clone()).await.unwrap()["retention"].clone();
    db.close().await.unwrap();
    let db = Database::open(options).await.unwrap();
    let admin = db.authenticate(&admin_key).await.unwrap();
    let owner = db.authenticate(&key).await.unwrap();
    let last = ledger(
        &admin,
        json!({"op":"retire_page","limit":1,"after":first["next_after"]}),
    )
    .await
    .unwrap();
    assert_eq!(first["scanned"], 1);
    assert_eq!(last["retention"]["scanned"], 1);
    assert_eq!(
        first["unresolved_preserved"].as_u64().unwrap()
            + last["retention"]["unresolved_preserved"].as_u64().unwrap(),
        1
    );
    assert_eq!(
        first["payloads_retired"].as_u64().unwrap()
            + last["retention"]["payloads_retired"].as_u64().unwrap(),
        1
    );
    assert_eq!(
        ledger(&admin, retired).await.unwrap()["retention"]["payloads_retired"],
        0
    );

    let observed = ledger(&admin, json!({"op":"inspect","id":pending["id"]}))
        .await
        .unwrap()["call"]
        .clone();
    assert_eq!(observed["state"], "unknown");
    assert!(observed["arguments"].is_null());
    let resolved = ledger(&admin, call_action(&observed,"reconciled",json!({
        "action":"reconcile","attempt":1,"outcome":{"state":"failed","code":"verified-no-effect"}
    }))).await.unwrap();
    assert_eq!(resolved["call"]["state"], "expired");
    assert!(matches!(
        task(
            &owner,
            task_action(
                &settled,
                "deadline",
                json!({
                    "action":"offer","agent_id":"peer"
                })
            )
        )
        .await,
        Err(Error::DeadlineExceeded)
    ));
    db.close().await.unwrap();
}
