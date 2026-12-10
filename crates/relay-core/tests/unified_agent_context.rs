#![cfg(feature = "unified-agent-context")]

use relay_core::{
    Database, Document, Error, Mutation, Options, Role, Tenant, VoiceTurn,
    durable_jobs::{AgentTask, JobRequest, JobResponse},
    persistent_memory::MemoryScope,
};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

const PROJECT: &str = "project";

async fn job(actor: &Tenant<'_>, request: Value) -> JobResponse {
    Box::pin(actor.durable_job(
        PROJECT.into(),
        serde_json::from_value::<JobRequest>(request).unwrap(),
    ))
    .await
    .unwrap()
}

async fn task(actor: &Tenant<'_>, request: Value) -> AgentTask {
    let JobResponse::TaskCheckpoint { checkpoint } = job(
        actor,
        json!({
            "op":"task_checkpoint", "request":request
        }),
    )
    .await
    else {
        panic!("expected checkpoint");
    };
    *checkpoint
}

async fn put(actor: &Tenant<'_>, id: &str, body: Value) -> i64 {
    actor
        .transact(vec![Mutation::Upsert {
            collection: PROJECT.into(),
            document: Document {
                id: id.into(),
                body,
            },
        }])
        .await
        .unwrap();
    actor
        .get_versioned(PROJECT.into(), id.into())
        .await
        .unwrap()
        .unwrap()
        .version
}

fn transition(task: &AgentTask, operation_key: &str, action: Value) -> Value {
    json!({"op":"transition","id":task.id,"expected_version":task.version,
        "operation_key":operation_key,"action":action})
}

async fn context(actor: &Tenant<'_>, query: Value) -> relay_core::Result<Value> {
    let result =
        Box::pin(actor.unified_agent_context(serde_json::from_value(query).unwrap())).await?;
    Ok(serde_json::to_value(result).unwrap())
}

#[tokio::test]
async fn unified_context_keeps_scope_and_exact_task_source_revisions() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        Box::pin(exercise(native)).await;
    }
}

async fn exercise(native: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path());
    options.native_storage = native;
    let db = Database::open(options).await.unwrap();
    db.provision_tenant("context".into()).await.unwrap();
    let actor_id = db
        .create_agent_identity("context".into(), "default".into(), None)
        .await
        .unwrap()
        .id;
    let peer_id = db
        .create_agent_identity("context".into(), "default".into(), None)
        .await
        .unwrap()
        .id;
    let actor_key = db
        .issue_agent_identity_credential(
            "context".into(),
            "default".into(),
            actor_id.clone(),
            Role::Writer,
            None,
            300,
        )
        .await
        .unwrap();
    let peer_key = db
        .issue_agent_identity_credential(
            "context".into(),
            "default".into(),
            peer_id.clone(),
            Role::Writer,
            None,
            300,
        )
        .await
        .unwrap();
    let wrong_key = db
        .issue_credential(
            "context".into(),
            "default".into(),
            Role::Reader,
            Some("other".into()),
            300,
        )
        .await
        .unwrap();
    let actor = db.authenticate(&actor_key.api_key).await.unwrap();
    let peer = db.authenticate(&peer_key.api_key).await.unwrap();
    let wrong = db.authenticate(&wrong_key.api_key).await.unwrap();

    let session = actor
        .open_voice_session("session".into(), "conversation".into(), 60)
        .await
        .unwrap();
    actor
        .commit_voice_turn(
            session.fence.clone(),
            VoiceTurn {
                transcript: "confirmed question".into(),
                generated: "unconfirmed assistant text".into(),
            },
        )
        .await
        .unwrap();
    actor
        .persistent_memory(
            PROJECT.into(),
            MemoryScope::Private,
            serde_json::from_value(json!({
                "op":"remember", "id":"memory", "mutation_id":"remember", "input":{
                    "category":"facts","key":"fact","text":"reviewed task intent","valid_from_ms":0,
                    "source":{"kind":"user","reference":"test source"}
                }
            }))
            .unwrap(),
        )
        .await
        .unwrap();

    let JobResponse::Workflow { workflow } = job(
        &actor,
        json!({
            "op":"workflow_enqueue","spec":{"idempotency_key":"workflow","steps":[{
                "key":"verify","task":{"kind":"verify","payload":{"fixture":true}}
            }]}
        }),
    )
    .await
    else {
        panic!("expected workflow");
    };
    let checkpoint = task(&actor, json!({
        "op":"start","idempotency_key":"task","workflow_id":workflow.id,"context":{"stage":"draft"}
    })).await;
    let outcome_version = put(&actor, "outcome", json!({"fixture":42})).await;
    let checkpoint = task(
        &actor,
        transition(
            &checkpoint,
            "save",
            json!({
                "action":"save",
                "context":{"stage":"verified","tool_result_versions":{"verify":outcome_version}},
                "tools":[{"key":"verify","outcome_id":"outcome","outcome":"completed"}]
            }),
        ),
    )
    .await;
    let checkpoint = task(
        &actor,
        transition(
            &checkpoint,
            "offer",
            json!({
                "action":"offer","agent_id":peer_id
            }),
        ),
    )
    .await;

    let expires = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 60_000;
    job(
        &peer,
        json!({"op":"agent_inbox","request":{
            "op":"send","task_id":checkpoint.id,"recipient_agent_id":actor_id,
            "idempotency_key":"result","expires_at_ms":expires,"payload":{"ready":true}
        }}),
    )
    .await;
    let doc_rev = put(&actor, "source", json!({"fixture":"source"})).await;
    let summary_version = put(
        &actor,
        "summary",
        json!({
            "text":"application-generated summary","expires_at_ms":expires,
            "sources":[{"collection":PROJECT,"id":"source","version":doc_rev}]
        }),
    )
    .await;
    let query = json!({
        "timeout_ms":1000,
        "task":{"collection":PROJECT,"id":checkpoint.id,"expected_version":checkpoint.version,
            "inbox_limit":2,"tool_results":[{"key":"verify","expected_version":outcome_version}],
            "workflow_status":true},
        "summary":{"collection":PROJECT,"id":"summary","version":summary_version},
        "voice":{"fence":session.fence,"limit":2,"budget_bytes":512},
        "retrieval":{"memory_collection":PROJECT,"sources":{"structured":true}}
    });

    let result = context(&actor, query.clone()).await.unwrap();
    assert_eq!(result["task"]["value"]["version"], checkpoint.version);
    assert_eq!(result["tool_results"]["value"][0]["body"]["fixture"], 42);
    assert_eq!(
        result["tool_results"]["value"][0]["version"],
        outcome_version
    );
    assert_eq!(
        result["inbox"]["value"][0]["message"]["payload"]["ready"],
        true
    );
    assert!(result["inbox"]["value"][0]["revision"].as_i64().unwrap() > 0);
    assert_eq!(result["summary"]["value"]["sources"][0]["version"], doc_rev);
    assert_eq!(result["workflow"]["value"]["workflow"]["id"], workflow.id);
    assert_eq!(
        result["retrieval"]["value"]["context"]["records"][0]["id"],
        "memory"
    );
    assert_eq!(result["voice"]["status"], "incomplete");
    assert_eq!(result["voice"]["value"]["turns"][0]["heard_text"], "");
    assert!(!result.to_string().contains("unconfirmed assistant text"));
    assert!(matches!(
        context(&wrong, query.clone()).await,
        Err(Error::Forbidden)
    ));

    let mut untrusted = query.clone();
    untrusted["task"]["tool_results"][0]["expected_version"] = json!(outcome_version + 1);
    assert_eq!(
        context(&actor, untrusted).await.unwrap()["tool_results"]["status"],
        "incomplete"
    );

    put(&actor, "source", json!({"fixture":"changed source"})).await;
    put(&actor, "outcome", json!({"fixture":"changed outcome"})).await;
    let changed = context(&actor, query.clone()).await.unwrap();
    assert_eq!(changed["summary"]["reason"], "stale");
    assert_eq!(changed["tool_results"]["value"], json!([]));

    task(
        &actor,
        transition(&checkpoint, "cancel", json!({"action":"cancel"})),
    )
    .await;
    let cancelled = context(&actor, query).await.unwrap();
    for source in ["task", "inbox", "tool_results", "workflow"] {
        assert_eq!(cancelled[source]["reason"], "cancelled");
        assert!(cancelled[source].get("value").is_none());
    }
    db.close().await.unwrap();
}

#[cfg(feature = "agent-context-checkpoints")]
async fn ledger(actor: &Tenant<'_>, request: Value) -> relay_core::Result<Value> {
    let job = serde_json::from_value(json!({"op":"tool_execution","request":request})).unwrap();
    Ok(serde_json::to_value(Box::pin(actor.durable_job(PROJECT.into(), job)).await?).unwrap())
}

#[cfg(feature = "agent-context-checkpoints")]
fn ledger_transition(call: &Value, key: &str, action: Value) -> Value {
    json!({"op":"transition","id":call["id"],"expected_revision":call["revision"],
        "operation_key":key,"action":action})
}

#[cfg(feature = "agent-context-checkpoints")]
async fn mutate_context_memory(
    actor: &Tenant<'_>,
    request: Value,
) -> relay_core::persistent_memory::PersistentMemoryResult {
    actor
        .persistent_memory(
            PROJECT.into(),
            MemoryScope::Private,
            serde_json::from_value(request).unwrap(),
        )
        .await
        .unwrap()
}

#[cfg(feature = "agent-context-checkpoints")]
#[tokio::test]
async fn ledger_and_context_checkpoints_enforce_attempt_identity_and_freshness() {
    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        Box::pin(exercise_durable_context(native)).await;
    }
}

#[cfg(feature = "agent-context-checkpoints")]
async fn exercise_durable_context(native: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new(root.path());
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await.unwrap();
    let (_, owner_key) = db.provision_tenant("ledger".into()).await.unwrap();
    let agent = db
        .create_agent_identity("ledger".into(), "default".into(), None)
        .await
        .unwrap();
    let issued = db
        .issue_agent_identity_credential(
            "ledger".into(),
            "default".into(),
            agent.id.clone(),
            Role::Writer,
            Some(PROJECT.into()),
            300,
        )
        .await
        .unwrap();
    let rotate = db
        .issue_agent_identity_credential(
            "ledger".into(),
            "default".into(),
            agent.id.clone(),
            Role::Reader,
            Some(PROJECT.into()),
            300,
        )
        .await
        .unwrap();
    let owner = db.authenticate(&owner_key).await.unwrap();
    let actor = db.authenticate(&issued.api_key).await.unwrap();
    let reader = db.authenticate(&rotate.api_key).await.unwrap();
    let peer_id = db
        .create_agent_identity("ledger".into(), "default".into(), None)
        .await
        .unwrap()
        .id;
    let peer_key = db
        .issue_agent_identity_credential(
            "ledger".into(),
            "default".into(),
            peer_id,
            Role::Reader,
            Some(PROJECT.into()),
            300,
        )
        .await
        .unwrap();
    let peer = db.authenticate(&peer_key.api_key).await.unwrap();
    let policy = json!({"op":"set_policy","agent_id":agent.id,"operation":"verification",
        "approval_required":true,"max_attempts":2,"allow_retry":true,"enabled":true});
    assert!(matches!(
        ledger(&actor, policy.clone()).await,
        Err(Error::Forbidden)
    ));
    ledger(&owner, policy.clone()).await.unwrap();
    let selected = task(
        &actor,
        json!({"op":"start","idempotency_key":"work","context":{}}),
    )
    .await;
    let other_task = task(
        &actor,
        json!({"op":"start","idempotency_key":"other","context":{}}),
    )
    .await;
    let request = json!({"op":"request","task_id":selected.id,"task_version":selected.version,
        "call_key":"verify","operation":"verification","arguments":{"count":1},"ttl_seconds":300});
    let mut prohibited = request.clone();
    prohibited["operation"] = json!("unexpected");
    assert!(matches!(
        ledger(&actor, prohibited).await,
        Err(Error::Forbidden)
    ));
    let before = ledger(&actor, request.clone()).await.unwrap();
    let pending = &before["call"];
    assert_eq!(pending["state"], "pending");
    assert!(matches!(
        ledger(&peer, json!({"op":"inspect","id":pending["id"]})).await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        ledger(&actor, request.clone()).await.unwrap()["call"],
        *pending
    );
    let mut changed = request;
    changed["arguments"]["count"] = json!(2);
    assert!(matches!(
        ledger(&actor, changed).await,
        Err(Error::IdempotencyConflict)
    ));
    assert!(matches!(
        ledger(
            &actor,
            ledger_transition(
                pending,
                "start-early",
                json!({"action":"start","lease_seconds":60})
            )
        )
        .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        ledger(
            &actor,
            ledger_transition(pending, "approve-self", json!({"action":"approve"}))
        )
        .await,
        Err(Error::Forbidden)
    ));
    let approved = ledger(
        &owner,
        ledger_transition(pending, "approve", json!({"action":"approve"})),
    )
    .await
    .unwrap();
    let start = ledger_transition(
        &approved["call"],
        "start-1",
        json!({"action":"start","lease_seconds":60}),
    );
    assert!(matches!(
        ledger(&reader, start.clone()).await,
        Err(Error::Forbidden)
    ));
    let (left, right) = tokio::join!(ledger(&actor, start.clone()), ledger(&actor, start));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left["execute"], right["execute"]);
    assert_eq!(left["call"], right["call"]);
    let unknown = ledger(
        &actor,
        ledger_transition(
            &left["call"],
            "unknown",
            json!({
                "action":"mark_unknown","attempt":1
            }),
        ),
    )
    .await
    .unwrap();
    assert_eq!(unknown["call"]["state"], "unknown");
    assert!(matches!(
        ledger(
            &actor,
            ledger_transition(&unknown["call"], "retry-unknown", json!({"action":"retry"}))
        )
        .await,
        Err(Error::Conflict)
    ));

    db.close().await.unwrap();
    let db = Database::open(options.clone()).await.unwrap();
    let actor = db.authenticate(&issued.api_key).await.unwrap();
    let owner = db.authenticate(&owner_key).await.unwrap();
    let recovered = ledger(&actor, json!({"op":"inspect","id":unknown["call"]["id"]}))
        .await
        .unwrap();
    assert_eq!(recovered["call"], unknown["call"]);
    let reconciled = ledger(&owner, ledger_transition(&recovered["call"], "verified-no-effect", json!({
        "action":"reconcile","attempt":1,"outcome":{"state":"failed","code":"verified-no-effect"}
    }))).await.unwrap();
    let retry = ledger(
        &actor,
        ledger_transition(&reconciled["call"], "retry", json!({"action":"retry"})),
    )
    .await
    .unwrap();
    let running = ledger(
        &actor,
        ledger_transition(
            &retry["call"],
            "start-2",
            json!({"action":"start","lease_seconds":60}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(running["call"]["attempt"], 2);
    let wrong_attempt = ledger_transition(
        &running["call"],
        "wrong-attempt",
        json!({"action":"complete","attempt":1,"result":{}}),
    );
    assert!(matches!(
        ledger(&actor, wrong_attempt).await,
        Err(Error::Conflict)
    ));
    let completed = ledger(
        &actor,
        ledger_transition(
            &running["call"],
            "commit",
            json!({
                "action":"complete","attempt":2,"result":{"verified":"fixture-blue"}
            }),
        ),
    )
    .await
    .unwrap();
    assert!(completed["call"]["result_id"].is_string());

    let pin = json!({"id":completed["call"]["id"],"revision":completed["call"]["revision"]});
    let foreign_task = context(&actor, json!({"task":{
        "collection":PROJECT,"id":other_task.id,"expected_version":other_task.version,"ledger_tools":[pin.clone()]
    }})).await.unwrap();
    assert_eq!(foreign_task["tool_ledger"]["status"], "incomplete");
    assert_eq!(foreign_task["tool_ledger"]["value"], json!([]));

    let seed = |text: &str| {
        json!({"category":"facts","key":"fact","text":text,"valid_from_ms":0,
        "source":{"kind":"user","reference":"fixture"}})
    };
    let remembered = mutate_context_memory(&actor, json!({"op":"remember","id":"memory","mutation_id":"remember","input":seed("original witness")})).await;
    let relay_core::persistent_memory::PersistentMemoryResult::Applied {
        version: original, ..
    } = remembered
    else {
        panic!("expected retained memory");
    };
    let mut query = json!({"timeout_ms":1000,"task":{
        "collection":PROJECT,"id":selected.id,"expected_version":selected.version,"ledger_tools":[pin]
    },"retrieval":{"memory_collection":PROJECT,"sources":{"structured":true}}});
    query["checkpoint"] = json!({"op":"save","ttl_seconds":120});
    let saved = context(&actor, query.clone()).await.unwrap();
    assert_eq!(
        saved["tool_ledger"]["value"][0]["result"]["verified"],
        "fixture-blue"
    );
    assert_eq!(saved["checkpoint"]["task_version"], selected.version);
    let mut resume = query.clone();
    resume["checkpoint"] = json!({"op":"resume","id":saved["checkpoint"]["id"]});
    db.close().await.unwrap();
    let db = Database::open(options).await.unwrap();
    let owner = db.authenticate(&owner_key).await.unwrap();
    let actor = db.authenticate(&issued.api_key).await.unwrap();
    let reader = db.authenticate(&rotate.api_key).await.unwrap();
    assert!(matches!(
        context(&reader, query.clone()).await,
        Err(Error::Forbidden)
    ));
    let rehydrated = context(&reader, resume.clone()).await.unwrap();
    assert_eq!(rehydrated["checkpoint"], saved["checkpoint"]);
    let mut different_budget = resume.clone();
    different_budget["max_context_tokens"] = json!(8192);
    assert!(matches!(
        context(&reader, different_budget).await,
        Err(Error::ResyncRequired)
    ));

    let corrected = mutate_context_memory(
        &actor,
        json!({"op":"correct","id":"memory","mutation_id":"correct",
        "expected_version":original,"input":seed("corrected witness")}),
    )
    .await;
    let relay_core::persistent_memory::PersistentMemoryResult::Applied {
        version: current, ..
    } = corrected
    else {
        panic!("expected corrected memory");
    };
    assert!(matches!(
        context(&reader, resume.clone()).await,
        Err(Error::ResyncRequired)
    ));
    let refreshed = context(&actor, query).await.unwrap();
    resume["checkpoint"]["id"] = refreshed["checkpoint"]["id"].clone();
    mutate_context_memory(
        &actor,
        json!({"op":"forget","id":"memory","mutation_id":"forget","expected_version":current}),
    )
    .await;
    assert!(matches!(
        context(&reader, resume.clone()).await,
        Err(Error::ResyncRequired)
    ));

    let mut blocked_policy = policy;
    blocked_policy["enabled"] = json!(false);
    ledger(&owner, blocked_policy).await.unwrap();
    assert!(matches!(
        context(&actor, resume.clone()).await,
        Err(Error::Forbidden)
    ));
    task(
        &actor,
        transition(&selected, "cancel", json!({"action":"cancel"})),
    )
    .await;
    assert!(matches!(
        context(&actor, resume.clone()).await,
        Err(Error::ResyncRequired)
    ));
    db.revoke_credential(rotate.id.clone()).await.unwrap();
    assert!(matches!(
        context(&reader, resume).await,
        Err(Error::Unauthorized)
    ));
    db.close().await.unwrap();
}
