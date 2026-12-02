use super::*;

pub(super) async fn run(db: &Database, t: &Tenant<'_>, with_background: bool) -> Result<()> {
    quality::seed(t).await?;
    let session = t
        .open_voice_session("session".into(), "customer-service".into(), 1200)
        .await?;
    let cursor = t.event_head().await?;
    let mut fence = session.fence;
    let mut writes = Times::default();
    let mut context = Times::default();
    let mut turns = Times::default();
    let mut replay = Times::default();
    let mut checkpoint = Times::default();
    let native = db.native_memory_usage().is_some();
    let foreground = async {
        for i in 0..96 {
            let start = Instant::now();
            t.commit_voice_turn(
                fence.clone(),
                VoiceTurn {
                    transcript: format!("Turn {i}: I still need a compatible dock."),
                    generated: "I checked your product constraints.".into(),
                },
            )
            .await?;
            turns.add(start);
            let start = Instant::now();
            t.voice_action(VoiceAction::Context {
                session_id: fence.session_id.clone(),
                query_embedding: None,
                budget_bytes: 4096,
            })
            .await?;
            let result = read(
                t,
                GraphOperation::ProductContext {
                    customer: "buyer".into(),
                    candidates: GraphCandidates::Label {
                        label: "Product".into(),
                    },
                    constraints: ProductConstraints {
                        compatible_with: vec!["dock".into()],
                        require_available: true,
                        ..Default::default()
                    },
                    policy: PreferencePolicy::default(),
                    ranking: Some(semantic()),
                    voice_fence: Some(fence.clone()),
                    limit: 2,
                },
                20,
            )
            .await?;
            let GraphData::Context { products, .. } = result.data else {
                return Err(Error::Invalid("missing graph context"));
            };
            if products.is_empty() || products.iter().any(|p| p.product.node.id == "a-curved") {
                return Err(Error::Invalid("context violated negative preference"));
            }
            context.add(start);
            fence = t
                .advance_voice_turn(fence.clone(), format!("advance-{i}"))
                .await?;
        }
        Ok::<_, Error>(())
    };
    if with_background {
        let background = async {
            for i in 0..192 {
                let start = Instant::now();
                let mut preference = edge("battery-pref", "buyer", "PREFERS", "battery");
                preference.fact.valid_from = (i % 16) as i64;
                let recorded = vec![
                    ModelMutation::UpdateEdge(preference),
                    ModelMutation::Document(Mutation::Upsert {
                        collection: "documents".into(),
                        document: Document {
                            id: format!("order-{}", i % 8),
                            body: json!({"batch":i}),
                        },
                    }),
                    vector(&format!("feed-{}", i % 16), i as f32, 1.),
                ];
                commit(t, recorded, Some(format!("background-{i}"))).await?;
                writes.add(start);
                if native && i % 64 == 63 {
                    let start = Instant::now();
                    db.checkpoint_native_shard(t.shard_id()).await?;
                    checkpoint.add(start);
                }
            }
            Ok::<_, Error>(())
        };
        let watch = async {
            let mut after = cursor;
            for _ in 0..96 {
                let start = Instant::now();
                let page = t
                    .read_events(Some(after), EventFilter::default(), 8)
                    .await?;
                after = page.cursor;
                replay.add(start);
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            Ok::<_, Error>(())
        };
        tokio::try_join!(foreground, background, watch)?;
    } else {
        foreground.await?;
    }
    turns.emit("durable_conversation_turn", 96);
    context.emit("fenced_history_and_product_context", 96);
    writes.emit("concurrent_document_vector_preference_commit", 192);
    replay.emit("concurrent_event_replay", 96);
    checkpoint.emit("explicit_native_checkpoint", checkpoint.0.len());
    Ok(())
}
