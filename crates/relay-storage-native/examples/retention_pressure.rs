//! Controlled two-member shared-WAL experiment. Keep one shard idle after a
//! single durable write. Alternate identical fresh runs with targeted wakeups.
use relay_storage_native::{
    Config, Error, WriteBatch,
    shared_wal::{DomainConfig, RetentionReason, SharedDomain},
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

fn sample(d: &SharedDomain) -> relay_storage_native::Result<Value> {
    let page = d.retention(None, 16)?;
    let rows: Vec<_> = page.segments.iter().map(|row| {
        let blockers: Vec<_> = row.required.iter().filter_map(|(member, required)| {
            (page.checkpoint_frontiers[member] < *required).then_some(member)
        }).collect();
        json!({"segment":row.segment,"bytes":row.bytes,"reason":match row.reason {
            RetentionReason::Active=>"active",RetentionReason::AwaitingMemberCheckpoint=>"awaiting_member_checkpoint",
            RetentionReason::CoveredAwaitingReclamation=>"covered_awaiting_reclamation"},
            "required":row.required,"lagging_members":blockers})
    }).collect();
    Ok(
        json!({"first":page.first,"active":page.active,"retained_bytes":page.retained_bytes,
        "limit_bytes":page.limit_bytes,"frontiers":page.checkpoint_frontiers,"segments":rows,"has_more":page.has_more}),
    )
}

fn run(proactive: bool) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let config = DomainConfig {
        shards: 2,
        segment_bytes: 128 << 10,
        retained_bytes: 1 << 20,
        group_delay: Duration::ZERO,
        proactive_retention: proactive,
        ..Default::default()
    };
    let storage = Config {
        checkpoint_bytes: 96 << 10,
        ..Default::default()
    };
    let domain = SharedDomain::open(dir.path(), config, storage.clone())?;
    let mut cold = WriteBatch::new();
    cold.put(b"cold", b"required");
    domain.shard(2)?.commit(cold, Default::default())?;
    let mut attempts = 0u32;
    let mut refusals = 0u32;
    let mut first_refusal = None;
    let mut before_pressure = None;
    let started = Instant::now();
    for i in 0u32..600 {
        let mut batch = WriteBatch::new();
        batch.put(i.to_be_bytes(), i.to_le_bytes());
        let mut completed = false;
        for _ in 0..64 {
            attempts += 1;
            match domain.shard(1)?.commit(batch.clone(), Default::default()) {
                Ok(_) => {
                    completed = true;
                    break;
                }
                Err(Error::Overloaded) => {
                    refusals += 1;
                    if first_refusal.is_none() {
                        first_refusal = Some(sample(&domain)?);
                    }
                    assert!(domain.shard(1)?.get(&i.to_be_bytes())?.is_none());
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e.into()),
            }
        }
        if !completed {
            return Err("retry budget exhausted".into());
        }
        if before_pressure.is_none() && domain.stats().retained_bytes > 600 << 10 {
            before_pressure = Some(sample(&domain)?);
        }
    }
    let duration = started.elapsed();
    let stats = domain.stats();
    let end = sample(&domain)?;
    assert!(stats.peak_retained_bytes <= config.retained_bytes);
    drop(domain);
    let reopened = SharedDomain::open(dir.path(), config, storage)?;
    assert_eq!(
        reopened.shard(2)?.get(b"cold")?.as_deref(),
        Some(b"required".as_slice())
    );
    for i in 0u32..600 {
        assert_eq!(
            reopened.shard(1)?.get(&i.to_be_bytes())?.as_deref(),
            Some(i.to_le_bytes().as_slice())
        );
    }
    println!(
        "{}",
        json!({"proactive":proactive,"hot_writes":600,"verified_records_after_reopen":601,"attempts":attempts,"refusals":refusals,
        "elapsed_ns":duration.as_nanos(),"peak_retained_bytes":stats.peak_retained_bytes,"segment_rotations":stats.segment_rotations,
        "reclaimed_segments":stats.reclaimed_segments,"proactive_member_notifications":stats.proactive_checkpoint_notifications,
        "before_pressure":before_pressure,"first_refusal":first_refusal,"after_load":end})
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for proactive in [false, true, true, false] {
        run(proactive)?;
    }
    Ok(())
}
