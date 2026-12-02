//! Narrow embedded graph/vector workloads, including storage I/O and durable transactions.
use relay_core::*;
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

const COLLECTION: &str = "research";
fn fact() -> Fact {
    Fact {
        valid_from: 0,
        valid_until: None,
        evidence: "fixture/source".into(),
        inferred: false,
    }
}
fn node(i: usize) -> Node {
    Node {
        id: format!("n{i}"),
        properties: json!({"label":i}),
        fact: fact(),
    }
}
fn edge(i: usize) -> Edge {
    let from = if i < 64 { 0 } else { i - 63 };
    Edge {
        id: format!("e{i}"),
        from: format!("n{from}"),
        to: format!("n{}", i + 1),
        relationship: "related".into(),
        fact: fact(),
    }
}
fn vector(i: usize, d: usize) -> Embedding {
    let values = (0..d)
        .map(|j| (((i * 31 + j * 7) % 257) as f32 - 128.) / 128.)
        .collect();
    Embedding {
        id: format!("v{i}"),
        values,
        metadata: BTreeMap::from([("class".into(), format!("{}", i % 4))]),
    }
}
struct Samples {
    name: &'static str,
    latencies: Vec<Duration>,
    units: usize,
}
impl Samples {
    fn start(name: &'static str) -> Self {
        Self {
            name,
            latencies: vec![],
            units: 0,
        }
    }
    fn add(&mut self, start: Instant, count: usize) {
        self.latencies.push(start.elapsed());
        self.units += count;
    }
    fn report(mut self) {
        self.latencies.sort_unstable();
        let n = self.latencies.len();
        let total: Duration = self.latencies.iter().sum();
        let p = |q: usize| self.latencies[(n * q).div_ceil(100) - 1].as_secs_f64() * 1e6;
        println!(
            "{}",
            json!({"case":self.name,"samples":n,"units":self.units,"elapsed_ms":total.as_secs_f64()*1000.,"units_per_s":self.units as f64/total.as_secs_f64(),"p50_us":p(50),"p95_us":p(95),"p99_us":p(99)})
        );
    }
}
fn stored(path: &Path) -> std::io::Result<(u64, u64)> {
    let mut bytes = (0, 0);
    for entry in path.read_dir()? {
        let e = entry?;
        let p = e.path();
        if p.is_dir() {
            let (data, wal) = stored(&p)?;
            bytes.0 += data;
            bytes.1 += wal;
        } else if e.file_name() == "data.native" {
            bytes.0 += e.metadata()?.len();
        } else if e.file_name().to_string_lossy().starts_with("data.native")
            && e.file_name().to_string_lossy().ends_with("wal")
        {
            bytes.1 += e.metadata()?.len();
        }
    }
    Ok(bytes)
}
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = Options::new(dir.path());
    opts.native_storage = true;
    let db = Database::open(opts).await?;
    let (_, key) = db.provision_tenant("model-fixture".into()).await?;
    let t = db.authenticate(&key).await?;
    const N: usize = 128;
    let mut logical = 0usize;
    for begin in (0..=N).step_by(16) {
        let mut ops = vec![];
        for i in begin..(begin + 16).min(N + 1) {
            let n = node(i);
            logical += serde_json::to_vec(&n)?.len();
            ops.push(ModelMutation::CreateNode(n));
        }
        t.model_transact(COLLECTION.into(), ops, None).await?;
    }
    let mut samples = Samples::start("atomic_edge_insert");
    for i in 0..N {
        let e = edge(i);
        logical += serde_json::to_vec(&e)?.len();
        let start = Instant::now();
        t.model_transact(COLLECTION.into(), vec![ModelMutation::CreateEdge(e)], None)
            .await?;
        samples.add(start, 1);
    }
    samples.report();
    let mut samples = Samples::start("random_node_lookup");
    for i in 0..N {
        let start = Instant::now();
        assert!(
            t.graph_node(COLLECTION.into(), format!("n{}", (i * 67) % N))
                .await?
                .is_some()
        );
        samples.add(start, 1);
    }
    samples.report();
    for (case, id, hops, direction) in [
        ("outgoing_high_degree", "n0", 1, Direction::Outgoing),
        ("outgoing_low_degree", "n17", 1, Direction::Outgoing),
        ("incoming_low_degree", "n80", 1, Direction::Incoming),
        ("high_degree_two_hops", "n0", 2, Direction::Outgoing),
    ] {
        let mut samples = Samples::start(case);
        for _ in 0..32 {
            let start = Instant::now();
            let result = t
                .traverse(
                    COLLECTION.into(),
                    Traversal {
                        start: id.into(),
                        relationship: Some("related".into()),
                        at: 0,
                        hops,
                        direction,
                        max_edges: 100,
                        max_examined: 256,
                    },
                )
                .await?;
            assert!(!result.is_empty());
            samples.add(start, result.len());
        }
        samples.report();
    }
    let mut samples = Samples::start("temporal_edge_update");
    for i in 0..32 {
        let mut e = edge(i);
        e.fact.valid_until = Some(100);
        let start = Instant::now();
        t.model_transact(COLLECTION.into(), vec![ModelMutation::UpdateEdge(e)], None)
            .await?;
        samples.add(start, 1);
    }
    samples.report();
    let mut samples = Samples::start("batch_vector_insert");
    let dims = [384, 768, 1536, 3072];
    for begin in (0..N).step_by(4) {
        let mut ops = vec![];
        for i in begin..begin + 4 {
            let v = vector(i, dims[(i / 16) % 4]);
            logical += v.values.len() * 4 + v.id.len() + serde_json::to_vec(&v.metadata)?.len();
            ops.push(ModelMutation::UpsertVector(v));
        }
        let start = Instant::now();
        t.model_transact(COLLECTION.into(), ops, None).await?;
        samples.add(start, 4);
    }
    samples.report();
    let mut samples = Samples::start("random_vector_lookup");
    for i in 0..N {
        let start = Instant::now();
        assert!(
            t.embedding(COLLECTION.into(), format!("v{}", (i * 67) % N))
                .await?
                .is_some()
        );
        samples.add(start, 1);
    }
    samples.report();
    let mut samples = Samples::start("exact_filtered_scalar_top_k");
    for i in 0..64 {
        let v = vector(i, dims[(i / 16) % 4]);
        let start = Instant::now();
        let hits = t
            .nearest(COLLECTION.into(), v.values, Distance::Cosine, v.metadata, 5)
            .await?;
        assert!(!hits.is_empty());
        samples.add(start, 1);
    }
    samples.report();
    let (data, wal) = stored(dir.path())?;
    println!(
        "{}",
        json!({"case":"populated_footprint","shard_data_bytes":data,"shard_wal_bytes":wal,"logical_model_payload_bytes":logical,"shard_bytes_per_logical_byte":(data+wal)as f64/logical as f64,"nodes":N+1,"edges":N,"vectors":N,"metric":"scalar cosine","dimensions":dims})
    );
    let mut samples = Samples::start("large_vector_replace");
    for i in 48..64 {
        let mut v = vector(i, 3072);
        v.values.reverse();
        let start = Instant::now();
        t.model_transact(
            COLLECTION.into(),
            vec![ModelMutation::UpsertVector(v)],
            None,
        )
        .await?;
        samples.add(start, 1);
    }
    samples.report();
    let mut samples = Samples::start("concurrent_search_and_write");
    for i in 48..80 {
        let v = vector(i, 3072);
        let start = Instant::now();
        let (search, write) = tokio::join!(
            t.nearest(
                COLLECTION.into(),
                v.values.clone(),
                Distance::Dot,
                BTreeMap::new(),
                5
            ),
            t.model_transact(
                COLLECTION.into(),
                vec![ModelMutation::UpsertVector(v)],
                None
            )
        );
        assert_eq!(search?.len(), 5);
        write?;
        samples.add(start, 2);
    }
    samples.report();
    let mut samples = Samples::start("vector_delete");
    for i in 0..32 {
        let start = Instant::now();
        t.model_transact(
            COLLECTION.into(),
            vec![ModelMutation::DeleteVector(format!("v{i}"))],
            None,
        )
        .await?;
        samples.add(start, 1);
    }
    samples.report();
    db.close().await
}
