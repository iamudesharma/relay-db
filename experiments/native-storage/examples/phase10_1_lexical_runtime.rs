//! Rebuild the authenticated SciFact collection using the fixed runtime budget.
use anyhow::{Result, ensure};
use relay_core::{
    Database, ModelMutation, Options, Tenant, WritePriority,
    retrieval::{SearchRequest, SearchResult},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    time::Instant,
};

#[derive(Deserialize)]
struct Record {
    #[serde(rename = "_id")]
    id: String,
    #[serde(default)]
    title: String,
    text: String,
}

fn lines(file: &Path) -> Result<impl Iterator<Item = std::io::Result<String>>> {
    Ok(BufReader::new(File::open(file)?).lines())
}

async fn search(tenant: &Tenant<'_>, req: Value) -> Result<SearchResult> {
    Ok(tenant
        .search(
            "scifact".into(),
            serde_json::from_value::<SearchRequest>(req)?,
        )
        .await?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        args.len() == 3 && matches!(&*args[1], "sqlite" | "native"),
        "sqlite|native SCIFACT_DIR"
    );
    let root = Path::new(&args[2]);
    let temporary = tempfile::tempdir()?;
    let mut options = Options::new(temporary.path().join("db"));
    options.native_storage = args[1] == "native";
    let db = Database::open(options).await?;
    let (_, key) = db.provision_tenant("scifact".into()).await?;
    let tenant = db.authenticate(&key).await?;

    let plan = json!({"op":"define_search_index","value":{"source":"documents","model":"scifact","model_version":"1","metric":"cosine","dimensions":384,"max_records":5300,"max_index_bytes":96<<20}});
    tenant
        .model_transact(
            "scifact".into(),
            vec![serde_json::from_value::<ModelMutation>(plan)?],
            Some("schema".into()),
        )
        .await?;
    let start = Instant::now();
    let mut batch = Vec::new();
    let mut documents = 0;
    let mut total_bytes = 0;
    for line in lines(&root.join("corpus.jsonl"))? {
        let row: Record = serde_json::from_str(&line?)?;
        documents += 1;
        let body = format!("{} {}", row.title, row.text);
        total_bytes += body.len();
        let mutation = json!({"op":"document","value":{"op":"upsert","collection":"scifact","document":{"id":row.id,"body":{"text":body}}}});
        batch.push(serde_json::from_value::<ModelMutation>(mutation)?);
        if batch.len() == 32 {
            tenant
                .model_transact_with_priority(
                    "scifact".into(),
                    std::mem::take(&mut batch),
                    Some(format!("batch-{documents}")),
                    WritePriority::Bulk,
                )
                .await?;
        }
    }
    if !batch.is_empty() {
        tenant
            .model_transact_with_priority(
                "scifact".into(),
                batch,
                Some(format!("batch-{documents}")),
                WritePriority::Bulk,
            )
            .await?;
    }
    println!(
        "{}",
        json!({"stage":"ingest","backend":args[1],"documents":documents,"bytes":total_bytes,"ns":start.elapsed().as_nanos()})
    );
    let started = Instant::now();
    let SearchResult::Index { state } =
        search(&tenant, json!({"op":"rebuild","timeout_ms":60_000})).await?
    else {
        anyhow::bail!("missing rebuild status");
    };
    ensure!(
        state.ready && state.records == documents,
        "incomplete in-budget build"
    );
    println!(
        "{}",
        json!({"stage":"build","ready":state.ready,"documents":documents,"retained":state.retained_bytes,"budget":state.definition.max_index_bytes,"ns":started.elapsed().as_nanos()})
    );
    let start = Instant::now();
    search(&tenant, json!({"op":"verify"})).await?;
    println!(
        "{}",
        json!({"stage":"verify","ns":start.elapsed().as_nanos()})
    );
    let mut holdout = BTreeSet::new();
    for line in lines(&root.join("qrels/test.tsv"))?.skip(1) {
        holdout.insert(line?.split('\t').next().unwrap().to_owned());
    }
    for line in lines(&root.join("queries.jsonl"))? {
        let row: Record = serde_json::from_str(&line?)?;
        if !holdout.contains(&row.id) {
            continue;
        }
        let start = Instant::now();
        let SearchResult::Matches {hits,plan, ..}=search(&tenant,json!({"op":"query","query":{"valid_at":0,"text":{"text":row.text,"mode":"terms"},"limit":10,"rank_window":10}})).await? else {
            anyhow::bail!("wrong search response");
        };
        println!(
            "{}",
            json!({"stage":"query","qid":row.id,"top":hits.iter().map(|hit| &hit.id).collect::<Vec<_>>(),"plan":plan,"elapsed_ns":start.elapsed().as_nanos()})
        );
    }
    db.close().await?;
    Ok(())
}
