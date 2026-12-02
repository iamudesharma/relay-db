//! Embedded held-out document retrieval. See docs/fulltext/BENCHMARKS.md.
use relay_core::retrieval_text::{TextIndex, TextMode, TextQuery};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    time::Instant,
};

type Outcome<T> = Result<T, Box<dyn Error>>;
#[derive(Deserialize)]
struct Entry {
    #[serde(rename = "_id")]
    id: String,
    #[serde(default)]
    title: String,
    text: String,
}
fn lines(path: &Path) -> Outcome<impl Iterator<Item = std::io::Result<String>>> {
    Ok(BufReader::new(File::open(path)?).lines())
}
fn allocation_stats() -> serde_json::Value {
    #[cfg(target_os = "macos")]
    {
        #[repr(C)]
        #[derive(Default)]
        struct Stats {
            blocks: std::ffi::c_uint,
            bytes_in_use: usize,
            maximum_bytes: usize,
            bytes_allocated: usize,
        }
        unsafe extern "C" {
            fn malloc_zone_statistics(zone: *mut std::ffi::c_void, out: *mut Stats);
        }
        let mut stats = Stats::default();
        // NULL requests aggregate allocator-zone statistics. Stats follows the
        // Darwin SDK C layout and remains live during the call.
        unsafe { malloc_zone_statistics(std::ptr::null_mut(), &mut stats) };
        json!({"blocks":stats.blocks,"bytes_in_use":stats.bytes_in_use,"maximum_bytes":stats.maximum_bytes,"bytes_allocated":stats.bytes_allocated})
    }
    #[cfg(not(target_os = "macos"))]
    {
        serde_json::Value::Null
    }
}
fn main() -> Outcome<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("usage: phase10_fulltext relay|fts5|fts5-rank BEIR_DIRECTORY".into());
    }
    let root = Path::new(&args[2]);
    let mut judged = BTreeSet::new();
    for line in lines(&root.join("qrels/test.tsv"))?.skip(1) {
        let line = line?;
        judged.insert(
            line.split('\t')
                .next()
                .ok_or("missing query id")?
                .to_owned(),
        );
    }
    let mut queries = BTreeMap::new();
    for line in lines(&root.join("queries.jsonl"))? {
        let entry: Entry = serde_json::from_str(&line?)?;
        if judged.contains(&entry.id) {
            queries.insert(
                entry.id,
                TextQuery {
                    mode: TextMode::Terms,
                    text: entry.text,
                },
            );
        }
    }
    if queries.len() != judged.len() {
        return Err("missing judged query".into());
    }
    let relay = match args[1].as_str() {
        "relay" => true,
        "fts5" | "fts5-rank" => false,
        _ => return Err("unknown backend".into()),
    };
    let budget = std::env::var("RELAYDB_TEXT_BUDGET_MIB").map_or(Ok(512usize), |v| v.parse())?;
    let allocator_before = allocation_stats();
    let start = Instant::now();
    let mut index = TextIndex::new(budget * 1024 * 1024);
    let db = Connection::open_in_memory()?;
    if !relay {
        db.execute_batch(
            "CREATE VIRTUAL TABLE docs USING fts5(body,content='',tokenize='unicode61'); BEGIN",
        )?;
    }
    let mut documents = 0;
    let mut input_bytes = 0;
    for line in lines(&root.join("corpus.jsonl"))? {
        let row: Entry = serde_json::from_str(&line?)?;
        let body = format!("{} {}", row.title, row.text);
        if relay {
            index.upsert(&row.id, &body, &[])?;
        } else {
            db.prepare_cached("INSERT INTO docs(rowid,body) VALUES (?1,?2)")?
                .execute(rusqlite::params![row.id.parse::<i64>()?, body])?;
        }
        documents += 1;
        input_bytes += body.len();
    }
    if !relay {
        db.execute_batch("COMMIT")?;
    }
    let build_ns = start.elapsed().as_nanos();
    let started = Instant::now();
    let index_bytes = if relay {
        index.verify()?;
        index.memory_bytes()
    } else {
        db.execute("INSERT INTO docs(docs) VALUES('integrity-check')", [])?;
        db.query_row(
            "SELECT page_count*page_size FROM pragma_page_count(),pragma_page_size()",
            [],
            |r| r.get::<_, i64>(0),
        )?
        .try_into()?
    };
    let allocator_after = allocation_stats();
    let breakdown = relay.then(|| index.memory_breakdown());
    println!(
        "{}",
        json!({"stage":"build","method":args[1],"docs":documents,"input_bytes":input_bytes,"index_bytes":index_bytes,"budget_mib":budget,"memory_breakdown":breakdown,"allocator_before":allocator_before,"allocator_after":allocator_after,"elapsed_ns":build_ns,"verification_ns":started.elapsed().as_nanos(),"sqlite":rusqlite::version()})
    );
    for (id, q) in queries {
        let search_start = Instant::now();
        let ids: Vec<String> = if relay {
            index
                .search(&q, 10, |_| true, || Ok(()))?
                .into_iter()
                .map(|h| h.id)
                .collect()
        } else {
            let query = q
                .analyzed_terms()?
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(" OR ");
            db.prepare_cached(if args[1] == "fts5-rank" {
                "SELECT CAST(rowid AS TEXT) FROM docs WHERE docs MATCH ?1 ORDER BY rank LIMIT 10"
            } else {
                "SELECT CAST(rowid AS TEXT) AS id FROM docs WHERE docs MATCH ?1 ORDER BY rank,id LIMIT 10"
            })?
                .query_map([query],|r|r.get(0))?.collect::<rusqlite::Result<_>>()?
        };
        let elapsed = search_start.elapsed().as_nanos();
        println!(
            "{}",
            json!({"stage":"query","qid":id,"top":ids,"elapsed_ns":elapsed})
        );
    }
    Ok(())
}
