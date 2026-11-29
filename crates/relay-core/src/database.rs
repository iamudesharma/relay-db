use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use sha2::{Digest, Sha256};

use crate::{
    Document, Error, Mutation, Result, ShardId, SqlRows, SqlValue,
    catalog::{Catalog, shard_path},
    sqlite::{SqliteReader, SqliteWriter},
    storage::{MAX_DOCUMENT_BYTES, MAX_PAGE_ROWS, ShardReader, ShardWriter},
    worker::Worker,
};

const MAX_SHARDS: u32 = 64;

#[derive(Clone, Debug)]
pub struct Options {
    pub data_dir: PathBuf,
    pub initial_shards: u32,
    pub readers_per_shard: usize,
    pub queue_capacity: usize,
}

impl Options {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            initial_shards: 1,
            readers_per_shard: 2,
            queue_capacity: 16,
        }
    }

    fn validate(&self) -> Result<()> {
        if !(1..=MAX_SHARDS).contains(&self.initial_shards)
            || !(1..=8).contains(&self.readers_per_shard)
            || !(1..=128).contains(&self.queue_capacity)
        {
            return Err(Error::Invalid(
                "expected 1–64 shards, 1–8 readers, and 1–128 queue slots",
            ));
        }
        Ok(())
    }
}

struct Shard {
    writer: Worker<Box<dyn ShardWriter>>,
    readers: Vec<Worker<Box<dyn ShardReader>>>,
    next_reader: AtomicUsize,
}

impl Shard {
    fn open(options: &Options, id: ShardId, create: bool) -> Result<Self> {
        let path = shard_path(&options.data_dir, id);
        if create {
            fs::create_dir_all(path.parent().expect("shard path has a parent"))?;
        }
        let storage: Box<dyn ShardWriter> = Box::new(SqliteWriter::open(&path, id, create)?);
        let writer = Worker::start(
            format!("relaydb-{id}-writer"),
            storage,
            options.queue_capacity,
        )?;
        let readers = (0..options.readers_per_shard)
            .map(|index| {
                let storage: Box<dyn ShardReader> = Box::new(SqliteReader::open(&path)?);
                Worker::start(format!("relaydb-{id}-reader-{index}"), storage, 2)
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            writer,
            readers,
            next_reader: AtomicUsize::new(0),
        })
    }

    fn reader(&self) -> &Worker<Box<dyn ShardReader>> {
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        (0..self.readers.len())
            .map(|offset| &self.readers[(start + offset) % self.readers.len()])
            .max_by_key(|worker| worker.capacity())
            .expect("shard has at least one reader")
    }
}

/// Trusted local owner. Share authenticated sessions with application code.
pub struct Database {
    catalog: Worker<Catalog>,
    shards: BTreeMap<ShardId, Shard>,
    // Released after the workers have closed their SQLite connections.
    _lock: File,
}

/// A capability tied to a single authenticated tenant and its assigned shard.
pub struct Tenant<'a> {
    id: String,
    shard_id: ShardId,
    shard: &'a Shard,
}

impl Database {
    pub async fn open(options: Options) -> Result<Self> {
        options.validate()?;
        tokio::task::spawn_blocking(move || Self::open_blocking(&options))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }

    fn open_blocking(options: &Options) -> Result<Self> {
        fs::create_dir_all(&options.data_dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(options.data_dir.join("runtime.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(|error| {
            if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                Error::DataDirInUse
            } else {
                Error::Io(error)
            }
        })?;

        let catalog = Catalog::open(&options.data_dir)?;
        let existing = catalog.shard_ids()?;
        if existing.len() > MAX_SHARDS as usize
            || existing.iter().copied().ne(1..=existing.len() as u32)
        {
            return Err(Error::Layout("invalid catalog shard inventory".into()));
        }

        let mut shards = BTreeMap::new();
        for id in 1..=options.initial_shards.max(existing.len() as u32) {
            let create = id as usize > existing.len();
            let shard = Shard::open(options, id, create)?;
            if create {
                catalog.publish_shard(id)?;
            }
            shards.insert(id, shard);
        }
        let catalog = Worker::start("relaydb-catalog".into(), catalog, options.queue_capacity)?;
        Ok(Self {
            catalog,
            shards,
            _lock: lock,
        })
    }

    pub fn shard_ids(&self) -> impl ExactSizeIterator<Item = ShardId> + '_ {
        self.shards.keys().copied()
    }

    /// Create a tenant and return its assigned shard and one-time API key.
    pub async fn provision_tenant(&self, tenant: String) -> Result<(ShardId, String)> {
        validate_name(&tenant)?;
        self.catalog
            .call(move |catalog| catalog.provision(&tenant))
            .await
    }

    pub async fn authenticate(&self, token: &str) -> Result<Tenant<'_>> {
        if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Unauthorized);
        }
        let hash = Sha256::digest(token.as_bytes()).into();
        let (id, shard_id) = self
            .catalog
            .call(move |catalog| catalog.authenticate(hash))
            .await?;
        let shard = self.shards.get(&shard_id).ok_or_else(|| {
            Error::Layout(format!("tenant routes to unavailable shard {shard_id}"))
        })?;
        Ok(Tenant {
            id,
            shard_id,
            shard,
        })
    }

    /// Run a bounded, read-only shard-wide SQL query as the local owner.
    pub async fn admin_query(
        &self,
        shard: ShardId,
        sql: String,
        parameters: Vec<SqlValue>,
        limit: u32,
    ) -> Result<SqlRows> {
        validate_limit(limit)?;
        if sql.is_empty() || sql.len() > 8 * 1024 || parameters.len() > 64 {
            return Err(Error::Invalid(
                "SQL must be 1–8192 bytes with at most 64 parameters",
            ));
        }
        let mut total = 0;
        for parameter in &parameters {
            total += match parameter {
                SqlValue::Text(text) => text.len(),
                SqlValue::Blob(bytes) => bytes.len(),
                SqlValue::Real(number) if !number.is_finite() => {
                    return Err(Error::Invalid("non-finite parameter"));
                }
                _ => 0,
            };
            if total > 64 * 1024 {
                return Err(Error::Invalid("SQL parameters exceed 64 KiB"));
            }
        }
        self.shards
            .get(&shard)
            .ok_or(Error::NotFound)?
            .reader()
            .call(move |reader| reader.query(&sql, &parameters, limit))
            .await
    }

    /// Drain queued work and release the data directory off the async executor.
    pub async fn close(self) -> Result<()> {
        tokio::task::spawn_blocking(move || drop(self))
            .await
            .map_err(|_| Error::WorkerStopped)
    }
}

impl Tenant<'_> {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    pub async fn get(&self, collection: String, id: String) -> Result<Option<Document>> {
        validate_name(&collection)?;
        validate_name(&id)?;
        let tenant = self.id.clone();
        self.shard
            .reader()
            .call(move |reader| reader.get(&tenant, &collection, &id))
            .await
    }

    /// Return a page in ascending document ID order. Resume after its final ID.
    pub async fn list(
        &self,
        collection: String,
        after_id: Option<String>,
        limit: u32,
    ) -> Result<Vec<Document>> {
        validate_name(&collection)?;
        validate_limit(limit)?;
        if let Some(id) = &after_id {
            validate_name(id)?;
        }
        let tenant = self.id.clone();
        self.shard
            .reader()
            .call(move |reader| {
                reader.list(&tenant, &collection, &after_id.unwrap_or_default(), limit)
            })
            .await
    }

    /// Apply a nonempty set of mutations atomically on the tenant's shard.
    pub async fn transact(&self, mutations: Vec<Mutation>) -> Result<()> {
        if mutations.is_empty() || mutations.len() > 32 {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }

        let mut total_body_bytes = 0;
        for mutation in &mutations {
            match mutation {
                Mutation::Insert {
                    collection,
                    document,
                }
                | Mutation::Update {
                    collection,
                    document,
                }
                | Mutation::Upsert {
                    collection,
                    document,
                } => {
                    validate_name(collection)?;
                    validate_name(&document.id)?;
                    if !document.body.is_object() {
                        return Err(Error::Invalid("document body must be a JSON object"));
                    }
                    let bytes = serde_json::to_vec(&document.body)?.len();
                    if bytes > MAX_DOCUMENT_BYTES {
                        return Err(Error::Invalid("document exceeds 32 KiB"));
                    }
                    total_body_bytes += bytes;
                }
                Mutation::Delete { collection, id } => {
                    validate_name(collection)?;
                    validate_name(id)?;
                }
            }
        }
        if total_body_bytes > 128 * 1024 {
            return Err(Error::Invalid("transaction document bodies exceed 128 KiB"));
        }
        let tenant = self.id.clone();
        self.shard
            .writer
            .call(move |writer| writer.transact(&tenant, &mutations))
            .await
    }
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 || name.contains('\0') {
        return Err(Error::Invalid(
            "identifiers must be 1–128 bytes without NUL",
        ));
    }
    Ok(())
}

fn validate_limit(limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE_ROWS).contains(&limit) {
        return Err(Error::Invalid("page limit must be 1–100"));
    }
    Ok(())
}
