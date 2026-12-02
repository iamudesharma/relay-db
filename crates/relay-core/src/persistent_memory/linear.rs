//! Optional derived Linear Int8 file for broad current-memory recall.
use super::index::{COVERAGE, Coverage, model_bucket};
use super::*;
use crate::derived_vector_files::linear::{LinearBuilder, LinearFile, WORK_BYTES};
use crate::request_deadline::RequestDeadline;
use crate::storage::DocumentSnapshot;
use std::time::Instant;

const GENERATION: &str = "candidate-file-generation-v1";
const BUILD_BYTES: usize = WORK_BYTES + (256 << 10);

pub(super) fn full_source_access(tenant: &Tenant<'_>, authority: MemoryAuthority) -> bool {
    authority.knowledge && authority.voice && tenant.authorized_collection().is_none()
}

struct Control {
    live: Arc<AtomicBool>,
    expires: Option<u64>,
    request: Option<RequestDeadline>,
}

impl Control {
    fn new(tenant: &Tenant<'_>) -> Self {
        Self {
            live: tenant.live.clone(),
            expires: tenant.credential_expires_at(),
            request: RequestDeadline::current(),
        }
    }

    fn check(&self) -> Result<()> {
        crate::credentials::check_live(&self.live, self.expires)?;
        if let Some(request) = &self.request {
            request.check()?;
        }
        Ok(())
    }
}

struct BuildCancellation(Arc<AtomicBool>);

impl Drop for BuildCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) struct Query {
    root: PathBuf,
    tenant: String,
    slot: [u8; 32],
    generation: String,
    control: Control,
    disk_headroom: Option<Arc<crate::disk_headroom::Headroom>>,
    #[cfg(feature = "native-multimodel")]
    registry: Arc<crate::retrieval::Registry>,
    #[cfg(all(feature = "native-storage", not(feature = "native-multimodel")))]
    native_budget: Option<Arc<relay_storage_native::MemoryBudget>>,
}

impl Query {
    pub(super) fn new(store: &Store<'_, '_>) -> Self {
        let scope = &store.tenant.scope;
        let slot = store::hash(
            "memory-candidate-file",
            &[
                &scope.tenant,
                &scope.partition,
                &store.owner,
                store.collection,
            ],
        );
        Self {
            root: store.tenant.db.root.clone(),
            tenant: scope.tenant.clone(),
            slot: hex::decode(slot)
                .expect("hexadecimal SHA-256")
                .try_into()
                .expect("32-byte SHA-256"),
            generation: store.namespace(GENERATION),
            control: Control::new(store.tenant),
            disk_headroom: store.tenant.db.disk_headroom.clone(),
            #[cfg(feature = "native-multimodel")]
            registry: store.tenant.db.retrieval.clone(),
            #[cfg(all(feature = "native-storage", not(feature = "native-multimodel")))]
            native_budget: store.tenant.db.native_budget.clone(),
        }
    }

    fn stamp(&self, view: &dyn DocumentSnapshot) -> Result<[u8; 32]> {
        // Storage versions are assigned in the same shard transaction as the
        // projection changes. Restored roots start without any derived files.
        let revision = view
            .get(&self.generation, "index")?
            .map_or(0, |row| row.version);
        Ok(Sha256::digest(revision.to_le_bytes()).into())
    }

    fn model(model: &str, version: &str, dimensions: usize) -> [u8; 32] {
        Sha256::digest(model_bucket(model, version, dimensions)).into()
    }

    fn open(
        &self,
        stamp: [u8; 32],
        model: [u8; 32],
        dimensions: usize,
    ) -> Result<Option<LinearFile>> {
        LinearFile::open(
            &self.root,
            &self.tenant,
            self.slot,
            model,
            stamp,
            dimensions,
        )
    }

    fn accounted(
        &self,
        #[allow(unused_variables)] bytes: usize,
        work: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        #[cfg(feature = "native-multimodel")]
        let _charge = self.registry.reserve(bytes)?;
        #[cfg(all(feature = "native-storage", not(feature = "native-multimodel")))]
        let _charge = self
            .native_budget
            .as_ref()
            .map(|budget| budget.reserve_class(MemoryClass::IndexWork, bytes))
            .transpose()
            .map_err(|_| Error::Overloaded)?;
        work()
    }

    pub(super) fn candidates(
        &self,
        view: &dyn DocumentSnapshot,
        embedding: &MemoryEmbedding,
        deadline: Instant,
        limit: usize,
        mut diagnostic: Option<&mut MemoryDiscoveryDiagnostics>,
    ) -> Result<Option<Vec<String>>> {
        let dimensions = embedding.values.len();
        let model = Self::model(&embedding.model, &embedding.version, dimensions);
        let stamp = self.stamp(view)?;
        let now = Instant::now();
        let stop = now + deadline.saturating_duration_since(now) * 3 / 4;
        let mut selected = None;
        let mut status = "unavailable";
        let mut stages = crate::derived_vector_files::frame::ScanStages::default();
        let result = self.accounted(WORK_BYTES, || {
            let Some(mut file) = self.open(stamp, model, dimensions)? else {
                return Ok(());
            };
            if !file.fits(stop) {
                status = "forecast";
                return Ok(());
            }
            let result = file.candidates(
                &embedding.values,
                crate::agent_retention::now_ms()?,
                limit,
                stop,
                || self.control.check(),
                diagnostic.is_some().then_some(&mut stages),
            )?;
            status = "ready";
            if let Some(report) = diagnostic.as_deref_mut() {
                report.disk_rows_scored = result.rows;
                report.disk_bytes_read = result.bytes;
                report.disk_scan_ms = result.elapsed.as_secs_f64() * 1000.0;
            }
            selected = Some(result.ids.into_iter().map(|row| row.id).collect());
            Ok(())
        });
        match result {
            Ok(()) => {}
            Err(Error::GraphOverload(crate::GraphOverloadReason::Deadline)) => {
                status = "scan_deadline"
            }
            Err(Error::Overloaded) => status = "reservation",
            Err(Error::Layout(_) | Error::Io(_) | Error::Json(_)) => status = "invalid",
            Err(error) => return Err(error),
        }
        if let Some(report) = diagnostic {
            report.disk_index = Some(status);
            report.disk_frame_bytes = stages.logical_bytes;
            report.disk_read_ms = stages.read.as_secs_f64() * 1000.0;
            report.disk_integrity_ms = stages.integrity.as_secs_f64() * 1000.0;
            report.disk_candidate_work_ms = stages.candidates.as_secs_f64() * 1000.0;
        }
        Ok(selected)
    }

    fn build(
        &self,
        view: &dyn DocumentSnapshot,
        model: &EmbeddingModel,
        coverage: &str,
        postings: &str,
        check: impl Fn() -> Result<()>,
    ) -> Result<(usize, [u8; 32])> {
        check()?;
        let ready = view
            .get(coverage, "index")?
            .map(|row| serde_json::from_value::<Coverage>(row.document.body))
            .transpose()?
            .is_some_and(|state| state.has_scalar_projection());
        if !ready {
            return Err(Error::ResyncRequired);
        }
        let stamp = self.stamp(view)?;
        let dimensions = model.dimensions;
        let model = Self::model(&model.model, &model.version, dimensions);
        let mut count = 0;
        self.accounted(BUILD_BYTES, || {
            let reuse = self.open(stamp, model, dimensions).and_then(|file| {
                let Some(mut file) = file else {
                    return Ok(false);
                };
                file.verify(&check)?;
                Ok(true)
            });
            match reuse {
                Ok(true) => return Ok(()),
                Ok(false) | Err(Error::Layout(_) | Error::Io(_) | Error::Json(_)) => {}
                Err(error) => return Err(error),
            }
            let _space = self
                .disk_headroom
                .as_ref()
                .map(|space| space.derived(crate::derived_vector_files::linear::MAX_BYTES))
                .transpose()?;
            let mut builder = LinearBuilder::begin(
                &self.root,
                &self.tenant,
                self.slot,
                model,
                stamp,
                dimensions,
                &check,
            )?;
            let mut after = String::new();
            let mut code = vec![0; dimensions + 4];
            loop {
                check()?;
                let rows = view.list(postings, &after, crate::storage::MAX_PAGE_ROWS)?;
                let length = rows.len();
                for row in rows {
                    let id = row.document.id;
                    let raw = row
                        .document
                        .body
                        .get("code")
                        .and_then(Value::as_str)
                        .ok_or(Error::ResyncRequired)?;
                    hex::decode_to_slice(raw, &mut code).map_err(|_| Error::ResyncRequired)?;
                    builder.push(&id, row.version, None, None, &code)?;
                    after = id;
                    count += 1;
                }
                if length < crate::storage::MAX_PAGE_ROWS as usize {
                    break;
                }
            }
            builder.finish(check)
        })
        .map_err(crate::disk_headroom::storage_full)?;
        Ok((count, stamp))
    }
}

impl Store<'_, '_> {
    pub(super) fn linear_generation(&self) -> Mutation {
        Mutation::Upsert {
            collection: self.namespace(GENERATION),
            document: Document {
                id: "index".to_owned(),
                body: serde_json::json!({}),
            },
        }
    }

    pub(super) async fn reindex_linear(
        &self,
        model: EmbeddingModel,
    ) -> Result<PersistentMemoryResult> {
        if !full_source_access(self.tenant, self.authority) {
            return Err(Error::Forbidden);
        }
        validate_name(&model.model)?;
        validate_name(&model.version)?;
        if !(1..=512).contains(&model.dimensions) {
            return Err(Error::Invalid(
                "invalid persistent memory embedding dimensions",
            ));
        }
        let deadline = Instant::now() + EMBEDDING_REINDEX_TIMEOUT;
        let cancel = BuildCancellation(Arc::new(AtomicBool::new(false)));
        let cancelled = cancel.0.clone();
        let permit = self
            .tenant
            .db
            .search_permit(SearchWork::Maintenance, PermitWork::MemoryReindex)?;
        let access = Query::new(self);
        let scope = self.tenant.scope.clone();
        let coverage = self.namespace(COVERAGE);
        let postings = self.namespace(&model_bucket(
            &model.model,
            &model.version,
            model.dimensions,
        ));
        let lease = self.tenant.lease().await?;
        let job = crate::worker::spawn_timed_reader(permit.span(), async move {
            #[cfg(feature = "native-multimodel")]
            let worker = &lease.index_reader;
            #[cfg(not(feature = "native-multimodel"))]
            let worker = lease.reader();
            worker
                .call(move |reader| {
                    let _permit = permit;
                    let check = || {
                        if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                            return Err(Error::DeadlineExceeded);
                        }
                        access.control.check()
                    };
                    let mut built = None;
                    reader.memory_snapshot(
                        &scope,
                        Box::new(|view| {
                            built = Some(access.build(view, &model, &coverage, &postings, check)?);
                            Ok((Vec::new(), true))
                        }),
                    )?;
                    let (indexed, stamp) = built.expect("snapshot executes its callback");
                    reader.memory_snapshot(
                        &scope,
                        Box::new(|view| {
                            check()?;
                            if access.stamp(view)? != stamp {
                                return Err(Error::ResyncRequired);
                            }
                            Ok((Vec::new(), true))
                        }),
                    )?;
                    Ok(PersistentMemoryResult::Reindexed {
                        indexed,
                        next_after: None,
                        complete: true,
                    })
                })
                .await
        });
        tokio::time::timeout_at(deadline.into(), job)
            .await
            .map_err(|_| Error::DeadlineExceeded)?
            .map_err(|_| Error::WorkerStopped)?
    }
}
