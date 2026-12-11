use super::*;

pub(crate) const SCAN_ROWS: usize = 16;
const MAX_TRANSITIONS: usize = 4;
const MAX_GRACE_SECONDS: u64 = 3600;

/// One bounded pass over a partition's voice session keys.
/// Resume with `next_after` or start again when it is absent.
#[derive(Debug, PartialEq, Eq)]
pub struct VoiceExpiryPage {
    pub examined: usize,
    pub expired: usize,
    pub skipped: usize,
    pub next_after: Option<String>,
}

pub(crate) struct ExpiryEntry {
    pub(crate) fence: SessionFence,
    pub(crate) expires_at: u64,
    pub(crate) lease_expires_at: u64,
}

pub(crate) struct ExpiryScan {
    candidates: Vec<SessionFence>,
    examined: usize,
    next_after: Option<String>,
}

pub(crate) fn due(expires_at: u64, lease_expires_at: u64, now: u64, grace_seconds: u64) -> bool {
    expires_at != 0 && expires_at <= now.saturating_sub(grace_seconds) && lease_expires_at <= now
}

impl ExpiryScan {
    pub(crate) fn collect(
        rows: impl Iterator<Item = Result<ExpiryEntry>>,
        now: u64,
        grace_seconds: u64,
    ) -> Result<Self> {
        let mut scan = Self {
            candidates: Vec::with_capacity(MAX_TRANSITIONS),
            examined: 0,
            next_after: None,
        };
        for row in rows.take(SCAN_ROWS) {
            let entry = row?;
            scan.examined += 1;
            let is_due = due(entry.expires_at, entry.lease_expires_at, now, grace_seconds);
            if scan.examined == SCAN_ROWS
                || (is_due && scan.candidates.len() + 1 == MAX_TRANSITIONS)
            {
                scan.next_after = Some(entry.fence.session_id.clone());
            }
            if is_due {
                scan.candidates.push(entry.fence);
            }
            if scan.next_after.is_some() {
                break;
            }
        }
        Ok(scan)
    }
}

impl Tenant<'_> {
    /// Scan at most 16 session keys and expire at most four sessions through
    /// the existing durable lifecycle operation. The cursor is scoped to the
    /// current backend and authenticated tenant partition.
    pub async fn expire_voice_sessions_page(
        &self,
        after: Option<String>,
        grace_seconds: u64,
    ) -> Result<VoiceExpiryPage> {
        self.authorize(true, Some("voice"))?;
        if let Some(after) = &after {
            validate_name(after)?;
        }
        if grace_seconds > MAX_GRACE_SECONDS {
            return Err(Error::Invalid("voice expiry grace exceeds one hour"));
        }
        let scan = self.voice_expiry_scan(after, grace_seconds).await?;
        let mut expired = 0;
        let mut skipped = 0;
        for fence in scan.candidates {
            match self.expire_voice_candidate(fence, grace_seconds).await {
                Ok(true) => expired += 1,
                Ok(false) | Err(Error::StaleFence) => skipped += 1,
                Err(error) => return Err(error),
            }
        }
        self.check_live()?;
        Ok(VoiceExpiryPage {
            examined: scan.examined,
            expired,
            skipped,
            next_after: scan.next_after,
        })
    }

    async fn voice_expiry_scan(
        &self,
        after: Option<String>,
        grace_seconds: u64,
    ) -> Result<ExpiryScan> {
        self.voice_query(SCAN_ROWS * 384, move |reader, scope| {
            reader.voice_expiry_scan(scope, &after.unwrap_or_default(), grace_seconds)
        })
        .await
    }

    async fn expire_voice_candidate(
        &self,
        fence: SessionFence,
        grace_seconds: u64,
    ) -> Result<bool> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&fence)?;
        let bytes = 1024 + fence.retained_bytes();
        #[cfg(feature = "native-storage")]
        let charge = self.reserve_native_request(bytes)?;
        let size = bytes as u32;
        let shard = self.lease().await?;
        let bulk = shard
            .bulk_bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| shard.writer.reject_byte_budget())?;
        let total = shard
            .write_bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| shard.writer.reject_byte_budget())?;
        let scope = self.scope.clone();
        let coordinator = self.db.voice.clone();
        let live = self.live.clone();
        let expiry = self.grant.expires_at;
        let disk = crate::disk_headroom::WriteGrowth::new(
            self.db.disk_headroom.as_ref(),
            self.shard_id,
            bytes,
            1,
        );
        let changed = shard
            .writer
            .call(
                scope.tenant.clone(),
                WritePriority::Bulk,
                total,
                Some(bulk),
                move |writer| {
                    #[cfg(feature = "native-storage")]
                    let _charge = charge;
                    crate::credentials::check_live(&live, expiry)?;
                    let _space = disk
                        .as_ref()
                        .map(crate::disk_headroom::WriteGrowth::reserve)
                        .transpose()?;
                    writer.voice_expire(&scope, &fence, grace_seconds, &coordinator)
                },
            )
            .await?;
        if changed {
            self.shard.changes.send_replace(());
        }
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VoiceLifecycleTransition;

    fn backends() -> impl Iterator<Item = bool> {
        [
            #[cfg(feature = "sqlite-backend")]
            false,
            #[cfg(feature = "native-storage")]
            true,
        ]
        .into_iter()
    }

    fn options(path: &Path, native: bool) -> Options {
        let mut options = Options::new(path);
        options.native_storage = native;
        #[cfg(feature = "native-storage")]
        if native {
            options.native_compact_events = true;
        }
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = crate::NativeDurability::Global;
        }
        options
    }

    async fn after_expiry(seconds: u64) {
        while crate::credentials::unix_seconds().unwrap() < seconds {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn open(writer: &Tenant<'_>, id: String, ttl: u64) -> VoiceSession {
        writer
            .open_voice_session(id, "call".into(), ttl)
            .await
            .unwrap()
    }

    #[test]
    fn wall_clock_reversal_lease_and_reconnect_grace_defer_expiry() {
        assert!(!due(100, 0, 99, 0));
        assert!(!due(100, 0, 129, 30));
        assert!(!due(100, 131, 130, 30));
        assert!(due(100, 130, 130, 30));
        assert!(!due(0, 0, 130, 30));
        assert!(!due(1, 0, 2, 30));
    }

    #[tokio::test]
    async fn bounded_pages_recover_after_restart_and_leave_other_partitions_intact() {
        for native in backends() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("selected".into()).await.unwrap();
            let (_, other) = db.provision_tenant("other".into()).await.unwrap();
            let (_, partition_key) = db
                .provision_partition("selected".into(), "branch".into(), "other-user".into())
                .await
                .unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let foreign = db.authenticate(&other).await.unwrap();
            let branch = db.authenticate(&partition_key).await.unwrap();
            for index in 0..SCAN_ROWS {
                open(&writer, format!("a{index:02}"), 120).await;
            }
            for index in 0..6 {
                open(&writer, format!("z{index:02}"), 1).await;
            }
            open(&branch, "z00".into(), 1).await;
            let foreign_session = open(&foreign, "z00".into(), 1).await;
            let reader = db
                .issue_credential(
                    writer.id().into(),
                    writer.partition_id().into(),
                    Role::Reader,
                    Some("voice".into()),
                    90,
                )
                .await
                .unwrap();
            let wrong_collection = db
                .issue_credential(
                    writer.id().into(),
                    writer.partition_id().into(),
                    Role::Writer,
                    Some("other".into()),
                    90,
                )
                .await
                .unwrap();
            assert!(matches!(
                writer.expire_voice_sessions_page(None, 3601).await,
                Err(Error::Invalid(_))
            ));
            let first_page = writer.expire_voice_sessions_page(None, 0).await.unwrap();
            assert_eq!(first_page.examined, SCAN_ROWS);
            assert_eq!(first_page.expired, 0);
            assert_eq!(first_page.next_after.as_deref(), Some("a15"));
            db.close().await.unwrap();

            after_expiry(foreign_session.expires_at).await;
            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            for prohibited in [reader.api_key, wrong_collection.api_key] {
                let tenant = db.authenticate(&prohibited).await.unwrap();
                assert!(matches!(
                    tenant.expire_voice_sessions_page(None, 0).await,
                    Err(Error::Forbidden)
                ));
            }
            let second_page = writer
                .expire_voice_sessions_page(first_page.next_after, 0)
                .await
                .unwrap();
            assert_eq!(second_page.expired, MAX_TRANSITIONS);
            let third_page = writer
                .expire_voice_sessions_page(second_page.next_after, 0)
                .await
                .unwrap();
            assert_eq!(third_page.expired, 2);
            assert!(third_page.next_after.is_none());
            let replayed_page = writer
                .expire_voice_sessions_page(Some("a15".into()), 0)
                .await
                .unwrap();
            assert_eq!(replayed_page.expired, 0);
            assert!(writer.voice_session("a00".into()).await.is_ok());
            assert_eq!(
                writer
                    .read_events(None, EventFilter::default(), 32)
                    .await
                    .unwrap()
                    .events
                    .iter()
                    .filter(|event| event.operation == "voice_session_expired")
                    .count(),
                6
            );
            for separate_key in [&other, &partition_key] {
                let separate = db.authenticate(separate_key).await.unwrap();
                assert_eq!(separate.event_head().await.unwrap().sequence, 0);
                assert_eq!(
                    separate
                        .expire_voice_sessions_page(None, 0)
                        .await
                        .unwrap()
                        .expired,
                    1
                );
            }
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn candidate_cannot_expire_reopened_session_or_duplicate_terminal_transition() {
        for native in backends() {
            let root = tempfile::tempdir().unwrap();
            let db = Database::open(options(root.path(), native)).await.unwrap();
            let (_, key) = db.provision_tenant("race".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let races_with_reopen = open(&writer, "reconnect".into(), 1).await;
            let races_with_expiry = open(&writer, "expire".into(), 1).await;
            after_expiry(races_with_expiry.expires_at).await;
            let guarded = writer.expire_voice_sessions_page(None, 60).await.unwrap();
            assert_eq!(guarded.expired, 0);
            let scan = writer.voice_expiry_scan(None, 0).await.unwrap();
            assert_eq!(scan.candidates.len(), 2);
            assert!(scan.candidates.contains(&races_with_reopen.fence));
            assert!(
                !writer
                    .expire_voice_candidate(races_with_reopen.fence.clone(), 60)
                    .await
                    .unwrap()
            );
            let reopened = open(&writer, "reconnect".into(), 120).await;
            assert_ne!(reopened.fence, races_with_reopen.fence);
            assert!(matches!(
                writer
                    .expire_voice_candidate(races_with_reopen.fence, 0)
                    .await,
                Err(Error::StaleFence)
            ));
            assert_eq!(
                writer.voice_session("reconnect".into()).await.unwrap(),
                reopened
            );

            let terminal = writer.voice_action(VoiceAction::SessionLifecycle {
                fence: races_with_expiry.fence.clone(),
                transition: VoiceLifecycleTransition::Expire,
            });
            let maintenance = writer.expire_voice_candidate(races_with_expiry.fence, 0);
            let (terminal, maintenance) = tokio::join!(terminal, maintenance);
            assert_ne!(
                matches!(terminal.unwrap(), VoiceResult::Lifecycle { changed: true }),
                maintenance.unwrap()
            );
            assert_eq!(writer.event_head().await.unwrap().sequence, 1);
            db.purge_tenant(writer.id().into()).await.unwrap();
            assert!(matches!(
                writer.expire_voice_sessions_page(None, 0).await,
                Err(Error::Unauthorized)
            ));
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn pressure_refusal_keeps_expiry_retryable() {
        for native in backends() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("pressure".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let session = open(&writer, "call".into(), 1).await;
            db.close().await.unwrap();
            after_expiry(session.expires_at).await;

            let db = Database::open(Options {
                disk_headroom_bytes: u64::MAX,
                ..options.clone()
            })
            .await
            .unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            assert!(matches!(
                writer.expire_voice_sessions_page(None, 0).await,
                Err(Error::StorageFull)
            ));
            assert_eq!(writer.event_head().await.unwrap().sequence, 0);
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            assert_eq!(
                writer
                    .expire_voice_sessions_page(None, 0)
                    .await
                    .unwrap()
                    .expired,
                1
            );
            assert_eq!(writer.event_head().await.unwrap().sequence, 1);
            db.close().await.unwrap();
        }
    }
}
