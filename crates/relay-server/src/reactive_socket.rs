//! Explicitly gated reactive document controls on the existing WebSocket.
use relay_protocol::{Command, Message, Request};

use super::{App, Tenant};

#[cfg(feature = "reactive-shared-evaluation")]
#[path = "reactive_shared.rs"]
pub(crate) mod shared;

pub(super) fn is_control(command: &Command) -> bool {
    matches!(
        command,
        Command::ReactiveSubscribe { .. }
            | Command::ReactiveAcknowledge { .. }
            | Command::ReactiveUnsubscribe {}
    )
}

#[derive(Default)]
pub(super) struct Slot {
    #[cfg(feature = "reactive-subscriptions")]
    watch: Option<enabled::Watch>,
}

impl Slot {
    pub(super) fn active(&self) -> bool {
        #[cfg(feature = "reactive-subscriptions")]
        {
            self.watch.is_some()
        }
        #[cfg(not(feature = "reactive-subscriptions"))]
        false
    }

    pub(super) async fn control(
        &mut self,
        app: &App,
        tenant: &Tenant<'_>,
        request: Request,
    ) -> Message {
        #[cfg(feature = "reactive-subscriptions")]
        {
            enabled::control(&mut self.watch, app, tenant, request).await
        }
        #[cfg(not(feature = "reactive-subscriptions"))]
        {
            let _ = (app, tenant);
            Message::error(Some(request.request_id), "UNSUPPORTED_CAPABILITY")
        }
    }

    pub(super) async fn next(&mut self, app: &App, tenant: &Tenant<'_>) -> Option<Message> {
        #[cfg(feature = "reactive-subscriptions")]
        {
            enabled::next(&mut self.watch, app, tenant).await
        }
        #[cfg(not(feature = "reactive-subscriptions"))]
        {
            let _ = (app, tenant);
            std::future::pending().await
        }
    }
}

#[cfg(feature = "reactive-subscriptions")]
mod enabled {
    use relay_core::{
        Error, EventFilter, EventPage, Result, StreamCursor,
        document_query::DocumentQueryData,
        reactive_documents::{ReactivePredicate, ReactiveSnapshotData},
        with_request_deadline,
    };
    use relay_protocol::{VERSION, WireError, WireReactiveQuery};
    use serde_json::{Value, json};
    use std::{
        collections::{BTreeMap, BTreeSet},
        time::Duration,
    };
    use tokio::time::{Instant, sleep_until};

    use super::{App, Command, Message, Request, Tenant};
    use crate::{REQUEST_DEADLINE, operation_error, status};

    const ACK_TIMEOUT: Duration = Duration::from_secs(5);
    const PAGE_EVENTS: u32 = 32;
    type Members = BTreeMap<String, i64>;

    pub(super) struct Watch {
        id: String,
        fingerprint: String,
        cursor: StreamCursor,
        filter: EventFilter,
        predicate: Option<ReactivePredicate>,
        members: Option<Members>,
        pending_until: Option<Instant>,
    }

    // A separate audience already isolates reactive tokens. The nonce is empty
    // for legacy/invalidation checkpoints and holds versioned membership only
    // for the explicit predicate target. Hex keeps even maximum escaped IDs
    // within the existing token bound without exposing document bodies.
    fn encode_members(members: Option<&Members>) -> String {
        let Some(members) = members else {
            return String::new();
        };
        let mut bytes = vec![1];
        for (id, version) in members {
            bytes.push(id.len() as u8);
            bytes.extend_from_slice(id.as_bytes());
            bytes.extend_from_slice(&version.to_be_bytes());
        }
        hex::encode(bytes)
    }

    fn decode_members(
        text: &str,
        predicate: Option<&ReactivePredicate>,
    ) -> Result<Option<Members>> {
        if text.is_empty() {
            return Ok(None);
        }
        let predicate = predicate.ok_or(Error::Unauthorized)?;
        let bytes = hex::decode(text).map_err(|_| Error::Unauthorized)?;
        let mut bytes = bytes.strip_prefix(&[1]).ok_or(Error::Unauthorized)?;
        let mut members = BTreeMap::new();
        while let Some((&len, rest)) = bytes.split_first() {
            if members.len() >= predicate.limit() || !(1..=128).contains(&len) {
                return Err(Error::Unauthorized);
            }
            let (id, rest) = rest
                .split_at_checked(usize::from(len))
                .ok_or(Error::Unauthorized)?;
            let id = std::str::from_utf8(id).map_err(|_| Error::Unauthorized)?;
            let (version, rest) = rest.split_first_chunk::<8>().ok_or(Error::Unauthorized)?;
            let version = i64::from_be_bytes(*version);
            if version <= 0
                || id.contains('\0')
                || !predicate.covers(id)
                || members.insert(id.to_owned(), version).is_some()
            {
                return Err(Error::Unauthorized);
            }
            bytes = rest;
        }
        Ok(Some(members))
    }

    async fn register(
        app: &App,
        tenant: &Tenant<'_>,
        slot: &mut Option<Watch>,
        id: String,
        query: WireReactiveQuery,
        resume_token: Option<String>,
    ) -> Result<Value> {
        let plan = query.prepare()?;
        let fingerprint = plan.fingerprint().to_owned();
        let filter = plan.filter().clone();
        let predicate = plan.predicate();
        let (cursor, snapshot, members) = match resume_token {
            Some(token) => {
                let checkpoint =
                    app.signer
                        .verify_reactive_checkpoint(&token, tenant, &fingerprint)?;
                let members = decode_members(&checkpoint.nonce, predicate.as_ref())?;
                let cursor = checkpoint.cursor;
                // Validate retention, stream identity and collection authorization
                // before accepting the registration. The next poll re-reads it.
                tenant
                    .read_events(Some(cursor.clone()), filter.clone(), 1)
                    .await?;
                (cursor, None, members)
            }
            None => {
                let snapshot = tenant.reactive_snapshot(plan).await?;
                let members = match &snapshot.data {
                    ReactiveSnapshotData::Page { page } if predicate.is_some() && page.complete => {
                        match &page.data {
                            DocumentQueryData::Records { records } => Some(
                                records
                                    .iter()
                                    .map(|record| (record.document.id.clone(), record.version))
                                    .collect(),
                            ),
                            _ => unreachable!("reactive queries select documents"),
                        }
                    }
                    _ => None,
                };
                (snapshot.cursor.clone(), Some(snapshot), members)
            }
        };
        let (resume_token, expires_at) = app.signer.reactive_checkpoint(
            tenant,
            &fingerprint,
            cursor.clone(),
            encode_members(members.as_ref()),
        )?;
        let pending_until = snapshot.as_ref().map(|_| Instant::now() + ACK_TIMEOUT);
        let delivery = if members.is_some() {
            "predicate"
        } else if filter.record_id.is_some() {
            "key"
        } else {
            "invalidate"
        };
        *slot = Some(Watch {
            id: id.clone(),
            fingerprint,
            cursor: cursor.clone(),
            filter,
            predicate,
            members,
            pending_until,
        });
        Ok(
            json!({"subscription_id": id, "cursor": cursor, "snapshot": snapshot,
            "resume_token": resume_token, "expires_at": expires_at, "delivery": delivery}),
        )
    }

    pub(super) async fn control(
        slot: &mut Option<Watch>,
        app: &App,
        tenant: &Tenant<'_>,
        request: Request,
    ) -> Message {
        let id = request.request_id;
        if !app.admit(tenant.id()) {
            return Message::error(Some(id), "RATE_LIMITED");
        }
        let result = with_request_deadline(REQUEST_DEADLINE, async {
            match request.command {
                Command::ReactiveSubscribe {
                    query,
                    resume_token,
                } => register(app, tenant, slot, id.clone(), *query, resume_token).await,
                Command::ReactiveAcknowledge {
                    subscription_id,
                    resume_token,
                } => {
                    let watch = slot
                        .as_mut()
                        .filter(|watch| watch.id == subscription_id)
                        .ok_or(Error::NotFound)?;
                    let checkpoint = app.signer.verify_reactive_checkpoint(
                        &resume_token,
                        tenant,
                        &watch.fingerprint,
                    )?;
                    if checkpoint.cursor != watch.cursor
                        || checkpoint.nonce != encode_members(watch.members.as_ref())
                    {
                        return Err(Error::Invalid("checkpoint does not match delivered cursor"));
                    }
                    if watch
                        .pending_until
                        .is_some_and(|until| Instant::now() >= until)
                    {
                        return Err(Error::DeadlineExceeded);
                    }
                    watch.pending_until = None;
                    Ok(json!({"acknowledged": true, "cursor": checkpoint.cursor}))
                }
                Command::ReactiveUnsubscribe {} => Ok(json!({"removed": slot.take().is_some()})),
                _ => unreachable!("checked reactive control"),
            }
        })
        .await;
        match result {
            Ok(result) => Message::Response {
                version: VERSION,
                request_id: Some(id),
                result,
            },
            Err(error) => operation_error(Some(id), &error),
        }
    }

    fn invalidate(mut page: EventPage) -> (EventPage, Option<Members>) {
        for event in &mut page.events {
            event.operation = "invalidate".into();
        }
        (page, None)
    }

    async fn classify(
        watch: &Watch,
        app: &App,
        tenant: &Tenant<'_>,
        mut page: EventPage,
    ) -> Result<(EventPage, Option<Members>)> {
        // Workflow status uses the ordinary durable stream but does not
        // describe a document mutation in the authorized collection.
        page.events.retain(|event| !event.is_workflow_status());
        let Some(predicate) = &watch.predicate else {
            return Ok((page, None));
        };
        page.events
            .retain(|event| predicate.covers(&event.record_id));
        if page.events.is_empty() {
            return Ok((page, watch.members.clone()));
        }
        let Some(members) = &watch.members else {
            return Ok(invalidate(page));
        };
        let mut seen = BTreeSet::new();
        if page.has_more
            || page
                .events
                .iter()
                .any(|event| !seen.insert(event.record_id.as_str()))
        {
            return Ok(invalidate(page));
        }
        let ids = page
            .events
            .iter()
            .map(|event| event.record_id.clone())
            .collect();
        let collection = watch
            .filter
            .collection
            .as_deref()
            .expect("validated collection scope");
        #[cfg(feature = "reactive-shared-evaluation")]
        let versions = app
            .reactive_sharing
            .versions(
                &app.metrics.reactive_sharing,
                tenant,
                super::shared::ProjectionProbe {
                    collection,
                    predicate,
                    fingerprint: &watch.fingerprint,
                    cursor: page.cursor.clone(),
                    ids,
                },
            )
            .await;
        #[cfg(not(feature = "reactive-shared-evaluation"))]
        let versions = {
            let _ = app;
            tenant
                .reactive_versions(
                    collection.into(),
                    predicate.clone(),
                    page.cursor.clone(),
                    ids,
                )
                .await
        };
        let versions = match versions {
            Ok(Some(versions)) => versions,
            Ok(None) | Err(Error::Overloaded) => return Ok(invalidate(page)),
            Err(error) => return Err(error),
        };
        let mut members = members.clone();
        let changes: Vec<_> = page
            .events
            .iter()
            .zip(versions)
            .map(|(event, current)| {
                let previous = members.remove(&event.record_id);
                if let Some(version) = current {
                    members.insert(event.record_id.clone(), version);
                }
                match (previous, current) {
                    (None, Some(_)) => Some("enter"),
                    (Some(_), None) => Some("exit"),
                    (Some(previous), Some(current)) if previous != current => Some("update"),
                    _ => None,
                }
            })
            .collect();
        if members.len() > predicate.limit() {
            return Ok(invalidate(page));
        }
        let mut changes = changes.into_iter();
        page.events.retain_mut(|event| {
            let Some(delta) = changes.next().expect("one classification per event") else {
                return false;
            };
            event.operation = delta.into();
            true
        });
        Ok((page, Some(members)))
    }

    async fn wait_page(watch: &Watch, app: &App, tenant: &Tenant<'_>) -> Result<EventPage> {
        #[cfg(feature = "reactive-shared-evaluation")]
        if watch.predicate.is_some() && watch.members.is_some() {
            return app
                .reactive_sharing
                .wait_page(
                    &app.metrics.reactive_sharing,
                    tenant,
                    watch
                        .filter
                        .collection
                        .as_deref()
                        .expect("validated collection scope"),
                    watch.cursor.clone(),
                    PAGE_EVENTS,
                )
                .await;
        }
        let _ = app;
        tenant
            .wait_events(watch.cursor.clone(), watch.filter.clone(), PAGE_EVENTS)
            .await
    }

    pub(super) async fn next(
        slot: &mut Option<Watch>,
        app: &App,
        tenant: &Tenant<'_>,
    ) -> Option<Message> {
        let watch = slot.as_mut().expect("active reactive subscription");
        let code = if let Some(until) = watch.pending_until {
            sleep_until(until).await;
            "BACKPRESSURE"
        } else {
            let result = with_request_deadline(REQUEST_DEADLINE, async {
                let page = wait_page(watch, app, tenant).await?;
                classify(watch, app, tenant, page).await
            })
            .await;
            match result {
                Ok((page, _)) if page.cursor == watch.cursor => return None,
                Ok((page, members)) => match app.signer.reactive_checkpoint(
                    tenant,
                    &watch.fingerprint,
                    page.cursor.clone(),
                    encode_members(members.as_ref()),
                ) {
                    Ok((resume_token, _)) => {
                        watch.cursor = page.cursor.clone();
                        watch.members = members;
                        watch.pending_until = Some(Instant::now() + ACK_TIMEOUT);
                        return Some(Message::ReactiveChanges {
                            version: VERSION,
                            subscription_id: watch.id.clone(),
                            page,
                            resume_token,
                        });
                    }
                    Err(error) => status(&error).1,
                },
                Err(error) => status(&error).1,
            }
        };
        let subscription_id = slot.take().expect("active reactive subscription").id;
        Some(Message::SubscriptionError {
            version: VERSION,
            subscription_id,
            error: WireError {
                code: code.into(),
                reason: None,
                retry_after_ms: None,
            },
        })
    }
}
