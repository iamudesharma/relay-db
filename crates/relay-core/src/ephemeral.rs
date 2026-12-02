use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

#[cfg(feature = "native-storage")]
use relay_storage_native::MemoryClass;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;

use crate::{Error, Result, storage::Scope};

const MAX_ENTRIES: usize = 2048;
const MAX_PER_PARTITION: usize = 128;
const MAX_VALUE_BYTES: usize = 4096;
const MAX_WATCHED_PARTITIONS: usize = 128;
const WATCH_BUFFER: usize = 16;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EphemeralValue {
    pub value: Value,
    pub version: String,
    pub ttl_ms: u64,
}

struct EntryValue {
    #[cfg(feature = "native-storage")]
    _charge: Option<relay_storage_native::MemoryReservation>,
    payload: String,
    version: String,
    expires: Instant,
}

impl EntryValue {
    fn read(&self, now: Instant) -> Result<EphemeralValue> {
        Ok(EphemeralValue {
            value: serde_json::from_str(&self.payload)?,
            version: self.version.clone(),
            ttl_ms: self.expires.saturating_duration_since(now).as_millis() as u64,
        })
    }
}

#[derive(Clone)]
struct Update {
    key: String,
    value: Arc<EntryValue>,
}

pub struct EphemeralSubscription {
    receiver: broadcast::Receiver<Update>,
    #[cfg(feature = "native-storage")]
    _charge: Option<relay_storage_native::MemoryReservation>,
    state: Weak<Mutex<State>>,
    scope: Scope,
}

impl EphemeralSubscription {
    pub async fn recv(&mut self) -> Result<(String, EphemeralValue)> {
        loop {
            match self.receiver.recv().await {
                Ok(update) => {
                    let now = Instant::now();
                    let state = self.state.upgrade().ok_or(Error::WorkerStopped)?;
                    let state = state.lock().expect("ephemeral mutex poisoned");
                    let key = (self.scope.clone(), update.key.clone());
                    if update.value.expires > now
                        && state
                            .values
                            .get(&key)
                            .is_some_and(|entry| Arc::ptr_eq(entry, &update.value))
                    {
                        return Ok((update.key, update.value.read(now)?));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => return Err(Error::EphemeralGap),
                Err(broadcast::error::RecvError::Closed) => return Err(Error::WorkerStopped),
            }
        }
    }
}

#[derive(Default)]
struct State {
    #[cfg(feature = "native-storage")]
    budget: Option<Arc<relay_storage_native::MemoryBudget>>,
    values: HashMap<(Scope, String), Arc<EntryValue>>,
    watchers: HashMap<Scope, broadcast::Sender<Update>>,
}

#[derive(Clone, Default)]
pub(crate) struct Ephemeral(Arc<Mutex<State>>);

impl Ephemeral {
    #[cfg(feature = "native-storage")]
    pub fn with_budget(budget: Option<Arc<relay_storage_native::MemoryBudget>>) -> Self {
        Self(Arc::new(Mutex::new(State {
            budget,
            ..Default::default()
        })))
    }

    pub fn clear_tenant(&self, tenant: &str) {
        let mut state = self.0.lock().expect("ephemeral mutex poisoned");
        state.values.retain(|(scope, _), _| scope.tenant != tenant);
        state.watchers.retain(|scope, _| scope.tenant != tenant);
    }

    pub fn get(&self, scope: &Scope, key: &str) -> Result<Option<EphemeralValue>> {
        let mut state = self.0.lock().expect("ephemeral mutex poisoned");
        let entry = (scope.clone(), key.into());
        let now = Instant::now();
        match state.values.entry(entry) {
            Entry::Occupied(entry) if entry.get().expires <= now => {
                entry.remove();
                Ok(None)
            }
            Entry::Occupied(entry) => Ok(Some(entry.get().read(now)?)),
            Entry::Vacant(_) => Ok(None),
        }
    }

    pub fn put(
        &self,
        scope: &Scope,
        key: String,
        value: Value,
        ttl_ms: u64,
        expected: Option<&str>,
    ) -> Result<EphemeralValue> {
        if crate::database::encoded_size(&value)? > MAX_VALUE_BYTES {
            return Err(Error::Invalid("ephemeral value exceeds 4 KiB"));
        }
        let payload = serde_json::to_string(&value)?;
        self.update(scope, key, ttl_ms, expected, move |_| Ok(payload))
    }

    pub fn increment(
        &self,
        scope: &Scope,
        key: String,
        by: i64,
        ttl_ms: u64,
    ) -> Result<EphemeralValue> {
        self.update(scope, key, ttl_ms, None, move |previous| {
            let current = previous.map_or(Ok(0), |value| {
                value
                    .payload
                    .parse::<i64>()
                    .map_err(|_| Error::Invalid("ephemeral counter is not an integer"))
            })?;
            Ok(current
                .checked_add(by)
                .ok_or(Error::Invalid("ephemeral counter overflow"))?
                .to_string())
        })
    }

    pub fn append(
        &self,
        scope: &Scope,
        key: String,
        suffix: &str,
        ttl_ms: u64,
        expected: &str,
        offset: usize,
    ) -> Result<EphemeralValue> {
        if suffix.is_empty() || suffix.len() > MAX_VALUE_BYTES {
            return Err(Error::Invalid(
                "ephemeral append must contain 1 to 4096 bytes",
            ));
        }
        self.update(scope, key, ttl_ms, Some(expected), move |previous| {
            let mut current = previous.map_or_else(
                || Ok(String::new()),
                |entry| {
                    serde_json::from_str::<String>(&entry.payload)
                        .map_err(|_| Error::Invalid("ephemeral stream is not text"))
                },
            )?;
            if current.len() != offset {
                return Err(Error::VersionConflict);
            }
            current.push_str(suffix);
            Ok(serde_json::to_string(&current)?)
        })
    }

    fn update(
        &self,
        scope: &Scope,
        key: String,
        ttl_ms: u64,
        expected: Option<&str>,
        value: impl FnOnce(Option<&EntryValue>) -> Result<String>,
    ) -> Result<EphemeralValue> {
        if !(1..=3_600_000).contains(&ttl_ms) {
            return Err(Error::Invalid(
                "ephemeral TTL must be between 1 ms and 1 hour",
            ));
        }
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| Error::Random)?;
        let mut state = self.0.lock().expect("ephemeral mutex poisoned");
        let name = (scope.clone(), key.clone());
        let now = Instant::now();
        let prior = state.values.get(&name).filter(|entry| entry.expires > now);
        if let Some(expected) = expected
            && prior.map_or("", |entry| entry.version.as_str()) != expected
        {
            return Err(Error::VersionConflict);
        }
        let payload = value(prior.map(Arc::as_ref))?;
        if payload.len() > MAX_VALUE_BYTES {
            return Err(Error::Invalid("ephemeral value exceeds 4 KiB"));
        }
        if prior.is_none() {
            state.values.retain(|_, entry| entry.expires > now);
            if state.values.len() >= MAX_ENTRIES
                || state
                    .values
                    .keys()
                    .filter(|(owner, _)| owner == scope)
                    .count()
                    >= MAX_PER_PARTITION
            {
                return Err(Error::Overloaded);
            }
        }
        let entry = Arc::new(EntryValue {
            #[cfg(feature = "native-storage")]
            _charge: state
                .budget
                .as_ref()
                .map(|b| {
                    b.reserve_class(
                        MemoryClass::EphemeralValue,
                        payload.capacity()
                            + key.capacity()
                            + scope.tenant.len()
                            + scope.partition.len()
                            + 512,
                    )
                    .map_err(|_| Error::Overloaded)
                })
                .transpose()?,
            payload,
            version: hex::encode(random),
            expires: now + Duration::from_millis(ttl_ms),
        });
        let result = entry.read(now)?;
        state.values.insert(name, entry.clone());
        if let Some(watch) = state.watchers.get(scope) {
            let _ = watch.send(Update { key, value: entry });
        }
        Ok(result)
    }

    pub fn subscribe(&self, scope: &Scope) -> Result<EphemeralSubscription> {
        let mut state = self.0.lock().expect("ephemeral mutex poisoned");
        state
            .watchers
            .retain(|_, sender| sender.receiver_count() > 0);
        if state.watchers.len() >= MAX_WATCHED_PARTITIONS && !state.watchers.contains_key(scope) {
            return Err(Error::Overloaded);
        }
        #[cfg(feature = "native-storage")]
        let charge = state
            .budget
            .as_ref()
            .map(|b| {
                b.reserve_class(MemoryClass::Subscriber, WATCH_BUFFER * 256)
                    .map_err(|_| Error::Overloaded)
            })
            .transpose()?;
        let sender = state
            .watchers
            .entry(scope.clone())
            .or_insert_with(|| broadcast::channel(WATCH_BUFFER).0);
        Ok(EphemeralSubscription {
            receiver: sender.subscribe(),
            #[cfg(feature = "native-storage")]
            _charge: charge,
            state: Arc::downgrade(&self.0),
            scope: scope.clone(),
        })
    }
}
