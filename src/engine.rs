use crate::{
    Error,
    io::{self, Access, Metrics, Reader, Transport},
    planner::{self, Estimate, Path, Weights},
};
use async_trait::async_trait;
use futures::{StreamExt, stream};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{OnceCell, Semaphore},
    time::Instant,
};

pub type Facts<K, V> = BTreeMap<K, Arc<V>>;
pub enum Demand<K, A> {
    Need(BTreeSet<K>),
    Ready(A),
}

/// A provider promises that each offered path returns every advertised fact, or an explicit
/// failure. Logical assembly can request additional facts once discovery data becomes available.
#[async_trait]
pub trait Provider: Send + Sync {
    type Query: Sync;
    type Answer: Send;
    type Key: Ord + Clone + Debug + Send + Sync;
    type Value: Eq + Send + Sync;
    type Op: Ord + Clone + Debug + Send + Sync;
    fn demand(
        &self,
        q: &Self::Query,
        f: &Facts<Self::Key, Self::Value>,
    ) -> Result<Demand<Self::Key, Self::Answer>, Error>;
    fn paths(
        &self,
        q: &Self::Query,
        need: &BTreeSet<Self::Key>,
        known: &Facts<Self::Key, Self::Value>,
    ) -> Vec<Path<Self::Key, Self::Op>>;
    async fn read(
        &self,
        op: &Self::Op,
        io: &mut Reader<'_>,
    ) -> Result<Facts<Self::Key, Self::Value>, Error>;
    /// Approximate retained key and value payload size, used for cache admission.
    fn retained_bytes(&self, key: &Self::Key, value: &Self::Value) -> usize;
    fn describe(&self, op: &Self::Op) -> String;
    /// Optional stable physical response shape for learning request counts and body sizes.
    fn cost_key(&self, _: &Self::Op) -> Option<String> {
        None
    }
}
#[derive(Clone, Debug)]
pub struct Limits {
    pub concurrency: usize,
    pub cache_entries: usize,
    pub cache_payload_bytes: usize,
    pub response_bytes: usize,
    pub validator_bytes: usize,
    pub pages_per_operation: usize,
    pub min_request_spacing: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            concurrency: 8,
            cache_entries: 2048,
            cache_payload_bytes: 16 << 20,
            response_bytes: 32 << 20,
            validator_bytes: 4 << 20,
            pages_per_operation: 128,
            min_request_spacing: Duration::ZERO,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consistency {
    Observed,
    AtomicSnapshot,
}
#[derive(Clone, Debug)]
pub struct Policy {
    /// Maximum age of a retained observation when admitted to this query. Zero forces a fresh read.
    pub max_cache_age: Duration,
    pub consistency: Consistency,
    pub timeout: Duration,
    pub weights: Weights,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            max_cache_age: Duration::ZERO,
            consistency: Consistency::Observed,
            timeout: Duration::from_secs(30),
            weights: Weights::default(),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Step {
    pub operation: String,
    pub algorithm: planner::Algorithm,
    pub estimated: Estimate,
    pub stage_cost: u128,
    pub covered: usize,
    pub alternatives: usize,
    pub phase: usize,
    pub shared_inflight: bool,
    /// The preferred weighted cover needed more predicted request starts than the time window.
    pub deadline_adjusted: bool,
    pub io: Metrics,
    pub outcome: &'static str,
}
#[derive(Debug, Default, Serialize)]
pub struct Explain {
    pub steps: Vec<Step>,
    pub cache_hits: usize,
    pub planning_us: u128,
    pub elapsed_us: u128,
}
pub struct Answer<A> {
    pub value: A,
    pub explain: Explain,
}

type Values<P> = Facts<<P as Provider>::Key, <P as Provider>::Value>;
struct Fetched<P: Provider> {
    values: Values<P>,
    started: Instant,
    expires: Option<Instant>,
}
type Flight<P> = OnceCell<(Result<Fetched<P>, Error>, Metrics)>;
struct Cached<V> {
    observed: Instant,
    expires: Option<Instant>,
    value: Arc<V>,
    size: usize,
}
struct Cache<K, V> {
    entries: BTreeMap<K, Cached<V>>,
    size: usize,
}
impl<K: Ord, V> Cache<K, V> {
    fn remove(&mut self, k: &K) {
        if let Some(v) = self.entries.remove(k) {
            self.size -= v.size
        }
    }
}
/// One session per provider configuration, credential set and permission epoch. All state is
/// private to the instance. Share an Arc<Session<_>> only among callers with identical authority.
pub struct Session<P: Provider> {
    provider: P,
    access: Access,
    limits: Limits,
    history: Mutex<BTreeMap<String, Metrics>>,
    cache: Mutex<Cache<P::Key, P::Value>>,
    flights: Mutex<BTreeMap<P::Op, Weak<Flight<P>>>>,
}
impl<P: Provider> Session<P> {
    pub fn new(provider: P, transport: Arc<dyn Transport>, limits: Limits) -> Result<Self, Error> {
        if limits.concurrency == 0
            || limits.concurrency > Semaphore::MAX_PERMITS
            || limits.pages_per_operation == 0
            || limits.response_bytes == 0
        {
            return Err(Error::Invalid(
                "invalid concurrency, page or body limit".into(),
            ));
        }
        let access = Access {
            transport,
            permits: Semaphore::new(limits.concurrency),
            max_body: limits.response_bytes,
            validator_bytes: limits.validator_bytes,
            validators: Mutex::default(),
            max_pages: limits.pages_per_operation,
            interval: limits.min_request_spacing,
            next: Mutex::new(Instant::now()),
            blocked: Mutex::new(None),
        };
        Ok(Self {
            provider,
            access,
            limits,
            history: Mutex::new(BTreeMap::new()),
            cache: Mutex::new(Cache {
                entries: BTreeMap::new(),
                size: 0,
            }),
            flights: Mutex::new(BTreeMap::new()),
        })
    }
    pub async fn execute(&self, q: &P::Query, policy: Policy) -> Result<Answer<P::Answer>, Error> {
        if policy.consistency == Consistency::AtomicSnapshot {
            return Err(Error::SnapshotUnavailable);
        }
        let deadline = Instant::now()
            .checked_add(policy.timeout)
            .ok_or_else(|| Error::Invalid("invalid timeout".into()))?;
        tokio::time::timeout_at(deadline, self.run(q, policy, deadline))
            .await
            .map_err(|_| Error::Deadline)?
    }
    async fn run(
        &self,
        q: &P::Query,
        policy: Policy,
        deadline: Instant,
    ) -> Result<Answer<P::Answer>, Error> {
        let start = Instant::now();
        let mut known = Facts::new();
        let mut obtained = BTreeMap::new();
        let mut skipped = BTreeSet::new();
        let mut trace = Explain::default();
        let mut phase = 0;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Deadline);
            }
            let need = match self.provider.demand(q, &known)? {
                Demand::Ready(value) => {
                    if Instant::now() >= deadline {
                        return Err(Error::Deadline);
                    }
                    self.commit(&known, obtained);
                    trace.elapsed_us = start.elapsed().as_micros();
                    return Ok(Answer {
                        value,
                        explain: trace,
                    });
                }
                Demand::Need(need) => need,
            };
            if need.is_empty() || need.iter().any(|k| known.contains_key(k)) {
                return Err(Error::Protocol("invalid provider demand".into()));
            }
            if !policy.max_cache_age.is_zero() {
                let c = self.cache.lock().unwrap();
                let mut added = 0;
                for k in &need {
                    if let Some(entry) = c.entries.get(k)
                        && entry.observed.elapsed() <= policy.max_cache_age
                        && entry.expires.is_none_or(|e| e > Instant::now())
                    {
                        known.insert(k.clone(), entry.value.clone());
                        added += 1;
                    }
                }
                if added > 0 {
                    trace.cache_hits += added;
                    continue;
                }
            }
            let planning = Instant::now();
            let mut paths = self.provider.paths(q, &need, &known);
            paths.retain(|p| !skipped.contains(&p.op));
            {
                let h = self.history.lock().unwrap();
                for p in &mut paths {
                    if let Some(m) = self.provider.cost_key(&p.op).and_then(|k| h.get(&k)) {
                        p.estimate.bytes = m.received_body_bytes;
                        p.estimate.requests = m.requests.try_into().unwrap_or(u32::MAX);
                    }
                }
            }
            let mut plan = planner::select(&need, &paths, policy.weights)?;
            let deadline_adjusted = if self.limits.min_request_spacing.is_zero() {
                false
            } else {
                let earliest = (*self.access.next.lock().unwrap()).max(Instant::now());
                let window = deadline.saturating_duration_since(earliest).as_nanos();
                let starts = window.div_ceil(self.limits.min_request_spacing.as_nanos());
                planner::fit_request_starts(&need, &paths, policy.weights, &mut plan, starts)?
            };
            trace.planning_us += planning.elapsed().as_micros();
            if Instant::now() >= deadline {
                return Err(Error::Deadline);
            }
            let candidates = paths.len();
            phase += 1;
            let selected: Vec<_> = plan.indices.into_iter().map(|i| &paths[i]).collect();
            let mut results = stream::iter(selected)
                .map(|path| async move {
                    let cell = self.flight(&path.op);
                    let mut leader = false;
                    let (result, metrics) = cell
                        .get_or_init(|| async {
                            leader = true;
                            let mut io = Reader {
                                access: &self.access,
                                metrics: io::Metrics::default(),
                                expires: None,
                            };
                            let started = Instant::now();
                            let res =
                                self.provider.read(&path.op, &mut io).await.map(
                                    |values| Fetched::<P> {
                                        values,
                                        started,
                                        expires: io.expires,
                                    },
                                );
                            (res, io.metrics)
                        })
                        .await;
                    (
                        path,
                        result
                            .as_ref()
                            .map(|f| (f.values.clone(), f.started, f.expires))
                            .map_err(Clone::clone),
                        leader,
                        *metrics,
                    )
                })
                .buffer_unordered(self.limits.concurrency);
            while let Some((p, res, leader, metrics)) = results.next().await {
                let mut step = Step {
                    operation: self.provider.describe(&p.op),
                    estimated: p.estimate,
                    stage_cost: plan.estimated_cost,
                    algorithm: plan.algorithm,
                    alternatives: candidates,
                    phase,
                    covered: p.covers.len(),
                    shared_inflight: !leader,
                    deadline_adjusted,
                    io: if leader { metrics } else { Metrics::default() },
                    outcome: "complete",
                };
                match res {
                    Ok((rows, started, expires)) => {
                        if leader
                            && metrics.revalidated == 0
                            && self.limits.cache_entries > 0
                            && let Some(k) = self.provider.cost_key(&p.op)
                        {
                            let mut h = self.history.lock().unwrap();
                            if h.len() >= self.limits.cache_entries && !h.contains_key(&k) {
                                h.pop_first();
                            }
                            h.insert(k, metrics);
                        }
                        if !p.covers.iter().all(|k| rows.contains_key(k)) {
                            return Err(Error::Protocol(
                                "access path omitted promised facts".into(),
                            ));
                        }
                        for (k, v) in rows {
                            if let Some(old) = known.get(&k)
                                && old != &v
                            {
                                return Err(Error::Changed(format!("{k:?}")));
                            }
                            obtained.insert(k.clone(), (started, expires));
                            known.insert(k, v);
                        }
                    }
                    Err(Error::UnsupportedPath(_)) => {
                        skipped.insert(p.op.clone());
                        step.outcome = "fallback";
                    }
                    Err(e) => return Err(e),
                }
                trace.steps.push(step);
            }
        }
    }
    fn flight(&self, op: &P::Op) -> Arc<Flight<P>> {
        let mut flights = self.flights.lock().unwrap();
        if let Some(current) = flights.get(op).and_then(Weak::upgrade) {
            return current;
        }
        // Weak references never keep a cancelled operation alive.
        if flights.len() >= self.limits.concurrency * 2 {
            flights.retain(|_, w| w.strong_count() > 0)
        }
        let cell = Arc::new(OnceCell::new());
        flights.insert(op.clone(), Arc::downgrade(&cell));
        cell
    }
    fn commit(&self, known: &Values<P>, obtained: BTreeMap<P::Key, (Instant, Option<Instant>)>) {
        if self.limits.cache_entries == 0 {
            return;
        }
        let mut c = self.cache.lock().unwrap();
        for (k, (observed, expires)) in obtained {
            if c.entries.get(&k).is_some_and(|v| v.observed > observed) {
                continue;
            }
            c.remove(&k);
            let size = self.provider.retained_bytes(&k, &known[&k]);
            if size > self.limits.cache_payload_bytes
                || expires.is_some_and(|t| t <= Instant::now())
            {
                continue;
            }
            let value = known[&k].clone();
            c.entries.insert(
                k,
                Cached {
                    value,
                    size,
                    observed,
                    expires,
                },
            );
            c.size += size;
        }
        if c.entries.len() > self.limits.cache_entries || c.size > self.limits.cache_payload_bytes {
            let mut oldest: Vec<_> = c
                .entries
                .iter()
                .map(|(k, v)| (v.observed, k.clone()))
                .collect();
            oldest.sort();
            for (_, key) in oldest {
                if c.entries.len() <= self.limits.cache_entries
                    && c.size <= self.limits.cache_payload_bytes
                {
                    break;
                }
                c.remove(&key);
            }
        }
    }
}
