//! Consistency digests of engine state (ADR 0074 section 4, #4332).
//!
//! A standby is `ready` only when its engine state equals the source's at one
//! journal position both sides name. Two digests answer that question:
//!
//! * [`full_engine_digest`] hashes the canonical snapshot encoding (ordered
//!   collections, see `tests/canonical_snapshot_encoding.rs`) **without** the
//!   wall-clock `now`, the node-local Raft applied record and the ended elements
//!   that await projection. Both sides must
//!   run the same release: a release that adds a field changes the encoding.
//! * [`neutral_engine_digest`] hashes a release-neutral projection: the keys of
//!   every instance, job, timer, incident and message subscription with their
//!   states. Releases that only change the snapshot format agree on it.
//!
//! [`ConsistencyHasher`] is the one hash both digests (and the read-model's
//! per-table digest) use, so a peer on another release computes the same value
//! for the same input. It is a 128-bit FNV-1a: deterministic, dependency-free
//! and stable across platforms. It detects divergence; it is not a defence
//! against an adversary who forges state.

use std::borrow::Cow;
use std::io;

use serde::ser::{Error as _, Impossible, SerializeStruct};
use serde::{Serialize, Serializer};

use crate::engine::{Engine, EngineSnapshot};
use crate::shared_map::SharedMap;
use crate::state::{
    BufferedMessage, DeferredMessageStart, Incident, IncidentState, InstanceSnapshot, Job,
    JobState, Key, MessageStartLockHolder, MessageSubscription, MessageSubscriptionState,
    ProcessInstance, ProcessInstanceState, StartTimer, State, Timer, TimerKind, TimerState,
};

/// The digest format revision. Bump it if the hash or either projection
/// changes, so peers on different releases compare like with like.
pub const DIGEST_FORMAT: u32 = 1;

/// Streaming 128-bit FNV-1a. Implements [`io::Write`] so a serializer can feed
/// it directly: a digest never materialises the encoding, whatever the state
/// size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsistencyHasher {
    state: u128,
}

const FNV128_OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
const FNV128_PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

impl Default for ConsistencyHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl ConsistencyHasher {
    /// A fresh hasher at the FNV offset basis.
    pub fn new() -> Self {
        Self {
            state: FNV128_OFFSET,
        }
    }

    /// Feeds raw bytes.
    pub fn update(&mut self, bytes: &[u8]) {
        let mut h = self.state;
        for b in bytes {
            h ^= u128::from(*b);
            h = h.wrapping_mul(FNV128_PRIME);
        }
        self.state = h;
    }

    /// Feeds a length-prefixed byte string, so adjacent fields cannot shift
    /// bytes between each other and still collide.
    pub fn update_field(&mut self, bytes: &[u8]) {
        self.update(&(bytes.len() as u64).to_le_bytes());
        self.update(bytes);
    }

    /// Feeds a `u64` as fixed-width little-endian bytes.
    pub fn update_u64(&mut self, v: u64) {
        self.update(&v.to_le_bytes());
    }

    /// The digest so far.
    pub fn finish(&self) -> u128 {
        self.state
    }
}

impl io::Write for ConsistencyHasher {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The snapshot fields the full digest covers: everything except `now` (a
/// wall-clock reading, not state) and `raft_applied` (node-local replication
/// bookkeeping).
#[derive(serde::Serialize)]
struct DigestView<'a> {
    state: UndatedState<'a>,
    partition_id: u64,
    next_local: u64,
    num_partitions: u64,
    start_dispatch_rr: u64,
}

/// The state without the end dates of its instances: a member that applied the
/// end under an older release has none (#4791), and keeps none after its
/// upgrade. Everything else is encoded, and ordered, as [`State`] derives it.
struct UndatedState<'a>(&'a State);

impl Serialize for UndatedState<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(StateSerializer {
            inner: s,
            instances: UndatedInstances(&self.0.instances),
        })
    }
}

struct UndatedInstances<'a>(&'a SharedMap<Key, ProcessInstance>);

impl Serialize for UndatedInstances<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        // One copy at a time: clearing the dates in the map would copy every
        // dated instance and keep the copies.
        s.collect_map(self.0.iter().map(|(key, instance)| {
            let instance = if instance.ended_at.is_some() {
                let mut undated = instance.clone();
                undated.ended_at = None;
                Cow::Owned(undated)
            } else {
                Cow::Borrowed(instance)
            };
            (key, instance)
        }))
    }
}

/// Passes the fields of [`State`] to `inner` as they come, with `instances` in
/// place of the field of that name. Takes a struct and nothing else.
struct StateSerializer<'a, S> {
    inner: S,
    instances: UndatedInstances<'a>,
}

struct StateFields<'a, S> {
    inner: S,
    instances: UndatedInstances<'a>,
    replaced: bool,
}

impl<S: SerializeStruct> SerializeStruct for StateFields<'_, S> {
    type Ok = S::Ok;
    type Error = S::Error;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), S::Error> {
        if key == "instances" {
            self.replaced = true;
            self.inner.serialize_field(key, &self.instances)
        } else {
            self.inner.serialize_field(key, value)
        }
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), S::Error> {
        self.inner.skip_field(key)
    }

    fn end(self) -> Result<S::Ok, S::Error> {
        // A renamed field must not bring the dates back unnoticed.
        if !self.replaced {
            return Err(S::Error::custom("the state has no field `instances`"));
        }
        self.inner.end()
    }
}

/// Refuses each listed [`Serializer`] method.
macro_rules! refuse {
    ($($method:ident $(<$t:ident>)? ($($arg:ty),*) -> $ok:ty;)*) => {$(
        fn $method $(<$t: Serialize + ?Sized>)? (self, $(_: $arg),*) -> Result<$ok, S::Error> {
            Err(S::Error::custom("the state is not a struct"))
        }
    )*};
}

impl<'a, S: Serializer> Serializer for StateSerializer<'a, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Impossible<S::Ok, S::Error>;
    type SerializeTuple = Impossible<S::Ok, S::Error>;
    type SerializeTupleStruct = Impossible<S::Ok, S::Error>;
    type SerializeTupleVariant = Impossible<S::Ok, S::Error>;
    type SerializeMap = Impossible<S::Ok, S::Error>;
    type SerializeStruct = StateFields<'a, S::SerializeStruct>;
    type SerializeStructVariant = Impossible<S::Ok, S::Error>;

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, S::Error> {
        Ok(StateFields {
            inner: self.inner.serialize_struct(name, len)?,
            instances: self.instances,
            replaced: false,
        })
    }

    refuse! {
        serialize_bool(bool) -> S::Ok;
        serialize_i8(i8) -> S::Ok;
        serialize_i16(i16) -> S::Ok;
        serialize_i32(i32) -> S::Ok;
        serialize_i64(i64) -> S::Ok;
        serialize_u8(u8) -> S::Ok;
        serialize_u16(u16) -> S::Ok;
        serialize_u32(u32) -> S::Ok;
        serialize_u64(u64) -> S::Ok;
        serialize_f32(f32) -> S::Ok;
        serialize_f64(f64) -> S::Ok;
        serialize_char(char) -> S::Ok;
        serialize_str(&str) -> S::Ok;
        serialize_bytes(&[u8]) -> S::Ok;
        serialize_none() -> S::Ok;
        serialize_some<T>(&T) -> S::Ok;
        serialize_unit() -> S::Ok;
        serialize_unit_struct(&'static str) -> S::Ok;
        serialize_unit_variant(&'static str, u32, &'static str) -> S::Ok;
        serialize_newtype_struct<T>(&'static str, &T) -> S::Ok;
        serialize_newtype_variant<T>(&'static str, u32, &'static str, &T) -> S::Ok;
        serialize_seq(Option<usize>) -> Self::SerializeSeq;
        serialize_tuple(usize) -> Self::SerializeTuple;
        serialize_tuple_struct(&'static str, usize) -> Self::SerializeTupleStruct;
        serialize_tuple_variant(&'static str, u32, &'static str, usize) -> Self::SerializeTupleVariant;
        serialize_map(Option<usize>) -> Self::SerializeMap;
        serialize_struct_variant(&'static str, u32, &'static str, usize) -> Self::SerializeStructVariant;
    }
}

/// Full engine digest: same-release peers holding equal state agree on it.
///
/// Streams the canonical JSON encoding through the hasher, so memory stays
/// bounded by the serializer's stack, not by the state size.
pub fn full_engine_digest(snapshot: &EngineSnapshot) -> Result<u128, serde_json::Error> {
    let mut hasher = ConsistencyHasher::new();
    hasher.update_u64(u64::from(DIGEST_FORMAT));
    // Each replica drops these on its own schedule (#4957). The clone shares
    // the collections.
    let mut state = snapshot.state.clone();
    state.ended_elements = Default::default();
    serde_json::to_writer(
        &mut hasher,
        &DigestView {
            state: UndatedState(&state),
            partition_id: snapshot.partition_id,
            next_local: snapshot.next_local,
            num_partitions: snapshot.num_partitions,
            start_dispatch_rr: snapshot.start_dispatch_rr,
        },
    )?;
    Ok(hasher.finish())
}

/// Hashes one `(section, key, state)` record of the neutral projection. The
/// state is its serde name (a fieldless enum serializes to its variant name),
/// which is what stays stable across releases.
fn neutral_record<S: serde::Serialize>(
    hasher: &mut ConsistencyHasher,
    section: u8,
    key: u64,
    state: &S,
) -> Result<(), serde_json::Error> {
    hasher.update(&[section]);
    hasher.update_u64(key);
    let mut inner = ConsistencyHasher::new();
    serde_json::to_writer(&mut inner, state)?;
    hasher.update(&inner.finish().to_le_bytes());
    Ok(())
}

/// Release-neutral engine digest: the keys of every process instance, job,
/// timer, incident and message subscription with their states, in key order.
///
/// Peers on different releases compare this one: it ignores every field a
/// release may add, rename or re-encode, and still fails on a missing, extra
/// or differently-stated entity.
pub fn neutral_engine_digest(state: &State) -> Result<u128, serde_json::Error> {
    let mut hasher = ConsistencyHasher::new();
    hasher.update_u64(u64::from(DIGEST_FORMAT));
    hasher.update_u64(state.instances.len() as u64);
    for (key, instance) in state.instances.iter() {
        neutral_record(&mut hasher, 1, *key, &instance.state)?;
    }
    hasher.update_u64(state.jobs.len() as u64);
    for (key, job) in state.jobs.iter() {
        neutral_record(&mut hasher, 2, *key, &job.state)?;
    }
    hasher.update_u64(state.timers.len() as u64);
    for (key, timer) in state.timers.iter() {
        neutral_record(&mut hasher, 3, *key, &timer.state)?;
    }
    hasher.update_u64(state.incidents.len() as u64);
    for (key, incident) in state.incidents.iter() {
        neutral_record(&mut hasher, 4, *key, &incident.state)?;
    }
    hasher.update_u64(state.message_subscriptions.len() as u64);
    for (key, sub) in state.message_subscriptions.iter() {
        neutral_record(&mut hasher, 5, *key, &sub.state)?;
    }
    Ok(hasher.finish())
}

/// What a planned handover compares at its fence position (#4333), as three
/// digests, so a refusal can say what differs (#4339).
///
/// The source computes them from its running engine, the standby from replay,
/// so they leave out what legitimately differs between the two: terminal
/// instances with all they own (completion keeps an active incident, eviction
/// drops it), and terminal jobs, timers, incidents and subscriptions, which
/// each side evicts on its own schedule once projected.
///
/// They hash only keys, states and plain field values, never a release-specific
/// encoding, so peers on different releases agree on them.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HandoverDigests {
    /// The live entities with their states. `Created` and `Activated` jobs
    /// count as one state here; `locks` tells them apart.
    pub engine: String,
    /// What the engine goes on from: the key allocator, the timers with all
    /// that decides when they fire, what that does and whether they re-arm,
    /// the buffered messages with their sequence counter, the message starts
    /// waiting for a correlation lock with those locks, and the pending
    /// fan-outs and start dispatches. An allocator that is behind issues keys
    /// twice.
    pub continuation: String,
    /// The job locks still held at the instant both sides name, with their
    /// deadlines. A lock the standby lacks is a job handed out twice.
    pub locks: String,
}

impl HandoverDigests {
    /// The first thing that differs from `other`, in words.
    pub fn difference(&self, other: &Self) -> Option<&'static str> {
        if self.engine != other.engine {
            Some("engine state")
        } else if self.continuation != other.continuation {
            Some("continuation metadata (key allocator, timers, buffered messages, fan-outs)")
        } else if self.locks != other.locks {
            Some("set of job locks")
        } else {
            None
        }
    }
}

/// Builds [`HandoverDigests`]. The order of the entities does not matter: a
/// host adds instances it holds off-heap one at a time and never needs them
/// all in memory.
#[derive(Clone, Copy, Debug)]
pub struct HandoverDigest {
    locks_at: u64,
    engine: RecordSum,
    continuation: RecordSum,
    locks: RecordSum,
}

impl HandoverDigest {
    /// `locks_at` is the source's clock once its writes are paused. Only locks
    /// that end later count: a soft lock's expiry is not journaled, so the
    /// standby still holds those the source has already expired.
    pub fn new(locks_at: u64) -> Self {
        Self {
            locks_at,
            engine: RecordSum::default(),
            continuation: RecordSum::default(),
            locks: RecordSum::default(),
        }
    }

    /// Adds everything resident in `engine`. `held` tells whether the host
    /// holds that instance off-heap: it is live although the state does not
    /// know it.
    pub fn add_engine(
        &mut self,
        engine: &Engine,
        held: &dyn Fn(u64) -> bool,
    ) -> Result<(), serde_json::Error> {
        let state = engine.state();
        let live = |key: u64| match state.instances.get(&key) {
            Some(i) => live_instance(i),
            None => held(key),
        };
        self.add(
            &live,
            state.instances.values(),
            state.jobs.values(),
            state.timers.values(),
            state.incidents.values(),
            state.message_subscriptions.values(),
        )?;
        let rest = &mut self.continuation;
        rest.record(1, 0, &engine.last_local_key())?;
        // Every record below names all the fields of its struct, without `..`:
        // a new field does not compile until someone decides whether it counts.
        for t in state.start_timers.values() {
            let StartTimer {
                timer_key,
                process_definition_key,
                process_id,
                start_element_id,
                due_at,
                interval_millis,
                repeating,
                repetitions,
            } = t;
            rest.record(
                3,
                *timer_key,
                &(
                    process_definition_key,
                    process_id,
                    start_element_id,
                    due_at,
                    interval_millis,
                    repeating,
                    repetitions,
                ),
            )?;
        }
        for m in state.buffered_messages.values() {
            // The message itself, not only its key: two buffers holding
            // different payloads under one key must not agree. Only plain
            // fields, so peers on different releases still agree.
            let BufferedMessage {
                key,
                message_name,
                correlation_key,
                deadline,
                message_id,
                variables,
                correlated_instances,
                seq,
                time_to_live,
                business_id,
            } = m;
            rest.record(
                4,
                *key,
                &(
                    message_name,
                    correlation_key,
                    message_id,
                    business_id,
                    deadline,
                    time_to_live,
                    seq,
                    variables,
                    correlated_instances.iter().collect::<Vec<_>>(),
                ),
            )?;
        }
        // The next message's place in the correlation order: a counter that is
        // behind lets a new message overtake the ones already held.
        rest.record(7, 0, &state.next_buffered_seq)?;
        // A message start waiting for its correlation lock is a held message
        // too, released in queue order once the lock's holder ends.
        for (process_id, queues) in state.message_start_deferred.iter() {
            for (correlation_key, queue) in queues.iter() {
                for (place, m) in queue.iter().enumerate() {
                    let DeferredMessageStart {
                        message_key,
                        message_name,
                        start_element_id,
                        process_definition_key,
                        variables,
                        business_id,
                        deadline,
                    } = m;
                    rest.record(
                        8,
                        *message_key,
                        &(
                            process_id,
                            correlation_key,
                            place,
                            message_name,
                            start_element_id,
                            process_definition_key,
                            variables,
                            business_id,
                            deadline,
                        ),
                    )?;
                }
            }
        }
        for (process_id, locks) in state.message_start_locks.iter() {
            for (correlation_key, message_key) in locks.iter() {
                rest.record(9, *message_key, &(process_id, correlation_key))?;
            }
        }
        for (instance_key, h) in state.message_start_lock_holders.iter() {
            let MessageStartLockHolder {
                lock_partition,
                process_id,
                correlation_key,
                message_key,
            } = h;
            rest.record(
                10,
                *instance_key,
                &(lock_partition, process_id, correlation_key, message_key),
            )?;
        }
        // `start_dispatch_rr` is left out: only a Raft entry journals it, and
        // it does not move on the single partition a standby follows.
        //
        // Fan-outs and start dispatches carry release-specific enum payloads
        // (an event, a continuation), so only their keys count: hashing the
        // payload would refuse every cross-release go-live. Their payloads are
        // written once, by the journaled command that issued the key.
        for key in state.pending_fanouts.keys() {
            rest.record(5, *key, &())?;
        }
        for key in state.pending_start_dispatches.keys() {
            rest.record(6, *key, &())?;
        }
        Ok(())
    }

    /// Adds one instance the host holds off-heap, with all it owns.
    pub fn add_instance(&mut self, held: &InstanceSnapshot) -> Result<(), serde_json::Error> {
        let live = live_instance(&held.instance);
        self.add(
            &|_| live,
            [&held.instance],
            &held.jobs,
            &held.timers,
            &held.incidents,
            &held.message_subscriptions,
        )
    }

    /// The digests of everything added.
    pub fn finish(&self) -> HandoverDigests {
        let hex = |sum: &RecordSum| format!("{:032x}", sum.finish());
        HandoverDigests {
            engine: hex(&self.engine),
            continuation: hex(&self.continuation),
            locks: hex(&self.locks),
        }
    }

    fn add<'a>(
        &mut self,
        live: &dyn Fn(u64) -> bool,
        instances: impl IntoIterator<Item = &'a ProcessInstance>,
        jobs: impl IntoIterator<Item = &'a Job>,
        timers: impl IntoIterator<Item = &'a Timer>,
        incidents: impl IntoIterator<Item = &'a Incident>,
        subscriptions: impl IntoIterator<Item = &'a MessageSubscription>,
    ) -> Result<(), serde_json::Error> {
        for i in instances {
            if live_instance(i) {
                self.engine.record(1, i.key, &i.state)?;
            }
        }
        for j in jobs {
            let open = match j.state {
                JobState::Completed | JobState::Canceled => continue,
                JobState::Activated => JobState::Created,
                other => other,
            };
            if !live(j.instance_key) {
                continue;
            }
            self.engine.record(2, j.key, &open)?;
            let locked = j.deadline.filter(|d| *d > self.locks_at);
            if let (JobState::Activated, Some(deadline)) = (j.state, locked) {
                self.locks.record(1, j.key, &deadline)?;
            }
        }
        for t in timers {
            let Timer {
                key,
                instance_key,
                element_instance_key,
                element_id,
                due_at,
                state,
                kind,
                repetitions,
            } = t;
            if *state == TimerState::Created && live(*instance_key) {
                self.engine.record(3, *key, state)?;
                self.continuation.record(
                    2,
                    *key,
                    &(
                        instance_key,
                        element_instance_key,
                        element_id,
                        due_at,
                        timer_kind_parts(kind),
                        repetitions,
                    ),
                )?;
            }
        }
        for i in incidents {
            if i.state == IncidentState::Active && live(i.instance_key) {
                self.engine.record(4, i.key, &i.state)?;
            }
        }
        for s in subscriptions {
            let open = matches!(
                s.state,
                MessageSubscriptionState::Open | MessageSubscriptionState::Opening
            );
            if open && live(s.instance_key) {
                self.engine.record(5, s.key, &s.state)?;
            }
        }
        Ok(())
    }
}

/// An order-independent digest of `(section, key, state)` records.
#[derive(Clone, Copy, Debug, Default)]
struct RecordSum {
    /// The sum of the finalized hash of every record.
    sum: u128,
    records: u64,
}

impl RecordSum {
    fn record<S: serde::Serialize>(
        &mut self,
        section: u8,
        key: u64,
        state: &S,
    ) -> Result<(), serde_json::Error> {
        let mut hasher = ConsistencyHasher::new();
        neutral_record(&mut hasher, section, key, state)?;
        self.sum = self.sum.wrapping_add(finalize(hasher.finish()));
        self.records = self.records.wrapping_add(1);
        Ok(())
    }

    fn finish(&self) -> u128 {
        let mut hasher = ConsistencyHasher::new();
        hasher.update_u64(u64::from(DIGEST_FORMAT));
        hasher.update_u64(self.records);
        hasher.update(&self.sum.to_le_bytes());
        hasher.finish()
    }
}

/// What firing a timer does, as plain values: a number per kind, the element
/// the kind names and whether firing interrupts. The numbers are compared
/// between releases, so never reuse or change one.
fn timer_kind_parts(kind: &TimerKind) -> (u8, Option<&str>, bool) {
    match kind {
        TimerKind::IntermediateCatch => (1, None, false),
        TimerKind::InterruptingBoundary {
            boundary_element_id,
        } => (2, Some(boundary_element_id), true),
        TimerKind::NonInterruptingBoundary {
            boundary_element_id,
        } => (3, Some(boundary_element_id), false),
        TimerKind::EventSubProcess {
            esp_element_id,
            interrupting,
        } => (4, Some(esp_element_id), *interrupting),
    }
}

fn live_instance(instance: &ProcessInstance) -> bool {
    !matches!(
        instance.state,
        ProcessInstanceState::Completed | ProcessInstanceState::Terminated
    )
}

/// Spreads every bit of an FNV hash over the whole word (a bijection). FNV is
/// close to linear: without this, the sums of two sets that swap a state
/// between two keys are often equal.
fn finalize(hash: u128) -> u128 {
    // The splitmix64 finalizer.
    fn mix(mut x: u64) -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }
    let (hi, lo) = ((hash >> 64) as u64, hash as u64);
    let lo = mix(lo ^ hi);
    let hi = mix(hi ^ lo);
    let lo = mix(lo ^ hi);
    (u128::from(hi) << 64) | u128::from(lo)
}

/// The [`HandoverDigests`] of an engine that holds every instance.
pub fn handover_digests(
    engine: &Engine,
    locks_at: u64,
) -> Result<HandoverDigests, serde_json::Error> {
    let mut digest = HandoverDigest::new(locks_at);
    digest.add_engine(engine, &|_| false)?;
    Ok(digest.finish())
}

/// Which engine digest two peers compare.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineDigestKind {
    /// Same release on both sides: the full digest.
    Full,
    /// Different releases: the release-neutral projection.
    Neutral,
}

impl EngineDigestKind {
    /// The digest two peers compare, given their release versions.
    pub fn for_releases(ours: &str, theirs: &str) -> Self {
        if ours == theirs {
            Self::Full
        } else {
            Self::Neutral
        }
    }
}

/// The engine digest of `kind` for `snapshot`.
pub fn engine_digest(
    snapshot: &EngineSnapshot,
    kind: EngineDigestKind,
) -> Result<u128, serde_json::Error> {
    match kind {
        EngineDigestKind::Full => full_engine_digest(snapshot),
        EngineDigestKind::Neutral => neutral_engine_digest(&snapshot.state),
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test code; the production deny-unwrap gate applies to the library"
)]
mod tests {
    use super::*;
    use crate::state::IncidentKind;
    use crate::{Command, ProcessBuilder};

    const T0: u64 = 1_700_000_000_000;

    fn engine_with(n: u64) -> Engine {
        let mut engine = Engine::new();
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("build");
        engine
            .apply_command_at(Command::DeployProcess(def), T0)
            .expect("deploy");
        for i in 0..n {
            engine
                .apply_command_at(Command::create_instance("p"), T0 + 1 + i)
                .expect("create");
        }
        engine
    }

    #[test]
    fn fnv128_matches_the_reference_vectors() {
        // FNV-1a 128 reference values (draft-eastlake-fnv).
        assert_eq!(ConsistencyHasher::new().finish(), FNV128_OFFSET);
        let mut h = ConsistencyHasher::new();
        h.update(b"a");
        assert_eq!(h.finish(), 0xd228_cb69_6f1a_8caf_7891_2b70_4e4a_8964_u128);
    }

    /// The digests of an engine that resumes from `state`.
    fn of_state(engine: &Engine, state: &State) -> HandoverDigests {
        let mut snapshot = engine.snapshot();
        snapshot.state = state.clone();
        handover_digests(&Engine::from_snapshot(snapshot), T0).unwrap()
    }

    fn differs(a: &Engine, b: &Engine, locks_at: u64) -> Option<&'static str> {
        let digests = |e| handover_digests(e, locks_at).unwrap();
        digests(a).difference(&digests(b))
    }

    /// #4333, #4339: a soft lock is not in the journal unless the drain writes
    /// it. Until then only the lock digest differs; the journaled grant
    /// replays to the same locked job.
    #[test]
    fn handover_digests_see_a_missing_soft_lock_and_grants_replay() {
        let mut source = engine_with(3);
        let mut standby = engine_with(3);
        let grants = source.activate_jobs("work", "w", 2, 60_000, T0 + 100);
        assert_eq!(grants.len(), 2);
        // Both sides hold the journaled extension of the first lock.
        for engine in [&mut source, &mut standby] {
            let extend = Command::UpdateJobTimeout {
                job_key: grants[0].key,
                lease_token: None,
                timeout: 90_000,
            };
            let extended = engine.apply_command_at(extend, T0 + 200);
            assert_eq!(
                extended.is_ok(),
                engine.state().jobs[&grants[0].key].activated
            );
        }
        assert_eq!(differs(&source, &standby, T0), Some("set of job locks"));
        let events = source.soft_activation_events();
        assert_eq!(events.len(), 3, "two grants, one extension");
        standby.apply_replayed_events(events);
        for g in &grants {
            let (a, b) = (&source.state().jobs[&g.key], &standby.state().jobs[&g.key]);
            assert_eq!(
                (a.state, a.deadline, a.activation_timeout, &a.worker),
                (b.state, b.deadline, b.activation_timeout, &b.worker)
            );
        }
        assert_eq!(differs(&source, &standby, T0), None);
        // The source expires a lock without a journal record. The standby
        // still holds it, and agrees once the lock's own end has passed.
        let ends = source.state().jobs[&grants[1].key].deadline.unwrap();
        assert_eq!(source.expire_jobs(ends).len(), 1);
        assert_eq!(differs(&source, &standby, ends), None);
        assert_eq!(
            differs(&source, &standby, ends - 1),
            Some("set of job locks")
        );
        // A completed job is a real difference.
        source
            .apply_command_at(Command::complete_job(grants[0].key), T0 + 200)
            .expect("complete");
        assert_eq!(differs(&source, &standby, ends), Some("engine state"));
    }

    /// #4339: equal entities are not enough to go on from. An allocator that
    /// is behind, and a timer due at another time, are differences.
    #[test]
    fn handover_digests_cover_what_the_engine_goes_on_from() {
        let what = "continuation metadata (key allocator, timers, buffered messages, fan-outs)";
        let source = engine_with(2);
        let mut behind = source.snapshot();
        behind.next_local -= 1;
        assert_eq!(
            differs(&source, &Engine::from_snapshot(behind), T0),
            Some(what)
        );

        let mut source = engine_with(1);
        let def = ProcessBuilder::new("timed")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 60_000)
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .expect("build");
        source
            .apply_command_at(Command::DeployProcess(def), T0)
            .expect("deploy");
        source
            .apply_command_at(Command::create_instance("timed"), T0)
            .expect("create");
        let mut later = source.snapshot();
        let timer = *later.state.timers.keys().next().expect("a timer");
        later.state.timers.get_mut(&timer).unwrap().due_at += 1;
        assert_eq!(
            differs(&source, &Engine::from_snapshot(later), T0),
            Some(what)
        );
        assert_eq!(
            differs(&source, &Engine::from_snapshot(source.snapshot()), T0),
            None
        );
    }

    /// #4339 review: a buffered message counts with its payload, not only
    /// its key and deadline.
    #[test]
    fn handover_digests_cover_a_buffered_message_payload() {
        let what = "continuation metadata (key allocator, timers, buffered messages, fan-outs)";
        let engine = engine_with(1);
        let message = crate::state::BufferedMessage {
            key: 9_000,
            message_name: "paid".into(),
            correlation_key: "order-1".into(),
            deadline: T0 + 60_000,
            message_id: None,
            variables: Default::default(),
            correlated_instances: Default::default(),
            seq: 1,
            time_to_live: 60_000,
            business_id: None,
        };
        let with = |m: &crate::state::BufferedMessage| {
            let mut state = engine.state().clone();
            state.insert_buffered_message(m.clone());
            of_state(&engine, &state)
        };
        let base = with(&message);
        assert_eq!(base.difference(&with(&message)), None);
        let mut other = message.clone();
        other.correlation_key = "order-2".into();
        assert_eq!(base.difference(&with(&other)), Some(what));
        let mut other = message.clone();
        other
            .variables
            .insert("amount".into(), crate::model::Value::Int(1));
        assert_eq!(base.difference(&with(&other)), Some(what));
    }

    /// #4339 review: the counters the engine goes on from are differences on
    /// their own, with every key, state and due time equal.
    #[test]
    fn handover_digests_cover_counters_the_engine_goes_on_from() {
        let what = "continuation metadata (key allocator, timers, buffered messages, fan-outs)";
        let engine = engine_with(1);
        let mut state = engine.state().clone();
        let instance_key = *state.instances.keys().next().unwrap();
        state.next_buffered_seq = 11;
        state.timers.insert(
            9_001,
            Timer {
                key: 9_001,
                instance_key,
                element_instance_key: 1,
                element_id: "t".into(),
                due_at: T0 + 60_000,
                state: TimerState::Created,
                kind: crate::state::TimerKind::IntermediateCatch,
                repetitions: Some(2),
            },
        );
        state.start_timers.insert(
            9_002,
            crate::state::StartTimer {
                timer_key: 9_002,
                process_definition_key: 1,
                process_id: "p".into(),
                start_element_id: "s".into(),
                due_at: Some(T0 + 60_000),
                interval_millis: 60_000,
                repeating: true,
                repetitions: Some(2),
            },
        );
        let base = of_state(&engine, &state);
        assert_eq!(base.difference(&of_state(&engine, &state)), None);

        let mut other = state.clone();
        other.next_buffered_seq = 0;
        let sequence = base.difference(&of_state(&engine, &other));
        let mut other = state.clone();
        other.timers.get_mut(&9_001).unwrap().repetitions = Some(1);
        let timer = base.difference(&of_state(&engine, &other));
        let mut other = state.clone();
        other.start_timers.get_mut(&9_002).unwrap().repetitions = Some(1);
        let start_timer = base.difference(&of_state(&engine, &other));
        assert_eq!(
            [sequence, timer, start_timer],
            [Some(what); 3],
            "buffer sequence, instance timer, start timer"
        );
    }

    /// #4339 review: every field that decides when a timer fires, what firing
    /// does and whether it re-arms is a difference on its own.
    #[test]
    fn handover_digests_cover_every_timer_field() {
        /// A field's name and how to change it.
        type Change<'a, T> = (&'a str, &'a dyn Fn(&mut T));
        let what = "continuation metadata (key allocator, timers, buffered messages, fan-outs)";
        let engine = engine_with(1);
        let instance_key = *engine.state().instances.keys().next().unwrap();
        let start = StartTimer {
            timer_key: 9_002,
            process_definition_key: 1,
            process_id: "p".into(),
            start_element_id: "s".into(),
            due_at: Some(T0 + 60_000),
            interval_millis: 60_000,
            repeating: true,
            repetitions: Some(2),
        };
        let with_start = |change: &dyn Fn(&mut StartTimer)| {
            let mut timer = start.clone();
            change(&mut timer);
            let mut state = engine.state().clone();
            state.start_timers.insert(timer.timer_key, timer);
            of_state(&engine, &state)
        };
        let base = with_start(&|_| {});
        let changes: [Change<StartTimer>; 7] = [
            ("repeating", &|t| t.repeating = false),
            ("repetitions", &|t| t.repetitions = Some(1)),
            ("interval_millis", &|t| t.interval_millis += 1),
            ("due_at", &|t| t.due_at = None),
            ("process_definition_key", &|t| t.process_definition_key = 2),
            ("process_id", &|t| t.process_id = "q".into()),
            ("start_element_id", &|t| t.start_element_id = "s2".into()),
        ];
        let missed =
            |base: &HandoverDigests, other: HandoverDigests| base.difference(&other) != Some(what);
        let mut unseen: Vec<&str> = Vec::new();
        for (field, change) in changes {
            if missed(&base, with_start(change)) {
                unseen.push(field);
            }
        }

        let timer = Timer {
            key: 9_001,
            instance_key,
            element_instance_key: 1,
            element_id: "t".into(),
            due_at: T0 + 60_000,
            state: TimerState::Created,
            kind: TimerKind::EventSubProcess {
                esp_element_id: "esp".into(),
                interrupting: false,
            },
            repetitions: Some(2),
        };
        let with_timer = |change: &dyn Fn(&mut Timer)| {
            let mut timer = timer.clone();
            change(&mut timer);
            let mut state = engine.state().clone();
            state.timers.insert(timer.key, timer);
            of_state(&engine, &state)
        };
        let base = with_timer(&|_| {});
        let boundary = |interrupting: bool| {
            let boundary_element_id = "esp".into();
            if interrupting {
                TimerKind::InterruptingBoundary {
                    boundary_element_id,
                }
            } else {
                TimerKind::NonInterruptingBoundary {
                    boundary_element_id,
                }
            }
        };
        let changes: [Change<Timer>; 8] = [
            ("timer due_at", &|t| t.due_at += 1),
            ("timer repetitions", &|t| t.repetitions = Some(1)),
            ("timer element_instance_key", &|t| {
                t.element_instance_key = 2
            }),
            ("timer element_id", &|t| t.element_id = "t2".into()),
            ("timer interrupting", &|t| {
                t.kind = TimerKind::EventSubProcess {
                    esp_element_id: "esp".into(),
                    interrupting: true,
                }
            }),
            ("timer esp_element_id", &|t| {
                t.kind = TimerKind::EventSubProcess {
                    esp_element_id: "esp2".into(),
                    interrupting: false,
                }
            }),
            ("timer kind", &|t| t.kind = boundary(false)),
            ("timer catch kind", &|t| {
                t.kind = TimerKind::IntermediateCatch
            }),
        ];
        for (field, change) in changes {
            if missed(&base, with_timer(change)) {
                unseen.push(field);
            }
        }
        if with_timer(&|t| t.kind = boundary(false)) == with_timer(&|t| t.kind = boundary(true)) {
            unseen.push("timer boundary interrupting");
        }
        assert_eq!(unseen, Vec::<&str>::new(), "fields the digest misses");
    }

    /// #4339 review: a message start that waits for a correlation lock is a
    /// held message too. Its payload and place in the queue count, and so do
    /// the lock and the instance that holds it.
    #[test]
    fn handover_digests_cover_deferred_message_starts_and_their_locks() {
        let what = "continuation metadata (key allocator, timers, buffered messages, fan-outs)";
        let engine = engine_with(1);
        let start = |message_key, amount| crate::state::DeferredMessageStart {
            message_key,
            message_name: "paid".into(),
            start_element_id: "s".into(),
            process_definition_key: 1,
            variables: [("amount".to_string(), crate::model::Value::Int(amount))].into(),
            business_id: None,
            deadline: T0 + 60_000,
        };
        let with = |starts: Vec<crate::state::DeferredMessageStart>, lock: u64, holder: u64| {
            let mut state = engine.state().clone();
            let queues = [("order-1".to_string(), starts.into_iter().collect())];
            state
                .message_start_deferred
                .insert("p".into(), queues.into_iter().collect());
            let locks = [("order-1".to_string(), lock)];
            state
                .message_start_locks
                .insert("p".into(), locks.into_iter().collect());
            state.message_start_lock_holders.insert(
                holder,
                crate::state::MessageStartLockHolder {
                    lock_partition: 0,
                    process_id: "p".into(),
                    correlation_key: "order-1".into(),
                    message_key: 7,
                },
            );
            of_state(&engine, &state)
        };
        let base = with(vec![start(1, 1), start(2, 1)], 7, 50);
        assert_eq!(
            base.difference(&with(vec![start(1, 1), start(2, 1)], 7, 50)),
            None
        );
        let others = [
            with(vec![start(1, 1)], 7, 50),
            with(vec![start(1, 1), start(2, 5)], 7, 50),
            with(vec![start(2, 1), start(1, 1)], 7, 50),
            with(vec![start(1, 1), start(2, 1)], 8, 50),
            with(vec![start(1, 1), start(2, 1)], 7, 51),
        ];
        assert_eq!(
            others.map(|other| base.difference(&other)),
            [Some(what); 5],
            "missing start, payload, order, lock, holder"
        );
    }

    /// Completion keeps an active incident and eviction drops it, and each side
    /// evicts on its own schedule: the incident counts only with its instance.
    #[test]
    fn handover_digest_ignores_when_an_ended_instance_is_evicted() {
        let mut engine = engine_with(2);
        let job = engine.activate_jobs("work", "w", 1, 60_000, T0 + 100)[0].clone();
        let mut state = engine.snapshot().state;
        state.put_incident(incident(job.instance_key));
        let live = of_state(&engine, &state);
        engine
            .apply_command_at(Command::complete_job(job.key), T0 + 200)
            .expect("complete");
        let mut resident = engine.snapshot().state;
        resident.put_incident(incident(job.instance_key));
        let mut evicted = resident.clone();
        evicted.purge_instance_tree(&[job.instance_key].into());
        assert!(evicted.incidents.is_empty() && !resident.incidents.is_empty());
        assert_eq!(of_state(&engine, &resident), of_state(&engine, &evicted));
        assert_ne!(live, of_state(&engine, &evicted));
        // On a live instance an incident is a real difference.
        state.incidents = Default::default();
        assert_ne!(live, of_state(&engine, &state));
    }

    /// An off-heap instance, and an incident raised on it meanwhile, count as
    /// if they were resident.
    #[test]
    fn handover_digest_adds_off_heap_instances() {
        let mut engine = engine_with(3);
        let key = *engine.state().instances.keys().next().unwrap();
        let with_incident = |engine: &Engine| {
            let mut state = engine.snapshot().state;
            state.put_incident(incident(key));
            state
        };
        let resident = of_state(&engine, &with_incident(&engine));
        let cold = engine.snapshot_instance(key).expect("lifted");
        let state = with_incident(&engine);
        let mut snapshot = engine.snapshot();
        snapshot.state = state.clone();
        let mut digest = HandoverDigest::new(T0);
        digest.add_instance(&cold).unwrap();
        digest
            .add_engine(&Engine::from_snapshot(snapshot), &|k| k == key)
            .unwrap();
        assert_eq!(digest.finish(), resident);
        assert_ne!(of_state(&engine, &state), resident);
    }

    /// Two jobs that swap their states are a difference, whatever their keys:
    /// a plain sum of FNV hashes misses one such pair in 256.
    #[test]
    fn handover_digest_sees_swapped_states() {
        let sum = |a: JobState, b: JobState, key: u64| {
            let mut digest = RecordSum::default();
            digest.record(2, 1, &a).unwrap();
            digest.record(2, key, &b).unwrap();
            digest.finish()
        };
        for key in 2..2_000 {
            assert_ne!(
                sum(JobState::Created, JobState::Failed, key),
                sum(JobState::Failed, JobState::Created, key),
                "key {key}"
            );
        }
    }

    fn incident(instance_key: u64) -> Incident {
        Incident {
            key: 999_999,
            instance_key,
            element_instance_key: 1,
            element_id: "t".into(),
            kind: IncidentKind::JobNoRetries,
            redrive: None,
            reason: "r".into(),
            job_key: None,
            created_at: T0,
            state: IncidentState::Active,
            resolved_at: None,
            operation_reference: None,
        }
    }

    #[test]
    fn equal_states_agree_and_now_is_ignored() {
        let a = engine_with(5);
        let b = engine_with(5);
        let mut sa = a.snapshot();
        let sb = b.snapshot();
        sa.now = sa.now.wrapping_add(123_456);
        sa.raft_applied = Some((7, "node-local".to_string()));
        assert_eq!(
            full_engine_digest(&sa).unwrap(),
            full_engine_digest(&sb).unwrap()
        );
        assert_eq!(
            neutral_engine_digest(&sa.state).unwrap(),
            neutral_engine_digest(&sb.state).unwrap()
        );
    }

    /// #5222 review: leaving the end dates out must not move or re-encode
    /// anything else, or [`DIGEST_FORMAT`] would name two encodings. The
    /// reference is the derived encoding of a state that has no dates.
    #[test]
    fn leaving_out_end_dates_keeps_the_encoding_of_format_1() {
        #[derive(serde::Serialize)]
        struct Format1<'a> {
            state: &'a State,
            partition_id: u64,
            next_local: u64,
            num_partitions: u64,
            start_dispatch_rr: u64,
        }
        assert_eq!(DIGEST_FORMAT, 1);
        for instances in [0, 3] {
            let mut snapshot = engine_with(instances).snapshot();
            snapshot.state.ended_elements = Default::default();
            let mut expected = ConsistencyHasher::new();
            expected.update_u64(1);
            let view = Format1 {
                state: &snapshot.state,
                partition_id: snapshot.partition_id,
                next_local: snapshot.next_local,
                num_partitions: snapshot.num_partitions,
                start_dispatch_rr: snapshot.start_dispatch_rr,
            };
            serde_json::to_writer(&mut expected, &view).unwrap();
            assert_eq!(full_engine_digest(&snapshot).unwrap(), expected.finish());
            for instance in snapshot.state.instances.values_mut() {
                instance.ended_at = Some(T0);
            }
            assert_eq!(full_engine_digest(&snapshot).unwrap(), expected.finish());
        }
    }

    #[test]
    fn a_missing_instance_fails_both_digests() {
        let a = engine_with(5).snapshot();
        let b = engine_with(4).snapshot();
        assert_ne!(
            full_engine_digest(&a).unwrap(),
            full_engine_digest(&b).unwrap()
        );
        assert_ne!(
            neutral_engine_digest(&a.state).unwrap(),
            neutral_engine_digest(&b.state).unwrap()
        );
    }

    #[test]
    fn a_changed_job_state_fails_both_digests() {
        let a = engine_with(2);
        let mut b = engine_with(2);
        b.apply_command_at(
            Command::activate_jobs("work", "w", 1, 60_000, T0 + 100),
            T0 + 100,
        )
        .expect("activate");
        let (sa, sb) = (a.snapshot(), b.snapshot());
        assert_ne!(
            full_engine_digest(&sa).unwrap(),
            full_engine_digest(&sb).unwrap()
        );
        assert_ne!(
            neutral_engine_digest(&sa.state).unwrap(),
            neutral_engine_digest(&sb.state).unwrap()
        );
    }

    #[test]
    fn the_neutral_digest_ignores_fields_outside_the_projection() {
        // A field a newer release adds or re-encodes (here: a job's worker
        // string) changes the full digest but not the neutral one.
        let a = engine_with(1).snapshot();
        let mut b = a.clone();
        let (key, job) = b
            .state
            .jobs
            .iter()
            .next()
            .map(|(k, j)| (*k, j.clone()))
            .unwrap();
        let mut job = job;
        job.worker = Some("renamed-by-a-newer-release".into());
        b.state.jobs.insert(key, job);
        assert_ne!(
            full_engine_digest(&a).unwrap(),
            full_engine_digest(&b).unwrap()
        );
        assert_eq!(
            neutral_engine_digest(&a.state).unwrap(),
            neutral_engine_digest(&b.state).unwrap()
        );
    }

    #[test]
    fn the_kind_follows_the_releases() {
        assert_eq!(
            EngineDigestKind::for_releases("1.2.0", "1.2.0"),
            EngineDigestKind::Full
        );
        assert_eq!(
            EngineDigestKind::for_releases("1.2.0", "1.3.0"),
            EngineDigestKind::Neutral
        );
    }

    /// Time of both engine digests over one million instances, each parked on
    /// a job (reported in the PR for #4332). Run by hand:
    /// `cargo test --release --features serde --lib digest_cost -- --ignored --nocapture`.
    #[test]
    #[ignore = "measurement: builds a million-job engine"]
    #[allow(
        clippy::disallowed_methods,
        reason = "a hand-run measurement reads the wall clock and its size from the environment"
    )]
    fn digest_cost_on_a_million_jobs() {
        let build = std::time::Instant::now();
        let n: u64 = std::env::var("NANO_DIGEST_JOBS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_000_000);
        // Driving a million commands through the engine is far slower than
        // the digest; replicate one instance and its job under fresh keys.
        let mut snapshot = engine_with(1).snapshot();
        let (ik, instance) = snapshot
            .state
            .instances
            .iter()
            .next()
            .map(|(k, v)| (*k, v.clone()))
            .unwrap();
        let (jk, job) = snapshot
            .state
            .jobs
            .iter()
            .next()
            .map(|(k, v)| (*k, v.clone()))
            .unwrap();
        for i in 1..n {
            let (mut inst, mut j) = (instance.clone(), job.clone());
            inst.key = ik + 2 * n + i;
            j.key = jk + 4 * n + i;
            j.instance_key = inst.key;
            snapshot.state.instances.insert(inst.key, inst);
            snapshot.state.jobs.insert(j.key, j);
        }
        assert_eq!(snapshot.state.jobs.len() as u64, n);
        eprintln!("built {n} instances + jobs in {:?}", build.elapsed());
        let start = std::time::Instant::now();
        let full = full_engine_digest(&snapshot).unwrap();
        eprintln!("full engine digest: {:?} ({full:032x})", start.elapsed());
        let start = std::time::Instant::now();
        let neutral = neutral_engine_digest(&snapshot.state).unwrap();
        eprintln!(
            "neutral engine digest: {:?} ({neutral:032x})",
            start.elapsed()
        );
    }
}
