//! The group-window operator: `tumble`, `hop` and `session` windows over a
//! stream's event time, keyed by the group keys, with their accumulators
//! in state through [`StateBackend`].
//!
//! Its input is the statement's: the columns it reads of the stream's
//! rows, which run the row-wise steps before the window. A row goes to
//! each window its event time falls in. A window's state is a value under
//! its group keys and start: its accumulators, how many times its row has
//! been given, and the values of the row the output has now, if it has
//! one, which a delete of the row gives again. A session's is a value
//! under its group keys: every session the keys have open or kept.
//!
//! The watermark goes by [`Operator::advance`]: `t` means every row whose
//! event time is before `t` has come, in microseconds. A window closes once
//! the watermark reaches its end, and a session once it passes its last
//! row's time and the gap: its row is given then, if it passes HAVING.
//! Timers close windows. With allowed lateness, a closed window's state is
//! kept until the watermark reaches its end plus the lateness: a row for it
//! until then gives its row again, as an upsert, or a delete where it no
//! longer passes HAVING, and a session it merges away gives a delete. A row
//! all of whose windows are past that, or whose event time is null, is
//! late and quarantined. `i64::MAX` is the end of input: every window
//! closes.
//!
//! A window is gone once the watermark has passed its end plus the
//! lateness in force then, and stays gone when the lateness changes: the
//! floor, in each key group, is the latest the group's watermark less the
//! lateness has been, and a window that ends at or before it is gone, as
//! is a session whose end, its last row's time plus the gap, is before
//! it. A row of either is late, and a gone session is dropped when its
//! key's sessions are next read. A row that would give a session its
//! start is late too where its own time plus the gap is before the floor:
//! the start could be a gone session's, whose row the output keeps. With
//! a lateness that never changes, the floor is the watermark less the
//! lateness; after a raise it holds where the old lateness had it, until
//! the watermark less the new one passes it. A window takes the lateness
//! in force when it closes, which its expiry timer is set by: one that
//! fires before a raised lateness has passed is set again. State keeps
//! the floor as the horizon of an operator of its own in the window's
//! layer, which keeps nothing else, so it's in every snapshot, by key
//! group, whether or not any window is left.
//!
//! Output rows are keyed by `window_start` and the group keys: an insert
//! the first time, then updates; each has an ID and a seq from its key and
//! how many times it has been given, so a replay gives the same rows.
//!
//! Where it drops repeats, a row it has taken comes again, as a read gives
//! rows again, and isn't taken twice: a row is a repeat while a window it
//! went to is kept, of one record ID and one hash of its stream's row, so
//! another version of a row with its ID is a row of its own. A tumbling or hopping window keeps each row's in a set
//! under the floor's operator, to expire once its last window is gone,
//! which the floor says, as its windows do. A session keeps its rows' in
//! the key's sessions, and they go with the session.

pub(crate) mod accumulate;
pub(crate) mod codec;
pub(crate) mod steps;
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use openetl_normalize::{Cause, Code, Control, Typed, key_groups, render_row};
use openetl_sql::{GroupWindow, Window};
use openetl_state::{KeyRef, OperatorId, StateBackend};
use twox_hash::XxHash3_128;

use self::accumulate::{Acc, Spec, passes};
use self::codec::{Value, take};
use crate::error::JobError;

/// Timers asked of state at once.
const TIMERS: usize = 1024;

const CLOSE: u8 = 0;
const EXPIRE: u8 = 1;

/// A window's state.
#[derive(Clone, Debug, PartialEq)]
struct State {
    /// How many times its row has been given.
    emitted: u32,
    /// The output has its row now.
    visible: bool,
    /// While it's visible, the aggregates' values of the row the output
    /// has, which a delete of it gives again; empty otherwise.
    shown: Vec<Option<Value>>,
    /// While it's visible, the end that row has: a session's moves as it
    /// grows.
    shown_end: i64,
    accs: Vec<Acc>,
}

/// The layout of a window's state, and of a key's sessions, which each
/// value carries. The operator's ID doesn't cover it, so an engine may write
/// another and read both.
const LAYOUT: u8 = 2;
/// A key's sessions as LAYOUT has them, each followed by its rows' record
/// IDs and values' hashes: where the operator drops repeats.
const SESSIONS_SEEN: u8 = 0x80 | LAYOUT;

/// A row as repeats go: its record ID, then the hash of its stream's row,
/// big-endian.
pub(crate) type Seen = [u8; 24];

impl State {
    fn new(specs: &[Spec]) -> Self {
        Self {
            emitted: 0,
            visible: false,
            shown: Vec::new(),
            shown_end: 0,
            accs: specs.iter().map(Acc::new).collect(),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.emitted.to_be_bytes());
        out.push(u8::from(self.visible));
        if self.visible {
            for v in &self.shown {
                codec::encode(v.as_ref(), out);
            }
            out.extend_from_slice(&self.shown_end.to_be_bytes());
        }
        for a in &self.accs {
            a.encode(out);
        }
    }

    fn decode(specs: &[Spec], buf: &mut &[u8]) -> Result<Self, String> {
        let emitted = u32::from_be_bytes(take(buf)?);
        let [visible] = take::<1>(buf)?;
        let mut shown = Vec::new();
        let mut shown_end = 0;
        if visible == 1 {
            for _ in specs {
                shown.push(codec::decode(buf)?);
            }
            shown_end = i64::from_be_bytes(take(buf)?);
        }
        let mut accs = Vec::with_capacity(specs.len());
        for _ in specs {
            accs.push(Acc::decode(buf)?);
        }
        Ok(Self {
            emitted,
            visible: visible == 1,
            shown,
            shown_end,
            accs,
        })
    }

    /// The values a delete of its row gives: those of the row the output
    /// has, which its steps took once.
    fn deleted(&self, specs: &[Spec]) -> Vec<Option<Value>> {
        match self.visible {
            true => self.shown.clone(),
            false => self
                .accs
                .iter()
                .zip(specs)
                .map(|(a, spec)| a.value(spec).ok().flatten())
                .collect(),
        }
    }

    fn merge(&mut self, other: State) {
        for (a, b) in self.accs.iter_mut().zip(other.accs) {
            a.merge(b);
        }
    }
}

/// What a row of record ID `id` and hash `hash` is as repeats go.
pub(crate) fn seen(id: &[u8], hash: u64) -> Seen {
    let mut s = [0u8; 24];
    s[..id.len().min(16)].copy_from_slice(&id[..id.len().min(16)]);
    s[16..].copy_from_slice(&hash.to_be_bytes());
    s
}

/// A session: its first row's time and its last's plus the gap, and its
/// state. Where the operator drops repeats, what its rows are as repeats
/// go.
#[derive(Clone, Debug, PartialEq)]
struct Session {
    start: i64,
    end: i64,
    state: State,
    seen: BTreeSet<Seen>,
}

/// Adds `from` to `into`, the smaller set to the larger.
fn merge_seen(into: &mut BTreeSet<Seen>, mut from: BTreeSet<Seen>) {
    if from.len() > into.len() {
        std::mem::swap(into, &mut from);
    }
    into.extend(from);
}

/// What a call gave.
#[derive(Default)]
pub struct Out {
    /// The output's rows: under the statement's schema, with IDs, ops and
    /// seqs; None for none.
    pub rows: Option<Typed>,
    /// Rows of the input the operator can't take, with why: late, without
    /// an event time, or failing a step.
    pub rejected: Vec<(usize, String, Cause)>,
    /// Windows whose row can't be given, rendered as JSON, with why: an
    /// aggregate that overflows, or a step after the window that fails.
    pub failed: Vec<(String, String, Cause)>,
}

impl Out {
    pub(crate) fn add(&mut self, other: Out) -> Result<(), JobError> {
        self.rejected.extend(other.rejected);
        self.failed.extend(other.failed);
        self.rows = match (self.rows.take(), other.rows) {
            (None, b) => b,
            (a, None) => a,
            (Some(a), Some(b)) => Some(concat(&a, &b)?),
        };
        Ok(())
    }
}

/// A group window of a statement, on one lane's key groups.
pub struct Operator {
    pub id: OperatorId,
    /// Whose horizon in the window's layer is the floor, in microseconds.
    floor: OperatorId,
    plan: Arc<GroupWindow>,
    /// The statement's place and output, for messages.
    at: String,
    output: String,
    schema: SchemaRef,
    specs: Vec<Spec>,
    key_names: Vec<String>,
    key_types: Vec<DataType>,
    time_type: DataType,
    /// The event time's unit per microsecond: 1, or 1000 for nanoseconds.
    per_micro: i64,
    /// In the event time's unit.
    lateness: i64,
    lateness_micros: i64,
    key_groups: u32,
    /// In microseconds; `i64::MIN` until it advances.
    watermark: i64,
    /// Windows, or sessions, whose state it began keeping, and stopped
    /// keeping, since its caller last took them, and the rows it dropped as
    /// repeats.
    pub opened: u64,
    pub dropped: u64,
    pub repeats: u64,
    /// It drops repeats: its rows come with record IDs that tell a repeat
    /// from a new row, and its stream's read isn't held to its end, which
    /// would keep every row's until then.
    pub drops_repeats: bool,
}

impl Operator {
    /// `at` is where the statement is, `schema` its output's, `lateness`
    /// in microseconds and `key_groups` the pipeline's.
    pub fn new(
        at: openetl_sql::Position,
        plan: Arc<GroupWindow>,
        output: &str,
        schema: SchemaRef,
        lateness: i64,
        key_groups: u32,
    ) -> Result<Self, JobError> {
        let time_type = plan.rows.field(plan.time).data_type().clone();
        let per_micro = match &time_type {
            DataType::Timestamp(TimeUnit::Nanosecond, _) => 1000,
            _ => 1,
        };
        let specs = plan
            .aggregates
            .iter()
            .map(|a| Spec {
                kind: a.kind,
                arg: a.arg.as_ref().map(|e| e.data_type().clone()),
                out: a.data_type.clone(),
            })
            .collect();
        Ok(Self {
            id: STATE,
            floor: OperatorId(STATE.0 ^ 1),
            at: at.to_string(),
            output: output.to_owned(),
            schema,
            specs,
            key_names: plan
                .keys
                .iter()
                .map(|k| plan.rows.field(k.column).name().clone())
                .collect(),
            key_types: plan
                .keys
                .iter()
                .map(|k| plan.rows.field(k.column).data_type().clone())
                .collect(),
            time_type,
            per_micro,
            lateness: lateness.max(0).saturating_mul(per_micro),
            lateness_micros: lateness.max(0),
            key_groups,
            watermark: i64::MIN,
            opened: 0,
            dropped: 0,
            repeats: 0,
            drops_repeats: false,
            plan,
        })
    }

    /// Its watermark in microseconds, if it has advanced.
    pub fn watermark_micros(&self) -> Option<i64> {
        (self.watermark != i64::MIN).then_some(self.watermark)
    }

    /// The watermark `wm`, in microseconds, as far as rows can tell it
    /// apart: without lateness, what a tumbling or hopping window does with
    /// a row or a timer depends only on which windows' ends the watermark
    /// has reached, so it's the first microsecond at or after the latest
    /// end at or before `wm`. Otherwise `wm`.
    pub fn level(&self, wm: i64) -> i64 {
        let (slide, size) = match self.plan.window {
            Window::Tumble { size } => (size, size),
            Window::Hop { slide, size } => (slide, size),
            Window::Session { .. } => return wm,
        };
        if self.lateness != 0 || wm == i64::MIN || wm == i64::MAX {
            return wm;
        }
        let end = wm
            .checked_mul(self.per_micro)
            .and_then(|w| w.checked_sub(size).map(|d| w - d.rem_euclid(slide)));
        end.map_or(wm, |e| self.timer_at(e))
    }

    /// The watermark, in the event time's unit.
    fn watermark(&self) -> i64 {
        self.watermark.saturating_mul(self.per_micro)
    }

    /// A time of the event time's unit, as the microsecond a timer at it
    /// fires at: the first the watermark covers it at.
    fn timer_at(&self, t: i64) -> i64 {
        match self.per_micro {
            1 => t,
            m => t.div_euclid(m) + i64::from(t.rem_euclid(m) != 0),
        }
    }

    fn reason(&self, why: &str) -> String {
        format!("transform.sql {}, writing {}: {why}", self.at, self.output)
    }

    /// The watermark in key group `g`, in the event time's unit: at least
    /// the state's horizon there. A restore can bring a lane groups whose
    /// horizons differ, and each closed its windows up to its own: a
    /// window there whose end that passed is closed, as its timer is gone.
    fn watermark_in<S: StateBackend>(&self, state: &S, g: u32) -> i64 {
        let horizon = state.horizon(self.id, g).saturating_mul(self.per_micro);
        self.watermark().max(horizon)
    }

    /// Takes the state its lane opened. A key group a restore brings a
    /// horizon has its watermark there until the operator's passes it:
    /// its floor moves to that horizon less the lateness where that's
    /// later.
    pub fn open<S: StateBackend>(&self, state: &mut S) {
        for g in 0..self.key_groups {
            let h = state.horizon(self.id, g);
            if h > i64::MIN {
                state.expire_in(self.floor, g, h.saturating_sub(self.lateness_micros));
            }
        }
    }

    /// Where windows in key group `g` stand: its watermark, and its floor,
    /// both in the event time's unit; `i64::MIN` for no floor.
    fn standing<S: StateBackend>(&self, state: &S, g: u32) -> (i64, i64) {
        let floor = state.horizon(self.floor, g).saturating_mul(self.per_micro);
        (self.watermark_in(state, g), floor)
    }

    /// Whether a window that ends at `end`, a time of the event time's
    /// unit, is gone where windows stand as `standing` gave.
    fn gone(&self, end: i64, (watermark, floor): (i64, i64)) -> bool {
        end.saturating_add(self.lateness) <= watermark || (floor > i64::MIN && end <= floor)
    }

    /// Takes a batch of the statement's input: the columns it reads, and
    /// its rows' record IDs and hashes, which it needs where it drops
    /// repeats.
    pub async fn rows<S: StateBackend>(
        &mut self,
        state: &mut S,
        input: &RecordBatch,
        ids: Option<(&FixedSizeBinaryArray, &UInt64Array)>,
    ) -> Result<Out, JobError> {
        let plan = self.plan.clone();
        let (ran, mut out) = steps::before(&plan.input.steps, input, |why| self.reason(why))?;
        let rows = ran.batch;
        if rows.num_rows() == 0 {
            return Ok(out);
        }
        let n = rows.num_rows();
        let seen = match (self.drops_repeats, ids) {
            (false, _) => None,
            (true, Some((ids, hashes))) => Some(self.seen(ids, hashes, &ran.rows)?),
            (true, None) => {
                return Err(JobError::internal(
                    self.reason("rows without their record IDs"),
                ));
            }
        };
        let seen = seen.as_deref();
        // Equal JSON is one key, whatever its spaces or its objects' order,
        // and in one key group, as the exchange before the window has it.
        let key_columns: Vec<ArrayRef> = plan
            .keys
            .iter()
            .map(|g| {
                let c = rows.column(g.column).clone();
                let json = is_json(rows.schema().field(g.column))
                    || input.schema().field_with_name(&g.stream).is_ok_and(is_json);
                match json {
                    true => canonical_json(&c),
                    false => c,
                }
            })
            .collect();
        let key_batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(
                plan.keys
                    .iter()
                    .map(|g| rows.schema().field(g.column).clone())
                    .collect::<Vec<_>>(),
            )),
            key_columns.clone(),
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(|e| JobError::internal(self.reason(&e.to_string())))?;
        let groups = key_groups(&key_batch, &self.key_names, self.key_groups)
            .map_err(|e| JobError::internal(self.reason(&e.to_string())))?;
        let keys: Vec<Vec<u8>> = (0..n)
            .map(|r| {
                let mut k = Vec::new();
                for c in &key_columns {
                    codec::encode(Value::read(c.as_ref(), r).as_ref(), &mut k);
                }
                k
            })
            .collect();
        let times = rows.column(plan.time).clone();
        // Each aggregate's argument and filter, row by row: a row that
        // fails one is quarantined, and the rest are taken.
        let ((args, filters), bad) = self.arguments(&rows)?;
        for (r, why) in bad {
            out.rejected
                .push((ran.rows[r], why, Cause::new(Code::Statement)));
        }
        let mut take: Vec<(usize, i64)> = Vec::with_capacity(n);
        for r in 0..n {
            if out.rejected.iter().any(|(i, ..)| *i == ran.rows[r]) {
                continue;
            }
            match Value::read(times.as_ref(), r) {
                Some(Value::Int(t)) => take.push((r, t)),
                _ => out.rejected.push((
                    ran.rows[r],
                    self.reason("its event time is null"),
                    Cause::new(Code::EventTime),
                )),
            }
        }
        let rows_of = |r: usize| ran.rows[r];
        let emitted = match plan.window {
            Window::Session { gap } => {
                let (emits, mut lists) = self
                    .sessions(
                        state, gap, &take, &groups, &keys, &args, &filters, &rows_of, seen,
                        &mut out,
                    )
                    .await?;
                let (emitted, states) = self.emit_states(emits)?;
                for e in states {
                    if let Some((_, _, list)) = lists
                        .iter_mut()
                        .find(|(g, k, _)| *g == e.group && *k == e.key)
                        && let Some(s) = list.iter_mut().find(|s| s.start == e.start)
                    {
                        s.state.emitted = e.state.emitted;
                        s.state.visible = e.state.visible;
                        s.state.shown = e.state.shown;
                        s.state.shown_end = e.state.shown_end;
                    }
                }
                for (g, k, list) in &lists {
                    self.put_sessions(state, *g, k, list);
                }
                emitted
            }
            _ => {
                let emits = self
                    .windows(
                        state, &take, &groups, &keys, &args, &filters, &rows_of, seen, &mut out,
                    )
                    .await?;
                let (emitted, states) = self.emit_states(emits)?;
                for e in states {
                    state.put(
                        self.id,
                        KeyRef::new(e.group, &slot_key(&e.key, e.start)),
                        self.encode_state(&e.state),
                    );
                }
                emitted
            }
        };
        out.add(emitted)?;
        out.rejected.sort_by_key(|(r, ..)| *r);
        Ok(out)
    }

    /// What each of the rows the steps before the window gave, rows `at` of
    /// the input, is as repeats go, from the input's `ids` and `hashes`.
    fn seen(
        &self,
        ids: &FixedSizeBinaryArray,
        hashes: &UInt64Array,
        at: &[usize],
    ) -> Result<Vec<Seen>, JobError> {
        let unnest = crate::over::unnests(&self.plan.input.steps);
        let mine = crate::over::ids_of(ids, at, unnest)
            .map_err(|e| JobError::internal(self.reason(&e)))?;
        let hashes = hashes.values();
        mine.iter()
            .zip(at)
            .enumerate()
            .map(|(r, (id, &i))| match (id, hashes.get(i)) {
                (Some(id), Some(h)) => Ok(seen(id, *h)),
                _ => Err(JobError::internal(
                    self.reason(&format!("row {r} has no record ID")),
                )),
            })
            .collect()
    }

    /// Whether each of `rows`, a key group and what the row is as repeats
    /// go, is new, keeping it as taken until `last`, the end of its last
    /// window, a time of the event time's unit, is gone.
    async fn fresh<S: StateBackend>(
        &mut self,
        state: &mut S,
        rows: &[(u32, &Seen, i64)],
    ) -> Result<Vec<bool>, JobError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let refs: Vec<KeyRef<'_>> = rows
            .iter()
            .map(|(g, s, _)| KeyRef::new(*g, s.as_slice()))
            .collect();
        let expires: Vec<i64> = rows.iter().map(|(_, _, e)| self.timer_at(*e)).collect();
        let fresh = state
            .insert_new(self.floor, &refs, &vec![i64::MIN; rows.len()], &expires)
            .await
            .map_err(|e| state_error(&e))?;
        self.repeats += fresh.iter().filter(|new| !**new).count() as u64;
        Ok(fresh)
    }

    /// Each aggregate's filter on `rows`, then its argument on the rows
    /// its filter admits: a row an aggregate's filter leaves out never
    /// evaluates its argument. Where one fails on the batch, it's evaluated
    /// row by row, and a row it fails on is given with why: no aggregate
    /// takes it.
    fn arguments(&self, rows: &RecordBatch) -> Result<(Arguments, Vec<(usize, String)>), JobError> {
        let aggregates = self
            .plan
            .aggregates
            .iter()
            .map(|a| (a.arg.as_ref(), a.filter.as_ref()));
        let (args, filters, bad) = steps::arguments(rows, aggregates, &|why| self.reason(why))?;
        Ok(((args, filters), bad.into_iter().collect()))
    }

    /// The starts of a tumbling or hopping window that `t` falls in.
    fn starts(&self, t: i64) -> Vec<i64> {
        match self.plan.window {
            Window::Tumble { size } => vec![t - t.rem_euclid(size)],
            Window::Hop { slide, size } => {
                let mut out = Vec::new();
                let mut s = t - t.rem_euclid(slide);
                while s.checked_add(size).is_some_and(|e| e > t) {
                    out.push(s);
                    match s.checked_sub(slide) {
                        Some(next) => s = next,
                        None => break,
                    }
                }
                out
            }
            Window::Session { .. } => Vec::new(),
        }
    }

    fn size(&self) -> i64 {
        match self.plan.window {
            Window::Tumble { size } | Window::Hop { size, .. } => size,
            Window::Session { gap } => gap,
        }
    }

    /// Tumbling and hopping windows take their rows, but repeats, where
    /// `seen` has what each row is as they go. Gives the windows already
    /// closed that rows reached, to give again and then write back.
    #[allow(clippy::too_many_arguments)]
    async fn windows<S: StateBackend>(
        &mut self,
        state: &mut S,
        take: &[(usize, i64)],
        groups: &[u32],
        keys: &[Vec<u8>],
        args: &[Option<ArrayRef>],
        filters: &[Option<BooleanArray>],
        rows_of: &(dyn Fn(usize) -> usize + Sync),
        seen: Option<&[Seen]>,
        out: &mut Out,
    ) -> Result<Vec<Emit>, JobError> {
        let size = self.size();
        // Each row's windows that aren't gone, the latest last.
        let mut placed: Vec<(usize, Vec<i64>)> = Vec::with_capacity(take.len());
        for &(r, t) in take {
            let at = self.standing(state, groups[r]);
            let mut starts: Vec<i64> = self
                .starts(t)
                .into_iter()
                .filter(|s| !self.gone(s.saturating_add(size), at))
                .collect();
            if starts.is_empty() {
                out.rejected.push((
                    rows_of(r),
                    self.reason("late: its windows closed past their allowed lateness"),
                    Cause::new(Code::Late),
                ));
                continue;
            }
            starts.sort_unstable();
            placed.push((r, starts));
        }
        if let Some(seen) = seen {
            let asked: Vec<(u32, &Seen, i64)> = placed
                .iter()
                .map(|(r, starts)| {
                    let last = starts.last().copied().unwrap_or_default();
                    (groups[*r], &seen[*r], last.saturating_add(size))
                })
                .collect();
            let fresh = self.fresh(state, &asked).await?;
            let mut new = fresh.into_iter();
            placed.retain(|_| new.next().unwrap_or(true));
        }
        // Each window's rows, by its group, keys and start.
        let mut slots: BTreeMap<(u32, Vec<u8>, i64), Vec<usize>> = BTreeMap::new();
        for (r, starts) in placed {
            for s in starts {
                slots
                    .entry((groups[r], keys[r].clone(), s))
                    .or_default()
                    .push(r);
            }
        }
        if slots.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<Vec<u8>> = slots.keys().map(|(_, k, s)| slot_key(k, *s)).collect();
        let refs: Vec<KeyRef<'_>> = slots
            .keys()
            .zip(&names)
            .map(|((g, _, _), n)| KeyRef::new(*g, n))
            .collect();
        let got = state
            .get(self.id, &refs)
            .await
            .map_err(|e| state_error(&e))?;
        let mut again = Vec::new();
        for (((g, k, s), rs), value) in slots.into_iter().zip(got) {
            let end = s.saturating_add(size);
            let fresh = value.is_none();
            let mut st = match value {
                Some(v) => self.decode_state(&v)?,
                None => State::new(&self.specs),
            };
            for &r in &rs {
                for (i, acc) in st.accs.iter_mut().enumerate() {
                    if passes(filters[i].as_ref(), r) {
                        acc.update(args[i].as_deref(), r);
                    }
                }
            }
            let name = slot_key(&k, s);
            let closed = end <= self.watermark_in(state, g);
            // An open window's expiry is set when it closes, by the
            // lateness then.
            if fresh {
                self.opened += 1;
                let timer = match closed {
                    true => EXPIRE,
                    false => CLOSE,
                };
                state.set_timer(
                    self.id,
                    KeyRef::new(g, &timer_key(timer, &k, s)),
                    self.timer_at(match timer {
                        CLOSE => end,
                        _ => end.saturating_add(self.lateness),
                    }),
                );
            }
            match closed {
                true => again.push(Emit {
                    group: g,
                    key: k,
                    start: s,
                    end,
                    state: st,
                    merged: false,
                }),
                false => state.put(self.id, KeyRef::new(g, &name), self.encode_state(&st)),
            }
        }
        Ok(again)
    }

    /// Sessions take their rows, merging as they meet, but repeats, where
    /// `seen` has what each row is as they go: a row a session that holds
    /// its time took. Gives the sessions already closed that rows reached,
    /// to give again, deletes of the sessions they merged away, and each
    /// key's sessions, to write back once they're given.
    #[allow(clippy::too_many_arguments)]
    async fn sessions<S: StateBackend>(
        &mut self,
        state: &mut S,
        gap: i64,
        take: &[(usize, i64)],
        groups: &[u32],
        keys: &[Vec<u8>],
        args: &[Option<ArrayRef>],
        filters: &[Option<BooleanArray>],
        rows_of: &(dyn Fn(usize) -> usize + Sync),
        seen: Option<&[Seen]>,
        out: &mut Out,
    ) -> Result<(Vec<Emit>, Lists), JobError> {
        let mut by_key: BTreeMap<Keys, Vec<(usize, i64)>> = BTreeMap::new();
        for &(r, t) in take {
            by_key
                .entry((groups[r], keys[r].clone()))
                .or_default()
                .push((r, t));
        }
        if by_key.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let refs: Vec<KeyRef<'_>> = by_key.keys().map(|(g, k)| KeyRef::new(*g, k)).collect();
        let got = state
            .get(self.id, &refs)
            .await
            .map_err(|e| state_error(&e))?;
        let mut emits = Vec::new();
        let mut lists = Vec::new();
        for (((g, k), rs), value) in by_key.into_iter().zip(got) {
            let at = self.standing(state, g);
            let w = at.0;
            let mut list = match &value {
                Some(v) => self.decode_sessions(v)?,
                None => Vec::new(),
            };
            // Sessions gone but not yet expired, as after a lowered
            // lateness: no row meets them, and they go without a row.
            let kept = list.len();
            list.retain(|s| !self.gone(s.end.saturating_add(1), at));
            self.dropped += (kept - list.len()) as u64;
            let before: BTreeMap<i64, Session> = list
                .iter()
                .map(|s| {
                    let s = Session {
                        start: s.start,
                        end: s.end,
                        state: s.state.clone(),
                        seen: BTreeSet::new(),
                    };
                    (s.start, s)
                })
                .collect();
            for (r, t) in rs {
                if let Some(seen) = seen
                    && list
                        .iter()
                        .any(|s| s.start <= t && t <= s.end && s.seen.contains(&seen[r]))
                {
                    self.repeats += 1;
                    continue;
                }
                let end = t.saturating_add(gap);
                let meets = |s: &Session| s.start <= end && t <= s.end;
                let (start, last) = list
                    .iter()
                    .filter(|s| meets(s))
                    .fold((t, end), |(a, b), s| (a.min(s.start), b.max(s.end)));
                // A row that gives a session its start, where its own gap
                // is gone, could give it a gone session's start, and so
                // that session's row in the output.
                let starts = list.iter().filter(|s| meets(s)).all(|s| t < s.start);
                if self.gone(last.saturating_add(1), at)
                    || (starts && self.gone(end.saturating_add(1), at))
                {
                    out.rejected.push((
                        rows_of(r),
                        self.reason("late: its session closed past its allowed lateness"),
                        Cause::new(Code::Late),
                    ));
                    continue;
                }
                let mut merged = State::new(&self.specs);
                let mut taken = BTreeSet::new();
                let mut rest = Vec::with_capacity(list.len());
                for s in list {
                    match meets(&s) {
                        true if s.start == start => {
                            merged.emitted = s.state.emitted;
                            merged.visible = s.state.visible;
                            merged.shown = s.state.shown.clone();
                            merged.shown_end = s.state.shown_end;
                            merged.merge(s.state);
                            merge_seen(&mut taken, s.seen);
                        }
                        true => {
                            merged.merge(s.state);
                            merge_seen(&mut taken, s.seen);
                        }
                        false => rest.push(s),
                    }
                }
                for (i, acc) in merged.accs.iter_mut().enumerate() {
                    if passes(filters[i].as_ref(), r) {
                        acc.update(args[i].as_deref(), r);
                    }
                }
                if let Some(seen) = seen {
                    taken.insert(seen[r]);
                }
                rest.push(Session {
                    start,
                    end: last,
                    state: merged,
                    seen: taken,
                });
                rest.sort_by_key(|s| s.start);
                list = rest;
            }
            // Timers of the sessions that changed, and deletes of those
            // merged away; closed sessions that changed give their row
            // again.
            let after: BTreeMap<i64, &Session> = list.iter().map(|s| (s.start, s)).collect();
            self.opened += after.keys().filter(|s| !before.contains_key(s)).count() as u64;
            self.dropped += before.keys().filter(|s| !after.contains_key(s)).count() as u64;
            for (start, old) in &before {
                let same = after
                    .get(start)
                    .is_some_and(|s| s.end == old.end && s.state == old.state);
                if same {
                    continue;
                }
                state.delete_timer(
                    self.id,
                    KeyRef::new(g, &timer_key(CLOSE, &k, *start)),
                    self.timer_at(old.end.saturating_add(1)),
                );
                state.delete_timer(
                    self.id,
                    KeyRef::new(g, &timer_key(EXPIRE, &k, *start)),
                    self.timer_at(old.end.saturating_add(1).saturating_add(self.lateness)),
                );
                if !after.contains_key(start) && old.state.visible {
                    emits.push(Emit {
                        group: g,
                        key: k.clone(),
                        start: old.start,
                        end: old.state.shown_end,
                        state: State {
                            emitted: old.state.emitted,
                            visible: true,
                            shown: old.state.deleted(&self.specs),
                            shown_end: old.state.shown_end,
                            accs: Vec::new(),
                        },
                        merged: true,
                    });
                }
            }
            for s in &list {
                let unchanged = before
                    .get(&s.start)
                    .is_some_and(|o| o.end == s.end && o.state == s.state);
                if unchanged {
                    continue;
                }
                let close = s.end.saturating_add(1);
                let closed = close <= w;
                let (kind, at) = match closed {
                    true => (EXPIRE, close.saturating_add(self.lateness)),
                    false => (CLOSE, close),
                };
                state.set_timer(
                    self.id,
                    KeyRef::new(g, &timer_key(kind, &k, s.start)),
                    self.timer_at(at),
                );
                if closed {
                    emits.push(Emit {
                        group: g,
                        key: k.clone(),
                        start: s.start,
                        end: s.end,
                        state: s.state.clone(),
                        merged: false,
                    });
                }
            }
            lists.push((g, k, list));
        }
        Ok((emits, lists))
    }

    /// Moves the watermark to `t`, in microseconds, if it's later: closes
    /// every window it reaches the end of, giving its row, and forgets
    /// those past their allowed lateness. A group whose state's horizon is
    /// past `t` has fired its timers to there already. It moves the floor
    /// to `t` less the lateness where that's later. Its timers fired, it
    /// moves state's horizon to `t`: state drops what's at or before it.
    pub async fn advance<S: StateBackend>(
        &mut self,
        state: &mut S,
        t: i64,
    ) -> Result<Out, JobError> {
        let mut out = Out::default();
        if t <= self.watermark {
            return Ok(out);
        }
        self.watermark = t;
        state.expire(self.floor, t.saturating_sub(self.lateness_micros));
        loop {
            let timers = state
                .fire(self.id, t, TIMERS)
                .await
                .map_err(|e| state_error(&e))?;
            let more = timers.len() == TIMERS;
            let mut parsed = Vec::with_capacity(timers.len());
            for timer in &timers {
                parsed.push((timer.group, parse_timer(&timer.key)?));
            }
            let emitted = match self.plan.window {
                Window::Session { .. } => self.fire_sessions(state, &parsed).await?,
                _ => self.fire_windows(state, &parsed).await?,
            };
            out.add(emitted)?;
            if !more {
                break;
            }
        }
        state.expire(self.id, t);
        Ok(out)
    }

    async fn fire_windows<S: StateBackend>(
        &mut self,
        state: &mut S,
        timers: &[Fired],
    ) -> Result<Out, JobError> {
        let names: Vec<Vec<u8>> = timers
            .iter()
            .map(|(_, (_, k, s))| slot_key(k, *s))
            .collect();
        let refs: Vec<KeyRef<'_>> = timers
            .iter()
            .zip(&names)
            .map(|((g, _), n)| KeyRef::new(*g, n))
            .collect();
        let got = state
            .get(self.id, &refs)
            .await
            .map_err(|e| state_error(&e))?;
        let mut closing = Vec::new();
        // A window both closes and expires once a watermark passes both.
        let mut gone = BTreeSet::new();
        for (((g, (kind, k, s)), name), value) in timers.iter().zip(&names).zip(got) {
            let Some(value) = value else { continue };
            if gone.contains(name) {
                continue;
            }
            let st = self.decode_state(&value)?;
            let end = s.saturating_add(self.size());
            match self.gone(end, self.standing(state, *g)) {
                true => {
                    state.delete(self.id, KeyRef::new(*g, name));
                    gone.insert(name.clone());
                    self.dropped += 1;
                }
                // It closes, or its expiry came by a lateness since raised.
                false => state.set_timer(
                    self.id,
                    KeyRef::new(*g, &timer_key(EXPIRE, k, *s)),
                    self.timer_at(end.saturating_add(self.lateness)),
                ),
            }
            if *kind == CLOSE {
                closing.push(Emit {
                    group: *g,
                    key: k.clone(),
                    start: *s,
                    end,
                    state: st,
                    merged: false,
                });
            }
        }
        let (out, states) = self.emit_states(closing)?;
        for e in states {
            let name = slot_key(&e.key, e.start);
            if !gone.contains(&name) {
                state.put(
                    self.id,
                    KeyRef::new(e.group, &name),
                    self.encode_state(&e.state),
                );
            }
        }
        Ok(out)
    }

    async fn fire_sessions<S: StateBackend>(
        &mut self,
        state: &mut S,
        timers: &[Fired],
    ) -> Result<Out, JobError> {
        let mut by_key: BTreeMap<Keys, Vec<(u8, i64)>> = BTreeMap::new();
        for (g, (kind, k, s)) in timers {
            by_key.entry((*g, k.clone())).or_default().push((*kind, *s));
        }
        let refs: Vec<KeyRef<'_>> = by_key.keys().map(|(g, k)| KeyRef::new(*g, k)).collect();
        let got = state
            .get(self.id, &refs)
            .await
            .map_err(|e| state_error(&e))?;
        let mut closing = Vec::new();
        let mut lists = Vec::new();
        for (((g, k), fired), value) in by_key.into_iter().zip(got) {
            let Some(value) = value else { continue };
            let at = self.standing(state, g);
            let mut list = self.decode_sessions(&value)?;
            for (kind, start) in fired {
                let Some(i) = list.iter().position(|s| s.start == start) else {
                    continue;
                };
                if kind == CLOSE {
                    closing.push((g, k.clone(), list[i].clone()));
                }
                let end = list[i].end.saturating_add(1);
                match self.gone(end, at) {
                    true => {
                        list.remove(i);
                        self.dropped += 1;
                    }
                    // It closes, or its expiry came by a lateness since
                    // raised, or by an end it has grown past.
                    false => state.set_timer(
                        self.id,
                        KeyRef::new(g, &timer_key(EXPIRE, &k, start)),
                        self.timer_at(end.saturating_add(self.lateness)),
                    ),
                }
            }
            lists.push((g, k, list));
        }
        let emits: Vec<Emit> = closing
            .iter()
            .map(|(g, k, s)| Emit {
                group: *g,
                key: k.clone(),
                start: s.start,
                end: s.end,
                state: s.state.clone(),
                merged: false,
            })
            .collect();
        let (out, states) = self.emit_states(emits)?;
        for e in states {
            if let Some((_, _, list)) = lists
                .iter_mut()
                .find(|(g, k, _)| *g == e.group && *k == e.key)
                && let Some(s) = list.iter_mut().find(|s| s.start == e.start)
            {
                s.state.emitted = e.state.emitted;
                s.state.visible = e.state.visible;
                s.state.shown = e.state.shown;
                s.state.shown_end = e.state.shown_end;
            }
        }
        for (g, k, list) in &lists {
            self.put_sessions(state, *g, k, list);
        }
        Ok(out)
    }

    /// The rows of `windows`: each that passes HAVING as an insert or an
    /// update, and each that the output has but that no longer passes, or
    /// that was merged away, as a delete with the values the output has.
    /// Gives the windows with their counts and visibility updated.
    fn emit_states(&self, windows: Vec<Emit>) -> Result<(Out, Vec<Emit>), JobError> {
        let mut out = Out::default();
        let mut gone = Vec::new();
        let mut live = Vec::new();
        for e in windows {
            match e.merged {
                true => gone.push(e),
                false => live.push(e),
            }
        }
        // Each live window's aggregates; one that doesn't fit keeps its
        // row as it was.
        let mut values: Vec<Vec<Option<Value>>> = Vec::with_capacity(live.len());
        let mut ok = Vec::with_capacity(live.len());
        let mut kept = Vec::new();
        for e in live {
            let mut vs = Vec::with_capacity(self.specs.len());
            let mut why = None;
            for (a, spec) in e.state.accs.iter().zip(&self.specs) {
                match a.value(spec) {
                    Ok(v) => vs.push(v),
                    Err(m) => {
                        why.get_or_insert(m);
                        vs.push(None);
                    }
                }
            }
            match why {
                Some(m) => {
                    let grouped = self.grouped(&[&e], &[vs])?;
                    out.failed.push((
                        render_row(&grouped, 0),
                        self.reason(&m),
                        Cause::new(Code::Aggregate),
                    ));
                    kept.push(e);
                }
                None => {
                    values.push(vs);
                    ok.push(e);
                }
            }
        }
        let refs: Vec<&Emit> = ok.iter().collect();
        let grouped = self.grouped(&refs, &values)?;
        let (ran, failed) = steps::run_rows(&self.plan.steps, grouped.clone(), true)
            .map_err(|e| JobError::internal(self.reason(&e.message)))?;
        let failing: BTreeSet<usize> = failed.iter().map(|(r, _)| *r).collect();
        for (r, why) in &failed {
            out.failed.push((
                render_row(&grouped, *r),
                self.reason(why),
                Cause::new(Code::Statement),
            ));
        }
        let passing: BTreeSet<usize> = ran.rows.iter().copied().collect();
        let mut parts: Vec<(RecordBatch, Vec<(usize, &'static str)>)> = Vec::new();
        let mut updated: Vec<Emit> = Vec::with_capacity(ok.len());
        let mut ups = Vec::with_capacity(ran.rows.len());
        for &r in &ran.rows {
            let op = match ok[r].state.emitted {
                0 => "insert",
                _ => "update",
            };
            ups.push((r, op));
        }
        parts.push((ran.batch, ups));
        let deleted: Vec<usize> = (0..ok.len())
            .filter(|r| !passing.contains(r) && !failing.contains(r) && ok[*r].state.visible)
            .collect();
        if !deleted.is_empty() {
            // The row the output has: its values and its end.
            let rows: Vec<Emit> = deleted
                .iter()
                .map(|&r| {
                    let e = &ok[r];
                    Emit {
                        group: e.group,
                        key: e.key.clone(),
                        start: e.start,
                        end: e.state.shown_end,
                        state: e.state.clone(),
                        merged: false,
                    }
                })
                .collect();
            let refs: Vec<&Emit> = rows.iter().collect();
            let shown: Vec<Vec<Option<Value>>> =
                refs.iter().map(|e| e.state.deleted(&self.specs)).collect();
            let rows = self.grouped(&refs, &shown)?;
            let ran = self.delete_rows(rows)?;
            let dels = ran.rows.iter().map(|&i| (deleted[i], "delete")).collect();
            parts.push((ran.batch, dels));
        }
        let mut gone_parts = Vec::new();
        if !gone.is_empty() {
            let refs: Vec<&Emit> = gone.iter().collect();
            let shown: Vec<Vec<Option<Value>>> =
                gone.iter().map(|e| e.state.shown.clone()).collect();
            let rows = self.grouped(&refs, &shown)?;
            gone_parts.push(self.delete_rows(rows)?);
        }
        let mut batches = Vec::new();
        let mut ids = Vec::new();
        let mut ops: Vec<&str> = Vec::new();
        let mut seqs = Vec::new();
        let mut counts: HashMap<usize, (u32, bool)> = HashMap::new();
        for (batch, rows) in parts {
            for (r, op) in rows {
                let e = &ok[r];
                let n = e.state.emitted + 1;
                ids.extend_from_slice(&self.row_id(e, n));
                ops.push(op);
                seqs.push(i64::from(n));
                counts.insert(r, (n, op != "delete"));
            }
            batches.push(batch);
        }
        for (r, vs) in values.into_iter().enumerate() {
            if counts.get(&r).is_some_and(|(_, visible)| *visible) {
                ok[r].state.shown = vs;
                ok[r].state.shown_end = ok[r].end;
            }
        }
        for ran in gone_parts {
            for &r in &ran.rows {
                let e = &gone[r];
                let n = e.state.emitted + 1;
                ids.extend_from_slice(&self.row_id(e, n));
                ops.push("delete");
                seqs.push(i64::from(n));
            }
            batches.push(ran.batch);
        }
        for (r, mut e) in ok.into_iter().enumerate() {
            if let Some((n, visible)) = counts.get(&r) {
                e.state.emitted = *n;
                e.state.visible = *visible;
                if !*visible {
                    e.state.shown.clear();
                }
            }
            updated.push(e);
        }
        updated.extend(kept);
        let n: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if n > 0 {
            let batch = arrow_select::concat::concat_batches(&self.schema_of(&batches), &batches)
                .map_err(|e| JobError::internal(e.to_string()))?;
            let ids = FixedSizeBinaryArray::try_new(16, ids.into(), None)
                .map_err(|e| JobError::internal(e.to_string()))?;
            out.rows = Some(Typed {
                batch,
                ids,
                control: Control {
                    op: Some(Arc::new(StringArray::from(ops)) as ArrayRef),
                    seq: Some(Arc::new(Int64Array::from(seqs)) as ArrayRef),
                    unchanged: None,
                },
                cells: Vec::new(),
                rejected: Vec::new(),
                rows: None,
            });
        }
        Ok((out, updated))
    }

    /// Deletes' rows of grouped rows that hold what the output's rows were
    /// given from. HAVING doesn't run. An output column that gives the same
    /// value for the same input gives the row's again, which its steps took
    /// before. One that may not, as one that reads `now()`, isn't evaluated
    /// again: a delete is by the output's key, which its window and keys
    /// give, so it's null, or its type's zero where it can't be.
    fn delete_rows(&self, rows: RecordBatch) -> Result<steps::Ran, JobError> {
        steps::deletes(&self.plan.steps, rows).map_err(|e| {
            JobError::internal(self.reason(&format!("a delete of a row it gave: {e}")))
        })
    }

    fn schema_of(&self, batches: &[RecordBatch]) -> SchemaRef {
        batches
            .first()
            .map(RecordBatch::schema)
            .unwrap_or_else(|| self.schema.clone())
    }

    /// The grouped rows of `windows`, with their aggregates' values.
    fn grouped(
        &self,
        windows: &[&Emit],
        values: &[Vec<Option<Value>>],
    ) -> Result<RecordBatch, JobError> {
        let bad = |e: String| JobError::internal(self.reason(&e));
        let n = windows.len();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.plan.grouped.fields().len());
        let bounds = |f: fn(&Emit) -> i64| -> Vec<Option<Value>> {
            windows.iter().map(|e| Some(Value::Int(f(e)))).collect()
        };
        columns.push(codec::build(&self.time_type, &bounds(|e| e.start)).map_err(bad)?);
        columns.push(codec::build(&self.time_type, &bounds(|e| e.end)).map_err(bad)?);
        let mut keys: Vec<Vec<Option<Value>>> = vec![Vec::with_capacity(n); self.key_types.len()];
        for e in windows {
            let mut at = e.key.as_slice();
            for k in &mut keys {
                k.push(codec::decode(&mut at).map_err(bad)?);
            }
        }
        for (k, t) in keys.iter().zip(&self.key_types) {
            columns.push(codec::build(t, k).map_err(bad)?);
        }
        for (i, spec) in self.specs.iter().enumerate() {
            let vs: Vec<Option<Value>> = values.iter().map(|v| v[i].clone()).collect();
            columns.push(codec::build(&spec.out, &vs).map_err(bad)?);
        }
        RecordBatch::try_new_with_options(
            self.plan.grouped.clone(),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(|e| bad(e.to_string()))
    }

    /// An output row's ID: of the operator, the window, and how many times
    /// its row has been given.
    fn row_id(&self, e: &Emit, n: u32) -> [u8; 16] {
        let mut b = Vec::with_capacity(32 + e.key.len());
        b.extend_from_slice(b"openetl.window.v1");
        b.extend_from_slice(&self.id.0.to_be_bytes());
        b.extend_from_slice(&e.group.to_be_bytes());
        b.extend_from_slice(&e.key);
        b.extend_from_slice(&e.start.to_be_bytes());
        b.extend_from_slice(&n.to_be_bytes());
        XxHash3_128::oneshot(&b).to_be_bytes()
    }

    fn encode_state(&self, st: &State) -> Bytes {
        let mut b = vec![LAYOUT];
        st.encode(&mut b);
        Bytes::from(b)
    }

    fn decode_state(&self, v: &[u8]) -> Result<State, JobError> {
        let mut at = v;
        let parsed = take::<1>(&mut at).and_then(|[layout]| match layout {
            LAYOUT => State::decode(&self.specs, &mut at),
            other => Err(format!("a window's state of layout {other}")),
        });
        parsed.map_err(|e| JobError::internal(self.reason(&format!("its state: {e}"))))
    }

    fn decode_sessions(&self, v: &[u8]) -> Result<Vec<Session>, JobError> {
        let mut at = v;
        let parsed = (|| {
            let [layout] = take::<1>(&mut at)?;
            if layout != LAYOUT && layout != SESSIONS_SEEN {
                return Err(format!("a key's sessions of layout {layout}"));
            }
            let n = u32::from_be_bytes(take(&mut at)?);
            let mut out = Vec::new();
            for _ in 0..n {
                let start = i64::from_be_bytes(take(&mut at)?);
                let end = i64::from_be_bytes(take(&mut at)?);
                let state = State::decode(&self.specs, &mut at)?;
                let mut seen = Vec::new();
                if layout == SESSIONS_SEEN {
                    let n = u32::from_be_bytes(take(&mut at)?);
                    for _ in 0..n {
                        seen.push(take::<24>(&mut at)?);
                    }
                }
                out.push(Session {
                    start,
                    end,
                    state,
                    // In order, as they're written: built whole.
                    seen: BTreeSet::from_iter(seen),
                });
            }
            Ok(out)
        })();
        parsed.map_err(|e| JobError::internal(self.reason(&format!("its state: {e}"))))
    }

    fn put_sessions<S: StateBackend>(&self, state: &mut S, g: u32, k: &[u8], list: &[Session]) {
        if list.is_empty() {
            state.delete(self.id, KeyRef::new(g, k));
            return;
        }
        let layout = match self.drops_repeats {
            true => SESSIONS_SEEN,
            false => LAYOUT,
        };
        let mut b = vec![layout];
        b.extend_from_slice(&codec::len32(list.len()).to_be_bytes());
        for s in list {
            b.extend_from_slice(&s.start.to_be_bytes());
            b.extend_from_slice(&s.end.to_be_bytes());
            s.state.encode(&mut b);
            if self.drops_repeats {
                b.extend_from_slice(&codec::len32(s.seen.len()).to_be_bytes());
                for seen in &s.seen {
                    b.extend_from_slice(seen);
                }
            }
        }
        state.put(self.id, KeyRef::new(g, k), Bytes::from(b));
    }
}

/// Each key's sessions, by its group and keys.
type Lists = Vec<(u32, Vec<u8>, Vec<Session>)>;

/// Each aggregate's argument and filter, on some rows.
type Arguments = (Vec<Option<ArrayRef>>, Vec<Option<BooleanArray>>);

/// A key group and group keys.
type Keys = (u32, Vec<u8>);

/// A timer that fired: its key group, and what it does to which window.
type Fired = (u32, (u8, Vec<u8>, i64));

/// A window whose row is given, or a session merged away.
struct Emit {
    group: u32,
    key: Vec<u8>,
    start: i64,
    end: i64,
    state: State,
    /// A session merged into another: its row is deleted.
    merged: bool,
}

/// A window's state's key: its group keys, then its start.
fn slot_key(k: &[u8], start: i64) -> Vec<u8> {
    let mut b = Vec::with_capacity(k.len() + 8);
    b.extend_from_slice(k);
    b.extend_from_slice(&start.to_be_bytes());
    b
}

/// A timer's key: what it does, the window's group keys and its start.
fn timer_key(kind: u8, k: &[u8], start: i64) -> Vec<u8> {
    let mut b = Vec::with_capacity(1 + k.len() + 8);
    b.push(kind);
    b.extend_from_slice(k);
    b.extend_from_slice(&start.to_be_bytes());
    b
}

fn parse_timer(k: &[u8]) -> Result<(u8, Vec<u8>, i64), JobError> {
    let bad = || JobError::internal("a group window's timer that isn't one");
    let (&kind, rest) = k.split_first().ok_or_else(bad)?;
    if rest.len() < 8 {
        return Err(bad());
    }
    let (key, start) = rest.split_at(rest.len() - 8);
    let start = i64::from_be_bytes(start.try_into().map_err(|_| bad())?);
    Ok((kind, key.to_vec(), start))
}

pub(crate) fn is_json(f: &Field) -> bool {
    f.metadata()
        .get(openetl_normalize::EXTENSION_NAME_KEY)
        .map(String::as_str)
        == Some(openetl_normalize::JSON_EXTENSION)
}

/// A JSON column's values as keys take them: one text for equal JSON.
pub(crate) fn canonical_json(a: &ArrayRef) -> ArrayRef {
    let Some(s) = arrow_array::cast::AsArray::as_string_opt::<i32>(a.as_ref()) else {
        return a.clone();
    };
    let out: StringArray = s
        .iter()
        .map(|v| {
            v.map(|t| {
                openetl_normalize::keygroup::canonical_json(t.as_bytes())
                    .unwrap_or_else(|| t.to_owned())
            })
        })
        .collect();
    Arc::new(out)
}

/// A group window's operator in its own state layer, and with its lowest
/// bit flipped, its floor's. The plan's operator ID, which names the layer's
/// directory and snapshots, doesn't enter it, so state kept under one ID
/// reads the same under another that adopts it.
const STATE: OperatorId = OperatorId(2);

fn state_error(e: &openetl_state::Error) -> JobError {
    crate::state::state_error("a group window's state", e)
}

/// `a` then `b`, of one schema.
fn concat(a: &Typed, b: &Typed) -> Result<Typed, JobError> {
    let bad = |e: arrow_schema::ArrowError| JobError::internal(e.to_string());
    let batch = arrow_select::concat::concat_batches(&a.batch.schema(), [&a.batch, &b.batch])
        .map_err(bad)?;
    let ids = arrow_select::concat::concat(&[&a.ids, &b.ids]).map_err(bad)?;
    let pair = |x: &Option<ArrayRef>, y: &Option<ArrayRef>| -> Result<Option<ArrayRef>, JobError> {
        match (x, y) {
            (Some(x), Some(y)) => arrow_select::concat::concat(&[x.as_ref(), y.as_ref()])
                .map(Some)
                .map_err(bad),
            _ => Ok(None),
        }
    };
    Ok(Typed {
        batch,
        ids: arrow_array::cast::AsArray::as_fixed_size_binary(ids.as_ref()).clone(),
        control: Control {
            op: pair(&a.control.op, &b.control.op)?,
            seq: pair(&a.control.seq, &b.control.seq)?,
            unchanged: None,
        },
        cells: Vec::new(),
        rejected: Vec::new(),
        rows: None,
    })
}
