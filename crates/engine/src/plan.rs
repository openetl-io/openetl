use std::collections::{HashMap, HashSet};

use arrow_schema::SchemaRef;
use openetl_normalize::hold::{ColumnHold, HoldConfig, Limits, Show, Why};
use openetl_normalize::naming::{Namer, Naming, RESERVED_PREFIX, TABLE_KEY, reserved};
use openetl_normalize::{Identity, Infinity, Policy, TypeOptions};
use openetl_proto::engine::v1::{
    EdgeDirection, Held, HeldMode, SchemaPolicy, StartJobRequest, StreamPlan, sink_plan,
};

use crate::error::JobError;
use crate::ipc;
use crate::known;
use crate::layout::Layout;
use crate::mesh::MeshPlan;
use crate::quarantine::Quarantine;
use crate::remote::Remote;
use crate::transform::{Input, Route, Transform};
use crate::watermark::EventTime;

/// A validated StartJobRequest. Its streams are the destination's: with a
/// transform, its outputs, and `transform` has the streams it reads.
#[derive(Debug)]
pub struct Plan {
    pub generation: u64,
    pub first_epoch: u64,
    pub streams: Vec<String>,
    /// Each stream's destination table.
    pub tables: Vec<String>,
    pub naming: Naming,
    pub policy: Policy,
    /// Each stream's.
    pub types: Vec<TypeOptions>,
    /// Each stream's schema in the restored checkpoint.
    pub restored: Vec<Option<SchemaRef>>,
    /// Each stream's declared logical types, under source names.
    pub declared: Vec<Option<SchemaRef>>,
    pub identities: Vec<Identity>,
    /// Each stream's: whether it gets `_openetl_deleted`.
    pub soft_deletes: Vec<bool>,
    /// Each stream's: whether it's a changelog.
    pub changelog: Vec<bool>,
    /// Each stream's: whether the destination replaces its table with what
    /// each read writes. False with a transform.
    pub overwrite: Vec<bool>,
    /// Each stream's: the operator whose state keeps the version that holds
    /// each of its record IDs, at the writer lanes.
    pub versions: Vec<Option<String>>,
    /// Each stream's: the columns its versions' hashes leave out.
    pub volatile: Vec<std::sync::Arc<[String]>>,
    pub quarantine: Option<std::sync::Arc<Quarantine>>,
    /// Batches skip shaping, for measuring the boundary.
    pub passthrough: bool,
    /// One edge per lane, in lane order.
    pub inbound: Vec<EdgePlan>,
    pub sink: Sink,
    pub writer_lanes: usize,
    pub key_groups: u32,
    /// The key groups the lanes and writer lanes own, and so which writer
    /// lane each lane feeds.
    pub layout: Layout,
    /// The key groups of each of the attempt's lanes that an exchange into
    /// keyed lanes sends to, from the first of `senders()`: every engine's,
    /// with a mesh. A keyed lane owns its lane's.
    pub attempt_lanes: Vec<std::ops::RangeInclusive<u32>>,
    /// Each stream's exchange before the writer, if it has one: its rows go
    /// to the writer lanes owning their key groups, not from their lane to
    /// its writer lane.
    pub exchanges: Vec<Option<Exchange>>,
    /// Each stream's: only rows whose key's group is in this range, first to
    /// last, pass, for a redo of one writer lane's part of an epoch.
    pub keep: Vec<Option<(u32, u32)>>,
    /// By stream: a stateful statement writes it, a group window's or
    /// `OVER`'s. Its `keep` then takes the statement's input rows by the
    /// groups of its operator's keys, before the exchange into keyed lanes,
    /// which keep the state of those key groups alone.
    pub windowed: Vec<bool>,
    /// Each stream's holds; None where it holds nothing.
    pub holds: Vec<Option<HoldConfig>>,
    /// Each stream's replay of released holds.
    pub replays: Vec<Option<ReplayPlan>>,
    /// Where held values go; set if any stream holds.
    pub held_url: Option<String>,
    /// A SQL transform, whose inputs the inbound edges carry.
    pub transform: Option<TransformJob>,
    /// Where each stream's schema is decided, when several engines run the
    /// attempt; None: here.
    pub remote: Option<std::sync::Arc<Remote>>,
    /// The attempt's index of the first lane, which names quarantine files;
    /// the engine whose first lane is the attempt's first replays released
    /// holds.
    pub first_lane: usize,
    /// The attempt's index of the first writer lane, and its writer lanes,
    /// which name held files.
    pub first_writer_lane: usize,
    pub attempt_writer_lanes: usize,
    /// Where stateful operators keep state, and what the restored record
    /// names of it.
    pub state: StatePlan,
    /// The attempt.
    pub job: String,
    /// The attempt's engines, where several run it: their exchanges send
    /// rows to the attempt's writer lanes, in whichever engine.
    pub mesh: Option<MeshPlan>,
    /// Where set, a transform's streams pass through to their outputs by a
    /// probe of it, not as they are.
    #[cfg(test)]
    pub probe: Option<crate::stage::Probe>,
    #[cfg(test)]
    pub lanes: crate::dataflow::Lanes,
    /// Called as an owner follows the remote owner, between taking the
    /// remote version and publishing it to its lanes.
    #[cfg(test)]
    pub park_follow: crate::dataflow::Park,
    /// A lane returns a batch that needed no change without checking that
    /// the owner's version is the one it shaped by, as before it did.
    #[cfg(test)]
    pub no_recheck: bool,
}

/// A job's state: where its stateful operators keep it, if it has any,
/// and the snapshots of the restored record, by operator.
#[derive(Debug, Default)]
pub struct StatePlan {
    pub job: Option<std::sync::Arc<crate::state::JobState>>,
    pub restored: Vec<(String, openetl_state::Snapshot)>,
    /// Each stateful operator's keyed lanes report the steps of its
    /// watermark that their rows met in each epoch.
    pub record_steps: bool,
    /// A redo's, by operator: the steps of a stateful operator's watermark
    /// in the epoch it redoes.
    pub steps: HashMap<String, std::sync::Arc<crate::watermark::Met>>,
    /// A redo's: what its keyed lanes hold of the rows that wait for its
    /// barrier.
    pub deferred: crate::watermark::Deferred,
}

/// A job's SQL transform: the streams it reads, which the inbound edges
/// carry, and the outputs each feeds.
#[derive(Debug)]
pub struct TransformJob {
    pub sql: std::sync::Arc<Transform>,
    pub inputs: Vec<InputPlan>,
    /// By input: the outputs it feeds, as indexes into Plan::streams, and
    /// how.
    pub routes: Vec<Vec<(usize, Route)>>,
    /// Where the outputs' records go that the engine can't take.
    pub quarantine: Option<std::sync::Arc<Quarantine>>,
    /// By output: where a lane that takes it from others starts its
    /// watermark, the least of the streams it's written from; None where
    /// one of them has no event time, so it has no watermark.
    pub floors: Vec<Option<i64>>,
}

/// A stream a transform reads: what its rows are typed by.
#[derive(Debug)]
pub struct InputPlan {
    pub name: String,
    pub identity: Identity,
    /// Under source names.
    pub declared: Option<SchemaRef>,
    /// As the restored checkpoint reported it: under source names, with
    /// logical types.
    pub restored: Option<SchemaRef>,
    pub types: TypeOptions,
    pub changelog: bool,
    pub event_time: Option<EventTime>,
    /// The columns that the hash of a row read again leaves out.
    pub volatile: std::sync::Arc<[String]>,
}

/// Held values to patch in, a chunk after each of the stream's barriers.
#[derive(Debug, Clone, Default)]
pub struct ReplayPlan {
    /// Below the held URL.
    pub files: Vec<String>,
    /// Where to start: a file's index in files, and its row.
    pub file: usize,
    pub row: u64,
    pub still_held: u64,
    /// Destination names.
    pub columns: HashSet<String>,
    /// By column, the index in files of the first file its values held
    /// whole are read from, and the first its held cells are; the first
    /// file, for a column without one.
    pub first: HashMap<String, usize>,
    pub first_cells: HashMap<String, usize>,
    pub chunk_rows: u64,
    /// Released column holds whose values go to a new version.
    pub versioned: Vec<ColumnHold>,
}

fn firsts(by: &HashMap<String, u32>) -> HashMap<String, usize> {
    by.iter().map(|(c, i)| (c.clone(), *i as usize)).collect()
}

/// Patch rows per chunk, by default.
const CHUNK_ROWS: u64 = 50_000;

/// What a held cell shows, as `field` gives it.
fn show(field: &str, h: Option<&Held>) -> Result<Show, JobError> {
    let Some(h) = h else { return Ok(Show::Null) };
    let value = Some(h.value.clone()).filter(|v| !v.is_empty());
    Ok(
        match known::enumeration(&format!("{field}.mode"), h.mode)? {
            HeldMode::Unspecified | HeldMode::Null => Show::Null,
            HeldMode::Value => value.map_or(Show::Null, Show::Value),
            HeldMode::Last => Show::Last(value),
        },
    )
}

fn holds(s: &StreamPlan) -> Result<(Option<HoldConfig>, Option<ReplayPlan>), JobError> {
    let Some(h) = &s.holds else {
        return Ok((None, None));
    };
    let bad = |what: String| JobError::config(format!("stream {}: holds: {what}", s.name));
    if s.primary_key.is_empty() {
        return Err(bad("only a keyed stream holds columns".into()));
    }
    let column_holds = |cs: &[openetl_proto::engine::v1::ColumnHold]| column_holds(&s.name, cs);
    let holding = column_holds(&h.holding)?;
    let limits = h.limits.as_ref().map_or_else(Limits::default, |l| Limits {
        not_null: l.not_null.iter().cloned().collect(),
        unholdable: l.unholdable.iter().cloned().collect(),
        fixed: l.fixed.iter().cloned().collect(),
        columns: l.columns as usize,
        max_columns: l.max_columns as usize,
    });
    let field = format!("stream {}: holds", s.name);
    let config = HoldConfig {
        cells: h.cells,
        show: show(&format!("{field}.held"), h.held.as_ref())?,
        columns: h
            .columns
            .iter()
            .map(|(c, held)| {
                Ok((
                    c.clone(),
                    show(&format!("{field}.columns[{c}]"), Some(held))?,
                ))
            })
            .collect::<Result<_, JobError>>()?,
        groups: h.groups.iter().map(|g| g.columns.clone()).collect(),
        holding,
        discarded: h.discarded.iter().cloned().collect(),
        limits,
    };
    let replay = match &h.replay {
        Some(r) => Some((r, column_holds(&r.versioned)?)),
        None => None,
    };
    let replay = replay.map(|(r, versioned)| {
        let from = r.from.unwrap_or_default();
        ReplayPlan {
            files: r.files.clone(),
            file: from.file as usize,
            row: from.row,
            still_held: from.still_held,
            columns: r.columns.iter().cloned().collect(),
            first: firsts(&r.first),
            first_cells: firsts(&r.first_cells),
            chunk_rows: match r.chunk_rows {
                0 => CHUNK_ROWS,
                n => n,
            },
            versioned,
        }
    });
    Ok((Some(config), replay))
}

#[derive(Debug)]
pub enum Sink {
    /// A Go sink in the runner, fed by an edge per writer lane, in order,
    /// each carrying every stream.
    Runner {
        edges: Vec<EdgePlan>,
        /// By edge, each stream's index on it.
        out_index: Vec<Vec<u32>>,
    },
    Parquet {
        url: String,
        /// Keeps its files apart from other pipelines' under the url.
        pipeline: String,
    },
    /// Parquet staged below url for a destination connector to load, in
    /// each epoch's dir if it isn't empty.
    Staged {
        url: String,
        dir: String,
    },
    Discard,
}

/// An exchange by key group before a stream's writer, which needs every row
/// of a primary key on one writer lane: a partitioning by some of the key's
/// columns meets that need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exchange {
    /// The columns whose values' key group sends a row, as indexes into the
    /// stream's primary key.
    pub key: Vec<usize>,
}

impl Exchange {
    /// Checks a stream's exchange against its key: the columns are some of
    /// the key's, each once.
    fn of(s: &StreamPlan) -> Result<Option<Self>, JobError> {
        let Some(e) = &s.exchange else {
            return Ok(None);
        };
        let mut key = Vec::with_capacity(e.columns.len());
        for c in &e.columns {
            match s.primary_key.iter().position(|k| k == c) {
                Some(i) if !key.contains(&i) => key.push(i),
                _ => {
                    return Err(JobError::config(format!(
                        "stream {} is exchanged by {:?}, which aren't columns of its primary key {:?}, each once",
                        s.name, e.columns, s.primary_key
                    )));
                }
            }
        }
        if key.is_empty() {
            return Err(JobError::config(format!(
                "stream {} is exchanged by no columns",
                s.name
            )));
        }
        Ok(Some(Exchange { key }))
    }

    /// Its columns, of a stream's key columns as its batches name them.
    pub fn columns(&self, key: &[String]) -> Vec<String> {
        self.key
            .iter()
            .filter_map(|&i| key.get(i).cloned())
            .collect()
    }
}

#[derive(Debug)]
pub struct EdgePlan {
    pub id: String,
    /// Indexes into Plan::streams, in the edge's order.
    pub streams: Vec<usize>,
}

impl Plan {
    pub fn from_request(req: StartJobRequest) -> Result<Plan, JobError> {
        known::requires("the job", &req.requires).map_err(JobError::config)?;
        if req.generation == 0 || req.first_epoch == 0 {
            return Err(JobError::config("generation and first_epoch start at 1"));
        }
        if req.streams.is_empty() {
            return Err(JobError::config("the job has no streams"));
        }
        if let Some(s) = req
            .streams
            .iter()
            .chain(&req.outputs)
            .find(|s| reserved(&s.name))
        {
            return Err(JobError::config(format!(
                "stream {:?}: names that start with {RESERVED_PREFIX} are OpenETL's own",
                s.name
            )));
        }
        let (lanes, writer_lanes) = (req.lanes.max(1) as usize, req.writer_lanes.max(1) as usize);
        if writer_lanes > lanes {
            return Err(JobError::config(format!(
                "{writer_lanes} writer lanes for {lanes} lanes"
            )));
        }
        if req.key_groups != 0 && !req.key_groups.is_power_of_two() {
            return Err(JobError::config(format!(
                "{} key groups, not a power of two",
                req.key_groups
            )));
        }
        let key_groups = match req.key_groups {
            0 => 256,
            n => n,
        };
        let mesh = MeshPlan::of(&req, lanes, writer_lanes)?;
        let layout = match &mesh {
            Some(m) => Layout::meshed(key_groups, &m.parts(), m.engine),
            None => Layout::new(key_groups, lanes, writer_lanes),
        }
        .map_err(JobError::config)?;
        if req.passthrough && req.transform.is_some() {
            return Err(JobError::config(
                "a passthrough job leaves batches as they came, and can't transform them",
            ));
        }
        let transform = check_transform(&req)?;
        // A stateful statement's keyed lanes take its stream from every lane
        // of the attempt: those of this engine, or with a mesh, every
        // engine's. A redo runs one engine, whatever its first lane.
        let windowed = transform
            .as_ref()
            .is_some_and(|t| t.statements.iter().any(|s| s.keyed.is_some()));
        let meshed = mesh.as_ref().is_some_and(|m| m.engines.len() > 1);
        let part = (req.first_lane != 0 && !req.state_read_only)
            || (req.attempt_writer_lanes as usize) > writer_lanes;
        if windowed && part && !meshed {
            return Err(JobError::config(
                "transform.sql has a statement with state, as a group window or OVER, whose keyed lanes take its stream from every lane of the attempt: a part of an attempt runs it only in a mesh of the attempt's engines",
            ));
        }
        // The attempt's lanes' key groups, from its first lane: every
        // engine's, with a mesh.
        let attempt_lanes = match &mesh {
            Some(m) => (0..m.engines.len())
                .map(|e| Layout::meshed(key_groups, &m.parts(), e).map(|l| l.lanes().to_vec()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(JobError::config)?
                .concat(),
            None => layout.lanes().to_vec(),
        };
        let versioned: HashSet<&str> = req
            .streams
            .iter()
            .map(|s| s.versions_operator.as_str())
            .filter(|o| !o.is_empty())
            .collect();
        let mut restored_state = Vec::with_capacity(req.restored_snapshots.len());
        for s in &req.restored_snapshots {
            let known = versioned.contains(s.operator.as_str())
                || transform.as_ref().is_some_and(|t| t.keeps(&s.operator));
            if !known {
                return Err(JobError::config(format!(
                    "the checkpoint names state of operator {:?}, which no statement of transform.sql computes, and which the pipeline's version didn't drop: \
                     the operator's ID changed without a new version of the pipeline, as when the source changes the type of a column a group window, OVER or a dedupe keeps, \
                     or when an engine of another release describes the operator otherwise and names no alias that keeps its state. \
                     Reset the streams the statement reads to drop that state and build it again from a new read: openetl reset --stream STREAM NAME",
                    s.operator
                )));
            }
            restored_state.push(crate::state::snapshot(s)?);
        }
        let operators = transform.as_ref().map_or(0, |t| t.operators().count());
        let state_job = match (operators + versioned.len(), req.state_url.as_str()) {
            (0, _) => None,
            (_, "") if operators == 0 => {
                return Err(JobError::config(
                    "a stream keeps the versions of its records, and the job has no state URL to keep them at",
                ));
            }
            (_, "") => {
                return Err(JobError::config(
                    "transform.sql has a statement with state, as a group window or OVER, and the job has no state URL to keep it at",
                ));
            }
            (n, url) => {
                let state = crate::state::JobState::open(
                    url,
                    req.state_read_only,
                    n,
                    req.limits.as_ref().map_or(0, |l| l.memory_bytes),
                    key_groups,
                    req.state_pending_bytes,
                    req.limits
                        .as_ref()
                        .filter(|l| !l.scratch_dir.is_empty())
                        .map(|l| crate::state::Scratch {
                            dir: l.scratch_dir.clone().into(),
                            bytes: l.scratch_bytes,
                        })
                        .as_ref(),
                )?;
                // The streams' versions share one pool, sized by the key
                // groups of this engine's writer lanes, which keep them.
                let attempt = (req.attempt_writer_lanes as usize).max(writer_lanes) as u64;
                let first = req.first_writer_lane as u64;
                let upto = |w: u64| (w * u64::from(key_groups)).div_ceil(attempt);
                let groups = upto(first + writer_lanes as u64).saturating_sub(upto(first));
                let versions = versioned.iter().map(|o| o.to_string()).collect();
                let groups = u32::try_from(groups).unwrap_or(key_groups);
                Some(std::sync::Arc::new(state.pooled(versions, groups)))
            }
        };
        let sinks = match transform {
            Some(_) => &req.outputs,
            None => &req.streams,
        };
        if let Some(s) = sinks.iter().find(|s| s.event_time.is_some()) {
            return Err(JobError::config(format!(
                "stream {} has event time, which only a stream a transform reads has",
                s.name
            )));
        }
        let mut index = HashMap::new();
        let mut restored = Vec::with_capacity(sinks.len());
        let mut declared = Vec::with_capacity(sinks.len());
        let mut exchanges = Vec::with_capacity(sinks.len());
        for (i, s) in sinks.iter().enumerate() {
            if s.name.is_empty() || index.insert(s.name.as_str(), i).is_some() {
                return Err(JobError::config(format!(
                    "stream name {:?} is empty or repeated",
                    s.name
                )));
            }
            exchanges.push(Exchange::of(s)?);
            if let Some(r) = &s.key_groups
                && (s.primary_key.is_empty() || r.first > r.last || r.last >= key_groups)
            {
                return Err(JobError::config(format!(
                    "stream {} keeps key groups {} to {} of {key_groups}, which needs a primary key and a range within them",
                    s.name, r.first, r.last
                )));
            }
            declared.push(if s.arrow_schema.is_empty() {
                None
            } else {
                let schema = ipc::decode_schema(&s.arrow_schema).map_err(|e| {
                    JobError::config(format!("stream {}: declared schema: {e}", s.name))
                })?;
                openetl_normalize::check_declared(&schema)
                    .map_err(|e| JobError::config(format!("stream {}: {e}", s.name)))?;
                Some(schema)
            });
            restored.push(if s.restored_schema.is_empty() {
                None
            } else {
                Some(ipc::decode_schema(&s.restored_schema).map_err(|e| {
                    JobError::config(format!("stream {}: restored schema: {e}", s.name))
                })?)
            });
        }
        let names: Vec<String> = sinks.iter().map(|s| s.name.clone()).collect();
        let quarantine = match req.quarantine_url.as_str() {
            "" => None,
            url => Some(std::sync::Arc::new(Quarantine::open(url)?)),
        };
        let routes = transform.as_ref().map(|t| t.routes(&names));
        let mut identities: Vec<Identity> = sinks.iter().map(identity).collect();
        // An output's rows keep their stream's sequence: its cursor's values
        // where it passes through, the stage's control columns where a
        // statement writes it, or the stream's read start. One passed
        // through has its stream's declared types, which its held values
        // and a release's patches take.
        for (i, rs) in routes.iter().flatten().enumerate() {
            for &(o, route) in rs {
                let input = identity(&req.streams[i]);
                if route == Route::Pass && !req.streams[i].arrow_schema.is_empty() {
                    let schema = ipc::decode_schema(&req.streams[i].arrow_schema).map_err(|e| {
                        JobError::config(format!("stream {}: declared schema: {e}", names[o]))
                    })?;
                    declared[o] = Some(schema);
                }
                identities[o] = match route {
                    Route::Pass => input,
                    Route::Statement(_) | Route::Keyed(_) => Identity {
                        stream: names[o].clone(),
                        key: identities[o].key.clone(),
                        cursor: None,
                        read_start: input.read_start,
                    },
                };
            }
        }
        let soft_deletes = sinks.iter().map(|s| s.soft_deletes).collect();
        let mut versions = Vec::with_capacity(sinks.len());
        for s in sinks {
            versions.push(match s.versions_operator.as_str() {
                "" => None,
                _ if s.primary_key.is_empty() || s.cursor_field.is_empty() || s.changelog => {
                    return Err(JobError::config(format!(
                        "stream {} keeps the versions of its records, which needs a primary key and a cursor, and no changelog",
                        s.name
                    )));
                }
                op => Some(op.to_owned()),
            });
        }
        let volatile = sinks
            .iter()
            .map(|s| s.volatile_columns.as_slice().into())
            .collect();
        let changelog = sinks.iter().map(|s| s.changelog).collect();
        let overwrite = sinks
            .iter()
            .map(|s| s.overwrite && transform.is_none())
            .collect();
        let naming = req.naming.map_or_else(Naming::default, |n| Naming {
            keep_source: n.keep_source_names,
            max_len: n.max_length as usize,
        });
        let policy = match known::enumeration("schema_policy", req.schema_policy)? {
            SchemaPolicy::Unspecified | SchemaPolicy::AllowAll => Policy::AllowAll,
            SchemaPolicy::AllowColumns => Policy::AllowColumns,
            SchemaPolicy::Block => Policy::Block,
            SchemaPolicy::IgnoreNew => Policy::IgnoreNew,
        };
        let infinity = match req.unfit_infinity {
            true => Infinity::Unfit,
            false => Infinity::Clamp,
        };
        let types = sinks
            .iter()
            .map(|s| TypeOptions {
                infinity,
                nanoseconds: s.nanosecond_timestamps,
            })
            .collect();
        let mut namer = Namer::new(naming);
        let refuse = |stream: &str, table: &str| {
            JobError::config(format!(
                "stream {stream}: table {table:?} starts with {RESERVED_PREFIX}, and names that do are OpenETL's own: give the stream another table in destination.tables"
            ))
        };
        // A table the pipeline names comes first, and replaces a restored one.
        for s in sinks {
            if !s.table.is_empty() && reserved(&s.table) {
                return Err(refuse(&s.name, &s.table));
            }
            if !s.table.is_empty() && !namer.keep(&s.name, &s.table) {
                return Err(JobError::config(format!(
                    "stream {}: table {:?} is another stream's",
                    s.name, s.table
                )));
            }
        }
        for ((name, schema), s) in names.iter().zip(&restored).zip(sinks) {
            if !s.table.is_empty() {
                continue;
            }
            if let Some(table) = schema.as_ref().and_then(|s| s.metadata().get(TABLE_KEY)) {
                if reserved(table) {
                    return Err(refuse(name, table));
                }
                if !namer.keep(name, table) {
                    return Err(JobError::config(format!(
                        "stream {name}: its restored table {table:?} belongs to another stream"
                    )));
                }
            }
        }
        for name in &names {
            let table = naming.base(name);
            if namer.get(name).is_none() && reserved(&table) {
                return Err(refuse(name, &table));
            }
        }
        let tables: Vec<String> = names.iter().map(|n| namer.name(n)).collect();
        let sink = req
            .sink
            .and_then(|s| s.sink)
            .ok_or_else(|| JobError::config("the job has no sink"))?;
        match &sink {
            sink_plan::Sink::Runner(_) => {}
            sink_plan::Sink::Parquet(p) => {
                openetl_formats::check(&p.url, &tables)
                    .map_err(|e| JobError::config(e.to_string()))?;
            }
            sink_plan::Sink::Staged(_) | sink_plan::Sink::Discard(_) => {}
        }

        let inbound_index: HashMap<&str, usize> = match transform {
            Some(_) => req
                .streams
                .iter()
                .enumerate()
                .map(|(i, s)| (s.name.as_str(), i))
                .collect(),
            None => index.clone(),
        };
        let mut ids = HashSet::new();
        let mut inbound: Vec<Option<EdgePlan>> = (0..lanes).map(|_| None).collect();
        let mut outbound: Vec<Option<EdgePlan>> = (0..writer_lanes).map(|_| None).collect();
        for e in &req.edges {
            if e.id.is_empty() || !ids.insert(e.id.as_str()) {
                return Err(JobError::config(format!(
                    "edge id {:?} is empty or repeated",
                    e.id
                )));
            }
            let direction: EdgeDirection =
                known::enumeration(&format!("edge {}: direction", e.id), e.direction)?;
            let mut streams = Vec::with_capacity(e.streams.len());
            let index = match direction {
                EdgeDirection::ToEngine => &inbound_index,
                _ => &index,
            };
            for name in &e.streams {
                let &i = index.get(name.as_str()).ok_or_else(|| {
                    JobError::config(format!("edge {} names unknown stream {name:?}", e.id))
                })?;
                if streams.contains(&i) {
                    return Err(JobError::config(format!(
                        "edge {} names stream {name:?} twice",
                        e.id
                    )));
                }
                streams.push(i);
            }
            let edge = EdgePlan {
                id: e.id.clone(),
                streams,
            };
            let slots = match direction {
                EdgeDirection::ToEngine => &mut inbound,
                EdgeDirection::FromEngine if !matches!(sink, sink_plan::Sink::Runner(_)) => {
                    return Err(JobError::config(format!(
                        "edge {} leaves the engine but isn't the sink's",
                        e.id
                    )));
                }
                EdgeDirection::FromEngine => &mut outbound,
                EdgeDirection::Unspecified => {
                    return Err(JobError::config(format!("edge {} has no direction", e.id)));
                }
            };
            let Some(slot) = slots.get_mut(e.lane as usize) else {
                return Err(JobError::config(format!(
                    "edge {} is on lane {}, and the job has {} of its kind",
                    e.id,
                    e.lane,
                    slots.len()
                )));
            };
            if slot.replace(edge).is_some() {
                return Err(JobError::config(format!(
                    "two edges on lane {} of the same direction",
                    e.lane
                )));
            }
        }
        let inbound = inbound
            .into_iter()
            .enumerate()
            .map(|(lane, e)| e.ok_or_else(|| JobError::config(format!("lane {lane} has no edge"))))
            .collect::<Result<Vec<_>, _>>()?;
        for (i, s) in req.streams.iter().enumerate() {
            if inbound.iter().any(|e| !e.streams.contains(&i)) {
                return Err(JobError::config(format!(
                    "stream {:?} must arrive on every lane's edge",
                    s.name
                )));
            }
        }
        let sink = match sink {
            sink_plan::Sink::Runner(_) => {
                let edges = outbound
                    .into_iter()
                    .enumerate()
                    .map(|(lane, e)| {
                        e.ok_or_else(|| {
                            JobError::config(format!("the sink has no edge on lane {lane}"))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let mut out_index = Vec::with_capacity(edges.len());
                for edge in &edges {
                    if edge.streams.len() != names.len() {
                        return Err(JobError::config(format!(
                            "the sink's edge {} must carry every stream",
                            edge.id
                        )));
                    }
                    let mut index = vec![0; names.len()];
                    for (pos, &i) in edge.streams.iter().enumerate() {
                        index[i] = pos as u32;
                    }
                    out_index.push(index);
                }
                Sink::Runner { edges, out_index }
            }
            sink_plan::Sink::Parquet(p) => Sink::Parquet {
                url: p.url,
                pipeline: req.pipeline.clone(),
            },
            sink_plan::Sink::Staged(s) => {
                if s.dir.contains('/') || s.dir == "." || s.dir == ".." {
                    return Err(JobError::config(format!(
                        "the staged sink's dir {:?} isn't one path segment",
                        s.dir
                    )));
                }
                Sink::Staged {
                    url: s.url,
                    dir: s.dir,
                }
            }
            sink_plan::Sink::Discard(_) => Sink::Discard,
        };

        let mut holds_ = Vec::with_capacity(sinks.len());
        let mut replays = Vec::with_capacity(sinks.len());
        for st in sinks {
            let (h, r) = holds(st)?;
            holds_.push(h);
            replays.push(r);
        }
        let held_url = Some(req.held_url.clone()).filter(|u| !u.is_empty());
        if holds_.iter().any(Option::is_some) {
            if held_url.is_none() {
                return Err(JobError::config(
                    "streams hold columns, and the job has no held_url",
                ));
            }
            if !matches!(sink, Sink::Runner { .. }) {
                return Err(JobError::config("only a runner sink takes holds"));
            }
        }
        let first_writer_lane = req.first_writer_lane as usize;
        let attempt_writer_lanes = (req.attempt_writer_lanes as usize).max(writer_lanes);
        if first_writer_lane + writer_lanes > attempt_writer_lanes {
            return Err(JobError::config(format!(
                "writer lanes {first_writer_lane} to {} of the attempt's {attempt_writer_lanes}",
                first_writer_lane + writer_lanes - 1
            )));
        }
        let inputs = transform.as_ref().map_or(0, |_| req.streams.len());
        let windowed: Vec<bool> = (0..names.len())
            .map(|o| {
                routes
                    .iter()
                    .flatten()
                    .flatten()
                    .any(|&(to, r)| to == o && matches!(r, Route::Keyed(_)))
            })
            .collect();
        // A stateful statement's keyed lanes give its output to their own
        // writer lanes, whose part of an epoch, which a redo reads again, is
        // of the key groups of the operator's keys.
        if let Some(o) = (0..names.len()).find(|&o| windowed[o] && exchanges[o].is_some()) {
            return Err(JobError::internal(format!(
                "output {} is written by a statement with state, whose keyed lanes give its rows to their own writer lanes, and the job exchanges it again before its writer",
                names[o]
            )));
        }

        let plan = Plan {
            state: StatePlan {
                job: state_job,
                restored: restored_state,
                record_steps: req.record_window_steps && !req.state_read_only,
                steps: window_steps(&req.window_steps)?,
                deferred: crate::watermark::Deferred::new(
                    req.limits.as_ref().map_or(0, |l| l.memory_bytes),
                ),
            },
            job: req.job.clone(),
            mesh,
            remote: req
                .remote_schemas
                .then(|| std::sync::Arc::new(Remote::new(names.len(), inputs))),
            first_lane: req.first_lane as usize,
            first_writer_lane,
            attempt_writer_lanes,
            generation: req.generation,
            first_epoch: req.first_epoch,
            streams: names,
            tables,
            naming,
            policy,
            types,
            restored,
            declared,
            identities,
            soft_deletes,
            versions,
            volatile,
            changelog,
            overwrite,
            passthrough: req.passthrough,
            inbound,
            sink,
            writer_lanes,
            key_groups,
            layout,
            attempt_lanes,
            exchanges,
            keep: sinks
                .iter()
                .map(|s| s.key_groups.as_ref().map(|r| (r.first, r.last)))
                .collect(),
            windowed,
            holds: holds_,
            replays,
            held_url,
            transform: match (transform, routes) {
                (Some(sql), Some(routes)) => {
                    let inputs: Vec<InputPlan> = req
                        .streams
                        .iter()
                        .map(|s| input_plan(s, infinity))
                        .collect::<Result<_, _>>()?;
                    let floors = floors(&inputs, &routes, sinks.len());
                    Some(TransformJob {
                        sql: std::sync::Arc::new(sql),
                        inputs,
                        routes,
                        quarantine: quarantine
                            .as_ref()
                            .map(|q| std::sync::Arc::new(q.below(OUTPUTS_DIR))),
                        floors,
                    })
                }
                _ => None,
            },
            quarantine,
            #[cfg(test)]
            probe: None,
            #[cfg(test)]
            lanes: Default::default(),
            #[cfg(test)]
            park_follow: Default::default(),
            #[cfg(test)]
            no_recheck: false,
        };
        // Version 0 of every stream is its restored schema.
        if let Some(r) = &plan.remote {
            for (s, restored) in plan.restored.iter().enumerate() {
                r.start(false, s, restored.clone());
            }
            for (s, input) in plan
                .transform
                .iter()
                .flat_map(|t| t.inputs.iter())
                .enumerate()
            {
                r.start(true, s, input.restored.clone());
            }
        }
        Ok(plan)
    }
}

impl Plan {
    /// The key groups of stream `s` whose rows its writer lanes take; None
    /// for all, or for a group window's output, which kept them before the
    /// window.
    pub fn kept(&self, s: usize) -> Option<(u32, u32)> {
        self.keep[s].filter(|_| !self.windowed[s])
    }

    /// The writer lanes an exchange sends rows to: the attempt's, with a
    /// mesh, or the engine's.
    pub fn routed_writers(&self) -> usize {
        match &self.mesh {
            Some(_) => self.attempt_writer_lanes,
            None => self.writer_lanes,
        }
    }

    /// The lanes, by their index in the attempt, whose rows an exchange
    /// sends to each writer lane: every lane of the attempt, with a mesh, or
    /// the engine's.
    pub fn senders(&self) -> std::ops::Range<usize> {
        match &self.mesh {
            Some(m) => 0..m.lanes,
            None => self.first_lane..self.first_lane + self.inbound.len(),
        }
    }
}

/// Below the quarantine URL, where a transform's outputs' records go.
const OUTPUTS_DIR: &str = "_outputs";

/// A redo's steps of each group window's watermark, by operator.
fn window_steps(
    ws: &[openetl_proto::engine::v1::WindowSteps],
) -> Result<HashMap<String, std::sync::Arc<crate::watermark::Met>>, JobError> {
    let mut out = HashMap::new();
    for w in ws {
        let mut lanes = Vec::with_capacity(w.lanes.len());
        for l in &w.lanes {
            let kg = l.key_groups.unwrap_or_default();
            let mut splits = HashMap::new();
            for s in &l.splits {
                if s.places.len() != s.watermarks.len() {
                    return Err(JobError::internal(format!(
                        "operator {}'s steps of split {:?} have {} places and {} watermarks",
                        w.operator,
                        s.split,
                        s.places.len(),
                        s.watermarks.len()
                    )));
                }
                let steps = s.places.iter().copied().zip(s.watermarks.iter().copied());
                splits.insert(s.split.clone(), steps.collect());
            }
            lanes.push((kg.first, kg.last, splits));
        }
        let met = crate::watermark::Met::new(lanes)
            .map_err(|e| JobError::internal(format!("operator {}'s steps: {e}", w.operator)))?;
        out.insert(w.operator.clone(), std::sync::Arc::new(met));
    }
    Ok(out)
}

/// Each of `outputs` outputs' floor: the least of the floors of the inputs
/// that feed it; None where one of them has no event time, or none does.
fn floors(
    inputs: &[InputPlan],
    routes: &[Vec<(usize, Route)>],
    outputs: usize,
) -> Vec<Option<i64>> {
    (0..outputs)
        .map(|o| {
            let mut floor = None;
            for (input, routes) in inputs.iter().zip(routes) {
                if !routes.iter().any(|&(to, _)| to == o) {
                    continue;
                }
                let f = input.event_time.as_ref()?.floor;
                floor = Some(floor.map_or(f, |g: i64| g.min(f)));
            }
            floor
        })
        .collect()
}

fn identity(s: &StreamPlan) -> Identity {
    Identity {
        stream: s.name.clone(),
        key: s.primary_key.clone(),
        cursor: Some(s.cursor_field.clone()).filter(|c| !c.is_empty()),
        read_start: s.read_start_micros,
    }
}

/// A transform's input stream, as its rows are typed.
fn input_plan(s: &StreamPlan, infinity: Infinity) -> Result<InputPlan, JobError> {
    let bad = |what: &str, e: String| JobError::config(format!("stream {}: {what}: {e}", s.name));
    let declared = match s.arrow_schema.is_empty() {
        true => None,
        false => {
            let schema = ipc::decode_schema(&s.arrow_schema)
                .map_err(|e| bad("declared schema", e.to_string()))?;
            openetl_normalize::check_declared(&schema)
                .map_err(|e| JobError::config(format!("stream {}: {e}", s.name)))?;
            Some(schema)
        }
    };
    let restored = match s.restored_schema.is_empty() {
        true => None,
        false => {
            let r = ipc::decode_schema(&s.restored_schema)
                .map_err(|e| bad("restored schema", e.to_string()))?;
            Some(crate::transform::as_read(&r))
        }
    };
    Ok(InputPlan {
        name: s.name.clone(),
        identity: identity(s),
        declared,
        restored,
        types: TypeOptions {
            infinity,
            nanoseconds: s.nanosecond_timestamps,
        },
        changelog: s.changelog,
        event_time: s
            .event_time
            .as_ref()
            .map(EventTime::of)
            .transpose()
            .map_err(|e| bad("event time", e))?,
        volatile: s.volatile_columns.as_slice().into(),
    })
}

/// Checks a job's outputs and transform against each other and its
/// streams, and plans its SQL. A job without them has none.
fn check_transform(req: &StartJobRequest) -> Result<Option<Transform>, JobError> {
    let t = match (&req.transform, req.outputs.is_empty()) {
        (None, true) => return Ok(None),
        (None, false) => return Err(JobError::config("the job has outputs and no transform")),
        (Some(_), true) => return Err(JobError::config("the transform has no outputs")),
        (Some(t), false) => t,
    };
    if t.sql.trim().is_empty() {
        return Err(JobError::config("the transform has no SQL"));
    }
    for s in &req.streams {
        if s.soft_deletes
            || s.holds.is_some()
            || s.exchange.is_some()
            || !s.table.is_empty()
            || !s.versions_operator.is_empty()
        {
            return Err(JobError::config(format!(
                "stream {} is a transform's input, and has the destination's settings, \
                 which are its outputs'",
                s.name
            )));
        }
    }
    let mut outputs = HashSet::new();
    for o in &req.outputs {
        if o.name.is_empty() || !outputs.insert(o.name.as_str()) {
            return Err(JobError::config(format!(
                "output name {:?} is empty or repeated",
                o.name
            )));
        }
        if !o.arrow_schema.is_empty() || !o.cursor_field.is_empty() || o.read_start_micros != 0 {
            return Err(JobError::config(format!(
                "output {} has a declared schema, a cursor or a read start, which only streams have",
                o.name
            )));
        }
    }
    let mut expected = HashSet::new();
    for e in &t.expected_outputs {
        if !outputs.contains(e.name.as_str()) || !expected.insert(e.name.as_str()) {
            return Err(JobError::config(format!(
                "expected output {:?} isn't an output, or is repeated",
                e.name
            )));
        }
        if !e.arrow_schema.is_empty() {
            ipc::decode_schema(&e.arrow_schema).map_err(|err| {
                JobError::config(format!("expected output {}: schema: {err}", e.name))
            })?;
        }
    }
    let mut operators = HashSet::new();
    for id in &t.operators {
        if id.is_empty() || !operators.insert(id.as_str()) {
            return Err(JobError::config(format!(
                "operator ID {id:?} is empty or repeated"
            )));
        }
    }
    let inputs = req
        .streams
        .iter()
        .map(Input::of)
        .collect::<Result<Vec<_>, _>>()?;
    let mut planned = Transform::plan(&t.sql, inputs)?;
    planned.check(t, &req.outputs)?;
    planned.adopt(t)?;
    Ok(Some(planned))
}

/// Columns a stream holds whole, as the protocol carries them.
pub fn column_holds(
    stream: &str,
    cs: &[openetl_proto::engine::v1::ColumnHold],
) -> Result<Vec<ColumnHold>, JobError> {
    let bad = |what: String| JobError::config(format!("stream {stream}: holds: {what}"));
    let mut out = Vec::with_capacity(cs.len());
    for c in cs {
        let delivered = match c.delivered.is_empty() {
            true => None,
            false => {
                let schema = ipc::decode_schema(&c.delivered)
                    .map_err(|e| bad(format!("column {}: {e}", c.column)))?;
                let [f] = schema.fields().iter().collect::<Vec<_>>()[..] else {
                    return Err(bad(format!("column {}: not one field", c.column)));
                };
                Some(f.as_ref().clone())
            }
        };
        out.push(ColumnHold {
            column: c.column.clone(),
            delivered,
            reason: c.reason.clone(),
            why: why(
                &format!("stream {stream}: holds: column {}: cause.kind", c.column),
                c.cause.as_ref(),
            )?,
            source: String::new(),
        });
    }
    Ok(out)
}

fn why(field: &str, c: Option<&openetl_proto::engine::v1::HoldCause>) -> Result<Why, JobError> {
    use openetl_proto::engine::v1::hold_cause::Kind;
    let Some(c) = c else { return Ok(Why::Unknown) };
    Ok(match known::enumeration(field, c.kind)? {
        Kind::Policy => Why::Policy(c.policy.clone()),
        Kind::Refused => Why::Refused,
        Kind::Fixed => Why::Fixed,
        Kind::ColumnLimit => Why::Full,
        Kind::Group => Why::Group(c.with.clone()),
        Kind::Unspecified => Why::Unknown,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;
    use openetl_proto::engine::v1::{
        DiscardSink, Edge, ExpectedOutput, ParquetSink, RunnerSink, SinkPlan, StagedSink,
        StateSnapshot, StreamPlan, Transform,
    };
    use prost::Message as _;

    /// An exchange by these columns before the writer.
    pub(crate) fn exchange_by(columns: &[&str]) -> Option<openetl_proto::engine::v1::Exchange> {
        Some(openetl_proto::engine::v1::Exchange {
            columns: columns.iter().map(|c| c.to_string()).collect(),
        })
    }

    fn edge(id: &str, dir: EdgeDirection, streams: &[&str]) -> Edge {
        Edge {
            id: id.into(),
            direction: dir as i32,
            streams: streams.iter().map(|s| s.to_string()).collect(),
            lane: 0,
        }
    }

    pub(crate) fn request(streams: &[&str]) -> StartJobRequest {
        StartJobRequest {
            pipeline: "p".into(),
            job: "j".into(),
            generation: 1,
            first_epoch: 1,
            streams: streams
                .iter()
                .map(|s| StreamPlan {
                    name: s.to_string(),
                    ..Default::default()
                })
                .collect(),
            edges: vec![
                edge("in", EdgeDirection::ToEngine, streams),
                edge(
                    "out",
                    EdgeDirection::FromEngine,
                    &streams.iter().rev().copied().collect::<Vec<_>>(),
                ),
            ],
            sink: Some(SinkPlan {
                sink: Some(sink_plan::Sink::Runner(RunnerSink {})),
            }),
            limits: None,
            restored_snapshots: Vec::new(),
            naming: None,
            quarantine_url: String::new(),
            schema_policy: 0,
            unfit_infinity: false,
            passthrough: false,
            held_url: String::new(),
            lanes: 0,
            writer_lanes: 0,
            key_groups: 0,
            outputs: Vec::new(),
            transform: None,
            remote_schemas: false,
            first_lane: 0,
            first_writer_lane: 0,
            attempt_writer_lanes: 0,
            mesh: None,
            state_url: String::new(),
            state_read_only: false,
            record_window_steps: false,
            window_steps: Vec::new(),
            state_pending_bytes: None,
            requires: Vec::new(),
            release: String::new(),
        }
    }

    pub(crate) fn parquet_request(streams: &[&str], url: &str) -> StartJobRequest {
        let mut req = request(streams);
        req.edges.pop();
        req.sink = Some(SinkPlan {
            sink: Some(sink_plan::Sink::Parquet(ParquetSink { url: url.into() })),
        });
        req
    }

    #[test]
    fn holds_need_a_key_a_held_url_and_a_runner_sink() {
        let holding = |req: &mut StartJobRequest| {
            req.streams[0].primary_key = vec!["id".into()];
            req.streams[0].holds = Some(openetl_proto::engine::v1::HoldPlan {
                cells: true,
                ..Default::default()
            });
            req.held_url = "file:///tmp/held".into();
        };
        let mut req = request(&["a", "b"]);
        holding(&mut req);
        let p = Plan::from_request(req).unwrap();
        assert!(p.holds[0].as_ref().is_some_and(|h| h.cells) && p.holds[1].is_none());

        let mut req = request(&["a"]);
        holding(&mut req);
        req.held_url.clear();
        assert!(
            Plan::from_request(req)
                .unwrap_err()
                .message
                .contains("held_url")
        );

        let mut req = request(&["a"]);
        holding(&mut req);
        req.streams[0].primary_key.clear();
        assert!(
            Plan::from_request(req)
                .unwrap_err()
                .message
                .contains("keyed")
        );

        let mut req = parquet_request(&["a"], "file:///tmp/p");
        holding(&mut req);
        assert!(
            Plan::from_request(req)
                .unwrap_err()
                .message
                .contains("runner sink")
        );
    }

    #[test]
    fn maps_streams_to_edges() {
        let p = Plan::from_request(request(&["a", "b", "c"])).unwrap();
        assert_eq!(p.inbound.len(), 1);
        assert_eq!(p.inbound[0].streams, vec![0, 1, 2]);
        let Sink::Runner { edges, out_index } = p.sink else {
            panic!("{:?}", p.sink)
        };
        assert_eq!(edges[0].streams, vec![2, 1, 0]);
        assert_eq!(out_index, vec![vec![2, 1, 0]]);
    }

    pub(crate) fn lanes_request(streams: &[&str], lanes: u32, writers: u32) -> StartJobRequest {
        let mut req = request(streams);
        req.lanes = lanes;
        req.writer_lanes = writers;
        req.edges.clear();
        for l in 0..lanes {
            let mut e = edge(&format!("in-{l}"), EdgeDirection::ToEngine, streams);
            e.lane = l;
            req.edges.push(e);
        }
        for w in 0..writers {
            let mut e = edge(&format!("out-{w}"), EdgeDirection::FromEngine, streams);
            e.lane = w;
            req.edges.push(e);
        }
        req
    }

    #[test]
    fn lanes_take_an_edge_each_in_lane_order() {
        let mut req = lanes_request(&["a", "b"], 3, 2);
        req.edges.reverse();
        let p = Plan::from_request(req).unwrap();
        let ids: Vec<_> = p.inbound.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, ["in-0", "in-1", "in-2"]);
        let Sink::Runner { edges, .. } = &p.sink else {
            panic!("{:?}", p.sink)
        };
        let ids: Vec<_> = edges.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, ["out-0", "out-1"]);
        assert_eq!(p.writer_lanes, 2);
        assert_eq!(p.key_groups, 256);
    }

    #[test]
    fn checks_lanes_and_their_edges() {
        let refused = |req: StartJobRequest, what: &str| {
            let e = Plan::from_request(req).unwrap_err().message;
            assert!(e.contains(what), "{e}");
        };
        refused(lanes_request(&["a"], 1, 2), "2 writer lanes for 1 lanes");
        let mut req = lanes_request(&["a"], 2, 1);
        req.edges.remove(1);
        refused(req, "lane 1 has no edge");
        let mut req = lanes_request(&["a"], 2, 2);
        req.edges.pop();
        refused(req, "the sink has no edge on lane 1");
        let mut req = lanes_request(&["a"], 2, 1);
        req.edges[1].lane = 0;
        refused(req, "two edges on lane 0");
        let mut req = lanes_request(&["a"], 2, 1);
        req.edges[1].lane = 5;
        refused(req, "on lane 5");
        let mut req = lanes_request(&["a", "b"], 2, 1);
        req.edges[1].streams.pop();
        refused(req, "must arrive on every lane's edge");
        let mut req = lanes_request(&["a"], 2, 2);
        req.key_groups = 100;
        refused(req, "not a power of two");
    }

    #[test]
    fn type_options_follow_the_job_and_each_stream() {
        let mut req = request(&["a", "b"]);
        req.unfit_infinity = true;
        req.streams[1].nanosecond_timestamps = true;
        let p = Plan::from_request(req).unwrap();
        let q = Infinity::Unfit;
        assert_eq!(
            p.types,
            vec![
                TypeOptions {
                    infinity: q,
                    nanoseconds: false
                },
                TypeOptions {
                    infinity: q,
                    nanoseconds: true
                },
            ]
        );
    }

    #[test]
    fn soft_deletes_are_per_stream() {
        let mut req = request(&["a", "b"]);
        req.streams[1].soft_deletes = true;
        let p = Plan::from_request(req).unwrap();
        assert_eq!(p.soft_deletes, vec![false, true]);
    }

    pub(crate) fn discard_request(streams: &[&str]) -> StartJobRequest {
        let mut req = request(streams);
        req.edges.pop();
        req.sink = Some(SinkPlan {
            sink: Some(sink_plan::Sink::Discard(DiscardSink {})),
        });
        req
    }

    #[test]
    fn names_tables_keeping_restored_names() {
        let mut req = request(&["Users", "users", "1st"]);
        let restored = arrow_schema::Schema::new(Vec::<arrow_schema::Field>::new())
            .with_metadata(HashMap::from([(TABLE_KEY.to_owned(), "users".to_owned())]));
        req.streams[1].restored_schema = crate::ipc::encode_schema(&restored).unwrap();
        let p = Plan::from_request(req).unwrap();
        assert_eq!(p.tables, vec!["users_2", "users", "_1st"]);

        let mut req = request(&["a", "b"]);
        let taken = arrow_schema::Schema::new(Vec::<arrow_schema::Field>::new()).with_metadata(
            HashMap::from([(TABLE_KEY.to_owned(), "_openetl_loads".to_owned())]),
        );
        req.streams[0].restored_schema = crate::ipc::encode_schema(&taken).unwrap();
        assert!(Plan::from_request(req).is_err());
    }

    #[test]
    fn a_named_table_is_used_as_written_and_replaces_a_restored_one() {
        let mut req = request(&["orders", "Users"]);
        req.streams[0].table = "Fct-Orders".to_owned();
        let restored = arrow_schema::Schema::new(Vec::<arrow_schema::Field>::new())
            .with_metadata(HashMap::from([(TABLE_KEY.to_owned(), "orders".to_owned())]));
        req.streams[0].restored_schema = crate::ipc::encode_schema(&restored).unwrap();
        let p = Plan::from_request(req).unwrap();
        assert_eq!(p.tables, vec!["Fct-Orders", "users"]);

        let mut req = request(&["a", "b"]);
        req.streams[0].table = "same".to_owned();
        req.streams[1].table = "same".to_owned();
        assert!(Plan::from_request(req).is_err());

        let mut req = request(&["a"]);
        req.streams[0].table = "_openetl_loads".to_owned();
        assert!(Plan::from_request(req).is_err());
    }

    #[test]
    fn refuses_names_that_start_with_the_reserved_prefix() {
        let refused = |req: StartJobRequest| match Plan::from_request(req) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("planned"),
        };
        for stream in ["_openetl_x", "_OpenETL", "_openetlfoo"] {
            let e = refused(request(&["a", stream]));
            assert!(e.contains("OpenETL's own"), "{stream}: {e}");
        }
        for table in ["_openetl_markers", "_OPENETL_x", "_openetl"] {
            let mut req = request(&["a"]);
            req.streams[0].table = table.to_owned();
            let e = refused(req);
            assert!(e.contains("destination.tables"), "{table}: {e}");
        }
        // A name that becomes one once it's normalized.
        let e = refused(request(&["-openetl"]));
        assert!(e.contains(r#"table "_openetl""#), "{e}");
        let mut req = request(&["-openetl"]);
        req.streams[0].table = "kept".to_owned();
        assert_eq!(Plan::from_request(req).unwrap().tables, ["kept"]);
    }

    #[test]
    fn a_parquet_sink_has_no_outbound_edge() {
        let p = Plan::from_request(parquet_request(&["a", "b"], "file:///tmp/x")).unwrap();
        assert!(matches!(p.sink, Sink::Parquet { url, .. } if url == "file:///tmp/x"));
    }

    pub(crate) fn staged_request(streams: &[&str], url: &str) -> StartJobRequest {
        let mut req = request(streams);
        req.edges.pop();
        req.sink = Some(SinkPlan {
            sink: Some(sink_plan::Sink::Staged(StagedSink {
                url: url.into(),
                dir: String::new(),
            })),
        });
        req
    }

    #[test]
    fn a_staged_sink_has_no_outbound_edge() {
        let p = Plan::from_request(staged_request(&["a", "b"], "s3://bucket/x")).unwrap();
        assert!(matches!(p.sink, Sink::Staged { url, .. } if url == "s3://bucket/x"));
        let mut req = staged_request(&["a", "b"], "s3://bucket/x");
        req.edges
            .push(edge("out", EdgeDirection::FromEngine, &["a", "b"]));
        assert!(Plan::from_request(req).is_err());
    }

    #[test]
    fn a_discard_sink_has_no_outbound_edge() {
        let p = Plan::from_request(discard_request(&["a", "b"])).unwrap();
        assert!(matches!(p.sink, Sink::Discard));
        let mut req = discard_request(&["a", "b"]);
        req.edges
            .push(edge("out", EdgeDirection::FromEngine, &["a", "b"]));
        assert!(Plan::from_request(req).is_err());
    }

    /// Streams a and b, keyed by id, where a statement writes a's
    /// replacement, a, and another writes c from b, which passes through.
    pub(crate) fn transform_request() -> StartJobRequest {
        let mut req = request(&["a", "b"]);
        let declared = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("email", arrow_schema::DataType::Utf8, true),
        ]);
        for s in &mut req.streams {
            s.primary_key = vec!["id".into()];
            s.arrow_schema =
                crate::ipc::encode_schema(&std::sync::Arc::new(declared.clone())).unwrap();
            s.read_start_micros = 7;
        }
        req.streams[1].cursor_field = "id".into();
        req.edges[1].streams = vec!["c".into(), "b".into(), "a".into()];
        req.outputs = ["a", "b", "c"]
            .iter()
            .map(|o| StreamPlan {
                name: o.to_string(),
                table: format!("t_{o}"),
                primary_key: vec!["id".into()],
                ..Default::default()
            })
            .collect();
        let schema = |fields: &[(&str, arrow_schema::DataType)]| {
            let s = arrow_schema::Schema::new(
                fields
                    .iter()
                    .map(|(n, t)| arrow_schema::Field::new(*n, t.clone(), true))
                    .collect::<Vec<_>>(),
            );
            crate::ipc::encode_schema(&std::sync::Arc::new(s)).unwrap()
        };
        req.transform = Some(Transform {
            sql: "INSERT INTO a SELECT id, lower(email) AS email FROM a; INSERT INTO c SELECT id FROM b"
                .into(),
            expected_outputs: vec![
                ExpectedOutput {
                    name: "a".into(),
                    arrow_schema: schema(&[
                        ("id", arrow_schema::DataType::Int64),
                        ("email", arrow_schema::DataType::Utf8),
                    ]),
                    primary_key: vec!["id".into()],
                },
                ExpectedOutput {
                    name: "c".into(),
                    arrow_schema: schema(&[("id", arrow_schema::DataType::Int64)]),
                    primary_key: vec!["id".into()],
                },
            ],
            operators: Vec::new(),
            operator_aliases: Vec::new(),
        });
        req
    }

    #[test]
    fn a_transform_routes_its_streams_to_its_outputs() {
        let p = Plan::from_request(transform_request()).unwrap();
        assert_eq!(p.streams, ["a", "b", "c"]);
        assert_eq!(p.tables, ["t_a", "t_b", "t_c"]);
        assert_eq!(p.inbound[0].streams, [0, 1]);
        let Sink::Runner { edges, .. } = &p.sink else {
            panic!("{:?}", p.sink)
        };
        assert_eq!(edges[0].streams, [2, 1, 0]);
        let t = p.transform.as_ref().unwrap();
        assert_eq!(t.inputs[1].name, "b");
        assert_eq!(t.routes[0], [(0, Route::Statement(0))]);
        assert_eq!(t.routes[1], [(2, Route::Statement(1)), (1, Route::Pass)]);
        // A passed-through stream keeps its cursor; a statement's output
        // takes its sequence from the stage.
        assert_eq!(p.identities[1].cursor.as_deref(), Some("id"));
        assert_eq!(p.identities[2].cursor, None);
        assert_eq!(p.identities[2].read_start, 7);
        // Only b, passed through, has its stream's declared types.
        let declared: Vec<bool> = p.declared.iter().map(Option::is_some).collect();
        assert_eq!(declared, [false, true, false]);
    }

    /// An output holds as a stream without a transform does.
    #[test]
    fn a_transforms_output_holds() {
        let mut req = transform_request();
        req.held_url = "file:///tmp/held".into();
        req.outputs[0].holds = Some(openetl_proto::engine::v1::HoldPlan {
            cells: true,
            ..Default::default()
        });
        let p = Plan::from_request(req).unwrap();
        assert!(p.holds[0].as_ref().is_some_and(|h| h.cells));
        assert!(p.holds[1].is_none() && p.holds[2].is_none());
    }

    #[test]
    fn a_transform_is_checked() {
        let refused = |req: StartJobRequest, what: &str| {
            let e = Plan::from_request(req).unwrap_err();
            assert_eq!(
                e.code,
                openetl_proto::connector::v1::ErrorCode::ConfigInvalid
            );
            assert!(e.message.contains(what), "{} lacks {what:?}", e.message);
        };
        let cases: Vec<(&str, Mutation)> = vec![
            ("outputs and no transform", Box::new(|r| r.transform = None)),
            ("has no outputs", Box::new(|r| r.outputs.clear())),
            (
                "has no SQL",
                Box::new(|r| r.transform.as_mut().unwrap().sql = " ".into()),
            ),
            (
                "stream a is a transform's input",
                Box::new(|r| r.streams[0].table = "t".into()),
            ),
            (
                "stream b is a transform's input",
                Box::new(|r| r.streams[1].exchange = exchange_by(&["id"])),
            ),
            (
                "expected output \"d\" isn't an output",
                Box::new(|r| r.transform.as_mut().unwrap().expected_outputs[1].name = "d".into()),
            ),
            (
                "expected output \"a\" isn't an output, or is repeated",
                Box::new(|r| r.transform.as_mut().unwrap().expected_outputs[1].name = "a".into()),
            ),
            (
                "expected output a: schema",
                Box::new(|r| {
                    r.transform.as_mut().unwrap().expected_outputs[0].arrow_schema = vec![1]
                }),
            ),
            (
                "output name \"b\" is empty or repeated",
                Box::new(|r| r.outputs[2].name = "b".into()),
            ),
            (
                "output c has a declared schema",
                Box::new(|r| r.outputs[2].cursor_field = "id".into()),
            ),
            (
                "operator ID \"op-1\" is empty or repeated",
                Box::new(|r| {
                    let t = r.transform.as_mut().unwrap();
                    t.operators = vec!["op-1".into(), "op-1".into()];
                }),
            ),
            (
                "the runner planned stateful operators op-1, and this engine plans none",
                Box::new(|r| r.transform.as_mut().unwrap().operators = vec!["op-1".into()]),
            ),
            (
                "it isn't one of the operators the statements plan",
                Box::new(|r| {
                    r.transform.as_mut().unwrap().operator_aliases =
                        vec![openetl_proto::engine::v1::OperatorAliases {
                            operator: "window-1".into(),
                            aliases: vec!["window-0".into()],
                        }];
                }),
            ),
            (
                "writes outputs a, and its statements write a, c now",
                Box::new(|r| {
                    r.transform.as_mut().unwrap().expected_outputs.pop();
                }),
            ),
            (
                "output c has primary key (), and its statement gives it (id)",
                Box::new(|r| {
                    r.transform.as_mut().unwrap().expected_outputs.clear();
                    r.outputs[2].primary_key.clear();
                }),
            ),
            (
                "output d is neither written by a statement nor a stream passed through",
                Box::new(|r| {
                    r.outputs.push(StreamPlan {
                        name: "d".into(),
                        ..Default::default()
                    })
                }),
            ),
            (
                "output a is a changelog where its stream a isn't",
                Box::new(|r| r.outputs[0].changelog = true),
            ),
            (
                "transform.sql: 1:",
                Box::new(|r| {
                    let t = r.transform.as_mut().unwrap();
                    t.sql = "INSERT INTO c SELECT count(*) AS n FROM b".into();
                    t.expected_outputs.clear();
                }),
            ),
            (
                "stream b has no known columns",
                Box::new(|r| r.streams[1].arrow_schema.clear()),
            ),
            (
                "the job has no held_url",
                Box::new(|r| {
                    r.outputs[0].holds = Some(openetl_proto::engine::v1::HoldPlan::default());
                }),
            ),
            (
                "only a keyed stream holds columns",
                Box::new(|r| {
                    r.held_url = "file:///tmp/held".into();
                    r.transform.as_mut().unwrap().expected_outputs.clear();
                    r.outputs[0].primary_key.clear();
                    r.transform.as_mut().unwrap().sql =
                        "INSERT INTO a SELECT lower(email) AS email FROM a; INSERT INTO c SELECT id FROM b"
                            .into();
                    r.outputs[0].holds = Some(openetl_proto::engine::v1::HoldPlan::default());
                }),
            ),
            ("can't transform them", Box::new(|r| r.passthrough = true)),
        ];
        for (what, mutate) in cases {
            let mut req = transform_request();
            mutate(&mut req);
            refused(req, what);
        }
    }

    /// An exchange before the writer is by columns of the stream's primary
    /// key, which meet the writer's need for all of them.
    #[test]
    fn an_exchange_is_by_columns_of_the_primary_key() {
        let mut req = request(&["a"]);
        req.streams[0].primary_key = vec!["id".into(), "at".into()];
        req.streams[0].exchange = exchange_by(&["at"]);
        let p = Plan::from_request(req.clone()).unwrap();
        assert_eq!(p.exchanges, [Some(Exchange { key: vec![1] })]);
        assert_eq!(
            p.exchanges[0]
                .as_ref()
                .unwrap()
                .columns(&["ID".into(), "AT".into()]),
            ["AT"]
        );
        for columns in [&[][..], &["x"], &["id", "id"]] {
            req.streams[0].exchange = exchange_by(columns);
            assert!(Plan::from_request(req.clone()).is_err(), "{columns:?}");
        }
    }

    /// A request from a runner that predates outputs: the streams are what
    /// the destination gets, as before.
    #[test]
    fn without_outputs_the_streams_are_the_destinations() {
        let bytes = request(&["a", "b"]).encode_to_vec();
        let req = StartJobRequest::decode(bytes.as_slice()).unwrap();
        assert!(req.outputs.is_empty() && req.transform.is_none());
        let p = Plan::from_request(req).unwrap();
        assert_eq!(p.streams, vec!["a", "b"]);
        assert_eq!(p.tables, vec!["a", "b"]);
    }

    type Mutation = Box<dyn Fn(&mut StartJobRequest)>;

    #[test]
    fn refuses_what_a_newer_release_wrote() {
        use openetl_proto::engine::v1::{ColumnHold, HoldCause, HoldPlan};
        let holds = |r: &mut StartJobRequest, h: HoldPlan| {
            r.streams[0].primary_key = vec!["id".into()];
            r.streams[0].holds = Some(h);
            r.held_url = "file:///tmp/held".into();
        };
        let cases: Vec<(&str, Mutation)> = vec![
            (
                r#"the job requires "x""#,
                Box::new(|r| r.requires = vec!["x".into()]),
            ),
            ("schema_policy is 999", Box::new(|r| r.schema_policy = 999)),
            (
                "edge in: direction is 999",
                Box::new(|r| r.edges[0].direction = 999),
            ),
            (
                "stream a: holds.held.mode is 999",
                Box::new(move |r| {
                    holds(
                        r,
                        HoldPlan {
                            held: Some(Held {
                                mode: 999,
                                value: String::new(),
                            }),
                            ..Default::default()
                        },
                    )
                }),
            ),
            (
                "stream a: holds.columns[c].mode is 999",
                Box::new(move |r| {
                    let mut h = HoldPlan::default();
                    h.columns.insert(
                        "c".into(),
                        Held {
                            mode: 999,
                            value: String::new(),
                        },
                    );
                    holds(r, h)
                }),
            ),
            (
                "stream a: holds: column c: cause.kind is 999",
                Box::new(move |r| {
                    holds(
                        r,
                        HoldPlan {
                            holding: vec![ColumnHold {
                                column: "c".into(),
                                cause: Some(HoldCause {
                                    kind: 999,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        },
                    )
                }),
            ),
        ];
        for (want, mutate) in cases {
            let mut req = request(&["a", "b"]);
            mutate(&mut req);
            let err = Plan::from_request(req).unwrap_err();
            assert_eq!(
                err.code,
                openetl_proto::connector::v1::ErrorCode::ConfigInvalid,
                "{want}"
            );
            assert!(err.message.contains(want), "{want}: {}", err.message);
            assert!(err.message.contains("newer version"), "{}", err.message);
        }
    }

    #[test]
    fn rejects_bad_plans() {
        let cases: Vec<(&str, Mutation)> = vec![
            ("generation", Box::new(|r| r.generation = 0)),
            ("no streams", Box::new(|r| r.streams.clear())),
            (
                "repeated stream",
                Box::new(|r| r.streams[1].name = "a".into()),
            ),
            (
                "declared schema",
                Box::new(|r| r.streams[0].arrow_schema = vec![1]),
            ),
            (
                "declared type",
                Box::new(|r| {
                    let s = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                        "x",
                        arrow_schema::DataType::UInt64,
                        true,
                    )]);
                    r.streams[0].arrow_schema = crate::ipc::encode_schema(&s).unwrap();
                }),
            ),
            (
                "restored schema",
                Box::new(|r| r.streams[0].restored_schema = vec![1]),
            ),
            ("two lanes", Box::new(|r| r.lanes = 2)),
            ("two writer lanes", Box::new(|r| r.writer_lanes = 2)),
            (
                "key groups not a power of two",
                Box::new(|r| r.key_groups = 100),
            ),
            ("an edge on lane 1", Box::new(|r| r.edges[0].lane = 1)),
            (
                "exchanged by key group without a key",
                Box::new(|r| r.streams[0].exchange = exchange_by(&["id"])),
            ),
            (
                "more lanes than key groups",
                Box::new(|r| {
                    *r = lanes_request(&["a", "b"], 4, 2);
                    r.key_groups = 2;
                }),
            ),
            (
                "restored snapshot",
                Box::new(|r| {
                    r.restored_snapshots.push(StateSnapshot {
                        operator: "window".into(),
                        ..Default::default()
                    })
                }),
            ),
            ("no sink", Box::new(|r| r.sink = None)),
            (
                "parquet with an outbound edge",
                Box::new(|r| {
                    *r = parquet_request(&["a", "b"], "file:///tmp/x");
                    r.edges
                        .push(edge("out", EdgeDirection::FromEngine, &["a", "b"]));
                }),
            ),
            (
                "parquet URL",
                Box::new(|r| *r = parquet_request(&["a", "b"], "s3://bucket/x")),
            ),
            (
                "parquet directory",
                Box::new(|r| {
                    *r = parquet_request(&["a", "b/c"], "file:///tmp/x");
                    r.naming = Some(openetl_proto::engine::v1::Naming {
                        keep_source_names: true,
                        max_length: 0,
                    });
                }),
            ),
            (
                "unknown stream",
                Box::new(|r| r.edges[0].streams.push("z".into())),
            ),
            (
                "stream fed twice",
                Box::new(|r| r.edges.push(edge("in2", EdgeDirection::ToEngine, &["a"]))),
            ),
            (
                "stream not fed",
                Box::new(|r| r.edges[0].streams.pop().map(drop).unwrap_or(())),
            ),
            (
                "partial sink edge",
                Box::new(|r| r.edges[1].streams.pop().map(drop).unwrap_or(())),
            ),
            (
                "other outbound",
                Box::new(|r| r.edges.push(edge("x", EdgeDirection::FromEngine, &[]))),
            ),
            ("no direction", Box::new(|r| r.edges[0].direction = 0)),
            ("repeated edge", Box::new(|r| r.edges[1].id = "in".into())),
        ];
        for (name, mutate) in cases {
            let mut req = request(&["a", "b"]);
            mutate(&mut req);
            let err = Plan::from_request(req).unwrap_err();
            assert_eq!(
                err.code,
                openetl_proto::connector::v1::ErrorCode::ConfigInvalid,
                "{name}"
            );
        }
    }
}
