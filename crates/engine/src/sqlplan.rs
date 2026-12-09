//! `openetl-engine plan`: plans a transform's SQL for the control plane,
//! which doesn't link the engine, and for a runner before it starts a job.
//! It reads a request as JSON and writes the answer as JSON. No job runs,
//! and nothing is read but the request.
//!
//! The request:
//!
//! ```json
//! {"sql": "INSERT INTO …",
//!  "streams": [{"name": "public.orders",
//!               "columns": [{"name": "id", "type": "int64"}],
//!               "key": ["id"], "changelog": true, "nanoseconds": false,
//!               "event_time": "created_at"}]}
//! ```
//!
//! A column's type is Arrow's, named as the catalog names it: `int64`,
//! `utf8`, `decimal(10, 2)`, `timestamp[us, tz=UTC]`,
//! `list<item: int64, nullable>`, and `extension<arrow.uuid>` or
//! `extension<arrow.json>` for those logical types. Statements see every
//! column as nullable, as the engine's first half types them, and a stream
//! with `nanoseconds` keeps its timestamps in nanoseconds. `event_time`
//! names the column group windows go by, and `dedupe_retention_us` how long
//! a dedupe that keeps each key's first row remembers a key, in
//! microseconds of event time, the largest int64 for good.
//!
//! A stream can have its columns as Arrow IPC streams holding only a
//! schema, in base64, as a job's start has them: `declared_schema`, in place
//! of `columns`, and `restored_schema`, the schema a sync recorded for it.
//! The recorded columns are the stream's too, with the declared types over
//! them.
//!
//! A request with a member the engine doesn't know is refused. `requires`
//! names behaviors the engine must implement to plan it, for what a member
//! can't say by being there: a request that names one the engine doesn't
//! know is refused, naming those it doesn't know. None are named today.
//!
//! The answer has `statements`, `views`, `notes` and `errors`. Each
//! statement has where its `INSERT` is (`at`, a line and column from 1), its
//! `output`, whether it `replaces` the source stream of that name, its
//! `class` and `tier`, the source streams it reads (`inputs`) and the views
//! (`views`), the output's `columns`, its `arrow_schema` (an Arrow IPC stream
//! holding only the schema, in base64), its `key`, what its operator needs of
//! its input (`need`: the columns whose equal values must be on one lane,
//! null for nothing), the input's columns that reach the output unchanged,
//! each with its name there (`passes`), its stateful operator's ID
//! (`operator`, null for none), the version of the rules its description is
//! written by (`operator_canon`, 0 for none), the description, which the ID
//! hashes (`operator_description`, empty for none), its earlier IDs, whose
//! state is its own (`operator_aliases`), and what that operator keeps
//! (`state`, null for none). A group window's has its `window` (`tumble`, `hop` or
//! `session`), its `size_us` (a tumble's or hop's size, a session's gap) and
//! `slide_us` (a hop's) in microseconds, and by the stream's names its
//! `event_time`, `keys` and `aggregates`, such as `sum(amount)`. `OVER`'s has
//! a null `window`, `size_us` and `slide_us`, its `event_time`, its `keys`,
//! `PARTITION BY`'s columns, and its `functions` with their frames, such as
//! `sum(amount) range unbounded` or `lag(amount, 1)`. A dedupe's has its
//! `event_time` and `keys` as `OVER`'s, which row it keeps (`keep`, `first`
//! or `latest`), a first-row dedupe's `retention_us`, its stream's, null
//! for unbounded, and what it guarantees of a key's repeats (`guarantee`):
//! `exactly_once`, `exactly_once_within` its retention, or null where its
//! stream sets no retention. The others have null `keep`, `retention_us`
//! and `guarantee`. Each error has a `kind`, a `class` and `tier` for a
//! later tier's statement, an `at` unless it isn't about the text, and a
//! `message`.
//!
//! Exit codes: 0 when the SQL planned; 1 when it has errors, which the
//! answer lists; 2 when the call failed (usage, or a request that can't be
//! read), with the reason on stderr.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit};
use base64::Engine as _;
use openetl_normalize::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY};
use openetl_proto::engine::v1::StreamPlan;
use openetl_sql::{Catalog, ErrorKind, Keep, Operator, Position, Statement, Stream, Window};
use serde::{Deserialize, Serialize};

use crate::{ipc, transform};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub sql: String,
    #[serde(default)]
    pub streams: Vec<RequestStream>,
    #[serde(default)]
    pub requires: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestStream {
    /// Its whole name, as the source's catalog lists it.
    pub name: String,
    #[serde(default)]
    pub columns: Vec<RequestColumn>,
    /// The primary key's columns; empty if it has none.
    #[serde(default)]
    pub key: Vec<String>,
    /// Its rows are inserts, updates and deletes of their key, as CDC's are.
    #[serde(default)]
    pub changelog: bool,
    /// Its timestamps keep nanoseconds.
    #[serde(default)]
    pub nanoseconds: bool,
    /// The schema its source declares, in base64, in place of `columns`.
    #[serde(default)]
    pub declared_schema: Option<String>,
    /// The schema a sync recorded for it, in base64.
    #[serde(default)]
    pub restored_schema: Option<String>,
    /// The column of its rows' event time, which group windows go by.
    #[serde(default)]
    pub event_time: Option<String>,
    /// How long a dedupe that keeps each key's first row remembers a key,
    /// in microseconds of event time; the largest int64 for good.
    #[serde(default)]
    pub dedupe_retention_us: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
}

/// What planning gave. With errors, the rest is empty.
#[derive(Debug, Default, Serialize)]
pub struct Answer {
    pub statements: Vec<AnswerStatement>,
    pub views: Vec<AnswerView>,
    pub notes: Vec<AnswerNote>,
    pub errors: Vec<AnswerError>,
}

#[derive(Debug, Serialize)]
pub struct AnswerStatement {
    pub at: At,
    pub output: String,
    pub replaces: bool,
    pub class: &'static str,
    pub tier: u8,
    pub inputs: Vec<String>,
    pub views: Vec<String>,
    pub columns: Vec<AnswerColumn>,
    pub arrow_schema: String,
    pub key: Vec<String>,
    pub need: Option<Vec<String>>,
    pub passes: BTreeMap<String, String>,
    pub operator: Option<String>,
    pub operator_canon: u32,
    pub operator_description: String,
    pub operator_aliases: Vec<String>,
    pub state: Option<AnswerState>,
}

/// What a stateful operator keeps, by the stream's names. Sizes are in
/// microseconds.
#[derive(Debug, Serialize)]
pub struct AnswerState {
    /// A group window's kind; `None` for `OVER`.
    pub window: Option<&'static str>,
    /// A tumble's or hop's size, or a session's gap; `None` for `OVER`.
    pub size_us: Option<i64>,
    /// A hop's slide; `None` for the others.
    pub slide_us: Option<i64>,
    pub event_time: String,
    /// A window's group keys, or `OVER`'s `PARTITION BY`.
    pub keys: Vec<String>,
    /// A group window's.
    pub aggregates: Vec<String>,
    /// `OVER`'s, with their frames, such as `sum(amount) rows unbounded`.
    pub functions: Vec<String>,
    /// A dedupe's: `first` or `latest`.
    pub keep: Option<&'static str>,
    /// A first-row dedupe's retention, from its stream; `None` for
    /// unbounded, and where the stream sets none.
    pub retention_us: Option<i64>,
    /// What a dedupe guarantees of a key's repeats: `exactly_once`, or
    /// `exactly_once_within` its retention; `None` where the stream sets
    /// no retention, which a first-row dedupe needs.
    pub guarantee: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct AnswerView {
    pub name: String,
    pub at: At,
    pub inputs: Vec<String>,
    pub columns: Vec<AnswerColumn>,
    pub key: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct AnswerColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
    pub nullable: bool,
}

#[derive(Debug, Serialize)]
pub struct AnswerNote {
    pub at: At,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct AnswerError {
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<At>,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct At {
    pub line: u64,
    pub column: u64,
}

impl From<Position> for At {
    fn from(p: Position) -> Self {
        At {
            line: p.line,
            column: p.column,
        }
    }
}

/// Plans the request's SQL. Fails only when the request itself is wrong:
/// a type or a requirement it doesn't know, or a catalog the planner
/// refuses.
pub fn plan(req: &Request) -> Result<Answer, String> {
    crate::known::requires("the request", &req.requires)?;
    let mut catalog = Catalog::new();
    for s in &req.streams {
        catalog
            .insert(s.name.clone(), stream(s)?)
            .map_err(|e| e.message)?;
    }
    let planned = match openetl_sql::plan(&req.sql, &catalog)
        .and_then(|p| p.refuse_unless(transform::runs))
    {
        Ok(p) => p,
        Err(errors) => {
            return Ok(Answer {
                errors: errors.iter().map(error).collect(),
                ..Answer::default()
            });
        }
    };
    let mut out = Answer::default();
    for s in &planned.statements {
        out.statements.push(statement(s, &req.streams)?);
    }
    for v in &planned.views {
        out.views.push(AnswerView {
            name: v.name.clone(),
            at: v.at.into(),
            inputs: v.inputs.clone(),
            columns: columns(&v.schema),
            key: v.key.clone(),
        });
    }
    out.notes = planned
        .notes
        .iter()
        .map(|n| AnswerNote {
            at: n.at.into(),
            message: n.message.clone(),
        })
        .collect();
    Ok(out)
}

/// A stream as statements see it.
fn stream(s: &RequestStream) -> Result<Stream, String> {
    let mut fields = Vec::with_capacity(s.columns.len());
    for c in &s.columns {
        let f = field(&c.name, &c.ty)
            .map_err(|e| format!("stream {} column {}: {e}", s.name, c.name))?;
        let f = match f.data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, tz) if s.nanoseconds => f
                .clone()
                .with_data_type(DataType::Timestamp(TimeUnit::Nanosecond, tz.clone())),
            _ => f,
        };
        fields.push(f);
    }
    let ipc_of = |what: &str, b: &Option<String>| -> Result<Vec<u8>, String> {
        match b {
            Some(b) => base64::engine::general_purpose::STANDARD
                .decode(b)
                .map_err(|e| format!("stream {}: its {what} schema: {e}", s.name)),
            None => Ok(Vec::new()),
        }
    };
    if s.declared_schema.is_some() && !fields.is_empty() {
        return Err(format!(
            "stream {} has both columns and a declared schema",
            s.name
        ));
    }
    // As a job's start reads it.
    let plan = StreamPlan {
        name: s.name.clone(),
        arrow_schema: ipc_of("declared", &s.declared_schema)?,
        restored_schema: ipc_of("restored", &s.restored_schema)?,
        nanosecond_timestamps: s.nanoseconds,
        ..StreamPlan::default()
    };
    let read = transform::Input::of(&plan).map_err(|e| e.message)?;
    let declared = (!fields.is_empty()).then(|| Arc::new(Schema::new(fields)));
    let schema =
        transform::merged(read.schema, declared).unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(Stream {
        event_time: s
            .event_time
            .clone()
            .filter(|t| !t.is_empty() && schema.field_with_name(t).is_ok()),
        schema: Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        )),
        key: s.key.clone(),
        changelog: s.changelog,
    })
}

fn statement(s: &Statement, streams: &[RequestStream]) -> Result<AnswerStatement, String> {
    let schema = ipc::encode_schema(&s.schema)
        .map_err(|e| format!("statement at {}: its schema: {e}", s.at))?;
    Ok(AnswerStatement {
        at: s.at.into(),
        output: s.output.clone(),
        replaces: s.replaces,
        class: s.class.code(),
        tier: s.class.tier(),
        inputs: s.inputs.clone(),
        views: s.views.clone(),
        columns: columns(&s.schema),
        arrow_schema: base64::engine::general_purpose::STANDARD.encode(schema),
        key: s.key.clone(),
        need: s.need().map(<[String]>::to_vec),
        passes: s.passes().into_iter().collect(),
        operator: s.operator_id().map(str::to_owned),
        operator_canon: s.operator_identity().map_or(0, |i| i.canon),
        operator_description: s
            .operator_identity()
            .map(|i| i.description.clone())
            .unwrap_or_default(),
        operator_aliases: s
            .operator_identity()
            .map(|i| i.aliases.clone())
            .unwrap_or_default(),
        state: state(s, streams),
    })
}

fn state(s: &Statement, streams: &[RequestStream]) -> Option<AnswerState> {
    let keeps = |event_time: &str, keys: &[String]| AnswerState {
        window: None,
        size_us: None,
        slide_us: None,
        event_time: event_time.to_owned(),
        keys: keys.to_vec(),
        aggregates: Vec::new(),
        functions: Vec::new(),
        keep: None,
        retention_us: None,
        guarantee: None,
    };
    let g = match &s.operator {
        Operator::GroupWindow(g) => g,
        Operator::Over(o) => {
            return Some(AnswerState {
                functions: o.computes.clone(),
                ..keeps(&o.event_time, &o.need)
            });
        }
        Operator::Dedupe(d) => {
            let retention = streams
                .iter()
                .find(|r| r.name == d.input.input)
                .and_then(|r| r.dedupe_retention_us);
            let (keep, retention_us, guarantee) = match (d.keep, retention) {
                (Keep::Latest, _) => ("latest", None, Some("exactly_once")),
                (Keep::First, Some(openetl_state::NEVER)) => ("first", None, Some("exactly_once")),
                (Keep::First, Some(r)) => ("first", Some(r), Some("exactly_once_within")),
                (Keep::First, None) => ("first", None, None),
            };
            return Some(AnswerState {
                keep: Some(keep),
                retention_us,
                guarantee,
                ..keeps(&d.event_time, &d.need)
            });
        }
        Operator::RowWise(_) => return None,
    };
    let per_micro = match g.rows.field(g.time).data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1000,
        _ => 1,
    };
    let (size, slide) = match g.window {
        Window::Tumble { size } => (size, None),
        Window::Hop { slide, size } => (size, Some(slide / per_micro)),
        Window::Session { gap } => (gap, None),
    };
    Some(AnswerState {
        window: Some(g.window.name()),
        size_us: Some(size / per_micro),
        slide_us: slide,
        aggregates: g.computes.clone(),
        ..keeps(&g.event_time, &g.need)
    })
}

fn error(e: &openetl_sql::Error) -> AnswerError {
    let class = match e.kind {
        ErrorKind::LaterTier(c) => Some(c),
        _ => None,
    };
    AnswerError {
        kind: e.kind.code(),
        class: class.map(|c| c.code()),
        tier: class.map(|c| c.tier()),
        at: e.at.map(At::from),
        message: e.message.clone(),
    }
}

fn columns(schema: &SchemaRef) -> Vec<AnswerColumn> {
    schema
        .fields()
        .iter()
        .map(|f| AnswerColumn {
            name: f.name().clone(),
            ty: type_name(f),
            nullable: f.is_nullable(),
        })
        .collect()
}

/// A field of a type named as the catalog names it.
pub fn field(name: &str, ty: &str) -> Result<Field, String> {
    if let Some(ext) = ty
        .strip_prefix("extension<")
        .and_then(|t| t.strip_suffix('>'))
    {
        let dt = match ext {
            openetl_normalize::UUID_EXTENSION => DataType::FixedSizeBinary(16),
            openetl_normalize::JSON_EXTENSION => DataType::Utf8,
            _ => return Err(format!("{ty} isn't a type the engine knows")),
        };
        return Ok(Field::new(name, dt, true).with_metadata(HashMap::from([
            (EXTENSION_NAME_KEY.to_owned(), ext.to_owned()),
            (EXTENSION_METADATA_KEY.to_owned(), String::new()),
        ])));
    }
    Ok(Field::new(name, data_type(ty)?, true))
}

fn data_type(t: &str) -> Result<DataType, String> {
    use DataType as T;
    let unknown = || format!("{t} isn't a type the engine knows");
    Ok(match t {
        "null" => T::Null,
        "bool" => T::Boolean,
        "int8" => T::Int8,
        "int16" => T::Int16,
        "int32" => T::Int32,
        "int64" => T::Int64,
        "uint8" => T::UInt8,
        "uint16" => T::UInt16,
        "uint32" => T::UInt32,
        "uint64" => T::UInt64,
        "float16" => T::Float16,
        "float32" => T::Float32,
        "float64" => T::Float64,
        "utf8" => T::Utf8,
        "large_utf8" => T::LargeUtf8,
        "utf8_view" => T::Utf8View,
        "binary" => T::Binary,
        "large_binary" => T::LargeBinary,
        "binary_view" => T::BinaryView,
        "date32" => T::Date32,
        "date64" => T::Date64,
        "time32[s]" => T::Time32(TimeUnit::Second),
        "time32[ms]" => T::Time32(TimeUnit::Millisecond),
        "time64[us]" => T::Time64(TimeUnit::Microsecond),
        "time64[ns]" => T::Time64(TimeUnit::Nanosecond),
        "month_interval" => T::Interval(IntervalUnit::YearMonth),
        "day_time_interval" => T::Interval(IntervalUnit::DayTime),
        "month_day_nano_interval" => T::Interval(IntervalUnit::MonthDayNano),
        _ => {
            if let Some(rest) = t
                .strip_prefix("timestamp[")
                .and_then(|r| r.strip_suffix(']'))
            {
                let (unit, tz) = match rest.split_once(", tz=") {
                    Some((u, tz)) => (u, Some(tz.into())),
                    None => (rest, None),
                };
                T::Timestamp(unit_of(unit).ok_or_else(unknown)?, tz)
            } else if let Some(n) = t
                .strip_prefix("fixed_size_binary[")
                .and_then(|r| r.strip_suffix(']'))
            {
                T::FixedSizeBinary(n.parse().map_err(|_| unknown())?)
            } else if let Some(ps) = t.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
                let (p, s) = precision_scale(ps).ok_or_else(unknown)?;
                T::Decimal128(p, s)
            } else if let Some(ps) = t
                .strip_prefix("decimal256(")
                .and_then(|r| r.strip_suffix(')'))
            {
                let (p, s) = precision_scale(ps).ok_or_else(unknown)?;
                T::Decimal256(p, s)
            } else if let Some(item) = t.strip_prefix("list<").and_then(|r| r.strip_suffix('>')) {
                T::List(Arc::new(list_item(item).ok_or_else(unknown)?))
            } else if let Some(item) = t
                .strip_prefix("large_list<")
                .and_then(|r| r.strip_suffix('>'))
            {
                T::LargeList(Arc::new(list_item(item).ok_or_else(unknown)?))
            } else {
                return Err(unknown());
            }
        }
    })
}

fn unit_of(u: &str) -> Option<TimeUnit> {
    Some(match u {
        "s" => TimeUnit::Second,
        "ms" => TimeUnit::Millisecond,
        "us" => TimeUnit::Microsecond,
        "ns" => TimeUnit::Nanosecond,
        _ => return None,
    })
}

fn unit_name(u: &TimeUnit) -> &'static str {
    match u {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

fn precision_scale(ps: &str) -> Option<(u8, i8)> {
    let (p, s) = ps.split_once(", ")?;
    Some((p.parse().ok()?, s.parse().ok()?))
}

/// A list's item, as `NAME: TYPE` with `, nullable` if it is.
fn list_item(item: &str) -> Option<Field> {
    let (name, rest) = item.split_once(": ")?;
    let (ty, nullable) = match rest.strip_suffix(", nullable") {
        Some(ty) => (ty, true),
        None => (rest, false),
    };
    Some(field(name, ty).ok()?.with_nullable(nullable))
}

/// The name [`field`] reads back as the field's type.
pub fn type_name(f: &Field) -> String {
    if let Some(ext) = f.metadata().get(EXTENSION_NAME_KEY) {
        return format!("extension<{ext}>");
    }
    data_type_name(f.data_type())
}

fn data_type_name(t: &DataType) -> String {
    use DataType as T;
    match t {
        T::Null => "null".into(),
        T::Boolean => "bool".into(),
        T::Int8 => "int8".into(),
        T::Int16 => "int16".into(),
        T::Int32 => "int32".into(),
        T::Int64 => "int64".into(),
        T::UInt8 => "uint8".into(),
        T::UInt16 => "uint16".into(),
        T::UInt32 => "uint32".into(),
        T::UInt64 => "uint64".into(),
        T::Float16 => "float16".into(),
        T::Float32 => "float32".into(),
        T::Float64 => "float64".into(),
        T::Utf8 => "utf8".into(),
        T::LargeUtf8 => "large_utf8".into(),
        T::Utf8View => "utf8_view".into(),
        T::Binary => "binary".into(),
        T::LargeBinary => "large_binary".into(),
        T::BinaryView => "binary_view".into(),
        T::Date32 => "date32".into(),
        T::Date64 => "date64".into(),
        T::Time32(u) => format!("time32[{}]", unit_name(u)),
        T::Time64(u) => format!("time64[{}]", unit_name(u)),
        T::Interval(IntervalUnit::YearMonth) => "month_interval".into(),
        T::Interval(IntervalUnit::DayTime) => "day_time_interval".into(),
        T::Interval(IntervalUnit::MonthDayNano) => "month_day_nano_interval".into(),
        T::Timestamp(u, Some(tz)) => format!("timestamp[{}, tz={tz}]", unit_name(u)),
        T::Timestamp(u, None) => format!("timestamp[{}]", unit_name(u)),
        T::FixedSizeBinary(n) => format!("fixed_size_binary[{n}]"),
        T::Decimal128(p, s) => format!("decimal({p}, {s})"),
        T::Decimal256(p, s) => format!("decimal256({p}, {s})"),
        T::List(f) => format!("list<{}>", item_name(f)),
        T::LargeList(f) => format!("large_list<{}>", item_name(f)),
        // Not a type planning gives; written so a person can read it.
        t => t.to_string(),
    }
}

fn item_name(f: &Field) -> String {
    let nullable = if f.is_nullable() { ", nullable" } else { "" };
    format!("{}: {}{nullable}", f.name(), type_name(f))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn answer(req: Value) -> Value {
        let req: Request = serde_json::from_value(req).unwrap();
        serde_json::to_value(plan(&req).unwrap()).unwrap()
    }

    fn customers() -> Value {
        json!({"name": "customers", "key": ["id"], "changelog": true, "columns": [
            {"name": "id", "type": "int64"},
            {"name": "email", "type": "utf8"},
            {"name": "created_at", "type": "timestamp[us, tz=UTC]"},
        ]})
    }

    #[test]
    fn type_names_read_back() {
        for t in [
            "bool",
            "int16",
            "int32",
            "int64",
            "uint64",
            "float32",
            "float64",
            "utf8",
            "large_utf8",
            "binary",
            "date32",
            "time64[us]",
            "timestamp[us, tz=UTC]",
            "timestamp[ns]",
            "decimal(10, 2)",
            "decimal256(40, 0)",
            "fixed_size_binary[16]",
            "month_day_nano_interval",
            "list<item: int64, nullable>",
            "list<item: utf8>",
            "list<item: timestamp[us, tz=UTC], nullable>",
            "list<item: extension<arrow.uuid>, nullable>",
            "extension<arrow.uuid>",
            "extension<arrow.json>",
        ] {
            let f = field("c", t).unwrap();
            assert_eq!(type_name(&f), t);
        }
        for t in [
            "string",
            "timestamp[us, UTC]",
            "decimal(10,2)",
            "struct<a: int64>",
            "extension<x.y>",
            "list<int64>",
        ] {
            assert!(field("c", t).is_err(), "{t}");
        }
    }

    #[test]
    fn a_request_the_engine_doesnt_know_is_refused() {
        let sql = "INSERT INTO customers SELECT * FROM customers";
        let req: Request =
            serde_json::from_value(json!({"sql": sql, "streams": [customers()], "requires": []}))
                .unwrap();
        plan(&req).unwrap();
        let req: Request = serde_json::from_value(
            json!({"sql": sql, "streams": [customers()], "requires": ["x"]}),
        )
        .unwrap();
        let e = plan(&req).unwrap_err();
        assert!(e.contains(r#"the request requires "x""#), "{e}");
        assert!(e.contains("newer version"), "{e}");
        let e = serde_json::from_value::<Request>(json!({"sql": sql, "newer": true})).unwrap_err();
        assert!(e.to_string().contains("unknown field `newer`"), "{e}");
    }

    #[test]
    fn two_statements() {
        let got = answer(json!({
            "sql": "INSERT INTO customers\nSELECT id, lower(email) AS email, created_at FROM customers;\n\nINSERT INTO contacts SELECT id AS customer_id, email AS contact_email FROM customers",
            "streams": [customers()],
        }));
        let s = &got["statements"];
        assert_eq!(s[0]["at"], json!({"line": 1, "column": 1}));
        assert_eq!(s[0]["output"], "customers");
        assert_eq!(s[0]["replaces"], true);
        assert_eq!(s[0]["class"], "row_wise");
        assert_eq!(s[0]["tier"], 1);
        assert_eq!(s[0]["inputs"], json!(["customers"]));
        assert_eq!(s[0]["key"], json!(["id"]));
        assert_eq!(s[0]["need"], Value::Null);
        assert_eq!(
            s[0]["passes"],
            json!({"id": "id", "created_at": "created_at"})
        );
        assert_eq!(s[0]["operator"], Value::Null);
        assert_eq!(
            s[0]["columns"],
            json!([
                {"name": "id", "type": "int64", "nullable": true},
                {"name": "email", "type": "utf8", "nullable": true},
                {"name": "created_at", "type": "timestamp[us, tz=UTC]", "nullable": true},
            ])
        );
        assert_eq!(s[1]["at"], json!({"line": 4, "column": 1}));
        assert_eq!(s[1]["output"], "contacts");
        assert_eq!(s[1]["replaces"], false);
        assert_eq!(s[1]["key"], json!(["customer_id"]));
        assert_eq!(
            s[1]["passes"],
            json!({"id": "customer_id", "email": "contact_email"})
        );
        assert_eq!(got["errors"], json!([]));

        let raw = base64::engine::general_purpose::STANDARD
            .decode(s[1]["arrow_schema"].as_str().unwrap())
            .unwrap();
        let schema = ipc::decode_schema(&raw).unwrap();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["customer_id", "contact_email"]);
    }

    #[test]
    fn views_and_notes() {
        let got = answer(json!({
            "sql": "CREATE VIEW cleaned AS SELECT id, lower(email) AS email FROM customers;\nINSERT INTO destination.customers SELECT * FROM cleaned",
            "streams": [customers()],
        }));
        assert_eq!(got["views"][0]["name"], "cleaned");
        assert_eq!(got["views"][0]["inputs"], json!(["customers"]));
        assert_eq!(got["statements"][0]["views"], json!(["cleaned"]));
        assert_eq!(got["statements"][0]["at"], json!({"line": 2, "column": 1}));
        assert!(got["notes"].as_array().unwrap().is_empty());
    }

    #[test]
    fn errors_have_kinds_and_positions() {
        let got = answer(json!({
            "sql": "INSERT INTO hourly\nSELECT count(*) AS n FROM customers\nGROUP BY tumble(created_at, INTERVAL '1 hour');\nINSERT INTO x SELECT nope FROM customers",
            "streams": [customers()],
        }));
        assert_eq!(got["statements"], json!([]));
        let e = &got["errors"];
        assert_eq!(e[0]["kind"], "later_tier");
        assert_eq!(e[0]["class"], "updating");
        assert_eq!(e[0]["tier"], 5);
        assert_eq!(e[0]["at"]["line"], 3);
        assert_eq!(e[1]["kind"], "bind");
        assert_eq!(e[1]["at"]["line"], 4);
        assert!(e[1].get("tier").is_none());
        assert!(e[1]["message"].as_str().unwrap().contains("nope"));
    }

    /// OVER plans, with what it keeps, and so does dedupe, with which row it
    /// keeps, its stream's retention and what it guarantees.
    #[test]
    fn over_and_dedupe_say_what_they_keep() {
        let mut stream = customers();
        stream["event_time"] = json!("created_at");
        stream["changelog"] = json!(false);
        let got = answer(json!({
            "sql": "INSERT INTO running\nSELECT id, count(*) OVER (PARTITION BY email ORDER BY created_at) AS n, \
                    lag(id) OVER (PARTITION BY email ORDER BY created_at) AS before FROM customers",
            "streams": [stream.clone()],
        }));
        assert_eq!(got["errors"], json!([]));
        let st = &got["statements"][0];
        assert_eq!(st["class"], "over");
        assert_eq!(st["need"], json!(["email"]));
        assert!(st["operator"].as_str().unwrap().starts_with("over-"));
        assert_eq!(
            st["state"],
            json!({"window": null, "size_us": null, "slide_us": null, "event_time": "created_at",
                   "keys": ["email"], "aggregates": [], "functions": ["count(*) range unbounded", "lag(id, 1)"],
                   "keep": null, "retention_us": null, "guarantee": null})
        );
        let dedupe = |order: &str, retention: Option<i64>| {
            let mut stream = stream.clone();
            if let Some(r) = retention {
                stream["dedupe_retention_us"] = json!(r);
            }
            let got = answer(json!({
                "sql": format!("INSERT INTO kept SELECT id, email FROM customers\nQUALIFY row_number() OVER (PARTITION BY id ORDER BY created_at {order}) = 1"),
                "streams": [stream],
            }));
            assert_eq!(got["errors"], json!([]));
            let st = &got["statements"][0];
            assert_eq!(st["class"], "over");
            assert!(st["operator"].as_str().unwrap().starts_with("dedupe-"));
            let s = &st["state"];
            assert_eq!(
                (&s["event_time"], &s["keys"]),
                (&json!("created_at"), &json!(["id"]))
            );
            (
                s["keep"].clone(),
                s["retention_us"].clone(),
                s["guarantee"].clone(),
            )
        };
        let day = 86_400_000_000_i64;
        let cases = [
            (
                "",
                Some(day),
                ("first", json!(day), json!("exactly_once_within")),
            ),
            (
                "",
                Some(i64::MAX),
                ("first", json!(null), json!("exactly_once")),
            ),
            ("", None, ("first", json!(null), json!(null))),
            ("DESC", None, ("latest", json!(null), json!("exactly_once"))),
            (
                "DESC",
                Some(day),
                ("latest", json!(null), json!("exactly_once")),
            ),
        ];
        for (order, retention, (keep, r, g)) in cases {
            assert_eq!(
                dedupe(order, retention),
                (json!(keep), r, g),
                "{order} {retention:?}"
            );
        }
    }

    /// `openetl-engine plan` plans the deepest chain of views on a small
    /// stack, and answers a deeper one with an error at the view.
    #[test]
    fn a_chain_of_views_plans_to_its_limit() {
        let chain = |depth: usize| {
            let mut sql = String::from("CREATE VIEW v0 AS SELECT id, email FROM customers;\n");
            for i in 1..depth {
                sql.push_str(&format!(
                    "CREATE VIEW v{i} AS SELECT id + id AS id, email FROM v{};\n",
                    i - 1
                ));
            }
            sql.push_str(&format!(
                "INSERT INTO t SELECT id, email FROM v{}",
                depth - 1
            ));
            json!({"sql": sql, "streams": [{"name": "customers", "columns": [{"name": "id", "type": "int64"}, {"name": "email", "type": "utf8"}]}]})
        };
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let got = answer(chain(openetl_sql::VIEW_DEPTH));
                assert_eq!(got["errors"], json!([]));
                assert_eq!(got["views"].as_array().map(Vec::len), Some(32));
                let got = answer(chain(openetl_sql::VIEW_DEPTH + 1));
                assert_eq!(got["errors"][0]["kind"], "unsupported");
                assert_eq!(got["errors"][0]["at"]["line"], 33);
                assert!(
                    got["errors"][0]["message"]
                        .as_str()
                        .unwrap()
                        .contains("views go at most 32 deep")
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// What a group window keeps, in microseconds whatever the event time's
    /// unit, and by the stream's names.
    #[test]
    fn a_group_window_says_what_it_keeps() {
        let got = answer(json!({
            "sql": "INSERT INTO h SELECT window_start, kind AS k, max(n) AS most, count(*) AS c FROM ticks AS t\n\
                    GROUP BY hop(t.at, INTERVAL '1 minute', INTERVAL '5 minutes'), kind",
            "streams": [{"name": "ticks", "nanoseconds": true, "event_time": "at", "columns": [
                {"name": "kind", "type": "utf8"},
                {"name": "n", "type": "int64"},
                {"name": "at", "type": "timestamp[us, tz=UTC]"},
            ]}],
        }));
        assert_eq!(got["errors"], json!([]));
        assert_eq!(
            got["statements"][0]["state"],
            json!({"window": "hop", "size_us": 300_000_000, "slide_us": 60_000_000, "event_time": "at",
                   "keys": ["kind"], "aggregates": ["count(*)", "max(n)"], "functions": [],
                   "keep": null, "retention_us": null, "guarantee": null})
        );
        let got = answer(
            json!({"sql": "INSERT INTO t SELECT id FROM customers", "streams": [customers()]}),
        );
        assert_eq!(got["statements"][0]["state"], Value::Null);
    }

    #[test]
    fn nanoseconds_and_nullable() {
        let req: Request = serde_json::from_value(json!({
            "sql": "INSERT INTO t SELECT id, created_at FROM customers",
            "streams": [{"name": "customers", "nanoseconds": true, "columns": [
                {"name": "id", "type": "int64"},
                {"name": "created_at", "type": "timestamp[us, tz=UTC]"},
            ]}],
        }))
        .unwrap();
        let got = plan(&req).unwrap();
        assert_eq!(
            got.statements[0].columns[1],
            AnswerColumn {
                name: "created_at".into(),
                ty: "timestamp[ns, tz=UTC]".into(),
                nullable: true
            }
        );
    }

    /// A stream's recorded schema adds the columns a source no longer
    /// declares, as when a job starts, and one recorded before the pipeline
    /// had a transform reads under source names.
    #[test]
    fn a_recorded_schema_adds_its_columns() {
        let recorded = Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("old_email", DataType::Utf8, true),
        ]);
        let b64 = |s: &Schema| {
            base64::engine::general_purpose::STANDARD
                .encode(ipc::encode_schema(&Arc::new(s.clone())).unwrap())
        };
        let got = answer(json!({
            "sql": "INSERT INTO t SELECT id, old_email FROM customers",
            "streams": [{"name": "customers", "key": ["id"],
                "columns": [{"name": "id", "type": "int64"}],
                "restored_schema": b64(&recorded)}],
        }));
        assert_eq!(got["errors"], json!([]));
        assert_eq!(
            got["statements"][0]["columns"],
            json!([
                {"name": "id", "type": "int64", "nullable": true},
                {"name": "old_email", "type": "utf8", "nullable": true},
            ])
        );

        let shaped = Schema::new(vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("_openetl_id", DataType::FixedSizeBinary(16), false),
        ])
        .with_metadata(HashMap::from([
            (
                openetl_normalize::naming::SOURCE_NAMES_KEY.to_owned(),
                r#"{"user_id":"UserId"}"#.to_owned(),
            ),
            (
                openetl_normalize::naming::TABLE_KEY.to_owned(),
                "users".to_owned(),
            ),
        ]));
        let got = answer(json!({
            "sql": "INSERT INTO t SELECT * FROM users",
            "streams": [{"name": "users", "restored_schema": b64(&shaped)}],
        }));
        assert_eq!(
            got["statements"][0]["columns"],
            json!([{"name": "UserId", "type": "int64", "nullable": true}])
        );
        // A declared schema in place of columns, with a type they can't name.
        let declared = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into()),
                true,
            ),
        ]);
        let got = answer(json!({
            "sql": "INSERT INTO t SELECT id, s['a'] AS a FROM events",
            "streams": [{"name": "events", "declared_schema": b64(&declared)}],
        }));
        assert_eq!(got["errors"], json!([]));
        assert_eq!(got["statements"][0]["columns"][1]["type"], "int64");
    }

    #[test]
    fn a_wrong_request_fails_the_call() {
        let bad_type: Request = serde_json::from_value(json!({
            "sql": "INSERT INTO t SELECT 1 AS one FROM s",
            "streams": [{"name": "s", "columns": [{"name": "a", "type": "string"}]}],
        }))
        .unwrap();
        assert!(plan(&bad_type).unwrap_err().contains("stream s column a"));
        let bad_key: Request = serde_json::from_value(json!({
            "sql": "INSERT INTO t SELECT 1 AS one FROM s",
            "streams": [{"name": "s", "key": ["id"], "columns": []}],
        }))
        .unwrap();
        assert!(plan(&bad_key).is_err());
        assert!(serde_json::from_value::<Request>(json!({"sql": "", "stream": []})).is_err());
    }
}
