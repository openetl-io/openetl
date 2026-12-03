//! The type each expression gives an output column, recorded in
//! `types.txt`: each operator over each pair of types, each cast, each
//! function, aggregate and function `OVER`. A coercion or a result type that
//! changes, as a new version of the SQL engine can bring, fails here.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use openetl_sql::{Catalog, Stream};

const EXTENSION: &str = "ARROW:extension:name";

/// The stream's columns, by name: one of each type a stream's column has.
fn columns() -> Vec<Field> {
    let ext =
        |f: Field, name: &str| f.with_metadata(HashMap::from([(EXTENSION.into(), name.into())]));
    vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i16", DataType::Int16, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("d", DataType::Decimal128(12, 2), true),
        Field::new("dw", DataType::Decimal128(38, 10), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("tm", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("tsn", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        Field::new(
            "tsz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("iv", DataType::Interval(IntervalUnit::MonthDayNano), true),
        Field::new(
            "li",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
        Field::new(
            "ls",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        ext(Field::new("j", DataType::Utf8, true), "arrow.json"),
        ext(
            Field::new("u", DataType::FixedSizeBinary(16), true),
            "arrow.uuid",
        ),
    ]
}

fn catalog() -> Catalog {
    let mut c = Catalog::new();
    c.insert(
        "t",
        Stream {
            schema: Arc::new(Schema::new(columns())),
            key: Vec::new(),
            changelog: false,
            event_time: Some("tsz".into()),
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    c
}

/// The output column `v`'s type, written as the plan gives it; the type
/// binding gives it where an output can't hold that; or the kinds of the
/// errors that refuse the statement.
fn typed(sql: &str, c: &Catalog) -> String {
    match openetl_sql::plan(sql, c) {
        Ok(p) => {
            let Some(f) = p.statements[0].schema.field_with_name("v").ok() else {
                return "no column v".into();
            };
            match f.metadata().get(EXTENSION) {
                Some(e) => format!("{} {e}", f.data_type()),
                None => f.data_type().to_string(),
            }
        }
        Err(e) => {
            let errors = e.into_vec();
            // A type binding gives that an output can't hold.
            if let [only] = errors.as_slice()
                && let Some(t) = only.message.strip_prefix("column v is ").and_then(|m| {
                    m.strip_suffix(", which an output can't hold: CAST it to a type it can")
                })
            {
                return format!("{t}, which an output can't hold");
            }
            let kinds: BTreeSet<&str> = errors.iter().map(|e| e.kind.code()).collect();
            format!(
                "refused ({})",
                kinds.into_iter().collect::<Vec<_>>().join(", ")
            )
        }
    }
}

/// An expression, as the line types.txt has for it, and the statement it's
/// planned in.
struct Case {
    line: String,
    sql: String,
}

fn row(e: &str) -> Case {
    Case {
        line: e.to_owned(),
        sql: format!("INSERT INTO o SELECT {e} AS v FROM t"),
    }
}

fn aggregate(e: &str) -> Case {
    Case {
        line: format!("{e} (group window)"),
        sql: format!(
            "INSERT INTO o SELECT window_start, {e} AS v FROM t GROUP BY tumble(tsz, INTERVAL '1 minute')"
        ),
    }
}

fn over(e: &str) -> Case {
    Case {
        line: format!("{e} OVER (…)"),
        sql: format!(
            "INSERT INTO o SELECT {e} OVER (ORDER BY tsz ROWS UNBOUNDED PRECEDING) AS v FROM t"
        ),
    }
}

const NUMBERS: &[&str] = &["i16", "i32", "i64", "f32", "f64", "d", "dw", "1", "1.5"];
const TIMES: &[&str] = &["dt", "tm", "ts", "tsn", "tsz", "iv"];
/// Each type a value has, and literals of the types a literal has.
const ALL: &[&str] = &[
    "b", "i16", "i32", "i64", "f32", "f64", "d", "dw", "s", "bin", "dt", "tm", "ts", "tsn", "tsz",
    "iv", "li", "ls", "j", "u", "1", "1.5", "'x'", "NULL",
];
const SCALARS: &[&str] = &[
    "b", "i16", "i32", "i64", "f32", "f64", "d", "dw", "s", "bin", "dt", "tm", "ts", "tsn", "tsz",
    "iv",
];
/// The types `CAST` takes, by their SQL names.
const CASTS: &[&str] = &[
    "BOOLEAN",
    "TINYINT",
    "SMALLINT",
    "INT",
    "INTEGER",
    "BIGINT",
    "TINYINT UNSIGNED",
    "SMALLINT UNSIGNED",
    "INT UNSIGNED",
    "INTEGER UNSIGNED",
    "BIGINT UNSIGNED",
    "REAL",
    "DOUBLE",
    "DECIMAL(12, 2)",
    "DECIMAL(38, 0)",
    "VARCHAR",
    "TEXT",
    "BYTEA",
    "DATE",
    "TIME",
    "TIMESTAMP",
    "TIMESTAMP(6)",
    "TIMESTAMP(9)",
    "TIMESTAMPTZ",
    "INTERVAL",
    // Other names of these.
    "BOOL",
    "INT2",
    "INT4",
    "INT8",
    "FLOAT4",
    "FLOAT8",
    "DOUBLE PRECISION",
    "FLOAT",
    "FLOAT(24)",
    "FLOAT(25)",
    "NUMERIC",
    "NUMERIC(12, 2)",
    "DECIMAL(12)",
    "DEC(12, 2)",
    "VARCHAR(3)",
    "CHARACTER VARYING",
    "CHARACTER VARYING(3)",
    "TIME WITHOUT TIME ZONE",
    "TIMESTAMP WITHOUT TIME ZONE",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMPTZ(6)",
    "TIMESTAMP(6) WITH TIME ZONE",
];

/// Calls of each function, over the types it takes.
const CALLS: &[&str] = &[
    // Conditionals.
    "coalesce(i32, i64)",
    "coalesce(i64, f64)",
    "coalesce(i64, d)",
    "coalesce(s, i64)",
    "coalesce(ts, tsz)",
    "coalesce(dt, ts)",
    "greatest(i32, i64)",
    "greatest(i64, f64)",
    "greatest(d, dw)",
    "greatest(s, 'x')",
    "greatest(dt, ts)",
    "least(i16, d)",
    "least(f32, f64)",
    "nullif(i64, 0)",
    "nullif(s, 'x')",
    "nvl(i32, i64)",
    "ifnull(s, 'x')",
    "nvl2(s, i32, i64)",
    // Structs.
    "get_field(named_struct('a', i64), 'a')",
    "named_struct('a', i64)['a']",
    "struct(i64, s)['c1']",
    "row(i64, s)['c0']",
    // Strings.
    "ascii(s)",
    "bit_length(s)",
    "btrim(s)",
    "btrim(s, 'x')",
    "trim(s)",
    "chr(i64)",
    "concat(s, i64, f64, b, dt)",
    "concat_ws(',', s, i64)",
    "contains(s, 'x')",
    "ends_with(s, 'x')",
    "levenshtein(s, 'x')",
    "lower(s)",
    "ltrim(s)",
    "octet_length(s)",
    "octet_length(bin)",
    "repeat(s, 3)",
    "replace(s, 'a', 'b')",
    "rtrim(s, 'x')",
    "split_part(s, ',', 2)",
    "starts_with(s, 'x')",
    "to_hex(i64)",
    "to_hex(i32)",
    "upper(s)",
    "uuid()",
    "character_length(s)",
    "char_length(s)",
    "length(s)",
    "find_in_set(s, 'a,b')",
    "initcap(s)",
    "left(s, 2)",
    "lpad(s, 5)",
    "lpad(s, 5, 'x')",
    "reverse(s)",
    "right(s, 2)",
    "rpad(s, 5, 'x')",
    "strpos(s, 'x')",
    "instr(s, 'x')",
    "position(s, 'x')",
    "substr(s, 2)",
    "substr(s, 2, 3)",
    "substring(s, 2, 3)",
    "substr_index(s, ',', 1)",
    "substring_index(s, ',', -1)",
    "translate(s, 'ab', 'xy')",
    "overlay(s, 'x', 2)",
    "overlay(s, 'x', 2, 1)",
    // Regular expressions.
    "regexp_count(s, 'a+')",
    "regexp_count(s, 'a+', 1, 'i')",
    "regexp_instr(s, 'a+')",
    "regexp_like(s, 'a+')",
    "regexp_like(s, 'a+', 'i')",
    "regexp_match(s, '(a)(b)')",
    "regexp_match(s, '(a)', 'i')",
    "regexp_replace(s, 'a', 'b')",
    "regexp_replace(s, 'a', 'b', 'g')",
    // Numbers.
    "abs(i16)",
    "abs(i32)",
    "abs(i64)",
    "abs(f32)",
    "abs(f64)",
    "abs(d)",
    "acos(f64)",
    "acos(i64)",
    "acos(d)",
    "acosh(f64)",
    "asin(f32)",
    "asinh(f64)",
    "atan(f64)",
    "atan2(f64, i64)",
    "atan2(f32, f32)",
    "atanh(f64)",
    "cbrt(f64)",
    "cbrt(i64)",
    "ceil(i64)",
    "ceil(f32)",
    "ceil(f64)",
    "ceil(d)",
    "cos(f64)",
    "cosh(f64)",
    "cot(f64)",
    "cot(f32)",
    "degrees(f64)",
    "exp(f64)",
    "exp(i64)",
    "exp(d)",
    "factorial(i64)",
    "factorial(i32)",
    "floor(i32)",
    "floor(f64)",
    "floor(d)",
    "gcd(i64, i64)",
    "gcd(i32, i32)",
    "isnan(f64)",
    "isnan(f32)",
    "iszero(f64)",
    "iszero(i64)",
    "lcm(i64, i32)",
    "ln(f64)",
    "ln(i64)",
    "ln(d)",
    "log(f64)",
    "log(2, f64)",
    "log(d)",
    "log10(f64)",
    "log10(d)",
    "log2(f64)",
    "nanvl(f64, 0)",
    "pi()",
    "power(f64, 2)",
    "power(i64, 2)",
    "power(i64, i64)",
    "power(d, 2)",
    "pow(f32, 2)",
    "radians(f64)",
    "random()",
    "rand()",
    "round(f64)",
    "round(f64, 2)",
    "round(f32, 1)",
    "round(i64)",
    "round(d)",
    "round(d, 1)",
    "signum(f64)",
    "signum(i64)",
    "signum(d)",
    "sin(f64)",
    "sinh(f64)",
    "sqrt(f64)",
    "sqrt(i64)",
    "sqrt(d)",
    "tan(f64)",
    "tanh(f64)",
    "trunc(f64)",
    "trunc(f64, 2)",
    "trunc(i64)",
    "trunc(d)",
    // Time.
    "current_date",
    "current_date()",
    "date_bin(INTERVAL '15 minutes', ts)",
    "date_bin(INTERVAL '15 minutes', tsz)",
    "date_bin(INTERVAL '15 minutes', tsn)",
    "date_part('year', ts)",
    "date_part('year', tsz)",
    "date_part('year', dt)",
    "date_part('second', ts)",
    "date_part('epoch', ts)",
    "date_part('hour', tm)",
    "datepart('dow', ts)",
    "date_trunc('day', ts)",
    "date_trunc('day', tsz)",
    "date_trunc('day', tsn)",
    "date_trunc('month', dt)",
    "datetrunc('hour', ts)",
    "from_unixtime(i64)",
    "make_date(2024, 1, 31)",
    "make_date(i32, i32, i32)",
    "now()",
    "current_timestamp",
    "current_timestamp()",
    "timezone('UTC', ts)",
    "timezone('UTC', tsz)",
    "timezone('UTC', tsn)",
    "to_char(ts, '%Y-%m-%d')",
    "to_char(dt, '%Y-%m-%d')",
    "date_format(tsz, '%H:%M')",
    "to_date(s)",
    "to_date(s, '%Y/%m/%d')",
    "to_date(i64)",
    "to_timestamp(s)",
    "to_timestamp(i64)",
    "to_timestamp(f64)",
    "to_timestamp(s, '%Y-%m-%d %H:%M:%S')",
    "to_timestamp_micros(s)",
    "to_timestamp_micros(i64)",
    "to_timestamp_millis(s)",
    "to_timestamp_millis(i64)",
    "to_timestamp_nanos(s)",
    "to_timestamp_nanos(i64)",
    "to_timestamp_seconds(s)",
    "to_timestamp_seconds(i64)",
    "to_unixtime(ts)",
    "to_unixtime(tsz)",
    "to_unixtime(s)",
    "to_unixtime(dt)",
    // Hashes and encodings.
    "decode(s, 'base64')",
    "decode(s, 'hex')",
    "digest(s, 'sha256')",
    "digest(bin, 'md5')",
    "encode(bin, 'base64')",
    "encode(s, 'hex')",
    "md5(s)",
    "md5(bin)",
    "sha224(s)",
    "sha256(s)",
    "sha256(bin)",
    "sha384(s)",
    "sha512(s)",
    // Lists.
    "array_append(li, 1)",
    "array_append(ls, 'x')",
    "array_push_back(li, i32)",
    "array_concat(li, li)",
    "array_cat(ls, ls)",
    "array_distinct(li)",
    "array_element(li, 1)",
    "array_element(ls, 1)",
    "li[1]",
    "ls[i64]",
    "array_has(li, 1)",
    "array_has(ls, 'x')",
    "array_has_all(li, li)",
    "array_has_any(ls, ls)",
    "array_length(li)",
    "array_position(li, 2)",
    "array_prepend(1, li)",
    "array_remove(li, 1)",
    "array_reverse(ls)",
    "array_slice(li, 1, 2)",
    "array_sort(li)",
    "array_sort(ls, 'DESC')",
    "array_to_string(li, ',')",
    "array_to_string(ls, ',')",
    "cardinality(li)",
    "flatten(make_array(li, li))",
    "make_array(1, 2)",
    "make_array(i32, i64)",
    "make_array(i64, f64)",
    "make_array(s, 'x')",
    "make_list(dt, dt)",
    "string_to_array(s, ',')",
    // JSON.
    "json_as_text(j, 'a')",
    "json_as_text(s, 'a', 0)",
    "json_contains(j, 'a')",
    "json_from_scalar(i64)",
    "json_from_scalar(s)",
    "json_from_scalar(b)",
    "json_from_scalar(f64)",
    "scalar_to_json(i64)",
    "json_get(j, 'a')",
    "json_get(s, 'a')",
    "json_get_array(j, 'a')",
    "json_get_bool(j, 'a')",
    "json_get_float(j, 'a')",
    "json_get_int(j, 'a')",
    "json_get_json(j, 'a')",
    "json_get_str(j, 'a')",
    "json_length(j)",
    "json_len(j, 'a')",
    "json_object_keys(j)",
    "json_keys(j, 'a')",
    "json_union_to_text(json_get(j, 'a'))",
];

/// The aggregates a group window runs, over the types they take.
const AGGREGATES: &[&str] = &[
    "count(*)",
    "count(i64)",
    "count(s)",
    "sum(i16)",
    "sum(i32)",
    "sum(i64)",
    "sum(f32)",
    "sum(f64)",
    "sum(d)",
    "sum(dw)",
    "sum(iv)",
    "avg(i32)",
    "avg(i64)",
    "avg(f32)",
    "avg(f64)",
    "avg(d)",
    "mean(i64)",
    "min(i32)",
    "min(f64)",
    "min(d)",
    "min(s)",
    "min(dt)",
    "min(ts)",
    "min(tsz)",
    "min(b)",
    "max(i64)",
    "max(s)",
    "max(tsn)",
    "approx_distinct(i64)",
    "approx_distinct(s)",
    "median(i32)",
    "median(i64)",
    "median(f64)",
    "median(d)",
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY i32)",
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY f64)",
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY d)",
    "quantile_cont(0.9) WITHIN GROUP (ORDER BY i64 DESC)",
    "count(*) FILTER (WHERE b)",
    "sum(i32) FILTER (WHERE b)",
];

/// The functions `OVER` takes, over the types they take.
const OVER: &[&str] = &[
    "count(*)",
    "count(s)",
    "sum(i16)",
    "sum(i32)",
    "sum(i64)",
    "sum(f32)",
    "sum(f64)",
    "sum(d)",
    "avg(i32)",
    "avg(f64)",
    "avg(d)",
    "min(i64)",
    "min(s)",
    "max(d)",
    "max(ts)",
    "lag(i32)",
    "lag(s, 2)",
    "lag(d, 1, 0)",
    "lag(i64, 1, 0)",
    "first_value(f32)",
    "first_value(tsz)",
];

fn cases() -> Vec<Case> {
    let mut out = Vec::new();
    // Literals.
    for e in [
        "1",
        "-1",
        "2147483648",
        "9223372036854775807",
        "9223372036854775808",
        "1.5",
        "-1.5",
        ".5",
        "1e3",
        "1.5e-3",
        "'x'",
        "TRUE",
        "NULL",
        "DATE '2024-01-31'",
        "TIMESTAMP '2024-01-31 12:00:00'",
        "TIMESTAMP '2024-01-31 12:00:00.123456789'",
        "TIMESTAMPTZ '2024-01-31 12:00:00+00'",
        "INTERVAL '1 day'",
        "INTERVAL '1 month 2 days 3 hours'",
        "ARRAY[1, 2]",
        "ARRAY[1, 1.5]",
        "ARRAY['a', 'b']",
        "ARRAY[i32, i64]",
        "TIME '12:00'",
        "TIME '12:34:56.789'",
        "TIMESTAMP WITHOUT TIME ZONE '2024-01-31 12:00:00'",
        "TIMESTAMP WITH TIME ZONE '2024-01-31 12:00:00+00'",
        "INTERVAL '2' YEAR",
        "INTERVAL '2' MONTH",
        "INTERVAL '2' DAY",
        "INTERVAL '-2' HOUR",
        "INTERVAL '90' MINUTE",
        "INTERVAL '1.5' SECOND",
        "E'a\\nb'",
        "$$a$$",
    ] {
        out.push(row(e));
    }
    // Arithmetic.
    for op in ["+", "-", "*", "/", "%"] {
        for a in NUMBERS {
            for b in NUMBERS {
                out.push(row(&format!("{a} {op} {b}")));
            }
        }
        for x in ["s", "b", "'2'"] {
            out.push(row(&format!("i64 {op} {x}")));
            out.push(row(&format!("{x} {op} i64")));
        }
    }
    for op in ["+", "-"] {
        for a in TIMES {
            for b in TIMES.iter().chain(&["i64", "i32", "f64"]) {
                out.push(row(&format!("{a} {op} {b}")));
            }
        }
        for a in ["i64", "i32"] {
            for b in TIMES {
                out.push(row(&format!("{a} {op} {b}")));
            }
        }
    }
    for op in ["*", "/"] {
        for (a, b) in [
            ("iv", "i64"),
            ("iv", "i32"),
            ("iv", "f64"),
            ("i64", "iv"),
            ("iv", "iv"),
        ] {
            out.push(row(&format!("{a} {op} {b}")));
        }
    }
    for x in NUMBERS.iter().chain(&["iv", "s", "b"]) {
        out.push(row(&format!("-{x}")));
        out.push(row(&format!("+{x}")));
    }
    // Comparison.
    for a in ALL {
        for b in ALL {
            out.push(row(&format!("{a} = {b}")));
        }
    }
    for op in ["<>", "!=", "<", "<=", ">", ">="] {
        for x in SCALARS {
            out.push(row(&format!("{x} {op} {x}")));
        }
        for (a, b) in [
            ("i32", "f64"),
            ("d", "i64"),
            ("dt", "ts"),
            ("ts", "tsz"),
            ("s", "i64"),
        ] {
            out.push(row(&format!("{a} {op} {b}")));
        }
    }
    for op in ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"] {
        for (a, b) in [
            ("i64", "i64"),
            ("i32", "f64"),
            ("d", "i64"),
            ("s", "s"),
            ("s", "i64"),
            ("dt", "ts"),
            ("ts", "tsz"),
            ("li", "li"),
            ("i64", "NULL"),
        ] {
            out.push(row(&format!("{a} {op} {b}")));
        }
    }
    for e in [
        "i32 IN (1, 2)",
        "i64 IN (1.5, 2)",
        "d IN (1, 2.5)",
        "s IN ('a', 'b')",
        "s IN ('a', 1)",
        "i64 IN ('1', 2)",
        "dt IN (ts)",
        "i32 NOT IN (1, NULL)",
        "i32 BETWEEN 1 AND 2.5",
        "d BETWEEN 1 AND 2",
        "s BETWEEN 'a' AND 'b'",
        "s BETWEEN 1 AND 2",
        "ts BETWEEN dt AND tsz",
        "i64 NOT BETWEEN 1 AND 2",
    ] {
        out.push(row(e));
    }
    // Tests and logic.
    for test in [
        "IS NULL",
        "IS NOT NULL",
        "IS TRUE",
        "IS NOT TRUE",
        "IS FALSE",
        "IS NOT FALSE",
        "IS UNKNOWN",
        "IS NOT UNKNOWN",
    ] {
        for x in ["b", "i64", "s", "NULL"] {
            out.push(row(&format!("{x} {test}")));
        }
    }
    for op in ["AND", "OR"] {
        for a in ["b", "i64", "s", "NULL"] {
            for c in ["b", "i64", "s", "NULL"] {
                out.push(row(&format!("{a} {op} {c}")));
            }
        }
    }
    for x in ["b", "i64", "s", "NULL"] {
        out.push(row(&format!("NOT {x}")));
    }
    // Strings and patterns.
    for a in [
        "s", "i64", "f64", "d", "b", "dt", "ts", "bin", "li", "ls", "j", "'x'", "1", "NULL",
    ] {
        for b in [
            "s", "i64", "f64", "d", "b", "dt", "ts", "bin", "li", "ls", "j", "'x'", "1", "NULL",
        ] {
            out.push(row(&format!("{a} || {b}")));
        }
    }
    for op in [
        "LIKE",
        "NOT LIKE",
        "ILIKE",
        "NOT ILIKE",
        "SIMILAR TO",
        "NOT SIMILAR TO",
        "~",
        "~*",
        "!~",
        "!~*",
    ] {
        for a in ["s", "j", "i64", "bin", "NULL"] {
            out.push(row(&format!("{a} {op} 'x'")));
        }
        out.push(row(&format!("s {op} s")));
    }
    for op in ["LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE"] {
        for a in ["s", "j", "i64", "NULL"] {
            out.push(row(&format!("{a} {op} 'x!%' ESCAPE '!'")));
        }
        out.push(row(&format!("s {op} s ESCAPE '\\'")));
    }
    // A value against each of a list's.
    for e in [
        "i64 = ANY(li)",
        "i32 = ANY(li)",
        "f64 = ANY(li)",
        "d = ANY(li)",
        "1.5 = ANY(li)",
        "s = ANY(ls)",
        "s = ANY(li)",
        "NULL = ANY(li)",
        "i64 = ANY(ARRAY[1, 2])",
        "s = ANY(ARRAY['a', 'b'])",
        "i64 = SOME(li)",
        "i64 <> ALL(li)",
        "s <> ALL(ls)",
        "i64 != ALL(ARRAY[1, 2])",
    ] {
        out.push(row(e));
    }
    // Slices.
    for e in [
        "li[1:2]",
        "ls[1:2]",
        "li[2:]",
        "li[:2]",
        "li[i32:i64]",
        "li[-1:2]",
    ] {
        out.push(row(e));
    }
    // Conditionals.
    for a in [
        "i16", "i32", "i64", "f32", "f64", "d", "dw", "s", "dt", "ts", "tsz", "b",
    ] {
        for c in [
            "i16", "i32", "i64", "f32", "f64", "d", "dw", "s", "dt", "ts", "tsz", "b",
        ] {
            out.push(row(&format!("CASE WHEN b THEN {a} ELSE {c} END")));
        }
    }
    for e in [
        "CASE WHEN b THEN 1 END",
        "CASE WHEN b THEN 'x' END",
        "CASE i64 WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END",
        "CASE s WHEN 1 THEN 'a' END",
        "CASE WHEN b THEN NULL ELSE i32 END",
    ] {
        out.push(row(e));
    }
    // Syntax that plans to functions, and JSON.
    for e in [
        "EXTRACT(YEAR FROM ts)",
        "EXTRACT(YEAR FROM dt)",
        "EXTRACT(MONTH FROM tsz)",
        "EXTRACT(DOW FROM ts)",
        "EXTRACT(SECOND FROM ts)",
        "EXTRACT(EPOCH FROM tsz)",
        "EXTRACT(HOUR FROM tm)",
        "POSITION('x' IN s)",
        "SUBSTRING(s FROM 2 FOR 3)",
        "SUBSTRING(s FROM 2)",
        "TRIM(s)",
        "TRIM(BOTH 'x' FROM s)",
        "TRIM(LEADING 'x' FROM s)",
        "TRIM(TRAILING FROM s)",
        "OVERLAY(s PLACING 'x' FROM 2 FOR 1)",
        "CEIL(f64)",
        "FLOOR(d)",
        "ts AT TIME ZONE 'Europe/Berlin'",
        "tsz AT TIME ZONE 'Europe/Berlin'",
        "tsn AT TIME ZONE 'UTC'",
        "ts AT TIME ZONE s",
        "j -> 'a'",
        "j -> 'a' -> 0",
        "j ->> 'a'",
        "j #> ARRAY['a', 'b']",
        "j #>> ARRAY['a', 'b']",
        "j ? 'a'",
        "s -> 'a'",
        "s ->> 'a'",
        "(j -> 'a') = 1",
        "(j -> 'a') = 'x'",
        "(j -> 'a') > 1.5",
        "CAST(j -> 'a' AS BIGINT)",
        "CAST(j -> 'a' AS DOUBLE)",
        "CAST(j -> 'a' AS BOOLEAN)",
        "CAST(j -> 'a' AS VARCHAR)",
        "CAST(j ->> 'a' AS INTEGER)",
    ] {
        out.push(row(e));
    }
    // Casts.
    for t in CASTS {
        for x in SCALARS
            .iter()
            .chain(&["li", "j", "u", "'1'", "1", "1.5", "NULL"])
        {
            out.push(row(&format!("CAST({x} AS {t})")));
        }
    }
    for e in [
        "TRY_CAST(s AS BIGINT)",
        "TRY_CAST(s AS DATE)",
        "TRY_CAST(f64 AS INTEGER)",
        "s::BIGINT",
        "i64::TEXT",
        "'2024-01-31'::DATE",
        "i64::FLOAT8",
        "i64::DOUBLE PRECISION",
        "s::VARCHAR(3)",
        "ts::TIMESTAMP WITH TIME ZONE",
    ] {
        out.push(row(e));
    }
    for e in CALLS {
        out.push(row(e));
    }
    for e in AGGREGATES {
        out.push(aggregate(e));
    }
    for e in OVER {
        out.push(over(e));
    }
    out
}

fn recorded() -> String {
    let c = catalog();
    let cases = cases();
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let chunk = cases.len().div_ceil(threads);
    let typed: Vec<String> = std::thread::scope(|s| {
        let handles: Vec<_> = cases
            .chunks(chunk)
            .map(|cs| {
                let c = &c;
                s.spawn(move || cs.iter().map(|x| typed(&x.sql, c)).collect::<Vec<_>>())
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    });
    let mut out = String::from(
        "# The type each expression gives an output column, or the kind of error that\n\
         # refuses it. The stream's columns: b bool, i16, i32 and i64 ints, f32 and\n\
         # f64 floats, d decimal(12, 2), dw decimal(38, 10), s utf8, bin binary,\n\
         # dt date32, tm time64[us], ts timestamp[us], tsn timestamp[ns], tsz\n\
         # timestamp[us, UTC], iv month_day_nano_interval, li a list of int64, ls a\n\
         # list of utf8, j JSON and u a UUID. Written by\n\
         # `OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql`; a test fails when the\n\
         # planner gives another type.\n",
    );
    for (x, t) in cases.iter().zip(typed) {
        out.push_str(&format!("{} → {t}\n", x.line));
    }
    out
}

/// Run with `OPENETL_SQL_REWRITE=1` to write the file from the planner.
#[test]
fn the_result_types_are_recorded() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/types.txt");
    let want = recorded();
    if std::env::var_os("OPENETL_SQL_REWRITE").is_some() {
        if let Err(e) = std::fs::write(path, &want) {
            panic!("writing {path}: {e}");
        }
        return;
    }
    let got = std::fs::read_to_string(path).unwrap_or_default();
    let differ: Vec<String> = want
        .lines()
        .zip(got.lines())
        .filter(|(w, g)| w != g)
        .map(|(w, g)| format!("planned: {w}\nrecorded: {g}"))
        .take(20)
        .collect();
    assert!(
        got == want,
        "types.txt doesn't match the types the planner gives: rewrite it with \
         OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql, review the diff, and \
         update docs/reference/sql-expressions.md where it describes them.\n{}",
        differ.join("\n")
    );
}

/// Each function the engine has is called in types.txt, by its name or
/// another of its names.
#[test]
fn every_function_has_its_type_recorded() {
    let words: BTreeSet<&str> = CALLS
        .iter()
        .flat_map(|c| c.split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_')))
        .collect();
    let missing: Vec<&str> = include_str!("../functions.txt")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter(|l| {
            !l.split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .any(|name| !name.is_empty() && words.contains(name))
        })
        .collect();
    assert!(
        missing.is_empty(),
        "types.txt calls no {missing:?}: add a call of each to CALLS"
    );
}
