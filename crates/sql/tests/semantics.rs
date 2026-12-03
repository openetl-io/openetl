//! What expressions give on a row, where SQL engines differ: integer
//! division and remainders, division by zero, overflow, decimals, string
//! order, regular expressions, the functions whose names Postgres has with
//! another meaning, and Postgres's other spellings of types, literals,
//! `ANY`, `ESCAPE` and slices. Each value here is what the reference
//! documents.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion_common::ScalarValue;
use openetl_sql::{Catalog, Operator, Step, Stream};

fn fields() -> Vec<Field> {
    let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("z", DataType::Int64, true),
        Field::new("c", DataType::Int32, true),
        Field::new("m", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
        Field::new("y", DataType::Float64, true),
        Field::new("big", DataType::Float64, true),
        Field::new("p", DataType::Decimal128(12, 2), true),
        Field::new("q", DataType::Decimal128(12, 2), true),
        Field::new("pz", DataType::Decimal128(12, 2), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("t", DataType::Utf8, true),
        Field::new("e", DataType::Utf8, true),
        Field::new("u", DataType::Utf8, true),
        Field::new("n", DataType::Utf8, true),
        Field::new("rx", DataType::Utf8, true),
        Field::new("ns", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("li", list, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new(
            "tsz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("dt", DataType::Date32, true),
    ]
}

/// One row: a = 7, b = 2, z = 0, c = i32::MAX, m = i64::MAX, x = 1.0,
/// y = 0.0, big = 1e300, p = 1.00, q = 3.00, pz = 0.00, s = 'B', t = 'a',
/// e = 'é', u = 'a_c', n = NULL, rx = '(a)\1', ns = '7', bin = 'a', li = [1, 2, 1, NULL, 3],
/// ts = 2024-01-31 12:34:56, tsz the same instant in UTC and dt =
/// 2024-01-31.
fn row() -> RecordBatch {
    let mut li = ListBuilder::new(Int64Builder::new());
    li.values().append_value(1);
    li.values().append_value(2);
    li.values().append_value(1);
    li.values().append_null();
    li.values().append_value(3);
    li.append(true);
    let dec = |v: i128| {
        Arc::new(
            Decimal128Array::from(vec![v])
                .with_precision_and_scale(12, 2)
                .unwrap_or_else(|e| panic!("{e}")),
        ) as ArrayRef
    };
    let text = |v: Option<&str>| Arc::new(StringArray::from(vec![v])) as ArrayRef;
    RecordBatch::try_new(
        Arc::new(Schema::new(fields())),
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int32Array::from(vec![i32::MAX])),
            Arc::new(Int64Array::from(vec![i64::MAX])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Float64Array::from(vec![0.0])),
            Arc::new(Float64Array::from(vec![1e300])),
            dec(100),
            dec(300),
            dec(0),
            text(Some("B")),
            text(Some("a")),
            text(Some("é")),
            text(Some("a_c")),
            text(None),
            text(Some("(a)\\1")),
            text(Some("7")),
            Arc::new(BinaryArray::from(vec![b"a".as_slice()])),
            Arc::new(li.finish()),
            Arc::new(TimestampMicrosecondArray::from(vec![1_706_704_496_000_000])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![1_706_704_496_000_000]).with_timezone("UTC"),
            ),
            Arc::new(Date32Array::from(vec![19_753])),
        ],
    )
    .unwrap_or_else(|e| panic!("{e}"))
}

/// What `e` gives on the row: "fails" where evaluating it fails, and the
/// kinds of the errors where planning refuses it.
fn value(e: &str) -> String {
    let mut c = Catalog::new();
    c.insert(
        "r",
        Stream {
            schema: Arc::new(Schema::new(fields())),
            key: Vec::new(),
            changelog: false,
            event_time: None,
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let sql = format!("INSERT INTO o SELECT {e} AS v FROM r");
    let plan = match openetl_sql::plan(&sql, &c) {
        Ok(p) => p,
        Err(e) => {
            let kinds: Vec<&str> = e.iter().map(|e| e.kind.code()).collect();
            return format!("refused ({})", kinds.join(", "));
        }
    };
    let Operator::RowWise(op) = &plan.statements[0].operator else {
        panic!("{sql}: not row-wise");
    };
    let mut batch = match op.input(&row()) {
        Ok(b) => b,
        Err(_) => return "fails".into(),
    };
    for step in &op.steps {
        let Step::Project(p) = step else {
            panic!("{sql}: a step other than a projection");
        };
        batch = match p.eval(&batch) {
            Ok(b) => b,
            Err(_) => return "fails".into(),
        };
    }
    let v = batch
        .column_by_name("v")
        .unwrap_or_else(|| panic!("{sql}: no v"));
    ScalarValue::try_from_array(v, 0)
        .unwrap_or_else(|e| panic!("{e}"))
        .to_string()
}

fn check(cases: &[(&str, &str)]) {
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(e, want)| {
            let got = value(e);
            (got != *want).then(|| format!("{e}: got {got}, want {want}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn integers_divide_toward_zero_and_fail_on_zero() {
    check(&[
        ("a / b", "3"),
        ("-a / b", "-3"),
        ("a % b", "1"),
        ("-a % b", "-1"),
        ("a % -b", "1"),
        ("a / z", "fails"),
        ("a % z", "fails"),
        ("a / 2.0", "3.5"),
    ]);
}

#[test]
fn integer_overflow_fails() {
    check(&[
        ("c + c", "fails"),
        ("c + 1", "2147483648"),
        ("m + 1", "fails"),
        ("m * b", "fails"),
        ("-m - 2", "fails"),
    ]);
}

#[test]
fn floats_divide_by_zero_to_infinity_or_nan() {
    check(&[
        ("x / y", "inf"),
        ("-x / y", "-inf"),
        ("y / y", "NaN"),
        ("x % y", "NaN"),
        ("CAST(big AS REAL)", "inf"),
    ]);
}

#[test]
fn decimals_keep_their_scale() {
    check(&[
        ("p + q", "4.00"),
        ("p - q", "-2.00"),
        ("p * q", "3.0000"),
        ("p / q", "0.333333"),
        ("p % q", "1.00"),
        ("p / pz", "fails"),
        ("p % pz", "fails"),
        ("p + a", "8.00"),
        ("p + x", "2"),
    ]);
}

#[test]
fn strings_compare_by_their_bytes() {
    check(&[
        ("s < t", "true"),
        ("e > t", "true"),
        ("t < 'ab'", "true"),
        ("s = 'B '", "false"),
        ("n < t", "NULL"),
        ("n = n", "NULL"),
        ("n IS NOT DISTINCT FROM n", "true"),
    ]);
}

#[test]
fn values_of_two_types_compare_as_one() {
    check(&[
        ("ns = a", "true"),
        ("t = a", "fails"),
        ("ns > b", "true"),
        ("dt = 19753", "true"),
        ("dt < ts", "true"),
        ("ts = tsz", "true"),
        ("CAST(ts AS DATE) = dt", "true"),
        ("a = 7.0", "true"),
        ("p = 1", "true"),
        ("bin = 'a'", "true"),
        ("dt - CAST('2024-01-01' AS DATE)", "30"),
    ]);
}

#[test]
fn patterns_match_as_documented() {
    check(&[
        ("u LIKE 'a_c'", "true"),
        ("u LIKE 'a\\_c'", "true"),
        ("t LIKE 'A'", "false"),
        ("t ILIKE 'A'", "true"),
        ("u SIMILAR TO 'a.c'", "true"),
        ("u SIMILAR TO 'a'", "true"),
        ("t ~ 'A'", "false"),
        ("t ~* 'A'", "true"),
        ("t !~ 'A'", "true"),
        ("t ~ '^a$'", "true"),
        ("e ~ '^.$'", "true"),
        ("u ~ '(a)\\1'", "refused (bind)"),
        ("u ~ rx", "fails"),
        ("u ~ 'a(?=_)'", "refused (bind)"),
        ("regexp_like(u, rx)", "fails"),
        ("regexp_like(u, '\\d')", "false"),
        ("regexp_replace(u, '_', '-')", "a-c"),
    ]);
}

/// Functions Postgres has by these names, with another meaning there.
#[test]
fn functions_postgres_names_otherwise_do_what_they_do_here() {
    check(&[
        ("encode(bin, 'base64')", "YQ"),
        ("array_remove(li, 1)", "[2, 1, , 3]"),
        ("array_sort(li)", "[, 1, 1, 2, 3]"),
        ("to_char(ts, '%Y-%m-%d %H:%M')", "2024-01-31 12:34"),
        (
            "CAST(to_timestamp('2024-01-31 12:34:56') AS VARCHAR)",
            "2024-01-31T12:34:56",
        ),
    ]);
}

/// Postgres's other names of types: FLOAT sized as Postgres sizes it, a
/// VARCHAR(N) that cuts to N characters, NUMERIC as DECIMAL.
#[test]
fn other_names_of_types_mean_what_postgres_means() {
    check(&[
        ("CAST(0.1 AS FLOAT) = 0.1", "true"),
        ("CAST(0.1 AS FLOAT(53)) = 0.1", "true"),
        ("CAST(0.1 AS FLOAT(25)) = 0.1", "true"),
        ("CAST(0.1 AS FLOAT(24)) = 0.1", "false"),
        ("CAST(0.1 AS FLOAT(1)) = CAST(0.1 AS REAL)", "true"),
        ("CAST(0.1 AS FLOAT4) = CAST(0.1 AS REAL)", "true"),
        ("CAST(0.1 AS FLOAT8) = 0.1", "true"),
        ("CAST(0.1 AS DOUBLE PRECISION) = 0.1", "true"),
        ("CAST(u AS VARCHAR(2))", "a_"),
        ("CAST(e || 'xyz' AS VARCHAR(2))", "éx"),
        ("CAST(m AS VARCHAR(3))", "922"),
        ("CAST(n AS VARCHAR(3))", "NULL"),
        ("TRY_CAST(u AS CHARACTER VARYING(1))", "a"),
        ("u::CHAR VARYING(10)", "a_c"),
        ("CAST(u AS CHARACTER VARYING)", "a_c"),
        ("CAST(p / q AS NUMERIC(3, 2))", "0.33"),
        ("CAST(CAST('2.5' AS NUMERIC(2, 1)) AS NUMERIC(1))", "3"),
        ("CAST(CAST('-2.5' AS DEC(2, 1)) AS DECIMAL(1))", "-3"),
        ("CAST('1.12345678901234' AS NUMERIC)", "1.1234567890"),
        ("CAST(big AS NUMERIC)", "fails"),
        (
            "CAST(ts AS TIMESTAMP WITH TIME ZONE) = CAST(ts AS TIMESTAMPTZ)",
            "true",
        ),
        (
            "CAST(ts AS TIMESTAMP WITHOUT TIME ZONE) = CAST(ts AS TIMESTAMP)",
            "true",
        ),
    ]);
}

/// Literals written as Postgres writes them.
#[test]
fn literals_postgres_writes_otherwise_are_its_values() {
    check(&[
        ("INTERVAL '2' DAY = INTERVAL '2 days'", "true"),
        ("INTERVAL '-2' HOUR = INTERVAL '-2 hours'", "true"),
        (
            "INTERVAL '90' MINUTE = INTERVAL '1 hour 30 minutes'",
            "true",
        ),
        (
            "INTERVAL '1.5' SECOND = INTERVAL '1500 milliseconds'",
            "true",
        ),
        (
            "INTERVAL '-.5' SECOND = INTERVAL '-500 milliseconds'",
            "true",
        ),
        ("INTERVAL '2' YEAR = INTERVAL '24 months'", "true"),
        (
            "CAST(ts + INTERVAL '2' DAY AS VARCHAR)",
            "2024-02-02T12:34:56",
        ),
        ("CAST(dt + TIME '12:30' AS VARCHAR)", "2024-01-31T12:30:00"),
        ("CAST(TIME '12:34:56.789' AS VARCHAR)", "12:34:56.789"),
        ("E'a\\tb' = 'a' || chr(9) || 'b'", "true"),
        ("E'\\x41\\101\\u00e9\\\\\\''", "AAé\\'"),
        ("E'it''s'", "it's"),
        ("'a\\nb'", "a\\nb"),
        ("$$it's$$", "it's"),
        ("$q$a$$b$q$", "a$$b"),
    ]);
}

/// `= ANY` and `<> ALL` are null where no element decides and one is null,
/// as in Postgres; li holds a null.
#[test]
fn any_and_all_are_null_where_a_null_could_decide() {
    check(&[
        ("2 = ANY(li)", "true"),
        ("a = ANY(li)", "NULL"),
        ("NULL = ANY(li)", "NULL"),
        ("a = ANY(ARRAY[1, 2])", "false"),
        ("a = SOME(ARRAY[7])", "true"),
        ("a = ANY(li[1:0])", "false"),
        ("NULL = ANY(li[1:0])", "false"),
        ("a = ANY(CASE WHEN a > 9 THEN li END)", "NULL"),
        ("2 <> ALL(li)", "false"),
        ("a <> ALL(li)", "NULL"),
        ("a <> ALL(ARRAY[1, 2])", "true"),
        ("a <> ALL(li[1:0])", "true"),
    ]);
}

/// ESCAPE names the character that escapes `%`, `_` and itself; a
/// backslash is then an ordinary character.
#[test]
fn like_escapes_with_the_character_escape_names() {
    check(&[
        ("u LIKE 'a!_c' ESCAPE '!'", "true"),
        ("'abc' LIKE 'a!_c' ESCAPE '!'", "false"),
        ("u LIKE 'a_c' ESCAPE '!'", "true"),
        ("'ab' LIKE 'a!b' ESCAPE '!'", "true"),
        ("'a\\c' LIKE 'a\\c' ESCAPE '!'", "true"),
        ("'a\\c' LIKE 'a\\c' ESCAPE ''", "true"),
        ("'ac' LIKE 'a\\c' ESCAPE ''", "false"),
        ("'a%' LIKE 'a%%' ESCAPE '%'", "true"),
        ("'a%x' LIKE 'a%%' ESCAPE '%'", "false"),
        ("'A%' ILIKE 'a!%' ESCAPE '!'", "true"),
        ("t NOT ILIKE 'A!%' ESCAPE '!'", "true"),
        ("u LIKE 'a\\_c' ESCAPE '\\'", "true"),
        ("u LIKE rx ESCAPE '\\'", "false"),
    ]);
}

/// A slice counts from 1, takes both ends, and clips them to the list: a
/// bound before the first element is the first, as in Postgres.
#[test]
fn slices_clip_their_bounds_to_the_list() {
    check(&[
        ("li[2:3]", "[2, 1]"),
        ("li[0:2]", "[1, 2]"),
        ("li[-1:2]", "[1, 2]"),
        ("li[-2:-1]", "[]"),
        ("li[4:]", "[, 3]"),
        ("li[:2]", "[1, 2]"),
        ("li[3:2]", "[]"),
        ("li[2:9]", "[2, 1, , 3]"),
        ("li[6:9]", "[]"),
        ("li[NULL:2] IS NULL", "true"),
        ("li[b - 3:b]", "[1, 2]"),
        ("li[b:z]", "[]"),
        ("li[z:b]", "[1, 2]"),
    ]);
}
