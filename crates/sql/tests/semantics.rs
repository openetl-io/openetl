//! What expressions give on a row, where SQL engines differ: integer
//! division and remainders, division by zero, overflow, decimals, string
//! order, regular expressions, and the functions whose names Postgres has
//! with another meaning. Each value here is what the reference documents.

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
