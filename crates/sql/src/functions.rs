//! The functions statements can call: a curated part of DataFusion's library,
//! and of our own `now()`, `current_timestamp`, `current_date`, `timezone`
//! and the JSON functions. Each is constructed by name here, so a binary links
//! only these, and each has a name of ours, which a stateful operator's
//! canonical text writes whatever DataFusion calls it. `functions.txt` records
//! the list, and a test fails when the two differ.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_schema::{DataType, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::expr_rewriter::FunctionRewrite;
use datafusion_expr::planner::ExprPlanner;
use datafusion_expr::{
    AggregateUDF, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, WindowUDF,
};

/// The functions, by our names, that give another value each time they're
/// called with the same arguments. A test checks DataFusion agrees.
const NOT_DETERMINISTIC: &[&str] = &["current_date", "now", "random", "uuid"];

pub(crate) struct Functions {
    /// By name and by alias, ours and DataFusion's.
    pub(crate) scalars: HashMap<String, Arc<ScalarUDF>>,
    /// Our name for each function, by the name DataFusion gives it.
    names: HashMap<String, String>,
    /// `tumble`, `hop` and `session`, which only a group window's `GROUP BY`
    /// calls, and which never run: they give the bounds of a row's window.
    pub(crate) windows: HashMap<String, Arc<ScalarUDF>>,
    /// The aggregates a group window runs, by name and by alias. Binding
    /// types them; the engine's accumulators run them.
    pub(crate) aggregates: HashMap<String, Arc<AggregateUDF>>,
    /// `row_number`, `lag` and `first_value`, which only `OVER` calls.
    /// Binding types them; the engine's operators run them.
    pub(crate) over: HashMap<String, Arc<WindowUDF>>,
    /// Syntax that plans to functions, such as `EXTRACT`, `POSITION`,
    /// `SUBSTRING`, `OVERLAY`, `a[i]`, `s['field']` and JSON's `->`. What it
    /// reaches must be in `scalars` too, or binding refuses it.
    pub(crate) planners: Vec<Arc<dyn ExprPlanner>>,
    /// Rewrites of calls, before type coercion, such as a cast of
    /// `json_get`'s value to the getter of that type.
    pub(crate) rewrites: Vec<Arc<dyn FunctionRewrite + Send + Sync>>,
}

impl Functions {
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<ScalarUDF>> {
        self.scalars.get(name).or_else(|| self.windows.get(name))
    }

    /// Our name for a function bound by the name DataFusion gives it, as
    /// `ScalarUDF::name` has it; `None` for one that isn't ours to call.
    pub(crate) fn ours(&self, datafusion: &str) -> Option<&str> {
        self.names.get(datafusion).map(String::as_str)
    }

    /// Our name for each function.
    #[cfg(test)]
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.names.values().map(String::as_str)
    }

    /// Whether a call by this name gives the same result for the same
    /// arguments, every time. Unknown names are.
    pub(crate) fn deterministic(&self, name: &str) -> bool {
        self.get(name)
            .and_then(|f| self.ours(f.name()))
            .is_none_or(|ours| !NOT_DETERMINISTIC.contains(&ours))
    }
}

pub(crate) static FUNCTIONS: LazyLock<Functions> = LazyLock::new(|| {
    let mut scalars = HashMap::new();
    let mut names = HashMap::new();
    let json = crate::json::functions()
        .into_iter()
        .map(|f| (f.name().to_owned(), f));
    let curated = curated().into_iter().map(|(n, f)| (n.to_owned(), f));
    for (ours, f) in curated.chain(json) {
        for a in f.aliases() {
            scalars.insert(a.clone(), f.clone());
        }
        scalars.insert(f.name().to_owned(), f.clone());
        scalars.insert(ours.clone(), f.clone());
        names.insert(f.name().to_owned(), ours);
    }
    let planners: Vec<Arc<dyn ExprPlanner>> = vec![
        Arc::new(datafusion_functions::core::planner::CoreFunctionPlanner::default()),
        Arc::new(datafusion_functions_nested::planner::NestedFunctionPlanner),
        Arc::new(datafusion_functions_nested::planner::FieldAccessPlanner),
        Arc::new(datafusion_functions::datetime::planner::DatetimeFunctionPlanner),
        Arc::new(datafusion_functions::unicode::planner::UnicodeFunctionPlanner),
        Arc::new(crate::json::Operators),
    ];
    let mut aggregates = HashMap::new();
    for f in crate::window::aggregates() {
        for a in f.aliases() {
            aggregates.insert(a.clone(), f.clone());
        }
        aggregates.insert(f.name().to_owned(), f);
    }
    Functions {
        scalars,
        names,
        windows: crate::window::functions()
            .into_iter()
            .map(|f| (f.name().to_owned(), f))
            .collect(),
        aggregates,
        over: crate::over::functions()
            .into_iter()
            .map(|f| (f.name().to_owned(), f))
            .collect(),
        planners,
        rewrites: vec![Arc::new(crate::json::Rewrites)],
    }
});

/// Each function by our name for it.
fn curated() -> Vec<(&'static str, Arc<ScalarUDF>)> {
    use datafusion_functions::{core, crypto, datetime, encoding, math, regex, string, unicode};
    use datafusion_functions_nested as nested;
    let config = crate::bind::options();
    vec![
        // Conditionals.
        ("coalesce", core::coalesce()),
        ("greatest", core::greatest()),
        ("least", core::least()),
        ("nullif", core::nullif()),
        ("nvl", core::nvl()),
        ("nvl2", core::nvl2()),
        // Structs.
        ("get_field", core::get_field()),
        ("named_struct", core::named_struct()),
        ("struct", core::r#struct()),
        // Strings.
        ("ascii", string::ascii()),
        ("bit_length", string::bit_length()),
        ("btrim", string::btrim()),
        ("chr", string::chr()),
        ("concat", string::concat()),
        ("concat_ws", string::concat_ws()),
        ("contains", string::contains()),
        ("ends_with", string::ends_with()),
        ("levenshtein", string::levenshtein()),
        ("lower", string::lower()),
        ("ltrim", string::ltrim()),
        ("octet_length", string::octet_length()),
        ("repeat", string::repeat()),
        ("replace", string::replace()),
        ("rtrim", string::rtrim()),
        ("split_part", string::split_part()),
        ("starts_with", string::starts_with()),
        ("to_hex", string::to_hex()),
        ("upper", string::upper()),
        ("uuid", string::uuid()),
        ("character_length", unicode::character_length()),
        ("find_in_set", unicode::find_in_set()),
        ("initcap", unicode::initcap()),
        ("left", unicode::left()),
        ("lpad", unicode::lpad()),
        ("reverse", unicode::reverse()),
        ("right", unicode::right()),
        ("rpad", unicode::rpad()),
        ("strpos", unicode::strpos()),
        ("substr", unicode::substr()),
        ("substr_index", unicode::substr_index()),
        ("translate", unicode::translate()),
        ("overlay", core::overlay()),
        ("regexp_count", regex::regexp_count()),
        ("regexp_instr", regex::regexp_instr()),
        ("regexp_like", regex::regexp_like()),
        ("regexp_match", regex::regexp_match()),
        ("regexp_replace", regex::regexp_replace()),
        // Numbers.
        ("abs", math::abs()),
        ("acos", math::acos()),
        ("acosh", math::acosh()),
        ("asin", math::asin()),
        ("asinh", math::asinh()),
        ("atan", math::atan()),
        ("atan2", math::atan2()),
        ("atanh", math::atanh()),
        ("cbrt", math::cbrt()),
        ("ceil", math::ceil()),
        ("cos", math::cos()),
        ("cosh", math::cosh()),
        ("cot", math::cot()),
        ("degrees", math::degrees()),
        ("exp", math::exp()),
        ("factorial", math::factorial()),
        ("floor", math::floor()),
        ("gcd", math::gcd()),
        ("isnan", math::isnan()),
        ("iszero", math::iszero()),
        ("lcm", math::lcm()),
        ("ln", math::ln()),
        ("log", math::log()),
        ("log10", math::log10()),
        ("log2", math::log2()),
        ("nanvl", math::nanvl()),
        ("pi", math::pi()),
        ("power", math::power()),
        ("radians", math::radians()),
        ("random", math::random()),
        ("round", math::round()),
        ("signum", math::signum()),
        ("sin", math::sin()),
        ("sinh", math::sinh()),
        ("sqrt", math::sqrt()),
        ("tan", math::tan()),
        ("tanh", math::tanh()),
        ("trunc", math::trunc()),
        // Time.
        ("date_bin", datetime::date_bin()),
        ("date_part", datetime::date_part()),
        ("date_trunc", datetime::date_trunc()),
        ("from_unixtime", datetime::from_unixtime()),
        ("make_date", datetime::make_date()),
        ("to_char", datetime::to_char()),
        ("to_date", datetime::to_date()),
        ("to_timestamp", datetime::to_timestamp(&config)),
        (
            "to_timestamp_seconds",
            datetime::to_timestamp_seconds(&config),
        ),
        (
            "to_timestamp_millis",
            datetime::to_timestamp_millis(&config),
        ),
        (
            "to_timestamp_micros",
            datetime::to_timestamp_micros(&config),
        ),
        ("to_timestamp_nanos", datetime::to_timestamp_nanos(&config)),
        ("to_unixtime", datetime::to_unixtime()),
        ("now", now()),
        ("current_date", current_date()),
        ("timezone", crate::zone::function()),
        // Hashes and encodings.
        ("digest", crypto::digest()),
        ("md5", crypto::md5()),
        ("sha224", crypto::sha224()),
        ("sha256", crypto::sha256()),
        ("sha384", crypto::sha384()),
        ("sha512", crypto::sha512()),
        ("encode", encoding::encode()),
        ("decode", encoding::decode()),
        // Lists.
        ("make_array", nested::make_array::make_array_udf()),
        ("array_element", nested::extract::array_element_udf()),
        ("array_slice", nested::extract::array_slice_udf()),
        ("array_length", nested::length::array_length_udf()),
        ("cardinality", nested::cardinality::cardinality_udf()),
        ("array_has", nested::array_has::array_has_udf()),
        ("array_has_all", nested::array_has::array_has_all_udf()),
        ("array_has_any", nested::array_has::array_has_any_udf()),
        ("array_append", nested::concat::array_append_udf()),
        ("array_prepend", nested::concat::array_prepend_udf()),
        ("array_concat", nested::concat::array_concat_udf()),
        ("array_position", nested::position::array_position_udf()),
        ("array_distinct", nested::set_ops::array_distinct_udf()),
        ("array_sort", nested::sort::array_sort_udf()),
        ("array_reverse", nested::reverse::array_reverse_udf()),
        ("array_remove", nested::remove::array_remove_udf()),
        ("flatten", nested::flatten::flatten_udf()),
        ("array_to_string", nested::string::array_to_string_udf()),
        ("string_to_array", nested::string::string_to_array_udf()),
    ]
}

/// `now()` and `current_timestamp`: when the batch is evaluated, in UTC.
fn now() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Now {
        signature: Signature::nullary(Volatility::Volatile),
        aliases: vec!["current_timestamp".into()],
    }))
}

/// `current_date`: the UTC date when the batch is evaluated.
fn current_date() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(CurrentDate {
        signature: Signature::nullary(Volatility::Volatile),
    }))
}

const UTC: &str = "UTC";

fn micros_now() -> Result<i64> {
    let since = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d,
        Err(e) => return exec_err!("the clock is before 1970: {e}"),
    };
    match i64::try_from(since.as_micros()) {
        Ok(m) => Ok(m),
        Err(_) => exec_err!("the clock is past what a timestamp holds"),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Now {
    signature: Signature,
    aliases: Vec<String>,
}

impl ScalarUDFImpl for Now {
    fn name(&self) -> &str {
        "now"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(
            Some(micros_now()?),
            Some(UTC.into()),
        )))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CurrentDate {
    signature: Signature,
}

impl ScalarUDFImpl for CurrentDate {
    fn name(&self) -> &str {
        "current_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let days = micros_now()?.div_euclid(86_400_000_000);
        match i32::try_from(days) {
            Ok(d) => Ok(ColumnarValue::Scalar(ScalarValue::Date32(Some(d)))),
            Err(_) => exec_err!("the clock is past what a date holds"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// The list `functions.txt` records: a line per function, by our name,
    /// with the other names it's called by and whether it's deterministic.
    fn recorded() -> String {
        let mut byname: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (name, f) in &FUNCTIONS.scalars {
            let ours = FUNCTIONS.ours(f.name()).unwrap_or_default();
            let others = byname.entry(ours).or_default();
            if name != ours {
                others.push(name);
            }
        }
        let mut out = String::new();
        for (name, mut others) in byname {
            out.push_str(name);
            others.sort();
            if !others.is_empty() {
                out.push_str(&format!(" ({})", others.join(", ")));
            }
            if !FUNCTIONS.deterministic(name) {
                out.push_str(" not deterministic");
            }
            out.push('\n');
        }
        out
    }

    /// Our list of the functions that aren't deterministic is DataFusion's.
    #[test]
    fn determinism_is_datafusions() {
        for f in FUNCTIONS.scalars.values() {
            let ours = FUNCTIONS.ours(f.name()).unwrap_or_default();
            assert_eq!(
                FUNCTIONS.deterministic(ours),
                f.signature().volatility == Volatility::Immutable,
                "{ours}"
            );
        }
    }

    /// Each name a function is called by gives our one name for it.
    #[test]
    fn each_name_gives_ours() {
        for (name, f) in &FUNCTIONS.scalars {
            let ours = FUNCTIONS.ours(f.name());
            assert!(ours.is_some(), "{name}");
            let again = ours.and_then(|o| FUNCTIONS.get(o));
            assert!(
                again.is_some_and(|g| FUNCTIONS.ours(g.name()) == ours),
                "{name}"
            );
        }
    }

    /// Run with `OPENETL_SQL_REWRITE=1` to write the file from the code.
    #[test]
    fn the_functions_are_recorded() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/functions.txt");
        let header = "# The functions SQL transforms can call, with their aliases. Written from\n\
                      # crates/sql/src/functions.rs by `OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql`;\n\
                      # a test fails when the two differ.\n";
        let want = format!("{header}{}", recorded());
        if std::env::var_os("OPENETL_SQL_REWRITE").is_some() {
            if let Err(e) = std::fs::write(path, &want) {
                panic!("writing {path}: {e}");
            }
            return;
        }
        let got = std::fs::read_to_string(path).unwrap_or_default();
        let only = |a: &str, b: &str| -> Vec<String> {
            a.lines()
                .filter(|l| !b.lines().any(|m| m == *l))
                .map(str::to_owned)
                .collect()
        };
        assert!(
            got == want,
            "functions.txt doesn't match the functions in functions.rs: rewrite it with \
             OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql and review the diff.\n\
             In the code only: {:?}\nIn the file only: {:?}",
            only(&want, &got),
            only(&got, &want)
        );
    }

    #[test]
    fn now_and_current_date_arent_deterministic() {
        for name in ["now", "current_timestamp", "current_date", "random", "uuid"] {
            assert!(!FUNCTIONS.deterministic(name), "{name}");
        }
        assert!(FUNCTIONS.deterministic("lower"));
    }
}
