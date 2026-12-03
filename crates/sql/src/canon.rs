//! The text that names a stateful operator's state, its description, and
//! its ID, a hash of that text. The text says what the operator computes and
//! keeps, over the stream's own columns, by rules of this crate's that
//! [`CANON_VERSION`] numbers: aliases, views, the `FROM` alias and how
//! DataFusion shapes a plan don't enter it.
//!
//! Expressions are written from the plan as the SQL binds, before
//! DataFusion coerces types or rewrites anything, so a cast it would add or
//! a constant it would fold isn't in the text. Every part is written by code
//! here: each kind of expression, operator, type and constant has a rule,
//! and each function its name of ours. A statement with a part that has no
//! rule fails to plan, rather than be written as DataFusion prints it, so no
//! upgrade of DataFusion changes an ID without failing a test. What
//! DataFusion still decides is which expressions binding gives for the SQL,
//! and the types it gives them.

use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use datafusion_common::{Column, NullHandling, ScalarValue, exec_err};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{
    ColumnarValue, Expr as DfExpr, LogicalPlan, Operator as DfOperator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_sql::sqlparser::ast;
use twox_hash::XxHash3_64;

use crate::functions::FUNCTIONS;
use crate::plan::Identity;
use crate::{Error, ErrorKind, Position};

/// The version of the rules a description is written by, its first line.
/// Any change to what a rule writes is a new version.
pub const CANON_VERSION: u32 = 1;

/// The metadata key of a field's extension type, as Arrow names it.
const EXTENSION: &str = "ARROW:extension:name";

/// A kind of stateful operator.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    GroupWindow,
    Over,
    Dedupe,
}

impl Kind {
    /// The second line of its description, which never changes.
    fn tag(self) -> &'static str {
        match self {
            Kind::GroupWindow => "group_window",
            Kind::Over => "over",
            Kind::Dedupe => "dedupe",
        }
    }

    /// What its ID starts with, which never changes.
    fn prefix(self) -> &'static str {
        match self {
            Kind::GroupWindow => "window",
            Kind::Over => "over",
            Kind::Dedupe => "dedupe",
        }
    }
}

/// An operator's identity from what it computes and keeps, a line each.
pub(crate) fn identity(kind: Kind, lines: &[String]) -> Identity {
    let mut description = format!("openetl canon {CANON_VERSION}\n{}\n", kind.tag());
    for l in lines {
        description.push_str(l);
        description.push('\n');
    }
    let id = format!(
        "{}-{:016x}",
        kind.prefix(),
        XxHash3_64::oneshot(description.as_bytes())
    );
    Identity {
        id,
        canon: CANON_VERSION,
        description,
        aliases: Vec::new(),
    }
}

/// The longest text an expression is written as. A longer one is written
/// as `$` and the hash of its text, so the text of a chain of steps that
/// each read a column several times grows with the steps, not with the
/// columns they expand to. Every expression is bounded alike, a column of a
/// view's as any part of a statement's, so where an expression is written
/// doesn't change its text.
const LONGEST: usize = 256;

fn bounded(text: String) -> String {
    match text.len() > LONGEST {
        true => format!("${:016x}", XxHash3_64::oneshot(text.as_bytes())),
        false => text,
    }
}

/// The words the text writes itself: a name that is one is quoted.
const WORDS: &[&str] = &[
    "aggregate",
    "and",
    "as",
    "before",
    "between",
    "case",
    "cast",
    "else",
    "escape",
    "extension",
    "false",
    "filter",
    "first",
    "function",
    "ilike",
    "in",
    "input",
    "is",
    "keep",
    "key",
    "latest",
    "like",
    "not",
    "null",
    "of",
    "or",
    "output",
    "range",
    "reads",
    "rows",
    "similar_to",
    "then",
    "time",
    "true",
    "try_cast",
    "unbounded",
    "when",
    "where",
    "window",
];

/// A name as the text writes it: as it is where it's lower-case ASCII
/// letters, digits and `_`, not starting with a digit, and isn't one of the
/// text's own words; otherwise in double quotes, escaped as [`quote`]
/// escapes text.
pub(crate) fn ident(name: &str) -> String {
    let mut chars = name.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !WORDS.contains(&name);
    match plain {
        true => name.to_owned(),
        false => quoted(name, '"'),
    }
}

/// Text in single quotes: each `'` inside doubled, each `\` as `\\`, and
/// each control character as `\u{…}`, its code point in hex. So no text an
/// expression is written as has a line break.
pub(crate) fn quote(s: &str) -> String {
    quoted(s, '\'')
}

fn quoted(s: &str, mark: char) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push(mark);
    for c in s.chars() {
        match c {
            c if c == mark => {
                out.push(c);
                out.push(c);
            }
            '\\' => out.push_str("\\\\"),
            c if c < ' ' || c == '\u{7f}' => out.push_str(&format!("\\u{{{:x}}}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push(mark);
    out
}

fn unsupported(at: Position, what: impl std::fmt::Display) -> Error {
    Error::at(
        ErrorKind::Unsupported,
        at,
        format!(
            "{what} isn't supported in a statement that keeps state: a group window, OVER or a dedupe"
        ),
    )
}

fn internal(at: Position, what: impl std::fmt::Display) -> Error {
    Error::at(ErrorKind::Internal, at, format!("planning gave {what}"))
}

/// Writes expressions over a bound plan's steps as text over the stream's
/// columns. It keeps each column of each step it has written, so a column
/// read many times is written once.
pub(crate) struct Canon {
    /// Where its errors are.
    at: Position,
    columns: HashMap<(usize, usize), String>,
    /// The calls written so far of functions that give another value each
    /// time, as `random()`.
    draws: usize,
    /// Each stream column read so far, as written, with its type's text: an
    /// expression's text names its columns and not their types.
    read: BTreeMap<String, String>,
}

impl Canon {
    pub(crate) fn new(at: Position) -> Self {
        Self {
            at,
            columns: HashMap::new(),
            draws: 0,
            read: BTreeMap::new(),
        }
    }

    /// A line for each stream column read so far, with its type, by name:
    /// so the description changes when one of them changes type, as what
    /// its expressions compute may.
    pub(crate) fn read(&self) -> Vec<String> {
        self.read
            .iter()
            .map(|(name, t)| format!("reads {name} {t}"))
            .collect()
    }

    /// `e`, an expression over `node`'s output, as text over the stream's
    /// columns: each column it reads written as what computes it.
    pub(crate) fn over(&mut self, e: &DfExpr, node: &LogicalPlan) -> Result<String, Error> {
        self.unbounded(e, node).map(bounded)
    }

    fn unbounded(&mut self, e: &DfExpr, node: &LogicalPlan) -> Result<String, Error> {
        use DfExpr as E;
        let at = self.at;
        let not = |negated: bool| if negated { "not " } else { "" };
        let refused = |what: &str| Err(unsupported(at, what));
        Ok(match e {
            E::Alias(a) => self.over(&a.expr, node)?,
            E::Column(c) => self.column(c, node)?,
            E::Literal(v, metadata) => {
                let ext = metadata
                    .as_ref()
                    .and_then(|m| m.inner().get(EXTENSION))
                    .map(|name| format!(" extension {}", quote(name)))
                    .unwrap_or_default();
                format!("{}{ext}", literal(v, at)?)
            }
            E::BinaryExpr(b) => format!(
                "({} {} {})",
                self.over(&b.left, node)?,
                operator(b.op),
                self.over(&b.right, node)?
            ),
            E::Like(l) | E::SimilarTo(l) => {
                let name = match (e, l.case_insensitive) {
                    (E::SimilarTo(_), false) => "similar_to",
                    (E::SimilarTo(_), true) => "similar_to_ci",
                    (_, false) => "like",
                    (_, true) => "ilike",
                };
                let escape = l
                    .escape_char
                    .map(|c| format!(" escape {}", quote(&c.to_string())))
                    .unwrap_or_default();
                format!(
                    "{}{name}({}, {}{escape})",
                    not(l.negated),
                    self.over(&l.expr, node)?,
                    self.over(&l.pattern, node)?,
                )
            }
            E::Not(x) => format!("not({})", self.over(x, node)?),
            E::IsNotNull(x) => format!("is_not_null({})", self.over(x, node)?),
            E::IsNull(x) => format!("is_null({})", self.over(x, node)?),
            E::IsTrue(x) => format!("is_true({})", self.over(x, node)?),
            E::IsFalse(x) => format!("is_false({})", self.over(x, node)?),
            E::IsUnknown(x) => format!("is_unknown({})", self.over(x, node)?),
            E::IsNotTrue(x) => format!("is_not_true({})", self.over(x, node)?),
            E::IsNotFalse(x) => format!("is_not_false({})", self.over(x, node)?),
            E::IsNotUnknown(x) => format!("is_not_unknown({})", self.over(x, node)?),
            E::Negative(x) => format!("negative({})", self.over(x, node)?),
            E::Between(b) => format!(
                "{}between({}, {}, {})",
                not(b.negated),
                self.over(&b.expr, node)?,
                self.over(&b.low, node)?,
                self.over(&b.high, node)?
            ),
            E::Case(c) => {
                let mut s = String::from("case(");
                if let Some(x) = &c.expr {
                    s.push_str(&self.over(x, node)?);
                }
                for (w, t) in &c.when_then_expr {
                    s.push_str(&format!(
                        "; when {} then {}",
                        self.over(w, node)?,
                        self.over(t, node)?
                    ));
                }
                if let Some(x) = &c.else_expr {
                    s.push_str(&format!("; else {}", self.over(x, node)?));
                }
                s.push(')');
                s
            }
            E::Cast(c) => format!(
                "cast({} as {})",
                self.over(&c.expr, node)?,
                field_text(&c.field, at)?
            ),
            E::TryCast(c) => format!(
                "try_cast({} as {})",
                self.over(&c.expr, node)?,
                field_text(&c.field, at)?
            ),
            E::ScalarFunction(f) if f.func.inner().downcast_ref::<Quantified>().is_some() => {
                let ours = match f.func.name() {
                    EQ_ANY => "eq_any",
                    _ => "ne_all",
                };
                format!("{ours}({})", self.list(&f.args, node)?)
            }
            E::ScalarFunction(f) => {
                let Some(name) = FUNCTIONS.ours(f.func.name()) else {
                    return Err(unsupported(at, format!("function {}", f.func.name())));
                };
                // Each call of a function that gives another value each time
                // is another value: numbered, so two never read as one, and
                // with the unnest steps below it, as a call before an unnest
                // gives a value for each row and one after it for each
                // element. A column that one computes is written once, so
                // it's one value. The numbers follow the order calls are
                // written in.
                match FUNCTIONS.deterministic(name) {
                    true => format!("{name}({})", self.list(&f.args, node)?),
                    false => {
                        self.draws += 1;
                        let n = self.draws;
                        format!("{name}#{n}@{}({})", step(node), self.list(&f.args, node)?)
                    }
                }
            }
            E::InList(l) => format!(
                "{}in({}, [{}])",
                not(l.negated),
                self.over(&l.expr, node)?,
                self.list(&l.list, node)?
            ),
            E::AggregateFunction(_) => return refused("an aggregate inside an expression"),
            E::WindowFunction(_) => return refused("a window function inside an expression"),
            E::ScalarVariable(..) => return refused("a variable"),
            E::Exists(_) | E::InSubquery(_) | E::SetComparison(_) | E::ScalarSubquery(_) => {
                return refused("a subquery");
            }
            #[allow(deprecated)]
            E::Wildcard { .. } => return refused("*"),
            E::GroupingSet(_) => return refused("a grouping set"),
            E::Placeholder(_) => return refused("a placeholder"),
            E::OuterReferenceColumn(..) => return refused("a column of an outer query"),
            E::Unnest(_) => return refused("UNNEST inside an expression"),
            E::HigherOrderFunction(_) | E::Lambda(_) | E::LambdaVariable(_) => {
                return refused("a lambda");
            }
        })
    }

    fn list(&mut self, es: &[DfExpr], node: &LogicalPlan) -> Result<String, Error> {
        let mut out = Vec::with_capacity(es.len());
        for e in es {
            out.push(self.over(e, node)?);
        }
        Ok(out.join(", "))
    }

    /// Column `c` of `node`'s output, over the stream's columns: a stream's
    /// column by its name, quoted where it needs it, so no name reads as an
    /// expression or as an unnest.
    fn column(&mut self, c: &Column, node: &LogicalPlan) -> Result<String, Error> {
        let i = node
            .schema()
            .index_of_column(c)
            .map_err(|e| internal(self.at, e))?;
        let key = (std::ptr::from_ref(node) as usize, i);
        if let Some(t) = self.columns.get(&key) {
            return Ok(t.clone());
        }
        let text = match node {
            LogicalPlan::TableScan(s) => {
                let f = s.projected_schema.field(i);
                let name = ident(f.name());
                self.read.insert(name.clone(), field_text(f, self.at)?);
                name
            }
            LogicalPlan::Projection(p) => self.over(&p.expr[i], &p.input)?,
            LogicalPlan::Filter(f) => self.below(&f.input, i)?,
            LogicalPlan::SubqueryAlias(a) => self.below(&a.input, i)?,
            LogicalPlan::Unnest(u) => {
                let src = u.dependency_indices[i];
                let value = self.below(&u.input, src)?;
                match u.list_type_columns.iter().any(|(j, _)| *j == src) {
                    true => unnested(&value, u.options.null_handling, step(node)),
                    false => value,
                }
            }
            other => return Err(internal(self.at, format!("a {} step", other.display()))),
        };
        let text = bounded(text);
        self.columns.insert(key, text.clone());
        Ok(text)
    }

    /// Column `j` of `input`'s output.
    fn below(&mut self, input: &LogicalPlan, j: usize) -> Result<String, Error> {
        let (q, f) = input.schema().qualified_field(j);
        self.column(&Column::new(q.cloned(), f.name()), input)
    }

    /// What the steps from `input` down to its scan do to the rows, other
    /// than computing columns: each conjunct of each filter, and each unnest
    /// step with the lists it unnests together, over the stream's columns,
    /// sorted. A conjunct written twice filters as once does: two that each
    /// call `random()` are written apart, as each call is. An unnest step
    /// written twice multiplies the rows again, so each stays.
    pub(crate) fn rows(&mut self, input: &LogicalPlan) -> Result<Vec<String>, Error> {
        let mut out = Vec::new();
        let mut node = input;
        loop {
            match node {
                LogicalPlan::Filter(f) => {
                    for c in split_conjunction(&f.predicate) {
                        if !matches!(c, DfExpr::Literal(ScalarValue::Boolean(Some(true)), _)) {
                            out.push(format!("where {}", self.over(c, &f.input)?));
                        }
                    }
                }
                LogicalPlan::Unnest(u) => {
                    // One entry per step: lists unnested together give a row
                    // per element of the longest, whatever their order, and
                    // steps one after another multiply.
                    let mut lists = Vec::with_capacity(u.list_type_columns.len());
                    for (j, _) in &u.list_type_columns {
                        lists.push(self.below(&u.input, *j)?);
                    }
                    lists.sort();
                    out.push(format!(
                        "unnest step {}",
                        unnested(&lists.join(", "), u.options.null_handling, step(node))
                    ));
                }
                LogicalPlan::TableScan(_) => break,
                _ => {}
            }
            let inputs = node.inputs();
            let [next] = inputs.as_slice() else {
                return Err(internal(self.at, format!("a {} step", node.display())));
            };
            node = next;
        }
        out.sort();
        out.dedup_by(|a, b| a == b && a.starts_with("where "));
        Ok(out)
    }
}

/// The names of the calls that the canonical text's plan has in place of
/// `x = ANY(list)` and `x <> ALL(list)`, which no statement can call.
const EQ_ANY: &str = "__openetl_eq_any";
const NE_ALL: &str = "__openetl_ne_all";

/// `x = ANY(list)` or `x <> ALL(list)`, as a call that only the canonical
/// text's plan has, and which never runs: binding lowers the comparison to
/// an expression of DataFusion's choosing, so the canon writes it from its
/// own call, as `eq_any(x, list)` or `ne_all(x, list)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Quantified {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for Quantified {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion_common::Result<ColumnarValue> {
        exec_err!(
            "{} is written in an operator's description, and never runs",
            self.name
        )
    }
}

static QUANTIFIED: LazyLock<Vec<Arc<ScalarUDF>>> = LazyLock::new(|| {
    [EQ_ANY, NE_ALL]
        .into_iter()
        .map(|name| {
            Arc::new(ScalarUDF::new_from_impl(Quantified {
                name,
                signature: Signature::any(2, Volatility::Immutable),
            }))
        })
        .collect()
});

/// A call that only the canonical text's plan binds, by its name.
pub(crate) fn function(name: &str) -> Option<Arc<ScalarUDF>> {
    QUANTIFIED.iter().find(|f| f.name() == name).cloned()
}

/// A statement as the canonical text's plan binds it: `spell`, which
/// [`crate::bind::plan`] gives its copy of the query too, with the forms
/// that binding lowers to an expression of DataFusion's choosing written
/// as calls the canon writes itself. `x = ANY(list)` and `x <> ALL(list)`
/// are calls of their own, and a slice `list[a:b]` is `array_slice(list,
/// a, b)`, with the bounds `spell` gives it.
pub(crate) fn written(q: &mut ast::Query, spell: fn(&mut ast::Query)) {
    let _ = ast::visit_expressions_mut(q, |e| {
        quantified(e);
        ControlFlow::<()>::Continue(())
    });
    spell(q);
    let _ = ast::visit_expressions_mut(q, |e| {
        sliced(e);
        ControlFlow::<()>::Continue(())
    });
}

fn quantified(e: &mut ast::Expr) {
    use ast::Expr as E;
    let null = || Box::new(E::value(ast::Value::Null));
    let (name, left, right) = match e {
        E::AnyOp {
            left,
            compare_op: ast::BinaryOperator::Eq,
            right,
            is_some: _,
        } if !matches!(right.as_ref(), E::Subquery(_)) => (
            EQ_ANY,
            std::mem::replace(left, null()),
            std::mem::replace(right, null()),
        ),
        E::AllOp {
            left,
            compare_op: ast::BinaryOperator::NotEq,
            right,
        } if !matches!(right.as_ref(), E::Subquery(_)) => (
            NE_ALL,
            std::mem::replace(left, null()),
            std::mem::replace(right, null()),
        ),
        _ => return,
    };
    *e = call(name, vec![*left, *right]);
}

fn sliced(e: &mut ast::Expr) {
    let ast::Expr::CompoundFieldAccess { root, access_chain } = e else {
        return;
    };
    let slice = |a: &ast::AccessExpr| {
        matches!(
            a,
            ast::AccessExpr::Subscript(ast::Subscript::Slice {
                lower_bound: Some(_),
                upper_bound: Some(_),
                ..
            })
        )
    };
    if !access_chain.iter().any(slice) {
        return;
    }
    let chained = |root: ast::Expr, chain: Vec<ast::AccessExpr>| match chain.is_empty() {
        true => root,
        false => ast::Expr::CompoundFieldAccess {
            root: Box::new(root),
            access_chain: chain,
        },
    };
    let mut current = std::mem::replace(root.as_mut(), ast::Expr::value(ast::Value::Null));
    let mut pending = Vec::new();
    for a in std::mem::take(access_chain) {
        match a {
            ast::AccessExpr::Subscript(ast::Subscript::Slice {
                lower_bound: Some(lower),
                upper_bound: Some(upper),
                stride,
            }) => {
                let list = chained(current, std::mem::take(&mut pending));
                let mut args = vec![list, lower, upper];
                args.extend(stride);
                current = call("array_slice", args);
            }
            other => pending.push(other),
        }
    }
    *e = chained(current, pending);
}

fn call(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    ast::Expr::Function(ast::Function {
        name: ast::ObjectName(vec![ast::ObjectNamePart::Identifier(ast::Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|a| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// The first node from the top of `plan`, down its steps of one input,
/// that `want` gives something of.
pub(crate) fn find<'a, T>(
    plan: &'a LogicalPlan,
    at: Position,
    want: impl Fn(&'a LogicalPlan) -> Option<&'a T>,
) -> Result<&'a T, Error> {
    let mut node = plan;
    loop {
        if let Some(t) = want(node) {
            return Ok(t);
        }
        match node.inputs().as_slice() {
            [next] => node = next,
            _ => return Err(internal(at, "a bound plan without its operator")),
        }
    }
}

/// An unnest of a list by the `step`th unnest from the scan, which no stream
/// column's name can read as: a name with brackets is quoted. Values of two
/// steps that unnest one list are two values.
fn unnested(list: &str, nulls: NullHandling, step: usize) -> String {
    let outer = match nulls {
        NullHandling::Drop => "",
        NullHandling::Preserve | NullHandling::PreserveAndExpandEmpty => "_outer",
    };
    format!("unnest{outer}#{step}({list})")
}

/// How many unnest steps there are from `node` down to the scan, `node`
/// included: an unnest's place among them.
fn step(node: &LogicalPlan) -> usize {
    let mut n = 0;
    let mut node = node;
    loop {
        if matches!(node, LogicalPlan::Unnest(_)) {
            n += 1;
        }
        match node.inputs().as_slice() {
            [next] => node = next,
            _ => return n,
        }
    }
}

/// A binary operator's spelling of ours.
pub(crate) fn operator(op: DfOperator) -> &'static str {
    use DfOperator as O;
    match op {
        O::Eq => "=",
        O::NotEq => "<>",
        O::Lt => "<",
        O::LtEq => "<=",
        O::Gt => ">",
        O::GtEq => ">=",
        O::Plus => "+",
        O::Minus => "-",
        O::Multiply => "*",
        O::Divide => "/",
        O::Modulo => "%",
        O::IntegerDivide => "div",
        O::And => "and",
        O::Or => "or",
        O::IsDistinctFrom => "is distinct from",
        O::IsNotDistinctFrom => "is not distinct from",
        O::RegexMatch => "~",
        O::RegexIMatch => "~*",
        O::RegexNotMatch => "!~",
        O::RegexNotIMatch => "!~*",
        O::LikeMatch => "~~",
        O::ILikeMatch => "~~*",
        O::NotLikeMatch => "!~~",
        O::NotILikeMatch => "!~~*",
        O::BitwiseAnd => "&",
        O::BitwiseOr => "|",
        O::BitwiseXor => "xor",
        O::BitwiseShiftRight => ">>",
        O::BitwiseShiftLeft => "<<",
        O::StringConcat => "||",
        O::AtArrow => "@>",
        O::ArrowAt => "<@",
        O::Arrow => "->",
        O::LongArrow => "->>",
        O::HashArrow => "#>",
        O::HashLongArrow => "#>>",
        O::AtAt => "@@",
        O::HashMinus => "#-",
        O::AtQuestion => "@?",
        O::Question => "?",
        O::QuestionAnd => "?&",
        O::QuestionPipe => "?|",
        O::Colon => ":",
    }
}

/// A constant, as its value and its type: a number in decimal, a float as
/// the fewest digits that give it back, text quoted, bytes in hex, a time,
/// date, timestamp or duration as a count of its unit, and an interval as
/// its parts.
pub(crate) fn literal(v: &ScalarValue, at: Position) -> Result<String, Error> {
    use ScalarValue as S;
    let t = type_text(&v.data_type(), at)?;
    let nested = |what: &str| Err(unsupported(at, format!("a constant {what}")));
    let text = match v {
        S::FixedSizeList(_)
        | S::List(_)
        | S::LargeList(_)
        | S::ListView(_)
        | S::LargeListView(_) => {
            return nested("list");
        }
        S::Struct(_) => return nested("struct"),
        S::Map(_) => return nested("map"),
        S::Union(..) => return nested("union"),
        S::Dictionary(..) => return nested("dictionary"),
        S::RunEndEncoded(..) => return nested("run-end encoded value"),
        S::Null => None,
        S::Boolean(b) => b.map(|b| b.to_string()),
        S::Float16(f) => f.map(|f| f32::from(f).to_string()),
        S::Float32(f) => f.map(|f| f.to_string()),
        S::Float64(f) => f.map(|f| f.to_string()),
        S::Decimal32(n, _, s) => n.map(|n| decimal(&n.to_string(), *s)),
        S::Decimal64(n, _, s) => n.map(|n| decimal(&n.to_string(), *s)),
        S::Decimal128(n, _, s) => n.map(|n| decimal(&n.to_string(), *s)),
        S::Decimal256(n, _, s) => n.map(|n| decimal(&n.to_string(), *s)),
        S::Int8(n) => n.map(|n| n.to_string()),
        S::Int16(n) => n.map(|n| n.to_string()),
        S::Int32(n) => n.map(|n| n.to_string()),
        S::Int64(n) => n.map(|n| n.to_string()),
        S::UInt8(n) => n.map(|n| n.to_string()),
        S::UInt16(n) => n.map(|n| n.to_string()),
        S::UInt32(n) => n.map(|n| n.to_string()),
        S::UInt64(n) => n.map(|n| n.to_string()),
        S::Utf8(s) | S::Utf8View(s) | S::LargeUtf8(s) => s.as_deref().map(quote),
        S::Binary(b) | S::BinaryView(b) | S::LargeBinary(b) | S::FixedSizeBinary(_, b) => {
            b.as_deref().map(hex)
        }
        S::Date32(n) | S::Time32Second(n) | S::Time32Millisecond(n) => n.map(|n| n.to_string()),
        S::Date64(n)
        | S::Time64Microsecond(n)
        | S::Time64Nanosecond(n)
        | S::TimestampSecond(n, _)
        | S::TimestampMillisecond(n, _)
        | S::TimestampMicrosecond(n, _)
        | S::TimestampNanosecond(n, _)
        | S::DurationSecond(n)
        | S::DurationMillisecond(n)
        | S::DurationMicrosecond(n)
        | S::DurationNanosecond(n) => n.map(|n| n.to_string()),
        S::IntervalYearMonth(n) => n.map(|n| format!("{n} months")),
        S::IntervalDayTime(v) => v.map(|v| format!("{} days {} ms", v.days, v.milliseconds)),
        S::IntervalMonthDayNano(v) => {
            v.map(|v| format!("{} months {} days {} ns", v.months, v.days, v.nanoseconds))
        }
    };
    Ok(match text {
        Some(text) => format!("{text}::{t}"),
        None => format!("null::{t}"),
    })
}

/// A decimal's unscaled digits, with an optional `-`, as a number of scale
/// `s`.
fn decimal(unscaled: &str, s: i8) -> String {
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", unscaled),
    };
    let scale = usize::from(s.unsigned_abs());
    if s <= 0 {
        return format!("{sign}{digits}{}", "0".repeat(scale));
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, part) = digits.split_at(digits.len() - scale);
    format!("{sign}{whole}.{part}")
}

fn hex(b: &[u8]) -> String {
    let mut out = String::with_capacity(2 * b.len() + 3);
    out.push_str("x'");
    for byte in b {
        out.push_str(&format!("{byte:02x}"));
    }
    out.push('\'');
    out
}

/// A field's type, with its extension type's name where it has one.
fn field_text(f: &Field, at: Position) -> Result<String, Error> {
    let t = type_text(f.data_type(), at)?;
    Ok(match f.metadata().get(EXTENSION) {
        Some(name) => format!("{t} extension {}", quote(name)),
        None => t,
    })
}

/// A type's name of ours.
pub(crate) fn type_text(t: &DataType, at: Position) -> Result<String, Error> {
    use DataType as T;
    let unit = |u: &TimeUnit| match u {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    };
    Ok(match t {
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
        T::FixedSizeBinary(n) => format!("fixed_size_binary({n})"),
        T::Date32 => "date32".into(),
        T::Date64 => "date64".into(),
        T::Time32(u) => format!("time32[{}]", unit(u)),
        T::Time64(u) => format!("time64[{}]", unit(u)),
        T::Timestamp(u, None) => format!("timestamp[{}]", unit(u)),
        T::Timestamp(u, Some(tz)) => format!("timestamp[{}, tz={}]", unit(u), quote(tz)),
        T::Duration(u) => format!("duration[{}]", unit(u)),
        T::Interval(IntervalUnit::YearMonth) => "interval[year_month]".into(),
        T::Interval(IntervalUnit::DayTime) => "interval[day_time]".into(),
        T::Interval(IntervalUnit::MonthDayNano) => "interval[month_day_nano]".into(),
        T::Decimal32(p, s) => format!("decimal32({p}, {s})"),
        T::Decimal64(p, s) => format!("decimal64({p}, {s})"),
        T::Decimal128(p, s) => format!("decimal128({p}, {s})"),
        T::Decimal256(p, s) => format!("decimal256({p}, {s})"),
        T::List(f) => format!("list<{}>", field_text(f, at)?),
        T::LargeList(f) => format!("large_list<{}>", field_text(f, at)?),
        T::FixedSizeList(f, n) => format!("fixed_size_list<{}, {n}>", field_text(f, at)?),
        T::Struct(fs) => {
            let mut fields = Vec::with_capacity(fs.len());
            for f in fs {
                fields.push(format!("{}: {}", ident(f.name()), field_text(f, at)?));
            }
            format!("struct<{}>", fields.join(", "))
        }
        T::Map(f, sorted) => {
            let T::Struct(kv) = f.data_type() else {
                return Err(unsupported(at, format!("a value of type {t}")));
            };
            let [k, v] = kv.iter().collect::<Vec<_>>()[..] else {
                return Err(unsupported(at, format!("a value of type {t}")));
            };
            let sorted = if *sorted { ", sorted" } else { "" };
            format!(
                "map<{}, {}{sorted}>",
                field_text(k, at)?,
                field_text(v, at)?
            )
        }
        T::Union(..)
        | T::Dictionary(..)
        | T::RunEndEncoded(..)
        | T::ListView(_)
        | T::LargeListView(_) => return Err(unsupported(at, format!("a value of type {t}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at() -> Position {
        Position { line: 1, column: 1 }
    }

    #[test]
    fn names_are_quoted_where_they_could_read_as_anything_else() {
        assert_eq!(ident("amount"), "amount");
        assert_eq!(ident("_x9"), "_x9");
        assert_eq!(ident("select"), "select");
        for name in ["null", "when", "Amount", "9lives", "a b", "a\"b", "", "é"] {
            assert!(ident(name).starts_with('"'), "{name}");
        }
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(ident("a\nb\\"), "\"a\\u{a}b\\\\\"");
    }

    #[test]
    fn text_is_quoted_by_rules_of_ours() {
        assert_eq!(quote("it's"), "'it''s'");
        assert_eq!(quote("a\\b"), "'a\\\\b'");
        assert_eq!(quote("a\nb\u{7f}"), "'a\\u{a}b\\u{7f}'");
        assert_eq!(quote("Ünï ✓"), "'Ünï ✓'");
    }

    #[test]
    fn decimals_are_written_at_their_scale() {
        assert_eq!(decimal("12345", 2), "123.45");
        assert_eq!(decimal("5", 3), "0.005");
        assert_eq!(decimal("-5", 3), "-0.005");
        assert_eq!(decimal("-12345", 0), "-12345");
        assert_eq!(decimal("12", -2), "1200");
    }

    /// The descriptions `tests/plan/canon.txt` pins.
    fn pinned() -> Vec<String> {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/plan/canon.txt");
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path}: {e}"));
        text.lines()
            .filter_map(|l| l.strip_prefix("  | "))
            .map(str::to_owned)
            .collect()
    }

    /// Whether `line` calls `name`: `name(`, or `name#` for one that gives
    /// another value each time, not as the end of a longer name.
    fn calls(line: &str, name: &str) -> bool {
        line.match_indices(name).any(|(i, _)| {
            let before = line[..i].chars().next_back();
            let after = line[i + name.len()..].chars().next();
            !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
                && matches!(after, Some('(' | '#'))
        })
    }

    /// Every function a statement can call has a pinned text.
    #[test]
    fn every_function_is_pinned() {
        let lines = pinned();
        let mut missing: Vec<&str> = FUNCTIONS
            .names()
            .filter(|n| !lines.iter().any(|l| calls(l, n)))
            .collect();
        missing.sort();
        assert!(
            missing.is_empty(),
            "tests/plan/canon.txt has no case that calls {missing:?}: add one"
        );
    }

    /// Every operator SQL binds to has a pinned text. The others bind from
    /// no SQL a statement can write.
    #[test]
    fn every_operator_is_pinned() {
        use DfOperator as O;
        let unbound = [
            O::BitwiseAnd,
            O::BitwiseOr,
            O::BitwiseXor,
            O::BitwiseShiftRight,
            O::BitwiseShiftLeft,
            O::IntegerDivide,
            O::LikeMatch,
            O::ILikeMatch,
            O::NotLikeMatch,
            O::NotILikeMatch,
            O::AtArrow,
            O::ArrowAt,
            O::Arrow,
            O::LongArrow,
            O::HashArrow,
            O::HashLongArrow,
            O::AtAt,
            O::HashMinus,
            O::AtQuestion,
            O::Question,
            O::QuestionAnd,
            O::QuestionPipe,
            O::Colon,
        ];
        let bound = [
            O::Eq,
            O::NotEq,
            O::Lt,
            O::LtEq,
            O::Gt,
            O::GtEq,
            O::Plus,
            O::Minus,
            O::Multiply,
            O::Divide,
            O::Modulo,
            O::And,
            O::Or,
            O::IsDistinctFrom,
            O::IsNotDistinctFrom,
            O::RegexMatch,
            O::RegexIMatch,
            O::RegexNotMatch,
            O::RegexNotIMatch,
            O::StringConcat,
        ];
        let lines = pinned();
        for op in bound {
            let spelled = format!(" {} ", operator(op));
            assert!(
                lines.iter().any(|l| l.contains(&spelled)),
                "tests/plan/canon.txt has no case with {op:?}: add one"
            );
        }
        for op in unbound {
            assert!(!bound.contains(&op), "{op:?}");
        }
        // Each spelling is one operator's.
        let mut all: Vec<&str> = bound.iter().chain(&unbound).map(|o| operator(*o)).collect();
        let n = all.len();
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), n);
    }

    /// Every constant's text, pinned: a change is a new canon version.
    #[test]
    fn constants_are_written_by_rules_of_ours() {
        use datafusion_common::ScalarValue as S;
        use std::sync::Arc;
        let big = format!("15{}::float64", "0".repeat(299));
        let cases: Vec<(S, &str)> = vec![
            (S::Null, "null::null"),
            (S::Boolean(Some(true)), "true::bool"),
            (S::Boolean(None), "null::bool"),
            (S::Int8(Some(-8)), "-8::int8"),
            (S::Int16(Some(16)), "16::int16"),
            (S::Int32(Some(32)), "32::int32"),
            (S::Int64(Some(i64::MIN)), "-9223372036854775808::int64"),
            (S::UInt8(Some(8)), "8::uint8"),
            (S::UInt16(Some(16)), "16::uint16"),
            (S::UInt32(Some(32)), "32::uint32"),
            (S::UInt64(Some(u64::MAX)), "18446744073709551615::uint64"),
            (S::Float32(Some(0.1)), "0.1::float32"),
            (S::Float64(Some(0.1)), "0.1::float64"),
            (S::Float64(Some(1.5e300)), &big),
            (S::Float64(Some(1e-7)), "0.0000001::float64"),
            (S::Float64(Some(-0.0)), "-0::float64"),
            (S::Float64(Some(f64::NAN)), "NaN::float64"),
            (S::Float64(Some(f64::NEG_INFINITY)), "-inf::float64"),
            (
                S::Decimal128(Some(-12345), 10, 2),
                "-123.45::decimal128(10, 2)",
            ),
            (S::Decimal128(None, 10, 2), "null::decimal128(10, 2)"),
            (S::Utf8(Some("it's".into())), "'it''s'::utf8"),
            (S::LargeUtf8(Some("x".into())), "'x'::large_utf8"),
            (S::Utf8View(Some("x".into())), "'x'::utf8_view"),
            (S::Binary(Some(vec![0, 171])), "x'00ab'::binary"),
            (
                S::FixedSizeBinary(2, Some(vec![1, 2])),
                "x'0102'::fixed_size_binary(2)",
            ),
            (S::Date32(Some(18262)), "18262::date32"),
            (S::Time64Microsecond(Some(1)), "1::time64[us]"),
            (
                S::TimestampMicrosecond(Some(1), Some(Arc::from("UTC"))),
                "1::timestamp[us, tz='UTC']",
            ),
            (S::TimestampNanosecond(Some(-1), None), "-1::timestamp[ns]"),
            (S::DurationSecond(Some(3)), "3::duration[s]"),
            (
                S::IntervalYearMonth(Some(14)),
                "14 months::interval[year_month]",
            ),
            (
                S::IntervalMonthDayNano(Some(arrow_array::types::IntervalMonthDayNano::new(
                    1, 2, 3,
                ))),
                "1 months 2 days 3 ns::interval[month_day_nano]",
            ),
        ];
        for (v, want) in cases {
            assert_eq!(literal(&v, at()).ok().as_deref(), Some(want), "{v:?}");
        }
        assert!(
            literal(
                &S::List(Arc::new(arrow_array::ListArray::new_null(
                    Arc::new(Field::new("item", DataType::Int64, true)),
                    1
                ))),
                at()
            )
            .is_err()
        );
    }
}
