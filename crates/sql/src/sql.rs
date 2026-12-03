//! A transform's statements: parsed once, then planned against a catalog as
//! often as the streams' schemas change.

use std::collections::{BTreeSet, HashSet};
use std::ops::ControlFlow;

use datafusion_expr::LogicalPlan;
use datafusion_sql::sqlparser::ast::{self, Spanned};
use datafusion_sql::sqlparser::parser::Parser;
use datafusion_sql::sqlparser::tokenizer::Span;
use openetl_normalize::naming::{RESERVED_PREFIX, reserved};

use crate::catalog::written;
use crate::dialect::Postgres;
use crate::functions::FUNCTIONS;
use crate::plan::{Operator, Plan, Statement, Step, View};
use crate::{Catalog, Class, Error, ErrorKind, Errors, Note, Position, bind, lower};

/// The most views a view reads through, one reading the next: planning
/// recurses through each, so the chain is bounded.
pub const VIEW_DEPTH: usize = 32;

/// The stack planning runs with, on a thread of its own: enough for a
/// chain of [`VIEW_DEPTH`] views in a debug build, several times over,
/// whatever thread asks for the plan.
const STACK: usize = 64 << 20;

/// A transform's SQL, parsed.
#[derive(Debug)]
pub struct Sql {
    items: Vec<Item>,
}

#[derive(Debug)]
enum Item {
    View {
        /// As SQL folds it: an unquoted name in lower case.
        name: String,
        ident: ast::Ident,
        query: ast::Query,
    },
    Insert {
        at: Position,
        target: Vec<ast::Ident>,
        query: ast::Query,
    },
}

/// Plans a transform's SQL against the streams it reads.
pub fn plan(sql: &str, catalog: &Catalog) -> Result<Plan, Errors> {
    Sql::parse(sql)?.plan(catalog)
}

impl Sql {
    /// Parses `INSERT INTO … SELECT` and `CREATE VIEW … AS SELECT`
    /// statements, separated by semicolons. Names aren't resolved until
    /// [`Sql::plan`].
    pub fn parse(text: &str) -> Result<Self, Errors> {
        let parsed = Parser::parse_sql(&Postgres, text).map_err(syntax)?;
        let mut items = Vec::with_capacity(parsed.len());
        let mut errors = Vec::new();
        for s in parsed {
            match item(s) {
                Ok(i) => {
                    let (query, at) = match &i {
                        Item::View { ident, query, .. } => (query, pos(ident.span)),
                        Item::Insert { at, query, .. } => (query, *at),
                    };
                    errors.extend(crate::surface::check(query, at));
                    items.push(i);
                }
                Err(e) => errors.push(e),
            }
        }
        let mut views: Vec<&ast::Ident> = Vec::new();
        for i in &items {
            if let Item::View { name, ident, .. } = i {
                if reserved(name) {
                    errors.push(Error::at(
                        ErrorKind::Name,
                        pos(ident.span),
                        format!(
                            "view {name}: names that start with {RESERVED_PREFIX} are OpenETL's own"
                        ),
                    ));
                }
                if views.iter().any(|v| same(&fold(v), name)) {
                    errors.push(Error::at(
                        ErrorKind::Name,
                        pos(ident.span),
                        format!("there's already a view {name}"),
                    ));
                }
                views.push(ident);
            }
        }
        if errors.is_empty() && !items.iter().any(|i| matches!(i, Item::Insert { .. })) {
            errors.push(Error::new(
                ErrorKind::Unsupported,
                None,
                "a transform writes at least one output, with INSERT INTO … SELECT",
            ));
        }
        if !errors.is_empty() {
            return Err(Errors::new(errors));
        }
        Ok(Sql { items })
    }

    /// Plans every statement and view against the streams' schemas. Each
    /// statement that can't be planned gives its errors, and a statement
    /// that reads a view that can't be planned gives none of its own for it.
    /// It runs on a thread of its own, with a stack sized for the deepest
    /// chain of views it takes.
    pub fn plan(&self, catalog: &Catalog) -> Result<Plan, Errors> {
        std::thread::scope(|s| {
            let planning = std::thread::Builder::new()
                .name("openetl-sql-plan".into())
                .stack_size(STACK)
                .spawn_scoped(s, || self.plan_here(catalog))
                .map_err(|e| {
                    Errors::new(vec![Error::new(
                        ErrorKind::Internal,
                        None,
                        format!("planning needs a thread: {e}"),
                    )])
                })?;
            planning
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        })
    }

    fn plan_here(&self, catalog: &Catalog) -> Result<Plan, Errors> {
        let mut errors = Vec::new();
        let mut notes = Vec::new();

        let outputs = self.outputs(catalog, &mut errors, &mut notes);
        let output_names: Vec<&str> = outputs.iter().flatten().map(|(n, _)| n.as_str()).collect();
        let view_names: Vec<(usize, &str, &ast::Ident)> = self
            .items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| match item {
                Item::View { name, ident, .. } => Some((i, name.as_str(), ident)),
                Item::Insert { .. } => None,
            })
            .collect();
        for (_, name, ident) in &view_names {
            let taken = if !catalog.fitting(&[ast::Ident::new(*name)]).is_empty() {
                Some("a source stream's")
            } else if output_names.iter().any(|o| same(o, name)) {
                Some("an output's")
            } else {
                None
            };
            if let Some(whose) = taken {
                errors.push(Error::at(
                    ErrorKind::Name,
                    pos(ident.span),
                    format!("view {name} has {whose} name: a view needs a name of its own"),
                ));
            }
        }

        let mut views: Vec<Defined> = Vec::new();
        let mut statements = Vec::new();
        let mut planned_views = Vec::new();
        let mut output_index = 0;
        for (index, item) in self.items.iter().enumerate() {
            let later: Vec<&str> = view_names
                .iter()
                .filter(|(i, ..)| *i > index)
                .map(|(_, n, _)| *n)
                .collect();
            match item {
                Item::View { name, ident, query } => {
                    let at = pos(ident.span);
                    let mut check = Check::new(catalog, &views, &later, &output_names, at);
                    check.view = true;
                    let mut query = query.clone();
                    let lineage = check.query(&mut query, true).nondeterministic;
                    notes.append(&mut check.notes);
                    let depth = 1 + check
                        .views
                        .iter()
                        .map(|&v| views[v].depth)
                        .max()
                        .unwrap_or(0);
                    if depth > VIEW_DEPTH {
                        check.errors.push(Error::at(
                            ErrorKind::Unsupported,
                            at,
                            format!(
                                "view {name} is {depth} views deep, counting each view it reads through: views go at most {VIEW_DEPTH} deep; read a view nearer the stream, or merge views into one"
                            ),
                        ));
                    }
                    let mut defined = Defined {
                        name: name.clone(),
                        depth,
                        reads: check.views.clone(),
                        inputs: check.inputs.clone(),
                        nondeterministic: lineage,
                        key: Vec::new(),
                        plan: None,
                        bound: None,
                    };
                    if check.errors.is_empty() && check.views_planned() {
                        match check
                            .lower_row_wise(&query, at)
                            .and_then(|(l, plan)| Ok((l, plan, check.bound(&query, at)?)))
                        {
                            Ok((l, plan, bound)) => {
                                defined.key = l.key.clone();
                                defined.plan = Some(plan);
                                defined.bound = Some(bound);
                                planned_views.push(View {
                                    name: name.clone(),
                                    at,
                                    inputs: defined.inputs.clone(),
                                    schema: l.schema,
                                    key: l.key,
                                });
                            }
                            Err(e) => errors.push(e),
                        }
                    }
                    errors.append(&mut check.errors);
                    views.push(defined);
                }
                Item::Insert { at, query, .. } => {
                    let output = outputs[output_index].clone();
                    output_index += 1;
                    let mut check = Check::new(catalog, &views, &later, &output_names, *at);
                    let mut query = query.clone();
                    check.query(&mut query, true);
                    notes.append(&mut check.notes);
                    if check.errors.is_empty() && check.views_planned() {
                        let name = output.as_ref().map_or("", |(o, _)| o.as_str());
                        match check.lower(&query, *at, name) {
                            Ok(Lowered::RowWise(l)) => {
                                if l.operator.changelog
                                    && l.operator
                                        .steps
                                        .iter()
                                        .any(|s| matches!(s, Step::Filter(_)))
                                {
                                    notes.push(Note {
                                        at: *at,
                                        message: format!(
                                            "{} is a changelog: a row that an update brings into the WHERE without sending a column an output column needs, as Postgres leaves out a large value that didn't change, lands without that column's current value",
                                            l.operator.input
                                        ),
                                    });
                                }
                                if let Some((output, replaces)) = output {
                                    statements.push(Statement {
                                        at: *at,
                                        output,
                                        replaces,
                                        class: Class::RowWise,
                                        inputs: check.inputs.clone(),
                                        views: check
                                            .views
                                            .iter()
                                            .map(|&v| views[v].name.clone())
                                            .collect(),
                                        schema: l.schema,
                                        key: l.key,
                                        operator: Operator::RowWise(l.operator),
                                    });
                                }
                            }
                            Ok(Lowered::GroupWindow(g)) => {
                                let g = *g;
                                if let Some((output, replaces)) = output {
                                    statements.push(Statement {
                                        at: *at,
                                        output,
                                        replaces,
                                        class: Class::GroupWindow,
                                        inputs: check.inputs.clone(),
                                        views: check
                                            .views
                                            .iter()
                                            .map(|&v| views[v].name.clone())
                                            .collect(),
                                        schema: g.schema,
                                        key: g.key,
                                        operator: Operator::GroupWindow(Box::new(g.operator)),
                                    });
                                }
                            }
                            Ok(Lowered::Over(o)) => {
                                let o = *o;
                                if let Some((output, replaces)) = output {
                                    statements.push(Statement {
                                        at: *at,
                                        output,
                                        replaces,
                                        class: Class::Over,
                                        inputs: check.inputs.clone(),
                                        views: check
                                            .views
                                            .iter()
                                            .map(|&v| views[v].name.clone())
                                            .collect(),
                                        schema: o.schema,
                                        key: o.key,
                                        operator: o.operator,
                                    });
                                }
                            }
                            Err(e) => errors.push(e),
                        }
                    }
                    errors.append(&mut check.errors);
                }
            }
        }
        if !errors.is_empty() {
            return Err(Errors::new(errors));
        }
        notes.sort_by_key(|n| n.at);
        notes.dedup();
        Ok(Plan {
            statements,
            views: planned_views,
            notes,
        })
    }

    /// Each statement's output, and whether it replaces a source stream, in
    /// the order they're written; `None` where it doesn't resolve.
    fn outputs(
        &self,
        catalog: &Catalog,
        errors: &mut Vec<Error>,
        notes: &mut Vec<Note>,
    ) -> Vec<Option<(String, bool)>> {
        let mut outputs: Vec<Option<(String, bool)>> = Vec::new();
        for item in &self.items {
            let Item::Insert { target, .. } = item else {
                continue;
            };
            let at = pos(target.iter().fold(Span::empty(), |s, i| s.union(&i.span)));
            let resolved = output(target, catalog, at, notes);
            let resolved = resolved.and_then(|(name, replaces)| {
                if outputs.iter().flatten().any(|(o, _)| *o == name) {
                    return Err(Error::at(
                        ErrorKind::Name,
                        at,
                        format!("{name} is written by an earlier statement: one statement writes each output"),
                    ));
                }
                Ok((name, replaces))
            });
            match resolved {
                Ok(o) => outputs.push(Some(o)),
                Err(e) => {
                    errors.push(e);
                    outputs.push(None);
                }
            }
        }
        outputs
    }
}

/// What the parser's error says, at the position it names.
fn syntax(e: datafusion_sql::sqlparser::parser::ParserError) -> Errors {
    let message = e.to_string();
    let message = message
        .strip_prefix("sql parser error: ")
        .unwrap_or(&message);
    let (message, at) = match message.rsplit_once(" at Line: ") {
        Some((m, rest)) => {
            let at = rest.split_once(", Column: ").and_then(|(l, c)| {
                Some(Position {
                    line: l.trim().parse().ok()?,
                    column: c.trim().parse().ok()?,
                })
            });
            (m, at)
        }
        None => (message, None),
    };
    Error::new(ErrorKind::Syntax, at, message).into()
}

fn item(s: ast::Statement) -> Result<Item, Error> {
    let at = pos(s.span());
    match s {
        ast::Statement::Insert(insert) => {
            // Every field, so that a parser that adds one doesn't build
            // until it's classified.
            let ast::Insert {
                insert_token,
                optimizer_hints,
                or,
                ignore,
                into,
                table,
                table_alias,
                columns,
                overwrite,
                source,
                assignments,
                partitioned,
                after_columns,
                has_table_keyword,
                on,
                returning,
                output,
                replace_into,
                priority,
                insert_alias,
                settings,
                format_clause,
                multi_table_insert_type,
                multi_table_into_clauses,
                multi_table_when_clauses,
                multi_table_else_clause,
            } = insert;
            let at = Position::of(insert_token.0.span).unwrap_or(at);
            let unsupported = |what: &str| {
                Error::at(
                    ErrorKind::Unsupported,
                    at,
                    format!("INSERT INTO takes an output's name and a SELECT, without {what}"),
                )
            };
            if !columns.is_empty() {
                return Err(unsupported(
                    "a list of columns: the SELECT names the output's columns",
                ));
            }
            if on.is_some() {
                return Err(unsupported("ON CONFLICT"));
            }
            if returning.is_some() {
                return Err(unsupported("RETURNING"));
            }
            if !into
                || has_table_keyword
                || replace_into
                || !optimizer_hints.is_empty()
                || table_alias.is_some()
                || or.is_some()
                || ignore
                || overwrite
                || !assignments.is_empty()
                || partitioned.is_some()
                || !after_columns.is_empty()
                || output.is_some()
                || priority.is_some()
                || insert_alias.is_some()
                || settings.is_some()
                || format_clause.is_some()
                || multi_table_insert_type.is_some()
                || !multi_table_into_clauses.is_empty()
                || !multi_table_when_clauses.is_empty()
                || multi_table_else_clause.is_some()
            {
                return Err(unsupported("anything else"));
            }
            let target = match &table {
                ast::TableObject::TableName(n) => idents(n)?,
                ast::TableObject::TableFunction(_) | ast::TableObject::TableQuery(_) => {
                    return Err(unsupported("a table function"));
                }
            };
            let Some(query) = source else {
                return Err(unsupported("a missing SELECT"));
            };
            Ok(Item::Insert {
                at,
                target,
                query: *query,
            })
        }
        ast::Statement::CreateView(v) => {
            let ast::CreateView {
                or_alter,
                or_replace,
                materialized,
                secure,
                name,
                name_before_not_exists: _,
                columns,
                query,
                options,
                cluster_by,
                comment,
                with_no_schema_binding,
                if_not_exists,
                temporary,
                copy_grants,
                to,
                params,
            } = v;
            let name_at = pos(name.span());
            if or_alter
                || or_replace
                || materialized
                || secure
                || if_not_exists
                || temporary
                || copy_grants
                || with_no_schema_binding
                || comment.is_some()
                || to.is_some()
                || params.is_some()
                || !cluster_by.is_empty()
                || !columns.is_empty()
                || !matches!(options, ast::CreateTableOptions::None)
            {
                return Err(Error::at(
                    ErrorKind::Unsupported,
                    name_at,
                    "CREATE VIEW takes a name and AS SELECT, and nothing else: \
                     the SELECT names the view's columns",
                ));
            }
            let parts = idents(&name)?;
            let [ident] = parts.as_slice() else {
                return Err(Error::at(
                    ErrorKind::Name,
                    name_at,
                    format!(
                        "a view's name is one identifier, never qualified: quote it, as \"{}\", if it has dots",
                        parts
                            .iter()
                            .map(|p| p.value.as_str())
                            .collect::<Vec<_>>()
                            .join(".")
                    ),
                ));
            };
            Ok(Item::View {
                name: fold(ident),
                ident: ident.clone(),
                query: *query,
            })
        }
        ast::Statement::Query(_) => Err(Error::at(
            ErrorKind::Unsupported,
            at,
            "a SELECT on its own writes nothing: write INSERT INTO output SELECT …, or name it with CREATE VIEW",
        )),
        other => Err(Error::at(
            ErrorKind::Unsupported,
            at,
            format!(
                "a transform's statements are INSERT INTO … SELECT and CREATE VIEW … AS SELECT, not {}",
                keyword(&other)
            ),
        )),
    }
}

/// The first words of a statement, for messages.
fn keyword(s: &ast::Statement) -> String {
    s.to_string()
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ")
}

fn idents(n: &ast::ObjectName) -> Result<Vec<ast::Ident>, Error> {
    n.0.iter()
        .map(|p| match p {
            ast::ObjectNamePart::Identifier(i) => Ok(i.clone()),
            other => Err(Error::at(
                ErrorKind::Unsupported,
                pos(other.span()),
                "a name is identifiers separated by dots",
            )),
        })
        .collect()
}

/// An identifier as SQL folds it: unquoted ones to lower case.
fn fold(i: &ast::Ident) -> String {
    match i.quote_style {
        Some(_) => i.value.clone(),
        None => i.value.to_lowercase(),
    }
}

fn same(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

fn pos(span: Span) -> Position {
    Position::of(span).unwrap_or_default()
}

/// The qualifier a name starts with: an unquoted `source` or `destination`
/// before at least one more part.
fn qualifier(parts: &[ast::Ident]) -> Option<&'static str> {
    let [first, _, ..] = parts else {
        return None;
    };
    if first.quote_style.is_some() {
        return None;
    }
    ["source", "destination"]
        .into_iter()
        .find(|q| first.value.eq_ignore_ascii_case(q))
}

/// The output an `INSERT INTO` writes, and whether it replaces a stream.
fn output(
    target: &[ast::Ident],
    catalog: &Catalog,
    at: Position,
    notes: &mut Vec<Note>,
) -> Result<(String, bool), Error> {
    let name_error = |m: String| Error::at(ErrorKind::Name, at, m);
    let rest = match qualifier(target) {
        Some("source") => {
            return Err(name_error(format!(
                "source. names a source's stream, which INSERT INTO doesn't write: write INSERT INTO {} or INSERT INTO destination.{}",
                written(&target[1..]),
                written(&target[1..]),
            )));
        }
        Some(_) => {
            if let [only] = catalog.fitting(target).as_slice() {
                notes.push(Note {
                    at,
                    message: format!(
                        "destination. is a qualifier here, so this writes {}; the source's stream {only} is written as INSERT INTO \"{only}\"",
                        written(&target[1..])
                    ),
                });
            }
            &target[1..]
        }
        None => target,
    };
    match catalog.fitting(rest).as_slice() {
        [stream] => Ok(((*stream).to_owned(), true)),
        [] => match rest {
            [one] if reserved(&fold(one)) => Err(name_error(format!(
                "output {}: names that start with {RESERVED_PREFIX} are OpenETL's own",
                fold(one)
            ))),
            [one] => Ok((fold(one), false)),
            _ => Err(name_error(format!(
                "{} isn't a source's stream, and a new output's name is one identifier: quote it, as \"{}\", if it has dots",
                written(rest),
                rest.iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            ))),
        },
        several => Err(name_error(ambiguous(rest, several))),
    }
}

fn ambiguous(parts: &[ast::Ident], streams: &[&str]) -> String {
    format!(
        "{} fits the streams {}, which differ only by case: quote the name to pick one",
        written(parts),
        streams.join(" and ")
    )
}

/// A view defined so far.
#[derive(Debug)]
struct Defined {
    name: String,
    /// 1, and one more than the deepest view it reads.
    depth: usize,
    /// The views it reads, directly or not, by index.
    reads: BTreeSet<usize>,
    inputs: Vec<String>,
    nondeterministic: HashSet<String>,
    key: Vec<String>,
    /// What binding gave, which is inlined into each plan that reads it.
    /// `None` if it didn't plan, and then what reads it isn't planned
    /// either.
    plan: Option<LogicalPlan>,
    /// As it binds, before any rewrite, which is inlined into the bound
    /// plan of each statement that reads it; with `plan`.
    bound: Option<LogicalPlan>,
}

/// The names of a query's output columns that a function that isn't
/// deterministic feeds, in lower case.
type Lineage = HashSet<String>;

/// What a query or FROM gives a SELECT to read.
#[derive(Debug, Default)]
struct Read {
    /// Its columns' names, spelled as they are.
    columns: Vec<String>,
    nondeterministic: Lineage,
    /// Its key, where it's a stream or a view.
    key: Option<Vec<String>>,
}

/// A name in lower case, to compare without regard to case.
fn lower(i: &ast::Ident) -> String {
    i.value.to_lowercase()
}

const WINDOWS: [&str; 3] = ["tumble", "hop", "session"];

/// Aggregates, which a later tier runs.
const AGGREGATES: &[&str] = &[
    "any_value",
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "array_agg",
    "avg",
    "bit_and",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "corr",
    "count",
    "covar",
    "covar_pop",
    "covar_samp",
    "every",
    "grouping",
    "max",
    "mean",
    "median",
    "min",
    "percentile_cont",
    "quantile_cont",
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "string_agg",
    "sum",
    "var",
    "var_pop",
    "var_samp",
    "variance",
];

/// Functions that only run `OVER` a window of rows.
const WINDOW_FUNCTIONS: &[&str] = &[
    "cume_dist",
    "dense_rank",
    "first_value",
    "lag",
    "last_value",
    "lead",
    "nth_value",
    "ntile",
    "percent_rank",
    "rank",
    "row_number",
];

/// Checks a statement's or a view's query before binding, resolves the
/// names it reads, and rewrites them for binding: a stream as its whole name,
/// a view as itself.
struct Check<'a> {
    catalog: &'a Catalog,
    defined: &'a [Defined],
    later: &'a [&'a str],
    outputs: &'a [&'a str],
    at: Position,
    errors: Vec<Error>,
    notes: Vec<Note>,
    later_tiers: HashSet<Class>,
    inputs: Vec<String>,
    views: BTreeSet<usize>,
    /// The outermost SELECT, to say where it gives a column or loses a key.
    top: Option<Top>,
    /// Where the first WHERE written in the query is.
    filter_at: Option<Position>,
    /// The stream or view FROM read: the name it was written with where it
    /// has no alias of its own (empty otherwise), and what qualifies its
    /// columns, for the SELECT that reads it.
    qualified_as: Option<(Vec<ast::Ident>, ast::Ident)>,
    /// It checks a view's query, which is row-wise.
    view: bool,
    /// Where the outermost SELECT's GROUP BY has its window.
    window: Option<Position>,
    /// Where the first window function computed OVER is, in any SELECT.
    over: Option<Position>,
}

/// A statement's query, lowered.
enum Lowered {
    RowWise(lower::Lowered),
    GroupWindow(Box<crate::window::Lowered>),
    Over(Box<crate::over::Lowered>),
}

struct Top {
    at: Position,
    items: Vec<ast::SelectItem>,
    /// The key of the stream or view it reads; `None` for a subquery.
    key: Option<Vec<String>>,
}

impl<'a> Check<'a> {
    fn new(
        catalog: &'a Catalog,
        defined: &'a [Defined],
        later: &'a [&'a str],
        outputs: &'a [&'a str],
        at: Position,
    ) -> Self {
        Check {
            catalog,
            defined,
            later,
            outputs,
            at,
            errors: Vec::new(),
            notes: Vec::new(),
            later_tiers: HashSet::new(),
            inputs: Vec::new(),
            views: BTreeSet::new(),
            top: None,
            filter_at: None,
            qualified_as: None,
            view: false,
            window: None,
            over: None,
        }
    }

    fn at(&self, span: Span) -> Position {
        Position::of(span).unwrap_or(self.at)
    }

    fn unsupported(&mut self, span: Span, message: impl Into<String>) {
        let at = self.at(span);
        self.errors
            .push(Error::at(ErrorKind::Unsupported, at, message));
    }

    /// One error per class a statement needs a later tier for.
    fn later_tier(&mut self, class: Class, span: Span, what: &str) {
        if self.later_tiers.insert(class) {
            let at = self.at(span);
            self.errors.push(Error::later_tier(class, at, what));
        }
    }

    fn views_planned(&self) -> bool {
        self.views.iter().all(|&v| self.defined[v].plan.is_some())
    }

    fn query(&mut self, q: &mut ast::Query, top: bool) -> Read {
        let span = q.span();
        // Every field, so that a parser that adds one doesn't build until
        // it's classified.
        let ast::Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = q;
        if let Some(w) = with {
            self.unsupported(
                w.with_token.0.span,
                "WITH isn't supported: name the query with CREATE VIEW, before the statements that read it",
            );
            return Read::default();
        }
        if let Some(o) = order_by {
            let span = match &o.kind {
                ast::OrderByKind::Expressions(e) => {
                    e.first().map_or(Span::empty(), |e| e.expr.span())
                }
                ast::OrderByKind::All(_) => Span::empty(),
            };
            self.unsupported(span, "a stream has no order, so ORDER BY is refused");
        }
        if let Some(l) = limit_clause {
            self.unsupported(
                l.span(),
                "a stream has no end, so LIMIT and OFFSET are refused",
            );
        }
        if fetch.is_some() {
            self.unsupported(Span::empty(), "a stream has no end, so FETCH is refused");
        }
        if !locks.is_empty()
            || for_clause.is_some()
            || settings.is_some()
            || format_clause.is_some()
            || !pipe_operators.is_empty()
        {
            self.unsupported(
                span,
                "a statement is a SELECT, without locks, settings, formats or pipes",
            );
        }
        match body.as_mut() {
            ast::SetExpr::Select(s) => self.select(s, top),
            ast::SetExpr::Query(inner) => self.query(inner, top),
            ast::SetExpr::SetOperation {
                left: _,
                op: _,
                set_quantifier: _,
                right,
            } => {
                self.unsupported(right.span(), "UNION, INTERSECT and EXCEPT aren't supported");
                Read::default()
            }
            ast::SetExpr::Values(v) => {
                self.unsupported(v.span(), "a statement reads a stream or a view, not VALUES");
                Read::default()
            }
            other @ (ast::SetExpr::Insert(_)
            | ast::SetExpr::Update(_)
            | ast::SetExpr::Delete(_)
            | ast::SetExpr::Merge(_)
            | ast::SetExpr::Table(_)) => {
                self.unsupported(other.span(), "a statement is a SELECT");
                Read::default()
            }
        }
    }

    fn select(&mut self, s: &mut ast::Select, top: bool) -> Read {
        let select_span = s.select_token.0.span;
        let as_written = s.projection.clone();
        // Every field, so that a parser that adds one doesn't build until
        // it's classified. The clauses transforms take are checked below.
        let ast::Select {
            select_token: _,
            optimizer_hints,
            distinct,
            select_modifiers,
            top: top_clause,
            top_before_distinct: _,
            projection,
            exclude,
            into,
            from: _,
            lateral_views,
            prewhere,
            selection: _,
            connect_by,
            group_by: _,
            cluster_by,
            distribute_by,
            sort_by,
            having: _,
            named_window: _,
            qualify: _,
            window_before_qualify: _,
            value_table_mode,
            flavor,
        } = &*s;
        if !optimizer_hints.is_empty()
            || select_modifiers.is_some()
            || top_clause.is_some()
            || exclude.is_some()
            || into.is_some()
            || !lateral_views.is_empty()
            || prewhere.is_some()
            || !connect_by.is_empty()
            || !cluster_by.is_empty()
            || !distribute_by.is_empty()
            || !sort_by.is_empty()
            || value_table_mode.is_some()
            || !matches!(flavor, ast::SelectFlavor::Standard)
        {
            self.unsupported(select_span, "this SELECT has clauses transforms don't run");
        }
        if matches!(distinct, Some(ast::Distinct::All)) {
            self.unsupported(select_span, "SELECT ALL isn't supported: write SELECT");
        }
        for item in projection {
            self.select_item(item);
        }

        // Before qualified names are rewritten, which moves their spans.
        if let Some(w) = &s.selection {
            let at = self.at(w.span());
            self.filter_at = Some(self.filter_at.map_or(at, |f| f.min(at)));
        }
        // A window's bounds before names resolve, so that window_start and
        // window_end are the window's, whatever columns FROM has.
        if let Some((span, name)) = crate::window::stray(s) {
            self.unsupported(
                span,
                format!(
                    "{name} is a group window, which goes in GROUP BY: select window_start and window_end for its bounds"
                ),
            );
        }
        for (span, m) in crate::window::bounds_of(s) {
            self.unsupported(span, m);
        }
        let mut read = Read::default();
        match s.from.as_mut_slice() {
            [] => self.unsupported(
                select_span,
                "a SELECT reads a stream or a view: it needs a FROM",
            ),
            [first, others @ ..] => {
                if let Some(o) = others.first() {
                    self.later_tier(Class::Join, o.relation.span(), "reading two relations");
                }
                if let Some(j) = first.joins.first() {
                    self.later_tier(Class::Join, j.relation.span(), "a join");
                }
                read = self.relation(&mut first.relation);
                let alias = match self.qualified_as.take() {
                    Some((written, alias)) => {
                        for (span, m) in unqualify(s, &written, &alias) {
                            let at = self.at(span);
                            self.errors.push(Error::at(ErrorKind::Name, at, m));
                        }
                        Some(alias)
                    }
                    None => None,
                };
                self.columns(s, &read.columns, alias.as_ref());
            }
        }
        for (span, m) in crate::zone::rewrite(s) {
            self.unsupported(span, m);
        }
        let _ = ast::visit_expressions_mut(&mut s.projection, count_rows);
        let _ = ast::visit_expressions_mut(&mut s.qualify, count_rows);
        let from = &read.nondeterministic;

        // Aggregates, windows and subqueries, wherever they are.
        let before = self.later_tiers.len();
        let mut aggregate = None;
        let mut unsupported_aggregate = None;
        let mut over_specs = Vec::new();
        let mut subquery = None;
        let mut window_only = None;
        let mut over_in_where = None;
        {
            let mut look = |e: &ast::Expr| {
                match e {
                    ast::Expr::Function(f) => {
                        let name = function_name(f);
                        match &f.over {
                            Some(w) => {
                                // An argument, or DISTINCT without one.
                                let args = match &f.args {
                                    ast::FunctionArguments::None => false,
                                    ast::FunctionArguments::Subquery(_) => true,
                                    ast::FunctionArguments::List(l) => {
                                        !l.args.is_empty() || l.duplicate_treatment.is_some()
                                    }
                                };
                                let shape = Called {
                                    filtered: f.filter.is_some(),
                                    args,
                                };
                                over_specs.push((f.span(), name, shape, w.clone()))
                            }
                            None if AGGREGATES.contains(&name.as_str()) => {
                                aggregate.get_or_insert(f.span());
                                if !crate::window::AGGREGATES.contains(&name.as_str()) {
                                    unsupported_aggregate.get_or_insert((f.span(), name));
                                }
                            }
                            None if WINDOW_FUNCTIONS.contains(&name.as_str()) => {
                                window_only.get_or_insert((f.span(), name));
                            }
                            None => {}
                        }
                    }
                    ast::Expr::Subquery(_)
                    | ast::Expr::InSubquery { .. }
                    | ast::Expr::Exists { .. } => {
                        subquery.get_or_insert(e.span());
                    }
                    _ => {}
                }
                ControlFlow::<()>::Continue(())
            };
            let _ = ast::visit_expressions(&s.projection, &mut look);
            let _ = ast::visit_expressions(&s.selection, &mut look);
            let _ = ast::visit_expressions(&s.having, &mut look);
            let _ = ast::visit_expressions(&s.qualify, &mut look);
        }
        let _ = ast::visit_expressions(&s.selection, |e| {
            if let ast::Expr::Function(f) = e
                && f.over.is_some()
            {
                over_in_where = Some(f.span());
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        if let Some(span) = subquery {
            self.later_tier(Class::Join, span, "a subquery");
        }
        for (span, name, shape, w) in &over_specs {
            self.over_function(*span, name, *shape);
            if let ast::WindowType::WindowSpec(spec) = w {
                self.range_offset(*span, name, spec);
            }
        }
        if let Some((span, name)) = window_only {
            self.unsupported(
                span,
                format!(
                    "{name} is a window function, which takes OVER: {name}(…) OVER (PARTITION BY … ORDER BY …)"
                ),
            );
        }
        if let Some(w) = s.named_window.first() {
            self.unsupported(
                w.0.span,
                "WINDOW isn't supported: write each OVER (…) in full",
            );
        } else if let Some((span, ..)) = over_specs.iter().find(|(.., w)| match w {
            ast::WindowType::NamedWindow(_) => true,
            ast::WindowType::WindowSpec(spec) => spec.window_name.is_some(),
        }) {
            self.unsupported(*span, "WINDOW isn't supported: write each OVER (…) in full");
        }
        if let Some(span) = over_in_where {
            self.unsupported(
                span,
                "WHERE runs before OVER, so it can't read OVER's values: compare them in QUALIFY, or in the WHERE of a SELECT that reads this one",
            );
        }
        if let Some(first) = over_specs.iter().map(|(span, ..)| self.at(*span)).min() {
            if self.view {
                self.errors.push(Error::at(
                    ErrorKind::Unsupported,
                    first,
                    "a view is row-wise, so it can't compute OVER: compute it in the INSERT INTO … SELECT that reads the view",
                ));
            }
            self.over = Some(self.over.map_or(first, |o| o.min(first)));
        }
        for (.., w) in &over_specs {
            if let ast::WindowType::WindowSpec(spec) = w {
                self.deterministic(&spec.partition_by, from, "a window's partition");
                let order: Vec<ast::Expr> = spec.order_by.iter().map(|o| o.expr.clone()).collect();
                self.deterministic(&order, from, "a window's order");
            }
        }
        for w in &s.named_window {
            if let ast::NamedWindowExpr::WindowSpec(spec) = &w.1 {
                self.deterministic(&spec.partition_by, from, "a window's partition");
            }
        }
        match s.group_by.clone() {
            ast::GroupByExpr::All(_) => {
                self.later_tier(Class::Updating, select_span, "GROUP BY ALL");
            }
            ast::GroupByExpr::Expressions(exprs, modifiers) if !exprs.is_empty() => {
                let windows: Vec<&ast::Expr> = exprs
                    .iter()
                    .filter(|e| {
                        matches!(e, ast::Expr::Function(f) if WINDOWS.contains(&function_name(f).as_str()))
                    })
                    .collect();
                match windows.as_slice() {
                    [] => self.later_tier(
                        Class::Updating,
                        exprs[0].span(),
                        "GROUP BY without a window",
                    ),
                    [w] => {
                        let at = self.at(w.span());
                        if !modifiers.is_empty()
                            || exprs.iter().any(|e| {
                                matches!(
                                    e,
                                    ast::Expr::Rollup(_)
                                        | ast::Expr::Cube(_)
                                        | ast::Expr::GroupingSets(_)
                                )
                            })
                        {
                            self.unsupported(
                                select_span,
                                "a group window groups by its window and columns, without ROLLUP, CUBE or GROUPING SETS",
                            );
                        }
                        if let Some((span, name)) = &unsupported_aggregate {
                            let at = self.at(*span);
                            self.errors.push(Error::at(
                                ErrorKind::Unsupported,
                                at,
                                format!(
                                    "{name} isn't an aggregate transforms run: a group window takes {}",
                                    crate::window::NAMED
                                ),
                            ));
                        }
                        self.group_window(at, top);
                    }
                    [_, second, ..] => self.unsupported(
                        second.span(),
                        "a group window groups by one window: tumble, hop or session",
                    ),
                }
                let mut nested = None;
                let _ = ast::visit_expressions(&exprs, |e| {
                    if let ast::Expr::Function(f) = e
                        && WINDOWS.contains(&function_name(f).as_str())
                        && !exprs.contains(e)
                    {
                        nested = Some((e.span(), function_name(f)));
                        return ControlFlow::Break(());
                    }
                    ControlFlow::Continue(())
                });
                if let Some((span, name)) = nested {
                    self.unsupported(
                        span,
                        format!(
                            "{name} is a group window, which GROUP BY takes as it is, beside the columns it groups by"
                        ),
                    );
                }
                self.deterministic(&exprs, from, "a group's key");
            }
            ast::GroupByExpr::Expressions(..) => {
                if let Some(span) = aggregate {
                    self.later_tier(Class::Updating, span, "an aggregate without a window");
                } else if let Some(h) = &s.having {
                    self.later_tier(Class::Updating, h.span(), "HAVING without a window");
                }
            }
        }
        if matches!(
            s.distinct,
            Some(ast::Distinct::Distinct | ast::Distinct::On(_))
        ) {
            self.later_tier(Class::Updating, select_span, "DISTINCT");
        }
        let later = self.later_tiers.len() > before;

        let mut lineage = Lineage::new();
        let mut columns: Vec<String> = Vec::new();
        // The output's names so far, in lower case. A wildcard's own columns
        // aren't compared with each other: they're what FROM reads, as it
        // reads them.
        let mut earlier: HashSet<String> = HashSet::new();
        for item in &s.projection {
            let (given, wildcard) = match item {
                ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(i)) => (vec![fold(i)], false),
                ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(p)) => {
                    (p.last().map(fold).into_iter().collect(), false)
                }
                ast::SelectItem::ExprWithAlias { alias, .. } => (vec![fold(alias)], false),
                ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => {
                    (read.columns.clone(), true)
                }
                _ => (Vec::new(), false),
            };
            let mut these = Vec::with_capacity(given.len());
            for name in given {
                let lowered = name.to_lowercase();
                if earlier.contains(&lowered) {
                    let at = self.at(item.span());
                    let message = if wildcard {
                        format!(
                            "* gives a column {name}, and there's already one: name the other one differently with AS"
                        )
                    } else {
                        format!(
                            "there's already a column {name}: give this one another name with AS"
                        )
                    };
                    self.errors.push(Error::at(ErrorKind::Bind, at, message));
                }
                these.push(lowered);
                columns.push(name);
            }
            earlier.extend(these);
        }
        for (n, item) in s.projection.iter().enumerate() {
            match item {
                ast::SelectItem::UnnamedExpr(e) => match e {
                    ast::Expr::Identifier(i) => {
                        if from.contains(&lower(i)) {
                            lineage.insert(lower(i));
                        }
                    }
                    ast::Expr::CompoundIdentifier(parts) => {
                        if let Some(last) = parts.last()
                            && from.contains(&lower(last))
                        {
                            lineage.insert(lower(last));
                        }
                    }
                    _ if later => {}
                    _ => {
                        let e = match as_written.get(n) {
                            Some(ast::SelectItem::UnnamedExpr(w)) => w,
                            _ => e,
                        };
                        self.unsupported(e.span(), format!("name this column: {e} AS name"));
                    }
                },
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    if self.feeds_nondeterministic(expr, from).is_some() {
                        lineage.insert(lower(alias));
                    }
                }
                ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => {
                    lineage.extend(from.iter().cloned());
                }
                other => self.unsupported(other.span(), "this SELECT item isn't supported"),
            }
        }
        if top {
            self.top = Some(Top {
                at: self.at(select_span),
                items: s.projection.clone(),
                key: read.key.clone(),
            });
        }
        Read {
            columns,
            nondeterministic: lineage,
            key: None,
        }
    }

    /// Refuses what a SELECT list's `*` or `x.*` writes besides itself, and
    /// an alias of the engine's. Other items are checked where the list is
    /// read.
    fn select_item(&mut self, item: &ast::SelectItem) {
        let options = match item {
            ast::SelectItem::ExprWithAlias { expr: _, alias } => {
                if let Some(m) = crate::surface::engine_name(alias) {
                    let at = self.at(alias.span);
                    self.errors.push(Error::at(ErrorKind::Name, at, m));
                }
                return;
            }
            ast::SelectItem::UnnamedExpr(_)
            | ast::SelectItem::ExprWithAliases {
                expr: _,
                aliases: _,
            } => return,
            ast::SelectItem::Wildcard(o) => o,
            ast::SelectItem::QualifiedWildcard(kind, o) => {
                match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(_) => {}
                    ast::SelectItemQualifiedWildcardKind::Expr(e) => {
                        self.unsupported(e.span(), "* follows a name, as t.*, not an expression")
                    }
                }
                o
            }
        };
        let ast::WildcardAdditionalOptions {
            wildcard_token: _,
            opt_ilike,
            opt_exclude,
            opt_except,
            opt_replace,
            opt_rename,
            opt_alias,
        } = options;
        if opt_ilike.is_some()
            || opt_exclude.is_some()
            || opt_except.is_some()
            || opt_replace.is_some()
            || opt_rename.is_some()
            || opt_alias.is_some()
        {
            self.unsupported(
                item.span(),
                "* stands alone, without EXCLUDE, EXCEPT, REPLACE, RENAME, ILIKE or an alias: name the columns instead",
            );
        }
    }

    /// Gives each unquoted column name in a SELECT's clauses the
    /// spelling of the one column of what FROM reads that it fits without
    /// regard to case, quoted, so binding takes it as it is. A name that fits
    /// none is left for binding to refuse; one that fits several is refused
    /// here. A qualified name is taken where its qualifier is FROM's alias.
    fn columns(&mut self, s: &mut ast::Select, columns: &[String], alias: Option<&ast::Ident>) {
        let mut refused = Vec::new();
        let mut resolve = |i: &mut ast::Ident| {
            if i.quote_style.is_some() {
                return;
            }
            let fits: Vec<&String> = columns.iter().filter(|c| same(c, &i.value)).collect();
            match fits.as_slice() {
                [] => {}
                [one] => {
                    i.value = (*one).clone();
                    i.quote_style = Some('"');
                }
                several => refused.push((
                    i.span,
                    format!(
                        "{i} fits the columns {}, which differ only by case: quote the name to pick one",
                        several
                            .iter()
                            .map(|c| format!("\"{c}\""))
                            .collect::<Vec<_>>()
                            .join(" and ")
                    ),
                )),
            }
        };
        // A column's field read with a dot, as s.a or t.s.a.
        let mut dotted = Vec::new();
        let is_column = |i: &ast::Ident| match i.quote_style {
            Some(_) => columns.contains(&i.value),
            None => columns.iter().any(|c| same(c, &i.value)),
        };
        let mut visit = |e: &mut ast::Expr| {
            match e {
                ast::Expr::Identifier(i) => resolve(i),
                ast::Expr::CompoundIdentifier(p) => {
                    let qualified = alias.is_some_and(|a| fold(a) == fold(&p[0]));
                    match (qualified, p.as_mut_slice()) {
                        (true, [_, column]) => resolve(column),
                        (true, [_, column, field, ..]) | (false, [column, field, ..])
                            if is_column(column) =>
                        {
                            dotted.push((
                                column.span.union(&field.span),
                                format!(
                                    "{column}.{field} reads a field with a dot, which transforms don't: write {column}['{}']",
                                    field.value
                                ),
                            ));
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        };
        let _ = ast::visit_expressions_mut(&mut s.projection, &mut visit);
        let _ = ast::visit_expressions_mut(&mut s.selection, &mut visit);
        if let ast::GroupByExpr::Expressions(exprs, _) = &mut s.group_by {
            let _ = ast::visit_expressions_mut(exprs, &mut visit);
        }
        let _ = ast::visit_expressions_mut(&mut s.having, &mut visit);
        let _ = ast::visit_expressions_mut(&mut s.qualify, &mut visit);
        for (span, m) in refused {
            let at = self.at(span);
            self.errors.push(Error::at(ErrorKind::Name, at, m));
        }
        for (span, m) in dotted {
            self.unsupported(span, m);
        }
    }

    /// Refuses a function OVER doesn't take.
    fn over_function(&mut self, span: Span, name: &str, shape: Called) {
        let filtered = shape.filtered;
        match name {
            "row_number" if filtered || shape.args => {
                self.unsupported(span, "ROW_NUMBER() takes nothing but OVER (…)")
            }
            "lag" | "first_value" if filtered => self.unsupported(
                span,
                format!("{name} takes no FILTER, which is for aggregates"),
            ),
            n if crate::over::FUNCTIONS.contains(&n) => {}
            "rank" | "dense_rank" => self.later_tier(Class::Updating, span, &format!("{name}()")),
            "lead" => self.unsupported(
                span,
                "lead reads rows after the current one, and OVER's frames end at the current row: lag reads the rows before it",
            ),
            _ => self.unsupported(
                span,
                format!(
                    "{name} isn't a function OVER takes: OVER takes {}",
                    crate::over::NAMED
                ),
            ),
        }
    }

    /// A RANGE frame's offset written as a number, in parentheses or not,
    /// which binding would read as months of an interval. `lag` and
    /// `ROW_NUMBER()` take no frame, and one written on them is ignored.
    fn range_offset(&mut self, span: Span, name: &str, spec: &ast::WindowSpec) {
        let Some(frame) = &spec.window_frame else {
            return;
        };
        if matches!(name, "lag" | "row_number") {
            return;
        }
        fn number(e: &ast::Expr) -> bool {
            match e {
                ast::Expr::Nested(e) => number(e),
                ast::Expr::Value(v) => matches!(v.value, ast::Value::Number(..)),
                _ => false,
            }
        }
        let number = |b: &ast::WindowFrameBound| matches!(b, ast::WindowFrameBound::Preceding(Some(e)) | ast::WindowFrameBound::Following(Some(e)) if number(e));
        if frame.units == ast::WindowFrameUnits::Range
            && (number(&frame.start_bound) || frame.end_bound.as_ref().is_some_and(number))
        {
            self.unsupported(
                span,
                "a RANGE frame's offset is an INTERVAL, such as INTERVAL '1 hour'",
            );
        }
    }

    /// The outermost SELECT of an INSERT groups by a window, which is at
    /// `at`. A view's SELECT and a subquery's are row-wise.
    fn group_window(&mut self, at: Position, top: bool) {
        if self.view {
            self.errors.push(Error::at(
                ErrorKind::Unsupported,
                at,
                "a view is row-wise, so it can't group by a window: group in the INSERT INTO … SELECT that reads the view",
            ));
            return;
        }
        if !top {
            self.errors.push(Error::at(
                ErrorKind::Unsupported,
                at,
                "a group window is in the statement's own SELECT, not in a subquery's",
            ));
            return;
        }
        self.window = Some(at);
    }

    /// Refuses a function that isn't deterministic in expressions that feed
    /// a key or a window, directly or through a column of what's read.
    fn deterministic(&mut self, exprs: &[ast::Expr], from: &Lineage, what: &str) {
        for e in exprs {
            if let Some((span, name)) = self.feeds_nondeterministic(e, from) {
                let at = self.at(span);
                self.errors.push(Error::at(
                    ErrorKind::NotDeterministic,
                    at,
                    format!("{name} isn't deterministic, so it can't feed {what}"),
                ));
            }
        }
    }

    /// Where an expression calls a function that isn't deterministic, or
    /// reads a column that one feeds.
    fn feeds_nondeterministic(&self, e: &ast::Expr, from: &Lineage) -> Option<(Span, String)> {
        let mut found = None;
        let _ = ast::visit_expressions(e, |e| {
            let hit = match e {
                ast::Expr::Function(f) if !FUNCTIONS.deterministic(&function_name(f)) => {
                    Some(format!("{}()", function_name(f)))
                }
                ast::Expr::Identifier(i) if from.contains(&lower(i)) => Some(i.value.clone()),
                ast::Expr::CompoundIdentifier(parts)
                    if parts.last().is_some_and(|l| from.contains(&lower(l))) =>
                {
                    Some(written(parts))
                }
                _ => None,
            };
            match hit {
                Some(name) => {
                    found = Some((e.span(), name));
                    ControlFlow::Break(())
                }
                None => ControlFlow::Continue(()),
            }
        });
        found
    }

    /// Resolves what FROM reads.
    fn relation(&mut self, t: &mut ast::TableFactor) -> Read {
        let span = t.span();
        match t {
            ast::TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                if args.is_some() {
                    self.unsupported(span, "table functions aren't supported");
                    return Read::default();
                }
                if !with_hints.is_empty()
                    || version.is_some()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || sample.is_some()
                    || !index_hints.is_empty()
                {
                    self.unsupported(span, "FROM takes a stream's or a view's name, and an alias");
                    return Read::default();
                }
                if !self.alias(span, alias) {
                    return Read::default();
                }
                let mut read = self.table(name, alias);
                renamed(&mut read, alias);
                read
            }
            ast::TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if *lateral {
                    self.later_tier(Class::Join, span, "LATERAL");
                    return Read::default();
                }
                if sample.is_some() {
                    self.unsupported(span, "FROM takes a subquery and an alias");
                    return Read::default();
                }
                if !self.alias(span, alias) {
                    return Read::default();
                }
                let mut read = self.query(subquery, false);
                renamed(&mut read, alias);
                if let Some(a) = alias {
                    self.qualified_as = Some((Vec::new(), a.name.clone()));
                }
                read
            }
            ast::TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                if let Some(j) = table_with_joins.joins.first() {
                    self.later_tier(Class::Join, j.relation.span(), "a join");
                    return Read::default();
                }
                if alias.is_some() {
                    self.unsupported(
                        span,
                        "an alias goes inside the parentheses: FROM (orders AS o)",
                    );
                    return Read::default();
                }
                self.relation(&mut table_with_joins.relation)
            }
            ast::TableFactor::UNNEST { .. } => {
                self.unsupported(
                    span,
                    "UNNEST goes in the SELECT list: SELECT unnest(list) AS item FROM …",
                );
                Read::default()
            }
            _ => {
                self.unsupported(span, "FROM takes a stream's or a view's name");
                Read::default()
            }
        }
    }

    /// Whether FROM's alias is a name, with the names of its columns or
    /// not; refuses it otherwise.
    fn alias(&mut self, span: Span, alias: &Option<ast::TableAlias>) -> bool {
        let Some(ast::TableAlias {
            explicit: _,
            name: _,
            columns,
            at,
        }) = alias
        else {
            return true;
        };
        let typed = columns.iter().any(|c| {
            let ast::TableAliasColumnDef { name: _, data_type } = c;
            data_type.is_some()
        });
        if typed || at.is_some() {
            self.unsupported(
                span,
                "FROM's alias is a name, and the names of the columns, as AS t (a, b), without their types",
            );
            return false;
        }
        true
    }

    fn table(&mut self, name: &mut ast::ObjectName, alias: &mut Option<ast::TableAlias>) -> Read {
        let span = name.span();
        let at = self.at(span);
        let parts = match idents(name) {
            Ok(p) => p,
            Err(e) => {
                self.errors.push(e);
                return Read::default();
            }
        };
        let Some(written_as) = parts.last().cloned() else {
            return Read::default();
        };
        let name_error = |m: String| Error::at(ErrorKind::Name, at, m);
        let rest = match qualifier(&parts) {
            Some("destination") => {
                let mut m = format!(
                    "destination. names an output, and FROM reads a source's stream or a view: write FROM {}",
                    written(&parts[1..])
                );
                if let [only] = self.catalog.fitting(&parts).as_slice() {
                    m.push_str(&format!(", or FROM \"{only}\" for the stream {only}"));
                }
                self.errors.push(name_error(m));
                return Read::default();
            }
            Some(_) => &parts[1..],
            None => &parts[..],
        };
        let qualified = rest.len() < parts.len();

        if !qualified && let [one] = rest {
            let folded = fold(one);
            if let Some(v) = self.defined.iter().position(|d| d.name == folded) {
                let d = &self.defined[v];
                self.views.insert(v);
                self.views.extend(d.reads.iter().copied());
                for i in &d.inputs {
                    if !self.inputs.contains(i) {
                        self.inputs.push(i.clone());
                    }
                }
                self.qualified_as = Some(qualifiers(&parts, alias, &written_as));
                rewrite(name, alias, &d.name, &written_as);
                return Read {
                    columns: d
                        .plan
                        .as_ref()
                        .map(|p| {
                            p.schema()
                                .fields()
                                .iter()
                                .map(|f| f.name().clone())
                                .collect()
                        })
                        .unwrap_or_default(),
                    nondeterministic: d.nondeterministic.clone(),
                    key: d.plan.is_some().then(|| d.key.clone()),
                };
            }
            if self.later.contains(&folded.as_str()) {
                self.errors.push(name_error(format!(
                    "view {folded} is defined after this statement: define a view before the statements that read it"
                )));
                return Read::default();
            }
        }

        match self.catalog.fitting(rest).as_slice() {
            [stream] => {
                let stream = (*stream).to_owned();
                if qualified
                    && let [other] = self.catalog.fitting(&parts).as_slice()
                    && *other != stream
                {
                    self.notes.push(Note {
                        at,
                        message: format!(
                            "source. is a qualifier here, so this reads the stream {stream}; the stream {other} is read as FROM \"{other}\""
                        ),
                    });
                }
                if !self.inputs.contains(&stream) {
                    self.inputs.push(stream.clone());
                }
                self.qualified_as = Some(qualifiers(&parts, alias, &written_as));
                rewrite(name, alias, &stream, &written_as);
                let s = self.catalog.get(&stream);
                Read {
                    columns: s
                        .map(|s| s.schema.fields().iter().map(|f| f.name().clone()).collect())
                        .unwrap_or_default(),
                    nondeterministic: Lineage::new(),
                    key: s.map(|s| s.key.clone()),
                }
            }
            [] => {
                let w = written(rest);
                let m = if qualified
                    && rest.len() == 1
                    && self.defined.iter().any(|d| d.name == fold(&rest[0]))
                {
                    format!("{w} is a view, and views take no qualifier: write FROM {w}")
                } else if qualified && let [only] = self.catalog.fitting(&parts).as_slice() {
                    format!(
                        "source. is a qualifier here, and the source has no stream {w}: write FROM \"{only}\" for the stream {only}"
                    )
                } else if !qualified && self.outputs.iter().any(|o| same(o, &w)) {
                    format!(
                        "{w} is an output, and FROM reads a source's stream or a view: name the SELECT that writes it with CREATE VIEW, and read that"
                    )
                } else {
                    format!("there's no stream or view {w}")
                };
                self.errors.push(name_error(m));
                Read::default()
            }
            several => {
                let m = ambiguous(rest, several);
                self.errors.push(name_error(m));
                Read::default()
            }
        }
    }

    /// Binds a statement's query and lowers it: a group window where its
    /// SELECT groups by one, which writes `output`; `OVER` or dedupe where
    /// it computes a window function; or else a row-wise statement.
    fn lower(&mut self, query: &ast::Query, at: Position, output: &str) -> Result<Lowered, Error> {
        if let Some(over) = self.over {
            if let Some(window) = self.window {
                return Err(Error::at(
                    ErrorKind::Unsupported,
                    window,
                    "a statement groups by a window or computes OVER, not both: compute OVER in a statement of its own",
                ));
            }
            let plan = self.bind(query, at)?;
            let bound = self.bound(query, at)?;
            let o = crate::over::At {
                statement: at,
                over,
            };
            if let Some(o) = crate::over::lower(&plan, &bound, self.catalog, &o, output)? {
                return Ok(Lowered::Over(Box::new(o)));
            }
        }
        let Some(window) = self.window else {
            return self
                .lower_row_wise(query, at)
                .map(|(l, _)| Lowered::RowWise(l));
        };
        let plan = self.bind(query, at)?;
        let bound = self.bound(query, at)?;
        let column = |name: &str| self.column(name).unwrap_or(at);
        let at = crate::window::At {
            statement: at,
            window,
            column: &column,
        };
        crate::window::lower(&plan, &bound, self.catalog, &at, output)
            .map(|g| Lowered::GroupWindow(Box::new(g)))
    }

    /// The query bound, with the views it reads inlined.
    fn bind(&self, query: &ast::Query, at: Position) -> Result<LogicalPlan, Error> {
        let views: Vec<(&str, &LogicalPlan)> = self
            .views
            .iter()
            .filter_map(|&v| {
                let d = &self.defined[v];
                d.plan.as_ref().map(|p| (d.name.as_str(), p))
            })
            .collect();
        let column = |name: &str| self.column(name).unwrap_or(at);
        bind::plan(query, self.catalog, &views, at, &column)
    }

    /// The query as it binds, before any rewrite, with the views it reads
    /// inlined likewise: what a stateful operator's canonical text is
    /// written from.
    fn bound(&self, query: &ast::Query, at: Position) -> Result<LogicalPlan, Error> {
        let views: Vec<(&str, &LogicalPlan)> = self
            .views
            .iter()
            .filter_map(|&v| {
                let d = &self.defined[v];
                d.bound.as_ref().map(|p| (d.name.as_str(), p))
            })
            .collect();
        let column = |name: &str| self.column(name).unwrap_or(at);
        bind::bound(query, self.catalog, &views, at, &column)
    }

    /// Binds the query with the views it reads inlined, lowers it, and
    /// refuses it if it loses a changelog's key, or filters a changelog
    /// without one.
    fn lower_row_wise(
        &mut self,
        query: &ast::Query,
        at: Position,
    ) -> Result<(lower::Lowered, LogicalPlan), Error> {
        let plan = self.bind(query, at)?;
        let lowered = lower::row_wise(&plan, self.catalog, at)?;
        if lowered.loses_changelog_key {
            return Err(self.changelog_key(&lowered));
        }
        if lowered.filters_keyless_changelog {
            let at = self
                .filter_at
                .or(self.top.as_ref().map(|t| t.at))
                .unwrap_or(self.at);
            return Err(Error::at(
                ErrorKind::ChangelogKey,
                at,
                format!(
                    "{} is a changelog without a primary key, so WHERE is refused, as a row that fails it has no key to delete it by: give the stream a primary key at its source, or read it with full_refresh or incremental in a scheduled pipeline",
                    lowered.operator.input
                ),
            ));
        }
        Ok((lowered, plan))
    }

    /// Where the outermost SELECT gives a column, by name.
    fn column(&self, name: &str) -> Option<Position> {
        let top = self.top.as_ref()?;
        top.items.iter().find_map(|item| {
            let (span, given) = match item {
                ast::SelectItem::ExprWithAlias { expr, alias } => (expr.span(), fold(alias)),
                ast::SelectItem::UnnamedExpr(e @ ast::Expr::Identifier(i)) => (e.span(), fold(i)),
                ast::SelectItem::UnnamedExpr(e @ ast::Expr::CompoundIdentifier(p)) => {
                    (e.span(), p.last().map(fold).unwrap_or_default())
                }
                _ => return None,
            };
            (given == name).then(|| Position::of(span)).flatten()
        })
    }

    /// Where the outermost SELECT drops or changes a changelog's key, or
    /// multiplies its rows.
    fn changelog_key(&self, lowered: &lower::Lowered) -> Error {
        let input = &lowered.operator.input;
        let key = self
            .catalog
            .get(input)
            .map(|s| s.key.join(", "))
            .unwrap_or_default();
        let keyed = !key.is_empty();
        let mut at = self.at;
        let mut how = match keyed {
            true => "drops or changes",
            false => "multiplies the rows of",
        };
        if let Some(top) = &self.top {
            at = top.at;
            if keyed {
                how = "drops";
            }
            let key = top.key.clone().unwrap_or_default();
            let names: Vec<String> = key.iter().map(|k| k.to_lowercase()).collect();
            let is_key = |i: &ast::Ident| names.contains(&fold(i).to_lowercase());
            for item in &top.items {
                let (ast::SelectItem::UnnamedExpr(e)
                | ast::SelectItem::ExprWithAlias { expr: e, .. }) = item
                else {
                    continue;
                };
                let bare = match e {
                    ast::Expr::Identifier(i) => is_key(i),
                    ast::Expr::CompoundIdentifier(p) => p.last().is_some_and(is_key),
                    _ => false,
                };
                let mut unnest = false;
                let mut reads_key = false;
                let _ = ast::visit_expressions(e, |e| {
                    match e {
                        ast::Expr::Function(f) if function_name(f).starts_with("unnest") => {
                            unnest = true
                        }
                        ast::Expr::Identifier(i) if is_key(i) => reads_key = true,
                        ast::Expr::CompoundIdentifier(p) if p.last().is_some_and(is_key) => {
                            reads_key = true
                        }
                        _ => {}
                    }
                    ControlFlow::<()>::Continue(())
                });
                if unnest {
                    at = Position::of(e.span()).unwrap_or(at);
                    how = "multiplies the rows of";
                    break;
                }
                if reads_key && !bare {
                    at = Position::of(e.span()).unwrap_or(at);
                    how = "changes";
                    break;
                }
            }
        }
        let rule = match keyed {
            true => format!("keeps its key ({key}) unchanged, renamed or not"),
            false => "gives one row for each of its rows".to_owned(),
        };
        Error::at(
            ErrorKind::ChangelogKey,
            at,
            format!("{input} is a changelog, so what reads it {rule}; this {how} it"),
        )
    }
}

/// Names what FROM reads by its alias's column list, where it has one.
fn renamed(read: &mut Read, alias: &Option<ast::TableAlias>) {
    if let Some(a) = alias
        && !a.columns.is_empty()
    {
        read.columns = a.columns.iter().map(|c| fold(&c.name)).collect();
        read.nondeterministic.clear();
    }
}

/// What qualifies the columns of a name FROM read: its alias, or else the
/// name as written and its last part.
fn qualifiers(
    parts: &[ast::Ident],
    alias: &Option<ast::TableAlias>,
    written_as: &ast::Ident,
) -> (Vec<ast::Ident>, ast::Ident) {
    match alias {
        Some(a) => (Vec::new(), a.name.clone()),
        None => (parts.to_vec(), written_as.clone()),
    }
}

/// Qualifies a SELECT's columns and wildcards by `alias` where they're
/// qualified by the whole name FROM read, as `public.orders.id` or
/// `source.customers.*`. Gives where a column's qualifier ends in the alias
/// but is longer, as `nope.orders.id`, which binding would otherwise take.
fn unqualify(s: &mut ast::Select, from: &[ast::Ident], alias: &ast::Ident) -> Vec<(Span, String)> {
    let fits = |p: &[ast::Ident]| {
        p.len() == from.len() && p.iter().zip(from).all(|(a, b)| fold(a) == fold(b))
    };
    for item in &mut s.projection {
        if let ast::SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(n),
            _,
        ) = item
            && idents(n).is_ok_and(|p| fits(&p))
        {
            *n = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(alias.clone())]);
        }
    }
    let mut refused = Vec::new();
    let mut replace = |e: &mut ast::Expr| {
        let span = e.span();
        if let ast::Expr::CompoundIdentifier(p) = e {
            if !from.is_empty() && p.len() > from.len() && fits(&p[..from.len()]) {
                let rest = p.split_off(from.len());
                *p = std::iter::once(alias.clone()).chain(rest).collect();
            } else if p.len() > 2 && fold(&p[p.len() - 2]) == fold(alias) {
                let qualifier = written(&p[..p.len() - 1]);
                let m = if from.len() < 2 {
                    format!("{qualifier} isn't what FROM reads: qualify the column by {alias}")
                } else {
                    format!(
                        "{qualifier} isn't what FROM reads: qualify the column by {alias} or {}",
                        written(from)
                    )
                };
                refused.push((span, m));
            }
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = ast::visit_expressions_mut(&mut s.projection, &mut replace);
    let _ = ast::visit_expressions_mut(&mut s.selection, &mut replace);
    let _ = ast::visit_expressions_mut(&mut s.qualify, &mut replace);
    refused
}

/// Points a name at what it resolved to, keeping the name it was written
/// with as its alias.
fn rewrite(
    name: &mut ast::ObjectName,
    alias: &mut Option<ast::TableAlias>,
    to: &str,
    written_as: &ast::Ident,
) {
    let span = name.span();
    *name = ast::ObjectName(vec![ast::ObjectNamePart::Identifier(ast::Ident {
        value: to.to_owned(),
        quote_style: Some('"'),
        span,
    })]);
    if alias.is_none() {
        *alias = Some(ast::TableAlias {
            explicit: true,
            name: written_as.clone(),
            columns: Vec::new(),
            at: None,
        });
    }
}

/// `count(*) OVER (…)` as `count(1) OVER (…)`, which binding takes as a
/// window function.
fn count_rows(e: &mut ast::Expr) -> ControlFlow<()> {
    if let ast::Expr::Function(f) = e
        && f.over.is_some()
        && function_name(f) == "count"
        && let ast::FunctionArguments::List(l) = &mut f.args
        && let [ast::FunctionArg::Unnamed(a @ ast::FunctionArgExpr::Wildcard)] =
            l.args.as_mut_slice()
    {
        *a = ast::FunctionArgExpr::Expr(ast::Expr::value(ast::Value::Number("1".into(), false)));
    }
    ControlFlow::Continue(())
}

/// How a function OVER a window is called: with FILTER, and with an
/// argument or DISTINCT.
#[derive(Clone, Copy)]
struct Called {
    filtered: bool,
    args: bool,
}

fn function_name(f: &ast::Function) -> String {
    f.name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(fold)
        .unwrap_or_default()
}
