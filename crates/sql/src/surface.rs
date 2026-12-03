//! The SQL a transform's expressions are written in. Every form of
//! expression, operator, literal and type the parser gives is classified
//! here, by a match without a default, so a parser that gives a new one
//! doesn't build until it's classified: what isn't taken is refused when the
//! SQL is parsed, rather than run as whatever binding makes of it.

use std::ops::ControlFlow;

use datafusion_sql::sqlparser::ast::{self, Spanned};
use datafusion_sql::sqlparser::tokenizer::Span;

use crate::plan::Class;
use crate::{Error, ErrorKind, Position};

/// The types `CAST` takes, for messages.
const CASTS: &str = "BOOLEAN, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE PRECISION, NUMERIC(P, S), VARCHAR, TEXT, BYTEA, DATE, TIME, TIMESTAMP, TIMESTAMPTZ or INTERVAL, or another name of one of these";

/// The longest `VARCHAR(N)`, as in Postgres.
const VARCHAR_LONGEST: u64 = 10_485_760;

/// Refuses what a query's expressions write that transforms don't take, at
/// each place it's written; `at` is the statement's place, for what has
/// none. Forms that a later check refuses with a message of its own, such as
/// a subquery, a window function in the wrong place or `GROUPING SETS`, are
/// taken here.
pub(crate) fn check(q: &ast::Query, at: Position) -> Vec<Error> {
    let mut s = Surface {
        at,
        errors: Vec::new(),
    };
    let _ = ast::visit_expressions(q, |e| {
        s.expr(e);
        ControlFlow::<()>::Continue(())
    });
    s.errors
}

/// The types a cast takes, and what to write for one it doesn't.
pub(crate) fn cast_type(t: &ast::DataType) -> Result<(), String> {
    use ast::DataType as T;
    use ast::ExactNumberInfo as N;
    use ast::TimezoneInfo as Z;
    let hint = match t {
        T::Boolean
        | T::Bool
        | T::TinyInt(None)
        | T::SmallInt(None)
        | T::Int(None)
        | T::Integer(None)
        | T::BigInt(None)
        | T::Int2(None)
        | T::Int4(None)
        | T::Int8(None)
        | T::TinyIntUnsigned(None)
        | T::SmallIntUnsigned(None)
        | T::IntUnsigned(None)
        | T::IntegerUnsigned(None)
        | T::BigIntUnsigned(None)
        | T::Real
        | T::Float4
        | T::Double(N::None)
        | T::DoublePrecision
        | T::Float8
        | T::Float(N::None)
        | T::Decimal(N::None | N::Precision(_) | N::PrecisionAndScale(..))
        | T::Numeric(N::None | N::Precision(_) | N::PrecisionAndScale(..))
        | T::Dec(N::None | N::Precision(_) | N::PrecisionAndScale(..))
        | T::Varchar(None)
        | T::CharacterVarying(None)
        | T::CharVarying(None)
        | T::Text
        | T::Bytea
        | T::Date
        | T::Time(None, Z::None | Z::WithoutTimeZone)
        | T::Timestamp(None | Some(6 | 9), Z::None | Z::Tz | Z::WithTimeZone | Z::WithoutTimeZone)
        | T::Interval {
            fields: None,
            precision: None,
        } => return Ok(()),
        T::Float(N::Precision(p)) if (1..=53).contains(p) => return Ok(()),
        T::Varchar(Some(n)) | T::CharacterVarying(Some(n)) | T::CharVarying(Some(n))
            if length(n).is_some() =>
        {
            return Ok(());
        }
        T::TinyInt(Some(_))
        | T::SmallInt(Some(_))
        | T::Int(Some(_))
        | T::Integer(Some(_))
        | T::BigInt(Some(_))
        | T::Int2(Some(_))
        | T::Int4(Some(_))
        | T::Int8(Some(_))
        | T::TinyIntUnsigned(Some(_))
        | T::SmallIntUnsigned(Some(_))
        | T::IntUnsigned(Some(_))
        | T::IntegerUnsigned(Some(_))
        | T::BigIntUnsigned(Some(_)) => {
            "an integer type takes no width: write SMALLINT, INTEGER or BIGINT".to_owned()
        }
        T::Int16
        | T::Int32
        | T::Int64
        | T::Int128
        | T::Int256
        | T::MediumInt(_)
        | T::HugeInt
        | T::Signed
        | T::SignedInteger => "write SMALLINT, INTEGER or BIGINT".to_owned(),
        T::Int2Unsigned(_)
        | T::Int4Unsigned(_)
        | T::Int8Unsigned(_)
        | T::UTinyInt
        | T::USmallInt
        | T::MediumIntUnsigned(_)
        | T::UBigInt
        | T::UHugeInt
        | T::UInt8
        | T::UInt16
        | T::UInt32
        | T::UInt64
        | T::UInt128
        | T::UInt256
        | T::Unsigned
        | T::UnsignedInteger => {
            "write TINYINT UNSIGNED, SMALLINT UNSIGNED, INTEGER UNSIGNED or BIGINT UNSIGNED"
                .to_owned()
        }
        T::Float(N::Precision(_)) => {
            "FLOAT(P) takes from 1 to 53 bits: FLOAT(1) to FLOAT(24) is REAL, and FLOAT(25) to FLOAT(53) DOUBLE PRECISION".to_owned()
        }
        T::Float(N::PrecisionAndScale(..))
        | T::FloatUnsigned(_)
        | T::Float32
        | T::Float64
        | T::RealUnsigned
        | T::Double(N::Precision(_) | N::PrecisionAndScale(..))
        | T::DoubleUnsigned(_)
        | T::DoublePrecisionUnsigned => {
            "write REAL for a 32-bit float or DOUBLE PRECISION for a 64-bit one".to_owned()
        }
        T::DecimalUnsigned(_) | T::BigNumeric(_) | T::BigDecimal(_) | T::DecUnsigned(_) => {
            "write NUMERIC(P, S) or DECIMAL(P, S)".to_owned()
        }
        T::Varchar(Some(_)) | T::CharacterVarying(Some(_)) | T::CharVarying(Some(_)) => {
            format!("VARCHAR(N) takes a length from 1 to {VARCHAR_LONGEST} characters")
        }
        T::Character(_) | T::Char(_) => {
            "CHAR pads a string with spaces to its length, which transforms don't: write VARCHAR(N) to cut a string to N characters, and rpad(s, n) to pad it".to_owned()
        }
        T::Nvarchar(_)
        | T::CharacterLargeObject(_)
        | T::CharLargeObject(_)
        | T::Clob(_)
        | T::TinyText
        | T::MediumText
        | T::LongText
        | T::String(_)
        | T::FixedString(_) => "write VARCHAR or TEXT".to_owned(),
        T::Binary(_)
        | T::Varbinary(_)
        | T::Blob(_)
        | T::TinyBlob
        | T::MediumBlob
        | T::LongBlob
        | T::Bytes(_)
        | T::Bit(_)
        | T::BitVarying(_)
        | T::VarBit(_) => "write BYTEA".to_owned(),
        T::Timestamp(Some(_), _) | T::Datetime(_) | T::Datetime64(..) | T::TimestampNtz(_) => {
            "write TIMESTAMP or TIMESTAMPTZ, with a precision of 6 for microseconds or 9 for nanoseconds, or none; date_trunc cuts a timestamp to a coarser unit"
                .to_owned()
        }
        T::Time(_, _) => "write TIME, without a precision or a time zone".to_owned(),
        T::Date32 => "write DATE".to_owned(),
        T::Interval {
            fields: _,
            precision: _,
        } => "write INTERVAL, without fields or a precision".to_owned(),
        T::JSON | T::JSONB | T::Uuid => {
            "JSON and UUID aren't types casts take: a cast of a JSON value reads it as the type it names"
                .to_owned()
        }
        T::Table(_)
        | T::NamedTable {
            name: _,
            columns: _,
        }
        | T::Custom(..)
        | T::Array(_)
        | T::Map(..)
        | T::Tuple(_)
        | T::Nested(_)
        | T::Enum(..)
        | T::Set(_)
        | T::Struct(..)
        | T::Union(_)
        | T::Nullable(_)
        | T::LowCardinality(_)
        | T::Unspecified
        | T::Trigger
        | T::AnyType
        | T::Regclass
        | T::GeometricType(_)
        | T::TsVector
        | T::TsQuery => format!("CAST takes {CASTS}"),
    };
    Err(format!("{t} isn't a type transforms take: {hint}"))
}

/// The length a `VARCHAR(N)` cuts a string to, in characters: None where
/// it's no length transforms take.
fn length(n: &ast::CharacterLength) -> Option<i64> {
    match n {
        ast::CharacterLength::IntegerLength {
            length,
            unit: None | Some(ast::CharLengthUnits::Characters),
        } if (1..=VARCHAR_LONGEST).contains(length) => i64::try_from(*length).ok(),
        ast::CharacterLength::IntegerLength { length: _, unit: _ } | ast::CharacterLength::Max => {
            None
        }
    }
}

/// A `LIKE` pattern that `escape` escapes, as the pattern that a backslash
/// escapes the same way, which is how `LIKE` reads a pattern without
/// `ESCAPE`. `escape` is one character, or `''` for none. None where the
/// pattern stays as it is: an expression, escaped with a backslash.
fn escaped(pattern: &ast::Expr, escape: &ast::Value) -> Result<Option<String>, String> {
    let escape = match string(escape).map(|e| {
        let mut chars = e.chars();
        (chars.next(), chars.next())
    }) {
        Some((c, None)) => c,
        _ => return Err("ESCAPE takes one character, or '' for none".to_owned()),
    };
    let ast::Expr::Value(ast::ValueWithSpan { value, span: _ }) = pattern else {
        return match escape {
            Some('\\') => Ok(None),
            _ => Err(
                "ESCAPE takes a pattern written as a literal, unless it's ESCAPE '\\': escape % and _ with a backslash in a pattern that isn't"
                    .to_owned(),
            ),
        };
    };
    let Some(text) = string(value) else {
        return Err("LIKE takes a pattern that's text".to_owned());
    };
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            let Some(next) = chars.next() else {
                return Err("a LIKE pattern doesn't end with its escape character".to_owned());
            };
            out.push('\\');
            out.push(next);
        } else if c == '\\' {
            out.push_str("\\\\");
        } else {
            out.push(c);
        }
    }
    Ok(Some(out))
}

/// The text of a string literal.
fn string(v: &ast::Value) -> Option<&str> {
    match v {
        ast::Value::SingleQuotedString(s) | ast::Value::EscapedStringLiteral(s) => Some(s),
        ast::Value::DollarQuotedString(d) => Some(&d.value),
        _ => None,
    }
}

/// Writes the forms [`check`] takes whose meaning binding doesn't give as
/// the reference documents it as forms it does, for binding alone: what
/// the other checks read and their messages quote stays as it's written.
/// `FLOAT` is sized as Postgres sizes it; `DEC` and `CHARACTER VARYING`,
/// which binding doesn't know, become `DECIMAL` and `VARCHAR`; a cast to
/// `VARCHAR(N)` becomes the cast to `VARCHAR`, cut to N characters;
/// `x = ANY(list)` becomes `NOT (x <> ALL(list))`, whose nulls binding
/// gives as Postgres does; a `LIKE` pattern with `ESCAPE` becomes the
/// pattern a backslash escapes; and a slice's bounds are clipped to the
/// list.
pub(crate) fn spell(q: &mut ast::Query) {
    let _ = ast::visit_expressions_mut(q, |e| {
        spell_expr(e);
        ControlFlow::<()>::Continue(())
    });
}

fn spell_expr(e: &mut ast::Expr) {
    use ast::DataType as T;
    use ast::ExactNumberInfo as N;
    use ast::Expr as E;
    match e {
        E::Cast { data_type, .. } => {
            let cut = match data_type {
                T::Float(N::None) => {
                    *data_type = T::DoublePrecision;
                    None
                }
                T::Float(N::Precision(p)) => {
                    *data_type = match *p <= 24 {
                        true => T::Real,
                        false => T::DoublePrecision,
                    };
                    None
                }
                T::Dec(n) => {
                    *data_type = T::Decimal(*n);
                    None
                }
                T::CharacterVarying(None) | T::CharVarying(None) => {
                    *data_type = T::Varchar(None);
                    None
                }
                T::Varchar(Some(n)) | T::CharacterVarying(Some(n)) | T::CharVarying(Some(n)) => {
                    let n = length(n);
                    *data_type = T::Varchar(None);
                    n
                }
                _ => None,
            };
            if let Some(n) = cut {
                let cast = std::mem::replace(e, E::value(ast::Value::Null));
                *e = call("left", vec![cast, number(n)]);
            }
        }
        E::AnyOp {
            left,
            compare_op: ast::BinaryOperator::Eq,
            right,
            is_some: _,
        } if !matches!(right.as_ref(), E::Subquery(_)) => {
            let left = std::mem::replace(left, Box::new(E::value(ast::Value::Null)));
            let right = std::mem::replace(right, Box::new(E::value(ast::Value::Null)));
            *e = E::UnaryOp {
                op: ast::UnaryOperator::Not,
                expr: Box::new(E::Nested(Box::new(E::AllOp {
                    left,
                    compare_op: ast::BinaryOperator::NotEq,
                    right,
                }))),
            };
        }
        E::Like {
            pattern,
            escape_char,
            ..
        }
        | E::ILike {
            pattern,
            escape_char,
            ..
        } => {
            if let Some(escape) = escape_char.take() {
                match escaped(pattern, &escape.value) {
                    Ok(Some(p)) => {
                        let span = pattern.span();
                        **pattern = E::value(ast::Value::SingleQuotedString(p).with_span(span));
                    }
                    Ok(None) => {}
                    Err(_) => *escape_char = Some(escape),
                }
            }
        }
        E::CompoundFieldAccess { access_chain, .. } => {
            for a in access_chain {
                if let ast::AccessExpr::Subscript(ast::Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: _,
                }) = a
                {
                    *lower_bound = Some(match lower_bound.take() {
                        Some(b) => below(b, 1, 1),
                        None => number(1),
                    });
                    *upper_bound = Some(match upper_bound.take() {
                        Some(b) => below(b, 1, 0),
                        None => number(i64::from(i32::MAX)),
                    });
                }
            }
        }
        _ => {}
    }
}

/// `b`, or `to` where `b` is less than `least`: a literal now, and an
/// expression as it's evaluated, null where it's null.
fn below(b: ast::Expr, least: i64, to: i64) -> ast::Expr {
    if let Some(n) = integer(&b) {
        return number(if n < least { to } else { n });
    }
    ast::Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![ast::CaseWhen {
            condition: ast::Expr::BinaryOp {
                left: Box::new(b.clone()),
                op: ast::BinaryOperator::Lt,
                right: Box::new(number(least)),
            },
            result: number(to),
        }],
        else_result: Some(Box::new(b)),
    }
}

/// A whole-number literal's value.
fn integer(e: &ast::Expr) -> Option<i64> {
    match e {
        ast::Expr::Value(ast::ValueWithSpan {
            value: ast::Value::Number(n, false),
            span: _,
        }) => n.parse().ok(),
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => integer(expr).and_then(i64::checked_neg),
        ast::Expr::Nested(x) => integer(x),
        _ => None,
    }
}

fn number(n: i64) -> ast::Expr {
    ast::Expr::value(ast::Value::Number(n.to_string(), false))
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

/// Why a column or an alias can't have this name: one that starts with
/// `__openetl_`, as the engine's own columns do.
pub(crate) fn engine_name(i: &ast::Ident) -> Option<String> {
    i.value.to_lowercase().starts_with("__openetl_").then(|| {
        format!("{i} starts with __openetl_, as the engine's own columns do: give it another name")
    })
}

struct Surface {
    at: Position,
    errors: Vec<Error>,
}

impl Surface {
    fn refuse(&mut self, span: Span, message: impl Into<String>) {
        let at = Position::of(span).unwrap_or(self.at);
        self.errors
            .push(Error::at(ErrorKind::Unsupported, at, message));
    }

    /// One expression, without what's inside it, which the visit reaches
    /// on its own.
    fn expr(&mut self, e: &ast::Expr) {
        use ast::Expr as E;
        let span = e.span();
        match e {
            E::Identifier(i) => self.name(i),
            E::CompoundIdentifier(parts) => {
                for i in parts {
                    self.name(i);
                }
            }
            E::Nested(_)
            | E::IsFalse(_)
            | E::IsNotFalse(_)
            | E::IsTrue(_)
            | E::IsNotTrue(_)
            | E::IsNull(_)
            | E::IsNotNull(_)
            | E::IsUnknown(_)
            | E::IsNotUnknown(_)
            | E::IsDistinctFrom(_, _)
            | E::IsNotDistinctFrom(_, _)
            | E::InList {
                expr: _,
                list: _,
                negated: _,
            }
            | E::Between {
                expr: _,
                negated: _,
                low: _,
                high: _,
            }
            | E::AtTimeZone {
                timestamp: _,
                time_zone: _,
            }
            | E::Position { expr: _, r#in: _ }
            | E::Substring {
                expr: _,
                substring_from: _,
                substring_for: _,
                special: _,
                shorthand: _,
            }
            | E::Overlay {
                expr: _,
                overlay_what: _,
                overlay_from: _,
                overlay_for: _,
            }
            // TRIM(… FROM s), and trim(s, characters).
            | E::Trim {
                trim_where: _,
                trim_what: _,
                expr: _,
                trim_characters: _,
            }
            // ARRAY[a, b] and [a, b].
            | E::Array(ast::Array { elem: _, named: _ })
            | E::Case {
                case_token: _,
                end_token: _,
                operand: _,
                conditions: _,
                else_result: _,
            } => {}
            // Refused as a later tier's, or with a message of their own, by
            // the checks of the SELECT they're in.
            E::InSubquery {
                expr: _,
                subquery: _,
                negated: _,
            }
            | E::Exists {
                subquery: _,
                negated: _,
            }
            | E::Subquery(_)
            | E::GroupingSets(_)
            | E::Cube(_)
            | E::Rollup(_) => {}
            E::CompoundFieldAccess {
                root: _,
                access_chain,
            } => {
                for a in access_chain {
                    match a {
                        ast::AccessExpr::Subscript(ast::Subscript::Index { index: _ }) => {}
                        ast::AccessExpr::Subscript(ast::Subscript::Slice {
                            lower_bound: _,
                            upper_bound: _,
                            stride,
                        }) => {
                            if stride.is_some() {
                                self.refuse(
                                    span,
                                    "a slice takes no step, list[a:b:step]: write list[a:b]",
                                );
                            }
                        }
                        ast::AccessExpr::Dot(_) => self.refuse(
                            span,
                            "a field read with a dot, (x).field, isn't supported: write x['field']",
                        ),
                    }
                }
            }
            E::BinaryOp {
                left: _,
                op,
                right: _,
            } => self.binary(span, op),
            E::UnaryOp { op, expr: _ } => self.unary(span, *op),
            E::Like {
                negated: _,
                any,
                expr: _,
                pattern,
                escape_char,
            }
            | E::ILike {
                negated: _,
                any,
                expr: _,
                pattern,
                escape_char,
            } => {
                if *any {
                    self.refuse(
                        span,
                        "LIKE ANY isn't supported: write each LIKE, joined by OR",
                    );
                }
                if let Some(escape) = escape_char
                    && let Err(m) = escaped(pattern, &escape.value)
                {
                    self.refuse(span, m);
                }
            }
            E::SimilarTo {
                negated: _,
                expr: _,
                pattern: _,
                escape_char,
            } => {
                if escape_char.is_some() {
                    self.refuse(span, "ESCAPE isn't supported");
                }
            }
            E::RLike {
                negated: _,
                expr: _,
                pattern: _,
                regexp: _,
            } => self.refuse(
                span,
                "REGEXP and RLIKE aren't supported: write s ~ pattern",
            ),
            // A subquery the SELECT's checks refuse, or a list.
            E::AnyOp {
                left: _,
                compare_op: ast::BinaryOperator::Eq,
                right: _,
                is_some: _,
            }
            | E::AllOp {
                left: _,
                compare_op: ast::BinaryOperator::NotEq,
                right: _,
            } => {}
            E::AnyOp {
                left: _,
                compare_op: _,
                right: _,
                is_some: _,
            }
            | E::AllOp {
                left: _,
                compare_op: _,
                right: _,
            } => self.refuse(
                span,
                "ANY (…) takes =, and ALL (…) takes <>: x = ANY(list) is whether list has x, and x <> ALL(list) whether it hasn't",
            ),
            E::InUnnest {
                expr: _,
                array_expr: _,
                negated: _,
            } => self.refuse(
                span,
                "IN UNNEST(…) isn't supported: write array_has(list, x)",
            ),
            E::IsNormalized {
                expr: _,
                form: _,
                negated: _,
            } => self.refuse(span, "IS NORMALIZED isn't supported"),
            E::Convert {
                is_try: _,
                expr: _,
                data_type: _,
                charset: _,
                target_before_value: _,
                styles: _,
            } => self.refuse(span, "CONVERT isn't supported: write CAST(x AS type)"),
            E::Cast {
                kind,
                expr: _,
                data_type,
                array,
                format,
            } => {
                match kind {
                    ast::CastKind::Cast | ast::CastKind::TryCast | ast::CastKind::DoubleColon => {}
                    ast::CastKind::SafeCast => {
                        self.refuse(span, "SAFE_CAST isn't supported: write TRY_CAST")
                    }
                }
                if *array || format.is_some() {
                    self.refuse(span, "CAST takes a value and a type, and nothing else");
                }
                if let Err(m) = cast_type(data_type) {
                    self.refuse(span, m);
                }
            }
            E::Extract {
                field: _,
                syntax,
                expr: _,
            } => match syntax {
                ast::ExtractSyntax::From => {}
                ast::ExtractSyntax::Comma => {
                    self.refuse(span, "write EXTRACT(part FROM x), or date_part('part', x)")
                }
            },
            E::Ceil { expr: _, field } | E::Floor { expr: _, field } => match field {
                ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime) => {}
                ast::CeilFloorKind::DateTimeField(_) | ast::CeilFloorKind::Scale(_) => self
                    .refuse(
                        span,
                        "CEIL and FLOOR take a number alone: round(x, n) rounds to n places, and date_trunc truncates a time",
                    ),
            },
            E::Collate {
                expr: _,
                collation: _,
            } => self.refuse(
                span,
                "COLLATE isn't supported: strings compare by their bytes, in UTF-8",
            ),
            E::Value(v) => self.value(span, &v.value),
            E::Prefixed {
                prefix: _,
                value: _,
            } => self.refuse(span, "a string's character set isn't supported: write '…'"),
            E::TypedString(ast::TypedString {
                data_type,
                value,
                uses_odbc_syntax,
            }) => {
                use ast::DataType as T;
                use ast::TimezoneInfo as Z;
                let typed = matches!(
                    data_type,
                    T::Date
                        | T::Time(None, Z::None | Z::WithoutTimeZone)
                        | T::Timestamp(
                            None,
                            Z::None | Z::Tz | Z::WithTimeZone | Z::WithoutTimeZone
                        )
                );
                let text = matches!(value.value, ast::Value::SingleQuotedString(_));
                if !typed || !text || *uses_odbc_syntax {
                    self.refuse(
                        span,
                        format!(
                            "{data_type} '…' isn't a literal transforms take: write DATE '…', TIME '…', TIMESTAMP '…' or TIMESTAMPTZ '…', or a CAST"
                        ),
                    );
                }
            }
            E::Function(f) => self.function(span, f),
            E::Interval(i) => self.interval(span, i),
            E::Tuple(_) => self.refuse(
                span,
                "a row of values in parentheses isn't supported: compare each value on its own",
            ),
            E::Struct {
                values: _,
                fields: _,
            }
            | E::Named { expr: _, name: _ } => self.refuse(
                span,
                "STRUCT isn't supported: write named_struct('name', value, …)",
            ),
            E::Dictionary(_) | E::Map(_) => self.refuse(
                span,
                "a map or a dictionary isn't supported: write named_struct('name', value, …)",
            ),
            E::MatchAgainst {
                columns: _,
                match_value: _,
                opt_search_modifier: _,
            } => self.refuse(span, "MATCH … AGAINST isn't supported"),
            E::JsonAccess { value: _, path: _ } => self.refuse(
                span,
                "a path written x:a isn't supported: write x -> 'a' for JSON",
            ),
            E::Wildcard(_) | E::QualifiedWildcard(_, _) => {
                self.refuse(span, "* goes alone in a SELECT list, or in count(*)")
            }
            E::OuterJoin(_) => self.refuse(span, "(+) isn't supported"),
            E::Prior(_) => self.refuse(span, "PRIOR isn't supported"),
            E::Lambda(_) => self.refuse(span, "a lambda, x -> …, isn't supported"),
            E::MemberOf(_) => self.refuse(
                span,
                "MEMBER OF isn't supported: write array_has(list, x)",
            ),
        }
    }

    fn name(&mut self, i: &ast::Ident) {
        if let Some(m) = engine_name(i) {
            let at = Position::of(i.span).unwrap_or(self.at);
            self.errors.push(Error::at(ErrorKind::Name, at, m));
        }
    }

    fn binary(&mut self, span: Span, op: &ast::BinaryOperator) {
        use ast::BinaryOperator as B;
        let hint = match op {
            B::Plus
            | B::Minus
            | B::Multiply
            | B::Divide
            | B::Modulo
            | B::StringConcat
            | B::Gt
            | B::Lt
            | B::GtEq
            | B::LtEq
            | B::Eq
            | B::NotEq
            | B::And
            | B::Or
            | B::PGRegexMatch
            | B::PGRegexIMatch
            | B::PGRegexNotMatch
            | B::PGRegexNotIMatch
            | B::Arrow
            | B::LongArrow
            | B::HashArrow
            | B::HashLongArrow
            | B::Question => return,
            B::Spaceship => Some("write IS NOT DISTINCT FROM"),
            B::Xor => Some("write a <> b for two booleans"),
            B::DuckIntegerDivide | B::MyIntegerDivide => {
                Some("/ of two integers gives an integer, truncated toward zero")
            }
            B::Match | B::Regexp => Some("write s ~ pattern for a regular expression"),
            B::PGExp => Some("power(x, y) raises x to the power y"),
            B::PGOverlap => Some("array_has_any(a, b) is whether two lists share a value"),
            B::PGLikeMatch | B::PGILikeMatch | B::PGNotLikeMatch | B::PGNotILikeMatch => {
                Some("write LIKE, ILIKE, NOT LIKE or NOT ILIKE")
            }
            B::PGStartsWith => Some("starts_with(s, prefix) is whether s starts with prefix"),
            B::AtArrow => Some("array_has_all(a, b) is whether list a has every value of list b"),
            B::ArrowAt => Some("array_has_all(b, a) is whether list b has every value of list a"),
            B::BitwiseOr
            | B::BitwiseAnd
            | B::BitwiseXor
            | B::PGBitwiseXor
            | B::PGBitwiseShiftLeft
            | B::PGBitwiseShiftRight
            | B::Custom(_)
            | B::PGCustomBinaryOperator(_)
            | B::AtAt
            | B::HashMinus
            | B::AtQuestion
            | B::QuestionAnd
            | B::QuestionPipe
            | B::Overlaps
            | B::DoubleHash
            | B::LtDashGt
            | B::AndLt
            | B::AndGt
            | B::LtLtPipe
            | B::PipeGtGt
            | B::AndLtPipe
            | B::PipeAndGt
            | B::LtCaret
            | B::GtCaret
            | B::QuestionHash
            | B::QuestionDash
            | B::QuestionDashPipe
            | B::QuestionDoublePipe
            | B::At
            | B::TildeEq
            | B::Assignment => None,
        };
        let mut m = format!("{op} isn't an operator transforms take");
        if let Some(h) = hint {
            m.push_str(": ");
            m.push_str(h);
        }
        self.refuse(span, m);
    }

    fn unary(&mut self, span: Span, op: ast::UnaryOperator) {
        use ast::UnaryOperator as U;
        let hint = match op {
            U::Plus | U::Minus | U::Not => return,
            U::PGSquareRoot => Some("sqrt(x) is the square root"),
            U::PGCubeRoot => Some("cbrt(x) is the cube root"),
            U::PGAbs => Some("abs(x) is the absolute value"),
            U::PGPostfixFactorial | U::PGPrefixFactorial => Some("factorial(x) is the factorial"),
            U::BangNot => Some("write NOT"),
            U::BitwiseNot
            | U::AtDashAt
            | U::DoubleAt
            | U::Hash
            | U::QuestionDash
            | U::QuestionPipe => None,
        };
        let mut m = format!("{op} isn't an operator transforms take");
        if let Some(h) = hint {
            m.push_str(": ");
            m.push_str(h);
        }
        self.refuse(span, m);
    }

    fn value(&mut self, span: Span, v: &ast::Value) {
        use ast::Value as V;
        let m = match v {
            V::Number(_, false)
            | V::SingleQuotedString(_)
            | V::EscapedStringLiteral(_)
            | V::DollarQuotedString(_)
            | V::Boolean(_)
            | V::Null => return,
            V::Number(_, true) => "a number takes no suffix",
            V::HexStringLiteral(_)
            | V::SingleQuotedByteStringLiteral(_)
            | V::DoubleQuotedByteStringLiteral(_)
            | V::TripleSingleQuotedByteStringLiteral(_)
            | V::TripleDoubleQuotedByteStringLiteral(_) => {
                "X'…' and B'…' aren't supported: decode('…', 'hex') gives binary"
            }
            V::TripleSingleQuotedString(_)
            | V::TripleDoubleQuotedString(_)
            | V::UnicodeStringLiteral(_)
            | V::SingleQuotedRawStringLiteral(_)
            | V::DoubleQuotedRawStringLiteral(_)
            | V::TripleSingleQuotedRawStringLiteral(_)
            | V::TripleDoubleQuotedRawStringLiteral(_)
            | V::NationalStringLiteral(_)
            | V::QuoteDelimitedStringLiteral(_)
            | V::NationalQuoteDelimitedStringLiteral(_)
            | V::DoubleQuotedString(_) => {
                "a string is written '…', with '' for a quote, or E'…' with escapes"
            }
            V::Placeholder(_) => "a parameter, such as $1, isn't supported",
        };
        self.refuse(span, m);
    }

    fn interval(&mut self, span: Span, i: &ast::Interval) {
        let ast::Interval {
            value,
            leading_field,
            leading_precision,
            last_field,
            fractional_seconds_precision,
        } = i;
        let ast::Expr::Value(ast::ValueWithSpan {
            value: ast::Value::SingleQuotedString(text),
            span: _,
        }) = value.as_ref()
        else {
            self.refuse(
                span,
                "an INTERVAL's value is quoted, such as INTERVAL '1 hour' or INTERVAL '1' HOUR",
            );
            return;
        };
        if leading_precision.is_some()
            || last_field.is_some()
            || fractional_seconds_precision.is_some()
        {
            self.refuse(
                span,
                "an INTERVAL takes one unit, such as INTERVAL '2' DAY, without a precision or TO: write INTERVAL '1 year 2 months' for more than one",
            );
            return;
        }
        use ast::DateTimeField as F;
        let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let ok = match leading_field {
            None => true,
            Some(F::Year | F::Month | F::Day | F::Hour | F::Minute) => digits(unsigned),
            Some(F::Second) => match unsigned.split_once('.') {
                Some((whole, fraction)) => (whole.is_empty() || digits(whole)) && digits(fraction),
                None => digits(unsigned),
            },
            Some(_) => {
                self.refuse(
                    span,
                    "an INTERVAL's unit after the quotes is YEAR, MONTH, DAY, HOUR, MINUTE or SECOND: write others inside the quotes, such as INTERVAL '2 weeks'",
                );
                return;
            }
        };
        if !ok {
            self.refuse(
                span,
                "an INTERVAL with its unit after the quotes takes a whole number, or a number of seconds, such as INTERVAL '2' DAY: write INTERVAL '1 day 12 hours' for more than one unit",
            );
        }
    }

    fn function(&mut self, span: Span, f: &ast::Function) {
        let ast::Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            filter: _,
            null_treatment,
            over,
            within_group,
        } = f;
        let called = match name.0.as_slice() {
            [ast::ObjectNamePart::Identifier(i)] => i.value.to_lowercase(),
            _ => {
                self.refuse(
                    span,
                    format!("{name} isn't a function transforms can call: a function's name is one identifier"),
                );
                name.to_string()
            }
        };
        if *uses_odbc_syntax {
            self.refuse(span, "{fn …} isn't supported: call the function");
        }
        match parameters {
            ast::FunctionArguments::None => {}
            ast::FunctionArguments::Subquery(_) | ast::FunctionArguments::List(_) => {
                self.refuse(span, format!("{called} takes one list of arguments"))
            }
        }
        if let Some(n) = null_treatment {
            self.nulls(span, &called, n);
        }
        match args {
            ast::FunctionArguments::None => {}
            ast::FunctionArguments::Subquery(_) => {
                let at = Position::of(span).unwrap_or(self.at);
                self.errors
                    .push(Error::later_tier(Class::Join, at, "a subquery"));
            }
            ast::FunctionArguments::List(ast::FunctionArgumentList {
                duplicate_treatment,
                args,
                clauses,
            }) => {
                match duplicate_treatment {
                    None | Some(ast::DuplicateTreatment::Distinct) => {}
                    Some(ast::DuplicateTreatment::All) => self.refuse(
                        span,
                        format!("ALL in {called}(…) isn't supported: leave it out"),
                    ),
                }
                for a in args {
                    match a {
                        ast::FunctionArg::Unnamed(
                            ast::FunctionArgExpr::Expr(_) | ast::FunctionArgExpr::Wildcard,
                        ) => {}
                        ast::FunctionArg::Unnamed(
                            ast::FunctionArgExpr::QualifiedWildcard(_)
                            | ast::FunctionArgExpr::WildcardWithOptions(_),
                        ) => self.refuse(
                            span,
                            format!("{called} takes values, or * in count(*), not x.*"),
                        ),
                        ast::FunctionArg::Named {
                            name: _,
                            arg: _,
                            operator: _,
                        }
                        | ast::FunctionArg::ExprNamed {
                            name: _,
                            arg: _,
                            operator: _,
                        } => self.refuse(
                            span,
                            format!("{called} takes its arguments in order, not by name"),
                        ),
                    }
                }
                for c in clauses {
                    let what = match c {
                        ast::FunctionArgumentClause::IgnoreOrRespectNulls(n) => {
                            self.nulls(span, &called, n);
                            continue;
                        }
                        ast::FunctionArgumentClause::OrderBy(_) => "ORDER BY",
                        ast::FunctionArgumentClause::Limit(_) => "LIMIT",
                        ast::FunctionArgumentClause::OnOverflow(_) => "ON OVERFLOW",
                        ast::FunctionArgumentClause::Having(_) => "HAVING",
                        ast::FunctionArgumentClause::Separator(_) => "SEPARATOR",
                        ast::FunctionArgumentClause::JsonNullClause(_) => "ON NULL",
                        ast::FunctionArgumentClause::JsonReturningClause(_) => "RETURNING",
                    };
                    self.refuse(span, format!("{called} takes its arguments without {what}"));
                }
            }
        }
        match over {
            // A window by name, which the SELECT's checks refuse.
            None | Some(ast::WindowType::NamedWindow(_)) => {}
            Some(ast::WindowType::WindowSpec(ast::WindowSpec {
                window_name: _,
                partition_by: _,
                order_by,
                window_frame: _,
            })) => self.order(span, order_by),
        }
        self.order(span, within_group);
    }

    fn nulls(&mut self, span: Span, called: &str, n: &ast::NullTreatment) {
        let m = match n {
            ast::NullTreatment::IgnoreNulls => format!("{called}(…) IGNORE NULLS isn't supported"),
            ast::NullTreatment::RespectNulls => {
                format!("{called}(…) RESPECT NULLS isn't supported: leave it out")
            }
        };
        self.refuse(span, m);
    }

    /// The ORDER BY of `OVER` or of `WITHIN GROUP`.
    fn order(&mut self, span: Span, order: &[ast::OrderByExpr]) {
        for o in order {
            let ast::OrderByExpr {
                expr: _,
                options:
                    ast::OrderByOptions {
                        asc: _,
                        nulls_first,
                    },
                with_fill,
            } = o;
            if nulls_first.is_some() {
                self.refuse(span, "NULLS FIRST and NULLS LAST aren't supported");
            }
            if with_fill.is_some() {
                self.refuse(span, "WITH FILL isn't supported");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    use crate::{Catalog, ErrorKind, Stream};

    fn catalog() -> Catalog {
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        let mut c = Catalog::new();
        c.insert(
            "t",
            Stream {
                schema: Arc::new(Schema::new(vec![
                    Field::new("x", DataType::Int64, true),
                    Field::new("s", DataType::Utf8, true),
                    Field::new("li", list, true),
                    Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        true,
                    ),
                ])),
                key: Vec::new(),
                changelog: false,
                event_time: Some("ts".into()),
            },
        )
        .unwrap_or_else(|e| panic!("{e}"));
        c
    }

    /// Each form is refused as unsupported, with its message, where it's
    /// written.
    #[test]
    fn forms_transforms_dont_take_are_refused() {
        let cases = [
            (
                "x ^ 2",
                "^ isn't an operator transforms take: power(x, y) raises x to the power y",
            ),
            ("x & 1", "& isn't an operator transforms take"),
            ("x | 1", "| isn't an operator transforms take"),
            ("x # 1", "# isn't an operator transforms take"),
            ("x << 1", "<< isn't an operator transforms take"),
            ("x >> 1", ">> isn't an operator transforms take"),
            (
                "li @> li",
                "@> isn't an operator transforms take: array_has_all(a, b) is whether list a has every value of list b",
            ),
            (
                "li <@ li",
                "<@ isn't an operator transforms take: array_has_all(b, a) is whether list b has every value of list a",
            ),
            (
                "li && li",
                "&& isn't an operator transforms take: array_has_any(a, b) is whether two lists share a value",
            ),
            (
                "s ~~ 'a'",
                "~~ isn't an operator transforms take: write LIKE, ILIKE, NOT LIKE or NOT ILIKE",
            ),
            (
                "s ^@ 'a'",
                "^@ isn't an operator transforms take: starts_with(s, prefix) is whether s starts with prefix",
            ),
            (
                "|/ x",
                "|/ isn't an operator transforms take: sqrt(x) is the square root",
            ),
            (
                "@ x",
                "@ isn't an operator transforms take: abs(x) is the absolute value",
            ),
            (
                "CAST(x AS FLOAT(54))",
                "FLOAT(54) isn't a type transforms take: FLOAT(P) takes from 1 to 53 bits: FLOAT(1) to FLOAT(24) is REAL, and FLOAT(25) to FLOAT(53) DOUBLE PRECISION",
            ),
            (
                "CAST(x AS FLOAT(0))",
                "FLOAT(0) isn't a type transforms take: FLOAT(P) takes from 1 to 53 bits: FLOAT(1) to FLOAT(24) is REAL, and FLOAT(25) to FLOAT(53) DOUBLE PRECISION",
            ),
            (
                "CAST(x AS DOUBLE(10))",
                "DOUBLE(10) isn't a type transforms take: write REAL for a 32-bit float or DOUBLE PRECISION for a 64-bit one",
            ),
            (
                "CAST(x AS INT64)",
                "INT64 isn't a type transforms take: write SMALLINT, INTEGER or BIGINT",
            ),
            (
                "CAST(x AS INT4(5))",
                "INT4(5) isn't a type transforms take: an integer type takes no width: write SMALLINT, INTEGER or BIGINT",
            ),
            (
                "CAST(s AS VARCHAR(0))",
                "VARCHAR(0) isn't a type transforms take: VARCHAR(N) takes a length from 1 to 10485760 characters",
            ),
            (
                "CAST(s AS VARCHAR(10485761))",
                "VARCHAR(10485761) isn't a type transforms take: VARCHAR(N) takes a length from 1 to 10485760 characters",
            ),
            (
                "CAST(s AS CHAR)",
                "CHAR isn't a type transforms take: CHAR pads a string with spaces to its length, which transforms don't: write VARCHAR(N) to cut a string to N characters, and rpad(s, n) to pad it",
            ),
            (
                "CAST(s AS CHARACTER(5))",
                "CHARACTER(5) isn't a type transforms take: CHAR pads a string with spaces to its length, which transforms don't: write VARCHAR(N) to cut a string to N characters, and rpad(s, n) to pad it",
            ),
            (
                "CAST(s AS JSON)",
                "JSON isn't a type transforms take: JSON and UUID aren't types casts take: a cast of a JSON value reads it as the type it names",
            ),
            (
                "CAST(ts AS TIME WITH TIME ZONE)",
                "TIME WITH TIME ZONE isn't a type transforms take: write TIME, without a precision or a time zone",
            ),
            (
                "CAST(ts AS TIMESTAMP(3))",
                "TIMESTAMP(3) isn't a type transforms take: write TIMESTAMP or TIMESTAMPTZ, with a precision of 6 for microseconds or 9 for nanoseconds, or none; date_trunc cuts a timestamp to a coarser unit",
            ),
            (
                "CAST(li AS BIGINT[])",
                "BIGINT[] isn't a type transforms take: CAST takes BOOLEAN, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE PRECISION, NUMERIC(P, S), VARCHAR, TEXT, BYTEA, DATE, TIME, TIMESTAMP, TIMESTAMPTZ or INTERVAL, or another name of one of these",
            ),
            (
                "TIME WITH TIME ZONE '12:00'",
                "TIME WITH TIME ZONE '…' isn't a literal transforms take: write DATE '…', TIME '…', TIMESTAMP '…' or TIMESTAMPTZ '…', or a CAST",
            ),
            (
                "INTERVAL '1.5' DAY",
                "an INTERVAL with its unit after the quotes takes a whole number, or a number of seconds, such as INTERVAL '2' DAY: write INTERVAL '1 day 12 hours' for more than one unit",
            ),
            (
                "INTERVAL '1.' SECOND",
                "an INTERVAL with its unit after the quotes takes a whole number, or a number of seconds, such as INTERVAL '2' DAY: write INTERVAL '1 day 12 hours' for more than one unit",
            ),
            (
                "INTERVAL '1 day' DAY",
                "an INTERVAL with its unit after the quotes takes a whole number, or a number of seconds, such as INTERVAL '2' DAY: write INTERVAL '1 day 12 hours' for more than one unit",
            ),
            (
                "INTERVAL '1' WEEK",
                "an INTERVAL's unit after the quotes is YEAR, MONTH, DAY, HOUR, MINUTE or SECOND: write others inside the quotes, such as INTERVAL '2 weeks'",
            ),
            (
                "INTERVAL '1-2' YEAR TO MONTH",
                "an INTERVAL takes one unit, such as INTERVAL '2' DAY, without a precision or TO: write INTERVAL '1 year 2 months' for more than one",
            ),
            (
                "INTERVAL 1 DAY",
                "an INTERVAL's value is quoted, such as INTERVAL '1 hour' or INTERVAL '1' HOUR",
            ),
            (
                "N'a'",
                "a string is written '…', with '' for a quote, or E'…' with escapes",
            ),
            (
                "X'0A'",
                "X'…' and B'…' aren't supported: decode('…', 'hex') gives binary",
            ),
            (
                "x > ANY(li)",
                "ANY (…) takes =, and ALL (…) takes <>: x = ANY(list) is whether list has x, and x <> ALL(list) whether it hasn't",
            ),
            (
                "x = ALL(li)",
                "ANY (…) takes =, and ALL (…) takes <>: x = ANY(list) is whether list has x, and x <> ALL(list) whether it hasn't",
            ),
            (
                "s COLLATE \"C\"",
                "COLLATE isn't supported: strings compare by their bytes, in UTF-8",
            ),
            (
                "s LIKE s ESCAPE '!'",
                "ESCAPE takes a pattern written as a literal, unless it's ESCAPE '\\': escape % and _ with a backslash in a pattern that isn't",
            ),
            (
                "s LIKE 'a!' ESCAPE '!'",
                "a LIKE pattern doesn't end with its escape character",
            ),
            (
                "s ILIKE 'a' ESCAPE '!!'",
                "ESCAPE takes one character, or '' for none",
            ),
            (
                "li[1:2:1]",
                "a slice takes no step, list[a:b:step]: write list[a:b]",
            ),
            (
                "(x, x) = (1, 2)",
                "a row of values in parentheses isn't supported: compare each value on its own",
            ),
            (
                "(named_struct('a', x)).a",
                "a field read with a dot, (x).field, isn't supported: write x['field']",
            ),
            (
                "CEIL(ts TO DAY)",
                "CEIL and FLOOR take a number alone: round(x, n) rounds to n places, and date_trunc truncates a time",
            ),
            (
                "array_to_string(li, ',' ORDER BY x)",
                "array_to_string takes its arguments without ORDER BY",
            ),
            (
                "lower(s => 'a')",
                "lower takes its arguments in order, not by name",
            ),
            ("$1", "a parameter, such as $1, isn't supported"),
            ("s IS NFC NORMALIZED", "IS NORMALIZED isn't supported"),
            (
                "first_value(x) IGNORE NULLS OVER (ORDER BY ts)",
                "first_value(…) IGNORE NULLS isn't supported",
            ),
            (
                "first_value(x) RESPECT NULLS OVER (ORDER BY ts)",
                "first_value(…) RESPECT NULLS isn't supported: leave it out",
            ),
            (
                "sum(x) OVER (ORDER BY ts NULLS FIRST)",
                "NULLS FIRST and NULLS LAST aren't supported",
            ),
            (
                "sum(x) OVER w",
                "WINDOW isn't supported: write each OVER (…) in full",
            ),
            (
                "sum(x) OVER (w ORDER BY ts)",
                "WINDOW isn't supported: write each OVER (…) in full",
            ),
        ];
        let c = catalog();
        let mut wrong = Vec::new();
        for (e, want) in cases {
            let sql = format!("INSERT INTO o SELECT {e} AS v FROM t");
            match crate::plan(&sql, &c) {
                Ok(_) => wrong.push(format!("{e}: planned")),
                Err(errors) => {
                    // At the expression, or a part of it.
                    let fits = |x: &crate::Error| {
                        x.kind == ErrorKind::Unsupported
                            && x.message == want
                            && x.at.is_some_and(|a| a.line == 1 && a.column >= 22)
                    };
                    if !errors.iter().all(fits) {
                        wrong.push(format!("{e}: {errors}"));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Each form the SQL reference lists plans.
    #[test]
    fn forms_the_reference_lists_plan() {
        let c = catalog();
        let forms = [
            "x + 1",
            "x - 1",
            "x * 2",
            "x / 2",
            "x % 2",
            "-x",
            "+x",
            "x = 1 AND x <> 2 OR NOT x != 3",
            "x < 1 OR x <= 1 OR x > 1 OR x >= 1",
            "x IS NULL OR x IS NOT NULL",
            "(x = 1) IS TRUE OR (x = 1) IS NOT TRUE OR (x = 1) IS FALSE OR (x = 1) IS NOT FALSE",
            "(x = 1) IS UNKNOWN OR (x = 1) IS NOT UNKNOWN",
            "x IS DISTINCT FROM 1 OR x IS NOT DISTINCT FROM 2",
            "x IN (1, 2) OR x NOT IN (3)",
            "x BETWEEN 1 AND 2 OR x NOT BETWEEN 3 AND 4",
            "s LIKE 'a%' OR s NOT LIKE 'b' OR s ILIKE 'c' OR s NOT ILIKE 'd'",
            "s LIKE 'a\\%'",
            "s SIMILAR TO 'a' OR s NOT SIMILAR TO 'b'",
            "s ~ 'a' OR s ~* 'b' OR s !~ 'c' OR s !~* 'd'",
            "s || 'a'",
            "CASE WHEN x = 1 THEN 'a' ELSE 'b' END",
            "CASE x WHEN 1 THEN 'a' END",
            "CAST(x AS BIGINT)",
            "x::VARCHAR",
            "TRY_CAST(s AS BIGINT)",
            "li[1]",
            "named_struct('a', x)['a']",
            "EXTRACT(YEAR FROM ts)",
            "POSITION('a' IN s)",
            "SUBSTRING(s FROM 1 FOR 2)",
            "TRIM(BOTH 'x' FROM s)",
            "TRIM(LEADING 'x' FROM s)",
            "TRIM(TRAILING 'x' FROM s)",
            "TRIM(s)",
            "OVERLAY(s PLACING 'a' FROM 1 FOR 1)",
            "DATE '2026-01-01'",
            "TIMESTAMP '2026-01-01 00:00:00'",
            "TIMESTAMPTZ '2026-01-01 00:00:00+00'",
            "INTERVAL '1 day'",
            "ts AT TIME ZONE 'Europe/Berlin'",
            "s -> 'a'",
            "s ->> 'a'",
            "s #> ARRAY['a', 'b']",
            "s #>> ARRAY['a', 'b']",
            "s ? 'a'",
            "ARRAY[1, 2]",
            "[1, 2]",
            "trim(s, 'x')",
            "now()",
            "current_timestamp",
            "current_date",
            "CAST(x AS TINYINT UNSIGNED)",
            "CAST(x AS TIMESTAMP(6))",
            "CAST(x AS DECIMAL(12, 2))",
            "CAST(ts AS TIME) IS NULL",
            "sum(x) OVER (PARTITION BY s ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
            "count(*) FILTER (WHERE x > 1) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW)",
            "CAST(x AS BOOL)",
            "CAST(x AS INT2) + CAST(x AS INT4) + x::INT8",
            "CAST(x AS FLOAT4) + CAST(x AS FLOAT8) + x::DOUBLE PRECISION",
            "CAST(x AS FLOAT) + CAST(x AS FLOAT(24)) + x::FLOAT(53)",
            "CAST(x AS NUMERIC) + CAST(x AS NUMERIC(10)) + x::NUMERIC(12, 2)",
            "CAST(x AS DECIMAL) + CAST(x AS DEC(10)) + x::DECIMAL(10)",
            "CAST(s AS VARCHAR(3)) || CAST(s AS CHARACTER VARYING(3)) || s::CHAR VARYING",
            "CAST(ts AS TIMESTAMP WITH TIME ZONE) = ts::TIMESTAMP WITHOUT TIME ZONE",
            "CAST(ts AS TIMESTAMPTZ(6)) = CAST(ts AS TIMESTAMP(9) WITH TIME ZONE)",
            "CAST(ts AS TIME WITHOUT TIME ZONE) IS NULL",
            "TIME '12:00' IS NULL",
            "TIMESTAMP WITH TIME ZONE '2026-01-01 00:00:00+00'",
            "TIMESTAMP WITHOUT TIME ZONE '2026-01-01 00:00:00'",
            "INTERVAL '2' YEAR + INTERVAL '-1' MONTH + INTERVAL '3' DAY + INTERVAL '4' HOUR + INTERVAL '5' MINUTE + INTERVAL '1.5' SECOND",
            "E'a\\n\\'b'",
            "$$a$$ || $q$b$q$",
            "x = ANY(li) OR x = SOME(li) OR x <> ALL(li) OR x = ANY(ARRAY[1, 2])",
            "s LIKE 'a!%' ESCAPE '!' OR s NOT ILIKE 'a\\%' ESCAPE '\\' OR s LIKE s ESCAPE '\\' OR s LIKE 'a' ESCAPE ''",
            "li[1:2]",
            "li[:2]",
            "li[2:]",
            "li[x:x + 1]",
        ];
        let wrong: Vec<String> = forms
            .iter()
            .filter_map(|e| {
                let sql = format!("INSERT INTO o SELECT {e} AS v FROM t");
                crate::plan(&sql, &c).err().map(|err| format!("{e}: {err}"))
            })
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        let windowed = "INSERT INTO o SELECT window_start, count(*) FILTER (WHERE x > 1) AS n, \
                        percentile_cont(0.5) WITHIN GROUP (ORDER BY x DESC) AS p \
                        FROM t GROUP BY tumble(ts, INTERVAL '1 minute')";
        if let Err(e) = crate::plan(windowed, &c) {
            panic!("{windowed}: {e}");
        }
    }

    /// Clauses and names refused as the SELECT they're in is checked.
    #[test]
    fn clauses_transforms_dont_take_are_refused() {
        let cases = [
            (
                "INSERT INTO o SELECT ALL x FROM t",
                "SELECT ALL isn't supported: write SELECT",
            ),
            ("INSERT INTO o SELECT a FROM t AS q (a, b, c, d)", ""),
            (
                "INSERT INTO o SELECT a FROM t AS q (a INT, b, c, d)",
                "FROM's alias is a name, and the names of the columns, as AS t (a, b), without their types",
            ),
            (
                "INSERT INTO o SELECT st.a AS v FROM (SELECT named_struct('a', x) AS st FROM t) AS q",
                "st.a reads a field with a dot, which transforms don't: write st['a']",
            ),
            (
                "INSERT INTO o SELECT q.st.a AS v FROM (SELECT named_struct('a', x) AS st FROM t) AS q",
                "st.a reads a field with a dot, which transforms don't: write st['a']",
            ),
            (
                "INSERT INTO o SELECT x AS __openetl_window_start FROM t",
                "__openetl_window_start starts with __openetl_, as the engine's own columns do: give it another name",
            ),
            (
                "INSERT INTO o SELECT \"__OpenETL_x\" AS y FROM t",
                "\"__OpenETL_x\" starts with __openetl_, as the engine's own columns do: give it another name",
            ),
            (
                "INSERT o SELECT x FROM t",
                "INSERT INTO takes an output's name and a SELECT, without anything else",
            ),
        ];
        let c = catalog();
        let mut wrong = Vec::new();
        for (sql, want) in cases {
            let got: Vec<(ErrorKind, String)> = match crate::plan(sql, &c) {
                Ok(_) => Vec::new(),
                Err(errors) => errors.iter().map(|e| (e.kind, e.message.clone())).collect(),
            };
            let want: Vec<(ErrorKind, String)> = match want {
                "" => Vec::new(),
                w if w.contains("__openetl_") => vec![(ErrorKind::Name, w.to_owned())],
                w => vec![(ErrorKind::Unsupported, w.to_owned())],
            };
            if got != want {
                wrong.push(format!("{sql}: {got:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
