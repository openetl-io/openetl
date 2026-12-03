//! The words a transform's SQL writes in double quotes to use as a name:
//! the parser's keywords where it doesn't take them as names, and names of
//! our own that mean something where they're unquoted. `reserved.txt`
//! records both, and a test fails when the parser takes a word otherwise.

use std::collections::HashSet;
use std::sync::LazyLock;

/// The words `ident` writes in double quotes.
static QUOTED: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    include_str!("../quoted.txt")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
});

/// Whether `ident` writes a plain lower-case word in double quotes.
pub(crate) fn quoted(word: &str) -> bool {
    QUOTED.contains(word)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use datafusion_sql::sqlparser::keywords::ALL_KEYWORDS;
    use datafusion_sql::sqlparser::parser::Parser;

    use super::*;
    use crate::dialect::Postgres;

    /// Names of our own that mean something unquoted, and what.
    const SPECIAL: &[(&str, &str)] = &[
        (
            "source",
            "before a stream's name in FROM, names the source: FROM source.orders reads orders",
        ),
        (
            "destination",
            "before an output's name in INSERT INTO, names the destination",
        ),
        (
            "window_start",
            "in a group window's SELECT list and HAVING, the start of the row's window",
        ),
        (
            "window_end",
            "in a group window's SELECT list and HAVING, the end of the row's window",
        ),
        ("tumble", "in GROUP BY, a tumbling window"),
        ("hop", "in GROUP BY, a hopping window"),
        ("session", "in GROUP BY, a session window"),
        ("unnest", "a row for each element of a list"),
        (
            "unnest_outer",
            "a row for each element of a list, and one for an empty or null list",
        ),
        (
            "__openetl_window_start",
            "the engine's own, a group window's start as it groups rows: reading a column, or naming one with AS, that starts with __openetl_ is refused",
        ),
        (
            "__openetl_window_end",
            "the engine's own, a group window's end as it groups rows: reading a column, or naming one with AS, that starts with __openetl_ is refused",
        ),
    ];

    /// Where a word can stand as a name, with statements that put it there:
    /// `{}` is the word.
    const PLACES: &[(&str, &[&str])] = &[
        (
            "column",
            &[
                "INSERT INTO o SELECT {} FROM s",
                "INSERT INTO o SELECT {} AS x FROM s",
                "INSERT INTO o SELECT x FROM s WHERE {} = 1",
                "INSERT INTO o SELECT x FROM s WHERE 1 = {}",
                "INSERT INTO o SELECT lower({}) AS x FROM s",
                "INSERT INTO o SELECT CAST({} AS BIGINT) AS x FROM s",
                "INSERT INTO o SELECT x + {} AS y FROM s",
                "INSERT INTO o SELECT s.{} AS x FROM s",
            ],
        ),
        ("alias", &["INSERT INTO o SELECT x AS {} FROM s"]),
        ("alias without AS", &["INSERT INTO o SELECT x {} FROM s"]),
        (
            "stream, view or output",
            &[
                "INSERT INTO o SELECT x FROM {}",
                "INSERT INTO o SELECT x FROM source.{}",
                "INSERT INTO {} SELECT x FROM s",
                "CREATE VIEW {} AS SELECT x FROM s",
            ],
        ),
        ("FROM's alias", &["INSERT INTO o SELECT x FROM s AS {}"]),
        (
            "FROM's alias without AS",
            &["INSERT INTO o SELECT x FROM s {}"],
        ),
    ];

    /// The statements as the parser reads them, without the places they're
    /// at and with every name unquoted; `None` if it doesn't read them.
    fn read(sql: &str) -> Option<String> {
        let parsed = Parser::parse_sql(&Postgres, sql).ok()?;
        let debug = format!("{parsed:?}").replace("quote_style: Some('\"')", "quote_style: None");
        let mut out = String::with_capacity(debug.len());
        let mut rest = debug.as_str();
        while let Some(i) = rest.find("Span(") {
            out.push_str(&rest[..i]);
            let mut depth = 0;
            let mut end = rest.len();
            for (j, c) in rest[i..].char_indices() {
                match c {
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            end = i + j + 1;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            rest = &rest[end..];
        }
        out.push_str(rest);
        Some(out)
    }

    /// Whether the parser takes `word`, unquoted, as the name it takes it
    /// as quoted, in `statement`.
    fn a_name(statement: &str, word: &str) -> bool {
        let quoted = format!("\"{word}\"");
        let Some(want) = read(&statement.replace("{}", &quoted)) else {
            panic!("the parser doesn't read {statement} with {quoted}");
        };
        read(&statement.replace("{}", word)).is_some_and(|got| got == want)
    }

    /// Each keyword the parser has, and the places it needs quotes.
    /// Each keyword the parser has, and the places it needs quotes, found
    /// on as many threads as there are cores.
    static RESERVED: LazyLock<BTreeMap<String, Vec<&'static str>>> = LazyLock::new(|| {
        let words: Vec<String> = ALL_KEYWORDS
            .iter()
            .map(|k| k.to_lowercase())
            .filter(|w| w.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
            .collect();
        let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
        std::thread::scope(|s| {
            let handles: Vec<_> = words
                .chunks(words.len().div_ceil(threads))
                .map(|chunk| {
                    s.spawn(move || {
                        chunk
                            .iter()
                            .map(|word| {
                                let places: Vec<&str> = PLACES
                                    .iter()
                                    .filter(|(_, st)| st.iter().any(|s| !a_name(s, word)))
                                    .map(|(place, _)| *place)
                                    .collect();
                                (word.clone(), places)
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
                .filter(|(_, places)| !places.is_empty())
                .collect()
        })
    });

    fn recorded() -> String {
        let mut out = String::from(
            "# Words a transform's SQL writes in double quotes to use as a name. Written\n\
             # by `OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql`; a test fails when the\n\
             # parser takes a word otherwise, or when one isn't in quoted.txt.\n\
             #\n\
             # The parser's keywords, and where each needs quotes.\n",
        );
        for (word, places) in RESERVED.iter() {
            out.push_str(&format!("{word}\t{}\n", places.join(", ")));
        }
        out.push_str("#\n# Names of our own that mean something unquoted, and what.\n");
        for (name, meaning) in SPECIAL {
            out.push_str(&format!("{name}\t{meaning}\n"));
        }
        out
    }

    /// Run with `OPENETL_SQL_REWRITE=1` to write the file from the parser.
    #[test]
    fn the_reserved_words_are_recorded() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/reserved.txt");
        let want = recorded();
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
            "reserved.txt doesn't match what the parser reserves: rewrite it with \
             OPENETL_SQL_REWRITE=1 cargo test -p openetl-sql, review the diff, and \
             update the reserved words in docs/reference/sql.md.\n\
             From the parser only: {:?}\nIn the file only: {:?}",
            only(&want, &got),
            only(&got, &want)
        );
    }

    /// A column name `ident` writes is read back as that name.
    #[test]
    fn ident_quotes_every_word_the_parser_reserves() {
        let missing: Vec<&String> = RESERVED
            .iter()
            .filter(|(_, places)| {
                places
                    .iter()
                    .any(|p| matches!(*p, "column" | "alias" | "stream, view or output"))
            })
            .map(|(word, _)| word)
            .filter(|word| !quoted(word))
            .collect();
        assert!(
            missing.is_empty(),
            "the parser reserves words that quoted.txt doesn't have, so ident writes them unquoted: add them to quoted.txt: {missing:?}"
        );
    }
}
