//! What can be wrong with a version 2 file, and how that is said.

use std::fmt;

use super::path::PathProblem;

/// One problem, and where it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Problem {
    pub at: At,
    pub kind: Kind,
}

/// The part of the file a problem is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum At {
    File,
    Options,
    /// Of a table, or of the file.
    Defaults(Option<String>),
    Table(String),
    Column {
        table: String,
        column: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Version {
        found: Option<String>,
    },
    UnknownKey {
        key: String,
        hint: Hint,
    },
    KeyTwice {
        key: &'static str,
    },
    NameTwice {
        what: &'static str,
        name: String,
    },
    EmptyName {
        what: &'static str,
    },
    MissingKey {
        key: &'static str,
    },
    NoValue {
        key: &'static str,
    },
    NoTables,
    NotOneOf {
        key: &'static str,
        value: String,
        expected: String,
    },
    UnknownType {
        name: String,
    },
    BadPath {
        key: &'static str,
        path: String,
        reason: PathProblem,
    },
    BadPrefix {
        prefix: String,
    },
    LiteralWithNamespaces,
    Sources {
        found: Vec<&'static str>,
    },
    UnknownTable {
        name: String,
        meant: Option<String>,
    },
    NoEffect {
        key: &'static str,
        on: String,
    },
    NullableWithDefault,
    MissingIsAnError {
        key: &'static str,
    },
    DefaultIsNull,
    BadDefault {
        value: String,
        data_type: String,
    },
    OutsideRow {
        path: String,
        what: &'static str,
    },
    // About `key`, `parent` and `position`.
    NotSurelyInside {
        key: &'static str,
        row: String,
        table: String,
        rows: String,
        /// Whether it can lie in one at all.
        possible: bool,
    },
    NeverInside {
        row: String,
        table: String,
    },
    PositionInDocument {
        table: String,
    },
    PositionNeedsIn {
        table: String,
        why: &'static str,
    },
    InNotAround {
        path: String,
        table: String,
    },
}

/// What an unknown key was probably meant to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Hint {
    Meant(&'static str),
    Version1,
    Known(&'static [&'static str]),
}

impl fmt::Display for At {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File => f.write_str("the config"),
            Self::Options => f.write_str("'options'"),
            Self::Defaults(None) => f.write_str("'defaults'"),
            Self::Defaults(Some(table)) => write!(f, "'defaults' of table '{table}'"),
            Self::Table(table) => write!(f, "table '{table}'"),
            Self::Column { table, column } => write!(f, "column '{column}' in table '{table}'"),
        }
    }
}

/// The same, at the start of a sentence.
struct Start<'a>(&'a At);

impl fmt::Display for Start<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = self.0.to_string();
        let (first, rest) = text.split_at(1);
        write!(f, "{}{rest}", first.to_ascii_uppercase())
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (at, start) = (&self.at, Start(&self.at));
        match &self.kind {
            Kind::Version { found: None } => {
                f.write_str("The config does not say 'version: 2-preview'")
            }
            Kind::Version { found: Some(found) } if found == "2" => f.write_str(
                "Version 2 of the config format is still a preview, which may change; write \
                 'version: 2-preview' to use it",
            ),
            Kind::Version { found: Some(found) } => write!(
                f,
                "Unknown config version '{found}'; this release knows '1' and '2-preview'"
            ),
            Kind::UnknownKey { key, hint } => {
                write!(f, "Unknown key '{key}' in {at}; ")?;
                match hint {
                    Hint::Meant(meant) => write!(f, "did you mean '{meant}'?"),
                    Hint::Version1 => f.write_str(
                        "that is version 1. The 'migrate' tool of xml2arrow converts a file",
                    ),
                    Hint::Known(keys) => write!(f, "the keys here are {}", keys.join(", ")),
                }
            }
            Kind::KeyTwice { key } => write!(f, "'{key}' is written twice in {at}"),
            Kind::NameTwice { what, name } => {
                let (first, rest) = what.split_at(1);
                let what = format!("{}{rest}", first.to_ascii_uppercase());
                write!(
                    f,
                    "{what} '{name}' is written twice in {at}; the first one would be lost"
                )
            }
            Kind::EmptyName { what } => write!(f, "A {what} in {at} has an empty name"),
            Kind::MissingKey { key } => write!(f, "{start} has no '{key}'"),
            Kind::NoValue { key: "columns" } => write!(
                f,
                "'columns' in {at} has no value; write 'columns: {{}}' for a table that only \
                 counts its rows"
            ),
            Kind::NoValue { key } => write!(f, "'{key}' in {at} has no value"),
            Kind::NoTables => f.write_str("The config has no tables"),
            Kind::NotOneOf {
                key,
                value,
                expected,
            } => write!(f, "'{key}' in {at} must be {expected}, not '{value}'"),
            Kind::UnknownType { name } => {
                write!(f, "Unknown type '{name}' for {at}")?;
                // `{type: decimal(10,2)}` reaches us as `decimal(10`.
                if name.contains('(') && !name.contains(')') {
                    f.write_str("; put a type with a comma in quotes")
                } else {
                    f.write_str(
                        "; the types are string, bool, int8 to int64, uint8 to uint64, float32, \
                         float64, date, timestamp(unit), datetime(unit) with the unit s, ms, us \
                         or ns, and list<type>",
                    )
                }
            }
            Kind::BadPath { key, path, reason } => {
                write!(f, "Path '{path}' in '{key}' of {at}: {reason}")
            }
            Kind::BadPrefix { prefix } => write!(
                f,
                "'{prefix}' cannot be used as a prefix in 'namespaces'; a prefix is a name \
                 without a colon, and XML reserves 'xml' and 'xmlns'"
            ),
            Kind::LiteralWithNamespaces => f.write_str(
                "'names: literal' compares names as the document writes them, so 'namespaces' \
                 cannot be used with it",
            ),
            Kind::Sources { found } => {
                write!(
                    f,
                    "{start} needs exactly one of 'path', 'key', 'parent', 'position' and 'info'"
                )?;
                match found.as_slice() {
                    [] => Ok(()),
                    [first, rest @ ..] => {
                        write!(f, ", but has '{first}'")?;
                        rest.iter().try_for_each(|key| write!(f, " and '{key}'"))
                    }
                }
            }
            Kind::UnknownTable { name, meant } => {
                write!(f, "{start} refers to table '{name}', which does not exist")?;
                match meant {
                    Some(meant) => write!(f, "; did you mean '{meant}'?"),
                    None => Ok(()),
                }
            }
            Kind::NoEffect { key, on } => {
                write!(f, "{start} sets '{key}', which has no effect {on}")
            }
            Kind::NullableWithDefault => write!(
                f,
                "{start} has both 'nullable: true' and 'default'; a missing value gets the \
                 default, so it would never be null"
            ),
            Kind::MissingIsAnError { key } => write!(
                f,
                "{start} sets '{key}', which makes a value count as missing, but a missing value \
                 is an error there; add 'nullable: true' or a 'default'"
            ),
            Kind::DefaultIsNull => write!(
                f,
                "{start} has 'default: null'; write 'nullable: true' instead"
            ),
            Kind::BadDefault { value, data_type } => {
                write!(
                    f,
                    "The default '{value}' of {at} is not a valid {data_type}"
                )
            }
            Kind::OutsideRow { path, what } => write!(
                f,
                "{start} reads '{path}' from outside the row, so it cannot have {what}: rows \
                 would get a different value depending on how much was read before them"
            ),
            Kind::NotSurelyInside {
                key,
                row,
                table,
                rows,
                possible,
            } => {
                let how = if *possible {
                    "does not always lie"
                } else {
                    "never lies"
                };
                write!(
                    f,
                    "{start}: a row at '{row}' {how} in a row of '{table}' ({rows})"
                )?;
                match *key {
                    "key" if *possible => write!(f, "; use 'parent: {table}', which can be null"),
                    _ => Ok(()),
                }
            }
            Kind::NeverInside { row, table } => write!(
                f,
                "{start}: a row at '{row}' never lies inside a row of '{table}', so 'parent' \
                 would always be null"
            ),
            Kind::PositionInDocument { table } => write!(
                f,
                "{start}: table '{table}' has one row per document, so its position is always 0"
            ),
            Kind::PositionNeedsIn { table, why } => write!(
                f,
                "{start}: the rows of '{table}' {why}, so add 'in' with the element in which to \
                 count them"
            ),
            Kind::InNotAround { path, table } => write!(
                f,
                "{start}: 'in: {path}' is not an element around the rows of '{table}'"
            ),
        }
    }
}
