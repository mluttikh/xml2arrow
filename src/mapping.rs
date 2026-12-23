//! Version 2 of the configuration format: reading a file and checking it.
//!
//! The format in short: a table says which elements are its rows, and a
//! column says where its value comes from. No rule depends on how tables nest.
//!
//! - `yaml` reads the file as written, and judges nothing.
//! - `path` knows the path language, and how two paths relate.
//! - `check` turns the file into a [`Mapping`], or says what is wrong with it.
//! - `problem` holds what can be wrong, and the words for it.
//!
//! A [`Mapping`] has no unknown names, no defaults left to look up and no paths
//! relative to anything, so what comes after needs no checks of its own.

mod check;
mod path;
mod problem;
#[cfg(test)]
pub(crate) mod schema;
mod yaml;

pub(crate) use check::closest;
pub(crate) use path::{Name, Step, is_name};

use path::Names;
use problem::{At, Hint, Kind, Problem};

use crate::config::without_byte_order_mark;
use crate::errors::{ConfigProblem, Error};

/// Why a file cannot be used.
#[derive(Debug)]
pub(crate) enum Refused {
    /// It is not YAML, or has a list where a map belongs. The YAML library stops
    /// at the first of these, and says where it is.
    Unreadable(Error),
    /// Everything that is wrong with it.
    Problems(Vec<Problem>),
}

impl From<Refused> for Error {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Unreadable(error) => error,
            Refused::Problems(problems) => Error::ConfigProblems {
                problems: problems.iter().map(ConfigProblem::new).collect(),
            },
        }
    }
}

/// A checked version 2 file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Mapping {
    pub tables: Vec<Table>,
    pub options: Options,
}

impl Mapping {
    pub fn from_yaml(yaml: impl AsRef<[u8]>) -> Result<Self, Refused> {
        let file = yaml_serde::from_slice(without_byte_order_mark(yaml.as_ref()))
            .map_err(|error| Refused::Unreadable(Error::Yaml(error)))?;
        check::check(file).map_err(Refused::Problems)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Table {
    pub name: String,
    /// An element that matches several of these is still one row.
    pub rows: Vec<Rows>,
    /// Empty for a table that only counts its rows.
    pub columns: Vec<Column>,
}

/// A path to row elements. No steps is the document itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Rows {
    /// As written, for messages.
    pub path: String,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Column {
    pub name: String,
    pub source: Source,
}

/// Where a column gets its value. Tables are given by index.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Source {
    Read(Box<Read>),
    /// The number of the row of that table which this row is, or lies in.
    Key(usize),
    /// The number of the nearest row of that table around this one, or null.
    Parent(usize),
    /// Like `Key`, but counted from 0 in every element `within`.
    Position {
        table: usize,
        within: Vec<Step>,
    },
    Info(Info),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Info {
    Element,
    Line,
    Byte,
    Document,
}

/// A value from the document, and what to do with it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Read {
    pub places: Vec<Place>,
    /// The paths as written, each with the `places` it can lead to.
    pub paths: Vec<(String, Vec<usize>)>,
    pub data_type: Type,
    pub missing: Missing,
    pub whitespace: Whitespace,
    pub text: Text,
    pub on_repeat: OnRepeat,
    pub invalid_is_missing: bool,
    pub null_values: Vec<String>,
    pub scale: Option<f64>,
    pub offset: Option<f64>,
}

/// One place where a value can be, from the top of the document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    pub steps: Vec<Step>,
    /// The attribute, or `None` for the text of the element.
    pub attribute: Option<Name>,
    /// For a value from outside the row: how many of the steps lead to the
    /// element it shares with the row. The value holds until that ends.
    pub shared: Option<usize>,
    /// For a value inside the row: which of the table's `rows` it starts from.
    /// It is only for rows of that kind.
    pub row: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Missing {
    Error,
    Null,
    /// As written. It was tried as a value of the column's type.
    Default(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Type {
    One(Scalar),
    List(Scalar),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scalar {
    /// The types version 1 has too.
    Plain(crate::config::DType),
    Date,
    /// A moment, stored in UTC.
    Timestamp(Unit),
    /// A date and time without a time zone.
    Datetime(Unit),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Whitespace {
    #[default]
    Trim,
    Keep,
    Collapse,
}

/// Which text of an element counts, if there are elements inside it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Text {
    /// There must not be any.
    #[default]
    Plain,
    Own,
    All,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum OnRepeat {
    #[default]
    Error,
    First,
    Last,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Options {
    pub names: Names,
    pub stop_after: Vec<Vec<Step>>,
    pub unmatched_is_error: bool,
    pub accept_truncated: bool,
    pub max_value_bytes: Option<usize>,
}
