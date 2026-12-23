//! What a change of config does to the output, on a real document.
//!
//! Made for moving a config to version 2: convert it, then see on your own
//! documents that nothing changed, or exactly what did.

use std::fmt;

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::DataType;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use indexmap::IndexMap;

use crate::errors::{Error, Result};
use crate::xml_parser::Parser;

/// One way in which the output of two configs differs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Difference {
    /// Only this one of the two can read the document.
    Fails { side: Side, error: String },
    /// Only this one has the table.
    Table { side: Side, table: String },
    /// Only this one has the column.
    Column {
        side: Side,
        table: String,
        column: String,
    },
    /// The values are not compared then: no two rows are sure to belong together.
    Rows {
        table: String,
        old: usize,
        new: usize,
    },
    /// The type, or whether there can be nulls.
    Type {
        table: String,
        column: String,
        old: String,
        new: String,
    },
    Values {
        table: String,
        column: String,
        /// The number of rows in which they differ, and the first of them.
        rows: usize,
        first: usize,
        old: String,
        new: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Old,
    New,
}

/// Reads the document with both. Empty if the output is the same. Fails if neither
/// can read it: that must not pass for "no difference".
pub(crate) fn diff(old: &Parser, new: &Parser, xml: &[u8]) -> Result<Vec<Difference>> {
    let failed = |side, error: Error| {
        let error = error.to_string();
        Ok(vec![Difference::Fails { side, error }])
    };
    match (old.parse_slice(xml), new.parse_slice(xml)) {
        (Ok(old), Ok(new)) => diff_tables(&old, &new),
        (Err(_), Err(error)) => Err(error),
        (Err(error), Ok(_)) => failed(Side::Old, error),
        (Ok(_), Err(error)) => failed(Side::New, error),
    }
}

type Tables = IndexMap<String, RecordBatch>;

/// Tables and columns are matched by name. Their order does not count.
pub(crate) fn diff_tables(old: &Tables, new: &Tables) -> Result<Vec<Difference>> {
    let mut found = Vec::new();
    for (table, old) in old {
        let Some(new) = new.get(table) else {
            let table = table.clone();
            let side = Side::Old;
            found.push(Difference::Table { side, table });
            continue;
        };
        diff_columns(table, old, new, &mut found)?;
    }
    for table in new.keys().filter(|table| !old.contains_key(*table)) {
        let table = table.clone();
        let side = Side::New;
        found.push(Difference::Table { side, table });
    }
    Ok(found)
}

fn diff_columns(
    table: &str,
    old: &RecordBatch,
    new: &RecordBatch,
    found: &mut Vec<Difference>,
) -> Result<()> {
    let only = |side, column: &str| Difference::Column {
        side,
        table: table.to_string(),
        column: column.to_string(),
    };
    let (old_rows, new_rows) = (old.num_rows(), new.num_rows());
    if old_rows != new_rows {
        found.push(Difference::Rows {
            table: table.to_string(),
            old: old_rows,
            new: new_rows,
        });
    }
    let (old_schema, new_schema) = (old.schema(), new.schema());
    for (field, values) in old_schema.fields().iter().zip(old.columns()) {
        let Some((index, new_field)) = new_schema.column_with_name(field.name()) else {
            found.push(only(Side::Old, field.name()));
            continue;
        };
        let type_of = |data_type: &DataType, is_nullable| match is_nullable {
            true => format!("{data_type}, nullable"),
            false => data_type.to_string(),
        };
        let old_type = type_of(field.data_type(), field.is_nullable());
        let new_type = type_of(new_field.data_type(), new_field.is_nullable());
        if old_type != new_type {
            found.push(Difference::Type {
                table: table.to_string(),
                column: field.name().clone(),
                old: old_type,
                new: new_type,
            });
        }
        if old_rows == new_rows && field.data_type() == new_field.data_type() {
            let differ = diff_values(table, field.name(), values, new.column(index))?;
            found.extend(differ);
        }
    }
    for field in new_schema.fields() {
        if old_schema.column_with_name(field.name()).is_none() {
            found.push(only(Side::New, field.name()));
        }
    }
    Ok(())
}

fn diff_values(
    table: &str,
    column: &str,
    old: &dyn Array,
    new: &dyn Array,
) -> Result<Option<Difference>> {
    if old == new {
        return Ok(None);
    }
    let differ = |row: &usize| old.slice(*row, 1).as_ref() != new.slice(*row, 1).as_ref();
    let mut rows = (0..old.len()).filter(differ);
    let Some(first) = rows.next() else {
        return Ok(None);
    };
    let options = FormatOptions::new().with_null("null");
    let show = |values: &dyn Array| -> Result<String> {
        let text = ArrayFormatter::try_new(values, &options)?
            .value(first)
            .to_string();
        // Without quotes a null and an empty text look alike.
        let is_text = values.data_type() == &DataType::Utf8 && !values.is_null(first);
        Ok(if is_text { format!("{text:?}") } else { text })
    };
    Ok(Some(Difference::Values {
        table: table.to_string(),
        column: column.to_string(),
        rows: 1 + rows.count(),
        first,
        old: show(old)?,
        new: show(new)?,
    }))
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Old => "old",
            Self::New => "new",
        })
    }
}

impl fmt::Display for Difference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fails { side, error } => {
                write!(f, "Only the {side} config fails on this document: {error}")
            }
            Self::Table { side, table } => write!(f, "Only the {side} config has table '{table}'"),
            Self::Column {
                side,
                table,
                column,
            } => write!(
                f,
                "Only the {side} config has column '{column}' in table '{table}'"
            ),
            Self::Rows { table, old, new } => {
                write!(f, "Table '{table}' had {old} row(s), and now has {new}")
            }
            Self::Type {
                table,
                column,
                old,
                new,
            } => write!(
                f,
                "Column '{column}' in table '{table}' was {old}, and is now {new}"
            ),
            Self::Values {
                table,
                column,
                rows,
                first,
                old,
                new,
            } => write!(
                f,
                "Column '{column}' in table '{table}' differs in {rows} row(s), the first at \
                 index {first}: it was {old}, and is now {new}"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use rstest::rstest;

    fn parser(fields: &str) -> Parser {
        let yaml =
            format!("tables:\n  - {{name: t, xml_path: /r, levels: [], fields: [{fields}]}}\n");
        Parser::new(&Config::from_yaml_str(&yaml).unwrap()).unwrap()
    }

    const V: &str = "{name: v, xml_path: /r/a/v, data_type: Utf8, nullable: true}";
    const XML: &str = "<r><a><v>1</v><w>1</w></a><a><w/></a><a><v>x</v><w>x</w></a></r>";

    #[rstest]
    #[case(V, "")]
    #[case(
        "{name: v, xml_path: /r/a/w, data_type: Utf8, nullable: true}",
        "Column 'v' in table 't' differs in 1 row(s), the first at index 1: it was null, and is \
         now \"\""
    )]
    #[case(
        "{name: v, xml_path: /r/a/v, data_type: Utf8}",
        "Column 'v' in table 't' was Utf8, nullable, and is now Utf8\n\
         Column 'v' in table 't' differs in 1 row(s), the first at index 1: it was null, and is \
         now \"\""
    )]
    #[case(
        "{name: w, xml_path: /r/a/v, data_type: Utf8}",
        "Only the old config has column 'v' in table 't'\n\
         Only the new config has column 'w' in table 't'"
    )]
    #[case(
        "{name: v, xml_path: /r/a/v/x, data_type: Utf8, nullable: true}, \
         {name: w, xml_path: /r/b, data_type: Utf8}",
        "Only the new config has column 'w' in table 't'\n\
         Column 'v' in table 't' differs in 2 row(s), the first at index 0: it was \"1\", and is \
         now null"
    )]
    #[case(
        "{name: v, xml_path: /r/b/v, data_type: Utf8, nullable: true}",
        "Table 't' had 3 row(s), and now has 0"
    )]
    #[case("", "Only the old config has table 't'")]
    #[case(
        "{name: v, xml_path: /r/a/v, data_type: Int8, nullable: true}",
        "Only the new config fails on this document: Failed to parse value 'x'"
    )]
    fn differences_are_found(#[case] fields: &str, #[case] expected: &str) {
        let found = diff(&parser(V), &parser(fields), XML.as_bytes()).unwrap();
        let mut found: Vec<String> = found.iter().map(ToString::to_string).collect();
        let mut expected: Vec<&str> = expected.lines().collect();
        found.sort();
        expected.sort_unstable();
        assert_eq!(found.len(), expected.len(), "{found:#?}");
        for (found, expected) in found.iter().zip(expected) {
            assert!(found.starts_with(expected), "{found}");
        }
    }
}
