//! Converts a version 1 config to version 2.
//!
//! The new config gives the same tables, with two kinds of exceptions, both
//! listed in [`Migration::notes`]: rules of version 1 that lost or misplaced
//! data and that version 2 does not have, and columns that never held anything
//! and that version 2 refuses.
//!
//! Version 1 has no row elements, only a table's element and what is configured
//! in it: closing any such child ends a row. Those children are listed here, and
//! that is what `rows` becomes.

use std::fmt::{self, Write};

use yaml_serde::Value;

use crate::config::{Config, DType, FieldConfig, Metadata, TableConfig, path_segments};
use crate::mapping::{Scalar, is_name};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Migration {
    /// The version 2 file.
    pub yaml: String,
    pub notes: Vec<Note>,
}

/// What is different under version 2, and why. Displays as a full sentence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Note {
    /// Only the first row in the table's element had the value.
    FirstRowOnly {
        table: String,
        column: String,
        element: String,
    },
    /// Another table took the values of this column.
    TakenByTable {
        table: String,
        column: String,
        by: String,
    },
    /// Nothing ended a row of this table, so it had none.
    HadNoRows { table: String, element: String },
    /// Left out: its path can match nothing.
    NeverMatches {
        table: String,
        /// `None` if it is the path of the table.
        column: Option<String>,
        path: String,
    },
    /// Left out: it reads the text between the rows.
    TextAroundRows {
        table: String,
        column: String,
        element: String,
    },
    /// Left out: there is no table to count the rows of.
    ExtraLevel { table: String, column: String },
    /// Two columns had the same name.
    Renamed {
        table: String,
        column: String,
        to: String,
    },
    /// Broken documents were let through.
    ChecksOff { option: &'static str },
    /// The user's own data is not YAML that can be written again.
    MetadataLost,
}

/// With this comment at the top, editors that use the YAML language server, such
/// as VS Code with the YAML extension, complete keys and mark mistakes.
const SCHEMA_LINE: &str = "# yaml-language-server: $schema=\
    https://raw.githubusercontent.com/mluttikh/xml2arrow/main/schema/config-v2-preview.json";

/// `config` has to be valid. The error is for a config of which nothing can be
/// written: it says what is wrong with each table.
pub(crate) fn migrate(config: &Config) -> Result<Migration, Vec<Note>> {
    let options = &config.parser_options;
    let mut migrator = Migrator {
        config,
        paths: all_paths(config),
        notes: Vec::new(),
    };
    for (option, is_on) in [
        ("validate_closing_tags", options.validate_closing_tags),
        ("validate_attributes", options.validate_attributes),
    ] {
        if !is_on {
            migrator.notes.push(Note::ChecksOff { option });
        }
    }
    let tables: String = config
        .tables
        .iter()
        .filter_map(|table| migrator.table(table))
        .collect();
    if tables.is_empty() {
        return Err(migrator.notes);
    }

    let mut yaml = format!("{SCHEMA_LINE}\nversion: 2-preview\n");
    match &config.metadata {
        Some(Metadata(Some(value))) => yaml.push_str(&metadata(value)),
        Some(Metadata(None)) => migrator.notes.push(Note::MetadataLost),
        None => {}
    }
    yaml.push_str(&migrator.options());
    yaml.push_str(match options.trim_text {
        true => "defaults: {text: own}\n",
        false => "defaults: {text: own, whitespace: keep}\n",
    });
    yaml.push_str("tables:\n");
    yaml.push_str(&tables);
    Ok(Migration {
        yaml,
        notes: migrator.notes,
    })
}

type Steps<'c> = Vec<&'c str>;

struct Migrator<'c> {
    config: &'c Config,
    /// Of everything configured. Each makes its elements count as children.
    paths: Vec<Steps<'c>>,
    notes: Vec<Note>,
}

fn steps(path: &str) -> Steps<'_> {
    path_segments(path).collect()
}

fn all_paths(config: &Config) -> Vec<Steps<'_>> {
    let mut paths = Vec::new();
    for table in &config.tables {
        paths.extend(table.fields.iter().map(|field| steps(field.path())));
        paths.push(steps(table.scope()));
    }
    let stops = &config.parser_options.stop_at_paths;
    paths.extend(stops.iter().map(|path| steps(path)));
    paths
}

/// Where a value of version 1 lies, seen from the rows.
enum Lies {
    /// In rows of this kind, which is an index into the table's `rows`.
    InRow(usize),
    /// An attribute of the table's own element.
    OnTable,
    /// The text of the table's own element.
    AroundRows,
}

impl<'c> Migrator<'c> {
    /// The table as version 2 writes it, if it can have rows at all.
    fn table(&mut self, table: &'c TableConfig) -> Option<String> {
        let scope = steps(table.scope());
        let never = |column| Note::NeverMatches {
            table: table.name.clone(),
            column,
            path: table.scope().to_string(),
        };
        if !scope.iter().all(|step| self.can_match(step)) {
            self.notes.push(never(None));
            return None;
        }

        if scope.is_empty() && table.fields.is_empty() {
            // Nothing refers to it: the whole document is never a level.
            return None;
        }

        let mut rows: Vec<Steps> = Vec::new();
        for path in &self.paths {
            if path.len() > scope.len() && path.starts_with(&scope) {
                let row = path[..=scope.len()].to_vec();
                if self.can_match(row[scope.len()]) && !rows.contains(&row) {
                    rows.push(row);
                }
            }
        }
        // Without them there never was a row. The table's own element is then
        // what was meant, as far as anyone can tell.
        let has_rows = !rows.is_empty();
        if !has_rows {
            let Some(element) = scope.last().filter(|_| !table.fields.is_empty()) else {
                // The document itself, with paths that match nothing, or a table
                // that counts nothing and was never in the output.
                return None;
            };
            self.notes.push(Note::HadNoRows {
                table: table.name.clone(),
                element: element.to_string(),
            });
            rows.push(scope.clone());
        }

        let mut names: Vec<String> = Vec::new();
        let mut columns = String::new();
        // A table without fields is only there to be counted, and its levels were
        // never seen.
        let levels = match table.fields.is_empty() {
            true => &[][..],
            false => &table.levels[..],
        };
        for (index, level) in levels.iter().enumerate() {
            let name = format!("<{level}>");
            // Without rows of its own, the table did not count itself either.
            let counted = self.counted(&scope, has_rows);
            let Some(of) = counted.get(index) else {
                self.notes.push(Note::ExtraLevel {
                    table: table.name.clone(),
                    column: name,
                });
                continue;
            };
            let name = self.unused(table, name, &mut names);
            let (name, of) = (scalar(&name), scalar(of));
            writeln!(columns, "      {name}: {{position: {of}}}").expect("a string takes text");
        }
        for field in &table.fields {
            if let Some(block) = self.column(table, field, &scope, &rows) {
                let name = self.unused(table, field.name.clone(), &mut names);
                writeln!(columns, "      {}: {{{block}}}", scalar(&name))
                    .expect("a string takes text");
            }
        }
        if columns.is_empty() && !table.fields.is_empty() && !has_rows {
            return None;
        }

        let rows: Vec<String> = rows.iter().map(|row| scalar(&absolute(row))).collect();
        let rows = match &rows[..] {
            [row] => row.clone(),
            rows => format!("[{}]", rows.join(", ")),
        };
        let columns = match columns.is_empty() {
            true => " {}\n".to_string(),
            false => format!("\n{columns}"),
        };
        let name = scalar(&table.name);
        Some(format!(
            "  {name}:\n    rows: {rows}\n    columns:{columns}"
        ))
    }

    fn column(
        &mut self,
        table: &TableConfig,
        field: &FieldConfig,
        scope: &[&str],
        rows: &[Steps],
    ) -> Option<String> {
        let path = steps(field.path());
        let (attribute, elements) = match path.split_last() {
            Some((last, before)) if last.starts_with('@') => (Some(*last), before),
            _ => (None, &path[..]),
        };
        let names = attribute.map(|name| &name[1..]);
        if !elements
            .iter()
            .copied()
            .chain(names)
            .all(|name| self.can_match(name))
        {
            self.notes.push(Note::NeverMatches {
                table: table.name.clone(),
                column: Some(field.name.clone()),
                path: field.path().to_string(),
            });
            return None;
        }

        let row = rows.iter().position(|row| elements.starts_with(row));
        let lies = match (row, attribute) {
            (Some(row), _) => Lies::InRow(row),
            (None, Some(_)) if !scope.is_empty() => Lies::OnTable,
            (None, _) => Lies::AroundRows,
        };
        let path = match lies {
            // From the top, a path is for one kind of row.
            Lies::InRow(_) if rows.len() > 1 => absolute(&path),
            Lies::InRow(row) => match &path[rows[row].len()..] {
                [] => ".".to_string(),
                below => below.join("/"),
            },
            Lies::OnTable => {
                self.notes.push(Note::FirstRowOnly {
                    table: table.name.clone(),
                    column: field.name.clone(),
                    element: scope[scope.len() - 1].to_string(),
                });
                format!("../{}", path[scope.len()])
            }
            Lies::AroundRows => {
                self.notes.push(Note::TextAroundRows {
                    table: table.name.clone(),
                    column: field.name.clone(),
                    element: scope.last().map_or("/", |name| name).to_string(),
                });
                return None;
            }
        };
        if let Some(by) = self.taken_by(scope, elements) {
            self.notes.push(Note::TakenByTable {
                table: table.name.clone(),
                column: field.name.clone(),
                by,
            });
        }

        let mut block = format!("path: {}", scalar(&path));
        let is_text = field.data_type == DType::Utf8;
        if !is_text {
            write!(block, ", type: {}", Scalar::Plain(field.data_type)).expect("a string takes it");
        }
        // Version 1 trims elements only.
        if is_text && attribute.is_some() && self.config.parser_options.trim_text {
            block.push_str(", whitespace: keep");
        }
        for (key, number) in [("scale", field.scale), ("offset", field.offset)] {
            if let Some(number) = number {
                write!(block, ", {key}: {}", float(number)).expect("a string takes it");
            }
        }
        match (field.nullable, is_text) {
            (true, _) => block.push_str(", nullable: true"),
            (false, true) => block.push_str(", default: \"\""),
            (false, false) => {}
        }
        Some(block)
    }

    /// The tables whose rows version 1 counts at `scope`, outermost first.
    fn counted(&self, scope: &[&str], with_itself: bool) -> Vec<&'c str> {
        let mut around: Vec<(usize, &str)> = self
            .config
            .tables
            .iter()
            .map(|table| (steps(table.scope()), table.name.as_str()))
            .filter(|(other, _)| !other.is_empty() && scope.starts_with(other))
            .filter(|(other, _)| with_itself || other.len() < scope.len())
            .map(|(other, name)| (other.len(), name))
            .collect();
        around.sort_unstable();
        around.into_iter().map(|(_, name)| name).collect()
    }

    /// The table inside the one at `scope` that gets what is found at `path`.
    fn taken_by(&self, scope: &[&str], path: &[&str]) -> Option<String> {
        let tables = self.config.tables.iter();
        let inside = tables
            .map(|table| (steps(table.scope()), table))
            .filter(|(other, _)| other.len() > scope.len() && path.starts_with(other));
        let innermost = inside.max_by_key(|(other, _)| other.len());
        innermost.map(|(_, table)| table.name.clone())
    }

    /// Whether an element or attribute can have this name. Anything else is
    /// allowed in version 1, and matches nothing.
    fn can_match(&self, name: &str) -> bool {
        match name.split_once(':') {
            // The prefix is gone when names are compared.
            Some(_) if self.config.parser_options.strip_namespaces => false,
            Some((prefix, local)) => is_name(prefix) && is_name(local),
            None => is_name(name),
        }
    }

    fn unused(&mut self, table: &TableConfig, name: String, names: &mut Vec<String>) -> String {
        let is_taken = |name: &String| names.contains(name);
        let mut free = name.clone();
        let mut number = 2;
        while is_taken(&free) || free != name && table.fields.iter().any(|f| f.name == free) {
            free = format!("{name}_{number}");
            number += 1;
        }
        if free != name {
            self.notes.push(Note::Renamed {
                table: table.name.clone(),
                column: name,
                to: free.clone(),
            });
        }
        names.push(free.clone());
        free
    }

    fn options(&self) -> String {
        let options = &self.config.parser_options;
        let mut lines = Vec::new();
        if !options.strip_namespaces {
            lines.push("names: literal".to_string());
        }
        // An attribute has no end tag, so stopping there did nothing.
        let stops: Vec<String> = options
            .stop_at_paths
            .iter()
            .map(|path| steps(path))
            .filter(|path| !path.is_empty() && path.iter().all(|step| self.can_match(step)))
            .map(|path| scalar(&absolute(&path)))
            .collect();
        if !stops.is_empty() {
            lines.push(format!("stop_after: [{}]", stops.join(", ")));
        }
        if options.error_on_unmatched_fields {
            lines.push("unmatched: error".to_string());
        }
        if options.allow_truncated_input {
            lines.push("truncated: accept".to_string());
        }
        if let Some(limit) = options.max_value_bytes {
            lines.push(format!("max_value_bytes: {limit}"));
        }
        match lines.is_empty() {
            true => String::new(),
            false => format!("options:\n  {}\n", lines.join("\n  ")),
        }
    }
}

fn absolute(steps: &[&str]) -> String {
    format!("/{}", steps.join("/"))
}

/// A text as YAML, in quotes unless it is certain to be read as itself without.
fn scalar(text: &str) -> String {
    // What some YAML reader takes for something other than a text.
    const WORDS: [&str; 9] = ["null", "true", "false", "yes", "no", "on", "off", "y", "n"];
    let is_plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '/' | '-' | '.');
    let starts_well = text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_' || c == '/');
    let is_word = WORDS.iter().any(|word| word.eq_ignore_ascii_case(text));
    // `.` and paths upwards have no other meaning either.
    let is_path = text == "." || text.starts_with("../") && !text.contains('@');
    if text.chars().all(is_plain) && (starts_well && !is_word || is_path) {
        return text.to_string();
    }
    let mut quoted = "\"".to_string();
    for c in text.chars() {
        match c {
            '"' | '\\' => quoted.extend(['\\', c]),
            // Everything that YAML does not allow, or would fold.
            c if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{feff}') => {
                write!(quoted, "\\u{:04X}", u32::from(c)).expect("a string takes text");
            }
            c => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

/// A number that every YAML reader takes for one. Those of YAML 1.1, such as
/// PyYAML, take `1e-9` and `1.0e9` for texts: they want a dot, and a sign in the
/// exponent.
fn float(number: f64) -> String {
    if number.is_nan() {
        return ".nan".to_string();
    }
    if number.is_infinite() {
        return if number > 0.0 { ".inf" } else { "-.inf" }.to_string();
    }
    let text = format!("{number:?}");
    let Some((digits, exponent)) = text.split_once('e') else {
        return text;
    };
    let dot = if digits.contains('.') { "" } else { ".0" };
    let sign = if exponent.starts_with('-') { "" } else { "+" };
    format!("{digits}{dot}e{sign}{exponent}")
}

/// The user's own data. A map has a line for each key, as most of them are short.
fn metadata(value: &Value) -> String {
    match value {
        Value::Mapping(map) if !map.is_empty() => map
            .iter()
            .fold("metadata:\n".to_string(), |lines, (key, value)| {
                format!("{lines}  {}: {}\n", flow(key), flow(value))
            }),
        value => format!("metadata: {}\n", flow(value)),
    }
}

/// Any YAML on one line.
fn flow(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => match number.as_f64() {
            Some(value) if number.is_f64() => float(value),
            _ => number.to_string(),
        },
        Value::String(text) => scalar(text),
        Value::Sequence(items) => {
            let items: Vec<String> = items.iter().map(flow).collect();
            format!("[{}]", items.join(", "))
        }
        Value::Mapping(map) => {
            let entry = |(key, value)| format!("{}: {}", flow(key), flow(value));
            let entries: Vec<String> = map.iter().map(entry).collect();
            format!("{{{}}}", entries.join(", "))
        }
        Value::Tagged(tagged) => format!("{} {}", tagged.tag, flow(&tagged.value)),
    }
}

impl fmt::Display for Note {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FirstRowOnly {
                table,
                column,
                element,
            } => write!(
                f,
                "Column '{column}' in table '{table}' had a value only in the first row in each \
                 <{element}>. Now every row has it"
            ),
            Self::TakenByTable { table, column, by } => write!(
                f,
                "Column '{column}' in table '{table}' never had a value, because table '{by}' \
                 took it. Now it has one, and a second one in the same row is an error; remove \
                 the column if it is not needed"
            ),
            Self::HadNoRows { table, element } => write!(
                f,
                "Table '{table}' never had a row, because nothing inside <{element}> is \
                 configured. Now each <{element}> is a row"
            ),
            Self::NeverMatches {
                table,
                column: None,
                path,
            } => write!(
                f,
                "Table '{table}' is left out: nothing in a document can match '{path}', so it \
                 never had a row"
            ),
            Self::NeverMatches {
                table,
                column: Some(column),
                path,
            } => write!(
                f,
                "Column '{column}' in table '{table}' is left out: nothing in a document can \
                 match '{path}', so it never had a value"
            ),
            Self::TextAroundRows {
                table,
                column,
                element,
            } => write!(
                f,
                "Column '{column}' in table '{table}' is left out: it reads the text of \
                 <{element}> that stands between the rows, which version 2 cannot do"
            ),
            Self::ExtraLevel { table, column } => write!(
                f,
                "Column '{column}' in table '{table}' is left out: there is no table for this \
                 level, and every document with a row in '{table}' failed because of it"
            ),
            Self::Renamed { table, column, to } => write!(
                f,
                "Table '{table}' had several columns called '{column}'. One is now '{to}'"
            ),
            Self::ChecksOff { option } => write!(
                f,
                "'{option}: false' has no counterpart. Broken documents that it let through now \
                 fail"
            ),
            Self::MetadataLost => f.write_str(
                "The 'metadata' of the config is left out, because it is not valid YAML; a key may \
                 be in there twice. Copy it by hand",
            ),
        }
    }
}

#[cfg(test)]
#[path = "../tests/common/random_case.rs"]
mod random_case;

#[cfg(test)]
mod tests {
    use super::random_case::{CASES, Case};
    use super::*;
    use crate::diff::diff;
    use crate::errors::ParseKind;
    use crate::mapping::Mapping;
    use crate::mapping::schema::assert_agrees;
    use crate::{Error, Parser};
    use rstest::rstest;

    fn config(yaml: &str) -> Config {
        Config::from_yaml_str(yaml).unwrap()
    }

    fn new_parser(yaml: &str) -> Parser {
        assert_agrees(yaml);
        let mapping = Mapping::from_yaml(yaml).unwrap_or_else(|e| panic!("{e:?}\n{yaml}"));
        Parser::from_mapping(&mapping).unwrap_or_else(|e| panic!("{e}\n{yaml}"))
    }

    /// Takes everything out of the config that a note is about, without changing
    /// the rows of any table. What is left has to give the same output.
    fn without_noted(config: &Config, notes: &[Note]) -> Config {
        let mut config = config.clone();
        for note in notes {
            let mut drop = |table: &str, column: &str| {
                let table = config.tables.iter_mut().find(|t| t.name == table).unwrap();
                if let Some(at) = table.fields.iter().position(|f| f.name == column) {
                    // The path still has to count as configured. A stop at an
                    // attribute does that, and nothing else.
                    let path = table.fields.remove(at).path().to_string();
                    let path = if path.contains('@') {
                        path
                    } else {
                        path + "/@gone"
                    };
                    config.parser_options.stop_at_paths.push(path);
                }
            };
            match note {
                Note::FirstRowOnly { table, column, .. }
                | Note::TakenByTable { table, column, .. }
                | Note::TextAroundRows { table, column, .. }
                | Note::NeverMatches {
                    table,
                    column: Some(column),
                    ..
                } => drop(table, column),
                Note::HadNoRows { table, .. } | Note::NeverMatches { table, .. } => {
                    let mut tables = config.tables.iter_mut();
                    tables.find(|t| t.name == *table).unwrap().fields.clear();
                }
                Note::ExtraLevel { table, .. } => {
                    let mut tables = config.tables.iter_mut();
                    tables.find(|t| t.name == *table).unwrap().levels.pop();
                }
                Note::Renamed { .. } | Note::MetadataLost => panic!("not in these configs"),
                Note::ChecksOff { .. } => {
                    config.parser_options.validate_attributes = true;
                    config.parser_options.validate_closing_tags = true;
                }
            }
        }
        config
    }

    /// Version 2 never minds whitespace around a number: it does not count towards
    /// `max_value_bytes`, and a blank number is a missing one. Such a document can
    /// fail with version 1 only. The other way around is never right.
    fn is_about_whitespace(error: &Error, config: &Config) -> bool {
        let is_text = |name: &str, path: &str| {
            let mut fields = config.tables.iter().flat_map(|table| &table.fields);
            fields.any(|f| f.name == name && f.path() == path && f.data_type == DType::Utf8)
        };
        match error {
            Error::ParseError {
                kind,
                value,
                field,
                path,
                ..
            } => match kind {
                ParseKind::InvalidNumber { .. } => value.trim() != value || value.is_empty(),
                // The first of the two.
                ParseKind::DuplicateValue => value.trim().is_empty() && !is_text(field, path),
                _ => false,
            },
            Error::ValueTooLarge { field, path, .. } => !is_text(field, path),
            _ => false,
        }
    }

    /// Version 1 is the judge here, on every config and document of
    /// `tests/random_corpus.rs`.
    #[test]
    fn converted_random_configs_give_the_same_output() {
        let (mut same, mut failed, mut rows, mut nothing_left) = (0, 0, 0, 0);
        let mut accepted = 0;
        let mut noted = std::collections::BTreeMap::new();
        for number in 0..CASES {
            let case = Case::generate(number);
            // Some of them are invalid on purpose.
            let Ok(config) = Config::from_yaml_str(&case.config) else {
                continue;
            };
            let Ok(all) = migrate(&config) else {
                nothing_left += 1;
                continue;
            };
            // It has to load, whatever the notes say.
            new_parser(&all.yaml);
            for note in &all.notes {
                let kind = format!("{note:?}");
                let kind = kind.split(' ').next().unwrap().to_string();
                *noted.entry(kind).or_insert(0) += 1;
            }

            let config = without_noted(&config, &all.notes);
            let Ok(converted) = migrate(&config) else {
                nothing_left += 1;
                continue;
            };
            assert_eq!(converted.notes, [], "case {number}\n{}", case.config);
            let old = Parser::new(&config).unwrap();
            let new = new_parser(&converted.yaml);
            for xml in &case.documents {
                let result = old.parse_slice(xml.as_bytes());
                let context = format!("case {number}\n{}\n{}\n{xml}", case.config, converted.yaml);
                match &result {
                    Ok(tables) => {
                        same += 1;
                        rows += tables.values().map(|t| t.num_rows()).sum::<usize>();
                    }
                    Err(error) => {
                        failed += 1;
                        let is_read = new.parse_slice(xml.as_bytes()).is_ok();
                        if is_about_whitespace(error, &config) {
                            accepted += usize::from(is_read);
                        } else {
                            assert!(!is_read, "{error}\n{context}");
                        }
                        continue;
                    }
                }
                let found = diff(&old, &new, xml.as_bytes()).unwrap();
                assert_eq!(found, [], "{context}");
            }
        }
        println!("{same} {failed} {rows} {nothing_left} {accepted} {noted:?}");
        assert!(same > 7_000 && failed > 700 && rows > 15_000);
        for kind in [
            "FirstRowOnly",
            "TakenByTable",
            "HadNoRows",
            "TextAroundRows",
            "ExtraLevel",
        ] {
            assert!(noted.contains_key(kind), "{noted:?}");
        }
    }

    #[test]
    fn converted_corpus_configs_give_the_same_output() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus");
        let mut count = 0;
        for case in std::fs::read_dir(root).unwrap() {
            let case = case.unwrap().path();
            let Ok(yaml) = std::fs::read_to_string(case.join("config.yaml")) else {
                continue;
            };
            let xml = std::fs::read(case.join("input.xml")).unwrap();
            let config = config(&yaml);
            let notes = match migrate(&config) {
                Ok(migration) => migration.notes,
                Err(notes) => notes,
            };
            let config = without_noted(&config, &notes);
            if let Ok(converted) = migrate(&config) {
                assert_eq!(converted.notes, []);
                let (old, new) = (Parser::new(&config).unwrap(), new_parser(&converted.yaml));
                if old.parse_slice(&xml).is_ok() {
                    assert_eq!(diff(&old, &new, &xml).unwrap(), [], "{}", case.display());
                } else {
                    assert!(new.parse_slice(&xml).is_err(), "{}", case.display());
                }
                count += 1;
            }
        }
        assert!(count > 25, "{count}");
    }

    #[test]
    fn the_result_is_easy_to_read() {
        let config = config(
            r#"
parser_options:
  stop_at_paths: [/report/end, /report/@id]
tables:
  - {name: stations, xml_path: /report/stations, levels: [], fields: []}
  - name: measurements
    xml_path: /report/stations/station/measurements
    levels: [station, measurement]
    fields:
      - {name: name, xml_path: /report/stations/station/measurements/measurement/name, data_type: Utf8}
      - {name: id, xml_path: /report/stations/station/measurements/measurement/@id, data_type: Utf8, nullable: true}
      - {name: value, xml_path: /report/stations/station/measurements/measurement/value, data_type: Float64, scale: 2}
  - name: header
    xml_path: /report/header
    levels: []
    fields:
      - {name: title, xml_path: /report/header/title, data_type: Utf8}
      - {name: year, xml_path: /report/header/date/@year, data_type: Int16, nullable: true}
"#,
        );
        let expected = r#"version: 2-preview
options:
  stop_after: [/report/end]
defaults: {text: own, whitespace: keep}
tables:
  stations:
    rows: /report/stations/station
    columns: {}
  measurements:
    rows: /report/stations/station/measurements/measurement
    columns:
      "<station>": {position: stations}
      "<measurement>": {position: measurements}
      name: {path: name, default: ""}
      id: {path: "@id", nullable: true}
      value: {path: value, type: float64, scale: 2.0}
  header:
    rows: [/report/header/title, /report/header/date]
    columns:
      title: {path: /report/header/title, default: ""}
      year: {path: "/report/header/date/@year", type: int16, nullable: true}
"#;
        let migration = migrate(&config).unwrap();
        assert_eq!(migration.yaml, format!("{SCHEMA_LINE}\n{expected}"));
        assert_eq!(migration.notes, []);
        new_parser(expected);
    }

    #[test]
    fn options_are_converted() {
        let config = config(
            "parser_options: {trim_text: true, strip_namespaces: false, max_value_bytes: 10, \
             error_on_unmatched_fields: true, allow_truncated_input: true, \
             validate_attributes: false}\n\
             tables: [{name: t, xml_path: /r, levels: [], fields: [\
             {name: a, xml_path: '/r/n:a', data_type: Utf8, nullable: true}, \
             {name: b, xml_path: '/r/n:a/@b', data_type: Utf8, nullable: true}]}]",
        );
        let migration = migrate(&config).unwrap();
        let expected = "version: 2-preview
options:
  names: literal
  unmatched: error
  truncated: accept
  max_value_bytes: 10
defaults: {text: own}
tables:
  t:
    rows: \"/r/n:a\"
    columns:
      a: {path: ., nullable: true}
      b: {path: \"@b\", whitespace: keep, nullable: true}
";
        assert_eq!(migration.yaml, format!("{SCHEMA_LINE}\n{expected}"));
        let option = "validate_attributes";
        assert_eq!(migration.notes, [Note::ChecksOff { option }]);
        new_parser(expected);
    }

    /// `(tables in version 1, the start of each note, the document, table t)`
    #[rstest]
    #[case(
        "{name: t, xml_path: /r/g, levels: [], fields: [\
         {name: id, xml_path: /r/g/@id, data_type: Utf8}, \
         {name: v, xml_path: /r/g/a, data_type: Utf8}]}",
        &["Column 'id' in table 't' had a value only in the first row in each <g>."],
        "<r><g id='1'><a>x</a><a>y</a></g></r>",
        "1|x;1|y"
    )]
    #[case(
        "{name: t, xml_path: /r, levels: [], fields: [\
         {name: v, xml_path: /r/a/b/c, data_type: Utf8}]}, \
         {name: u, xml_path: /r/a/b, levels: [], fields: []}",
        &["Column 'v' in table 't' never had a value, because table 'u' took it."],
        "<r><a><b><c>x</c></b></a></r>",
        "x"
    )]
    #[case(
        "{name: t, xml_path: /r/a, levels: [r, a], fields: [\
         {name: id, xml_path: /r/a/@id, data_type: Utf8}]}, \
         {name: u, xml_path: /r, levels: [], fields: []}",
        &[
            "Table 't' never had a row, because nothing inside <a> is configured.",
            "Column '<a>' in table 't' is left out: there is no table for this level",
        ],
        "<r><a id='1'/><a id='2'/></r>",
        "0|1;1|2"
    )]
    #[case(
        "{name: t, xml_path: /r, levels: [r, x], fields: [\
         {name: v, xml_path: /r/a, data_type: Utf8}, \
         {name: w, xml_path: /r/a/../b, data_type: Utf8}, \
         {name: x, xml_path: '/r/a/n:b', data_type: Utf8}, \
         {name: y, xml_path: /r, data_type: Utf8}]}, \
         {name: u, xml_path: /r/@id, levels: [], fields: []}",
        &[
            "Column '<x>' in table 't' is left out",
            "Column 'w' in table 't' is left out: nothing in a document can match '/r/a/../b'",
            "Column 'x' in table 't' is left out: nothing in a document can match '/r/a/n:b'",
            "Column 'y' in table 't' is left out: it reads the text of <r> that stands between",
            "Table 'u' is left out: nothing in a document can match '/r/@id'",
        ],
        "<r>q<a>1</a></r>",
        "0|1"
    )]
    #[case(
        "{name: t, xml_path: /r, levels: [r], fields: [\
         {name: <r>, xml_path: /r/a, data_type: Utf8}, \
         {name: <r>_2, xml_path: /r/a/@b, data_type: Utf8}]}",
        &["Table 't' had several columns called '<r>'. One is now '<r>_3'"],
        "<r><a b='2'>1</a></r>",
        "0|1|2"
    )]
    fn differences_are_noted(
        #[case] tables: &str,
        #[case] notes: &[&str],
        #[case] xml: &str,
        #[case] expected: &str,
    ) {
        let migration = migrate(&config(&format!("tables: [{tables}]"))).unwrap();
        let found: Vec<String> = migration.notes.iter().map(ToString::to_string).collect();
        assert_eq!(found.len(), notes.len(), "{found:#?}");
        for (found, expected) in found.iter().zip(notes) {
            assert!(found.starts_with(expected), "{found}");
        }
        let parser = new_parser(&migration.yaml);
        let tables = parser.parse_slice(xml.as_bytes()).unwrap();
        assert_eq!(crate::lower_v2::tests::show(&tables["t"]), expected);
    }

    #[test]
    fn a_config_that_reads_nothing_is_not_converted() {
        let config = config(
            "tables: [{name: t, xml_path: /r/@x, levels: [], fields: []}, \
             {name: u, xml_path: /, levels: [], fields: []}]",
        );
        let notes = migrate(&config).unwrap_err();
        assert!(
            matches!(&notes[..], [Note::NeverMatches { .. }]),
            "{notes:?}"
        );
    }

    const TABLE: &str = "tables: [{name: t, xml_path: /r, levels: [], fields: \
        [{name: v, xml_path: /r/a, data_type: Float64}]}]";

    #[test]
    fn metadata_is_taken_along() {
        let old = "metadata:
  owner: team a
  versions: [v1.0, '1.10', 2, 1.0e-09]
  # Not kept.
  contact: {name: 'yes', since: 2024-01-31, active: yes, left: ~}
  description: |
    Two lines:
    - with \"signs\" # in them
  12: {}
  [a, b]: !unit nm
";
        let expected = "metadata:
  owner: \"team a\"
  versions: [v1.0, \"1.10\", 2, 1.0e-9]
  contact: {name: \"yes\", since: \"2024-01-31\", active: \"yes\", left: null}
  description: \"Two lines:\\u000A- with \\\"signs\\\" # in them\\u000A\"
  12: {}
  [a, b]: !unit nm
";
        let migration = migrate(&config(&format!("{old}{TABLE}"))).unwrap();
        assert_eq!(migration.notes, []);
        let (_, after) = migration.yaml.split_once("version: 2-preview\n").unwrap();
        assert!(after.starts_with(expected), "{after}");
        new_parser(&migration.yaml);

        let read = |yaml: &str| yaml_serde::from_str::<Value>(yaml).unwrap()["metadata"].clone();
        assert_eq!(read(&migration.yaml), read(old));
    }

    #[rstest]
    #[case("metadata: just a text", "metadata: \"just a text\"\n", 0)]
    #[case("metadata: {}", "metadata: {}\n", 0)]
    #[case("metadata: [{a: [1]}]", "metadata: [{a: [1]}]\n", 0)]
    #[case("metadata: {a: 1, a: 2}", "", 1)]
    fn metadata_of_any_shape(#[case] old: &str, #[case] new: &str, #[case] notes: usize) {
        let migration = migrate(&config(&format!("{old}\n{TABLE}"))).unwrap();
        assert_eq!(migration.notes, vec![Note::MetadataLost; notes]);
        let start = format!("{SCHEMA_LINE}\nversion: 2-preview\n{new}defaults:");
        assert!(migration.yaml.starts_with(&start), "{}", migration.yaml);
        new_parser(&migration.yaml);
    }

    #[rstest]
    #[case(1e-9, "1.0e-9")]
    #[case(1.5e-7, "1.5e-7")]
    #[case(-1e16, "-1.0e+16")]
    #[case(1.25e300, "1.25e+300")]
    #[case(0.001, "0.001")]
    #[case(2.0, "2.0")]
    #[case(f64::INFINITY, ".inf")]
    #[case(f64::NEG_INFINITY, "-.inf")]
    fn numbers_are_numbers_to_every_reader(#[case] number: f64, #[case] expected: &str) {
        assert_eq!(float(number), expected);
        assert_eq!(yaml_serde::from_str::<f64>(expected).unwrap(), number);
        if number.is_finite() {
            let mut old = config(TABLE);
            old.tables[0].fields[0].scale = Some(number);
            let yaml = migrate(&old).unwrap().yaml;
            assert!(yaml.contains(&format!("scale: {expected}")), "{yaml}");
            new_parser(&yaml);
        }
    }

    #[test]
    fn any_name_survives() {
        for name in [
            "a",
            "null",
            "Yes",
            "1",
            "1e3",
            "-",
            "~",
            "a: b",
            "a #b",
            "'",
            "\"",
            "\\",
            " a ",
            "a\nb",
            "\t",
            "é",
            "\u{85}",
            "\u{2028}",
            "\u{feff}",
            "<a>",
            "a,b",
            "{",
            "*a",
            "&a",
            "!a",
            "%",
            "@a",
            "`",
            "=",
            "<<",
            "2026-01-31",
            "0x1",
            ".5",
            "..",
        ] {
            let yaml = format!("{{{}: 1}}", scalar(name));
            let map: std::collections::BTreeMap<String, u8> = yaml_serde::from_str(&yaml).unwrap();
            assert_eq!(map.keys().collect::<Vec<_>>(), [name], "{yaml}");
            let mut config = config(
                "tables: [{name: t, xml_path: /r, levels: [], fields: \
                 [{name: v, xml_path: /r/a, data_type: Utf8}]}]",
            );
            config.tables[0].name = name.to_string();
            config.tables[0].fields[0].name = name.to_string();
            let tables = new_parser(&migrate(&config).unwrap().yaml);
            let tables = tables.parse_slice(b"<r/>").unwrap();
            assert_eq!(tables[name].schema().field(0).name(), name);
        }
    }
}
