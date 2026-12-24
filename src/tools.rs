//! Tools for writing a version 2 config, and for moving to it from version 1.
//!
//! - [`describe`] shows what is in a document: a start for a new config.
//! - [`check`] tries a config on a document, and names the paths that find nothing.
//! - [`migrate`] converts a version 1 config.
//! - [`diff`] shows what a change of config does to the output, for example that
//!   of `migrate`.
//!
//! They are for people, and for a test of a config in CI. All results can be
//! printed. They are made for a sample: the whole document is in memory, and read
//! more than once. This module is a preview, as is
//! [version 2 of the format](crate::Parser::from_yaml_str). The wording of the
//! results may change in any release.
//!
//! ```rust
//! use xml2arrow::{Config, Parser, tools};
//!
//! let old = Config::from_yaml_str(r#"
//! tables:
//!   - name: items
//!     xml_path: /data
//!     levels: []
//!     fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
//! "#)?;
//! let xml = b"<data><item><v>1</v></item><item><v>2</v></item></data>";
//!
//! let migration = tools::migrate(&old)?;
//! for note in migration.notes() {
//!     eprintln!("{note}");
//! }
//! let new = Parser::from_yaml_str(migration.yaml())?;
//! assert!(tools::diff(&Parser::new(&old)?, &new, xml)?.is_empty());
//! assert!(tools::check(migration.yaml(), xml)?.is_ok());
//! # Ok::<(), xml2arrow::Error>(())
//! ```

use std::fmt;

use crate::config::is_version_1;
use crate::errors::{ConfigProblem, Error, Result};
use crate::mapping::Mapping;
use crate::{Config, Parser, check, describe, diff, migrate};

// --- describe ---

/// Lists the elements and attributes of a document, with how often they occur, a
/// type that fits all their values, and an example.
///
/// It only knows this one document. Whether a value may be missing in the next
/// one, or be something else than a number, is for you to judge. Numbers that
/// look like a code, such as `007` and `+31`, are shown as `string`.
///
/// ```rust
/// let xml = br#"<report>
///   <station id="S1"><name>North</name></station>
///   <station id="S2"/>
/// </report>"#;
/// assert_eq!(xml2arrow::tools::describe(xml)?.to_string(), r#"report: 1
///   station: 2, up to 2 in one report
///     @id: 2, string such as "S1"
///     name: 1, not in 1 of 2 station, string such as "North""#);
/// # Ok::<(), xml2arrow::Error>(())
/// ```
///
/// # Errors
///
/// [`Error::XmlParsing`], [`Error::XmlParseAttr`] or [`Error::TruncatedInput`] if
/// the document is broken.
pub fn describe(xml: &[u8]) -> Result<Description> {
    describe::describe(xml).map(Description)
}

/// What is in a document, as found by [`describe`](fn@describe). Print it to see.
#[derive(Debug)]
pub struct Description(describe::Description);

impl Description {
    /// False if the document has more than 10,000 different paths. The rest is
    /// then left out.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.0.is_complete
    }
}

impl fmt::Display for Description {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        without_last_line_end(f, &self.0)
    }
}

// --- check ---

/// Tries a version 2 config on a document, and names every path in it that finds
/// nothing, with what was probably meant.
///
/// Parsing alone does not tell: an element that is not there is normal in XML, so
/// a misspelled path gives an empty table, an empty column, or an error about a
/// missing value.
///
/// ```rust
/// let yaml = "
/// version: 2-preview
/// tables:
///   stations:
///     rows: /report/station
///     columns: {name: nmae}
/// ";
/// let xml = b"<report><station><name>North</name></station></report>";
/// let checked = xml2arrow::tools::check(yaml, xml)?;
/// assert!(!checked.is_ok());
/// assert_eq!(checked.findings(), [
///     "Path 'nmae' in 'path' of column 'name' in table 'stations' finds nothing: \
///      there is no 'nmae' in '/report/station'; did you mean 'name'?"
/// ]);
/// # Ok::<(), xml2arrow::Error>(())
/// ```
///
/// # Errors
///
/// Those of [`Parser::from_yaml_str`] if the config cannot be used, and
/// [`Error::ConfigProblems`] if it is a version 1 config. A document that cannot
/// be parsed is not an error here, but part of the [`Check`].
pub fn check(yaml: &str, xml: &[u8]) -> Result<Check> {
    if is_version_1(yaml.as_bytes()) {
        // Something may be wrong with it that is more useful to know.
        Config::from_yaml_str(yaml)?;
        return Err(problems([
            "This is a version 1 config, and only version 2 can be checked against a document; \
             convert it with 'migrate' first",
        ]));
    }
    let report = check::check(&Mapping::from_yaml(yaml)?, xml)?;
    Ok(Check {
        findings: texts(&report.findings),
        report,
    })
}

/// How a config does on a document, as found by [`check`](fn@check).
#[derive(Debug)]
pub struct Check {
    report: check::Report,
    findings: Vec<String>,
}

impl Check {
    /// Whether the document can be parsed and every path finds something.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        self.report.error.is_none() && self.findings.is_empty()
    }

    /// The paths that find nothing, each in a sentence. None are given if the
    /// document itself is broken.
    #[must_use]
    pub fn findings(&self) -> &[String] {
        &self.findings
    }

    /// Why the document cannot be parsed with this config.
    #[must_use]
    pub fn error(&self) -> Option<&Error> {
        self.report.error.as_ref()
    }

    /// The tables with their number of rows, in the order of the config. Empty if
    /// there is an [`error`](Check::error).
    #[must_use]
    pub fn rows(&self) -> &[(String, usize)] {
        &self.report.rows
    }
}

impl fmt::Display for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        without_last_line_end(f, &self.report)
    }
}

// --- migrate ---

/// Converts a version 1 config to version 2.
///
/// The new config gives the same tables, apart from what is in
/// [`Migration::notes`]. One difference has no note, because it depends on the
/// document: whitespace around a number never matters in version 2, so some
/// documents that version 1 refused can now be read. Try [`diff`](fn@diff) on a few
/// documents of your own.
///
/// What the old file has under a `metadata` key of its own is kept. Comments and
/// other keys that version 1 ignores are not.
///
/// # Errors
///
/// Those of [`Config::validate`], and [`Error::ConfigProblems`] if no table of the
/// config could ever have a row, so that nothing is left to write.
pub fn migrate(config: &Config) -> Result<Migration> {
    config.validate()?;
    match migrate::migrate(config) {
        Ok(migrate::Migration { yaml, notes }) => Ok(Migration {
            yaml,
            notes: texts(&notes),
        }),
        Err(notes) => {
            let first = "Nothing of this config can be converted: it has no table that could ever \
                         have a row";
            let all = std::iter::once(first.to_string()).chain(texts(&notes));
            Err(problems(all))
        }
    }
}

/// A converted config, as made by [`migrate`](fn@migrate). Prints as the new file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    yaml: String,
    notes: Vec<String>,
}

impl Migration {
    /// The version 2 file.
    #[must_use]
    pub fn yaml(&self) -> &str {
        &self.yaml
    }

    /// What is different under the new config, each in a few sentences.
    #[must_use]
    pub fn notes(&self) -> &[String] {
        &self.notes
    }
}

impl fmt::Display for Migration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        without_last_line_end(f, &self.yaml)
    }
}

// --- diff ---

/// Parses a document with two configs and compares the tables.
///
/// Tables and columns are matched by name, and their order does not count. The
/// values of a table are only compared if both have the same number of rows. The
/// configs can be of either version. That only one of them can parse the document
/// is a difference too.
///
/// # Errors
///
/// If neither config can parse the document, there is nothing to compare. The
/// error is that of the new one.
pub fn diff(old: &Parser, new: &Parser, xml: &[u8]) -> Result<Diff> {
    let differences = texts(&diff::diff(old, new, xml)?);
    Ok(Diff { differences })
}

/// What differs between the output of two configs, as found by
/// [`diff`](fn@diff).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diff {
    differences: Vec<String>,
}

impl Diff {
    /// Whether the output is the same.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.differences.is_empty()
    }

    /// Each difference in a sentence.
    #[must_use]
    pub fn differences(&self) -> &[String] {
        &self.differences
    }
}

impl fmt::Display for Diff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.is_empty() {
            true => f.write_str("No differences"),
            false => f.write_str(&self.differences.join("\n")),
        }
    }
}

// --- Shared ---

fn texts(items: &[impl fmt::Display]) -> Vec<String> {
    items.iter().map(ToString::to_string).collect()
}

fn problems(problems: impl IntoIterator<Item = impl fmt::Display>) -> Error {
    Error::ConfigProblems {
        problems: problems.into_iter().map(ConfigProblem::new).collect(),
    }
}

/// So that `println!` does not leave an empty line.
fn without_last_line_end(f: &mut fmt::Formatter<'_>, text: &impl fmt::Display) -> fmt::Result {
    f.write_str(text.to_string().trim_end_matches('\n'))
}
