//! Many documents into one set of tables.
//!
//! For a small document, setting up the tables costs more than reading the XML.
//! A [`Session`] sets them up once and adds the rows of one document after
//! another.

use std::io::BufRead;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use indexmap::IndexMap;

use crate::Parser;
use crate::engine::Engine;
use crate::errors::{ConfigIssue, Error, Result};

/// How a [`Session`] puts its tables together.
///
/// Marked `#[non_exhaustive]`; construct via `Default` and chain the `with_*`
/// setters:
///
/// ```rust
/// use xml2arrow::SessionOptions;
/// let options = SessionOptions::default().with_document_column("document");
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct SessionOptions {
    /// Adds a first column to every table with the number of the document each
    /// row came from. `None`, the default, adds nothing.
    ///
    /// The column is called `<name>`, with the angle brackets, like the columns
    /// that `levels` adds. Together with those it identifies a row: their
    /// numbers start again in every document.
    pub document_column: Option<String>,
}

impl SessionOptions {
    /// Returns `self` with `document_column` set to `name`.
    #[must_use]
    pub fn with_document_column(mut self, name: impl Into<String>) -> Self {
        self.document_column = Some(name.into());
        self
    }
}

impl Parser {
    /// Starts a [`Session`], which reads many documents into one set of tables.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigIssue::DuplicateFieldName`] if a table already has a
    /// column with the name of [`SessionOptions::document_column`].
    pub fn session(&self, options: SessionOptions) -> Result<Session> {
        let mut engine = self.collecting_engine();
        let document_column = options.document_column.map(|name| format!("<{name}>"));
        if let Some(field) = &document_column
            && let Err(table) = engine.add_document_column(field)
        {
            return Err(ConfigIssue::DuplicateFieldName {
                table: table.to_string(),
                field: field.clone(),
            }
            .into());
        }
        Ok(Session {
            parser: self.clone(),
            engine,
            next_document: 0,
            document_column,
        })
    }
}

/// Reads many documents into one set of tables. Created by [`Parser::session`].
///
/// The tables hold what [`Parser::parse`] would have returned for each document,
/// one below the other in the order the documents were added.
///
/// # A document that fails
///
/// It leaves no rows behind. Its error is returned, and the session continues as
/// if the document had not been there, except that it uses up a number. So it is
/// up to the caller whether one bad file ends the job.
///
/// # Example
///
/// ```rust
/// use xml2arrow::{Parser, SessionOptions, config_from_yaml};
///
/// let config = config_from_yaml!(r#"
/// tables:
///   - name: items
///     xml_path: /data
///     levels: [item]
///     fields: [{name: value, xml_path: /data/item/value, data_type: Int32}]
/// "#);
/// let parser = Parser::new(&config)?;
///
/// let documents: [&[u8]; 3] = [
///     b"<data><item><value>1</value></item><item><value>2</value></item></data>",
///     b"<data><item><value>3</value></item><item><value>oops</value></item></data>",
///     b"<data><item><value>4</value></item></data>",
/// ];
/// let options = SessionOptions::default().with_document_column("document");
/// let mut session = parser.session(options)?;
/// for (number, document) in documents.iter().enumerate() {
///     if let Err(error) = session.parse_slice(document) {
///         eprintln!("skipped document {number}: {error}");
///     }
/// }
///
/// // <document> | <item> | value
/// //          0 |      0 |     1
/// //          0 |      1 |     2
/// //          2 |      0 |     4
/// let tables = session.finish()?;
/// assert_eq!(tables["items"].num_rows(), 3);
/// # Ok::<(), xml2arrow::Error>(())
/// ```
///
/// # Memory
///
/// The tables stay in memory until [`Session::take`] or [`Session::finish`]. For
/// a single document too large for that, use [`Parser::parse_batches`].
///
/// # Threads
///
/// A session can be moved to another thread, but reads one document at a time.
/// To use several threads, start a session in each.
#[must_use = "the tables are only returned by `take` or `finish`"]
pub struct Session {
    parser: Parser,
    engine: Engine,
    /// Wider than the column, so that running out is noticed.
    next_document: u64,
    /// The name of the document column, if there is one.
    document_column: Option<String>,
}

impl Session {
    /// Adds a document from a streaming reader (e.g. a `File`).
    ///
    /// Use [`Session::parse_slice`] instead when the document is already in
    /// memory.
    ///
    /// # Errors
    ///
    /// Returns the errors [`Parser::parse`] does, with one exception:
    /// `error_on_unmatched_fields` is about all documents together, so
    /// [`Session::finish`] checks it.
    ///
    /// After [`Error::ColumnTooLarge`], call [`Session::take`] and parse the
    /// document again.
    pub fn parse(&mut self, reader: impl BufRead) -> Result<()> {
        self.add(|parser, engine| parser.read(reader, engine))
    }

    /// Adds a document that is in memory (zero-copy).
    ///
    /// # Errors
    ///
    /// The same as [`Session::parse`].
    pub fn parse_slice(&mut self, xml: &[u8]) -> Result<()> {
        self.add(|parser, engine| parser.read_slice(xml, engine))
    }

    fn add(&mut self, read: impl FnOnce(&Parser, &mut Engine) -> Result<()>) -> Result<()> {
        let number = self.next_document;
        self.next_document += 1;
        let number = match (u32::try_from(number), &self.document_column) {
            (Ok(number), _) => number,
            // Nobody will see it.
            (Err(_), None) => 0,
            // Wrapped, it would point to another document.
            (Err(_), Some(column)) => {
                let table = column.as_str().into();
                return Err(Error::RowIndexOverflow { table });
            }
        };
        self.engine.begin_document();
        let mut result = read(&self.parser, &mut self.engine);
        if result.is_ok() {
            result = self.engine.end_document(number);
        }
        if result.is_err() {
            self.engine.undo_document();
        }
        result
    }

    /// Returns the tables so far and continues with empty ones, for a job that
    /// writes its output in parts. Document numbers carry on.
    ///
    /// Every table with fields is in the result, also if it has no rows.
    ///
    /// # Errors
    ///
    /// Returns an error if Arrow cannot create a `RecordBatch`.
    pub fn take(&mut self) -> Result<IndexMap<String, RecordBatch>> {
        self.engine.take(true)
    }

    /// Ends the session and returns the tables, or what was added to them since
    /// the last [`Session::take`].
    ///
    /// # Errors
    ///
    /// With `error_on_unmatched_fields`, returns [`Error::UnmatchedFields`] if
    /// there are fields that no document had a value for. Documents that failed
    /// do not count, and if all of them did there is nothing to check.
    pub fn finish(self) -> Result<IndexMap<String, RecordBatch>> {
        self.engine.finish_documents()
    }

    /// Returns the schema of a table of this session: that of
    /// [`Parser::schema`], with the document column if there is one.
    ///
    /// Returns `None` for unknown table names and for tables without fields.
    #[must_use]
    pub fn schema(&self, table: &str) -> Option<SchemaRef> {
        let table = self.parser.output_table(table)?;
        Some(self.engine.schema(table).clone())
    }
}

/// By hand, because the tables under construction have no useful form to print.
impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("documents", &self.next_document)
            .field("document_column", &self.document_column)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_from_yaml;

    fn parser() -> Parser {
        Parser::new(&config_from_yaml!(
            r#"
tables:
  - name: items
    xml_path: /d
    levels: []
    fields: [{name: v, xml_path: /d/i/v, data_type: Int32}]
"#
        ))
        .unwrap()
    }

    #[test]
    fn running_out_of_document_numbers_is_an_error_and_does_not_wrap() {
        let xml = b"<d><i><v>1</v></i></d>";
        let options = SessionOptions::default().with_document_column("document");
        let mut session = parser().session(options).unwrap();
        session.next_document = u64::from(u32::MAX);
        session.parse_slice(xml).unwrap();
        let err = session.parse_slice(xml).unwrap_err();
        assert!(matches!(err, Error::RowIndexOverflow { .. }));
        assert!(err.to_string().contains("<document>"), "{err}");
        assert_eq!(session.finish().unwrap()["items"].num_rows(), 1);

        // Without the column, there is nothing to run out of.
        let mut session = parser().session(SessionOptions::default()).unwrap();
        session.next_document = u64::from(u32::MAX) + 1;
        session.parse_slice(xml).unwrap();
    }

    #[test]
    fn a_session_can_be_moved_to_a_thread() {
        fn assert_send<T: Send + 'static>(_: T) {}
        assert_send(parser().session(SessionOptions::default()).unwrap());
    }
}
