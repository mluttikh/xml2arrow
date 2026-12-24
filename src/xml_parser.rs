//! The public parser, and the part of it that reads XML.
//!
//! [`Parser`] compiles a config into a plan and starts an engine on it for each
//! document. This module reads the XML events, through quick-xml, and tells the
//! engine what they mean: an element opened, some text, an element closed. What
//! to do with them is up to the engine.
use std::io::BufRead;
use std::iter::FusedIterator;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use indexmap::IndexMap;
use quick_xml::Reader;
use quick_xml::XmlVersion;
use quick_xml::encoding::Decoder;
use quick_xml::escape;
use quick_xml::events::attributes::Attribute;
use quick_xml::events::{BytesRef, BytesStart, Event};
use quick_xml::name::PrefixDeclaration;

use crate::Config;
use crate::config::is_version_1;
use crate::engine::Engine;
use crate::errors::ConfigIssue;
use crate::errors::Error;
use crate::errors::Result;
use crate::lint::Lint;
use crate::lower_v1;
use crate::plan::Plan;
use crate::plan::{Choice, NodeId};
use crate::{lower_v2, mapping::Mapping};

/// A reusable, pre-compiled parser for a single [`Config`].
///
/// Constructing a `Parser` does the *one-time* setup work — validating the
/// config and compiling every configured XML path into an integer-indexed
/// tree. That work is fixed cost (independent of document size)
/// and, on a small document, can dominate the total parse time. Holding a
/// `Parser` lets you pay it **once** and then parse many documents through the
/// same compiled state — the intended pattern when processing a stream or
/// directory of files that all share one schema.
///
/// A `Parser` is cheap to keep and safe to share: build one per `Config` and
/// parse every document that uses that config through it.
///
/// # Example
///
/// ```rust
/// use xml2arrow::{Parser, config::{Config, TableConfig, FieldConfigBuilder, DType}};
///
/// let fields = vec![FieldConfigBuilder::new("value", "/data/item/value", DType::Int32).build().unwrap()];
/// let tables = vec![TableConfig::new("items", "/data", vec![], fields)];
/// let config = Config::builder().tables(tables).build().unwrap();
///
/// // Compile once...
/// let parser = Parser::new(&config).unwrap();
/// // ...parse many.
/// for xml in [b"<data><item><value>1</value></item></data>".as_slice(),
///             b"<data><item><value>2</value></item></data>".as_slice()] {
///     let batches = parser.parse_slice(xml).unwrap();
///     // ... use batches
/// }
/// ```
pub struct Parser {
    /// The compiled state, shared rather than borrowed so that a stream can
    /// *own* its parser: a `BatchStream` that borrowed one could never be
    /// `'static`, which forces every FFI and async wrapper into a thread and a
    /// channel to get around the lifetime. Cloning is a refcount bump, so one
    /// compiled config can serve any number of concurrent streams.
    inner: Arc<Compiled>,
}

/// Everything `Parser::new` computes once: immutable, `Sync`, and shared by
/// every parse the parser serves.
struct Compiled {
    /// Kept for [`Parser::warnings`], which is about the config as written.
    /// Version 2 has no lints.
    config: Option<Config>,
    plan: Arc<Plan>,
}

impl Clone for Parser {
    /// A refcount bump — the compiled plan is shared, never copied.
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Parser {
    /// Compiles `config` into a reusable parser, performing all one-time setup.
    ///
    /// # Errors
    ///
    /// Returns an error if configuration validation fails (e.g. an unsupported
    /// scale/offset on a non-numeric field).
    pub fn new(config: &Config) -> Result<Self> {
        // Lowering relies on what validation established.
        config.validate()?;
        Ok(Self {
            inner: Arc::new(Compiled {
                config: Some(config.clone()),
                plan: Arc::new(lower_v1::lower(config)),
            }),
        })
    }

    /// A parser for a version 2 file. Not public until that format is complete.
    /// Loads a configuration file and compiles it into a reusable parser.
    ///
    /// The counterpart of [`Parser::from_yaml_str`] for a file; see there.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the file cannot be read, and the errors of
    /// [`Parser::from_yaml_str`].
    pub fn from_yaml_file(path: impl AsRef<Path>) -> Result<Self> {
        Self::from_yaml_bytes(&std::fs::read(path)?)
    }

    /// Compiles a configuration written in YAML into a reusable parser.
    ///
    /// Reads both versions of the configuration format; the `version` key in the
    /// YAML says which one it is. For version 1 this is
    /// [`Config::from_yaml_str`] followed by [`Parser::new`]. Version 2 has no
    /// `Config`, so this and [`Parser::from_yaml_file`] are the only ways to load
    /// it. The parser it gives works the same in every other respect.
    ///
    /// **Version 2 is a preview.** Its files say `version: 2-preview`, and a later
    /// release may change what they mean. Such a release will refuse
    /// `2-preview` files rather than read them differently. The format is
    /// described in
    /// [`docs/config-v2.md`](https://github.com/mluttikh/xml2arrow/blob/main/docs/config-v2.md).
    ///
    /// ```rust
    /// use xml2arrow::Parser;
    ///
    /// let parser = Parser::from_yaml_str(r#"
    /// version: 2-preview
    /// tables:
    ///   items:
    ///     rows: /data/item
    ///     columns:
    ///       id:    "@id"
    ///       value: {path: value, type: int32}
    /// "#)?;
    /// let tables = parser.parse_slice(br#"<data><item id="a"><value>1</value></item></data>"#)?;
    /// assert_eq!(tables["items"].num_rows(), 1);
    /// # Ok::<(), xml2arrow::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// *   [`Error::Yaml`]: the string is not valid YAML, or has a value of the
    ///     wrong kind, such as a list instead of a map.
    /// *   [`Error::ConfigProblems`]: everything that is wrong with a version 2
    ///     configuration.
    /// *   [`Error::InvalidConfig`] or [`Error::UnsupportedConversion`]: the first
    ///     thing that is wrong with a version 1 configuration.
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        Self::from_yaml_bytes(yaml.as_bytes())
    }

    fn from_yaml_bytes(yaml: &[u8]) -> Result<Self> {
        if is_version_1(yaml) {
            Self::new(&Config::from_yaml_bytes(yaml)?)
        } else {
            Ok(Self::from_mapping(&Mapping::from_yaml(yaml)?)?)
        }
    }

    pub(crate) fn from_mapping(mapping: &Mapping) -> std::result::Result<Self, lower_v2::Refused> {
        Ok(Self {
            inner: Arc::new(Compiled {
                config: None,
                plan: Arc::new(lower_v2::lower(mapping)?),
            }),
        })
    }

    /// Returns advisory findings about this parser's configuration: configs
    /// that are valid but in which a table can never produce a row, a column
    /// can never be filled, or a value is handled in a way that commonly
    /// surprises. See [`Lint`] for what is checked.
    ///
    /// Hosts are expected to log these; the library never prints. Lints are
    /// advisory in every release they appear in and never change parsing
    /// behavior. A version 2 configuration has none: what would be one there is
    /// an error.
    ///
    /// Computed on demand rather than cached in [`Parser::new`]: `Parser::new`'s
    /// fixed cost dominates parses of small documents, and callers typically
    /// want this exactly once, at startup.
    ///
    /// ```rust
    /// # use xml2arrow::{Parser, config_from_yaml};
    /// # let config = config_from_yaml!(r#"
    /// # tables:
    /// #   - name: items
    /// #     xml_path: /data
    /// #     levels: []
    /// #     fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
    /// # "#);
    /// let parser = Parser::new(&config)?;
    /// for lint in parser.warnings() {
    ///     eprintln!("xml2arrow config warning: {lint}");
    /// }
    /// # Ok::<(), xml2arrow::Error>(())
    /// ```
    #[must_use]
    pub fn warnings(&self) -> Vec<Lint> {
        let config = self.inner.config.as_ref();
        config.map_or_else(Vec::new, Config::lint)
    }

    /// Returns the output schema of `table` without parsing any document.
    ///
    /// The schema is fully determined by the [`Config`]: one non-nullable
    /// `UInt32` index column per `levels` entry (named `<level>`), followed by
    /// the configured fields. Every batch the table produces — via
    /// [`Parser::parse`] or the streaming entry points — shares this exact
    /// `Arc<Schema>`.
    ///
    /// Returns `None` for unknown table names and for *structural* tables
    /// (empty `fields`), which never appear in any output.
    #[must_use]
    pub fn schema(&self, table: &str) -> Option<SchemaRef> {
        let table = self.output_table(table)?;
        Some(self.inner.plan.tables[table].schema.clone())
    }

    /// Returns the schema of the config's unique output table — the table
    /// that [`Parser::parse_single_table`] streams.
    ///
    /// Consumers wiring the single-table stream into schema-first sinks
    /// (Parquet writers, Arrow C-stream exports for Python) need this before
    /// constructing the reader; exposing it here keeps the "exactly one
    /// output table" rule and its error in one place.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the config does not have exactly
    /// one table with fields, exactly like [`Parser::parse_single_table`].
    pub fn single_table_schema(&self) -> Result<SchemaRef> {
        self.single_output_table_schema()
    }

    /// Parses XML from a streaming reader (e.g. a `File`) into Arrow batches.
    ///
    /// Use [`Parser::parse_slice`] instead when the whole document is already
    /// in memory — it avoids quick-xml's per-event buffer copy.
    ///
    /// # Errors
    ///
    /// Returns an error if XML parsing encounters invalid data, value
    /// conversion fails, or Arrow `RecordBatch` creation fails.
    pub fn parse(&self, reader: impl BufRead) -> Result<IndexMap<String, RecordBatch>> {
        let mut engine = self.collecting_engine();
        self.read(reader, &mut engine)?;
        engine.finish()
    }

    /// Parses XML from an in-memory byte slice into Arrow batches (zero-copy).
    ///
    /// # Errors
    ///
    /// Returns an error if XML parsing encounters invalid data, value
    /// conversion fails, or Arrow `RecordBatch` creation fails.
    pub fn parse_slice(&self, xml: &[u8]) -> Result<IndexMap<String, RecordBatch>> {
        let mut engine = self.collecting_engine();
        self.read_slice(xml, &mut engine)?;
        engine.finish()
    }

    /// Parses XML from a streaming reader, yielding Arrow batches
    /// incrementally with bounded memory.
    ///
    /// This is the entry point for documents too large to hold in memory as
    /// one set of Arrow tables (multi-GB exports, archives, log or catalogue
    /// extracts). The returned [`BatchStream`] is an
    /// `Iterator<Item = Result<TableBatch>>`: each item names the table it
    /// belongs to and carries a batch of its rows. A table's batch is emitted
    /// whenever it crosses one of the [`BatchOptions`] thresholds, and the
    /// remainder is drained when the document ends (or a
    /// `stop_at_paths` match stops it early).
    ///
    /// Guarantees:
    ///
    /// - **Value transparency**: concatenating a table's batches in yield
    ///   order (e.g. `arrow::compute::concat_batches`) produces exactly the
    ///   `RecordBatch` that [`Parser::parse`] would have returned for it —
    ///   including the `<level>` index columns.
    /// - Batches of one table share one `Arc<Schema>`, equal to
    ///   [`Parser::schema`], and always contain at least one row (tables with
    ///   no rows yield nothing — use [`Parser::schema`] when a sink needs a
    ///   schema up front).
    /// - Within a table, rows appear in document order across batches. No
    ///   ordering promise across tables; note that a parent table's row
    ///   always finalizes *after* its children's rows (its element closes
    ///   last), so a child batch can reference a parent row that arrives in
    ///   a later batch of the parent table.
    /// - On error the stream yields the `Err` once and then fuses;
    ///   already-yielded batches remain valid.
    ///
    /// The `<level>` caveat from the non-streaming API carries over
    /// unchanged: index values are per-scope ordinals, so incremental joins
    /// must match on all level columns (see the `levels` documentation).
    ///
    /// # Example
    ///
    /// ```rust
    /// use xml2arrow::{BatchOptions, Parser, config::{Config, TableConfig, FieldConfigBuilder, DType}};
    ///
    /// let fields = vec![FieldConfigBuilder::new("value", "/data/item/value", DType::Int32).build().unwrap()];
    /// let tables = vec![TableConfig::new("items", "/data", vec![], fields)];
    /// let config = Config::builder().tables(tables).build().unwrap();
    /// let parser = Parser::new(&config).unwrap();
    ///
    /// let xml: &[u8] = b"<data><item><value>1</value></item><item><value>2</value></item></data>";
    /// let options = BatchOptions::default().with_max_rows_per_batch(1);
    /// for item in parser.parse_batches(xml, options) {
    ///     let batch = item.unwrap();
    ///     assert_eq!(&*batch.table, "items");
    ///     assert_eq!(batch.batch.num_rows(), 1);
    /// }
    /// ```
    pub fn parse_batches<R: BufRead>(
        &self,
        reader: R,
        options: BatchOptions,
    ) -> BatchStream<'_, ReaderSource<R>> {
        let counts = self.inner.plan.tracks_position();
        let mut reader = Reader::from_reader(LineReader::new(reader, counts));
        self.configure_reader(&mut reader);
        BatchStream::new(self.clone(), ReaderSource::new(reader), options)
    }

    /// Zero-copy variant of [`Parser::parse_batches`] for XML already in
    /// memory (or memory-mapped): events borrow directly from the slice, no
    /// per-event buffer copy. Combined with a memory-mapped file this parses
    /// arbitrarily large documents with bounded heap — the OS pages the
    /// input, the batch thresholds bound the builders.
    pub fn parse_batches_slice<'a>(
        &'a self,
        xml: &'a [u8],
        options: BatchOptions,
    ) -> BatchStream<'a, SliceSource<'a>> {
        let mut reader = Reader::from_reader(xml);
        self.configure_reader(&mut reader);
        BatchStream::new(self.clone(), SliceSource::new(reader, xml), options)
    }

    /// Streams a reader into batches through a parser the stream **owns**,
    /// yielding a `BatchStream<'static, _>` when the reader is `'static`.
    ///
    /// [`Parser::parse_batches`] borrows the parser, so its stream cannot
    /// outlive the binding it came from. That is fine inside one function and
    /// awkward everywhere else: an FFI wrapper, a struct field, or a thread
    /// needs a value that stands alone, and the usual workaround — a producer
    /// thread pushing batches down a channel — buys ownership at the cost of a
    /// thread and a synchronisation protocol.
    ///
    /// Since a [`Parser`] is a handle over shared compiled state, taking it by
    /// value costs a refcount bump. Callers who keep a parser around clone it:
    ///
    /// ```rust
    /// # use xml2arrow::{BatchOptions, Parser, config_from_yaml};
    /// # let config = config_from_yaml!(r#"
    /// # tables:
    /// #   - name: items
    /// #     xml_path: /data
    /// #     levels: []
    /// #     fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
    /// # "#);
    /// let parser = Parser::new(&config)?;
    /// let xml: &'static [u8] = b"<data><item><v>1</v></item></data>";
    ///
    /// // Owns its parser, so it can be returned, stored, or sent to a thread.
    /// let stream = parser.clone().into_batches(xml, BatchOptions::default());
    /// let handle = std::thread::spawn(move || stream.count());
    /// assert_eq!(handle.join().unwrap(), 1);
    ///
    /// // The parser is still usable here.
    /// let _ = parser.parse_slice(xml)?;
    /// # Ok::<(), xml2arrow::Error>(())
    /// ```
    pub fn into_batches<R: BufRead>(
        self,
        reader: R,
        options: BatchOptions,
    ) -> BatchStream<'static, ReaderSource<R>> {
        let counts = self.inner.plan.tracks_position();
        let mut reader = Reader::from_reader(LineReader::new(reader, counts));
        self.configure_reader(&mut reader);
        BatchStream::new(self, ReaderSource::new(reader), options)
    }

    /// Owned counterpart of [`Parser::parse_single_table`]: a
    /// [`RecordBatchReader`] that carries its own parser.
    ///
    /// This is the shape schema-first consumers want — `ArrowWriter`,
    /// DataFusion, or a pyarrow C-stream export all take a reader and expect to
    /// own it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the config does not have exactly
    /// one table with fields, exactly like [`Parser::parse_single_table`].
    pub fn into_single_table<R: BufRead>(
        self,
        reader: R,
        options: BatchOptions,
    ) -> Result<SingleTableReader<'static, ReaderSource<R>>> {
        let schema = self.single_output_table_schema()?;
        Ok(SingleTableReader {
            schema,
            stream: self.into_batches(reader, options),
        })
    }

    /// Callback-style wrapper over [`Parser::parse_batches`]: drives the
    /// stream to completion, handing each batch to `sink`. A `sink` error
    /// aborts the parse and is returned as-is.
    ///
    /// # Errors
    ///
    /// Returns the first error the underlying stream yields (XML parsing,
    /// value conversion, or `RecordBatch` creation), or the first error
    /// returned by `sink` — whichever occurs first aborts the parse.
    #[deprecated(
        since = "0.20.0",
        note = "iterate `parse_batches` directly: `for item in parser.parse_batches(reader, options) { let TableBatch { table, batch } = item?; }` is the same code without a second entry point"
    )]
    pub fn parse_streaming<R, F>(&self, reader: R, options: BatchOptions, mut sink: F) -> Result<()>
    where
        R: BufRead,
        F: FnMut(&str, RecordBatch) -> Result<()>,
    {
        for item in self.parse_batches(reader, options) {
            let TableBatch { table, batch } = item?;
            sink(&table, batch)?;
        }
        Ok(())
    }

    /// Streams the single output table of this config as an
    /// [`arrow::array::RecordBatchReader`].
    ///
    /// Many configs — and virtually all "huge document" ones — define exactly
    /// one table with fields. For those, this adapter exposes the parse as
    /// the Arrow ecosystem's standard reader abstraction, directly consumable
    /// by `parquet::arrow::ArrowWriter`, DataFusion, or (through the C stream
    /// interface) pyarrow.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the config does not have exactly
    /// one table with fields (structural tables don't count — they produce no
    /// output). Use [`Parser::parse_batches`] for multi-table configs.
    pub fn parse_single_table<R: BufRead>(
        &self,
        reader: R,
        options: BatchOptions,
    ) -> Result<SingleTableReader<'_, ReaderSource<R>>> {
        Ok(SingleTableReader {
            schema: self.single_output_table_schema()?,
            stream: self.parse_batches(reader, options),
        })
    }

    /// Zero-copy variant of [`Parser::parse_single_table`] for in-memory (or
    /// memory-mapped) XML.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] when the config does not have exactly
    /// one table with fields, exactly like [`Parser::parse_single_table`].
    pub fn parse_single_table_slice<'a>(
        &'a self,
        xml: &'a [u8],
        options: BatchOptions,
    ) -> Result<SingleTableReader<'a, SliceSource<'a>>> {
        Ok(SingleTableReader {
            schema: self.single_output_table_schema()?,
            stream: self.parse_batches_slice(xml, options),
        })
    }

    /// Schema of the unique output table (non-empty `fields`), or the
    /// `SingleTableRequired` config error.
    fn single_output_table_schema(&self) -> Result<SchemaRef> {
        let tables = self.inner.plan.tables.iter();
        let mut output_tables = tables.filter(|table| !table.is_structural);
        let first = output_tables.next();
        match (first, output_tables.next()) {
            (Some(table), None) => Ok(table.schema.clone()),
            _ => Err(ConfigIssue::SingleTableRequired {
                // Either no output table at all, or the two found plus
                // whatever the iterator still holds.
                output_tables: first.map_or(0, |_| 2 + output_tables.count()),
            }
            .into()),
        }
    }

    /// Applies `ParserOptions` to the shared `quick_xml::Reader` config.
    ///
    /// Both entry points configure the reader identically; isolating that
    /// here means each option lives in one place. `validate_closing_tags =
    /// false` is the per-event optimization described in
    /// `ParserOptions::validate_closing_tags`.
    fn configure_reader<R>(&self, reader: &mut Reader<R>) {
        // `trim_text` is deliberately not passed on: the reader would trim each
        // event, not each value (see `Column::push_trimmed`).
        let rc = reader.config_mut();
        if !self.inner.plan.options.check_end_names {
            rc.check_end_names = false;
        }
    }

    /// An engine that keeps all rows until it is asked for them.
    pub(crate) fn collecting_engine(&self) -> Engine {
        Engine::new(Arc::clone(&self.inner.plan), usize::MAX, usize::MAX)
    }

    /// Runs one document through `engine`.
    ///
    /// The loop stops at the first error, with the reader still at the event
    /// that caused it. So the byte position can be added here, once.
    pub(crate) fn read(&self, xml: impl BufRead, engine: &mut Engine) -> Result<()> {
        if engine.tracks_position() {
            let mut reader = Reader::from_reader(LineReader::new(xml, true));
            self.configure_reader(&mut reader);
            return process_tracked(ReaderSource::new(reader), engine);
        }
        let mut reader = Reader::from_reader(xml);
        self.configure_reader(&mut reader);
        let plan = &self.inner.plan;
        if plan.mapped.is_some() {
            engine.start_document_mapped();
            process_xml_events::<_, true, true>(&mut reader, engine)
        } else if plan.options.reads_attributes {
            process_xml_events::<_, true, false>(&mut reader, engine)
        } else {
            process_xml_events::<_, false, false>(&mut reader, engine)
        }
        .map_err(|e| e.with_position(reader.buffer_position()))
    }

    /// [`Parser::read`] for a document in memory, without copying each event.
    pub(crate) fn read_slice(&self, xml: &[u8], engine: &mut Engine) -> Result<()> {
        let mut reader = Reader::from_reader(xml);
        self.configure_reader(&mut reader);
        if engine.tracks_position() {
            return process_tracked(SliceSource::new(reader, xml), engine);
        }
        let plan = &self.inner.plan;
        if plan.mapped.is_some() {
            engine.start_document_mapped();
            process_xml_events_slice::<true, true>(&mut reader, engine)
        } else if plan.options.reads_attributes {
            process_xml_events_slice::<true, false>(&mut reader, engine)
        } else {
            process_xml_events_slice::<false, false>(&mut reader, engine)
        }
        .map_err(|e| e.with_position(reader.buffer_position()))
    }

    /// The position of an output table in the plan. Structural tables have no
    /// output, so for them it is `None` too.
    pub(crate) fn output_table(&self, name: &str) -> Option<usize> {
        let mut tables = self.inner.plan.tables.iter();
        tables.position(|table| &*table.name == name && !table.is_structural)
    }
}

/// Parses XML data from a reader into Arrow record batches based on a provided configuration.
///
/// This is a convenience wrapper that compiles `config` into a [`Parser`] and
/// parses a single document. When parsing **many** documents with the same
/// `Config`, construct a [`Parser`] once and reuse it — that amortizes the
/// one-time path-compilation cost this wrapper pays on every call.
///
/// This function takes a reader implementing the `BufRead` trait (e.g., a
/// `BufReader<File>` or a `&[u8]` slice) and a `Config` struct that defines the
/// structure of the XML data and how it should be mapped to Arrow tables.
///
/// # Arguments
///
/// * `reader`: A reader object that provides access to the XML data.
/// * `config`: A `Config` struct that specifies the tables, fields, and data types to extract from the XML.
///
/// # Returns
///
/// A `Result` containing:
///
/// *   `Ok(IndexMap<String, RecordBatch>)`: An `IndexMap` where keys are the table names (as defined
///     in the config) and values are the corresponding Arrow `RecordBatch` objects.
/// *   `Err(Error)`: An `Error` value if any error occurs during parsing, configuration, or Arrow table creation.
///
/// # Errors
///
/// Returns an error if configuration validation fails, XML parsing encounters invalid
/// data, value conversion fails, or Arrow `RecordBatch` creation fails.
///
/// # Example
///
/// ```rust
/// use xml2arrow::{Parser, config::{Config, TableConfig, FieldConfigBuilder, DType}};
/// use std::fs::File;
/// use std::io::BufReader;
///
/// let xml_content = r#"<data><item><value>123</value></item></data>"#;
/// let fields = vec![FieldConfigBuilder::new("value", "/data/item/value", DType::Int32).build().unwrap()];
/// let tables = vec![TableConfig::new("items", "/data", vec![], fields)];
/// let config = Config::builder().tables(tables).build().unwrap();
/// let record_batches = Parser::new(&config).unwrap().parse(xml_content.as_bytes()).unwrap();
/// // ... use record_batches
/// ```
#[deprecated(
    since = "0.20.0",
    note = "construct a `Parser` and reuse it: `Parser::new(&config)?.parse(reader)`. The free function hides the one-time path-compilation cost, which it pays on every call"
)]
pub fn parse_xml(reader: impl BufRead, config: &Config) -> Result<IndexMap<String, RecordBatch>> {
    Parser::new(config)?.parse(reader)
}

/// Parses XML data from an in-memory byte slice into Arrow record batches.
///
/// This is the zero-copy variant of [`parse_xml`]. When the XML data is already
/// in memory, this function avoids per-event buffer copies by using quick-xml's
/// slice reader, which returns events that borrow directly from the input.
/// For streaming sources (files, network), use [`parse_xml`] instead.
///
/// Like [`parse_xml`], this compiles a throwaway [`Parser`] per call; reuse a
/// [`Parser`] when parsing many slices with the same `Config`.
///
/// # Arguments
///
/// * `xml`: A byte slice containing the XML data.
/// * `config`: A `Config` struct that specifies the tables, fields, and data types to extract.
///
/// # Returns
///
/// An `IndexMap<String, RecordBatch>` where keys are table names and values are Arrow batches.
///
/// # Errors
///
/// Returns an error if configuration validation fails, XML parsing encounters invalid
/// data, value conversion fails, or Arrow `RecordBatch` creation fails.
///
/// # Example
///
/// ```rust
/// use xml2arrow::{Parser, config::{Config, TableConfig, FieldConfigBuilder, DType}};
///
/// let xml = b"<data><item><value>123</value></item></data>";
/// let fields = vec![FieldConfigBuilder::new("value", "/data/item/value", DType::Int32).build().unwrap()];
/// let tables = vec![TableConfig::new("items", "/data", vec![], fields)];
/// let config = Config::builder().tables(tables).build().unwrap();
/// let record_batches = Parser::new(&config).unwrap().parse_slice(xml).unwrap();
/// ```
#[deprecated(
    since = "0.20.0",
    note = "construct a `Parser` and reuse it: `Parser::new(&config)?.parse_slice(xml)`. The free function hides the one-time path-compilation cost, which it pays on every call"
)]
pub fn parse_xml_slice(xml: &[u8], config: &Config) -> Result<IndexMap<String, RecordBatch>> {
    Parser::new(config)?.parse_slice(xml)
}

// --- Event loop implementations ---
//
// Two loop variants exist to match how events are read from quick-xml:
//
// 1) `process_xml_events` (buffered): uses `read_event_into(&mut buf)` which
//    copies each event into a reusable buffer. Required for streaming readers.
//
// 2) `process_xml_events_slice` (zero-copy): uses `read_event()` on
//    `Reader<&[u8]>` which returns events that borrow directly from the input
//    slice, eliminating per-event copies.
//
// Both delegate to `handle_event` for the actual event processing so the
// match-arm logic is written exactly once.
//
// A THIRD pump exists in `BatchStream::next` (streaming output): it reads
// through the `EventSource` abstraction and steps one event at a time so a
// batch can be yielded mid-parse. All three share `handle_event`, but the
// read/Break/buffer discipline around it is written three times — any change
// to the loops below must be mirrored there, and vice versa.

/// Tells the event loop whether to go on, or that the parse is done: at the end
/// of the input, or after a stop path.
#[derive(PartialEq, Eq)]
enum LoopAction {
    Continue,
    Break,
}

/// Passes one XML event on to the engine.
///
/// `MAPPED` is for the version 2 rules, which have steps of their own. Being a
/// constant, it leaves nothing behind in the code for version 1.
///
/// `inline(always)`, because this runs for every event and exists to be written
/// once, not to be called: when the inliner declined it, everything took about
/// 6% more instructions. Its size is kept down for the same reason, with
/// anything rare in a function of its own. CI checks that it has no symbol,
/// which means it was inlined.
#[inline(always)]
fn handle_event<const READ_ATTRIBUTES: bool, const MAPPED: bool>(
    event: Event<'_>,
    decoder: Decoder,
    engine: &mut Engine,
) -> Result<LoopAction> {
    match event {
        Event::Start(e) => open_element::<READ_ATTRIBUTES, MAPPED>(&e, decoder, engine)?,
        Event::Empty(e) => {
            open_element::<READ_ATTRIBUTES, MAPPED>(&e, decoder, engine)?;
            return close_element::<MAPPED>(engine);
        }
        Event::End(_) => return close_element::<MAPPED>(engine),
        Event::Text(e) if MAPPED => engine.text_mapped(&e, true)?,
        Event::CData(e) if MAPPED => engine.text_mapped(&e, false)?,
        Event::GeneralRef(e) if MAPPED => {
            if engine.is_reading_text_mapped() {
                handle_general_ref::<true>(e, engine)?;
            }
        }
        Event::Text(e) => engine.text(&e, true),
        Event::CData(e) => engine.text(&e, false),
        Event::GeneralRef(e) => {
            if engine.is_known() {
                handle_general_ref::<false>(e, engine)?;
            }
        }
        Event::Eof => {
            // quick-xml rejects end tags that do not match, but not missing
            // ones, so a truncated document only shows here. What was read so
            // far looks like a complete result, so returning it without a word
            // would be the worst way to fail.
            let open_elements = engine.open_elements();
            if open_elements > 0 && !engine.options().allow_truncated_input {
                return Err(Error::TruncatedInput { open_elements });
            }
            // If it broke off, the row for the whole document is not complete.
            if MAPPED && open_elements == 0 {
                engine.end_document_mapped()?;
            }
            return Ok(LoopAction::Break);
        }
        _ => (),
    }
    Ok(LoopAction::Continue)
}

/// Not inlined, so that `BatchStream::next` stays small for version 1.
#[inline(never)]
fn step_mapped(event: Event<'_>, decoder: Decoder, engine: &mut Engine) -> Result<LoopAction> {
    handle_event::<true, true>(event, decoder, engine)
}

#[inline(always)]
fn open_element<const READ_ATTRIBUTES: bool, const MAPPED: bool>(
    e: &BytesStart<'_>,
    decoder: Decoder,
    engine: &mut Engine,
) -> Result<()> {
    // The full name needs no search for a colon, which is why it is the faster
    // of the two for documents without prefixes.
    let has_attributes = if MAPPED {
        let name = match engine.options().strip_namespaces {
            true => e.local_name().into_inner(),
            false => e.name().into_inner(),
        };
        if engine.needs_namespaces() {
            declare_namespaces(e, decoder, engine)?;
        }
        let mut to = engine.find_mapped(name)?;
        if to.as_choice().is_some() {
            to = choose_mapped(e, decoder, engine, to)?;
        }
        if engine.open_mapped(to, name)? {
            parse_attributes_mapped(e, decoder, engine)?;
        }
        return Ok(());
    } else if engine.options().strip_namespaces {
        engine.open(e.local_name().into_inner())?
    } else {
        engine.open(e.name().into_inner())?
    };
    if READ_ATTRIBUTES && has_attributes {
        parse_attributes(e, decoder, engine)?;
    }
    Ok(())
}

#[inline(always)]
fn close_element<const MAPPED: bool>(engine: &mut Engine) -> Result<LoopAction> {
    let is_done = if MAPPED {
        engine.close_mapped()?
    } else {
        engine.close()?
    };
    Ok(if is_done {
        LoopAction::Break
    } else {
        LoopAction::Continue
    })
}

/// Resolves a reference in element text: a character reference (`&#66;`) or one
/// of the five predefined entities.
///
/// Anything else would need a DTD. Dropping it would corrupt the value, so it is
/// an error, but only if a column takes the text here.
#[inline(never)]
fn handle_general_ref<const MAPPED: bool>(e: BytesRef<'_>, engine: &mut Engine) -> Result<()> {
    let text = |engine: &mut Engine, text: &str| {
        if MAPPED {
            return engine.text_mapped(text.as_bytes(), false);
        }
        engine.text(text.as_bytes(), false);
        Ok(())
    };
    if let Some(ch) = e.resolve_char_ref().map_err(Error::from_reader)? {
        return text(engine, ch.encode_utf8(&mut [0u8; 4]));
    }
    // The predefined names are ASCII, so invalid UTF-8 is simply not one.
    let resolved = std::str::from_utf8(&e)
        .ok()
        .and_then(escape::resolve_predefined_entity);
    match resolved {
        Some(resolved) => text(engine, resolved),
        None if MAPPED => engine.unresolved_reference_mapped(&e),
        None => engine.unresolved_reference(&e),
    }
}

/// A second value for an attribute's path within one row. As for elements, that
/// is an error: an attribute on a repeated element, or `id` and `x:id` together.
///
/// The one exception is the very same attribute twice on an element. That is
/// malformed, and quick-xml's check reports it. A user who turned the check off
/// gets the values joined, as the option documents.
#[cold]
#[inline(never)]
fn repeated_attribute(
    e: &BytesStart<'_>,
    position: usize,
    engine: &mut Engine,
    (id, value, column): (NodeId, &[u8], usize),
) -> Result<()> {
    let mut attributes = e.attributes();
    let mut keys = attributes.with_checks(false).flatten().map(|a| a.key);
    let key = keys.nth(position);
    let mut attributes = e.attributes();
    let earlier = attributes.with_checks(false).take(position);
    if !earlier.flatten().any(|a| Some(a.key) == key) {
        return Err(engine.duplicate_value(column));
    }
    engine.join_attribute_value(id, value);
    Ok(())
}

#[inline(never)]
fn parse_attributes(e: &BytesStart<'_>, decoder: Decoder, engine: &mut Engine) -> Result<()> {
    let mut attributes = e.attributes();
    // quick-xml's check for duplicates allocates for every element.
    attributes.with_checks(engine.options().check_attributes);
    let strip_namespaces = engine.options().strip_namespaces;
    for (position, attribute) in attributes.enumerate() {
        let attribute = attribute.map_err(Error::from_attribute)?;
        let name = if strip_namespaces {
            attribute.key.local_name().into_inner()
        } else {
            attribute.key.into_inner()
        };
        let Some(id) = engine.attribute(name) else {
            continue;
        };
        // `xmlns:id="..."` declares a prefix. It is not an attribute called `id`.
        let key = attribute.key.into_inner();
        if name.len() != key.len() && key.starts_with(b"xmlns:") {
            continue;
        }
        // Most values can be taken as they are. Only references and the three
        // characters that XML turns into spaces need the slow path
        // (https://www.w3.org/TR/xml/#AVNormalize). The spec has this rule for
        // attributes only; element text stays as written.
        let raw = attribute.value.as_ref();
        let normalized;
        let value = if raw
            .iter()
            .any(|b| matches!(b, b'&' | b'\t' | b'\r' | b'\n'))
        {
            // `Implicit1_0` is normalization without the extras of XML 1.1.
            normalized = attribute
                .decoded_and_normalized_value(XmlVersion::Implicit1_0, decoder)
                .map_err(Error::from_reader)?;
            normalized.as_bytes()
        } else {
            raw
        };
        if let Some(column) = engine.attribute_value(id, value) {
            repeated_attribute(e, position, engine, (id, value, column))?;
        }
    }
    Ok(())
}

/// [`parse_attributes`] under the version 2 rules, where whitespace around an
/// attribute's value is trimmed too, unless it is written as a reference.
#[inline(never)]
fn parse_attributes_mapped(
    e: &BytesStart<'_>,
    decoder: Decoder,
    engine: &mut Engine,
) -> Result<()> {
    let strip_namespaces = engine.options().strip_namespaces;
    for attribute in e.attributes() {
        let attribute = attribute.map_err(Error::from_attribute)?;
        let key = attribute.key.into_inner();
        let name = match strip_namespaces {
            true => attribute.key.local_name().into_inner(),
            false => key,
        };
        let Some(id) = engine.attribute(name) else {
            continue;
        };
        // `xmlns:id="..."` declares a prefix. It is not an attribute called `id`.
        if name.len() != key.len() && key.starts_with(b"xmlns:") {
            continue;
        }
        let id = match engine.choice_mapped(id) {
            None => id,
            Some(choice) => {
                let prefix = attribute.key.prefix();
                let namespace = prefix.and_then(|prefix| engine.namespace(prefix.as_ref()));
                in_namespace(choice, namespace)
            }
        };
        if id == NodeId::UNKNOWN {
            continue;
        }
        let raw = attribute.value.as_ref();
        if !raw
            .iter()
            .any(|b| matches!(b, b'&' | b'\t' | b'\r' | b'\n'))
        {
            engine.plain_attribute_mapped(id, raw)?;
            continue;
        }
        engine.begin_attribute_mapped(id)?;
        let normalize = |raw: &[u8], engine: &mut Engine, literal| {
            let part = Attribute {
                key: attribute.key,
                value: raw.into(),
            };
            let value = part
                .decoded_and_normalized_value(XmlVersion::Implicit1_0, decoder)
                .map_err(Error::from_reader)?;
            engine.attribute_value_mapped(id, value.as_bytes(), literal)
        };
        if raw.contains(&b'&') {
            // Once a reference is resolved, its whitespace looks like any
            // other. So whitespace goes on its own, and the rest as if it were
            // CDATA.
            for part in raw.chunk_by(|a, b| a.is_ascii_whitespace() == b.is_ascii_whitespace()) {
                normalize(part, engine, part[0].is_ascii_whitespace())?;
            }
        } else {
            normalize(raw, engine, true)?;
        }
    }
    Ok(())
}

/// Passes on the `xmlns` attributes of an element.
#[inline(never)]
fn declare_namespaces(e: &BytesStart<'_>, decoder: Decoder, engine: &mut Engine) -> Result<()> {
    // Without quick-xml's check for duplicates, which allocates. It runs where
    // attributes are read.
    for attribute in e.attributes().with_checks(false) {
        let attribute = attribute.map_err(Error::from_attribute)?;
        let prefix = match attribute.key.as_namespace_binding() {
            None => continue,
            Some(PrefixDeclaration::Default) => &[][..],
            Some(PrefixDeclaration::Named(prefix)) => prefix,
        };
        let uri = attribute
            .decoded_and_normalized_value(XmlVersion::Implicit1_0, decoder)
            .map_err(Error::from_reader)?;
        engine.declare_namespace(prefix, uri.as_bytes());
    }
    Ok(())
}

fn in_namespace(choice: &Choice, namespace: Option<usize>) -> NodeId {
    let Choice::Namespace { values, other } = choice else {
        unreachable!("an attribute only has a namespace");
    };
    let mut values = values.iter();
    let found = values.find(|(known, _)| Some(*known) == namespace);
    found.map_or(*other, |(_, to)| *to)
}

/// Finds where an element leads if that depends on more than its name: on its
/// namespace, or on its attributes as with `p[@name='t']`.
#[inline(never)]
fn choose_mapped(
    e: &BytesStart<'_>,
    decoder: Decoder,
    engine: &Engine,
    mut to: NodeId,
) -> Result<NodeId> {
    while let Some(choice) = engine.choice_mapped(to) {
        to = match choice {
            Choice::Namespace { .. } => {
                let prefix = e.name().prefix();
                let prefix = prefix.as_ref().map_or(&[][..], AsRef::as_ref);
                in_namespace(choice, engine.namespace(prefix))
            }
            Choice::Attribute {
                name,
                namespace,
                values,
                other,
            } => {
                let value = condition_value(e, engine, name, *namespace)?;
                let value = value
                    .map(|a| a.decoded_and_normalized_value(XmlVersion::Implicit1_0, decoder))
                    .transpose()
                    .map_err(Error::from_reader)?;
                let to = value.and_then(|value| values.get(value.as_bytes()));
                to.unwrap_or(*other)
            }
        };
    }
    Ok(to)
}

/// The attribute that a condition is about. If the condition names no namespace,
/// `id` goes before `x:id`, and otherwise the first one counts.
fn condition_value<'e>(
    e: &'e BytesStart<'_>,
    engine: &Engine,
    name: &[u8],
    namespace: Option<usize>,
) -> Result<Option<Attribute<'e>>> {
    let strip_namespaces = engine.options().strip_namespaces;
    let mut prefixed = None;
    for attribute in e.attributes() {
        let attribute = attribute.map_err(Error::from_attribute)?;
        let key = attribute.key.into_inner();
        if namespace.is_none() && key == name {
            return Ok(Some(attribute));
        }
        // `xmlns:id="..."` declares a prefix. It is not an attribute called `id`.
        if !strip_namespaces || key.starts_with(b"xmlns:") {
            continue;
        }
        let (local, prefix) = attribute.key.decompose();
        let (true, Some(prefix)) = (local.as_ref() == name, prefix) else {
            continue;
        };
        if namespace.is_none() || engine.namespace(prefix.as_ref()) == namespace {
            prefixed.get_or_insert(attribute);
        }
    }
    Ok(prefixed)
}

/// The event loop for a `BufRead`, which copies each event into a buffer.
fn process_xml_events<B: BufRead, const READ_ATTRIBUTES: bool, const MAPPED: bool>(
    reader: &mut Reader<B>,
    engine: &mut Engine,
) -> Result<()> {
    let mut buf = Vec::with_capacity(4096);
    // The encoding does not change once parsing has begun.
    let decoder = reader.decoder();
    loop {
        let event = reader
            .read_event_into(&mut buf)
            .map_err(Error::from_reader)?;
        if handle_event::<READ_ATTRIBUTES, MAPPED>(event, decoder, engine)? == LoopAction::Break {
            return Ok(());
        }
        buf.clear();
    }
}

/// The event loop for a slice, where events borrow from the input.
fn process_xml_events_slice<const READ_ATTRIBUTES: bool, const MAPPED: bool>(
    reader: &mut Reader<&[u8]>,
    engine: &mut Engine,
) -> Result<()> {
    let decoder = reader.decoder();
    loop {
        let event = reader.read_event().map_err(Error::from_reader)?;
        if handle_event::<READ_ATTRIBUTES, MAPPED>(event, decoder, engine)? == LoopAction::Break {
            return Ok(());
        }
    }
}

/// The event loop for a config that asks where its rows are.
#[inline(never)]
fn process_tracked(mut source: impl EventSource, engine: &mut Engine) -> Result<()> {
    engine.start_document_mapped();
    let decoder = source.decoder();
    loop {
        let (byte, lines) = source.position();
        engine.set_position(byte, lines);
        let event = source.read_event().map_err(Error::from_reader);
        match event.and_then(|event| step_mapped(event, decoder, engine)) {
            Ok(LoopAction::Continue) => {}
            Ok(LoopAction::Break) => return Ok(()),
            Err(error) => return Err(error.with_position(source.buffer_position())),
        }
    }
}

// === Streaming (batched) output ===
//
// The collect-everything entry points above accumulate the whole document
// into one RecordBatch per table; peak memory is proportional to the
// dataset. The types below bound that: `BatchStream` steps the same
// `handle_event` core one event at a time and emits a table's accumulated
// rows whenever the table crosses a `BatchOptions` threshold. Flushing is
// value-transparent (see `Engine::flush`): concatenating a table's
// streamed batches reproduces the collect-everything output exactly.

/// Flush thresholds for the streaming entry points ([`Parser::parse_batches`]
/// and friends). A table's batch is emitted as soon as *either* threshold is
/// reached. Both are checked at row boundaries only, so a batch can exceed
/// `max_bytes_per_batch` by at most one row's bytes.
///
/// Marked `#[non_exhaustive]`; construct via `Default` and adjust fields, or
/// chain the `with_*` setters:
///
/// ```rust
/// use xml2arrow::BatchOptions;
/// let options = BatchOptions::default().with_max_rows_per_batch(1024);
/// ```
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct BatchOptions {
    /// Emit a table's batch once it holds this many rows. Defaults to 8192
    /// (the de-facto Arrow ecosystem working batch size). `0` is treated as
    /// `1` — a yielded batch always has at least one row.
    pub max_rows_per_batch: usize,
    /// Also emit once a table has accumulated this many *raw value bytes*
    /// (summed across its fields), whichever threshold is hit first. Defaults
    /// to 128 MiB.
    ///
    /// This counts only the bytes of the parsed values, not the fixed per-row
    /// overhead every column carries (Arrow offset buffers, validity bitmaps,
    /// fixed-width value and `<level>` FK columns). It is therefore *not* an
    /// exact cap on builder memory and under-counts it for short, empty, or
    /// null values: treat [`Self::max_rows_per_batch`] as the real bound on
    /// how large a batch's builders can grow, and this as a secondary guard
    /// that keeps text-heavy batches from letting a `StringBuilder`'s
    /// i32-offset 2 GiB ceiling be reached across many rows.
    ///
    /// Values above an internal ceiling (~1 GiB) are clamped down to it. The
    /// ceiling sits below Arrow's 2 GiB per-`Utf8`-column offset limit rather
    /// than at it, because the budget is only checked *after* a row has been
    /// appended: the reserved headroom is what keeps the final row before a
    /// flush from overflowing a column. A single row whose values exceed that
    /// headroom (most plainly: one ≥ 1 GiB value) is unsupported and will still
    /// panic on append, exactly as on the non-streaming path.
    pub max_bytes_per_batch: usize,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            max_rows_per_batch: 8192,
            max_bytes_per_batch: 128 * 1024 * 1024,
        }
    }
}

impl BatchOptions {
    /// Returns `self` with `max_rows_per_batch` replaced.
    #[must_use]
    pub fn with_max_rows_per_batch(mut self, rows: usize) -> Self {
        self.max_rows_per_batch = rows;
        self
    }

    /// Returns `self` with `max_bytes_per_batch` replaced.
    #[must_use]
    pub fn with_max_bytes_per_batch(mut self, bytes: usize) -> Self {
        self.max_bytes_per_batch = bytes;
        self
    }
}

/// One streamed batch: the table it belongs to and a `RecordBatch` of its
/// rows. Yielded by [`BatchStream`].
///
/// Destructuring is the intended way to consume one:
/// `let TableBatch { table, batch } = item?;`
// Deliberately NOT `#[non_exhaustive]`, unlike `BatchOptions`. The two face
// opposite directions: callers *construct* `BatchOptions` (where the attribute
// earns its keep), but only ever *destructure* this — where it would cost every
// caller a `..` in the pattern, permanently, to buy the ability to add a field.
// Pre-1.0 that purchase is free anyway: every 0.x minor bump is already a
// breaking change under Cargo's semver rules, so a field can be added in a
// future 0.x. Revisit at the 1.0 boundary, when the field set is settled.
#[derive(Debug, Clone)]
pub struct TableBatch {
    /// The configured table name. `Arc<str>`: all batches of one table share
    /// the allocation, cloning is a refcount bump.
    pub table: Arc<str>,
    /// The rows accumulated since this table's previous batch.
    pub batch: RecordBatch,
}

mod sealed {
    pub trait Sealed {}
}

/// A source of XML events for [`BatchStream`] — the streaming counterpart of
/// the buffered/zero-copy split in the collect-everything entry points.
///
/// Sealed: implemented only by [`ReaderSource`] (buffered, any `BufRead`) and
/// [`SliceSource`] (zero-copy, in-memory slice). The trait exists so the
/// streaming machinery is written once; its methods are an internal detail.
pub trait EventSource: sealed::Sealed {
    #[doc(hidden)]
    fn read_event(&mut self) -> std::result::Result<Event<'_>, quick_xml::Error>;
    #[doc(hidden)]
    fn decoder(&self) -> Decoder;
    #[doc(hidden)]
    fn buffer_position(&self) -> u64;
    /// Where the next event starts: its byte offset, and the number of line
    /// breaks before it.
    #[doc(hidden)]
    fn position(&mut self) -> (u64, u64);
}

/// Counts the bytes and line breaks that a reader passes on. The events do not
/// tell: quick-xml leaves out the line break in `</a\n>`, and the byte order mark
/// in its positions.
struct LineReader<R> {
    inner: R,
    counts: bool,
    bytes: u64,
    lines: u64,
}

impl<R> LineReader<R> {
    fn new(inner: R, counts: bool) -> Self {
        Self {
            inner,
            counts,
            bytes: 0,
            lines: 0,
        }
    }

    fn count(&mut self, bytes: u64, lines: u64) {
        self.bytes += bytes;
        self.lines += lines;
    }
}

const BYTE_ORDER_MARK: &[u8] = "\u{feff}".as_bytes();

/// Where the first tag is, if nothing but a byte order mark comes before it.
fn after_byte_order_mark(start: &[u8]) -> u64 {
    match start.starts_with(BYTE_ORDER_MARK) {
        true => BYTE_ORDER_MARK.len() as u64,
        false => 0,
    }
}

impl<R: BufRead> std::io::Read for LineReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.inner.read(buffer)?;
        if self.counts {
            self.count(count as u64, line_breaks(&buffer[..count]));
        }
        Ok(count)
    }
}

impl<R: BufRead> BufRead for LineReader<R> {
    #[inline]
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.inner.fill_buf()
    }

    #[inline]
    fn consume(&mut self, amount: usize) {
        // What is consumed was seen before, so this is still there and reads
        // nothing new.
        if self.counts
            && amount > 0
            && let Ok(buffer) = self.inner.fill_buf()
        {
            let lines = line_breaks(&buffer[..amount]);
            self.count(amount as u64, lines);
        }
        self.inner.consume(amount);
    }
}

fn line_breaks(bytes: &[u8]) -> u64 {
    bytes.iter().map(|byte| u64::from(*byte == b'\n')).sum()
}

/// Buffered [`EventSource`] over any `BufRead` (files, sockets,
/// decompression adapters). Each event is copied into a reusable buffer —
/// required for streaming readers, same trade-off as [`Parser::parse`].
pub struct ReaderSource<R: BufRead> {
    reader: Reader<LineReader<R>>,
    buf: Vec<u8>,
}

impl<R: BufRead> ReaderSource<R> {
    fn new(reader: Reader<LineReader<R>>) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(4096),
        }
    }
}

impl<R: BufRead> sealed::Sealed for ReaderSource<R> {}

impl<R: BufRead> EventSource for ReaderSource<R> {
    fn read_event(&mut self) -> std::result::Result<Event<'_>, quick_xml::Error> {
        self.buf.clear();
        self.reader.read_event_into(&mut self.buf)
    }

    fn decoder(&self) -> Decoder {
        self.reader.decoder()
    }

    fn buffer_position(&self) -> u64 {
        self.reader.buffer_position()
    }

    fn position(&mut self) -> (u64, u64) {
        let source = self.reader.get_mut();
        if source.bytes == 0 {
            // An error here comes again when the event is read.
            return (source.fill_buf().map_or(0, after_byte_order_mark), 0);
        }
        (source.bytes, source.lines)
    }
}

/// Zero-copy [`EventSource`] over an in-memory byte slice; events borrow
/// directly from the input, same trade-off as [`Parser::parse_slice`].
pub struct SliceSource<'x> {
    reader: Reader<&'x [u8]>,
    /// What [`EventSource::position`] has not looked at yet, and the bytes and
    /// line breaks before that.
    rest: &'x [u8],
    bytes: u64,
    lines: u64,
}

impl<'x> SliceSource<'x> {
    fn new(reader: Reader<&'x [u8]>, xml: &'x [u8]) -> Self {
        Self {
            reader,
            rest: xml,
            bytes: 0,
            lines: 0,
        }
    }
}

impl sealed::Sealed for SliceSource<'_> {}

impl EventSource for SliceSource<'_> {
    fn read_event(&mut self) -> std::result::Result<Event<'_>, quick_xml::Error> {
        self.reader.read_event()
    }

    fn decoder(&self) -> Decoder {
        self.reader.decoder()
    }

    fn buffer_position(&self) -> u64 {
        self.reader.buffer_position()
    }

    fn position(&mut self) -> (u64, u64) {
        // The reader's own slice is what it has not read.
        let read = self.rest.len() - self.reader.get_ref().len();
        let (read, rest) = self.rest.split_at(read);
        self.bytes += read.len() as u64;
        self.lines += line_breaks(read);
        self.rest = rest;
        if self.bytes == 0 {
            return (after_byte_order_mark(rest), 0);
        }
        (self.bytes, self.lines)
    }
}

/// Where the streaming loop is in its lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamState {
    /// Reading events; batches are emitted on threshold crossings.
    Running,
    /// Input exhausted (EOF or a stop-path match). Emitting each table's
    /// remaining rows in config order, resuming at `next_table`.
    Draining { next_table: usize },
    /// Everything emitted, or an error was yielded. Only `None` from here.
    Done,
}

/// Incremental XML → Arrow parse: an iterator of [`TableBatch`]es with
/// bounded memory.
///
/// Created by [`Parser::parse_batches`] / [`Parser::parse_batches_slice`], or
/// by [`Parser::into_batches`] when the stream needs to outlive the binding the
/// parser is in; see [`Parser::parse_batches`] for the yielded guarantees.
///
/// The stream holds its own handle on the compiled parser, so one [`Parser`]
/// can serve any number of concurrent streams and none of them keeps the
/// original binding alive.
///
/// The iterator is fused: after `None` — or after yielding an `Err` — it
/// only returns `None`.
///
/// # An error invalidates the batches already yielded
///
/// Because batches are handed out as they fill, a failure detected later in
/// the document — a malformed value, or an
/// [`Error::TruncatedInput`](crate::errors::Error) raised at EOF — arrives
/// *after* the consumer already holds earlier batches. Those batches are not
/// wrong in themselves, but they are an incomplete view of the document.
///
/// Treat any `Err` from this iterator as invalidating the whole stream, not as
/// one bad batch to skip: discard what you have accumulated, or stage it
/// somewhere you can roll back. The collect-everything entry points
/// ([`Parser::parse`], [`Parser::parse_slice`]) do not have this problem —
/// they return either every batch or an error.
// `Iterator`'s own `#[must_use]` does not carry over to a concrete named type,
// so without this `parser.parse_batches(reader, options);` compiles and parses
// nothing at all — silently, since the work is entirely lazy.
#[must_use = "a BatchStream is lazy — dropping it without iterating parses nothing"]
pub struct BatchStream<'p, S> {
    /// Owned, so the stream can outlive the binding it was created from. The
    /// `'p` parameter is retained for source compatibility and no longer
    /// reflects a real borrow — see `_parser_lifetime`.
    parser: Parser,
    source: S,
    /// Copy of the reader's decoder, read once — the encoding cannot change
    /// once parsing begins (mirrors the collect-everything loops).
    decoder: Decoder,
    engine: Engine,
    state: StreamState,
    /// The stream holds its `Parser` by value, so nothing here borrows. The
    /// lifetime survives only because it is part of the published type, and
    /// removing it would break every caller that names the type; the borrowing
    /// constructors still tie it to the parser they were given, which is
    /// strictly more restrictive than reality and therefore always sound. It
    /// goes away in the next major release.
    _parser_lifetime: PhantomData<&'p Parser>,
}

impl<'p, S: EventSource> BatchStream<'p, S> {
    fn new(parser: Parser, source: S, options: BatchOptions) -> Self {
        let decoder = source.decoder();
        let mut engine = Engine::new(
            Arc::clone(&parser.inner.plan),
            options.max_rows_per_batch,
            options.max_bytes_per_batch,
        );
        if parser.inner.plan.mapped.is_some() {
            engine.start_document_mapped();
        }
        Self {
            source,
            decoder,
            engine,
            state: StreamState::Running,
            parser,
            _parser_lifetime: PhantomData,
        }
    }

    /// Flushes `table_idx`'s accumulated rows into a [`TableBatch`].
    ///
    /// `more_rows_expected` distinguishes a threshold flush, where the table
    /// will keep accumulating and so wants its buffers sized, from the final
    /// drain, where reserving would allocate for rows that never arrive.
    fn flush_table(&mut self, table_idx: usize, more_rows_expected: bool) -> Result<TableBatch> {
        let batch = self.engine.flush(table_idx, more_rows_expected)?;
        Ok(TableBatch {
            table: Arc::clone(&self.parser.inner.plan.tables[table_idx].name),
            batch,
        })
    }

    fn flush_full_table(&mut self, table_idx: usize) -> Result<TableBatch> {
        let item = self.flush_table(table_idx, true);
        if item.is_err() {
            self.state = StreamState::Done;
        }
        item
    }

    #[inline(never)]
    fn note_position(&mut self) {
        let (byte, lines) = self.source.position();
        self.engine.set_position(byte, lines);
    }

    /// Yields the next non-empty leftover table during the drain phase,
    /// advancing to `Done` when none remain.
    fn drain_next(&mut self) -> Option<Result<TableBatch>> {
        let StreamState::Draining { next_table } = self.state else {
            return None;
        };
        // Tables without rows are skipped, so a batch always has at least one.
        if let Some(table_idx) = self.engine.next_table_with_rows(next_table) {
            self.state = StreamState::Draining {
                next_table: table_idx + 1,
            };
            let item = self.flush_table(table_idx, false);
            if item.is_err() {
                self.state = StreamState::Done;
            }
            return Some(item);
        }
        self.state = StreamState::Done;
        // Every row has been emitted, so this is the streaming counterpart of
        // the check in `Engine::finish`. Batches already yielded stay
        // valid: the error says the *config* did not match the document, not
        // that the rows are wrong.
        self.engine.check_unmatched().err().map(Err)
    }
}

impl<'p, S: EventSource> Iterator for BatchStream<'p, S> {
    type Item = Result<TableBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        // Under the version 2 rules one step can fill several tables. The rest
        // of them go out before the next step.
        if self.state != StreamState::Done
            && let Some(table_idx) = self.engine.take_full_table()
        {
            return Some(self.flush_full_table(table_idx));
        }
        // From here on it is noted after each step, so that version 1 does not
        // have to ask for every event.
        if self.engine.tracks_position() {
            self.note_position();
        }
        loop {
            match self.state {
                StreamState::Done => return None,
                StreamState::Draining { .. } => return self.drain_next(),
                StreamState::Running => {
                    let event = match self.source.read_event() {
                        Ok(event) => event,
                        Err(e) => {
                            self.state = StreamState::Done;
                            return Some(Err(Error::from_reader(e)));
                        }
                    };
                    // Runtime dispatch on `reads_attributes` where the collect
                    // loops monomorphize: one perfectly-predicted branch per
                    // event buys a single public stream type per source.
                    // Keep the surrounding read/Break discipline in lockstep
                    // with `process_xml_events` / `process_xml_events_slice`.
                    let plan = &self.parser.inner.plan;
                    let handled = if let Some(mapped) = &plan.mapped {
                        let tracks_position = mapped.tracks_position;
                        let handled = step_mapped(event, self.decoder, &mut self.engine);
                        if tracks_position && handled.is_ok() {
                            self.note_position();
                        }
                        handled
                    } else if plan.options.reads_attributes {
                        handle_event::<true, false>(event, self.decoder, &mut self.engine)
                    } else {
                        handle_event::<false, false>(event, self.decoder, &mut self.engine)
                    };
                    let action = match handled {
                        Ok(action) => action,
                        Err(e) => {
                            self.state = StreamState::Done;
                            // Same once-per-parse annotation as `run_parse`:
                            // the source is still parked at the failing event.
                            return Some(Err(e.with_position(self.source.buffer_position())));
                        }
                    };
                    // Transition on Break *before* emitting a pending flush:
                    // a stop-path close can both finalize a row (tripping a
                    // threshold) and end the parse. The flushed batch goes
                    // out now; the next call continues draining.
                    if action == LoopAction::Break {
                        self.state = StreamState::Draining { next_table: 0 };
                    }
                    if let Some(table_idx) = self.engine.take_full_table() {
                        return Some(self.flush_full_table(table_idx));
                    }
                }
            }
        }
    }
}

impl<'p, S: EventSource> FusedIterator for BatchStream<'p, S> {}

/// Manual `Debug` (rather than derive) so it exists for every source type —
/// `Reader<R>` internals aren't `Debug` — and so users can `unwrap`/`expect`
/// on `Result`s containing the stream in tests.
impl<S> std::fmt::Debug for BatchStream<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchStream")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// A [`RecordBatchReader`] over the single output table of a config.
///
/// Created by [`Parser::parse_single_table`] /
/// [`Parser::parse_single_table_slice`]. Yields the table's batches in row
/// order; [`RecordBatchReader::schema`] returns the same `Arc<Schema>` every
/// batch carries, available before the first byte is parsed.
///
/// Errors surface as `ArrowError` (the trait's error type): native Arrow
/// errors pass through, everything else wraps as
/// `ArrowError::ExternalError` with this crate's [`Error`] as the source.
// Lazy like [`BatchStream`]. The enclosing `Result` already carries a
// `must_use`, but that only catches discarding the whole call — this also
// catches `parser.parse_single_table(..).unwrap();`, which throws the reader
// away after successfully building it.
#[must_use = "a SingleTableReader is lazy — dropping it without iterating parses nothing"]
pub struct SingleTableReader<'p, S> {
    schema: SchemaRef,
    stream: BatchStream<'p, S>,
}

impl<'p, S: EventSource> Iterator for SingleTableReader<'p, S> {
    type Item = std::result::Result<RecordBatch, arrow::error::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        // The stream can only ever yield the one output table (structural
        // tables never emit), so no name filtering is needed.
        match self.stream.next()? {
            Ok(table_batch) => Some(Ok(table_batch.batch)),
            Err(Error::Arrow(e)) => Some(Err(e)),
            Err(e) => Some(Err(arrow::error::ArrowError::ExternalError(Box::new(e)))),
        }
    }
}

impl<'p, S: EventSource> FusedIterator for SingleTableReader<'p, S> {}

impl<'p, S: EventSource> RecordBatchReader for SingleTableReader<'p, S> {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Manual `Debug` for the same reasons as [`BatchStream`]'s — and because
/// `Result<SingleTableReader, _>::unwrap_err()` in caller tests requires it.
impl<S> std::fmt::Debug for SingleTableReader<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SingleTableReader")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::config::Config;
    use crate::config_from_yaml;
    use crate::errors::ParseKind;
    use approx::abs_diff_eq;
    use arrow::array::{
        Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
        Int64Array, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use arrow::datatypes::DataType;
    use rstest::rstest;

    /// `Parser::new(config)?.parse(reader)` in a single call.
    ///
    /// The deprecated `parse_xml` free function did exactly this. The unit
    /// tests do hundreds of one-shot parses, so they keep the terse shape
    /// locally while the public API stays `Parser`-first.
    fn parse_document(
        reader: impl BufRead,
        config: &Config,
    ) -> Result<IndexMap<String, RecordBatch>> {
        Parser::new(config)?.parse(reader)
    }

    /// Parse XML from a string using an inline YAML config.
    /// Panics on error -- intended for tests with known-good inputs.
    fn parse(xml: &str, yaml_config: &str) -> IndexMap<String, RecordBatch> {
        let config = config_from_yaml!(yaml_config);
        parse_document(xml.as_bytes(), &config).unwrap()
    }

    macro_rules! assert_array_values {
        ($batch:expr, $column_name:expr, $expected_values:expr, $array_type:ty) => {{
            let array = $batch
                .column_by_name($column_name)
                .unwrap_or_else(|| panic!("Column '{}' not found in batch", $column_name))
                .as_any()
                .downcast_ref::<$array_type>()
                .unwrap_or_else(|| {
                    panic!(
                        "Column '{}' could not be downcast to {}",
                        $column_name,
                        stringify!($array_type)
                    )
                });
            assert_eq!(
                array.len(),
                $expected_values.len(),
                "Array length mismatch for column '{}'",
                $column_name
            );
            for (i, expected) in $expected_values.iter().enumerate() {
                assert_eq!(
                    array.value(i),
                    *expected,
                    "Value mismatch at index {} for column '{}'",
                    i,
                    $column_name
                );
            }
        }};
    }

    macro_rules! assert_array_values_option {
        ($batch:expr, $column_name:expr, $expected_values:expr, $array_type:ty) => {{
            let array = $batch
                .column_by_name($column_name)
                .unwrap_or_else(|| panic!("Column '{}' not found in batch", $column_name))
                .as_any()
                .downcast_ref::<$array_type>()
                .unwrap_or_else(|| {
                    panic!(
                        "Column '{}' could not be downcast to {}",
                        $column_name,
                        stringify!($array_type)
                    )
                });
            assert_eq!(
                array.len(),
                $expected_values.len(),
                "Array length mismatch for column '{}'",
                $column_name
            );
            for (i, expected) in $expected_values.iter().enumerate() {
                match expected {
                    Some(val) => assert_eq!(
                        array.value(i),
                        *val,
                        "Value mismatch at index {} for column '{}'",
                        i,
                        $column_name
                    ),
                    None => assert!(
                        array.is_null(i),
                        "Expected null at index {} for column '{}'",
                        i,
                        $column_name
                    ),
                }
            }
        }};
    }

    macro_rules! assert_array_approx_values {
        ($batch:expr, $column_name:expr, $expected_values:expr, $array_type:ty, $tolerance:expr) => {{
            let array = $batch
                .column_by_name($column_name)
                .unwrap_or_else(|| panic!("Column '{}' not found in batch", $column_name))
                .as_any()
                .downcast_ref::<$array_type>()
                .unwrap_or_else(|| {
                    panic!(
                        "Column '{}' could not be downcast to {}",
                        $column_name,
                        stringify!($array_type)
                    )
                });
            assert_eq!(
                array.len(),
                $expected_values.len(),
                "Array length mismatch for column '{}'",
                $column_name
            );
            for (i, expected) in $expected_values.iter().enumerate() {
                assert!(
                    abs_diff_eq!(array.value(i), *expected, epsilon = $tolerance),
                    "Value mismatch at index {} for column '{}': expected {}, got {}",
                    i,
                    $column_name,
                    expected,
                    array.value(i)
                );
            }
        }};
    }

    macro_rules! assert_array_approx_values_option {
        ($batch:expr, $column_name:expr, $expected_values:expr, $array_type:ty, $tolerance:expr) => {{
            let array = $batch
                .column_by_name($column_name)
                .unwrap_or_else(|| panic!("Column '{}' not found in batch", $column_name))
                .as_any()
                .downcast_ref::<$array_type>()
                .unwrap_or_else(|| {
                    panic!(
                        "Column '{}' could not be downcast to {}",
                        $column_name,
                        stringify!($array_type)
                    )
                });
            assert_eq!(
                array.len(),
                $expected_values.len(),
                "Array length mismatch for column '{}'",
                $column_name
            );
            for (i, expected) in $expected_values.iter().enumerate() {
                match expected {
                    Some(val) => assert!(
                        abs_diff_eq!(array.value(i), *val, epsilon = $tolerance),
                        "Value mismatch at index {} for column '{}': expected {}, got {}",
                        i,
                        $column_name,
                        val,
                        array.value(i)
                    ),
                    None => assert!(
                        array.is_null(i),
                        "Expected null at index {} for column '{}'",
                        i,
                        $column_name
                    ),
                }
            }
        }};
    }

    #[test]
    fn test_multiple_nested_tables_parsed_correctly() {
        let record_batches = parse(
            r#"
            <?xml version="1.0" encoding="UTF-8"?>
            <data>
              <dataset>
                <table>
                  <item>
                    <name>Item 1</name>
                    <value>10.5</value>
                  </item>
                  <item>
                    <name>Item 2</name>
                    <value>20.5</value>
                  </item>
                </table>
                <table>
                  <item>
                    <name>Item 3</name>
                    <value>30.5</value>
                  </item>
                </table>
              </dataset>
            </data>
            "#,
            r#"
            tables:
                - name: tables
                  xml_path: /data/dataset
                  levels:
                    - table
                  fields: []
                - name: items
                  xml_path: /data/dataset/table
                  levels:
                    - table
                    - item
                  fields:
                    - name: name
                      xml_path: /data/dataset/table/item/name
                      data_type: Utf8
                    - name: value
                      xml_path: /data/dataset/table/item/value
                      data_type: Float64
            "#,
        );

        // Tables table has no fields so not in output
        let items_batch = record_batches.get("items").unwrap();
        assert_eq!(items_batch.num_rows(), 3);
        assert_array_values!(items_batch, "<table>", vec![0u32, 0, 1], UInt32Array);
        assert_array_values!(items_batch, "<item>", vec![0u32, 1, 0], UInt32Array);
        assert_array_values!(
            items_batch,
            "name",
            vec!["Item 1", "Item 2", "Item 3"],
            StringArray
        );
        assert_array_values!(items_batch, "value", vec![10.5, 20.5, 30.5], Float64Array);
    }

    #[test]
    fn test_stop_at_paths_extracts_header_only() {
        let xml_content = r#"
        <report>
            <header>
                <title>Header Title</title>
                <created_by>Unit Test</created_by>
            </header>
            <data>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </data>
        </report>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
                stop_at_paths:
                    - /report/header
            tables:
                - name: header
                  xml_path: /report
                  levels: [header]
                  fields:
                    - name: title
                      xml_path: /report/header/title
                      data_type: Utf8
                    - name: created_by
                      xml_path: /report/header/created_by
                      data_type: Utf8
                - name: data
                  xml_path: /report/data
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /report/data/item/value
                      data_type: Int32
            "#,
        );

        let header_batch = record_batches.get("header").unwrap();
        assert_eq!(header_batch.num_rows(), 1);
        assert_array_values!(header_batch, "title", vec!["Header Title"], StringArray);
        assert_array_values!(header_batch, "created_by", vec!["Unit Test"], StringArray);

        let data_batch = record_batches.get("data").unwrap();
        assert_eq!(data_batch.num_rows(), 0);
    }

    #[test]
    fn test_multiple_tables_parsed_correctly() {
        let xml_content = r#"
        <?xml version="1.0" encoding="UTF-8"?>
        <root>
            <items>
                <item>
                    <name>Item 1</name>
                    <value>10.5</value>
                </item>
                <item>
                    <name>Item 2</name>
                    <value>20.5</value>
                </item>
            </items>
            <metadata>
                <version>1.0</version>
            </metadata>
        </root>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /root/items
                  levels:
                    - item
                  fields:
                    - name: name
                      xml_path: /root/items/item/name
                      data_type: Utf8
                    - name: value
                      xml_path: /root/items/item/value
                      data_type: Float64
                - name: metadata
                  xml_path: /root/metadata
                  levels: []
                  fields:
                    - name: version
                      xml_path: /root/metadata/version
                      data_type: Utf8
            "#,
        );

        assert_eq!(record_batches.len(), 2);

        // Check items table
        let items_batch = record_batches.get("items").unwrap();
        assert_eq!(items_batch.num_rows(), 2);
        assert_array_values!(items_batch, "<item>", vec![0u32, 1], UInt32Array);
        assert_array_values!(items_batch, "name", vec!["Item 1", "Item 2"], StringArray);
        assert_array_values!(items_batch, "value", vec![10.5, 20.5], Float64Array);

        // Check metadata table
        let metadata_batch = record_batches.get("metadata").unwrap();
        assert_eq!(metadata_batch.num_rows(), 1);
        assert_array_values!(metadata_batch, "version", vec!["1.0"], StringArray);
    }

    #[test]
    // 3.14 and 2.718… are arbitrary fixture values, not approximations of π/e.
    #[allow(clippy::approx_constant)]
    fn test_all_numeric_dtypes_parsed_correctly() {
        let xml_content = r#"
        <data>
            <row>
                <int8>-128</int8>
                <uint8>255</uint8>
                <int16>-32768</int16>
                <uint16>65535</uint16>
                <int32>-2147483648</int32>
                <uint32>4294967295</uint32>
                <int64>-9223372036854775808</int64>
                <uint64>18446744073709551615</uint64>
                <float32>3.14</float32>
                <float64>2.718281828459045</float64>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: numbers
                  xml_path: /data
                  levels:
                    - row
                  fields:
                    - name: int8
                      xml_path: /data/row/int8
                      data_type: Int8
                    - name: uint8
                      xml_path: /data/row/uint8
                      data_type: UInt8
                    - name: int16
                      xml_path: /data/row/int16
                      data_type: Int16
                    - name: uint16
                      xml_path: /data/row/uint16
                      data_type: UInt16
                    - name: int32
                      xml_path: /data/row/int32
                      data_type: Int32
                    - name: uint32
                      xml_path: /data/row/uint32
                      data_type: UInt32
                    - name: int64
                      xml_path: /data/row/int64
                      data_type: Int64
                    - name: uint64
                      xml_path: /data/row/uint64
                      data_type: UInt64
                    - name: float32
                      xml_path: /data/row/float32
                      data_type: Float32
                    - name: float64
                      xml_path: /data/row/float64
                      data_type: Float64
            "#,
        );

        let batch = record_batches.get("numbers").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "int8", vec![-128i8], Int8Array);
        assert_array_values!(batch, "uint8", vec![255u8], UInt8Array);
        assert_array_values!(batch, "int16", vec![-32768i16], Int16Array);
        assert_array_values!(batch, "uint16", vec![65535u16], UInt16Array);
        assert_array_values!(batch, "int32", vec![-2147483648i32], Int32Array);
        assert_array_values!(batch, "uint32", vec![4294967295u32], UInt32Array);
        assert_array_values!(batch, "int64", vec![-9223372036854775808i64], Int64Array);
        assert_array_values!(batch, "uint64", vec![18446744073709551615u64], UInt64Array);
        assert_array_approx_values!(batch, "float32", vec![3.14f32], Float32Array, 0.001);
        assert_array_approx_values!(
            batch,
            "float64",
            vec![2.718281828459045f64],
            Float64Array,
            0.0000000001
        );
    }

    #[test]
    fn test_xml_entities_unescaped_in_text() {
        let xml_content = r#"<data><row><text>&lt;hello&gt; &amp; "world"</text></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: text_table
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: text
                      xml_path: /data/row/text
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("text_table").unwrap();
        assert_array_values!(batch, "text", vec!["<hello> & \"world\""], StringArray);
    }

    #[test]
    fn test_empty_input_returns_empty_batch() {
        let xml_content = r#"<data></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: empty_table
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("empty_table").unwrap();
        assert_eq!(batch.num_rows(), 0);
    }

    #[test]
    fn test_scale_and_offset_applied_to_float64() {
        let xml_content = r#"
        <data>
            <row><value>100</value></row>
            <row><value>200</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 0.1
                      offset: 10.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        // value = value * scale + offset = 100 * 0.1 + 10 = 20, 200 * 0.1 + 10 = 30
        assert_array_approx_values!(batch, "value", vec![20.0, 30.0], Float64Array, 0.001);
    }

    #[test]
    fn test_scale_and_offset_applied_to_float32() {
        let xml_content = r#"
        <data>
            <row><value>100</value></row>
            <row><value>200</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 0.1
                      offset: 10.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![20.0f32, 30.0f32], Float32Array, 0.001);
    }

    #[test]
    fn test_multiple_attributes_parsed_correctly() {
        let xml_content = r#"
        <data>
            <item id="1" name="First" type="A">Content 1</item>
            <item id="2" name="Second" type="B">Content 2</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
                    - name: type
                      xml_path: /data/item/@type
                      data_type: Utf8
                    - name: content
                      xml_path: /data/item
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "id", vec![1i32, 2], Int32Array);
        assert_array_values!(batch, "name", vec!["First", "Second"], StringArray);
        assert_array_values!(batch, "type", vec!["A", "B"], StringArray);
        assert_array_values!(
            batch,
            "content",
            vec!["Content 1", "Content 2"],
            StringArray
        );
    }

    #[test]
    fn test_validate_attributes_false_still_parses_attributes() {
        // Disabling quick-xml's duplicate-attribute check (the N2 fast path)
        // must not change how well-formed attributes are read.
        let xml_content = r#"
        <data>
            <item id="1" name="First">Content 1</item>
            <item id="2" name="Second">Content 2</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
                validate_attributes: false
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "id", vec![1i32, 2], Int32Array);
        assert_array_values!(batch, "name", vec!["First", "Second"], StringArray);
    }

    #[test]
    fn test_validate_attributes_false_tolerates_duplicate_attribute() {
        // With the check disabled, a duplicated attribute is no longer a
        // hard error. quick-xml yields both, and our accumulator appends —
        // documenting the (intentionally unguarded) trusted-input behavior.
        let xml_content = r#"<data><item name="a" name="b"/></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
                validate_attributes: false
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 1);
        // Both attribute values are concatenated rather than rejected.
        assert_array_values!(batch, "name", vec!["ab"], StringArray);
    }

    const ID_OF_P: &str = r#"
        tables:
            - name: t
              xml_path: /d
              levels: []
              fields:
                - {name: id, xml_path: /d/r/p/@id, data_type: Int32, nullable: true}
    "#;

    /// With both settings of `validate_attributes`, because only the very same
    /// attribute written twice is what that option is about.
    #[rstest]
    #[case::on_a_repeated_element(r#"<p id="1"/><p id="2"/>"#)]
    #[case::again_but_empty(r#"<p id="1"/><p id=""/>"#)]
    #[case::with_another_prefix(r#"<p id="1" x:id="2"/>"#)]
    #[case::with_two_prefixes(r#"<p y:id="1" x:id="2"/>"#)]
    #[case::written_twice_on_the_second_element(r#"<p id="1"/><p id="2" x:id="3"/>"#)]
    fn a_second_attribute_value_in_a_row_is_an_error(
        #[case] row: &str,
        #[values(true, false)] validate_attributes: bool,
    ) {
        let xml = format!(r#"<d xmlns:x="u" xmlns:y="w"><r>{row}</r></d>"#);
        let mut config = Config::from_yaml_str(ID_OF_P).unwrap();
        config.parser_options.validate_attributes = validate_attributes;
        let error = parse_document(xml.as_bytes(), &config).unwrap_err();
        let Error::ParseError { value, kind, .. } = &error else {
            panic!("expected a ParseError, got {error:?}");
        };
        assert!(matches!(kind, ParseKind::DuplicateValue));
        assert_eq!(value, "1");
        assert!(
            error.to_string().starts_with(
                "Duplicate value for field 'id' at path /d/r/p/@id: attribute appeared more than \
                 once in a single row (value already captured: '1')"
            ),
            "{error}"
        );
    }

    #[rstest]
    #[case::the_second_element_has_none(r#"<p id="2"/><p/>"#)]
    #[case::the_first_is_empty(r#"<p id=""/><p id="2"/>"#)]
    #[case::one_per_row(r#"<p id="2"/></r><r><p id="2"/>"#)]
    #[case::a_prefix_declared_with_the_name(r#"<p id="2" xmlns:id="u"/>"#)]
    #[case::the_same_but_declared_first(r#"<p xmlns:id="u" id="2"/>"#)]
    fn a_single_attribute_value_in_a_row_is_read(#[case] row: &str) {
        let xml = format!("<d><r>{row}</r></d>");
        let batches = parse(&xml, ID_OF_P);
        let ids = batches["t"].column(0);
        let ids = ids.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.null_count(), 0);
        assert!(!ids.is_empty() && ids.values().iter().all(|&id| id == 2));
    }

    #[test]
    fn an_attribute_of_a_scope_without_rows_does_not_reach_the_next_scope() {
        // The ids of the first two used to end up in the row of the third.
        let config = r#"
            tables:
                - name: t
                  xml_path: /d/c
                  levels: []
                  fields:
                    - {name: id, xml_path: /d/c/@id, data_type: Int32, nullable: true}
                    - {name: v, xml_path: /d/c/r/v, data_type: Int32}
        "#;
        let row = "<r><v>7</v></r>";
        let id_of_row = |document: &str| {
            let batches = parse(document, config);
            let ids = batches["t"].column(0);
            let ids = ids.as_any().downcast_ref::<Int32Array>().unwrap();
            ids.iter().collect::<Vec<_>>()
        };
        let document = format!(r#"<d><c id="1"/><c id="2"></c><c id="3">{row}</c></d>"#);
        assert_eq!(id_of_row(&document), [Some(3)]);
        let document = format!(r#"<d><c id="1"/><c>{row}</c></d>"#);
        assert_eq!(id_of_row(&document), [None]);
        assert_eq!(id_of_row(r#"<d><c id="1"/><c id="2"/></d>"#), []);

        let twice = format!(r#"<d xmlns:x="u"><c id="1" x:id="2">{row}</c></d>"#);
        let error = parse_document(twice.as_bytes(), &config_from_yaml!(config)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("attribute appeared more than once")
        );
    }

    #[test]
    fn a_prefix_declaration_is_not_an_attribute_unless_names_are_literal() {
        let xml = r#"<d><r><p xmlns:id="7"/></r></d>"#;
        let batches = parse(xml, ID_OF_P);
        assert_eq!(batches["t"].column(0).null_count(), 1);

        let literal = ID_OF_P.replace("@id", "@xmlns:id");
        let mut config = Config::from_yaml_str(&literal).unwrap();
        config.parser_options.strip_namespaces = false;
        let batches = parse_document(xml.as_bytes(), &config).unwrap();
        let ids = batches["t"].column(0);
        let ids = ids.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.values(), &[7]);
    }

    #[test]
    fn test_three_level_nesting_produces_parent_indices() {
        let xml_content = r#"
        <root>
            <group>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </group>
            <group>
                <item><value>3</value></item>
                <item><value>4</value></item>
                <item><value>5</value></item>
            </group>
            <group>
                <item><value>6</value></item>
            </group>
        </root>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: groups
                  xml_path: /root
                  levels: [group]
                  fields: []
                - name: items
                  xml_path: /root/group
                  levels: [group, item]
                  fields:
                    - name: value
                      xml_path: /root/group/item/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("items").unwrap();

        assert_eq!(batch.num_rows(), 6);

        // Each item's <group> index should reflect which group it belongs to,
        // not reset to 0 for every new group.
        assert_array_values!(batch, "<group>", vec![0u32, 0, 1, 1, 1, 2], UInt32Array);
        assert_array_values!(batch, "<item>", vec![0u32, 1, 0, 1, 2, 0], UInt32Array);
        assert_array_values!(batch, "value", vec![1i32, 2, 3, 4, 5, 6], Int32Array);
    }

    #[test]
    fn test_deeply_nested_structure_parsed_correctly() {
        let xml_content = r#"
        <level1>
            <level2>
                <level3>
                    <level4>
                        <level5>
                            <row>
                                <value>42</value>
                            </row>
                        </level5>
                    </level4>
                </level3>
            </level2>
        </level1>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: deep
                  xml_path: /level1/level2/level3/level4/level5
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /level1/level2/level3/level4/level5/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("deep").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_deeply_nested_generic_paths_parsed_correctly() {
        let xml_content = r#"
        <level1>
            <level2>
                <level3>
                    <row>
                        <value>1</value>
                    </row>
                    <row>
                        <value>2</value>
                    </row>
                </level3>
                <level3>
                    <row>
                        <value>3</value>
                    </row>
                </level3>
            </level2>
            <level2>
                <level3>
                    <row>
                        <value>4</value>
                    </row>
                    <row>
                        <value>5</value>
                    </row>
                </level3>
            </level2>
        </level1>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: level2s
                  xml_path: /level1
                  levels: [level2]
                  fields: []
                - name: level3s
                  xml_path: /level1/level2
                  levels: [level2, level3]
                  fields: []
                - name: rows
                  xml_path: /level1/level2/level3
                  levels: [level2, level3, row]
                  fields:
                    - name: value
                      xml_path: /level1/level2/level3/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("rows").unwrap();
        assert_eq!(batch.num_rows(), 5);
        assert_array_values!(batch, "<level2>", vec![0u32, 0, 0, 1, 1], UInt32Array);
        assert_array_values!(batch, "<level3>", vec![0u32, 0, 1, 0, 0], UInt32Array);
        assert_array_values!(batch, "<row>", vec![0u32, 1, 0, 0, 1], UInt32Array);
        assert_array_values!(batch, "value", vec![1i32, 2, 3, 4, 5], Int32Array);
    }

    #[test]
    fn test_nested_rows_indexed_correctly() {
        let xml_content = r#"
        <data>
            <group>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </group>
            <group>
                <item><value>3</value></item>
            </group>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: groups
                  xml_path: /data
                  levels: [group]
                  fields: []
                - name: items
                  xml_path: /data/group
                  levels: [group, item]
                  fields:
                    - name: value
                      xml_path: /data/group/item/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_array_values!(batch, "<group>", vec![0u32, 0, 1], UInt32Array);
        assert_array_values!(batch, "<item>", vec![0u32, 1, 0], UInt32Array);
        assert_array_values!(batch, "value", vec![1i32, 2, 3], Int32Array);
    }

    #[test]
    fn test_empty_tags_produce_empty_strings() {
        let xml_content = r#"
        <data>
            <row>
                <value>1</value>
                <empty/>
            </row>
            <row>
                <value/>
                <empty>not empty</empty>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
                      nullable: true
                    - name: empty
                      xml_path: /data/row/empty
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        // A present element with no content is the empty string even when the
        // field is nullable; null is reserved for an absent element.
        assert_array_values_option!(batch, "value", vec![Some("1"), Some("")], StringArray);
        assert_array_values_option!(
            batch,
            "empty",
            vec![Some(""), Some("not empty")],
            StringArray
        );
    }

    #[test]
    fn test_boolean_valid_values_parsed() {
        let xml_content = r#"
        <data>
            <row><bool>true</bool></row>
            <row><bool>false</bool></row>
            <row><bool>1</bool></row>
            <row><bool>0</bool></row>
            <row><bool>yes</bool></row>
            <row><bool>no</bool></row>
            <row><bool>on</bool></row>
            <row><bool>off</bool></row>
            <row><bool>t</bool></row>
            <row><bool>f</bool></row>
            <row><bool>y</bool></row>
            <row><bool>n</bool></row>
            <row><bool> TrUe </bool></row>
            <row><bool> OFF </bool></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: bools
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: bool
                      xml_path: /data/row/bool
                      data_type: Boolean
            "#,
        );
        let batch = record_batches.get("bools").unwrap();
        assert_eq!(batch.num_rows(), 14);
        assert_array_values!(
            batch,
            "bool",
            vec![
                true, false, true, false, true, false, true, false, true, false, true, false, true,
                false
            ],
            BooleanArray
        );
    }

    #[test]
    fn test_boolean_invalid_value_returns_error() -> Result<()> {
        let xml_content = r#"
        <data>
            <row><bool>maybe</bool></row>
        </data>
        "#;

        let config = config_from_yaml!(
            r#"
            tables:
                - name: bools
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: bool
                      xml_path: /data/row/bool
                      data_type: Boolean
            "#
        );

        let result = parse_document(xml_content.as_bytes(), &config);
        assert!(result.is_err());
        let err = result.unwrap_err();
        match &err {
            Error::ParseError {
                value,
                kind: ParseKind::InvalidBoolean,
                ..
            } => {
                assert_eq!(value, "maybe");
                assert!(err.to_string().contains("boolean"));
            }
            other => panic!("Expected ParseError with InvalidBoolean, got {other:?}"),
        }

        Ok(())
    }

    #[test]
    fn test_boolean_missing_value_returns_error() -> Result<()> {
        let xml_content = r#"
        <data>
            <row><bool></bool></row>
            <row><bool>   </bool></row>
        </data>
        "#;

        // Non-nullable should fail
        let config = config_from_yaml!(
            r#"
            tables:
                - name: bools
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: bool
                      xml_path: /data/row/bool
                      data_type: Boolean
                      nullable: false
            "#
        );

        let result = parse_document(xml_content.as_bytes(), &config);
        assert!(result.is_err());

        // Nullable should succeed with nulls
        let config = config_from_yaml!(
            r#"
            tables:
                - name: bools
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: bool
                      xml_path: /data/row/bool
                      data_type: Boolean
                      nullable: true
            "#
        );

        let record_batches = parse_document(xml_content.as_bytes(), &config)?;
        let batch = record_batches.get("bools").unwrap();
        assert_array_values_option!(
            batch,
            "bool",
            vec![None::<bool>, None::<bool>],
            BooleanArray
        );

        Ok(())
    }

    #[rstest]
    #[case("Int32", "scale: 0.1")]
    #[case("Int16", "offset: 10.0")]
    #[case("Boolean", "scale: 0.1")]
    #[case("Utf8", "offset: 10.0")]
    fn test_unsupported_dtype_transform_returns_error(
        #[case] dtype: &str,
        #[case] transform: &str,
    ) {
        let yaml = format!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: {dtype}
                      {transform}
            "#
        );
        let config: Config = yaml_serde::from_str(&yaml).unwrap();
        assert!(
            config.validate().is_err(),
            "Expected validation error for {transform} on {dtype}"
        );
    }

    #[test]
    fn test_non_utf8_bytes_return_error() {
        let xml_content = r#"<data><row><value>Hello 世界 🌍</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: unicode
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("unicode").unwrap();
        assert_array_values!(batch, "value", vec!["Hello 世界 🌍"], StringArray);
    }

    #[test]
    fn test_attributes_on_empty_elements_parsed() {
        let xml_content = r#"
        <data>
            <item id="1" />
            <item id="2"></item>
            <item id="3">content</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
                    - name: content
                      xml_path: /data/item
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_array_values!(batch, "id", vec![1i32, 2, 3], Int32Array);
        assert_array_values_option!(
            batch,
            "content",
            vec![Some(""), Some(""), Some("content")],
            StringArray
        );
    }

    #[test]
    fn test_malformed_xml_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#
        );

        // Invalid value for Int32 should error
        let result = parse_document(
            "<data><row><value>not_a_number</value></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::ParseError { .. } => assert!(e.to_string().contains("not_a_number")),
            e => panic!("Expected ParseError, got {:?}", e),
        }
    }

    #[test]
    fn test_trim_text_option_strips_whitespace() -> Result<()> {
        let xml_content = r#"
        <data>
            <row>
                <value>   trimmed   </value>
            </row>
        </data>
        "#;

        // Without trim
        let config_no_trim = config_from_yaml!(
            r#"
            parser_options:
                trim_text: false
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#
        );

        let record_batches = parse_document(xml_content.as_bytes(), &config_no_trim)?;
        let batch = record_batches.get("test").unwrap();
        assert_array_values!(batch, "value", vec!["   trimmed   "], StringArray);

        // With trim
        let config_trim = config_from_yaml!(
            r#"
            parser_options:
                trim_text: true
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#
        );

        let record_batches = parse_document(xml_content.as_bytes(), &config_trim)?;
        let batch = record_batches.get("test").unwrap();
        assert_array_values!(batch, "value", vec!["trimmed"], StringArray);

        Ok(())
    }

    /// `trim_text` trims the value, not the events it arrives in. The reader
    /// splits text at every entity, comment, CDATA section and child element,
    /// so whitespace beside one of those is inside the value and stays.
    ///
    /// Only literal text is trimmed: whitespace the document spelled out, as
    /// CDATA or a character reference, was put there on purpose.
    #[rstest]
    #[case::entity("<v> x &amp; y </v>", "x & y")]
    #[case::only_entities("<v> &lt; &gt; </v>", "< >")]
    #[case::character_reference("<v>a &#66; c</v>", "a B c")]
    #[case::comment("<v> x<!-- c --> y </v>", "x y")]
    #[case::cdata_inside("<v> a <![CDATA[b]]> c </v>", "a b c")]
    #[case::cdata_edges_kept("<v>  <![CDATA[ a ]]>  </v>", " a ")]
    #[case::referenced_space_kept("<v>  &#32;a&#32;  </v>", " a ")]
    #[case::child_element("<v> x <b>ignored</b>y </v>", "x y")]
    #[case::line_breaks("<v>\n\ta &amp;\n\tb\r\n</v>", "a &\n\tb")]
    #[case::only_whitespace("<v> <!-- c --> </v>", "")]
    #[case::empty_cdata("<v> <![CDATA[]]> </v>", "")]
    #[case::blank_then_value("<v> </v><v> 2 </v>", "2")]
    fn test_trim_text_trims_the_assembled_value(#[case] element: &str, #[case] expected: &str) {
        // A second, plain row proves that held-back whitespace does not leak.
        let xml = format!("<data><row>{element}</row><row><v>z</v></row></data>");
        let yaml = r#"
            parser_options: {trim_text: true}
            tables:
                - name: t
                  xml_path: /data
                  levels: []
                  fields:
                    - {name: v, xml_path: /data/row/v, data_type: Utf8, nullable: true}
            "#;
        let config = config_from_yaml!(yaml);
        let parser = Parser::new(&config).unwrap();
        let buffered = parser.parse(xml.as_bytes()).unwrap();
        assert_eq!(buffered, parser.parse_slice(xml.as_bytes()).unwrap());
        let streamed: Vec<_> = parser
            .parse_batches(xml.as_bytes(), BatchOptions::default())
            .map(|batch| batch.unwrap().batch)
            .collect();
        assert_eq!(streamed, [buffered["t"].clone()]);
        assert_array_values!(buffered["t"], "v", vec![expected, "z"], StringArray);
    }

    /// Trimmed whitespace is not part of the value, so it does not count
    /// against `max_value_bytes`; whitespace kept inside the value does.
    #[rstest]
    #[case("<v>    ab    </v>", true)]
    #[case("<v>a &#98;</v>", true)]
    #[case("<v>a     &#98;</v>", false)]
    fn test_trim_text_and_max_value_bytes(#[case] element: &str, #[case] fits: bool) {
        let xml = format!("<data><row>{element}</row></data>");
        let config = config_from_yaml!(
            r#"
            parser_options: {trim_text: true, max_value_bytes: 3}
            tables:
                - name: t
                  xml_path: /data
                  levels: []
                  fields:
                    - {name: v, xml_path: /data/row/v, data_type: Utf8}
            "#
        );
        let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
        match result {
            Ok(_) => assert!(fits),
            Err(Error::ValueTooLarge { .. }) => assert!(!fits),
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    #[rstest]
    #[case("128", "Int8")]
    #[case("256", "UInt8")]
    #[case("32768", "Int16")]
    #[case("-32769", "Int16")]
    #[case("65536", "UInt16")]
    #[case("4294967296", "UInt32")]
    #[case("9223372036854775808", "Int64")]
    #[case("18446744073709551616", "UInt64")]
    fn test_numeric_overflow_returns_error(#[case] value: &str, #[case] dtype: &str) {
        let xml_content = format!("<data><row><value>{value}</value></row></data>");
        let yaml_config = format!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: {dtype}
            "#
        );
        let config: Config = yaml_serde::from_str(&yaml_config).unwrap();
        let result = parse_document(xml_content.as_bytes(), &config);
        assert!(
            result.is_err(),
            "Expected overflow error for {value} as {dtype}"
        );
    }

    #[test]
    fn test_int64_max_boundary_parsed_correctly() -> Result<()> {
        let xml_content = r#"<data><row><value>9223372036854775807</value></row></data>"#;

        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int64
            "#
        );

        let record_batches = parse_document(xml_content.as_bytes(), &config)?;
        let batch = record_batches.get("test").unwrap();
        assert_array_values!(batch, "value", vec![i64::MAX], Int64Array);

        Ok(())
    }

    #[test]
    fn test_scale_and_offset_with_negative_values() {
        let xml_content = r#"
        <data>
            <row><value>-100</value></row>
            <row><value>0</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: -0.5
                      offset: -10.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        // value = value * scale + offset = -100 * -0.5 + -10 = 40, 0 * -0.5 + -10 = -10
        assert_array_approx_values!(batch, "value", vec![40.0, -10.0], Float64Array, 0.001);
    }

    #[test]
    fn test_all_null_values_produce_null_arrays() {
        let xml_content = r#"
        <data>
            <row></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: nulls
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: int_val
                      xml_path: /data/row/int_val
                      data_type: Int32
                      nullable: true
                    - name: float_val
                      xml_path: /data/row/float_val
                      data_type: Float64
                      nullable: true
                    - name: str_val
                      xml_path: /data/row/str_val
                      data_type: Utf8
                      nullable: true
                    - name: bool_val
                      xml_path: /data/row/bool_val
                      data_type: Boolean
                      nullable: true
            "#,
        );
        let batch = record_batches.get("nulls").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values_option!(batch, "int_val", vec![None::<i32>], Int32Array);
        assert_array_approx_values_option!(
            batch,
            "float_val",
            vec![None::<f64>],
            Float64Array,
            0.001
        );
        assert_array_values_option!(batch, "str_val", vec![None::<&str>], StringArray);
        assert_array_values_option!(batch, "bool_val", vec![None::<bool>], BooleanArray);
    }

    #[test]
    fn test_mixed_null_and_valid_values_parsed() {
        let xml_content = r#"
        <data>
            <row><value>10</value></row>
            <row></row>
            <row><value>30</value></row>
            <row></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: mixed
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("mixed").unwrap();
        assert_eq!(batch.num_rows(), 4);
        assert_array_values_option!(
            batch,
            "value",
            vec![Some(10i32), None, Some(30), None],
            Int32Array
        );
    }

    #[test]
    fn test_all_nullable_types_with_null_values() {
        let xml_content = r#"
        <data>
            <row>
                <int8></int8>
                <uint8></uint8>
                <int16></int16>
                <uint16></uint16>
                <int32></int32>
                <uint32></uint32>
                <int64></int64>
                <uint64></uint64>
                <float32></float32>
                <float64></float64>
                <bool></bool>
                <str></str>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: all_nulls
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: int8
                      xml_path: /data/row/int8
                      data_type: Int8
                      nullable: true
                    - name: uint8
                      xml_path: /data/row/uint8
                      data_type: UInt8
                      nullable: true
                    - name: int16
                      xml_path: /data/row/int16
                      data_type: Int16
                      nullable: true
                    - name: uint16
                      xml_path: /data/row/uint16
                      data_type: UInt16
                      nullable: true
                    - name: int32
                      xml_path: /data/row/int32
                      data_type: Int32
                      nullable: true
                    - name: uint32
                      xml_path: /data/row/uint32
                      data_type: UInt32
                      nullable: true
                    - name: int64
                      xml_path: /data/row/int64
                      data_type: Int64
                      nullable: true
                    - name: uint64
                      xml_path: /data/row/uint64
                      data_type: UInt64
                      nullable: true
                    - name: float32
                      xml_path: /data/row/float32
                      data_type: Float32
                      nullable: true
                    - name: float64
                      xml_path: /data/row/float64
                      data_type: Float64
                      nullable: true
                    - name: bool
                      xml_path: /data/row/bool
                      data_type: Boolean
                      nullable: true
                    - name: str
                      xml_path: /data/row/str
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("all_nulls").unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn test_empty_vs_missing_nullable_element() {
        let xml_content = r#"
        <data>
            <row><value></value></row>
            <row></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        // An empty element is present with no content — the empty string
        // (XML 1.0 §3.1, XPath string-value) — while a missing element is
        // absent, which is what null means.
        assert_array_values_option!(batch, "value", vec![Some(""), None], StringArray);
    }

    /// Every spelling of "element present, no character content" is the same
    /// value: the empty string. The CDATA case used to yield `""` while
    /// `<v></v>` yielded null, though the two have identical content; and with
    /// `trim_text` a whitespace-only element trims to nothing, so it joins them.
    #[rstest]
    #[case::start_end_tags("<v></v>", false)]
    #[case::self_closing("<v/>", false)]
    #[case::empty_cdata("<v><![CDATA[]]></v>", false)]
    #[case::only_an_unconfigured_child("<v><x>ignored</x></v>", false)]
    #[case::whitespace_trimmed("<v>   </v>", true)]
    #[case::start_end_tags_trimmed("<v></v>", true)]
    fn test_present_empty_element_is_empty_string(#[case] element: &str, #[case] trim: bool) {
        let xml = format!("<data><row>{element}</row><row/></data>");
        let yaml = format!(
            r#"
            parser_options:
                trim_text: {trim}
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
                      nullable: true
            "#
        );
        let record_batches = parse(&xml, &yaml);
        let batch = record_batches.get("t").unwrap();
        // The second row has no <v> at all, which stays null: presence is
        // per row, not sticky across rows.
        assert_array_values_option!(batch, "v", vec![Some(""), None], StringArray);
    }

    #[test]
    fn test_empty_element_and_empty_attribute_agree() {
        // Both are a present item with an empty value. The attribute already
        // yielded "" — the element now matches it.
        let xml = r#"<data><row a=""><v></v></row></data>"#;
        let record_batches = parse(
            xml,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: a
                      xml_path: /data/row/@a
                      data_type: Utf8
                      nullable: true
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values_option!(batch, "a", vec![Some("")], StringArray);
        assert_array_values_option!(batch, "v", vec![Some("")], StringArray);
    }

    #[test]
    fn test_value_less_repeat_still_allowed_with_presence() {
        // Presence must not feed the repeated-element guard: only a
        // *value-bearing* earlier occurrence makes a repeat a duplicate.
        let record_batches = parse(
            "<data><row><v/><v>x</v></row></data>",
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values_option!(batch, "v", vec![Some("x")], StringArray);
    }

    #[test]
    fn test_empty_numeric_and_boolean_elements_stay_null() {
        // "" is a string but not a number or a boolean: presence only changes
        // Utf8 fields.
        let record_batches = parse(
            "<data><row><i></i><f/><b></b></row></data>",
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: i
                      xml_path: /data/row/i
                      data_type: Int32
                      nullable: true
                    - name: f
                      xml_path: /data/row/f
                      data_type: Float64
                      nullable: true
                    - name: b
                      xml_path: /data/row/b
                      data_type: Boolean
                      nullable: true
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        for name in ["i", "f", "b"] {
            assert!(batch.column_by_name(name).unwrap().is_null(0), "{name}");
        }
    }

    #[test]
    fn test_empty_elements_count_as_matched_fields() {
        // A field whose element only ever appears empty has a correctly
        // spelled path and a column of "" — not the misconfiguration
        // `error_on_unmatched_fields` exists to catch.
        let config = config_from_yaml!(
            r#"
            parser_options:
                error_on_unmatched_fields: true
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
                      nullable: true
            "#
        );
        let record_batches = parse_document(
            "<data><row><v/></row><row><v></v></row></data>".as_bytes(),
            &config,
        )
        .unwrap();
        let batch = record_batches.get("t").unwrap();
        assert_array_values_option!(batch, "v", vec![Some(""), Some("")], StringArray);
    }

    #[test]
    fn test_cdata_basic_text_extracted() {
        let xml_content = r#"
        <data>
            <row>
                <value><![CDATA[Hello World]]></value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: cdata
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("cdata").unwrap();
        assert_array_values!(batch, "value", vec!["Hello World"], StringArray);
    }

    #[test]
    fn test_cdata_special_characters_preserved() {
        let xml_content = r#"
        <data>
            <row>
                <value><![CDATA[<script>alert('XSS')</script>]]></value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: cdata
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("cdata").unwrap();
        assert_array_values!(
            batch,
            "value",
            vec!["<script>alert('XSS')</script>"],
            StringArray
        );
    }

    #[test]
    fn test_cdata_mixed_with_regular_text() {
        let xml_content = r#"
        <data>
            <row>
                <value>Before <![CDATA[<CDATA>]]> After</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: cdata
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("cdata").unwrap();
        assert_array_values!(batch, "value", vec!["Before <CDATA> After"], StringArray);
    }

    #[test]
    fn test_cdata_multiple_sections_concatenated() {
        let xml_content = r#"
        <data>
            <row>
                <value><![CDATA[Part1]]><![CDATA[Part2]]></value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: cdata
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("cdata").unwrap();
        assert_array_values!(batch, "value", vec!["Part1Part2"], StringArray);
    }

    #[test]
    fn test_cdata_numeric_values_converted() {
        let xml_content = r#"
        <data>
            <row>
                <value><![CDATA[42]]></value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: cdata
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("cdata").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_default_namespace_stripped() {
        let xml_content = r#"
        <data xmlns="http://example.com/ns">
            <row>
                <value>42</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: ns_test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("ns_test").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_prefixed_namespace_stripped() {
        let xml_content = r#"
        <ns:data xmlns:ns="http://example.com/ns">
            <ns:row>
                <ns:value>42</ns:value>
            </ns:row>
        </ns:data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: ns_test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("ns_test").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_multiple_namespaces_stripped() {
        let xml_content = r#"
        <data xmlns="http://example.com/default" xmlns:other="http://example.com/other">
            <row>
                <value>42</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: ns_test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("ns_test").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_missing_string_defaults_to_empty() {
        // Test that non-nullable strings get empty string, not error
        let xml_content = r#"
        <data>
            <row>
                <other>exists</other>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
                      nullable: false
                    - name: other
                      xml_path: /data/row/other
                      data_type: Utf8
                      nullable: false
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        // Non-nullable string with missing element should be empty string
        assert_array_values!(batch, "value", vec![""], StringArray);
        assert_array_values!(batch, "other", vec!["exists"], StringArray);
    }

    #[test]
    fn test_missing_numeric_returns_error() -> Result<()> {
        // Test that non-nullable numeric fields error on missing
        let xml_content = r#"
        <data>
            <row>
                <other>42</other>
            </row>
        </data>
        "#;

        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: false
            "#
        );

        let result = parse_document(xml_content.as_bytes(), &config);
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::MissingRequiredField { .. } => {
                assert!(e.to_string().contains("Missing value"));
            }
            e => panic!("Expected MissingRequiredField, got {:?}", e),
        }

        Ok(())
    }

    #[test]
    fn test_negative_unsigned_returns_error() {
        let xml_content = r#"<data><row><value>-1</value></row></data>"#;

        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: UInt32
            "#
        );

        let result = parse_document(xml_content.as_bytes(), &config);
        assert!(result.is_err());
    }

    #[test]
    fn test_all_type_boundaries_parsed_correctly() -> Result<()> {
        let xml_content = r#"
        <data>
            <row>
                <int8_min>-128</int8_min>
                <int8_max>127</int8_max>
                <uint8_max>255</uint8_max>
                <int16_min>-32768</int16_min>
                <int16_max>32767</int16_max>
                <uint16_max>65535</uint16_max>
                <int32_min>-2147483648</int32_min>
                <int32_max>2147483647</int32_max>
                <uint32_max>4294967295</uint32_max>
            </row>
        </data>
        "#;

        let config = config_from_yaml!(
            r#"
            tables:
                - name: boundaries
                  xml_path: /data
                  levels: [row]
                  fields:
                    - { name: int8_min, xml_path: /data/row/int8_min, data_type: Int8 }
                    - { name: int8_max, xml_path: /data/row/int8_max, data_type: Int8 }
                    - { name: uint8_max, xml_path: /data/row/uint8_max, data_type: UInt8 }
                    - { name: int16_min, xml_path: /data/row/int16_min, data_type: Int16 }
                    - { name: int16_max, xml_path: /data/row/int16_max, data_type: Int16 }
                    - { name: uint16_max, xml_path: /data/row/uint16_max, data_type: UInt16 }
                    - { name: int32_min, xml_path: /data/row/int32_min, data_type: Int32 }
                    - { name: int32_max, xml_path: /data/row/int32_max, data_type: Int32 }
                    - { name: uint32_max, xml_path: /data/row/uint32_max, data_type: UInt32 }
            "#
        );

        let record_batches = parse_document(xml_content.as_bytes(), &config)?;
        let batch = record_batches.get("boundaries").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "int8_min", vec![i8::MIN], Int8Array);
        assert_array_values!(batch, "int8_max", vec![i8::MAX], Int8Array);
        assert_array_values!(batch, "uint8_max", vec![u8::MAX], UInt8Array);
        assert_array_values!(batch, "int16_min", vec![i16::MIN], Int16Array);
        assert_array_values!(batch, "int16_max", vec![i16::MAX], Int16Array);
        assert_array_values!(batch, "uint16_max", vec![u16::MAX], UInt16Array);
        assert_array_values!(batch, "int32_min", vec![i32::MIN], Int32Array);
        assert_array_values!(batch, "int32_max", vec![i32::MAX], Int32Array);
        assert_array_values!(batch, "uint32_max", vec![u32::MAX], UInt32Array);

        Ok(())
    }

    #[test]
    fn test_scale_only_applied_to_float64() {
        let xml_content = r#"<data><row><value>100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 0.5
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![50.0], Float64Array, 0.001);
    }

    #[test]
    fn test_scale_only_applied_to_float32() {
        let xml_content = r#"<data><row><value>100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 0.5
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![50.0f32], Float32Array, 0.001);
    }

    #[test]
    fn test_offset_only_applied_to_float64() {
        let xml_content = r#"<data><row><value>100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: offset
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      offset: 50.0
            "#,
        );
        let batch = record_batches.get("offset").unwrap();
        assert_array_approx_values!(batch, "value", vec![150.0], Float64Array, 0.001);
    }

    #[test]
    fn test_offset_only_applied_to_float32() {
        let xml_content = r#"<data><row><value>100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: offset
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      offset: 50.0
            "#,
        );
        let batch = record_batches.get("offset").unwrap();
        assert_array_approx_values!(batch, "value", vec![150.0f32], Float32Array, 0.001);
    }

    #[test]
    fn test_negative_scale_applied_correctly() {
        let xml_content = r#"<data><row><value>-100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 2.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![-200.0], Float64Array, 0.001);
    }

    #[test]
    fn test_negative_offset_applied_correctly() {
        let xml_content = r#"<data><row><value>-100</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: offset
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      offset: -50.0
            "#,
        );
        let batch = record_batches.get("offset").unwrap();
        assert_array_approx_values!(batch, "value", vec![-150.0], Float64Array, 0.001);
    }

    #[test]
    fn test_zero_scale_produces_zeros() {
        let xml_content = r#"<data><row><value>0</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 100.0
                      offset: 50.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![50.0], Float64Array, 0.001);
    }

    #[test]
    fn test_very_small_scale_applied_correctly() {
        let xml_content = r#"<data><row><value>1000000</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 0.000001
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![1.0], Float64Array, 0.0001);
    }

    #[test]
    fn test_very_large_scale_applied_correctly() {
        let xml_content = r#"<data><row><value>0.001</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scaled
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 1000000.0
            "#,
        );
        let batch = record_batches.get("scaled").unwrap();
        assert_array_approx_values!(batch, "value", vec![1000.0], Float64Array, 0.1);
    }

    #[test]
    fn test_float_scientific_notation_parsed() {
        let xml_content = r#"
        <data>
            <row>
                <float32>1.5e10</float32>
                <float64>2.5e-10</float64>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: scientific
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: float32
                      xml_path: /data/row/float32
                      data_type: Float32
                    - name: float64
                      xml_path: /data/row/float64
                      data_type: Float64
            "#,
        );
        let batch = record_batches.get("scientific").unwrap();
        assert_array_approx_values!(batch, "float32", vec![1.5e10f32], Float32Array, 1e6);
        assert_array_approx_values!(batch, "float64", vec![2.5e-10f64], Float64Array, 1e-15);
    }

    #[test]
    fn test_very_small_float_parsed_correctly() {
        let xml_content = r#"
        <data>
            <row>
                <value>0.00000000000000000001</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: small
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
            "#,
        );
        let batch = record_batches.get("small").unwrap();
        assert_array_approx_values!(batch, "value", vec![1e-20f64], Float64Array, 1e-25);
    }

    #[test]
    fn test_very_large_float_parsed_correctly() {
        let xml_content = r#"
        <data>
            <row>
                <value>100000000000000000000</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: large
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
            "#,
        );
        let batch = record_batches.get("large").unwrap();
        assert_array_approx_values!(batch, "value", vec![1e20f64], Float64Array, 1e15);
    }

    #[test]
    fn test_unicode_scripts_in_attributes() {
        let xml_content = r#"
        <data>
            <item name="日本語">Japanese</item>
            <item name="العربية">Arabic</item>
            <item name="עברית">Hebrew</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: unicode
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
                    - name: content
                      xml_path: /data/item
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("unicode").unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_array_values!(
            batch,
            "name",
            vec!["日本語", "العربية", "עברית"],
            StringArray
        );
    }

    #[test]
    fn test_emoji_text_parsed_correctly() {
        let xml_content = r#"
        <data>
            <row><value>Hello 🌍 World 🚀</value></row>
            <row><value>😀😃😄😁</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: emoji
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("emoji").unwrap();
        assert_array_values!(
            batch,
            "value",
            vec!["Hello 🌍 World 🚀", "😀😃😄😁"],
            StringArray
        );
    }

    #[test]
    fn test_empty_attribute_value_preserved() {
        let xml_content = r#"
        <data>
            <item id="" name="test">content</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: attrs
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Utf8
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("attrs").unwrap();
        assert_array_values!(batch, "id", vec![""], StringArray);
        assert_array_values!(batch, "name", vec!["test"], StringArray);
    }

    #[test]
    fn test_attribute_whitespace_preserved() {
        let xml_content = r#"
        <data>
            <item name="  spaced  ">content</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: attrs
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("attrs").unwrap();
        assert_array_values!(batch, "name", vec!["  spaced  "], StringArray);
    }

    #[test]
    fn test_multiple_attributes_on_single_element() {
        let xml_content = r#"
        <data>
            <item a="1" b="2" c="3" d="4" e="5">content</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: attrs
                  xml_path: /data
                  levels: [item]
                  fields:
                    - { name: a, xml_path: /data/item/@a, data_type: Int32 }
                    - { name: b, xml_path: /data/item/@b, data_type: Int32 }
                    - { name: c, xml_path: /data/item/@c, data_type: Int32 }
                    - { name: d, xml_path: /data/item/@d, data_type: Int32 }
                    - { name: e, xml_path: /data/item/@e, data_type: Int32 }
            "#,
        );
        let batch = record_batches.get("attrs").unwrap();
        assert_array_values!(batch, "a", vec![1i32], Int32Array);
        assert_array_values!(batch, "b", vec![2i32], Int32Array);
        assert_array_values!(batch, "c", vec![3i32], Int32Array);
        assert_array_values!(batch, "d", vec![4i32], Int32Array);
        assert_array_values!(batch, "e", vec![5i32], Int32Array);
    }

    #[test]
    fn test_xml_comments_ignored_during_parse() {
        let xml_content = r#"
        <!-- This is a comment -->
        <data>
            <!-- Another comment -->
            <row>
                <!-- Comment inside -->
                <value>42</value>
            </row>
        </data>
        <!-- Final comment -->
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_xml_declaration_handled_correctly() {
        let xml_content = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
        <data>
            <row><value>42</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_index_only_table_excluded_from_output() {
        // Tables with no fields (only indices) should not appear in output
        let xml_content = r#"
        <data>
            <group>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </group>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: groups
                  xml_path: /data
                  levels: [group]
                  fields: []
                - name: items
                  xml_path: /data/group
                  levels: [group, item]
                  fields:
                    - name: value
                      xml_path: /data/group/item/value
                      data_type: Int32
            "#,
        );
        // "groups" table should not be in output (no fields)
        assert!(!record_batches.contains_key("groups"));
        // "items" table should be in output
        assert!(record_batches.contains_key("items"));
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "<group>", vec![0u32, 0], UInt32Array);
        assert_array_values!(batch, "<item>", vec![0u32, 1], UInt32Array);
        assert_array_values!(batch, "value", vec![1i32, 2], Int32Array);
    }

    #[test]
    fn test_fields_at_root_level_parsed_correctly() {
        // Test fields defined directly at root level (xml_path: /)
        let xml_content = r#"
        <root>
            <name>Test Document</name>
            <version>1.0</version>
        </root>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: document
                  xml_path: /
                  levels: []
                  fields:
                    - name: name
                      xml_path: /root/name
                      data_type: Utf8
                    - name: version
                      xml_path: /root/version
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("document").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "name", vec!["Test Document"], StringArray);
        assert_array_values!(batch, "version", vec!["1.0"], StringArray);
    }

    #[test]
    fn test_root_attributes_parsed_correctly() {
        let xml_content = r#"<root version="2.0" encoding="utf-8"><data>content</data></root>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: document
                  xml_path: /
                  levels: []
                  fields:
                    - name: version
                      xml_path: /root/@version
                      data_type: Utf8
                    - name: encoding
                      xml_path: /root/@encoding
                      data_type: Utf8
                    - name: data
                      xml_path: /root/data
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("document").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "version", vec!["2.0"], StringArray);
        assert_array_values!(batch, "encoding", vec!["utf-8"], StringArray);
        assert_array_values!(batch, "data", vec!["content"], StringArray);
    }

    #[test]
    fn test_xml_entities_unescaped_in_attributes() {
        let xml_content = r#"
        <items>
            <item id="AT&amp;T" label="2 &lt; 3" note="&quot;quoted&quot;" path="a&apos;b"/>
        </items>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /items
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /items/item/@id
                      data_type: Utf8
                    - name: label
                      xml_path: /items/item/@label
                      data_type: Utf8
                    - name: note
                      xml_path: /items/item/@note
                      data_type: Utf8
                    - name: path
                      xml_path: /items/item/@path
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();

        assert_array_values!(batch, "id", vec!["AT&T"], StringArray);
        assert_array_values!(batch, "label", vec!["2 < 3"], StringArray);
        assert_array_values!(batch, "note", vec!["\"quoted\""], StringArray);
        assert_array_values!(batch, "path", vec!["a'b"], StringArray);
    }

    #[test]
    fn test_numeric_entities_unescaped_in_attributes() {
        let xml_content = r#"<items><item symbol="&#65;&#66;&#67;" euro="&#x20AC;"/></items>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /items
                  levels: [item]
                  fields:
                    - name: symbol
                      xml_path: /items/item/@symbol
                      data_type: Utf8
                    - name: euro
                      xml_path: /items/item/@euro
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();

        assert_array_values!(batch, "symbol", vec!["ABC"], StringArray); // decimal refs
        assert_array_values!(batch, "euro", vec!["€"], StringArray); // hex ref
    }

    #[test]
    fn test_attribute_whitespace_normalized_per_xml_spec() {
        // XML 1.0 §3.3.3: literal tab/CR/LF in attribute values become
        // spaces, but *character references* to those characters survive —
        // that is the spec's escape hatch for intentional whitespace. Both
        // dispatch arms of the attribute fast path must agree on this:
        // `literal` takes the slow path only because of its whitespace,
        // `mixed` because of the entity, and both must normalize alike.
        let xml_content = "<items><item literal=\"a\tb\nc\" referenced=\"a&#x9;b&#xA;c\" mixed=\"x&amp;\ty\"/></items>";

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /items
                  levels: [item]
                  fields:
                    - name: literal
                      xml_path: /items/item/@literal
                      data_type: Utf8
                    - name: referenced
                      xml_path: /items/item/@referenced
                      data_type: Utf8
                    - name: mixed
                      xml_path: /items/item/@mixed
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();

        assert_array_values!(batch, "literal", vec!["a b c"], StringArray);
        assert_array_values!(batch, "referenced", vec!["a\tb\nc"], StringArray);
        assert_array_values!(batch, "mixed", vec!["x& y"], StringArray);
    }

    #[test]
    fn test_element_text_whitespace_not_normalized() {
        // Attribute-value normalization applies to attributes only; tabs and
        // newlines inside element text are data and must pass through raw.
        let xml_content = "<items><item><value>a\tb\nc</value></item></items>";

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /items
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /items/item/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();

        assert_array_values!(batch, "value", vec!["a\tb\nc"], StringArray);
    }

    #[test]
    fn test_root_with_nested_tables_parsed_correctly() {
        let xml_content = r#"
        <document>
            <meta>
                <title>Test Doc</title>
                <author>John</author>
            </meta>
            <items>
                <item>
                    <name>Item 1</name>
                    <price>10.5</price>
                </item>
                <item>
                    <name>Item 2</name>
                    <price>20.5</price>
                </item>
            </items>
        </document>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: document
                  xml_path: /
                  levels: []
                  fields:
                    - name: title
                      xml_path: /document/meta/title
                      data_type: Utf8
                    - name: author
                      xml_path: /document/meta/author
                      data_type: Utf8
                - name: items
                  xml_path: /document/items
                  levels: [item]
                  fields:
                    - name: name
                      xml_path: /document/items/item/name
                      data_type: Utf8
                    - name: price
                      xml_path: /document/items/item/price
                      data_type: Float64
            "#,
        );

        // Check document table
        let doc_batch = record_batches.get("document").unwrap();
        assert_eq!(doc_batch.num_rows(), 1);
        assert_array_values!(doc_batch, "title", vec!["Test Doc"], StringArray);
        assert_array_values!(doc_batch, "author", vec!["John"], StringArray);

        // Check items table
        let items_batch = record_batches.get("items").unwrap();
        assert_eq!(items_batch.num_rows(), 2);
        assert_array_values!(items_batch, "name", vec!["Item 1", "Item 2"], StringArray);
        assert_array_values!(items_batch, "price", vec![10.5, 20.5], Float64Array);
    }

    // =========================================================================
    // Float overflow with scale/offset
    // =========================================================================

    #[test]
    fn test_f32_overflow_with_scale_produces_infinity() {
        let xml_content = r#"<data><row><value>3.4e38</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 10.0
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(
            array.value(0).is_infinite(),
            "Expected infinity for f32 overflow, got {}",
            array.value(0)
        );
    }

    #[test]
    fn test_f64_large_value_with_scale_no_overflow() {
        let xml_content = r#"<data><row><value>1.7e308</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 0.5
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(
            array.value(0).is_finite(),
            "Expected finite value, got {}",
            array.value(0)
        );
    }

    #[test]
    fn test_f64_overflow_with_scale_produces_infinity() {
        let xml_content = r#"<data><row><value>1.7e308</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      scale: 10.0
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(
            array.value(0).is_infinite(),
            "Expected infinity for f64 overflow, got {}",
            array.value(0)
        );
    }

    #[test]
    fn test_f32_nan_with_transform_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 2.0
            "#
        );

        let result = parse_document(
            "<data><row><value>not_a_float</value></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::ParseError { .. } => assert!(e.to_string().contains("not_a_float")),
            e => panic!("Expected ParseError, got {:?}", e),
        }
    }

    #[test]
    fn test_f64_nan_with_transform_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      offset: 1.0
            "#
        );

        let result = parse_document(
            "<data><row><value>abc</value></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::ParseError { .. } => assert!(e.to_string().contains("abc")),
            e => panic!("Expected ParseError, got {:?}", e),
        }
    }

    #[test]
    fn test_nullable_f32_with_transform_missing_value() {
        let xml_content = r#"<data><row></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 2.0
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(array.is_null(0));
    }

    #[test]
    fn test_non_nullable_f64_with_transform_missing_value_errors() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      offset: 5.0
                      nullable: false
            "#
        );

        let result = parse_document("<data><row></row></data>".as_bytes(), &config);
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::MissingRequiredField { .. } => {
                assert!(e.to_string().contains("Missing value"));
            }
            e => panic!("Expected MissingRequiredField, got {:?}", e),
        }
    }

    // =========================================================================
    // Sibling tables at the same nesting level
    // =========================================================================

    #[test]
    fn test_sibling_tables_at_same_level() {
        let xml_content = r#"
        <data>
            <orders>
                <order><id>1</id><total>100</total></order>
                <order><id>2</id><total>200</total></order>
            </orders>
            <customers>
                <customer><name>Alice</name></customer>
                <customer><name>Bob</name></customer>
                <customer><name>Charlie</name></customer>
            </customers>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: orders
                  xml_path: /data/orders
                  levels: [order]
                  fields:
                    - name: id
                      xml_path: /data/orders/order/id
                      data_type: Int32
                    - name: total
                      xml_path: /data/orders/order/total
                      data_type: Int32
                - name: customers
                  xml_path: /data/customers
                  levels: [customer]
                  fields:
                    - name: name
                      xml_path: /data/customers/customer/name
                      data_type: Utf8
            "#,
        );

        assert_eq!(record_batches.len(), 2);

        let orders = record_batches.get("orders").unwrap();
        assert_eq!(orders.num_rows(), 2);
        assert_array_values!(orders, "id", vec![1i32, 2], Int32Array);
        assert_array_values!(orders, "total", vec![100i32, 200], Int32Array);

        let customers = record_batches.get("customers").unwrap();
        assert_eq!(customers.num_rows(), 3);
        assert_array_values!(
            customers,
            "name",
            vec!["Alice", "Bob", "Charlie"],
            StringArray
        );
    }

    #[test]
    fn test_sibling_tables_with_shared_parent_indices() {
        let xml_content = r#"
        <data>
            <group>
                <items>
                    <item><value>1</value></item>
                    <item><value>2</value></item>
                </items>
                <tags>
                    <tag><label>A</label></tag>
                </tags>
            </group>
            <group>
                <items>
                    <item><value>3</value></item>
                </items>
                <tags>
                    <tag><label>B</label></tag>
                    <tag><label>C</label></tag>
                </tags>
            </group>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: groups
                  xml_path: /data
                  levels: [group]
                  fields: []
                - name: items
                  xml_path: /data/group/items
                  levels: [group, item]
                  fields:
                    - name: value
                      xml_path: /data/group/items/item/value
                      data_type: Int32
                - name: tags
                  xml_path: /data/group/tags
                  levels: [group, tag]
                  fields:
                    - name: label
                      xml_path: /data/group/tags/tag/label
                      data_type: Utf8
            "#,
        );

        let items = record_batches.get("items").unwrap();
        assert_eq!(items.num_rows(), 3);
        assert_array_values!(items, "<group>", vec![0u32, 0, 1], UInt32Array);
        assert_array_values!(items, "value", vec![1i32, 2, 3], Int32Array);

        let tags = record_batches.get("tags").unwrap();
        assert_eq!(tags.num_rows(), 3);
        assert_array_values!(tags, "<group>", vec![0u32, 1, 1], UInt32Array);
        assert_array_values!(tags, "label", vec!["A", "B", "C"], StringArray);
    }

    // =========================================================================
    // Empty element vs missing element for non-string types
    // =========================================================================

    #[test]
    fn test_empty_element_int32_nullable_produces_null() {
        let xml_content = r#"
        <data>
            <row><value></value></row>
            <row><value>42</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values_option!(batch, "value", vec![None, Some(42i32)], Int32Array);
    }

    #[test]
    fn test_empty_element_int32_non_nullable_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: false
            "#
        );

        // Empty element <value></value> with has_value=false for non-nullable Int32
        let result = parse_document(
            "<data><row><value></value></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
    }

    #[test]
    // 3.14 is an arbitrary fixture value, not an approximation of π.
    #[allow(clippy::approx_constant)]
    fn test_empty_element_float64_nullable_produces_null() {
        let xml_content = r#"
        <data>
            <row><value></value></row>
            <row><value>3.14</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_approx_values_option!(
            batch,
            "value",
            vec![None, Some(3.14f64)],
            Float64Array,
            0.001
        );
    }

    #[test]
    fn test_empty_element_boolean_nullable_produces_null() {
        let xml_content = r#"
        <data>
            <row><flag></flag></row>
            <row><flag>true</flag></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: flag
                      xml_path: /data/row/flag
                      data_type: Boolean
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values_option!(batch, "flag", vec![None, Some(true)], BooleanArray);
    }

    #[test]
    fn test_missing_element_vs_empty_element_for_int32() {
        // Both missing tag and empty tag should behave the same for nullable numeric fields
        let xml_content = r#"
        <data>
            <row><value>10</value></row>
            <row></row>
            <row><value></value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_array_values_option!(batch, "value", vec![Some(10i32), None, None], Int32Array);
    }

    // =========================================================================
    // Non-nullable boolean with whitespace-only value
    // =========================================================================

    #[test]
    fn test_non_nullable_boolean_whitespace_only_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: flag
                      xml_path: /data/row/flag
                      data_type: Boolean
                      nullable: false
            "#
        );

        let result = parse_document(
            "<data><row><flag>   </flag></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
        match result.unwrap_err() {
            e @ Error::MissingRequiredField { .. } => {
                assert!(e.to_string().contains("Missing value"));
            }
            e => panic!("Expected MissingRequiredField, got {:?}", e),
        }
    }

    #[test]
    fn test_nullable_boolean_whitespace_only_produces_null() {
        let xml_content = r#"<data><row><flag>   </flag></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: flag
                      xml_path: /data/row/flag
                      data_type: Boolean
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values_option!(batch, "flag", vec![None::<bool>], BooleanArray);
    }

    // =========================================================================
    // Stop paths mid-nested-data
    // =========================================================================

    #[test]
    fn test_stop_at_path_mid_nested_table() {
        let xml_content = r#"
        <root>
            <items>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </items>
            <more_items>
                <item><value>3</value></item>
                <item><value>4</value></item>
            </more_items>
        </root>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
                stop_at_paths:
                    - /root/items
            tables:
                - name: items
                  xml_path: /root/items
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /root/items/item/value
                      data_type: Int32
                - name: more
                  xml_path: /root/more_items
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /root/more_items/item/value
                      data_type: Int32
            "#,
        );

        // First table should have data (stop happens after its closing tag)
        let items = record_batches.get("items").unwrap();
        assert_eq!(items.num_rows(), 2);
        assert_array_values!(items, "value", vec![1i32, 2], Int32Array);

        // Second table should be empty (parsing stopped before it)
        let more = record_batches.get("more").unwrap();
        assert_eq!(more.num_rows(), 0);
    }

    #[test]
    fn test_multiple_stop_at_paths() {
        let xml_content = r#"
        <root>
            <meta><title>Report</title></meta>
            <summary><count>5</count></summary>
            <data>
                <item><value>1</value></item>
            </data>
        </root>
        "#;

        // Stop after /root/summary, so /root/data is never reached
        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
                stop_at_paths:
                    - /root/meta
                    - /root/summary
            tables:
                - name: meta
                  xml_path: /root
                  levels: [meta]
                  fields:
                    - name: title
                      xml_path: /root/meta/title
                      data_type: Utf8
                - name: data
                  xml_path: /root/data
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /root/data/item/value
                      data_type: Int32
            "#,
        );

        // Meta should be parsed (stop occurs at first matching stop_at_path)
        let meta = record_batches.get("meta").unwrap();
        assert_eq!(meta.num_rows(), 1);
        assert_array_values!(meta, "title", vec!["Report"], StringArray);

        // Data should be empty (parsing stopped before it)
        let data = record_batches.get("data").unwrap();
        assert_eq!(data.num_rows(), 0);
    }

    // =========================================================================
    // Root table without fields (hierarchy-only)
    // =========================================================================

    #[test]
    fn test_root_table_without_fields_does_not_affect_child_indexing() {
        let xml_content = r#"
        <data>
            <item><value>1</value></item>
            <item><value>2</value></item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: root
                  xml_path: /
                  levels: []
                  fields: []
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /data/item/value
                      data_type: Int32
            "#,
        );

        // Root table has no fields, should not appear in output
        assert!(!record_batches.contains_key("root"));

        // Items should work normally without root table interfering with indices
        let items = record_batches.get("items").unwrap();
        assert_eq!(items.num_rows(), 2);
        assert_array_values!(items, "<item>", vec![0u32, 1], UInt32Array);
        assert_array_values!(items, "value", vec![1i32, 2], Int32Array);
    }

    #[test]
    fn test_root_table_with_fields_does_not_break_child_indices() {
        // Root table with xml_path: / and fields should not affect child table indexing
        let xml_content = r#"
        <doc>
            <title>Report</title>
            <items>
                <item><value>1</value></item>
                <item><value>2</value></item>
            </items>
        </doc>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: doc
                  xml_path: /
                  levels: []
                  fields:
                    - name: title
                      xml_path: /doc/title
                      data_type: Utf8
                - name: items
                  xml_path: /doc/items
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /doc/items/item/value
                      data_type: Int32
            "#,
        );

        let doc = record_batches.get("doc").unwrap();
        assert_eq!(doc.num_rows(), 1);
        assert_array_values!(doc, "title", vec!["Report"], StringArray);

        // Child table indices should start from 0, unaffected by root table
        let items = record_batches.get("items").unwrap();
        assert_eq!(items.num_rows(), 2);
        assert_array_values!(items, "<item>", vec![0u32, 1], UInt32Array);
        assert_array_values!(items, "value", vec![1i32, 2], Int32Array);
    }

    // =========================================================================
    // 4+ level nesting
    // =========================================================================

    #[test]
    fn test_four_level_nesting_with_indices() {
        let xml_content = r#"
        <root>
            <a>
                <b>
                    <c>
                        <d><value>1</value></d>
                        <d><value>2</value></d>
                    </c>
                    <c>
                        <d><value>3</value></d>
                    </c>
                </b>
                <b>
                    <c>
                        <d><value>4</value></d>
                    </c>
                </b>
            </a>
        </root>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: as
                  xml_path: /root
                  levels: [a]
                  fields: []
                - name: bs
                  xml_path: /root/a
                  levels: [a, b]
                  fields: []
                - name: cs
                  xml_path: /root/a/b
                  levels: [a, b, c]
                  fields: []
                - name: ds
                  xml_path: /root/a/b/c
                  levels: [a, b, c, d]
                  fields:
                    - name: value
                      xml_path: /root/a/b/c/d/value
                      data_type: Int32
            "#,
        );

        let ds = record_batches.get("ds").unwrap();
        assert_eq!(ds.num_rows(), 4);
        assert_array_values!(ds, "<a>", vec![0u32, 0, 0, 0], UInt32Array);
        assert_array_values!(ds, "<b>", vec![0u32, 0, 0, 1], UInt32Array);
        assert_array_values!(ds, "<c>", vec![0u32, 0, 1, 0], UInt32Array);
        assert_array_values!(ds, "<d>", vec![0u32, 1, 0, 0], UInt32Array);
        assert_array_values!(ds, "value", vec![1i32, 2, 3, 4], Int32Array);
    }

    // =========================================================================
    // Non-nullable missing values across all numeric types
    // =========================================================================

    #[rstest]
    #[case("Int8")]
    #[case("UInt8")]
    #[case("Int16")]
    #[case("UInt16")]
    #[case("Int32")]
    #[case("UInt32")]
    #[case("Int64")]
    #[case("UInt64")]
    #[case("Float32")]
    #[case("Float64")]
    #[case("Boolean")]
    fn test_non_nullable_missing_value_returns_error_all_types(#[case] dtype: &str) {
        let yaml_config = format!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: {dtype}
                      nullable: false
            "#
        );
        let config: Config = yaml_serde::from_str(&yaml_config).unwrap();
        let result = parse_document(
            "<data><row><other>x</other></row></data>".as_bytes(),
            &config,
        );
        assert!(
            result.is_err(),
            "Expected error for missing non-nullable {dtype}"
        );
    }

    // =========================================================================
    // Malformed XML returns error
    // =========================================================================

    #[test]
    fn test_mismatched_xml_tags_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#
        );

        // Mismatched closing tag should produce an error
        let result = parse_document(
            "<data><row><value>42</wrong></row></data>".as_bytes(),
            &config,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_binary_input_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#
        );

        let garbage: &[u8] = &[0xFF, 0xFE, 0x00, 0x01, 0x80, 0x90, 0xAB];
        let result = parse_document(garbage, &config);
        // Binary input should either error or produce an empty batch
        // (quick_xml may treat it as text with no matching elements)
        if let Ok(batches) = &result {
            let batch = batches.get("test").unwrap();
            assert_eq!(batch.num_rows(), 0);
        }
    }

    // =========================================================================
    // Attribute entity unescaping
    // =========================================================================

    #[test]
    fn test_attribute_with_xml_entities() {
        let xml_content = r#"<data><item name="A &amp; B" desc="&lt;tag&gt;">text</item></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
                    - name: desc
                      xml_path: /data/item/@desc
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "name", vec!["A & B"], StringArray);
        assert_array_values!(batch, "desc", vec!["<tag>"], StringArray);
    }

    // =========================================================================
    // Self-closing elements in table context
    // =========================================================================

    #[test]
    fn test_self_closing_row_element_produces_nulls() {
        let xml_content = r#"
        <data>
            <row><value>1</value></row>
            <row/>
            <row><value>3</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_array_values_option!(batch, "value", vec![Some(1i32), None, Some(3)], Int32Array);
    }

    // =========================================================================
    // Attributes with numeric types and missing attributes
    // =========================================================================

    #[test]
    fn test_nullable_missing_attribute_produces_null() {
        let xml_content = r#"
        <data>
            <item id="1" name="first">text1</item>
            <item id="2">text2</item>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
                    - name: name
                      xml_path: /data/item/@name
                      data_type: Utf8
                      nullable: true
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "id", vec![1i32, 2], Int32Array);
        assert_array_values_option!(batch, "name", vec![Some("first"), None], StringArray);
    }

    // =========================================================================
    // Mixed content with ignored child nodes
    // =========================================================================

    #[test]
    fn test_mixed_content_with_ignored_child_elements() {
        // Text around child elements that aren't configured as fields should
        // be concatenated: "Start " + " End" = "Start  End"
        let xml_content = r#"
        <data>
            <row>
                <value>Start <ignored/> End</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "value", vec!["Start  End"], StringArray);
    }

    #[test]
    fn test_mixed_content_with_nested_child_elements() {
        // More complex: text around a child element with its own text content
        let xml_content = r#"
        <data>
            <row>
                <value>Before <child>inner</child> After</value>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        // Only text directly under <value> should be accumulated, not the child's text
        assert_array_values!(batch, "value", vec!["Before  After"], StringArray);
    }

    // =========================================================================
    // Schema nullability verification
    // =========================================================================

    #[test]
    fn test_schema_nullability_matches_config() {
        let xml_content = r#"
        <data>
            <row>
                <required>1</required>
                <optional>2</optional>
            </row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: required
                      xml_path: /data/row/required
                      data_type: Int32
                      nullable: false
                    - name: optional
                      xml_path: /data/row/optional
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let schema = batch.schema();

        let required_field = schema.field_with_name("required").unwrap();
        assert!(
            !required_field.is_nullable(),
            "Field 'required' should not be nullable in schema"
        );

        let optional_field = schema.field_with_name("optional").unwrap();
        assert!(
            optional_field.is_nullable(),
            "Field 'optional' should be nullable in schema"
        );
    }

    #[test]
    fn test_schema_nullability_defaults_to_non_nullable() {
        // Fields without explicit nullable should default to non-nullable
        let xml_content = r#"<data><row><value>1</value></row></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let schema = batch.schema();
        let field = schema.field_with_name("value").unwrap();
        assert!(!field.is_nullable(), "Default nullability should be false");
    }

    // =========================================================================
    // Duplicate attributes
    // =========================================================================

    #[test]
    fn test_duplicate_attributes_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
            "#
        );

        // Duplicate attribute "id" is invalid XML
        let result = parse_document(
            r#"<data><item id="1" id="2">text</item></data>"#.as_bytes(),
            &config,
        );
        assert!(
            result.is_err(),
            "Duplicate attributes should produce an error"
        );
    }

    // =========================================================================
    // Transform on empty-string nullable float
    // =========================================================================

    #[test]
    fn test_nullable_f32_empty_element_with_transform_produces_null() {
        // An empty element <value></value> for a nullable Float32 with offset
        // should produce null, NOT 0.0 + offset
        let xml_content = r#"
        <data>
            <row><value></value></row>
            <row><value>10.0</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float32
                      scale: 2.0
                      offset: 100.0
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(
            array.is_null(0),
            "Empty element should be null, not 0.0 + offset"
        );
        // 10.0 * 2.0 + 100.0 = 120.0
        assert!(abs_diff_eq!(array.value(1), 120.0f32, epsilon = 0.001));
    }

    #[test]
    fn test_nullable_f64_empty_element_with_transform_produces_null() {
        let xml_content = r#"
        <data>
            <row><value></value></row>
            <row><value>5.0</value></row>
        </data>
        "#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: value
                      xml_path: /data/row/value
                      data_type: Float64
                      offset: 50.0
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 2);
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(
            array.is_null(0),
            "Empty element should be null, not 0.0 + offset"
        );
        assert!(abs_diff_eq!(array.value(1), 55.0f64, epsilon = 0.001));
    }

    // =========================================================================
    // Namespace prefixes in attributes
    // =========================================================================

    #[test]
    fn test_prefixed_namespace_attribute_stripped() {
        // Attributes with namespace prefixes should have the prefix stripped
        // via local_name(), so ns:id matches @id in the config
        let xml_content =
            r#"<data xmlns:ns="http://example.com"><item ns:id="42">text</item></data>"#;

        let record_batches = parse(
            xml_content,
            r#"
            tables:
                - name: test
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "id", vec![42i32], Int32Array);
    }

    #[test]
    fn test_strip_namespaces_false_prefix_free_matches_local_names() {
        // For prefix-free input, disabling strip_namespaces is free: the raw
        // name() and local_name() are byte-identical, so existing configs work
        // unchanged. This is the common-case fast path.
        let xml_content = r#"<data><item id="7"><value>42</value></item></data>"#;
        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
              strip_namespaces: false
            tables:
                - name: test
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: id
                      xml_path: /data/item/@id
                      data_type: Int32
                    - name: value
                      xml_path: /data/item/value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "id", vec![7i32], Int32Array);
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_strip_namespaces_false_matches_qualified_names() {
        // With strip_namespaces=false, configured paths must spell out the
        // prefix exactly as it appears in the document — for both elements
        // (levels + field paths) and attributes.
        let xml_content = r#"<data xmlns:ns="http://example.com"><ns:item ns:id="7"><ns:value>42</ns:value></ns:item></data>"#;
        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
              strip_namespaces: false
            tables:
                - name: test
                  xml_path: /data
                  levels: ["ns:item"]
                  fields:
                    - name: id
                      xml_path: /data/ns:item/@ns:id
                      data_type: Int32
                    - name: value
                      xml_path: /data/ns:item/ns:value
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "id", vec![7i32], Int32Array);
        assert_array_values!(batch, "value", vec![42i32], Int32Array);
    }

    #[test]
    fn test_strip_namespaces_false_does_not_strip_prefix() {
        // The trade-off of the fast path: a prefixed element is matched by its
        // raw qualified name, so an unqualified config path no longer matches
        // the prefixed element (contrast with
        // test_prefixed_namespace_attribute_stripped, where the default strips
        // the prefix). The `<ns:value>` text never reaches the `value` field, so
        // it stays null.
        let xml_content = r#"<data xmlns:ns="http://example.com"><ns:item><ns:value>42</ns:value></ns:item></data>"#;
        let record_batches = parse(
            xml_content,
            r#"
            parser_options:
              strip_namespaces: false
            tables:
                - name: test
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: value
                      xml_path: /data/item/value
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("test").unwrap();
        let array = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(
            array.iter().all(|v| v.is_none()),
            "unqualified path must not match the prefixed element"
        );
    }

    // =========================================================================
    // Character / entity references in element text
    // =========================================================================

    #[test]
    fn test_decimal_char_ref_in_text_resolved() {
        // Regression: character references used to resolve to an empty
        // string, silently dropping data ("A&#66;C" became "AC").
        let record_batches = parse(
            r#"<data><row><v>A&#66;C</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec!["ABC"], StringArray);
    }

    #[test]
    fn test_hex_char_ref_in_text_resolved() {
        let record_batches = parse(
            r#"<data><row><v>X&#x41;Y</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec!["XAY"], StringArray);
    }

    #[test]
    fn test_multibyte_char_ref_in_text_resolved() {
        // A code point above ASCII exercises the full 4-byte UTF-8 encode
        // path (U+1F30D 🌍).
        let record_batches = parse(
            r#"<data><row><v>&#127757;</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec!["🌍"], StringArray);
    }

    #[test]
    fn test_char_ref_in_numeric_field_parsed() {
        // A char ref can form part of a numeric value; the resolved bytes
        // must flow into the numeric parser like ordinary text.
        let record_batches = parse(
            r#"<data><row><v>4&#50;</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec![42i32], Int32Array);
    }

    #[test]
    fn test_unknown_entity_in_captured_field_returns_error() {
        // An undeclared entity cannot be resolved without DTD support.
        // Dropping it silently (the old behavior) corrupted the value, so it
        // must surface as a ParseError naming the entity.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#
        );
        let result = parse_document(
            r#"<data><row><v>a&nbsp;b</v></row></data>"#.as_bytes(),
            &config,
        );
        match result.unwrap_err() {
            e @ Error::ParseError {
                kind: ParseKind::UnresolvedEntity,
                ..
            } => assert!(e.to_string().contains("nbsp")),
            e => panic!("Expected UnresolvedEntity ParseError, got {e:?}"),
        }
    }

    #[test]
    fn test_unknown_entity_outside_captured_fields_ignored() {
        // The same unresolvable entity in a part of the document no field
        // captures must not fail the parse — nothing is listening there.
        let record_batches = parse(
            r#"<data><notes>a&nbsp;b</notes><row><v>1</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec![1i32], Int32Array);
    }

    #[test]
    fn test_malformed_char_ref_returns_error() {
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#
        );
        let result = parse_document(
            r#"<data><row><v>&#xZZ;</v></row></data>"#.as_bytes(),
            &config,
        );
        assert!(result.is_err(), "invalid char ref digits must error");
    }

    // =========================================================================
    // Row finalization: only configured elements delimit rows
    // =========================================================================

    #[test]
    fn test_unknown_sibling_under_table_does_not_create_row() {
        // Regression: an element the config doesn't know about, sitting
        // directly under a table path, used to finalize a spurious all-null
        // row. Unknown elements must be invisible to row accounting.
        let record_batches = parse(
            r#"
            <data>
                <item><v>1</v></item>
                <unrelated>junk</unrelated>
                <item><v>2</v></item>
            </data>
            "#,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: v
                      xml_path: /data/item/v
                      data_type: Int32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "v", vec![1i32, 2], Int32Array);
        assert_array_values!(batch, "<item>", vec![0u32, 1], UInt32Array);
    }

    #[test]
    fn test_unknown_self_closing_sibling_under_table_does_not_create_row() {
        // Same rule for the Event::Empty path.
        let record_batches = parse(
            r#"<data><item><v>1</v></item><unrelated/></data>"#,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: v
                      xml_path: /data/item/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_array_values!(batch, "v", vec![1i32], Int32Array);
    }

    #[test]
    fn test_unknown_sibling_with_non_nullable_fields_does_not_error() {
        // Before the fix the spurious row also *failed* the whole parse when
        // any field was non-nullable (the null row violated nullability).
        // Robustness against schema evolution of the input demands this
        // parses cleanly.
        let record_batches = parse(
            r#"<data><item><v>1</v></item><added_in_v2>x</added_in_v2></data>"#,
            r#"
            tables:
                - name: items
                  xml_path: /data
                  levels: [item]
                  fields:
                    - name: v
                      xml_path: /data/item/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("items").unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    // =========================================================================
    // Repeated field elements within one row
    // =========================================================================

    #[test]
    fn test_repeated_element_value_returns_error() {
        // Regression: two occurrences of a field's element in one row used to
        // concatenate raw bytes — "1" + "2" parsed as 12 for Int32,
        // fabricating a value that never appeared in the document.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let result = parse_document(
            r#"<data><row><v>1</v><v>2</v></row></data>"#.as_bytes(),
            &config,
        );
        match result.unwrap_err() {
            e @ Error::ParseError {
                kind: ParseKind::DuplicateValue,
                ..
            } => assert!(e.to_string().contains("more than once")),
            e => panic!("Expected DuplicateValue ParseError, got {e:?}"),
        }
    }

    #[test]
    fn test_valueless_occurrence_then_value_accepted() {
        // The guard fires when an element is *re-entered with a value
        // already captured*: an empty first occurrence contributed nothing,
        // so a later value is not a conflict.
        let record_batches = parse(
            r#"<data><row><v/><v>2</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec![2i32], Int32Array);
    }

    #[test]
    fn test_value_then_repeated_element_returns_error() {
        // Once a value is captured, any re-occurrence of the element in the
        // same row — even a self-closing one — is rejected: the document is
        // presenting multiple candidates for a scalar column.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let result = parse_document(
            r#"<data><row><v>1</v><v/></row></data>"#.as_bytes(),
            &config,
        );
        assert!(matches!(
            result.unwrap_err(),
            Error::ParseError {
                kind: ParseKind::DuplicateValue,
                ..
            }
        ));
    }

    #[test]
    fn test_same_field_element_across_rows_unaffected_by_sealing() {
        // Sealing is per row: the same element reappearing in the *next* row
        // is the normal case and must keep working.
        let record_batches = parse(
            r#"<data><row><v>1</v></row><row><v>2</v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "v", vec![1i32, 2], Int32Array);
    }

    mod streaming {
        //! Tests for the batched/streaming output path.
        //!
        //! The load-bearing check is the *value-transparency equivalence*:
        //! for any document, config, and thresholds, concatenating a table's
        //! streamed batches must reproduce the collect-everything
        //! `RecordBatch` exactly — including `<level>` foreign keys, whose
        //! continuity across flushes is the one thing a buggy flush would
        //! silently corrupt.

        use super::*;
        use crate::{BatchOptions, TableBatch};
        use arrow::compute::concat_batches;

        /// A nested fixture exercising everything at once: a small header
        /// table, a parent table, and a child table with two `<level>`
        /// columns. Station S2's measurements ensure FK values (station 1)
        /// span flush boundaries at small batch sizes.
        const NESTED_XML: &str = r#"<report>
            <header><title>Weather</title></header>
            <stations>
                <station>
                    <id>S1</id>
                    <measurements>
                        <measurement><v>1.5</v></measurement>
                        <measurement><v>2.5</v></measurement>
                        <measurement><v>3.5</v></measurement>
                    </measurements>
                </station>
                <station>
                    <id>S2</id>
                    <measurements>
                        <measurement><v>4.5</v></measurement>
                        <measurement><v>5.5</v></measurement>
                    </measurements>
                </station>
            </stations>
        </report>"#;

        const NESTED_YAML: &str = r#"
            parser_options:
              trim_text: true
            tables:
              - name: header
                xml_path: /report/header
                levels: []
                fields:
                  - name: title
                    xml_path: /report/header/title
                    data_type: Utf8
              - name: stations
                xml_path: /report/stations
                levels: [station]
                fields:
                  - name: id
                    xml_path: /report/stations/station/id
                    data_type: Utf8
              - name: measurements
                xml_path: /report/stations/station/measurements
                levels: [station, measurement]
                fields:
                  - name: v
                    xml_path: /report/stations/station/measurements/measurement/v
                    data_type: Float64
            "#;

        /// The minimal single-output-table config: one `<row>`-delimited table
        /// with a single Int32 field. Used by the tests that exercise the
        /// single-table entry points, where nesting would only add noise.
        const SINGLE_TABLE_YAML: &str = r#"
            tables:
              - name: t
                xml_path: /data
                levels: [row]
                fields:
                  - name: v
                    xml_path: /data/row/v
                    data_type: Int32
            "#;

        /// Runs `parse_batches`, groups the yielded batches per table
        /// (asserting the ≥ 1 row contract on each), and returns them in
        /// yield order.
        fn collect_streamed(
            parser: &Parser,
            xml: &str,
            options: BatchOptions,
        ) -> IndexMap<String, Vec<RecordBatch>> {
            let mut grouped: IndexMap<String, Vec<RecordBatch>> = IndexMap::new();
            for item in parser.parse_batches(xml.as_bytes(), options) {
                let TableBatch { table, batch } = item.unwrap();
                assert!(batch.num_rows() > 0, "yielded an empty batch for '{table}'");
                grouped.entry(table.to_string()).or_default().push(batch);
            }
            grouped
        }

        /// The acceptance property behind the whole feature: concatenating a
        /// table's streamed batches, in yield order, must reproduce the
        /// collect-everything `parse()` output exactly — for any thresholds.
        fn assert_stream_equals_full_parse(xml: &str, yaml: &str, options: BatchOptions) {
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let full = parser.parse(xml.as_bytes()).unwrap();
            let streamed = collect_streamed(&parser, xml, options);

            for (name, batches) in &streamed {
                let schema = parser
                    .schema(name)
                    .unwrap_or_else(|| panic!("no schema for streamed table '{name}'"));
                let concatenated = concat_batches(&schema, batches).unwrap();
                assert_eq!(
                    &concatenated,
                    full.get(name).unwrap(),
                    "concatenated stream differs from full parse for table '{name}'"
                );
            }
            // Tables absent from the stream must be exactly the empty ones.
            for (name, batch) in &full {
                if !streamed.contains_key(name) {
                    assert_eq!(
                        batch.num_rows(),
                        0,
                        "table '{name}' has rows but streamed no batches"
                    );
                }
            }
        }

        #[rstest]
        fn streamed_batches_concat_to_full_parse_result(
            #[values(1, 2, 3, 7, 8192)] max_rows: usize,
        ) {
            assert_stream_equals_full_parse(
                NESTED_XML,
                NESTED_YAML,
                BatchOptions::default().with_max_rows_per_batch(max_rows),
            );
        }

        #[rstest]
        fn byte_budget_triggers_flushes_transparently(#[values(1, 10, 40)] max_bytes: usize) {
            // Tiny byte budgets force flushes at varying row counts; the
            // equivalence must hold regardless of which threshold fires.
            assert_stream_equals_full_parse(
                NESTED_XML,
                NESTED_YAML,
                BatchOptions::default().with_max_bytes_per_batch(max_bytes),
            );
        }

        #[test]
        fn zero_thresholds_are_clamped_to_one_row() {
            // 0 must not emit empty batches — clamped to 1, so every batch
            // carries exactly one row (asserted inside collect_streamed).
            let options = BatchOptions::default()
                .with_max_rows_per_batch(0)
                .with_max_bytes_per_batch(0);
            assert_stream_equals_full_parse(NESTED_XML, NESTED_YAML, options);
        }

        #[test]
        fn foreign_keys_continue_across_flush_boundaries() {
            // The one value a flush could silently corrupt, asserted directly
            // rather than via equivalence: with one-row batches, the
            // measurement batches' <station> FK must keep counting
            // (0,0,0,1,1) across five separate flushes — a flush that reset
            // `row_index` would restart it at 0 and mis-link every child row
            // after the first boundary.
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let options = BatchOptions::default().with_max_rows_per_batch(1);

            let mut station_fks = Vec::new();
            for item in parser.parse_batches(NESTED_XML.as_bytes(), options) {
                let TableBatch { table, batch } = item.unwrap();
                if &*table == "measurements" {
                    let fk = batch
                        .column_by_name("<station>")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<UInt32Array>()
                        .unwrap();
                    station_fks.extend(fk.values().iter().copied());
                }
            }
            assert_eq!(station_fks, vec![0, 0, 0, 1, 1]);
        }

        #[test]
        fn batches_share_one_schema_with_parser_schema() {
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let options = BatchOptions::default().with_max_rows_per_batch(1);

            for item in parser.parse_batches(NESTED_XML.as_bytes(), options) {
                let TableBatch { table, batch } = item.unwrap();
                let expected = parser.schema(&table).unwrap();
                assert!(
                    Arc::ptr_eq(&batch.schema(), &expected),
                    "batch schema for '{table}' is not the parser's shared Arc"
                );
            }
        }

        #[test]
        fn parse_batches_slice_matches_buffered_stream() {
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let options = BatchOptions::default().with_max_rows_per_batch(2);

            let buffered: Vec<_> = parser
                .parse_batches(NESTED_XML.as_bytes(), options)
                .map(|item| item.unwrap())
                .collect();
            let zero_copy: Vec<_> = parser
                .parse_batches_slice(NESTED_XML.as_bytes(), options)
                .map(|item| item.unwrap())
                .collect();

            assert_eq!(buffered.len(), zero_copy.len());
            for (a, b) in buffered.iter().zip(&zero_copy) {
                assert_eq!(a.table, b.table);
                assert_eq!(a.batch, b.batch);
            }
        }

        #[test]
        fn structural_table_feeds_fks_but_never_emits() {
            // A fields-less table exists only to feed its row counter to
            // child `levels`; it must not appear in the stream (and its
            // builders must not grow — the drain would otherwise yield it).
            let xml = r#"<data>
                <group><items><item><v>1</v></item><item><v>2</v></item></items></group>
                <group><items><item><v>3</v></item></items></group>
            </data>"#;
            let yaml = r#"
                parser_options:
                  trim_text: true
                tables:
                  - name: groups
                    xml_path: /data
                    levels: [group]
                    fields: []
                  - name: items
                    xml_path: /data/group/items
                    levels: [group, item]
                    fields:
                      - name: v
                        xml_path: /data/group/items/item/v
                        data_type: Int32
                "#;
            assert_stream_equals_full_parse(
                xml,
                yaml,
                BatchOptions::default().with_max_rows_per_batch(1),
            );

            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let streamed = collect_streamed(
                &parser,
                xml,
                BatchOptions::default().with_max_rows_per_batch(1),
            );
            assert!(!streamed.contains_key("groups"));
            let group_fks: Vec<u32> = streamed["items"]
                .iter()
                .flat_map(|b| {
                    b.column_by_name("<group>")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<UInt32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(group_fks, vec![0, 0, 1]);
        }

        #[test]
        fn root_table_streams_its_single_row() {
            let xml = r#"<data><count>42</count></data>"#;
            let yaml = r#"
                tables:
                  - name: root
                    xml_path: /
                    levels: []
                    fields:
                      - name: count
                        xml_path: /data/count
                        data_type: Int32
                "#;
            assert_stream_equals_full_parse(xml, yaml, BatchOptions::default());
        }

        #[test]
        fn stop_at_paths_drains_accumulated_rows() {
            let yaml_with_stop = r#"
                parser_options:
                  trim_text: true
                  stop_at_paths: [/report/header]
                tables:
                  - name: header
                    xml_path: /report/header
                    levels: []
                    fields:
                      - name: title
                        xml_path: /report/header/title
                        data_type: Utf8
                  - name: stations
                    xml_path: /report/stations
                    levels: [station]
                    fields:
                      - name: id
                        xml_path: /report/stations/station/id
                        data_type: Utf8
                "#;
            // Equivalence holds (both sides stop early)...
            assert_stream_equals_full_parse(NESTED_XML, yaml_with_stop, BatchOptions::default());

            // ...and the streamed output contains the pre-stop rows only.
            let config = config_from_yaml!(yaml_with_stop);
            let parser = Parser::new(&config).unwrap();
            let streamed = collect_streamed(&parser, NESTED_XML, BatchOptions::default());
            assert_eq!(streamed["header"].len(), 1);
            assert!(!streamed.contains_key("stations"));
        }

        #[test]
        fn error_is_yielded_once_then_stream_fuses() {
            // Row 3 is malformed; with one-row batches the first two rows
            // stream out as valid batches, then the error, then only None.
            let xml = r#"<data><row><v>1</v></row><row><v>2</v></row><row><v>oops</v></row><row><v>4</v></row></data>"#;
            let yaml = r#"
                tables:
                  - name: t
                    xml_path: /data
                    levels: [row]
                    fields:
                      - name: v
                        xml_path: /data/row/v
                        data_type: Int32
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let mut stream = parser.parse_batches(
                xml.as_bytes(),
                BatchOptions::default().with_max_rows_per_batch(1),
            );

            assert!(stream.next().unwrap().is_ok());
            assert!(stream.next().unwrap().is_ok());
            let err = stream.next().unwrap().unwrap_err();
            assert!(matches!(err, Error::ParseError { .. }));
            assert!(stream.next().is_none(), "stream must fuse after an error");
            assert!(stream.next().is_none());
        }

        #[test]
        // Deprecated but supported until 1.0, so its behavior stays pinned. The
        // allow is scoped to this test so new uses elsewhere still warn.
        #[allow(deprecated)]
        fn parse_streaming_callback_receives_all_batches() {
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let full = parser.parse(NESTED_XML.as_bytes()).unwrap();

            let mut grouped: IndexMap<String, Vec<RecordBatch>> = IndexMap::new();
            parser
                .parse_streaming(
                    NESTED_XML.as_bytes(),
                    BatchOptions::default().with_max_rows_per_batch(2),
                    |table, batch| {
                        grouped.entry(table.to_string()).or_default().push(batch);
                        Ok(())
                    },
                )
                .unwrap();

            let schema = parser.schema("measurements").unwrap();
            let concatenated = concat_batches(&schema, &grouped["measurements"]).unwrap();
            assert_eq!(&concatenated, full.get("measurements").unwrap());
        }

        #[test]
        // Deprecated but supported until 1.0, so its behavior stays pinned. The
        // allow is scoped to this test so new uses elsewhere still warn.
        #[allow(deprecated)]
        fn parse_streaming_sink_error_aborts() {
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let mut calls = 0;
            let result = parser.parse_streaming(
                NESTED_XML.as_bytes(),
                BatchOptions::default().with_max_rows_per_batch(1),
                |_, _| {
                    calls += 1;
                    Err(Error::Io(std::io::Error::other("sink full")))
                },
            );
            assert!(matches!(result.unwrap_err(), Error::Io(_)));
            assert_eq!(calls, 1, "parse must stop after the sink errors");
        }

        #[test]
        fn single_table_reader_streams_with_stable_schema() {
            let xml = r#"<data><row><v>1</v></row><row><v>2</v></row><row><v>3</v></row></data>"#;
            let yaml = r#"
                tables:
                  - name: t
                    xml_path: /data
                    levels: [row]
                    fields:
                      - name: v
                        xml_path: /data/row/v
                        data_type: Int32
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let reader = parser
                .parse_single_table(
                    xml.as_bytes(),
                    BatchOptions::default().with_max_rows_per_batch(2),
                )
                .unwrap();

            // Schema is available before any parsing and matches the batches.
            let schema = reader.schema();
            assert!(Arc::ptr_eq(&schema, &parser.schema("t").unwrap()));

            let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
            assert_eq!(
                batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .collect::<Vec<_>>(),
                vec![2, 1]
            );
            let concatenated = concat_batches(&schema, &batches).unwrap();
            let full = parser.parse(xml.as_bytes()).unwrap();
            assert_eq!(&concatenated, full.get("t").unwrap());
        }

        #[test]
        fn single_table_reader_rejects_multi_table_configs() {
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            // unwrap_err doubles as a regression test that SingleTableReader
            // implements Debug (required for unwrap_err's bound).
            let err = parser
                .parse_single_table(&b"<report/>"[..], BatchOptions::default())
                .unwrap_err();
            assert!(matches!(err, Error::InvalidConfig { .. }));
            assert!(err.to_string().contains("exactly one table"));
            assert!(err.to_string().contains('3'));

            // The slice variant documents "exactly like parse_single_table";
            // assert that here so the two can't drift apart silently.
            let slice_err = parser
                .parse_single_table_slice(b"<report/>", BatchOptions::default())
                .unwrap_err();
            assert_eq!(slice_err.to_string(), err.to_string());
        }

        #[test]
        fn single_table_reader_slice_matches_buffered_reader() {
            // The zero-copy counterpart of `parse_single_table`, which had no
            // coverage at all. Two things are pinned: the batches match the
            // buffered reader's exactly, and the signature is actually usable
            // — `parse_single_table_slice<'a>(&'a self, xml: &'a [u8], ..)`
            // unifies the parser and slice lifetimes, so a caller binding the
            // reader to locals (the Parquet-writer shape) must still compile.
            let xml = String::from(
                r#"<data><row><v>1</v></row><row><v>2</v></row><row><v>3</v></row></data>"#,
            );
            let config = config_from_yaml!(SINGLE_TABLE_YAML);
            let parser = Parser::new(&config).unwrap();
            let options = BatchOptions::default().with_max_rows_per_batch(2);

            let zero_copy = parser
                .parse_single_table_slice(xml.as_bytes(), options)
                .unwrap();
            // Schema is available before the first batch, and is the same
            // shared Arc the buffered reader and `Parser::schema` hand out.
            let schema = zero_copy.schema();
            assert!(Arc::ptr_eq(&schema, &parser.schema("t").unwrap()));

            let zero_copy_batches: Vec<RecordBatch> =
                zero_copy.map(|b| b.unwrap()).collect::<Vec<_>>();
            let buffered_batches: Vec<RecordBatch> = parser
                .parse_single_table(xml.as_bytes(), options)
                .unwrap()
                .map(|b| b.unwrap())
                .collect();

            assert_eq!(zero_copy_batches, buffered_batches);
            assert_eq!(
                zero_copy_batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .collect::<Vec<_>>(),
                vec![2, 1]
            );
            let concatenated = concat_batches(&schema, &zero_copy_batches).unwrap();
            let full = parser.parse_slice(xml.as_bytes()).unwrap();
            assert_eq!(&concatenated, full.get("t").unwrap());
        }

        #[test]
        fn single_table_reader_ignores_structural_tables() {
            // Structural (fields-less) tables produce no output, so a config
            // with one output table plus structural helpers still qualifies.
            let xml = r#"<data><group><items><item><v>7</v></item></items></group></data>"#;
            let yaml = r#"
                tables:
                  - name: groups
                    xml_path: /data
                    levels: [group]
                    fields: []
                  - name: items
                    xml_path: /data/group/items
                    levels: [group, item]
                    fields:
                      - name: v
                        xml_path: /data/group/items/item/v
                        data_type: Int32
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let reader = parser
                .parse_single_table(xml.as_bytes(), BatchOptions::default())
                .unwrap();
            let batches: Vec<RecordBatch> = reader.map(|b| b.unwrap()).collect();
            assert_eq!(batches.len(), 1);
            assert_array_values!(&batches[0], "v", vec![7i32], Int32Array);
        }

        #[test]
        fn single_table_schema_matches_schema_and_validates() {
            let xml_yaml = r#"
                tables:
                  - name: t
                    xml_path: /data
                    levels: [row]
                    fields:
                      - name: v
                        xml_path: /data/row/v
                        data_type: Int32
                "#;
            let config = config_from_yaml!(xml_yaml);
            let parser = Parser::new(&config).unwrap();
            let schema = parser.single_table_schema().unwrap();
            assert!(Arc::ptr_eq(&schema, &parser.schema("t").unwrap()));

            // Multi-table configs are rejected with the same error as
            // parse_single_table.
            let config = config_from_yaml!(NESTED_YAML);
            let parser = Parser::new(&config).unwrap();
            let err = parser.single_table_schema().unwrap_err();
            assert!(matches!(err, Error::InvalidConfig { .. }));
            assert!(err.to_string().contains("exactly one table"));
        }

        #[test]
        fn schema_reports_output_tables_only() {
            let yaml = r#"
                tables:
                  - name: structural
                    xml_path: /data
                    levels: [group]
                    fields: []
                  - name: items
                    xml_path: /data/group
                    levels: [group, item]
                    fields:
                      - name: v
                        xml_path: /data/group/item/v
                        data_type: Int32
                      - name: label
                        xml_path: /data/group/item/label
                        data_type: Utf8
                        nullable: true
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();

            let schema = parser.schema("items").unwrap();
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, vec!["<group>", "<item>", "v", "label"]);
            assert_eq!(schema.field(0).data_type(), &DataType::UInt32);
            assert!(!schema.field(0).is_nullable());
            assert_eq!(schema.field(2).data_type(), &DataType::Int32);
            assert!(schema.field(3).is_nullable());

            assert!(parser.schema("structural").is_none());
            assert!(parser.schema("nonexistent").is_none());
        }

        #[test]
        fn empty_table_streams_nothing_but_full_parse_returns_empty_batch() {
            // The documented contract difference: parse() includes a 0-row
            // batch for a table that matched nothing; the stream yields no
            // batch for it (consumers get the schema from Parser::schema).
            let xml = r#"<data><row><v>1</v></row></data>"#;
            let yaml = r#"
                tables:
                  - name: t
                    xml_path: /data
                    levels: [row]
                    fields:
                      - name: v
                        xml_path: /data/row/v
                        data_type: Int32
                  - name: missing
                    xml_path: /data/other
                    levels: []
                    fields:
                      - name: x
                        xml_path: /data/other/x
                        data_type: Int32
                        nullable: true
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();

            let full = parser.parse(xml.as_bytes()).unwrap();
            assert_eq!(full.get("missing").unwrap().num_rows(), 0);

            let streamed = collect_streamed(&parser, xml, BatchOptions::default());
            assert!(!streamed.contains_key("missing"));
            assert_eq!(streamed["t"].len(), 1);
        }

        #[test]
        fn large_document_flushes_at_default_row_threshold() {
            // 20_000 rows with default options must arrive as 8192 + 8192 +
            // 3616 — the drain carrying the remainder.
            let mut xml = String::from("<data>");
            for i in 0..20_000 {
                xml.push_str(&format!("<row><v>{i}</v></row>"));
            }
            xml.push_str("</data>");
            let yaml = r#"
                tables:
                  - name: t
                    xml_path: /data
                    levels: [row]
                    fields:
                      - name: v
                        xml_path: /data/row/v
                        data_type: Int64
                "#;
            let config = config_from_yaml!(yaml);
            let parser = Parser::new(&config).unwrap();
            let row_counts: Vec<usize> = parser
                .parse_batches(xml.as_bytes(), BatchOptions::default())
                .map(|item| item.unwrap().batch.num_rows())
                .collect();
            assert_eq!(row_counts, vec![8192, 8192, 3616]);

            assert_stream_equals_full_parse(&xml, yaml, BatchOptions::default());
        }
    }

    // --- Numeric parsing: whitespace tolerance & rejection of trailing garbage ---

    #[test]
    fn test_numeric_values_tolerate_surrounding_whitespace() {
        // Elements with trim_text at its default (off) AND attributes (which
        // trim_text never covers) both parse: numeric whitespace handling no
        // longer depends on the global reader option, matching the boolean
        // path's long-standing behavior.
        let record_batches = parse(
            "<data><row attr=\" 7 \"><i>\t 42 \n</i><f> 3.5 </f></row></data>",
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: attr
                      xml_path: /data/row/@attr
                      data_type: Int32
                    - name: i
                      xml_path: /data/row/i
                      data_type: Int64
                    - name: f
                      xml_path: /data/row/f
                      data_type: Float64
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values!(batch, "attr", vec![7i32], Int32Array);
        assert_array_values!(batch, "i", vec![42i64], Int64Array);
        assert_array_values!(batch, "f", vec![3.5f64], Float64Array);
    }

    #[test]
    fn test_whitespace_only_numeric_is_null_when_nullable() {
        // Whitespace-only counts as *missing*, exactly like the boolean path
        // — not as a parse error.
        let record_batches = parse(
            r#"<data><row><v>   </v><f>  </f></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
                      nullable: true
                    - name: f
                      xml_path: /data/row/f
                      data_type: Float32
                      nullable: true
            "#,
        );
        let batch = record_batches.get("t").unwrap();
        assert_array_values_option!(batch, "v", vec![None::<i32>], Int32Array);
        assert_array_values_option!(batch, "f", vec![None::<f32>], Float32Array);
    }

    #[test]
    fn test_whitespace_only_numeric_errors_as_missing_when_non_nullable() {
        // Non-nullable + whitespace-only must surface as MissingRequiredField
        // (a config problem: mark it nullable), not as a number-parse error.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let err = parse_document(r#"<data><row><v>   </v></row></data>"#.as_bytes(), &config)
            .unwrap_err();
        assert!(
            matches!(err, Error::MissingRequiredField { .. }),
            "got: {err}"
        );
    }

    #[test]
    fn test_truncated_document_is_rejected_not_returned_partially() {
        // A document cut mid-element used to return the rows parsed before the
        // cut, indistinguishable from a complete parse. The two complete rows
        // here are exactly what made it dangerous: the result looked fine.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#
        );
        let err = Parser::new(&config)
            .unwrap()
            .parse_slice(b"<data><row><v>a</v></row><row><v>b</v></row><row><v>c")
            .unwrap_err();
        match err {
            Error::TruncatedInput { open_elements } => {
                // `<data>`, `<row>` and `<v>` were all still open.
                assert_eq!(open_elements, 3, "got: {open_elements}");
            }
            other => panic!("expected TruncatedInput, got {other}"),
        }
    }

    #[test]
    fn test_truncated_document_returns_completed_rows_when_opted_in() {
        // The recovery hatch keeps the rows that *did* close, and drops the
        // row that was still open at the cut.
        let mut config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Utf8
            "#
        );
        config.parser_options.allow_truncated_input = true;
        let batches = Parser::new(&config)
            .unwrap()
            .parse_slice(b"<data><row><v>a</v></row><row><v>b</v></row><row><v>c")
            .unwrap();
        let batch = batches.get("t").unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_array_values!(batch, "v", &["a", "b"], StringArray);
    }

    #[rstest]
    #[case::trailing_letter("3x")]
    #[case::trailing_words("30 units")]
    #[case::decimal_point("1.5")]
    #[case::internal_space("1 2")]
    fn test_digit_prefixed_garbage_errors_instead_of_truncating(#[case] value: &str) {
        // Regression: `atoi::atoi` parses the longest digit *prefix*, so all
        // of these silently truncated ("3x" → 3, "1.5" → 1) before the
        // full-consumption check. They must be parse errors.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let xml = format!("<data><row><v>{value}</v></row></data>");
        let err = parse_document(xml.as_bytes(), &config).unwrap_err();
        assert!(
            matches!(err, Error::ParseError { .. }),
            "value {value:?} must error, got: {err}"
        );
    }

    #[test]
    fn test_signed_and_overflow_integers_after_checked_parse() {
        // The checked-radix path must keep accepting signs and keep routing
        // overflow through the fallback for its precise error message.
        let record_batches = parse(
            r#"<data><row><v> -42 </v></row></data>"#,
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#,
        );
        assert_array_values!(
            record_batches.get("t").unwrap(),
            "v",
            vec![-42i32],
            Int32Array
        );

        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let err = parse_document(
            b"<data><row><v>99999999999</v></row></data>".as_slice(),
            &config,
        )
        .unwrap_err();
        assert!(matches!(err, Error::ParseError { .. }), "got: {err}");
        assert!(err.to_string().contains("too large"), "got: {err}");
    }

    #[test]
    fn test_invalid_numeric_error_preserves_raw_untrimmed_value() {
        // Parsing consumes the trimmed slice, but diagnostics must show what
        // the document actually contained, whitespace included.
        let config = config_from_yaml!(
            r#"
            tables:
                - name: t
                  xml_path: /data
                  levels: [row]
                  fields:
                    - name: v
                      xml_path: /data/row/v
                      data_type: Int32
            "#
        );
        let err = parse_document(r#"<data><row><v> 3x </v></row></data>"#.as_bytes(), &config)
            .unwrap_err();
        assert!(matches!(err, Error::ParseError { .. }), "got: {err}");
        assert!(err.to_string().contains("' 3x '"), "got: {err}");
    }
}
