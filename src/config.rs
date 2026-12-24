//! Configuration: the mapping from XML paths to Arrow tables and fields.
//!
//! A [`Config`] is normally written as YAML and loaded with
//! [`Config::from_yaml_file`] or [`Config::from_yaml_str`], but it is an
//! ordinary struct and [`Config::builder`] builds one in Rust.
//!
//! Everything is validated up front: [`Config::validate`] runs when a config
//! is built or loaded, and again in `Parser::new`. A configuration mistake is
//! an error at load rather than a wrong column at parse.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::BufWriter,
    path::Path,
};

use crate::errors::{ConfigIssue, ConversionKind, Error, Result};
use arrow::datatypes::DataType;
use serde::{Deserialize, Serialize, de::IgnoredAny};

/// Configuration for the XML parser.
///
/// Marked `#[non_exhaustive]`: start from [`ParserOptions::default`] and set
/// the fields you care about, so that an option added in a later release does
/// not break your build.
///
/// ```rust
/// use xml2arrow::ParserOptions;
///
/// let mut options = ParserOptions::default();
/// options.trim_text = true;
/// ```
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[non_exhaustive]
pub struct ParserOptions {
    /// Whether to trim the whitespace around an element's text. Defaults to
    /// false. Whitespace inside the value stays, and so does whitespace written
    /// as CDATA or a character reference. Attributes are never trimmed.
    #[serde(default)]
    pub trim_text: bool,
    /// Optional XML paths where parsing should stop after the closing tag.
    #[serde(default)]
    pub stop_at_paths: Vec<String>,
    /// Whether quick-xml should verify each closing tag's name matches the
    /// most recently opened tag. Defaults to `true` — malformed inputs
    /// surface as a parsing error.
    ///
    /// Setting `false` skips that per-end-tag check, a measurable ~2–6%
    /// throughput improvement on representative workloads. The trade-off
    /// is that an opening/closing-tag mismatch (e.g. `<a>...</b>`) is no
    /// longer rejected; the parser will silently emit an `Event::End` and
    /// the parser will close the innermost open element regardless, which can
    /// yield subtly wrong row counts. Only use when you trust the input
    /// to be well-formed (e.g. produced by your own pipeline).
    #[serde(default = "default_true")]
    pub validate_closing_tags: bool,
    /// Whether quick-xml should reject duplicate attribute names on a single
    /// element. Defaults to `true` — duplicates surface as a parsing error.
    ///
    /// Setting `false` disables that check. Beyond skipping an O(n²) scan
    /// over an element's attributes, this removes a heap allocation that
    /// quick-xml otherwise makes **per attribute-bearing element** (it
    /// records each key's byte range in a `Vec` to compare against). On
    /// attribute-heavy documents that allocation is the dominant cost of
    /// the check. The trade-off mirrors `validate_closing_tags`: a
    /// malformed element with a duplicated attribute is no longer rejected.
    /// Because field values accumulate by appending, a duplicated attribute's
    /// values are concatenated rather than reported as an error. Only disable
    /// when the input is trusted to be well-formed.
    ///
    /// This is about the very same attribute, written twice on one element. If
    /// a field gets two values in one row in another way, from a repeated
    /// element or from `id` and `x:id`, that is an error with either setting.
    #[serde(default = "default_true")]
    pub validate_attributes: bool,
    /// Whether to strip XML namespace prefixes from element and attribute
    /// names before matching them against configured paths. Defaults to
    /// `true` — `<ns:sensor>` matches a config path of `sensor`.
    ///
    /// Internally `true` resolves each name with quick-xml's `local_name()`,
    /// which scans the name for a `:` separator on **every** element and
    /// attribute. For documents that use no namespace prefixes (the common
    /// case for the data XML this crate targets) that scan finds nothing and
    /// is pure overhead — a measurable ~4–7% of total parse time. Setting
    /// `false` uses the raw qualified name (`name()`) and skips the scan.
    ///
    /// The trade-off: with `false`, configured paths must spell out any
    /// prefix exactly as it appears in the document (`ns:sensor`, not
    /// `sensor`). For namespace-free input the two modes produce identical
    /// results, so disabling is free; only disable when your input either
    /// uses no prefixes or your config already encodes them.
    #[serde(default = "default_true")]
    pub strip_namespaces: bool,
    /// Whether to fail the parse when a configured field never captured a
    /// value anywhere in the document. Defaults to `false`.
    ///
    /// The usual cause is a misspelled `xml_path`, whose symptom is otherwise
    /// a silently all-null or all-empty column — the config looks fine and the
    /// data looks wrong. With this enabled, every offending field is reported
    /// at once as [`Error::UnmatchedFields`](crate::errors::Error).
    ///
    /// Off by default because a field that legitimately appears in only *some*
    /// documents is a normal configuration, and enabling it would change the
    /// outcome of parses that work today. A future release makes strictness
    /// the default and moves the opt-out to the field.
    ///
    /// **Interaction with [`stop_at_paths`](Self::stop_at_paths):** stopping
    /// early guarantees that every field below the stop path captures nothing,
    /// so combining the two reports those fields as unmatched. That is
    /// accurate but rarely what the caller means, and the error says so rather
    /// than blaming the spelling. Use one or the other, or split the config so
    /// that the header-only parse configures only header fields.
    #[serde(default)]
    pub error_on_unmatched_fields: bool,
    /// Maximum number of bytes a single field value may accumulate, or `None`
    /// (the default) for no limit.
    ///
    /// Element text arrives as a series of events — text, CDATA, resolved
    /// character references — that append into one value, so an adversarial or
    /// corrupt document can otherwise grow a single value without bound. Once
    /// the cap would be crossed the parser stops appending and the row raises
    /// [`Error::ValueTooLarge`](crate::errors::Error) when it finalizes.
    ///
    /// This bounds *our* accumulation, not the XML reader's: quick-xml still
    /// materializes each individual event before we see it, so one enormous
    /// text node is still buffered once by the reader. The guard is what keeps
    /// many such events from adding up.
    #[serde(default)]
    pub max_value_bytes: Option<usize>,
    /// Whether to accept a document that ends while elements are still open.
    /// Defaults to `false`.
    ///
    /// A document cut short mid-element yields the rows parsed before the cut,
    /// which is indistinguishable from a complete parse — silent data loss. By
    /// default such input raises
    /// [`Error::TruncatedInput`](crate::errors::Error) and no batches are
    /// returned.
    ///
    /// Set to `true` only for recovery tooling that deliberately reads partial
    /// documents (salvaging a killed writer's output, tailing a log). To stop
    /// parsing early at a *known* point instead, use
    /// [`stop_at_paths`](Self::stop_at_paths), which is unaffected by this
    /// option.
    #[serde(default)]
    pub allow_truncated_input: bool,
}

impl Default for ParserOptions {
    fn default() -> Self {
        Self {
            trim_text: false,
            stop_at_paths: Vec::new(),
            validate_closing_tags: true,
            validate_attributes: true,
            strip_namespaces: true,
            error_on_unmatched_fields: false,
            max_value_bytes: None,
            allow_truncated_input: false,
        }
    }
}

fn default_true() -> bool {
    true
}

/// Splits an XML path into its segments using the same rules as the path
/// tree: the leading `/` is ignored and empty segments (double or
/// trailing slashes) are skipped. Validation and runtime matching must agree
/// on what a "path" is, so this mirrors `lower_v1::steps`.
pub(crate) fn path_segments(path: &str) -> impl DoubleEndedIterator<Item = &str> {
    path.trim_start_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
}

/// Whether `path` has a `.` or `..` segment.
///
/// No element can match one: an XML name cannot be `.` or `..`, so such a path
/// silently matches nothing, and a table built on it has no rows or a column
/// that is never filled.
pub(crate) fn has_dot_segment(path: &str) -> bool {
    path_segments(path).any(|segment| segment == "." || segment == "..")
}

/// Returns true when `descendant` is equal to or nested under `ancestor`,
/// compared segment-wise. A plain string prefix test is not enough:
/// `/root/items_other` starts with `/root/item` as a string but is not under
/// it as a path. The root path `/` has no segments, so everything is under it.
pub(crate) fn path_is_under(descendant: &str, ancestor: &str) -> bool {
    // Fast path for canonical spellings: a character-level prefix whose cut
    // lands on a segment boundary is exactly the segment-wise relation.
    // Validation runs once per `Parser::new`, but that fixed cost dominates
    // tiny-document parses, so the common case stays a single memcmp.
    if let Some(rest) = descendant.strip_prefix(ancestor)
        && (rest.is_empty() || rest.starts_with('/') || ancestor.ends_with('/'))
    {
        return true;
    }
    // Slow path normalizes non-canonical spellings (duplicate/trailing
    // slashes, missing leading slash).
    let mut descendant_segments = path_segments(descendant);
    path_segments(ancestor).all(|segment| descendant_segments.next() == Some(segment))
}

/// Returns true when two paths resolve to the same path node, i.e. their
/// normalized segment sequences are identical regardless of spelling
/// ("/data", "data" and "/data/" are all the same path).
pub(crate) fn paths_equal(a: &str, b: &str) -> bool {
    path_segments(a).eq(path_segments(b))
}

/// Returns true when `descendant` is nested *strictly* inside `ancestor`:
/// under it, and not the same path.
///
/// "Is this table inside that one?" and "is this table inside or equal to that
/// one?" have different right answers wherever one table's element is compared
/// with another's, so the strict relation is named once here.
pub(crate) fn path_is_strictly_under(descendant: &str, ancestor: &str) -> bool {
    !paths_equal(descendant, ancestor) && path_is_under(descendant, ancestor)
}

/// The YAML library counts a byte order mark as a column. The first key is then
/// indented further than the second, which it takes for a new document.
pub(crate) fn without_byte_order_mark(yaml: &[u8]) -> &[u8] {
    yaml.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(yaml)
}

/// The version a YAML file declares, whatever that is, and even if the rest of
/// it means nothing to a [`Config`]. `None` if there is none, or if the file is
/// not a YAML map.
fn declared_version(yaml: &[u8]) -> Option<yaml_serde::Value> {
    #[derive(Deserialize)]
    struct Declared {
        #[serde(default)]
        version: Option<yaml_serde::Value>,
    }
    yaml_serde::from_slice::<Declared>(without_byte_order_mark(yaml))
        .ok()?
        .version
}

/// Whether a file has to be read by the rules of version 1. That includes files
/// that cannot be read at all, whose errors were always those of version 1.
pub(crate) fn is_version_1(yaml: &[u8]) -> bool {
    declared_version(yaml)
        .is_none_or(|version| version.as_u64() == Some(1) || version.as_str() == Some("1"))
}

/// The issue with a declared configuration version, if a [`Config`] cannot hold
/// it. A config without one is version 1.
fn unsupported_version(version: Option<u32>) -> Option<ConfigIssue> {
    match version {
        None | Some(1) => None,
        Some(version) => Some(ConfigIssue::UnsupportedConfigVersion { version }),
    }
}

/// Top-level configuration for XML to Arrow conversion.
///
/// This struct holds a collection of `TableConfig` structs, each defining how a specific
/// part of the XML document should be parsed into an Arrow table.
///
/// Marked `#[non_exhaustive]`: build one with [`Config::builder`], or load it
/// from YAML, so that a configuration key added in a later release does not
/// break your build. The fields stay public for reading and mutation.
///
/// ```rust
/// use xml2arrow::config::{Config, DType, FieldConfigBuilder, TableConfig};
///
/// let config = Config::builder()
///     .table(
///         TableConfig::builder("items", "/data")
///             .field(FieldConfigBuilder::new("value", "/data/item/value", DType::Int32).build()?)
///             .build(),
///     )
///     .build()?;
/// # Ok::<(), xml2arrow::Error>(())
/// ```
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[non_exhaustive]
pub struct Config {
    /// The version of the configuration format the config is written in.
    ///
    /// Absent, or `1`, is the only format a `Config` can hold. Any other
    /// version is rejected by [`Config::validate`], because its keys would
    /// otherwise be ignored and the document parsed under rules the author did
    /// not choose. A version 2 file is loaded with
    /// [`Parser::from_yaml_file`](crate::Parser::from_yaml_file).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    /// A vector of `TableConfig` structs, each defining a table to be extracted from the XML.
    pub tables: Vec<TableConfig>,
    /// Parser options.
    #[serde(default)]
    pub parser_options: ParserOptions,
    /// What the file has under `metadata`, for `migrate` to take along. Set by
    /// [`Config::from_yaml_bytes`] rather than by serde, so that nothing in it
    /// can keep a config from loading.
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Metadata>,
}

/// The user's own data in a config. The parser has no use for it.
///
/// `None` if it cannot be kept. Version 1 ignores keys it does not know, whatever
/// is in them, and that includes what the YAML library refuses to hold, such as
/// a map with the same key twice.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Metadata(pub Option<yaml_serde::Value>);

impl Metadata {
    /// Of a file that is known to load as a [`Config`].
    fn of_file(yaml: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Annotated {
            metadata: Option<yaml_serde::Value>,
        }
        // Spares nearly all files the second reading.
        if !yaml.windows(8).any(|text| text == b"metadata") {
            return None;
        }
        if let Ok(file) = yaml_serde::from_slice::<Annotated>(yaml) {
            return file.metadata.map(|value| Self(Some(value)));
        }
        // Only its presence matters now, so a key that is there twice is fine.
        let file: HashMap<String, IgnoredAny> = yaml_serde::from_slice(yaml).ok()?;
        file.contains_key("metadata").then_some(Self(None))
    }
}

impl Config {
    /// Starts building a configuration in code.
    ///
    /// [`ConfigBuilder::build`] runs [`Config::validate`], so a config
    /// obtained this way is as trustworthy as one loaded from YAML.
    #[must_use]
    pub fn builder() -> ConfigBuilder {
        ConfigBuilder::default()
    }

    /// Validates the configuration for structural correctness and field constraints.
    ///
    /// Checks performed:
    /// - `version` must be absent or `1`.
    /// - Table names must be non-empty and unique across the configuration.
    /// - Table `xml_path` values must be non-empty and unique (segment-wise):
    ///   the path tree stores one table per path node, so a duplicate
    ///   would silently starve the earlier table of rows.
    /// - Field names must be non-empty and unique within each table.
    /// - Field `xml_path` values must be non-empty.
    /// - Field `xml_path` must be a descendant of (or equal to) the parent table's
    ///   `xml_path`, compared per path segment. The root table `/` allows any field path.
    /// - Scale/offset may only be used with Float32 and Float64 fields.
    ///
    /// # Errors
    ///
    /// Returns an error if any of the above constraints are violated.
    pub fn validate(&self) -> Result<()> {
        // First, because under another version no other finding means anything.
        if let Some(issue) = unsupported_version(self.version) {
            return Err(issue.into());
        }
        // One pass per table rather than one pass per concern, so the first
        // error a broken config reports is the first problem in document
        // order rather than the first problem of whichever kind is checked
        // earliest. The helpers below are in the order a reader meets their
        // keys in the YAML.
        let mut table_names = HashSet::with_capacity(self.tables.len());
        for (table_idx, table) in self.tables.iter().enumerate() {
            Self::validate_table_name(table, &mut table_names)?;
            let table_path = self.validate_table_path(table, table_idx)?;
            Self::validate_table_fields(table, table_path)?;
        }
        Ok(())
    }

    /// A table's name must be non-empty and unique: output is keyed by name,
    /// so a second table of the same name would replace the first.
    fn validate_table_name<'a>(
        table: &'a TableConfig,
        table_names: &mut HashSet<&'a String>,
    ) -> Result<()> {
        if table.name.is_empty() {
            return Err(ConfigIssue::EmptyTableName.into());
        }
        if !table_names.insert(&table.name) {
            return Err(ConfigIssue::DuplicateTableName {
                name: table.name.clone(),
            }
            .into());
        }
        Ok(())
    }

    /// A table must name an element, and no earlier table may name the same
    /// one. Returns the path, which the field checks compare against.
    fn validate_table_path<'a>(&self, table: &'a TableConfig, table_idx: usize) -> Result<&'a str> {
        // `xml_path` is optional in the struct so that a later format can
        // spell the element with a different key; until one exists, a table
        // without it names no element at all.
        let Some(table_path) = table.xml_path.as_deref() else {
            return Err(ConfigIssue::TablePathMissing {
                table: table.name.clone(),
            }
            .into());
        };
        if table_path.is_empty() {
            return Err(ConfigIssue::EmptyTablePath {
                table: table.name.clone(),
            }
            .into());
        }
        // Duplicate-path detection compares normalized segments so that
        // "/data", "data" and "/data/" — which all resolve to the same
        // path node — count as duplicates. A pairwise scan (rather than a
        // hash set of built keys) keeps `Parser::new` free of per-table
        // allocations; table counts are small.
        for earlier_table in &self.tables[..table_idx] {
            if paths_equal(earlier_table.scope(), table_path) {
                return Err(ConfigIssue::DuplicateTablePath {
                    table_a: earlier_table.name.clone(),
                    table_b: table.name.clone(),
                    path: table_path.to_string(),
                }
                .into());
            }
        }
        Ok(table_path)
    }

    /// Each field needs a name unique within its table, a location inside the
    /// table's element, and a data type its scale and offset apply to.
    fn validate_table_fields(table: &TableConfig, table_path: &str) -> Result<()> {
        let mut field_names = HashSet::with_capacity(table.fields.len());
        for field in &table.fields {
            if field.name.is_empty() {
                return Err(ConfigIssue::EmptyFieldName {
                    table: table.name.clone(),
                }
                .into());
            }
            if !field_names.insert(&field.name) {
                return Err(ConfigIssue::DuplicateFieldName {
                    table: table.name.clone(),
                    field: field.name.clone(),
                }
                .into());
            }
            let Some(field_path) = field.xml_path.as_deref() else {
                return Err(ConfigIssue::FieldPathMissing {
                    table: table.name.clone(),
                    field: field.name.clone(),
                }
                .into());
            };
            if field_path.is_empty() {
                return Err(ConfigIssue::EmptyFieldPath {
                    table: table.name.clone(),
                    field: field.name.clone(),
                }
                .into());
            }

            // Compared per segment: the root table "/" has no segments and so
            // accepts any field path.
            if !path_is_under(field_path, table_path) {
                return Err(ConfigIssue::FieldPathNotUnderTable {
                    table: table.name.clone(),
                    table_path: table_path.to_string(),
                    field: field.name.clone(),
                    field_path: field_path.to_string(),
                }
                .into());
            }

            field.validate()?;
        }
        Ok(())
    }

    /// Creates a `Config` struct from a YAML configuration file.
    ///
    /// This function reads a YAML file at the given path, deserializes it into a
    /// `Config` struct, and runs [`Config::validate`] on the result — a config
    /// obtained here is always structurally valid.
    ///
    /// # Arguments
    ///
    /// *   `path`: The path to the YAML configuration file.
    ///
    /// # Returns
    ///
    /// A `Result` containing:
    ///
    /// *   `Ok(Config)`: The deserialized and validated `Config` struct.
    /// *   `Err(Error)`: An `Error` value if the file cannot be opened, read, or
    ///     parsed as YAML, or if the configuration fails validation.
    ///
    /// # Errors
    ///
    /// This function may return the following errors:
    ///
    /// *   `Error::Io`: If an I/O error occurs while opening or reading the file.
    /// *   `Error::Yaml`: If there is an error parsing the YAML data.
    /// *   `Error::InvalidConfig`: If the configuration fails [`Config::validate`]
    ///     (e.g. duplicate table names, a field path not under its table path).
    /// *   `Error::UnsupportedConversion`: If a scale/offset is configured on a
    ///     non-float field.
    pub fn from_yaml_file(path: impl AsRef<Path>) -> Result<Self> {
        Self::from_yaml_bytes(&std::fs::read(path)?)
    }

    /// Parses a `Config` from a YAML string, validating it.
    ///
    /// The counterpart to [`Config::from_yaml_file`] for callers that already
    /// hold the YAML — an embedded default, a config fetched over the network,
    /// a string built by a tool, or a test that would rather not touch the
    /// filesystem. Validation runs here too, so a config obtained this way is
    /// always structurally valid.
    ///
    /// ```rust
    /// use xml2arrow::Config;
    ///
    /// let config = Config::from_yaml_str(r#"
    /// tables:
    ///   - name: items
    ///     xml_path: /data
    ///     levels: []
    ///     fields:
    ///       - {name: value, xml_path: /data/item/value, data_type: Int32}
    /// "#)?;
    /// assert_eq!(config.tables.len(), 1);
    /// # Ok::<(), xml2arrow::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// *   [`Error::Yaml`]: the string is not valid YAML, or does not describe
    ///     a configuration.
    /// *   [`Error::InvalidConfig`]: the configuration parsed but failed
    ///     [`Config::validate`].
    /// *   [`Error::UnsupportedConversion`]: a scale or offset on a field whose
    ///     type does not support one.
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        Self::from_yaml_bytes(yaml.as_bytes())
    }

    /// Deserializes and validates, for both YAML loaders.
    ///
    /// A config for another version may lack a key this one requires, and then
    /// fails here before validation can look at its version. The version is the
    /// useful thing to report, so a failure reads it on its own first.
    pub(crate) fn from_yaml_bytes(yaml: &[u8]) -> Result<Self> {
        let yaml = without_byte_order_mark(yaml);
        let mut config: Config = yaml_serde::from_slice(yaml).map_err(|error| {
            let version = declared_version(yaml).and_then(|version| match version.as_str() {
                Some("2-preview") => Some(2),
                _ => version.as_u64()?.try_into().ok(),
            });
            unsupported_version(version).map_or_else(|| Error::Yaml(error), Error::from)
        })?;
        config.validate()?;
        config.metadata = Metadata::of_file(yaml);
        Ok(config)
    }

    /// Writes the `Config` struct to a YAML file.
    ///
    /// This function serializes the `Config` struct to YAML format and writes it to a file at the given path.
    ///
    /// # Arguments
    ///
    /// *   `path`: The path to the output YAML file.
    ///
    /// # Returns
    ///
    /// A `Result` containing:
    ///
    /// *   `Ok(())`: If the `Config` was successfully written to the file.
    /// *   `Err(Error)`: An `Error` value if the file cannot be created or the `Config` cannot be serialized to YAML.
    ///
    /// # Errors
    ///
    /// This function may return the following errors:
    ///
    /// *   `Error::Io`: If an I/O error occurs while creating or writing to the file.
    /// *   `Error::Yaml`: If there is an error serializing the `Config` to YAML.
    pub fn to_yaml_file(&self, path: impl AsRef<Path>) -> Result<()> {
        let file = File::create(path)?;
        let writer = BufWriter::new(file);
        yaml_serde::to_writer(writer, self).map_err(Error::Yaml)
    }

    /// Checks if the configuration contains any fields that require attribute parsing.
    ///
    /// This method iterates through all tables and their fields in the configuration and returns
    /// `true` if any field's XML path contains the "@" symbol, indicating that it targets an attribute.
    ///
    /// # Returns
    ///
    /// `true` if the configuration contains at least one attribute to parse, `false` otherwise.
    #[must_use]
    pub fn requires_attribute_parsing(&self) -> bool {
        for table in &self.tables {
            for field in &table.fields {
                if field.path().contains('@') {
                    return true;
                }
            }
        }
        false
    }
}

/// Configuration for an XML table to be parsed into an Arrow record batch.
///
/// This struct defines how an XML structure should be interpreted as a table:
/// the path to the element whose configured direct children delimit rows, the
/// index columns linking nested tables (`levels`), and the configuration of
/// the fields (columns) within the table.
///
/// Marked `#[non_exhaustive]`: build one with [`TableConfig::builder`] or
/// [`TableConfig::new`], so that a key added in a later release does not break
/// your build. The fields stay public for reading and mutation.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[non_exhaustive]
pub struct TableConfig {
    /// The name of the table.
    pub name: String,
    /// The XML path to the table elements. For example `/data/dataset/table`.
    ///
    /// Optional in the type, required in practice: a table without it fails
    /// validation. It is an `Option` so that a later configuration format can
    /// spell the element with a different key without another breaking change
    /// to this struct. Read it through [`TableConfig::scope`], which keeps
    /// working whichever key a config uses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xml_path: Option<String>,
    /// The levels of nesting for this table. This is used to create the indices for nested tables.
    /// For example if the `xml_path` is `/data/dataset/table/item/properties` the levels should
    /// be `["table", "properties"]`.
    pub levels: Vec<String>,
    /// A vector of `FieldConfig` structs, each defining a field (column) in the table.
    pub fields: Vec<FieldConfig>,
}

impl TableConfig {
    /// Creates a table configuration from all of its parts.
    ///
    /// `xml_path` is the element whose configured children delimit rows,
    /// `levels` names the index columns that link this table to its
    /// ancestors, and `fields` are its columns. Use [`TableConfig::builder`]
    /// for a table without `levels`.
    #[must_use]
    pub fn new(name: &str, xml_path: &str, levels: Vec<String>, fields: Vec<FieldConfig>) -> Self {
        Self {
            name: name.to_string(),
            xml_path: Some(xml_path.to_string()),
            levels,
            fields,
        }
    }

    /// The path of the element that scopes this table, for example
    /// `/data/dataset/table`.
    ///
    /// Prefer this to reading [`TableConfig::xml_path`] directly: the accessor
    /// stays the same when a later configuration format spells the element
    /// with another key. Empty only for a table that names no element, which
    /// validation rejects.
    #[must_use]
    pub fn scope(&self) -> &str {
        self.xml_path.as_deref().unwrap_or_default()
    }

    /// Starts building a table configuration, adding fields one at a time.
    ///
    /// The builder has no method for `levels`: a table that needs them is
    /// built with [`TableConfig::new`], or sets the public field afterwards.
    #[must_use]
    pub fn builder(name: &str, xml_path: &str) -> TableConfigBuilder {
        TableConfigBuilder {
            name: name.to_string(),
            xml_path: xml_path.to_string(),
            fields: Vec::new(),
        }
    }
}

/// A builder for [`Config`], created by [`Config::builder`].
#[derive(Debug, Default)]
pub struct ConfigBuilder {
    tables: Vec<TableConfig>,
    parser_options: ParserOptions,
}

impl ConfigBuilder {
    /// Appends one table.
    #[must_use]
    pub fn table(mut self, table: TableConfig) -> Self {
        self.tables.push(table);
        self
    }

    /// Appends several tables.
    #[must_use]
    pub fn tables(mut self, tables: impl IntoIterator<Item = TableConfig>) -> Self {
        self.tables.extend(tables);
        self
    }

    /// Replaces the parser options, which otherwise are
    /// [`ParserOptions::default`].
    #[must_use]
    pub fn parser_options(mut self, parser_options: ParserOptions) -> Self {
        self.parser_options = parser_options;
        self
    }

    /// Validates and returns the configuration.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] or [`Error::UnsupportedConversion`]
    /// for any violation listed on [`Config::validate`].
    pub fn build(self) -> Result<Config> {
        let config = Config {
            metadata: None,
            version: None,
            tables: self.tables,
            parser_options: self.parser_options,
        };
        config.validate()?;
        Ok(config)
    }
}

/// A builder for [`TableConfig`], created by [`TableConfig::builder`].
#[derive(Debug)]
pub struct TableConfigBuilder {
    name: String,
    xml_path: String,
    fields: Vec<FieldConfig>,
}

impl TableConfigBuilder {
    /// Appends one field (column).
    #[must_use]
    pub fn field(mut self, field: FieldConfig) -> Self {
        self.fields.push(field);
        self
    }

    /// Appends several fields (columns).
    #[must_use]
    pub fn fields(mut self, fields: impl IntoIterator<Item = FieldConfig>) -> Self {
        self.fields.extend(fields);
        self
    }

    /// Returns the assembled table configuration.
    ///
    /// Infallible by design: the checks that could fail here, such as unique
    /// names and paths that agree across tables, need the whole configuration
    /// and run in [`ConfigBuilder::build`] and [`Config::validate`].
    #[must_use]
    pub fn build(self) -> TableConfig {
        TableConfig {
            name: self.name,
            xml_path: Some(self.xml_path),
            levels: Vec::new(),
            fields: self.fields,
        }
    }
}

/// Configuration for a single field within an XML table.
///
/// This struct defines how a specific XML element or attribute should be extracted and
/// converted into an Arrow column.
///
/// Marked `#[non_exhaustive]`: build one with [`FieldConfigBuilder`], so that
/// a per-field key added in a later release does not break your build.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[non_exhaustive]
pub struct FieldConfig {
    /// The name of the field (and the name of the resulting Arrow column).
    pub name: String,
    /// The XML path to the element or attribute.
    ///
    /// Optional in the type, required in practice: a field without it fails
    /// validation. It is an `Option` so that a later configuration format can
    /// spell the location with a different key without another breaking
    /// change to this struct. Read it through [`FieldConfig::path`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xml_path: Option<String>,
    /// The data type of the field. This determines the Arrow data type of the resulting column.
    pub data_type: DType,
    /// Whether the field is nullable (can contain null values). Defaults to false.
    ///
    /// A value is *missing* when the element/attribute is absent, empty, or
    /// (for numeric and boolean fields) whitespace-only. When `nullable` is
    /// `false`, a missing value raises `MissingRequiredField` — with one
    /// long-standing exception: **`Utf8` fields append an empty string
    /// instead of erroring**.
    #[serde(default)]
    pub nullable: bool,
    /// Multiplier applied to `Float32`/`Float64` values:
    /// `value = (value * scale) + offset`. Rejected on any other data type.
    pub scale: Option<f64>,
    /// Constant added to `Float32`/`Float64` values *after* scaling:
    /// `value = (value * scale) + offset`. Rejected on any other data type.
    pub offset: Option<f64>,
}

impl FieldConfig {
    /// The location this field reads, as the configuration spells it: for
    /// example `/data/item/value`, or `/data/item/@id` for an attribute.
    ///
    /// Prefer this to reading [`FieldConfig::xml_path`] directly: the accessor
    /// stays the same when a later configuration format spells the location
    /// with another key. Empty only for a field that names no location, which
    /// validation rejects.
    #[must_use]
    pub fn path(&self) -> &str {
        self.xml_path.as_deref().unwrap_or_default()
    }

    /// Validates that scale/offset are only used with floating point data types.
    ///
    /// # Errors
    ///
    /// Returns an error if scale or offset is set on a non-float data type.
    pub fn validate(&self) -> Result<()> {
        match self.data_type {
            DType::Float32 | DType::Float64 => Ok(()),
            _ => {
                if self.scale.is_some() {
                    return Err(Error::UnsupportedConversion {
                        conversion: ConversionKind::Scaling,
                        data_type: format!("{:?}", self.data_type),
                    });
                }
                if self.offset.is_some() {
                    return Err(Error::UnsupportedConversion {
                        conversion: ConversionKind::Offset,
                        data_type: format!("{:?}", self.data_type),
                    });
                }
                Ok(())
            }
        }
    }
}
/// A builder for configuring a `FieldConfig` struct.
///
/// This builder allows you to set the various properties of a field
/// definition within a table configuration for parsing XML data.
#[derive(Default)]
pub struct FieldConfigBuilder {
    name: String,
    xml_path: String,
    data_type: DType,
    nullable: bool,
    scale: Option<f64>,
    offset: Option<f64>,
}

impl FieldConfigBuilder {
    /// Creates a new `FieldConfigBuilder` with the provided name, XML path, and data type.
    ///
    /// This is the starting point for building a `FieldConfig`.
    ///
    /// # Arguments
    ///
    /// * `name` - The name of the field.
    /// * `xml_path` - The XML path that points to the location of the field data in the XML document.
    /// * `data_type` - The data type of the field.
    ///
    /// # Returns
    ///
    /// A new `FieldConfigBuilder` instance with the provided properties.
    #[must_use]
    pub fn new(name: &str, xml_path: &str, data_type: DType) -> Self {
        Self {
            name: name.to_string(),
            xml_path: xml_path.to_string(),
            data_type,
            ..Default::default()
        }
    }

    /// Sets the `nullable` flag for the field configuration being built.
    ///
    /// This method allows you to specify whether the field can be null (missing data) in the XML document.
    ///
    /// # Arguments
    ///
    /// * `nullable` - A boolean value indicating whether the field is nullable.
    ///
    /// # Returns
    ///
    /// The builder instance itself, allowing for method chaining.
    #[must_use]
    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// Sets the `scale` factor for the field configuration being built.
    ///
    /// This method is typically used with float data types to specify the scale factor.
    ///
    /// # Arguments
    ///
    /// * `scale` - The scale factor as an f64 value.
    ///
    /// # Returns
    ///
    /// The builder instance itself, allowing for method chaining.
    #[must_use]
    pub fn scale(mut self, scale: f64) -> Self {
        self.scale = Some(scale);
        self
    }

    /// Sets the `offset` value for the field configuration being built.
    ///
    /// This method can be used with float data types to specify an offset value.
    ///
    /// # Arguments
    ///
    /// * `offset` - The offset value as an f64 value.
    ///
    /// # Returns
    ///
    /// The builder instance itself, allowing for method chaining.
    #[must_use]
    pub fn offset(mut self, offset: f64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Consumes the builder and builds the final `FieldConfig` struct.
    ///
    /// This method takes the configuration set on the builder and returns a new `FieldConfig` instance.
    ///
    /// # Returns
    ///
    /// A `FieldConfig` struct with the configured properties.
    ///
    /// # Errors
    ///
    /// Returns an error if scale or offset is set on a non-float data type.
    pub fn build(self) -> Result<FieldConfig> {
        let cfg = FieldConfig {
            name: self.name,
            xml_path: Some(self.xml_path),
            data_type: self.data_type,
            nullable: self.nullable,
            scale: self.scale,
            offset: self.offset,
        };
        cfg.validate()?;
        Ok(cfg)
    }
}

/// Represents the data type of a field.
///
/// Marked `#[non_exhaustive]`: a `match` outside this crate needs a wildcard
/// arm, so that a data type added in a later release does not break your
/// build.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[non_exhaustive]
pub enum DType {
    /// `true`/`false`, and the other spellings boolean parsing accepts
    /// (`1`/`0`, `yes`/`no`, `on`/`off`, `t`/`f`, `y`/`n`), case-insensitive.
    Boolean,
    /// 32-bit float. Accepts `scale` and `offset`.
    Float32,
    /// 64-bit float. Accepts `scale` and `offset`.
    Float64,
    /// 8-bit signed integer.
    Int8,
    /// 8-bit unsigned integer.
    UInt8,
    /// 16-bit signed integer.
    Int16,
    /// 16-bit unsigned integer.
    UInt16,
    /// 32-bit signed integer.
    Int32,
    /// 32-bit unsigned integer.
    UInt32,
    /// 64-bit signed integer.
    Int64,
    /// 64-bit unsigned integer.
    UInt64,
    /// UTF-8 string, and the default. A missing non-nullable value yields an
    /// empty string rather than an error.
    #[default]
    Utf8,
}

impl DType {
    pub(crate) fn as_arrow_type(self) -> DataType {
        match self {
            DType::Boolean => DataType::Boolean,
            DType::Float32 => DataType::Float32,
            DType::Float64 => DataType::Float64,
            DType::Utf8 => DataType::Utf8,
            DType::Int8 => DataType::Int8,
            DType::UInt8 => DataType::UInt8,
            DType::Int16 => DataType::Int16,
            DType::UInt16 => DataType::UInt16,
            DType::Int32 => DataType::Int32,
            DType::UInt32 => DataType::UInt32,
            DType::Int64 => DataType::Int64,
            DType::UInt64 => DataType::UInt64,
        }
    }
}

/// Creates a `Config` struct from a YAML string literal.
///
/// This is a convenience wrapper around [`Config::from_yaml_str`]. It is intended for tests and small examples where the
/// YAML is known to be valid at the call site — invalid YAML or a failing
/// validation will `panic!`. For production code that loads YAML from user
/// input or files, call [`Config::from_yaml_file`] or
/// [`Config::from_yaml_str`] and handle the error.
///
/// The macro is purely syntactic convenience: the YAML string is parsed at
/// runtime, when the expanded expression is evaluated. Rust does not support
/// compile-time YAML deserialization without a procedural macro.
#[macro_export]
macro_rules! config_from_yaml {
    ($yaml:expr) => {{
        // Only `$crate` paths: the caller's crate need not depend on anything
        // xml2arrow itself uses.
        match $crate::config::Config::from_yaml_str($yaml) {
            Ok(config) => config,
            Err($crate::Error::Yaml(e)) => panic!("Invalid YAML configuration: {}", e),
            Err(e) => panic!("Invalid configuration: {:?}", e),
        }
    }};
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use rstest::rstest;

    #[rstest]
    fn test_config_yaml_roundtrip_preserves_values(
        #[values(
            Config {
                metadata: None,
 version: None,
                parser_options: Default::default(),
                tables: vec![
                    TableConfig::new("table1", "/path/to", vec![], vec![
                        FieldConfigBuilder::new("string_field", "/path/to/string_field", DType::Utf8)
                            .nullable(true)
                            .build()
                            .unwrap(),
                        FieldConfigBuilder::new("int32_field", "/path/to/int32_field", DType::Int32)
                            .build()
                            .unwrap(),
                        FieldConfigBuilder::new("float64_field", "/path/to/float64_field", DType::Float64)
                            .nullable(true)
                            .scale(1.0e-9)
                            .offset(1.0e-3)
                            .build()
                            .unwrap(),
                        ]
                    ),
                ],
            },
            Config {
                metadata: None,
 version: None,
                parser_options: Default::default(),
                tables: vec![]
            }
        )]
        config: Config,
    ) {
        // Write to a temporary file
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        let path = temp_file.path().to_path_buf();
        config.to_yaml_file(&path).unwrap();

        // Read from the same file
        let read_config = Config::from_yaml_file(&path).unwrap();

        // Check if the read config is the same as the original
        assert_eq!(config, read_config);
    }

    #[test]
    fn test_invalid_yaml_file_returns_error() {
        let invalid_yaml = "tables:\n  - name: table1\n    row_element: /path\n    fields:\n      - name: field1\n        xml_path: path\n        type: InvalidType\n        nullable: true";
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        let path = temp_file.path().to_path_buf();
        std::fs::write(&path, invalid_yaml).unwrap();
        let result = Config::from_yaml_file(&path);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::Yaml(_)));
    }

    #[test]
    fn test_missing_yaml_file_returns_error() {
        let result = Config::from_yaml_file(PathBuf::from("not_existing.yaml"));
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::Io(_)));
    }

    /// The string constructor must agree with the file one on all three
    /// outcomes, not just the happy path: same config from the same YAML, and
    /// the same error for YAML that is malformed or that describes an invalid
    /// configuration. A second parser that validated differently would be a
    /// second set of rules.
    #[test]
    fn from_yaml_str_matches_from_yaml_file() {
        let yaml = r"
tables:
  - name: items
    xml_path: /data
    levels: []
    fields:
      - {name: value, xml_path: /data/item/value, data_type: Int32}
";
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), yaml).unwrap();

        let from_file = Config::from_yaml_file(temp_file.path()).unwrap();
        let from_str = Config::from_yaml_str(yaml).unwrap();
        assert_eq!(from_file, from_str);
    }

    /// The builders are the only way to construct a config in code now that
    /// the structs are `#[non_exhaustive]`, so they must produce exactly what
    /// the same YAML does.
    #[test]
    fn builders_match_the_same_config_loaded_from_yaml() {
        let built = Config::builder()
            .table(
                TableConfig::builder("items", "/data")
                    .field(
                        FieldConfigBuilder::new("id", "/data/item/@id", DType::UInt32)
                            .build()
                            .unwrap(),
                    )
                    .fields([
                        FieldConfigBuilder::new("value", "/data/item/value", DType::Float64)
                            .nullable(true)
                            .scale(0.5)
                            .build()
                            .unwrap(),
                    ])
                    .build(),
            )
            .tables([TableConfig::new(
                "parts",
                "/data/item/parts",
                vec!["item".to_string()],
                vec![],
            )])
            .parser_options(ParserOptions {
                trim_text: true,
                ..Default::default()
            })
            .build()
            .unwrap();

        let loaded = Config::from_yaml_str(
            r#"
            tables:
              - name: items
                xml_path: /data
                levels: []
                fields:
                  - {name: id, xml_path: /data/item/@id, data_type: UInt32}
                  - {name: value, xml_path: /data/item/value, data_type: Float64, nullable: true, scale: 0.5}
              - name: parts
                xml_path: /data/item/parts
                levels: [item]
                fields: []
            parser_options:
              trim_text: true
            "#,
        )
        .unwrap();

        assert_eq!(built, loaded);
    }

    /// `ConfigBuilder::build` validates, so an invalid config cannot be
    /// obtained from it any more than from a YAML file.
    #[test]
    fn config_builder_rejects_an_invalid_config() {
        let table = || TableConfig::builder("items", "/data").build();
        let err = Config::builder()
            .table(table())
            .table(table())
            .build()
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::InvalidConfig {
                    reason: ConfigIssue::DuplicateTableName { .. }
                }
            ),
            "{err}"
        );
    }

    #[test]
    fn from_yaml_str_rejects_malformed_yaml() {
        assert!(matches!(
            Config::from_yaml_str("tables: [oh no: {"),
            Err(Error::Yaml(_))
        ));
    }

    /// Validation runs here too, so a config obtained this way is as
    /// trustworthy as one loaded from a file.
    #[test]
    fn from_yaml_str_validates() {
        let err = Config::from_yaml_str(
            r"
tables:
  - name: items
    xml_path: /data
    levels: []
    fields:
      - {name: value, xml_path: /elsewhere/value, data_type: Int32}
",
        )
        .unwrap_err();
        assert!(matches!(
            err,
            Error::InvalidConfig {
                reason: ConfigIssue::FieldPathNotUnderTable { .. }
            }
        ));
    }

    #[test]
    fn test_yaml_write_invalid_path_returns_error() {
        let config = Config {
            metadata: None,
            version: None,
            tables: vec![],
            parser_options: Default::default(),
        };
        let result = config.to_yaml_file(PathBuf::from("/not/existing/path/config.yaml"));
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::Io(_)));
    }

    #[test]
    fn test_field_nullable_defaults_to_false() {
        let yaml_string = r#"
            name: test_field
            xml_path: /path/to/field
            data_type: Utf8
            "#;

        let field_config: FieldConfig = yaml_serde::from_str(yaml_string).unwrap();
        assert!(!field_config.nullable);
    }

    #[test]
    fn test_parser_options_trim_text_defaults_to_false() {
        let yaml_string = r#"
            tables:
              - name: test_table
                xml_path: /root
                levels: []
                fields:
                  - name: bool_field
                    xml_path: /root/value
                    data_type: Boolean
                    nullable: true
            "#;

        let config: Config = yaml_serde::from_str(yaml_string).unwrap();
        assert!(
            !config.parser_options.trim_text,
            "trim_text should default to false"
        );
    }

    #[test]
    fn test_parser_options_strip_namespaces_defaults_to_true() {
        let yaml_string = r#"
            parser_options: {}
            tables: []
            "#;

        let config: Config = yaml_serde::from_str(yaml_string).unwrap();
        assert!(
            config.parser_options.strip_namespaces,
            "strip_namespaces should default to true"
        );
    }

    #[test]
    fn test_parser_options_strip_namespaces_set_explicitly() {
        let yaml_string = r#"
            parser_options:
              strip_namespaces: false
            tables: []
            "#;

        let config: Config = yaml_serde::from_str(yaml_string).unwrap();
        assert!(
            !config.parser_options.strip_namespaces,
            "strip_namespaces should be false when explicitly set"
        );
    }

    #[test]
    fn test_parser_options_trim_text_set_explicitly() {
        let yaml_string = r#"
            parser_options:
              trim_text: true
            tables: []
            "#;

        let config: Config = yaml_serde::from_str(yaml_string).unwrap();
        assert!(
            config.parser_options.trim_text,
            "trim_text should be true when explicitly set"
        );
    }

    #[test]
    fn test_empty_parser_options_uses_defaults() {
        let yaml_string = r#"
            parser_options: {}
            tables: []
            "#;

        let config: Config = yaml_serde::from_str(yaml_string).unwrap();
        assert!(
            !config.parser_options.trim_text,
            "trim_text should default to false when parser_options is empty"
        );
    }

    /// `migrate` takes `metadata` along, so a config remembers it, and whatever is
    /// in there must not keep a file from loading that loaded before.
    #[rstest]
    #[case::none("", None)]
    #[case::nothing("metadata:", None)]
    #[case::a_path_only("# metadata", None)]
    #[case::a_text("metadata: x", Some(Metadata(Some("x".into()))))]
    #[case::a_key_twice("metadata: {a: 1, a: 2}", Some(Metadata(None)))]
    #[case::there_twice("metadata: a\nmetadata: b", Some(Metadata(None)))]
    fn metadata_is_remembered(#[case] yaml: &str, #[case] expected: Option<Metadata>) {
        let yaml = format!("{yaml}\ntables: [{{name: t, xml_path: /r, levels: [], fields: []}}]");
        let config = Config::from_yaml_str(&yaml).unwrap();
        assert_eq!(config.metadata, expected);
    }

    #[test]
    fn metadata_survives_writing_the_config() {
        let config = Config::from_yaml_str(
            "metadata: {owner: me, versions: [v1.0, 2]}\n\
             tables: [{name: t, xml_path: /r, levels: [], fields: []}]",
        )
        .unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        config.to_yaml_file(file.path()).unwrap();
        assert_eq!(Config::from_yaml_file(file.path()).unwrap(), config);
    }

    /// Users embed extra annotations (`unit`, `description`, custom metadata)
    /// in their YAML for downstream tooling. The parser must ignore those
    /// keys at every level so the same file can serve both purposes. This
    /// is currently emergent from serde's default behavior — pin it down so
    /// a future `#[serde(deny_unknown_fields)]` cannot break user configs
    /// without a failing test.
    #[test]
    fn test_unknown_yaml_fields_are_ignored_at_every_level() {
        let yaml_string = r#"
            parser_options:
              trim_text: true
              custom_option: 42
            schema_version: "1.0"
            tables:
              - name: sensors
                xml_path: /root/sensors
                levels: [sensor]
                description: "Sensor readings table"
                owner: instrumentation-team
                fields:
                  - name: temperature
                    xml_path: /root/sensors/sensor/temperature
                    data_type: Float64
                    unit: celsius
                    description: "Air temperature"
                    meta:
                      source: probe-A
                      tags: [thermal, env]
            "#;

        let config: Config = yaml_serde::from_str(yaml_string)
            .expect("unknown YAML keys must not block deserialization");
        config
            .validate()
            .expect("unknown YAML keys must not cause validation to fail");

        // Known fields still come through correctly.
        assert!(config.parser_options.trim_text);
        assert_eq!(config.tables.len(), 1);
        assert_eq!(config.tables[0].name, "sensors");
        assert_eq!(config.tables[0].fields.len(), 1);
        assert_eq!(config.tables[0].fields[0].name, "temperature");
        assert_eq!(config.tables[0].fields[0].data_type, DType::Float64);
    }

    /// Every loader rejects a version it does not read, including the macro's
    /// and a config deserialized without a loader, which `Parser::new` checks.
    #[rstest]
    #[case("", None)]
    #[case("version: 1", None)]
    #[case("version: 0", Some(0))]
    #[case("version: 2", Some(2))]
    fn test_only_version_1_is_supported(#[case] line: &str, #[case] rejected: Option<u32>) {
        let yaml = format!("{line}\ntables: []\n");
        let deserialized: Config = yaml_serde::from_str(&yaml).unwrap();
        for result in [
            Config::from_yaml_str(&yaml).map(|_| ()),
            crate::Parser::new(&deserialized).map(|_| ()),
        ] {
            match (result, rejected) {
                (Ok(()), None) => {}
                (
                    Err(Error::InvalidConfig {
                        reason: ConfigIssue::UnsupportedConfigVersion { version },
                    }),
                    Some(expected),
                ) => assert_eq!(version, expected),
                (result, _) => panic!("unexpected result for {line:?}: {result:?}"),
            }
        }
    }

    /// A config that is broken for another reason still reports that reason.
    #[test]
    fn test_version_check_does_not_hide_yaml_errors() {
        let error = Config::from_yaml_str("version: 1\ntables: [{name: t}]").unwrap_err();
        assert!(matches!(error, Error::Yaml(_)), "{error:?}");
    }

    #[test]
    fn test_requires_attr_parsing_with_attribute_fields() {
        let config: Config = yaml_serde::from_str(
            r#"
            tables:
              - name: test
                xml_path: /root
                levels: []
                fields:
                  - name: id
                    xml_path: /root/item/@id
                    data_type: Int32
            "#,
        )
        .unwrap();
        assert!(config.requires_attribute_parsing());
    }

    #[test]
    fn test_requires_attr_parsing_without_attribute_fields() {
        let config: Config = yaml_serde::from_str(
            r#"
            tables:
              - name: test
                xml_path: /root
                levels: []
                fields:
                  - name: id
                    xml_path: /root/item/id
                    data_type: Int32
            "#,
        )
        .unwrap();
        assert!(!config.requires_attribute_parsing());
    }

    #[test]
    fn test_requires_attr_parsing_with_mixed_fields() {
        let config: Config = yaml_serde::from_str(
            r#"
            tables:
              - name: test
                xml_path: /root
                levels: []
                fields:
                  - name: id
                    xml_path: /root/item/id
                    data_type: Int32
                  - name: type
                    xml_path: /root/item/@type
                    data_type: Utf8
            "#,
        )
        .unwrap();
        assert!(config.requires_attribute_parsing());
    }

    #[test]
    fn test_all_dtype_variants_convert_to_arrow() {
        use arrow::datatypes::DataType as ArrowDataType;

        assert_eq!(DType::Boolean.as_arrow_type(), ArrowDataType::Boolean);
        assert_eq!(DType::Float32.as_arrow_type(), ArrowDataType::Float32);
        assert_eq!(DType::Float64.as_arrow_type(), ArrowDataType::Float64);
        assert_eq!(DType::Utf8.as_arrow_type(), ArrowDataType::Utf8);
        assert_eq!(DType::Int8.as_arrow_type(), ArrowDataType::Int8);
        assert_eq!(DType::UInt8.as_arrow_type(), ArrowDataType::UInt8);
        assert_eq!(DType::Int16.as_arrow_type(), ArrowDataType::Int16);
        assert_eq!(DType::UInt16.as_arrow_type(), ArrowDataType::UInt16);
        assert_eq!(DType::Int32.as_arrow_type(), ArrowDataType::Int32);
        assert_eq!(DType::UInt32.as_arrow_type(), ArrowDataType::UInt32);
        assert_eq!(DType::Int64.as_arrow_type(), ArrowDataType::Int64);
        assert_eq!(DType::UInt64.as_arrow_type(), ArrowDataType::UInt64);
    }

    #[test]
    fn test_field_config_builder_chaining_works() {
        let field = FieldConfigBuilder::new("test_field", "/path/to/field", DType::Float64)
            .nullable(true)
            .scale(0.001)
            .offset(100.0)
            .build()
            .unwrap();

        assert_eq!(field.name, "test_field");
        assert_eq!(field.path(), "/path/to/field");
        assert_eq!(field.data_type, DType::Float64);
        assert!(field.nullable);
        assert_eq!(field.scale, Some(0.001));
        assert_eq!(field.offset, Some(100.0));
    }

    #[test]
    fn test_field_config_builder_scale_only() {
        let field = FieldConfigBuilder::new("test", "/path", DType::Float32)
            .scale(0.5)
            .build()
            .unwrap();

        assert_eq!(field.scale, Some(0.5));
        assert_eq!(field.offset, None);
    }

    #[test]
    fn test_field_config_builder_offset_only() {
        let field = FieldConfigBuilder::new("test", "/path", DType::Float64)
            .offset(5.0)
            .build()
            .unwrap();

        assert_eq!(field.scale, None);
        assert_eq!(field.offset, Some(5.0));
    }

    // --- Config validation tests ---

    #[test]
    fn test_duplicate_table_names_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![
                TableConfig::new("items", "/root/a", vec![], vec![]),
                TableConfig::new("items", "/root/b", vec![], vec![]),
            ],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("Duplicate table name 'items'"));
    }

    #[test]
    fn test_empty_table_name_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new("", "/root", vec![], vec![])],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("Table name must not be empty"));
    }

    #[test]
    fn test_empty_table_xml_path_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new("items", "", vec![], vec![])],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("empty xml_path"));
    }

    #[test]
    fn test_missing_xml_path_is_rejected_by_validation_not_by_serde() {
        // `xml_path` is an `Option` in both structs, so serde accepts a YAML
        // that leaves it out. Validation is what must refuse it: a table or
        // field that names nothing would otherwise register the root path.
        let table_missing: Config =
            yaml_serde::from_str("tables:\n  - name: items\n    levels: []\n    fields: []\n")
                .unwrap();
        assert_eq!(table_missing.tables[0].xml_path, None);
        assert_eq!(table_missing.tables[0].scope(), "");
        match table_missing.validate().unwrap_err() {
            Error::InvalidConfig {
                reason: ConfigIssue::TablePathMissing { table },
            } => assert_eq!(table, "items"),
            other => panic!("expected TablePathMissing, got {other}"),
        }

        let field_missing: Config = yaml_serde::from_str(
            "tables:\n  - name: items\n    xml_path: /data\n    levels: []\n    fields:\n      - {name: v, data_type: Utf8}\n",
        )
        .unwrap();
        assert_eq!(field_missing.tables[0].fields[0].path(), "");
        match field_missing.validate().unwrap_err() {
            Error::InvalidConfig {
                reason: ConfigIssue::FieldPathMissing { table, field },
            } => {
                assert_eq!(table, "items");
                assert_eq!(field, "v");
            }
            other => panic!("expected FieldPathMissing, got {other}"),
        }
    }

    #[test]
    fn test_path_accessors_read_xml_path() {
        let table = TableConfig::builder("items", "/data")
            .field(
                FieldConfigBuilder::new("v", "/data/item/@id", DType::Utf8)
                    .build()
                    .unwrap(),
            )
            .build();
        assert_eq!(table.scope(), "/data");
        assert_eq!(table.xml_path.as_deref(), Some("/data"));
        assert_eq!(table.fields[0].path(), "/data/item/@id");
        assert_eq!(table.fields[0].xml_path.as_deref(), Some("/data/item/@id"));

        // The key is still written out under its own name.
        let yaml = yaml_serde::to_string(&table).unwrap();
        assert!(yaml.contains("xml_path: /data"), "{yaml}");
    }

    #[test]
    fn test_duplicate_field_names_in_same_table_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "/root/value", DType::Utf8)
                        .build()
                        .unwrap(),
                    FieldConfigBuilder::new("value", "/root/other", DType::Int32)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("Duplicate field name 'value'"));
    }

    #[test]
    fn test_same_field_name_in_different_tables_allowed() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![
                TableConfig::new(
                    "table_a",
                    "/root/a",
                    vec![],
                    vec![
                        FieldConfigBuilder::new("id", "/root/a/id", DType::Int32)
                            .build()
                            .unwrap(),
                    ],
                ),
                TableConfig::new(
                    "table_b",
                    "/root/b",
                    vec![],
                    vec![
                        FieldConfigBuilder::new("id", "/root/b/id", DType::Int32)
                            .build()
                            .unwrap(),
                    ],
                ),
            ],
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_empty_field_name_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root",
                vec![],
                vec![
                    FieldConfigBuilder::new("", "/root/value", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("Field name must not be empty"));
    }

    #[test]
    fn test_empty_field_xml_path_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("empty xml_path"));
    }

    #[test]
    fn test_field_path_not_under_table_path_rejected() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root/items",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "/root/other/value", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("not under table"));
    }

    #[test]
    fn test_field_path_sharing_string_prefix_but_not_segments_rejected() {
        // "/root/items_other" starts with "/root/item" as a *string* but is
        // not under it as a *path* — the check must be segment-aware.
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root/item",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "/root/items_other/value", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("not under table"));
    }

    #[test]
    fn test_field_path_equal_to_table_path_accepted() {
        // A field can capture the table element's own text content.
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root/items",
                vec![],
                vec![
                    FieldConfigBuilder::new("content", "/root/items", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_duplicate_table_xml_path_rejected() {
        // The path tree stores one table per node; a duplicate path
        // would silently starve the earlier table of rows.
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![
                TableConfig::new("a", "/data", vec![], vec![]),
                TableConfig::new("b", "/data", vec![], vec![]),
            ],
        };
        let err = config.validate().unwrap_err();
        assert!(matches!(err, Error::InvalidConfig { .. }));
        assert!(err.to_string().contains("share the same xml_path"));
        assert!(err.to_string().contains("'a'"));
        assert!(err.to_string().contains("'b'"));
    }

    #[test]
    fn test_duplicate_table_xml_path_detected_across_spellings() {
        // "/data", "data" and "/data/" all resolve to the same path
        // node, so they must count as duplicates regardless of spelling.
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![
                TableConfig::new("a", "/data", vec![], vec![]),
                TableConfig::new("b", "data/", vec![], vec![]),
            ],
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("share the same xml_path"));
    }

    #[test]
    fn test_field_path_under_table_path_accepted() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "items",
                "/root/items",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "/root/items/item/value", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_root_table_allows_any_field_path() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![TableConfig::new(
                "root",
                "/",
                vec![],
                vec![
                    FieldConfigBuilder::new("value", "/anywhere/deep/value", DType::Utf8)
                        .build()
                        .unwrap(),
                ],
            )],
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_valid_config_passes_all_checks() {
        let config = Config {
            metadata: None,
            version: None,
            parser_options: Default::default(),
            tables: vec![
                TableConfig::new(
                    "header",
                    "/doc/header",
                    vec![],
                    vec![
                        FieldConfigBuilder::new("title", "/doc/header/title", DType::Utf8)
                            .build()
                            .unwrap(),
                    ],
                ),
                TableConfig::new(
                    "items",
                    "/doc/items",
                    vec!["item".to_string()],
                    vec![
                        FieldConfigBuilder::new("id", "/doc/items/item/@id", DType::Int32)
                            .build()
                            .unwrap(),
                        FieldConfigBuilder::new("value", "/doc/items/item/value", DType::Float64)
                            .scale(0.001)
                            .build()
                            .unwrap(),
                    ],
                ),
            ],
        };
        assert!(config.validate().is_ok());
    }
}
