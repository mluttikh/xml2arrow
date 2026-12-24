# Migrating to xml2arrow 0.20

> **0.20.1** corrects two behaviors. Check them if you use `trim_text`, or have
> a `version` key in a config; see [Changes in 0.20.1](#changes-in-0201).
>
> **0.21.0** is faster and needs no changes; two corner cases differ, see
> [Changes in 0.21.0](#changes-in-0210).

0.20 is the one release before 1.0 that asks for source changes. They are
mechanical, and they are what lets every later release add configuration keys,
parser options and data types without breaking your build.

1. [Dependencies](#dependencies): arrow 60, pyo3 0.29, and Rust 1.88.
2. [Required](#required-mechanical-source-changes): source changes, because
   five public types became `#[non_exhaustive]`, two error variants gained
   a field, `xml_path` became optional, and reader errors became opaque.
3. [Behavioral](#behavioral-changes): value errors end with document
   coordinates, truncated documents are rejected, and empty elements read as
   `""` in `Utf8` fields.
4. [Deprecated](#deprecated-still-working): what still works, and what
   replaces it.
5. [New](#new-no-action-needed): additions that need no action.

If you load configs from YAML, or build them with `TableConfig::new` and
`FieldConfigBuilder`, and you do not `match` on `DType` or destructure
`Error::ParseError` or `Error::MissingRequiredField` without `..`, the required
work is nothing.

## Dependencies

- **arrow 60.** The batches this crate returns are arrow 60 types. If your
  code also depends on `arrow` directly and passes those batches to it, move
  that dependency to 60 as well; two arrow major versions in one build are
  distinct, incompatible types.
- **Rust 1.88** is the minimum, because arrow 60 requires it.
- **pyo3 0.29**, under the `python` feature. arrow's `pyarrow` support pins
  the pyo3 version, so the two move together. Python bindings built on this
  crate must use pyo3 0.29.

With the `python` feature, invalid UTF-8 in a `Utf8` field now raises the
package's `ParseError`. Before 0.20 it surfaced as a `TypeError`, because the
conversion pyo3 provided for it could never succeed; pyo3 0.29 removed it.

## Required: mechanical source changes

`Config`, `TableConfig`, `FieldConfig`, `ParserOptions` and `DType` are now
`#[non_exhaustive]`. Struct-literal construction and exhaustive `match`es on
`DType` no longer compile from outside the crate. Reading and mutating the
public fields is unaffected.

### Config

```rust
// before
let config = Config { tables, parser_options: ParserOptions::default() };

// after
let config = Config::builder().tables(tables).build()?;
```

`ConfigBuilder::build` validates the configuration, as `Config::from_yaml_file`
does, so it returns a `Result`.

### TableConfig

```rust
// before
let table = TableConfig { name, xml_path, levels, fields };

// after: either form
let table = TableConfig::new("items", "/data", levels, fields);
let table = TableConfig::builder("items", "/data").fields(fields).build();
```

`TableConfig::new` is unchanged. The builder has no method for `levels`; use
`TableConfig::new` for a table that needs them, or set `table.levels` on the
built value.

### xml_path is an Option

`TableConfig::xml_path` and `FieldConfig::xml_path` changed from `String` to
`Option<String>`. Nothing about the YAML changes, and the value is always
`Some` for a configuration that passed validation. The type changes now, in
the one release that breaks builds, so that a later configuration format can
spell these locations with another key without breaking them again.

Code that reads the path uses the new accessors, which return `&str` and will
keep working whichever key a configuration uses:

```rust
// before
let table_path: &str = &table.xml_path;
let field_path: &str = &field.xml_path;

// after
let table_path: &str = table.scope();
let field_path: &str = field.path();
```

Code that assigns the field wraps the value: `table.xml_path = Some(path)`.

A YAML table or field that leaves `xml_path` out used to fail while
deserializing, with serde's "missing field" message. It now deserializes and
fails validation instead, with `ConfigIssue::TablePathMissing` or
`ConfigIssue::FieldPathMissing`. `Config::from_yaml_file`,
`Config::from_yaml_str` and `Parser::new` all validate, so such a config is
still rejected before any parsing.

### ConfigIssue variants renamed

Three variants lose the `Xml` in their name, for the same reason. Their
messages are unchanged.

| 0.19 | 0.20 |
|---|---|
| `ConfigIssue::DuplicateTableXmlPath { xml_path, .. }` | `ConfigIssue::DuplicateTablePath { path, .. }` |
| `ConfigIssue::EmptyTableXmlPath` | `ConfigIssue::EmptyTablePath` |
| `ConfigIssue::EmptyFieldXmlPath` | `ConfigIssue::EmptyFieldPath` |

### FieldConfig

Use `FieldConfigBuilder`, which is unchanged:

```rust
let field = FieldConfigBuilder::new("value", "/data/item/value", DType::Float64)
    .nullable(true)
    .build()?;
```

### ParserOptions

There is no builder. Start from the default and set what you need:

```rust
// before
let options = ParserOptions { trim_text: true, ..Default::default() };

// after
let mut options = ParserOptions::default();
options.trim_text = true;
```

### DType

An exhaustive `match` on `DType` outside the crate needs a wildcard arm:

```rust
match dtype {
    DType::Int32 => ...,
    DType::Utf8 => ...,
    _ => ...,
}
```

### Error::ParseError and Error::MissingRequiredField

Both variants gained a `location` field. A pattern that names every field needs
`..`, and code that constructs either variant, usually a test, supplies
`location: Box::default()`:

```rust
// before
Error::MissingRequiredField { field, path } => ...

// after
Error::MissingRequiredField { field, path, .. } => ...
```

### Reader errors are opaque

`Error::XmlParsing` and `Error::XmlParseAttr` now carry an
`xml2arrow::errors::XmlError` instead of quick-xml's own error types, and the
`From` conversions from those types are gone. The XML reader is an
implementation detail; exposing its types made every upgrade of it a breaking
change to this crate.

Messages and the `source()` chain are unchanged, so code that only displays or
logs these errors needs nothing. Code that matched on quick-xml's error to
tell a failed read from a malformed document uses `XmlError::io_error`:

```rust
// before
Error::XmlParsing(quick_xml::Error::Io(e)) => retry(e),

// after
Error::XmlParsing(e) if e.io_error().is_some() => retry(e),
```

`Error::XmlParseEncoding` is removed. Nothing raised it: the reader reports
undecodable input inside `Error::XmlParsing`.

## Behavioral changes

### Value errors end with document coordinates

`ParseError`, `MissingRequiredField` and the new `ValueTooLarge` append the row
index and byte offset of the failure:

```text
Missing value for non-nullable field 'v' at path /data/item/v (row index 1, near byte offset 46)
```

The text before the suffix is unchanged, so a prefix or substring match still
works. A test that compares the whole message needs loosening, or can read the
structured fields instead: `location.row` and `location.position` on the error.
The row index is the position the failing row would have had in its table.

### Truncated documents are rejected

A document that ends while elements are still open used to parse to `Ok` with
the rows that had closed before the cut, so a killed writer or a short read
produced a result that looked complete and was not. It now fails:

```text
Truncated document: input ended with 2 element(s) still open; the rows parsed so far are incomplete and were discarded (set parser_options.allow_truncated_input to accept them)
```

The error is `Error::TruncatedInput { open_elements }`. A well-formed document
is unaffected, and so is an early stop through `stop_at_paths`.

If you read partial documents on purpose, restore the previous result with:

```yaml
parser_options:
  allow_truncated_input: true
```

When streaming, the error arrives at the end of the input, after earlier
batches were already yielded. Treat an `Err` from a batch stream as
invalidating everything the stream produced.

### Empty elements are empty strings, not null

In a nullable `Utf8` field, an element that is present but empty (`<v></v>` or
`<v/>`) now yields `""`. Before 0.20 it yielded null, the same as an element
that is absent. The same applies to an element holding only whitespace when
`trim_text` is on. **Nothing fails to compile and no error is raised**, so check
any code that relies on null here, such as `is_null` checks or null counts.

An absent element is still null, and empty numeric and boolean elements are
still treated as missing. If you want the previous result, map `""` to null
after parsing, for example with `nullif` in Arrow compute, Polars or pandas.
That also maps values that were already `""` before, such as an empty
attribute.

## Deprecated, still working

These keep working, unchanged, until 1.0.

| Deprecated | Replacement |
|---|---|
| `parse_xml(reader, &config)` | `Parser::new(&config)?.parse(reader)` |
| `parse_xml_slice(xml, &config)` | `Parser::new(&config)?.parse_slice(xml)` |
| `parser.parse_streaming(reader, options, sink)` | `for item in parser.parse_batches(reader, options)` |

The free functions build a `Parser` on every call, so each one pays the
config validation and path compilation again. Build a `Parser` once and reuse
it for every document that shares the config.

## New, no action needed

- `parser_options.error_on_unmatched_fields` (default off) fails the parse
  with `Error::UnmatchedFields` when a configured field captured nothing
  anywhere in the document, listing every such field. A misspelled `xml_path`
  otherwise shows up as a silently empty column.
- `parser_options.max_value_bytes` (default unlimited) bounds what one field
  value may accumulate across text, CDATA and entity events, and raises
  `Error::ValueTooLarge` beyond it.
- `Config::builder()` and `TableConfig::builder()`.
- `From<ConfigIssue> for Error`, so a tool that builds or checks configs can
  turn an issue into the error the library would have raised, with `?` or
  `.into()`, instead of writing `Error::InvalidConfig { reason }` by hand.
- `Config::lint()` and `Parser::warnings()` return advisory findings about a
  configuration that is valid but cannot do what it looks like it does, such as
  a table that can never produce a row. The library never prints them, and
  they never change how a document parses.

## Changes in 0.20.1

### `trim_text` keeps whitespace inside a value

`parser_options.trim_text` used to trim every piece of text the XML reader
produced, and the reader splits text at each entity, comment, CDATA section and
child element. Spaces beside one of those disappeared from the middle of the
value:

| Element, with `trim_text: true` | Before | 0.20.1 |
|---|---|---|
| `<v> Smith &amp; Sons </v>` | `Smith&Sons` | `Smith & Sons` |
| `<v>a <!-- note -->b</v>` | `ab` | `a b` |
| `<v> 4<!-- note --> 2 </v>`, as `Int32` | `42` | an error: `4 2` is not a number |

Only the whitespace around the whole value is trimmed now. Values written
without one of those inside them are unchanged, and so is whitespace written as
CDATA or a character reference, which is still kept. Data parsed with
`trim_text` by an earlier release may need parsing again.

### A config for another version is rejected

A config may declare `version: 1`, which means the same as leaving the key out.
Any other version now fails when the config is loaded, with
`ConfigIssue::UnsupportedConfigVersion`. Before, the key was ignored, so a config
written for a later release could parse under the wrong rules without an error.

If you added a `version` key of your own, to number your mapping file for
example, rename it. Other unknown keys are still ignored.

### `config_from_yaml!` needs no other dependency

The macro used to compile only in a crate that depended on `yaml_serde` itself.

## Changes in 0.21.0

A config is now compiled into a plan when the parser is created, and a new
engine follows that plan through the document. Configs, output, error messages
and the public API stay as they were, except in two corner cases:

- **An element literally named `<@id>`** no longer fills a field whose path ends
  in `/@id`. Only the attribute does. Such a name is not well-formed XML, but the
  reader lets it through.
- **`RowIndexOverflow`** is raised only when a table counts past what its index
  column can hold. Before, a table with more than 4,294,967,296 rows in one parent
  could raise it even if no `levels` column used that count.

## Changes since 0.21.0

### Two attribute values in one row are an error

They used to be joined: `1` and `2` gave `12`, also in a number column. Elements
already had this check, and now attributes have it too. The parse fails with
`ParseKind::DuplicateValue` if, within one row,

- the element with the attribute is repeated, as in `<p id="1"/><p id="2"/>`, or
- two attributes of an element have the same name apart from the prefix, as in
  `<p id="1" x:id="2"/>`. To read one of them, set `strip_namespaces: false` and
  write names in paths with their prefix.

Data parsed from such documents by an earlier release holds the joined values.

### An attribute of an element without rows does not reach the next one

If a table reads an attribute of the element its `xml_path` names, the first row in
that element gets the value. An element without rows used to pass its value on, so
`<c id="1"/><c id="2"><r/></c>` gave the row `12`. It now gets `2`.

### A namespace declaration is not an attribute

`xmlns:id="..."` declares the prefix `id`. A path ending in `/@id` used to read it
as an attribute, and joined it to a real `id`. With `strip_namespaces: false`, a
path can still name `@xmlns:id` in full.

### Config files

- `Parser::from_yaml_file` and `Parser::from_yaml_str` load a config without a
  `Config` in between. They also read the preview of
  [version 2 of the format](docs/config-v2.md).
- The new module `tools` has `describe`, `check`, `migrate` and `diff`, for writing a
  version 2 config and for converting one from version 1.
- `schema/config-v2-preview.json` is a JSON Schema for version 2 configs, for
  completion and checks in an editor.
- A `Config` still is version 1 only. For a version 2 file its error now names these
  functions.
- A `Config` remembers what its file has under a `metadata` key of your own.
  `Config::to_yaml_file` and `tools::migrate` write it again. It used to be lost.
- `Error` has a new variant, `ConfigProblems`, only for version 2 files.
- Three error messages also name the version 2 option in their advice:
  `TruncatedInput`, `ValueTooLarge`, and `UnmatchedFields` if there is a stop path.
- A config file with a byte order mark at the start loads. It used to fail if it had
  more than one key at the top.
