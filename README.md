[![Build Status](https://github.com/mluttikh/xml2arrow/actions/workflows/ci.yml/badge.svg)](https://github.com/mluttikh/xml2arrow/actions/workflows/ci.yml)
[![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://codspeed.io/mluttikh/xml2arrow?utm_source=badge)
[![crates.io](https://img.shields.io/crates/v/xml2arrow)](https://crates.io/crates/xml2arrow)
[![crates.io](https://img.shields.io/crates/d/xml2arrow)](https://crates.io/crates/xml2arrow)
[![docs.rs](https://docs.rs/xml2arrow/badge.svg)](https://docs.rs/xml2arrow)
[![Python](https://img.shields.io/badge/python-xml2arrow-blue.svg?style=flat&logo=python)](https://github.com/mluttikh/xml2arrow-python)
[![License](https://img.shields.io/crates/l/xml2arrow)](LICENSE)

# xml2arrow

A Rust crate for efficiently converting XML data to Apache Arrow format.

A Python version of this library is also available on GitHub: [https://github.com/mluttikh/xml2arrow-python](https://github.com/mluttikh/xml2arrow-python)

## Overview

`xml2arrow` transforms XML documents into Apache Arrow `RecordBatch`es. It uses
[quick-xml](https://github.com/tafia/quick-xml) for single-pass streaming XML
parsing and the [arrow](https://github.com/apache/arrow-rs) crate for building
columnar data structures. The mapping from XML paths to Arrow fields is defined
in a YAML configuration file, making it straightforward to extract nested or
attribute-heavy XML into flat, typed tables ready for analytics pipelines.

## Installation

Add the following to your `Cargo.toml`:

```toml
[dependencies]
xml2arrow = "0.21.0"
```

## Features

- 🚀 **High-performance** single-pass XML parsing via [quick-xml](https://github.com/tafia/quick-xml)
- 📊 **Declarative mapping** from XML structures to Arrow tables using a YAML config file
- 🔄 **Nested structure support** with parent–child index columns linking related tables
- 🎯 **Type conversion** including automatic scale and offset transforms for float fields
- 💡 **Attribute and element extraction** using `@`-prefixed path segments for attributes
- ⏹️ **Early termination** via `stop_at_paths` for efficiently reading only part of a file
- 🌊 **Bounded-memory streaming** for documents larger than RAM — batched output via `parse_batches`, owned (`'static`) streams via `into_batches`, and a `RecordBatchReader` adapter for single-table configs

## Usage

### 1. Write a configuration file

The YAML configuration defines which parts of the XML document become tables and
how their fields are typed. The full schema is:

```yaml
version: 1                     # Optional. For version 2, see below.
parser_options:
  trim_text: <true|false>      # Trim the whitespace around an element's text
                               # (default: false). Whitespace inside the value stays.
  stop_at_paths: [<xml_path>]  # Stop parsing after these closing tags (optional,
                               # useful for reading only a file header)
  strip_namespaces: <bool>     # Strip ns: prefixes before matching (default: true).
                               # Set false to match raw qualified names and skip
                               # the per-name prefix scan (~4-7% faster); paths must
                               # then spell out any prefix. Free for prefix-free XML.
  error_on_unmatched_fields: <bool>  # Fail if a configured field never matched
                               # anything in the document (default: false). Catches
                               # misspelled xml_paths, whose symptom is otherwise a
                               # silently all-null column. Note that stop_at_paths
                               # leaves everything below the stop path unmatched, so
                               # the two options pull against each other.
  max_value_bytes: <number>    # Cap on the bytes a single field value may accumulate
                               # across text/CDATA/entity events (default: unlimited).
  allow_truncated_input: <bool>  # Accept a document that ends while elements are
                               # still open, returning the rows that closed before
                               # the cut (default: false, which fails the parse with
                               # TruncatedInput). For recovery tooling only.
tables:
  - name: <table_name>         # Name of the resulting Arrow RecordBatch
    xml_path: <xml_path>       # Path to the element whose children are rows.
                               # Use "/" to treat the whole document as one row.
    levels: [<level>, ...]     # Parent-link index columns — see "Nested tables"
    fields:
      - name: <field_name>     # Arrow column name
        xml_path: <field_path> # Path to the element or attribute holding the value.
                               # Prefix the last segment with @ for attributes
                               # (e.g. /library/book/@id)
        data_type: <type>      # Arrow data type — see supported types below
        nullable: <true|false> # Whether the field can be null (default: false)
                               # If false, a missing/empty value is an error —
                               # except Utf8 fields, which yield "" (see below)
        scale: <number>        # Multiply float values by this factor (optional)
        offset: <number>       # Add this value to float values after scaling (optional)
                               # value = (value * scale) + offset
```

**Supported data types:** `Boolean`, `Int8`, `UInt8`, `Int16`, `UInt16`, `Int32`,
`UInt32`, `Int64`, `UInt64`, `Float32`, `Float64`, `Utf8`

`Boolean` fields accept (case-insensitively): `true`, `false`, `1`, `0`, `yes`,
`no`, `on`, `off`, `t`, `f`, `y`, `n`.

**Whitespace and missing values:** numeric and boolean values may be surrounded
by whitespace (`<v> 42 </v>`, `age=" 30 "`) regardless of the `trim_text`
setting; a whitespace-only or empty value counts as *missing* — null when the
field is `nullable`, an error otherwise. Trailing garbage after a number
(`30 units`, `1.5` for an integer field) is a parse error, never a silent
truncation. One exception to the missing-value rule: a missing non-nullable
`Utf8` field yields an empty string `""` rather than an error.

**Empty versus absent strings:** for a `Utf8` field, an element that is present
but has no content — `<v></v>`, `<v/>`, `<v><![CDATA[]]></v>`, or whitespace
only with `trim_text` — is the empty string `""`, just like an empty attribute
(`a=""`). Only an element or attribute that is *absent* from the row is null
(when the field is `nullable`). This follows XML itself: an empty element
exists and its string value is `""` (XPath, XML Schema), and PostgreSQL's
`XMLTABLE` and JAXB read it the same way. To treat empty strings as null, map
them afterwards (e.g. `nullif` in Arrow compute, Polars or pandas).

#### Version 2 of the format (preview)

A new version of the format is available to try. For each table it says which
elements are the rows, and for each column where the value comes from. It also has
things version 1 lacks: wildcards, conditions, dates and times, lists, namespaces,
default values, and values from outside the row.

```yaml
version: 2-preview
tables:
  readings:
    rows: /report/station/readings/reading
    columns:
      station: ../../@id
      time:    {path: "@time", type: timestamp(ms)}
      value:   {path: value, type: float64, nullable: true}
```

Load it with `Parser::from_yaml_file("config.yaml")?`, which reads both versions.
The format may still change in a later release. It is described in
[docs/config-v2.md](docs/config-v2.md). Version 1 keeps working.

The module `xml2arrow::tools` helps to get there: `describe` shows what is in a
document, `check` names the paths of a config that find nothing in it, `migrate`
converts a version 1 config, and `diff` compares the output of two configs.

### 2. Nested tables and `levels`

When your XML has a parent–child relationship between tables, `levels` creates the
index columns that link child rows back to their parent rows. Each string in the
list names an element at a nesting boundary above the row element, and generates
a zero-based `UInt32` column named `<level>` in the output.

*Note: If a table is defined purely to establish a structural hierarchy (i.e., it
has levels defined but an empty fields list), it acts only as a boundary and will
be excluded from the final output map.*

For example, given stations that each have multiple measurements:

```xml
<report>
  <monitoring_stations>
    <monitoring_station>   <!-- boundary → produces <station> index -->
      <measurements>
        <measurement>      <!-- row element for the measurements table -->
          ...
        </measurement>
      </measurements>
    </monitoring_station>
  </monitoring_stations>
</report>
```

```yaml
- name: measurements
  xml_path: /report/monitoring_stations/monitoring_station/measurements
  levels: [station, measurement]
  fields: [...]
```

This produces a `<station>` column (which parent station each measurement belongs
to) and a `<measurement>` column (the per-station row counter), letting you join
the `measurements` table back to the `stations` table on `<station>`.

### 3. Parse the XML

```rust
use std::fs::File;
use std::io::BufReader;
use xml2arrow::{Config, Parser};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_yaml_file("config.yaml")?;
    let parser = Parser::new(&config)?;

    let file = File::open("data.xml")?;
    let reader = BufReader::new(file);
    let record_batches = parser.parse(reader)?;

    for (name, batch) in &record_batches {
        println!("Table '{}': {} rows, {} columns", name, batch.num_rows(), batch.num_columns());

        // Access a column by name
        if let Some(col) = batch.column_by_name("temperature") {
            println!("temperature column has {} values", col.len());
        }
    }

    Ok(())
}
```

`parse` returns an `IndexMap<String, RecordBatch>` whose keys are the table
names defined in your config. The `RecordBatch` type is the standard Arrow
in-memory columnar representation and can be passed directly to libraries such as
[DataFusion](https://github.com/apache/datafusion),
[Polars](https://github.com/pola-rs/polars), or written to Parquet via
[parquet](https://crates.io/crates/parquet).

If you already hold the YAML as a string (an embedded default, a config fetched
over the network, or a test), use `Config::from_yaml_str` instead of
`from_yaml_file`. It validates the config in exactly the same way.

#### Zero-copy parsing for in-memory data

When the XML data is already in memory as a byte slice, use `parse_slice` for
better performance. It avoids per-event buffer copies by having quick-xml return
events that borrow directly from the input:

```rust
use xml2arrow::{Config, Parser};

let xml = std::fs::read("data.xml")?;
let config = Config::from_yaml_file("config.yaml")?;
let record_batches = Parser::new(&config)?.parse_slice(&xml)?;
```

Use `parse` for streaming sources (files, network) and `parse_slice` when the
full XML is already loaded into memory.

#### Reusing a parser across many documents

`Parser::new` validates the config and compiles its path trie. When you parse
many documents with the same config, build the `Parser` once and reuse it, so
that fixed setup cost is paid a single time instead of once per document:

```rust
use xml2arrow::{Config, Parser};

let config = Config::from_yaml_file("config.yaml")?;
let parser = Parser::new(&config)?;

for path in xml_files {
    let xml = std::fs::read(path)?;
    let record_batches = parser.parse_slice(&xml)?;
    // ... use record_batches
}
```

`Parser` exposes the same two parsing modes: `parser.parse(reader)` for streaming
readers and `parser.parse_slice(&xml)` for in-memory byte slices. Each call
allocates fresh Arrow builders, so batches from one document never leak into the
next. The amortization matters most for small documents, where setup would
otherwise dominate; for a single large file the win is negligible.

#### Many documents in one set of tables

A `Session` adds the rows of every document to the same tables. For small
documents that is several times faster than parsing each on its own, because
setting up the tables costs more than reading the XML, and there is only one
batch per table at the end:

```rust
use xml2arrow::{Config, Parser, SessionOptions};

let parser = Parser::new(&Config::from_yaml_file("config.yaml")?)?;
let options = SessionOptions::default().with_document_column("document");
let mut session = parser.session(options)?;

for path in &xml_files {
    let xml = std::fs::read(path)?;
    if let Err(e) = session.parse_slice(&xml) {
        eprintln!("skipped {}: {e}", path.display());
    }
}
let record_batches = session.finish()?;
```

- **Document numbers.** The `<level>` columns start again in every document, so
  a join needs to know the document too. `with_document_column("document")` puts
  a `UInt32` column `<document>` in front of every table. It counts the calls
  from 0, so the rows numbered `n` come from `xml_files[n]`. Without the option,
  the tables look as they do from `parser.parse`.
- **A document that fails** leaves no rows behind. You get its error, and the
  session goes on with the next one. Its number is not used again.
- **Writing in parts.** `session.take()` returns the tables so far and continues
  with empty ones. Until then they stay in memory. If a text column reaches the
  2 GiB that Arrow can hold, the document that did not fit fails with
  `Error::ColumnTooLarge`; call `take()` and parse it again.
- **`error_on_unmatched_fields`** is checked by `finish()`, over all documents
  that parsed: a field has to match in one of them, not in each.

#### Checking a configuration

Some configurations load and run but cannot do what they look like they do: a
table that can never produce a row, a field that can never receive a value.
`Config::lint()` and `Parser::warnings()` report them. The library never
prints, and a warning never changes how a document parses, so log them once at
startup:

```rust
let parser = Parser::new(&config)?;
for warning in parser.warnings() {
    eprintln!("xml2arrow config: {warning}");
}
```

| Warning | What it means |
|---|---|
| `DotSegmentInPath` | A path has a `.` or `..` segment, which no element matches. |
| `FieldInsideNestedTable` | A field lies inside a nested table's `xml_path`; that table captures its values, so the column stays empty. |
| `NeverFinalizesRows` | Every field of a table is an attribute of the table element itself, so no row ever ends and the table is empty. |
| `StructuralTable` | A table has no fields and is left out of the output. |
| `ExcessLevels` | A table declares more `levels` than it has enclosing tables; the parse fails once the table has a row. |
| `ImplicitEmptyString` | A non-nullable `Utf8` field yields `""` when its value is missing, where other types raise an error. |

#### Catching a misspelled path

A field whose `xml_path` matches nothing in a document gives a column that is
silently all null or empty. Set `parser_options.error_on_unmatched_fields` to
fail instead; the error lists every such field at once.

#### Locating a failure

Value-level errors (`ParseError`, `MissingRequiredField`, `ValueTooLarge`) carry
the row index and byte offset of the failure, both in the message and as
structured data on the error:

```text
Failed to parse value '30 units' as i32 for field 'v' at path /data/item/v:
invalid digit found in string (row index 41207, near byte offset 2883104)
```

The row index is the position the failing row would have occupied in its table's
batch — usually the more actionable of the two coordinates, since it points into
the output you were building.

#### Truncated documents

A document that ends while elements are still open — a killed writer, a short
read, a partial download — fails with `Error::TruncatedInput` rather than
returning the rows that happened to close before the cut, which would be
indistinguishable from a complete result. Recovery tooling that wants those
rows sets `parser_options.allow_truncated_input: true`. Stopping early on
purpose with `stop_at_paths` is not truncation and is unaffected.

#### Streaming documents too large for memory

`parser.parse` and `parser.parse_slice` read the input in one pass, but they
accumulate *all* rows into one `RecordBatch` per table — peak memory grows
with the dataset. For documents that don't fit in memory (multi-GB exports,
archives, log or catalogue extracts), use `parser.parse_batches`: it yields each
table's rows as a stream of batches, flushing whenever a table crosses a
row-count or byte-size threshold, so memory stays bounded by the batch
limits instead of the file size.

```rust
use xml2arrow::{BatchOptions, Config, Parser, TableBatch};

let config = Config::from_yaml_file("config.yaml")?;
let parser = Parser::new(&config)?;

let file = std::io::BufReader::new(std::fs::File::open("huge.xml")?);
for item in parser.parse_batches(file, BatchOptions::default()) {
    let TableBatch { table, batch } = item?;
    // e.g. append to a per-table Parquet writer
    writers[&*table].write(&batch)?;
}
```

Guarantees and behavior:

- **Identical values**: concatenating a table's batches in yield order (e.g.
  with `arrow::compute::concat_batches`) reproduces exactly what
  `parser.parse` would have returned — including the `<level>` index columns,
  which keep counting across batch boundaries.
- Every batch of a table shares one schema, available up front (before
  parsing anything) via `parser.schema("table_name")`. Yielded batches always
  have at least one row; a table that matched nothing yields no batches.
- `BatchOptions::default()` flushes at 8192 rows or 128 MiB of accumulated
  value bytes per table, whichever comes first (the byte cap keeps huge text
  columns clear of Arrow's 2 GiB per-`Utf8`-column limit). Tune with
  `BatchOptions::default().with_max_rows_per_batch(n)` /
  `.with_max_bytes_per_batch(n)`.
- A parent table's row finalizes when its element *closes* — after its
  children — so a child batch can reference a parent row that arrives in a
  later batch of the parent table. Writing each table to its own sink (the
  Parquet case) is unaffected.
- **An error invalidates the batches already yielded.** A failure found later
  in the document — a malformed value, or the input ending mid-element
  (`Error::TruncatedInput`) — arrives after earlier batches were handed out.
  Treat any `Err` as invalidating the whole stream: discard what you
  accumulated, or write to a staging location you can roll back.
- Compressed input composes as a plain `BufRead` adapter (e.g. a
  `flate2::bufread::GzDecoder` or `bzip2::bufread::BzDecoder` wrapped around
  the file) — no crate support needed.

Variants: `parser.parse_batches_slice(&xml, options)` is the zero-copy
version for in-memory or memory-mapped input.

When the config defines exactly one table with fields — the common shape for
huge documents — `parser.parse_single_table(reader, options)` exposes the
parse as a standard `arrow::array::RecordBatchReader`, pluggable directly
into `parquet::arrow::ArrowWriter` or DataFusion:

```rust
use arrow::array::RecordBatchReader;

let reader = parser.parse_single_table(file, BatchOptions::default())?;
let mut writer = parquet::arrow::ArrowWriter::try_new(
    std::fs::File::create("out.parquet")?, reader.schema(), None)?;
for batch in reader {
    writer.write(&batch?)?;
}
writer.close()?;
```

#### Streams that own their parser

`parse_batches` borrows the parser, so the stream it returns cannot outlive the
binding the parser is in. When the stream has to stand alone — returned from a
function, stored in a struct, sent to another thread, or handed across an FFI
boundary — use `into_batches` instead. A `Parser` is a cheap handle over shared
compiled state, so cloning it is a refcount bump and the original stays usable:

```rust
use xml2arrow::{BatchOptions, Parser};

let parser = Parser::new(&config)?;

let stream = parser.clone().into_batches(file, BatchOptions::default());
let rows = std::thread::spawn(move || {
    stream.map(|item| item.unwrap().batch.num_rows()).sum::<usize>()
});

// `parser` is still usable here, and can serve other streams concurrently.
```

`into_single_table` is the same for the `RecordBatchReader` adapter, which is
what schema-first sinks want: `ArrowWriter`, DataFusion, and pyarrow's C stream
all expect to own the reader they are given.

`Parser` is `Send + Sync`, so one compiled configuration can be shared across
threads without recompiling the path trie per thread.

---

## Example

This example extracts meteorological station data from a nested XML document into
three linked Arrow tables.

### XML data (`stations.xml`)

```xml
<report>
  <header>
    <title>Meteorological Station Data</title>
    <created_by>National Weather Service</created_by>
    <creation_time>2024-12-30T13:59:15Z</creation_time>
  </header>
  <monitoring_stations>
    <monitoring_station id="MS001">
      <location>
        <latitude>-61.39110459389277</latitude>
        <longitude>48.08662749089257</longitude>
        <elevation>547.1050788360882</elevation>
      </location>
      <measurements>
        <measurement>
          <timestamp>2024-12-30T12:39:15Z</timestamp>
          <temperature unit="C">35.486545480326114</temperature>
          <pressure unit="hPa">950.439973486407</pressure>
          <humidity unit="%">49.77716576844861</humidity>
        </measurement>
        <measurement>
          <timestamp>2024-12-30T12:44:15Z</timestamp>
          <temperature unit="C">29.095166644493865</temperature>
          <pressure unit="hPa">1049.3215015450517</pressure>
          <humidity unit="%">32.5687148391251</humidity>
        </measurement>
      </measurements>
      <metadata>
        <description>Located in the Arctic Tundra area, used for Scientific Research.</description>
        <install_date>2024-03-31</install_date>
      </metadata>
    </monitoring_station>
    <monitoring_station id="MS002">
      <location>
        <latitude>11.891496388319311</latitude>
        <longitude>135.09336983543022</longitude>
        <elevation>174.53349357280004</elevation>
      </location>
      <measurements>
        <measurement>
          <timestamp>2024-12-30T12:39:15Z</timestamp>
          <temperature unit="C">24.791842953632283</temperature>
          <pressure unit="hPa">989.4054287187706</pressure>
          <humidity unit="%">57.70794884397625</humidity>
        </measurement>
        <measurement>
          <timestamp>2024-12-30T12:44:15Z</timestamp>
          <temperature unit="C">15.153690541845911</temperature>
          <pressure unit="hPa">1001.413052919951</pressure>
          <humidity unit="%">45.45094598045342</humidity>
        </measurement>
        <measurement>
          <timestamp>2024-12-30T12:49:15Z</timestamp>
          <temperature unit="C">-4.022555715139081</temperature>
          <pressure unit="hPa">1000.5225751769922</pressure>
          <humidity unit="%">70.40117458947834</humidity>
        </measurement>
        <measurement>
          <timestamp>2024-12-30T12:54:15Z</timestamp>
          <temperature unit="C">25.852920542644185</temperature>
          <pressure unit="hPa">953.762785698162</pressure>
          <humidity unit="%">42.62088244545566</humidity>
        </measurement>
      </measurements>
      <metadata>
        <description>Located in the Desert area, used for Weather Forecasting.</description>
        <install_date>2024-01-17</install_date>
      </metadata>
    </monitoring_station>
  </monitoring_stations>
</report>
```

### Configuration (`stations.yaml`)

```yaml
tables:
  - name: report
    xml_path: /
    levels: []
    fields:
      - name: title
        xml_path: /report/header/title
        data_type: Utf8
      - name: created_by
        xml_path: /report/header/created_by
        data_type: Utf8
      - name: creation_time
        xml_path: /report/header/creation_time
        data_type: Utf8

  - name: stations
    xml_path: /report/monitoring_stations
    levels:
      - station
    fields:
      - name: id
        xml_path: /report/monitoring_stations/monitoring_station/@id
        data_type: Utf8
      - name: latitude
        xml_path: /report/monitoring_stations/monitoring_station/location/latitude
        data_type: Float32
      - name: longitude
        xml_path: /report/monitoring_stations/monitoring_station/location/longitude
        data_type: Float32
      - name: elevation
        xml_path: /report/monitoring_stations/monitoring_station/location/elevation
        data_type: Float32
      - name: description
        xml_path: /report/monitoring_stations/monitoring_station/metadata/description
        data_type: Utf8
      - name: install_date
        xml_path: /report/monitoring_stations/monitoring_station/metadata/install_date
        data_type: Utf8

  - name: measurements
    xml_path: /report/monitoring_stations/monitoring_station/measurements
    levels:
      - station    # Links each measurement back to its parent station
      - measurement
    fields:
      - name: timestamp
        xml_path: /report/monitoring_stations/monitoring_station/measurements/measurement/timestamp
        data_type: Utf8
      - name: temperature
        xml_path: /report/monitoring_stations/monitoring_station/measurements/measurement/temperature
        data_type: Float64
        offset: 273.15   # Convert °C → K
      - name: pressure
        xml_path: /report/monitoring_stations/monitoring_station/measurements/measurement/pressure
        data_type: Float64
        scale: 100.0     # Convert hPa → Pa
      - name: humidity
        xml_path: /report/monitoring_stations/monitoring_station/measurements/measurement/humidity
        data_type: Float64
```

### Output

```text
- report:
 ┌─────────────────────────────┬──────────────────────────┬──────────────────────┐
 │ title                       ┆ created_by               ┆ creation_time        │
 │ ---                         ┆ ---                      ┆ ---                  │
 │ str                         ┆ str                      ┆ str                  │
 ╞═════════════════════════════╪══════════════════════════╪══════════════════════╡
 │ Meteorological Station Data ┆ National Weather Service ┆ 2024-12-30T13:59:15Z │
 └─────────────────────────────┴──────────────────────────┴──────────────────────┘

- stations:
 ┌───────────┬───────┬────────────┬────────────┬────────────┬────────────────────────┬──────────────┐
 │ <station> ┆ id    ┆ latitude   ┆ longitude  ┆ elevation  ┆ description            ┆ install_date │
 │ ---       ┆ ---   ┆ ---        ┆ ---        ┆ ---        ┆ ---                    ┆ ---          │
 │ u32       ┆ str   ┆ f32        ┆ f32        ┆ f32        ┆ str                    ┆ str          │
 ╞═══════════╪═══════╪════════════╪════════════╪════════════╪════════════════════════╪══════════════╡
 │ 0         ┆ MS001 ┆ -61.391106 ┆ 48.086628  ┆ 547.105103 ┆ Located in the Arctic  ┆ 2024-03-31   │
 │           ┆       ┆            ┆            ┆            ┆ Tundra a…              ┆              │
 │ 1         ┆ MS002 ┆ 11.891497  ┆ 135.093369 ┆ 174.533493 ┆ Located in the Desert  ┆ 2024-01-17   │
 │           ┆       ┆            ┆            ┆            ┆ area, us…              ┆              │
 └───────────┴───────┴────────────┴────────────┴────────────┴────────────────────────┴──────────────┘

- measurements:
 ┌───────────┬───────────────┬──────────────────────┬─────────────┬───────────────┬───────────┐
 │ <station> ┆ <measurement> ┆ timestamp            ┆ temperature ┆ pressure      ┆ humidity  │
 │ ---       ┆ ---           ┆ ---                  ┆ ---         ┆ ---           ┆ ---       │
 │ u32       ┆ u32           ┆ str                  ┆ f64         ┆ f64           ┆ f64       │
 ╞═══════════╪═══════════════╪══════════════════════╪═════════════╪═══════════════╪═══════════╡
 │ 0         ┆ 0             ┆ 2024-12-30T12:39:15Z ┆ 308.636545  ┆ 95043.997349  ┆ 49.777166 │
 │ 0         ┆ 1             ┆ 2024-12-30T12:44:15Z ┆ 302.245167  ┆ 104932.150155 ┆ 32.568715 │
 │ 1         ┆ 0             ┆ 2024-12-30T12:39:15Z ┆ 297.941843  ┆ 98940.542872  ┆ 57.707949 │
 │ 1         ┆ 1             ┆ 2024-12-30T12:44:15Z ┆ 288.303691  ┆ 100141.305292 ┆ 45.450946 │
 │ 1         ┆ 2             ┆ 2024-12-30T12:49:15Z ┆ 269.127444  ┆ 100052.257518 ┆ 70.401175 │
 │ 1         ┆ 3             ┆ 2024-12-30T12:54:15Z ┆ 299.002921  ┆ 95376.27857   ┆ 42.620882 │
 └───────────┴───────────────┴──────────────────────┴─────────────┴───────────────┴───────────┘
```

The `<station>` index in the `measurements` table links each measurement to its
parent station by row position, enabling a join on `stations.<station> = measurements.<station>`.

---

## ⚡ Performance

`xml2arrow` is designed for single-pass, low-allocation parsing. The core of this
is a trie-based path registry that replaces string comparisons in the hot loop with
direct integer indexing.

Two parsing methods are available: `Parser::parse` (buffered, for streaming readers)
and `Parser::parse_slice` (zero-copy, for in-memory byte slices). The zero-copy path
avoids per-event buffer copies, yielding ~7-9% higher throughput when the XML is
already in memory.

For workloads that parse many small documents with the same config, reuse a
single `Parser` (see [Reusing a parser across many documents](#reusing-a-parser-across-many-documents))
to amortize config validation and path-trie construction across calls, or read
them all in one [session](#many-documents-in-one-set-of-tables).

Benchmarks were measured on an Apple M1 Pro using [Criterion.rs](https://github.com/bheisler/criterion.rs):

| Benchmark                             | File size | `parse`      | `parse_slice`     |
| :------------------------------------ | --------: | :----------- | :---------------- |
| 1K measurements, 2 sensors (small)    |   413 KB  | ~381 MiB/s   | ~415 MiB/s        |
| 10K measurements, 5 sensors (medium)  |    10 MB  | ~394 MiB/s   | ~423 MiB/s        |
| 100K measurements, 10 sensors (large) |   202 MB  | ~394 MiB/s   | ~428 MiB/s        |
| 200K measurements, 5 sensors (xlarge) |   203 MB  | ~394 MiB/s   | ~428 MiB/s        |

Throughput stays consistent from sub-megabyte to 200 MB files, reflecting the
predictable cost of the single-pass design.

```bash
# Run all benchmarks
cargo bench

# Save a named baseline before making changes
cargo bench --bench parse_benchmark -- --save-baseline before

# Compare against it after
cargo bench --bench parse_benchmark -- --baseline before

# Open the interactive HTML report
open target/criterion/report/index.html
```
