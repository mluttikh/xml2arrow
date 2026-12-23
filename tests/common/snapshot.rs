//! Rendering and streaming helpers shared by the suites that freeze output:
//! `frozen_corpus.rs` and `random_corpus.rs`.
//!
//! Included by `#[path]` rather than through `common/mod.rs`, so that neither
//! suite compiles the assertion macros it does not use.

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use indexmap::IndexMap;
use xml2arrow::{BatchOptions, Error, Parser};

/// Small enough that every multi-row case flushes at least once mid-parse, so
/// the streaming path is exercised as a *stream* rather than as one batch.
const STREAMING_BATCH_ROWS: usize = 2;

/// Drives the streaming entry point to completion and concatenates each table's
/// batches, which by the flush-transparency invariant must reproduce the
/// collect-everything output exactly.
///
/// Returns only what the stream actually yielded — tables with no rows are
/// absent, which the caller handles explicitly.
pub fn collect_streamed(
    parser: &Parser,
    xml: &[u8],
) -> Result<IndexMap<String, RecordBatch>, Error> {
    let options = BatchOptions::default().with_max_rows_per_batch(STREAMING_BATCH_ROWS);
    let mut grouped: IndexMap<String, Vec<RecordBatch>> = IndexMap::new();
    for item in parser.parse_batches_slice(xml, options) {
        let batch = item?;
        grouped
            .entry(batch.table.to_string())
            .or_default()
            .push(batch.batch);
    }

    let mut tables = IndexMap::new();
    for (name, batches) in grouped {
        let schema = batches[0].schema();
        tables.insert(name, concat_batches(&schema, &batches)?);
    }
    Ok(tables)
}

/// Renders a batch as a deterministic, diff-friendly text snapshot.
///
/// Deliberately not Arrow IPC: a binary blob makes a re-record unreviewable in
/// a pull request, and the point of the freeze is that a human reads the change
/// before accepting it. Values are quoted (so trailing whitespace and embedded
/// separators are visible) and nulls are a bare `null`, which is what makes the
/// "missing non-nullable Utf8 yields an empty string" asymmetry legible here.
pub fn snapshot_batch(name: &str, batch: &RecordBatch) -> String {
    let options = FormatOptions::default();
    let formatters: Vec<ArrayFormatter> = batch
        .columns()
        .iter()
        .map(|column| {
            ArrayFormatter::try_new(column.as_ref(), &options).expect("array is formattable")
        })
        .collect();

    let mut out = String::new();
    out.push_str("# frozen snapshot — see tests/frozen_corpus.rs\n");
    out.push_str(&format!("table: {name}\n"));
    out.push_str(&format!("rows: {}\n", batch.num_rows()));
    // Metadata lines appear only when there is metadata, so every snapshot
    // recorded before tables and fields could carry it reads exactly as it did.
    let schema = batch.schema();
    if !schema.metadata().is_empty() {
        out.push_str(&format!(
            "metadata: {}\n",
            render_metadata(schema.metadata())
        ));
    }
    out.push_str("columns:\n");
    for (index, field) in schema.fields().iter().enumerate() {
        out.push_str(&format!(
            "  {}. {}: {:?} ({})\n",
            index + 1,
            field.name(),
            field.data_type(),
            if field.is_nullable() {
                "nullable"
            } else {
                "not null"
            },
        ));
        if !field.metadata().is_empty() {
            out.push_str(&format!(
                "     metadata: {}\n",
                render_metadata(field.metadata())
            ));
        }
    }
    out.push_str("data:\n");
    for row in 0..batch.num_rows() {
        let cells: Vec<String> = batch
            .columns()
            .iter()
            .zip(&formatters)
            .map(|(column, formatter)| {
                if column.is_null(row) {
                    "null".to_string()
                } else {
                    format!("{:?}", formatter.value(row).to_string())
                }
            })
            .collect();
        out.push_str(&format!("  {}\n", cells.join(" | ")));
    }
    out
}

/// Arrow keeps metadata in a `HashMap`, so its order is arbitrary. Sorted and
/// quoted, the rendering is stable, and a value with a separator or trailing
/// space in it stays readable.
fn render_metadata(metadata: &arrow::datatypes::Metadata) -> String {
    // Sorted explicitly rather than trusting the container's order, so the
    // snapshot stays stable whatever map arrow stores metadata in.
    let mut entries: Vec<(&String, &String)> = metadata.iter().collect();
    entries.sort();
    entries
        .iter()
        .map(|(key, value)| format!("{key:?}={value:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}
