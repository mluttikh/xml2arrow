//! Carries out a [`Plan`] on one document.
//!
//! The engine is told what the document contains, one step at a time: an
//! element opened, some text, an element closed. It keeps its place in the
//! plan's tree and does what the node there says. It knows neither the XML
//! reader nor the configuration.
//!
//! Every method on the path of a document runs once per element or piece of
//! text, so none of them allocates, apart from growing the columns, and
//! anything rare is kept out of line.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, UInt32Builder};
use indexmap::IndexMap;

use crate::columns::{Column, invalid};
use crate::errors::{Error, ParseKind, Result, UnmatchedField};
use crate::plan::{Node, NodeId, Options, Plan};

/// Upper bound on `max_bytes_per_batch`.
///
/// A `Utf8` array addresses its text with `i32` offsets, and Arrow panics when
/// a builder passes that. The byte budget covers all columns together, so
/// keeping it below the limit keeps each column below it.
///
/// Half the range, not all of it, because the budget is only looked at after a
/// row has been appended: the other half is room for that last row. A single
/// row with more than about 1 GiB in one column still panics, here and when
/// collecting everything.
const MAX_BATCH_BYTES_CEILING: usize = (i32::MAX / 2) as usize;

pub(crate) struct Engine {
    plan: Arc<Plan>,
    /// The element the document is in.
    current: NodeId,
    /// The elements around it, outermost first. Empty outside the document
    /// element.
    parents: Vec<NodeId>,
    /// Aligned with [`Plan::columns`].
    columns: Vec<Column>,
    /// Aligned with [`Plan::tables`].
    tables: Vec<Table>,
    max_rows_per_batch: usize,
    max_bytes_per_batch: usize,
    /// A table that reached a batch limit with its last row. The caller has to
    /// take it before the next step; one is enough, as a step completes at most
    /// one row. Nobody takes it when collecting everything, and then it means
    /// nothing.
    full_table: Option<usize>,
}

struct Table {
    /// Rows completed since the table's counter last restarted. Index columns
    /// of the tables inside read it. A batch going out does not change it.
    row: usize,
    /// The leading index columns, aligned with [`TablePlan::counters`].
    ///
    /// [`TablePlan::counters`]: crate::plan::TablePlan::counters
    indexes: Vec<UInt32Builder>,
    /// Always zero for a structural table, so that it is never flushed.
    rows_in_batch: usize,
    /// The length of the values in the batch. Not the memory they take: short
    /// and missing values cost more than this says, and `max_rows_per_batch`
    /// is what bounds those.
    bytes_in_batch: usize,
}

impl Engine {
    /// `usize::MAX` for both limits collects everything.
    ///
    /// The limits are at least 1, because a batch that goes out must have a
    /// row in it.
    pub fn new(plan: Arc<Plan>, max_rows_per_batch: usize, max_bytes_per_batch: usize) -> Self {
        Self {
            current: NodeId::ROOT,
            parents: Vec::with_capacity(16),
            columns: plan.columns.iter().map(Column::new).collect(),
            tables: plan
                .tables
                .iter()
                .map(|table| Table {
                    row: 0,
                    indexes: table
                        .counters
                        .iter()
                        .map(|_| UInt32Builder::new())
                        .collect(),
                    rows_in_batch: 0,
                    bytes_in_batch: 0,
                })
                .collect(),
            max_rows_per_batch: max_rows_per_batch.max(1),
            max_bytes_per_batch: max_bytes_per_batch.clamp(1, MAX_BATCH_BYTES_CEILING),
            full_table: None,
            plan,
        }
    }

    // --- Following the document ---

    /// An element opens. Returns whether its attributes are needed; if so, they
    /// come next, through [`Engine::attribute`].
    #[inline(always)]
    pub fn open(&mut self, name: &[u8]) -> Result<bool> {
        self.parents.push(self.current);
        let child = match self.plan.node(self.current) {
            Some(node) => node.children.get(name),
            None => None,
        };
        let Some(id) = child else {
            self.current = NodeId::UNKNOWN;
            return Ok(false);
        };
        self.current = id;
        let node = &self.plan.nodes[id.index()];
        for &column in &*node.present {
            // At most one element with a value per row. The two used to be
            // joined, which turned "1" and "2" into 12.
            if self.columns[column].has_value {
                return Err(self.duplicate_value(column));
            }
            self.columns[column].mark_present();
        }
        if let Some(table) = node.restarts {
            self.tables[table].row = 0;
        }
        Ok(!node.attributes.is_empty())
    }

    /// Finds the attribute `name` of the element just opened, or `None` if no
    /// path reads it, which saves the caller decoding the value.
    #[inline]
    pub fn attribute(&self, name: &[u8]) -> Option<NodeId> {
        self.plan.node(self.current)?.attributes.get(name)
    }

    /// The value of an attribute found with [`Engine::attribute`]. Never
    /// trimmed: `trim_text` is about text.
    #[inline]
    pub fn attribute_value(&mut self, attribute: NodeId, value: &[u8]) {
        for &column in self.plan.nodes[attribute.index()].text.iter() {
            self.columns[column].push(value, self.plan.options.max_value_bytes);
        }
    }

    /// A piece of text in the current element. `literal` is false for text that
    /// was written as CDATA or a reference, which `trim_text` leaves alone.
    #[inline(always)]
    pub fn text(&mut self, piece: &[u8], literal: bool) {
        let Some(node) = self.plan.node(self.current) else {
            return;
        };
        let options = &self.plan.options;
        for &column in &*node.text {
            let column = &mut self.columns[column];
            if options.trim_text {
                column.push_trimmed(piece, literal, options.max_value_bytes);
            } else {
                column.push(piece, options.max_value_bytes);
            }
        }
    }

    /// The current element closes. Returns whether the parse is done.
    ///
    /// An end tag without an open element does nothing.
    #[inline(always)]
    pub fn close(&mut self) -> Result<bool> {
        let Some(parent) = self.parents.pop() else {
            return Ok(false);
        };
        let closed = std::mem::replace(&mut self.current, parent);
        let Some(node) = self.plan.node(closed) else {
            return Ok(false);
        };
        let stops = node.stops;
        if let Some(table) = node.ends_row {
            self.end_row(table)?;
        }
        Ok(stops)
    }

    #[inline]
    pub fn options(&self) -> &Options {
        &self.plan.options
    }

    /// Whether any path goes through the current element.
    #[inline]
    pub fn is_known(&self) -> bool {
        self.plan.node(self.current).is_some()
    }

    pub fn open_elements(&self) -> usize {
        self.parents.len()
    }

    fn end_row(&mut self, table: usize) -> Result<()> {
        let plan = &self.plan.tables[table];
        // Nobody reads the values of a structural table, and it is never
        // flushed, so storing them would grow without bound.
        if !plan.is_structural() {
            for (index, counter) in plan.counters.iter().enumerate() {
                let Some(counter) = *counter else { continue };
                // Checked, because a wrapped index would silently link rows to
                // the wrong parents.
                let Ok(row) = u32::try_from(self.tables[counter].row) else {
                    return Err(self.row_index_overflow(counter));
                };
                self.tables[table].indexes[index].append_value(row);
            }

            let max_value_bytes = self.plan.options.max_value_bytes;
            let state = &mut self.tables[table];
            let mut bytes = 0;
            for (column, plan) in self.columns[plan.columns.clone()]
                .iter_mut()
                .zip(&self.plan.columns[plan.columns.clone()])
            {
                bytes += column.value.len();
                column
                    .end_row(plan, max_value_bytes)
                    .map_err(|e| e.with_row(state.row))?;
            }
            state.rows_in_batch += 1;
            state.bytes_in_batch = state.bytes_in_batch.saturating_add(bytes);
            if state.rows_in_batch >= self.max_rows_per_batch
                || state.bytes_in_batch >= self.max_bytes_per_batch
            {
                self.full_table = Some(table);
            }
        }
        self.tables[table].row += 1;
        Ok(())
    }

    // --- Handing out batches ---

    /// The table that reached a batch limit in the last step, if any.
    #[inline]
    pub fn take_full_table(&mut self) -> Option<usize> {
        self.full_table.take()
    }

    /// The first table from `first` on that still has rows to hand out.
    pub fn next_table_with_rows(&self, first: usize) -> Option<usize> {
        (first..self.tables.len()).find(|&table| self.tables[table].rows_in_batch > 0)
    }

    /// Hands out the rows a table has collected. Its batches, put together, are
    /// the one batch that collecting everything would give.
    ///
    /// `more_rows_expected` makes room for another batch of this size.
    pub fn flush(&mut self, table: usize, more_rows_expected: bool) -> Result<RecordBatch> {
        let plan = &self.plan.tables[table];
        let state = &mut self.tables[table];
        let columns = &mut self.columns[plan.columns.clone()];
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(state.indexes.len() + columns.len());
        for index in &mut state.indexes {
            arrays.push(Arc::new(index.finish()));
        }
        arrays.extend(columns.iter_mut().map(Column::finish));

        if more_rows_expected {
            let rows = state.rows_in_batch;
            let bytes = state.bytes_in_batch / columns.len().max(1);
            for index in &mut state.indexes {
                *index = UInt32Builder::with_capacity(rows);
            }
            for column in columns {
                column.reserve(rows, bytes);
            }
        }
        state.rows_in_batch = 0;
        state.bytes_in_batch = 0;

        Ok(
            RecordBatch::try_new(plan.schema.clone(), arrays).map_err(|e| {
                arrow::error::ArrowError::InvalidArgumentError(format!(
                    "Failed to create RecordBatch for table with name {} and XML path {}: {}",
                    plan.name, plan.path, e
                ))
            })?,
        )
    }

    /// Everything that was collected, one batch per table, in config order.
    pub fn finish(mut self) -> Result<IndexMap<String, RecordBatch>> {
        // First, because an error about the config is worth more than batches
        // with columns that are empty for no visible reason.
        self.check_unmatched()?;
        let plan = Arc::clone(&self.plan);
        plan.tables
            .iter()
            .enumerate()
            .filter(|(_, table)| !table.is_structural())
            .map(|(index, table)| Ok((table.name.to_string(), self.flush(index, false)?)))
            .collect()
    }

    /// Under `error_on_unmatched_fields`, fails if a column found nothing in
    /// the whole document. Names all of them, so that a broken config takes one
    /// round to fix.
    pub fn check_unmatched(&self) -> Result<()> {
        if !self.plan.options.error_on_unmatched_fields {
            return Ok(());
        }
        let fields: Vec<UnmatchedField> = self
            .plan
            .columns
            .iter()
            .zip(&self.columns)
            .filter(|(_, column)| !column.matched)
            .map(|(plan, _)| UnmatchedField {
                table: self.plan.tables[plan.table].name.to_string(),
                field: plan.field.name().clone(),
                xml_path: plan.path.clone(),
            })
            .collect();
        if fields.is_empty() {
            return Ok(());
        }
        Err(Error::UnmatchedFields {
            fields,
            stop_paths_configured: self.plan.options.has_stop_paths,
        })
    }

    // --- Errors ---

    #[cold]
    #[inline(never)]
    fn duplicate_value(&self, column: usize) -> Error {
        self.mid_row_error(
            column,
            &self.columns[column].value,
            ParseKind::DuplicateValue,
        )
    }

    /// A reference in the text that cannot be resolved. Only an error if a
    /// column would have taken it.
    #[cold]
    #[inline(never)]
    pub fn unresolved_reference(&self, name: &[u8]) -> Result<()> {
        let listening = self.plan.node(self.current).map(|node: &Node| &node.text);
        match listening.and_then(|columns| columns.first()) {
            Some(&column) => Err(self.mid_row_error(column, name, ParseKind::UnresolvedEntity)),
            None => Ok(()),
        }
    }

    /// An error in a row that is not complete yet. It will be the one the
    /// table's counter is at.
    fn mid_row_error(&self, column: usize, value: &[u8], kind: ParseKind) -> Error {
        let plan = &self.plan.columns[column];
        invalid(plan, value, kind).with_row(self.tables[plan.table].row)
    }

    #[cold]
    #[inline(never)]
    fn row_index_overflow(&self, table: usize) -> Error {
        Error::RowIndexOverflow {
            table: Arc::clone(&self.plan.tables[table].name),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_from_yaml;
    use crate::lower_v1::lower;

    fn plan() -> Arc<Plan> {
        Arc::new(lower(&config_from_yaml!(
            r#"
tables:
  - name: items
    xml_path: /data
    levels: [item]
    fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
"#
        )))
    }

    fn item(engine: &mut Engine, value: &[u8]) -> Result<bool> {
        engine.open(b"item")?;
        engine.open(b"v")?;
        engine.text(value, true);
        engine.close()?;
        engine.close()
    }

    #[test]
    #[cfg(target_pointer_width = "64")] // u32::MAX + 1 needs a 64-bit usize
    fn an_index_past_u32_is_an_error_and_does_not_wrap() {
        // 2^32 real rows are too many for a test, so the counter is moved.
        let mut engine = Engine::new(plan(), usize::MAX, usize::MAX);
        engine.open(b"data").unwrap();

        engine.tables[0].row = u32::MAX as usize;
        item(&mut engine, b"1").unwrap();

        assert_eq!(engine.tables[0].row, u32::MAX as usize + 1);
        let err = item(&mut engine, b"2").unwrap_err();
        assert!(matches!(err, Error::RowIndexOverflow { .. }));
        assert!(err.to_string().contains("items"));
    }

    #[test]
    fn batch_limits_are_clamped() {
        // The budget is only looked at after a row, so there must be room for
        // that row below the i32 limit. The exact split is free to change.
        let headroom = i32::MAX as usize - MAX_BATCH_BYTES_CEILING;
        assert!(headroom >= 64 * 1024 * 1024, "only {headroom} bytes");

        let bytes = |max| Engine::new(plan(), 8192, max).max_bytes_per_batch;
        assert_eq!(bytes(usize::MAX), MAX_BATCH_BYTES_CEILING);
        assert_eq!(bytes(i32::MAX as usize), MAX_BATCH_BYTES_CEILING);
        assert_eq!(bytes(64 * 1024 * 1024), 64 * 1024 * 1024);
        assert_eq!(bytes(0), 1);
        assert_eq!(Engine::new(plan(), 0, 1).max_rows_per_batch, 1);
    }

    #[test]
    fn an_end_tag_without_an_open_element_does_nothing() {
        let mut engine = Engine::new(plan(), usize::MAX, usize::MAX);
        assert!(!engine.close().unwrap());
        engine.open(b"data").unwrap();
        item(&mut engine, b"1").unwrap();
        engine.close().unwrap();
        assert!(!engine.close().unwrap());
        assert_eq!(engine.finish().unwrap()["items"].num_rows(), 1);
    }

    #[test]
    fn nothing_inside_an_unknown_element_is_known() {
        let mut engine = Engine::new(plan(), usize::MAX, usize::MAX);
        engine.open(b"data").unwrap();
        engine.open(b"other").unwrap();
        // The same names as a configured path, but not at that path.
        item(&mut engine, b"1").unwrap();
        assert!(!engine.is_known());
        engine.close().unwrap();
        assert!(engine.is_known());
        assert_eq!(engine.open_elements(), 1);
        assert_eq!(engine.finish().unwrap()["items"].num_rows(), 0);
    }
}
