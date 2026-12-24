//! Carries out a [`Plan`] on a document, or on one document after another.
//!
//! The engine is told what the document contains, one step at a time: an
//! element opened, some text, an element closed. It keeps its place in the
//! plan's tree and does what the node there says. It knows neither the XML
//! reader nor the configuration.
//!
//! Every method on the path of a document runs once per element or piece of
//! text, so none of them allocates, apart from growing the columns, and
//! anything rare is kept out of line.
//!
//! The steps are compiled twice. With `EXTRAS`, they also look at what is in
//! [`Extras`](crate::plan::Extras). Without, which is right for every version 1
//! config and most of version 2, there is no trace of that in the code. The plan
//! says which of the two it needs.

mod cell;
mod extras;
mod namespaces;

use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveBuilder, RecordBatch,
    StringBuilder, UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use indexmap::IndexMap;

use crate::columns::{Column, Kept, MAX_TEXT_BYTES, invalid};
use crate::errors::{Error, ParseKind, Result, UnmatchedField};
use crate::plan::{Missing, NodeId, NumberPlan, Options, Plan, TablePlan};

use extras::Extras;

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
const MAX_BATCH_BYTES_CEILING: usize = MAX_TEXT_BYTES / 2;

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
    /// Aligned with [`Plan::counters`]: the number of rows its table had when the
    /// counter last started.
    starts: Vec<usize>,
    max_rows_per_batch: usize,
    max_bytes_per_batch: usize,
    /// Tables that reached a batch limit in the last step. The caller has to take
    /// them before the next one. Nobody does when collecting everything, and then
    /// it means nothing.
    full_tables: Vec<usize>,
    /// [`MAX_TEXT_BYTES`]. A field, because no test can fill 2 GiB.
    max_text_bytes: usize,
    /// Whether a document of a session has begun and not yet ended.
    in_document: bool,
    /// Whether any document of a session was completed.
    any_document: bool,
    /// Set if [`Plan::extras`] is.
    extras: Option<Box<Extras>>,
}

struct Table {
    /// Rows completed in this document. A batch going out does not change it.
    row: usize,
    /// What `row` came to in the documents before it, so that keys go on.
    first_key: u64,
    /// The columns that number rows, aligned with [`TablePlan::numbers`].
    ///
    /// [`TablePlan::numbers`]: crate::plan::TablePlan::numbers
    numbers: Vec<Numbers>,
    /// Always zero for a structural table, so that it is never flushed.
    rows_in_batch: usize,
    /// The length of the values in the batch. Not the memory they take: short
    /// and missing values cost more than this says, and `max_rows_per_batch`
    /// is what bounds those.
    bytes_in_batch: usize,
    /// `rows_in_batch` and `bytes_in_batch` when the document began.
    before_document: (usize, usize),
    /// Only in a session that asked for it.
    document_column: Option<Box<DocumentColumn>>,
}

#[derive(Default)]
struct Index<B> {
    rows: B,
    kept: Kept,
}

enum Numbers {
    Narrow(Index<UInt32Builder>),
    Wide(Index<UInt64Builder>),
    /// See [`NumberPlan::ElementName`].
    Name(Index<StringBuilder>),
}

/// The leading column with the number of the document each row came from.
struct DocumentColumn {
    /// The table's schema with this column in front.
    schema: SchemaRef,
    /// Filled when a document ends, so undoing one does not concern it.
    numbers: UInt32Builder,
}

impl Engine {
    /// `usize::MAX` for both limits collects everything.
    ///
    /// The limits are at least 1, because a batch that goes out must have a
    /// row in it.
    pub fn new(plan: Arc<Plan>, max_rows_per_batch: usize, max_bytes_per_batch: usize) -> Self {
        let extras = plan.extras.as_ref();
        let mut engine = Self {
            current: NodeId::ROOT,
            parents: Vec::with_capacity(16),
            columns: plan.columns.iter().map(Column::new).collect(),
            tables: plan
                .tables
                .iter()
                .map(|table| Table {
                    row: 0,
                    first_key: 0,
                    numbers: table.numbers.iter().map(Numbers::new).collect(),
                    rows_in_batch: 0,
                    bytes_in_batch: 0,
                    before_document: (0, 0),
                    document_column: None,
                })
                .collect(),
            starts: vec![0; plan.counters.len()],
            max_rows_per_batch: max_rows_per_batch.max(1),
            max_bytes_per_batch: max_bytes_per_batch.clamp(1, MAX_BATCH_BYTES_CEILING),
            full_tables: Vec::new(),
            max_text_bytes: MAX_TEXT_BYTES,
            in_document: false,
            any_document: false,
            extras: extras.map(|_| Box::new(Extras::new(&plan))),
            plan,
        };
        // With them, a document can have something to do before its first element. A
        // session begins again, which undoes this.
        if engine.extras.is_some() {
            engine.begin_document();
        }
        engine
    }

    // --- Several documents ---
    //
    // A single document needs none of this: a new engine is at the start of one,
    // and it is thrown away if the document fails.

    /// Puts a column called `name` in front of every table, for the document
    /// numbers. `Err` is the table that already has a column of that name.
    pub fn add_document_column(&mut self, name: &str) -> std::result::Result<(), Arc<str>> {
        for (table, plan) in self.tables.iter_mut().zip(&self.plan.tables) {
            if plan.is_structural {
                continue;
            }
            if plan.schema.column_with_name(name).is_some() {
                return Err(Arc::clone(&plan.name));
            }
            let first = Arc::new(Field::new(name, DataType::UInt32, false));
            let fields = std::iter::once(first).chain(plan.schema.fields().iter().cloned());
            table.document_column = Some(Box::new(DocumentColumn {
                schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
                numbers: UInt32Builder::new(),
            }));
        }
        Ok(())
    }

    /// Goes to the start of the next document. Its rows are added to those of
    /// the documents before it.
    pub fn begin_document(&mut self) {
        // Still in one: reading it panicked and the caller caught that. Its
        // rows would otherwise pass for rows of the document before it.
        if self.in_document {
            self.undo_document();
        }
        self.in_document = true;
        self.current = NodeId::ROOT;
        self.parents.clear();
        for column in &mut self.columns {
            column.begin_document();
        }
        for table in &mut self.tables {
            table.row = 0;
            table.before_document = (table.rows_in_batch, table.bytes_in_batch);
        }
        self.starts.fill(0);
        if let Some(extras) = &mut self.extras {
            extras.begin_document(&self.plan);
        }
    }

    /// Accepts the document. `number` goes into the document column, if there
    /// is one.
    ///
    /// Fails if the rows cannot be put in a batch. The caller then undoes the
    /// document, as after any other error. Leaving it to [`Engine::flush`]
    /// would lose the rows of all documents.
    pub fn end_document(&mut self, number: u32) -> Result<()> {
        let added = |table: &Table| table.rows_in_batch - table.before_document.0;
        for (table, plan) in self.tables.iter().zip(&self.plan.tables) {
            if added(table) > 0 && plan.numbers.contains(&NumberPlan::Nothing) {
                // What `RecordBatch::try_new` says about it.
                let reason = "all columns in a record batch must have the same length";
                let reason = ArrowError::InvalidArgumentError(reason.to_string());
                return Err(batch_error(plan, &reason).into());
            }
        }
        for table in &mut self.tables {
            let rows = added(table);
            if let Some(column) = &mut table.document_column {
                column.numbers.append_value_n(number, rows);
            }
            table.first_key += table.row as u64;
        }
        self.in_document = false;
        self.any_document = true;
        Ok(())
    }

    /// Removes everything the document has added so far.
    #[cold]
    #[inline(never)]
    pub fn undo_document(&mut self) {
        self.in_document = false;
        for (table, plan) in self.tables.iter_mut().zip(&self.plan.tables) {
            let (rows, bytes) = table.before_document;
            // Also if no row was completed: one may have failed halfway, with
            // values in some of its columns.
            for column in &mut self.columns[plan.columns.clone()] {
                column.undo_document(rows);
            }
            for (numbers, number) in table.numbers.iter_mut().zip(&plan.numbers) {
                if *number != NumberPlan::Nothing {
                    numbers.undo_document(rows);
                }
            }
            table.rows_in_batch = rows;
            table.bytes_in_batch = bytes;
        }
        if let Some(extras) = &mut self.extras {
            extras.undo_document();
        }
    }

    /// The schema of a table's batches.
    pub fn schema(&self, table: usize) -> &SchemaRef {
        match &self.tables[table].document_column {
            Some(column) => &column.schema,
            None => &self.plan.tables[table].schema,
        }
    }

    // --- Following the document ---

    /// Where an element called `name` leads. If that is a choice, the caller has
    /// to settle it first.
    #[inline(always)]
    pub fn find(&self, name: &[u8]) -> NodeId {
        match self.plan.node(self.current) {
            Some(node) => node.children.get(name).unwrap_or(node.other),
            None => NodeId::UNKNOWN,
        }
    }

    /// The element `name` opens, at a node. Returns whether its attributes are
    /// needed; if so, they come next.
    #[inline(always)]
    pub fn open<const EXTRAS: bool>(&mut self, id: NodeId, name: &[u8]) -> Result<bool> {
        self.parents.push(self.current);
        let around = std::mem::replace(&mut self.current, id);
        if !id.is_node() {
            return match id == NodeId::REFUSED {
                true => Err(self.markup_in_plain_text(around, name)),
                false => Ok(false),
            };
        }
        let mut node = &self.plan.nodes[id.index()];
        if EXTRAS && node.has_actions {
            self.start_actions(id, name)?;
            node = &self.plan.nodes[id.index()];
        }
        for &column in &*node.present {
            // At most one element with a value per row. The two used to be
            // joined, which turned "1" and "2" into 12.
            if self.columns[column].has_value {
                return Err(self.duplicate_value(column));
            }
            self.columns[column].mark_present();
        }
        let has_attributes = !node.attributes.is_empty();
        if !node.restarts.is_empty() {
            self.restart(id);
        }
        Ok(has_attributes)
    }

    /// The counters that start again at a node do so.
    #[inline(never)]
    fn restart(&mut self, id: NodeId) {
        let node = &self.plan.nodes[id.index()];
        for &counter in &*node.restarts {
            self.starts[counter] = self.tables[self.plan.counters[counter]].row;
        }
        for &column in &*node.renews {
            self.columns[column].clear_value();
        }
    }

    /// Finds the attribute `name` of the element just opened, or `None` if no
    /// path reads it, which saves the caller decoding the value.
    #[inline]
    pub fn find_attribute(&self, name: &[u8]) -> Option<NodeId> {
        self.plan.node(self.current)?.attributes.get(name)
    }

    /// The value of an attribute found with [`Engine::find_attribute`].
    ///
    /// If the path already gave this row a value, nothing is stored and a column
    /// that has it is returned. An empty value does not count, because nothing
    /// would be joined to it.
    #[inline(always)]
    pub fn attribute<const EXTRAS: bool>(
        &mut self,
        attribute: NodeId,
        value: &[u8],
    ) -> Result<Option<usize>> {
        let node = &self.plan.nodes[attribute.index()];
        for &index in &*node.text {
            let column = &mut self.columns[index];
            // Under the version 1 rules one table owns all columns that read a
            // node, so they have a value or not together. Under those of version
            // 2 a second value is always an error.
            if !column.value.is_empty() {
                return Ok(Some(index));
            }
            column.push_attribute(value, self.plan.options.max_value_bytes);
        }
        if EXTRAS && node.has_actions {
            self.begin_attribute_actions(attribute)?;
            self.attribute_actions(attribute, value, true)?;
        }
        Ok(None)
    }

    /// [`Engine::attribute`] for a value that comes in pieces.
    #[inline]
    #[must_use = "a second value is an error"]
    pub fn begin_attribute<const EXTRAS: bool>(
        &mut self,
        attribute: NodeId,
    ) -> Result<Option<usize>> {
        let node = &self.plan.nodes[attribute.index()];
        for &index in &*node.text {
            let column = &mut self.columns[index];
            if !column.value.is_empty() {
                return Ok(Some(index));
            }
            column.mark_present();
        }
        if EXTRAS && node.has_actions {
            self.begin_attribute_actions(attribute)?;
        }
        Ok(None)
    }

    /// Adds to the value of an attribute. For `literal`, see [`Column::push`].
    #[inline]
    pub fn attribute_piece<const EXTRAS: bool>(
        &mut self,
        attribute: NodeId,
        piece: &[u8],
        literal: bool,
    ) -> Result<()> {
        let node = &self.plan.nodes[attribute.index()];
        for &column in &*node.text {
            self.columns[column].push(piece, literal, self.plan.options.max_value_bytes);
        }
        if EXTRAS && node.has_actions {
            self.attribute_actions(attribute, piece, literal)?;
        }
        Ok(())
    }

    /// A piece of text in the current element. For `literal`, see
    /// [`Column::push`].
    #[inline(always)]
    pub fn text<const EXTRAS: bool>(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let Some(node) = self.plan.node(self.current) else {
            return match EXTRAS {
                true => self.text_whole(piece, literal),
                false => Ok(()),
            };
        };
        for &column in &*node.text {
            self.columns[column].push(piece, literal, self.plan.options.max_value_bytes);
        }
        if EXTRAS {
            if node.has_actions {
                self.text_actions(piece, literal)?;
            }
            self.text_whole(piece, literal)?;
        }
        Ok(())
    }

    /// The current element closes. Returns whether the parse is done.
    ///
    /// An end tag without an open element does nothing.
    #[inline(always)]
    pub fn close<const EXTRAS: bool>(&mut self) -> Result<bool> {
        let Some(parent) = self.parents.pop() else {
            return Ok(false);
        };
        let closed = std::mem::replace(&mut self.current, parent);
        if EXTRAS {
            self.leave_namespaces();
        }
        let Some(node) = self.plan.node(closed) else {
            return Ok(false);
        };
        let (row, stops) = (node.row, node.stops);
        let has_actions = EXTRAS && node.has_actions;
        if has_actions {
            self.end_actions(closed);
        }
        if let Some(table) = row {
            self.end_rows::<EXTRAS>(table, closed, has_actions)?;
        }
        if stops {
            self.finish_document::<EXTRAS>(true)?;
        }
        Ok(stops)
    }

    /// There is nothing more to read, or a stop path ended the document. In both
    /// cases it `is_complete`, and the row for all of it is written, so that a
    /// header can be read this way. It is not if the document broke off.
    #[inline(never)]
    pub fn finish_document<const EXTRAS: bool>(&mut self, is_complete: bool) -> Result<()> {
        if is_complete {
            if EXTRAS {
                self.drop_open_rows();
            }
            let document = &self.plan.nodes[NodeId::ROOT.index()];
            if let Some(table) = document.row {
                let has_actions = EXTRAS && document.has_actions;
                self.end_rows::<EXTRAS>(table, NodeId::ROOT, has_actions)?;
            }
        }
        // Rows that are still open are not written. Their numbers are used all the
        // same, because rows inside them were, and these may hold the number.
        for &id in self.parents.iter().chain([&self.current]) {
            if let Some(node) = self.plan.node(id)
                && !(is_complete && id == NodeId::ROOT)
            {
                let more = self.plan.extras.as_ref().filter(|_| EXTRAS);
                let more = more.map_or(&[][..], |plan| &plan.actions[id.index()].more_rows);
                for &table in node.row.iter().chain(more) {
                    self.tables[table].row += 1;
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn options(&self) -> &Options {
        &self.plan.options
    }

    /// Whether a reference in the text here can matter.
    #[inline]
    pub fn is_known<const EXTRAS: bool>(&self) -> bool {
        self.plan.node(self.current).is_some() || EXTRAS && self.is_in_whole()
    }

    /// A column that takes the text here.
    pub fn reader<const EXTRAS: bool>(&self) -> Option<usize> {
        let common = self.plan.node(self.current);
        let common = common.and_then(|node| node.text.first()).copied();
        match EXTRAS {
            true => common.or_else(|| self.readers_in_extras(self.current).next()),
            false => common,
        }
    }

    pub fn open_elements(&self) -> usize {
        self.parents.len()
    }

    /// An element that is a row of `table`, and maybe of others, or the document.
    #[inline(always)]
    fn end_rows<const EXTRAS: bool>(
        &mut self,
        table: usize,
        node: NodeId,
        has_actions: bool,
    ) -> Result<()> {
        self.end_row::<EXTRAS>(table, node)?;
        if EXTRAS && has_actions {
            self.end_more_rows(node)?;
        }
        // Only now, because the others may ask for its number.
        self.tables[table].row += 1;
        Ok(())
    }

    /// Inlined, because as a call it was 3% of a parse of small rows.
    #[inline(always)]
    fn end_row<const EXTRAS: bool>(&mut self, table: usize, node: NodeId) -> Result<()> {
        let plan = &self.plan.tables[table];
        // Nobody reads the values of a structural table, and it is never
        // flushed, so storing them would grow without bound.
        if plan.is_structural {
            return Ok(());
        }
        // The sum over all columns, which is cheap, says when it is time to
        // look at each of them. Half the limit leaves room for this row.
        if self.tables[table].bytes_in_batch > self.max_text_bytes / 2 {
            self.check_text_fits(table)?;
        }
        let mut bytes = 0;
        for (index, number) in plan.numbers.iter().enumerate() {
            match *number {
                NumberPlan::Nothing => {}
                NumberPlan::Position { table: of, counter } => {
                    // Checked, because a wrapped index would silently link rows to
                    // the wrong parents.
                    let Ok(row) = u32::try_from(self.tables[of].row - self.starts[counter]) else {
                        return Err(row_index_overflow(&self.plan, of));
                    };
                    if let Numbers::Narrow(index) = &mut self.tables[table].numbers[index] {
                        index.rows.append_value(row);
                    }
                }
                NumberPlan::Key(of) => {
                    let key = self.tables[of].first_key + self.tables[of].row as u64;
                    if let Numbers::Wide(index) = &mut self.tables[table].numbers[index] {
                        index.rows.append_value(key);
                    }
                }
                number => {
                    if EXTRAS {
                        let (plan, numbers) = (&self.plan, &mut self.tables[table].numbers[index]);
                        let extras = self.extras.as_ref().expect("the plan has them");
                        bytes += extras.append_number(plan, (table, node), number, numbers)?;
                    }
                }
            }
        }

        let max_value_bytes = self.plan.options.max_value_bytes;
        let first = plan.columns.start;
        let columns = self.columns[plan.columns.clone()]
            .iter_mut()
            .zip(&self.plan.columns[plan.columns.clone()]);
        for (index, (column, plan)) in columns.enumerate() {
            let ended = match &mut self.extras {
                Some(extras) if EXTRAS && extras.collects(first + index) => extras
                    .end_row(&self.plan, table, first + index, column)
                    .map(|length| {
                        bytes += length;
                        true
                    }),
                _ => {
                    bytes += column.value.len();
                    column.end_row(plan, max_value_bytes)
                }
            };
            let error = match ended {
                Ok(true) => continue,
                Ok(false) => match column.append_missing(plan) {
                    Ok(length) => {
                        bytes += length;
                        continue;
                    }
                    Err(error) => error,
                },
                Err(error) => error,
            };
            return Err(self.with_row(error, table));
        }

        let state = &mut self.tables[table];
        state.rows_in_batch += 1;
        state.bytes_in_batch = state.bytes_in_batch.saturating_add(bytes);
        if (state.rows_in_batch >= self.max_rows_per_batch
            || state.bytes_in_batch >= self.max_bytes_per_batch)
            && !self.full_tables.contains(&table)
        {
            self.full_tables.push(table);
        }
        Ok(())
    }

    /// Says in which row of `table` a value is wrong.
    #[cold]
    #[inline(never)]
    fn with_row(&self, error: Error, table: usize) -> Error {
        let start = self.plan.tables[table].error_counter;
        let start = start.map_or(0, |counter| self.starts[counter]);
        error.with_row(self.tables[table].row - start)
    }

    // --- Handing out batches ---

    /// A table that reached a batch limit in the last step, if any.
    #[inline]
    pub fn take_full_table(&mut self) -> Option<usize> {
        self.full_tables.pop()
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
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(1 + state.numbers.len() + columns.len());
        let mut schema = &plan.schema;
        if let Some(column) = &mut state.document_column {
            schema = &column.schema;
            arrays.push(Arc::new(column.numbers.finish()));
        }
        for numbers in &mut state.numbers {
            arrays.push(numbers.finish()?);
        }
        for column in columns.iter_mut() {
            arrays.push(column.finish()?);
        }

        if more_rows_expected {
            let rows = state.rows_in_batch;
            let bytes = state.bytes_in_batch / columns.len().max(1);
            for numbers in &mut state.numbers {
                numbers.reserve(rows);
            }
            for column in columns {
                column.reserve(rows, bytes);
            }
        }
        if !plan.order.is_empty() {
            // The document column, if there is one, stays in front.
            let made = arrays.split_off(arrays.len() - plan.order.len());
            arrays.extend(plan.order.iter().map(|&index| Arc::clone(&made[index])));
        }
        state.rows_in_batch = 0;
        state.bytes_in_batch = 0;

        Ok(RecordBatch::try_new(schema.clone(), arrays).map_err(|e| batch_error(plan, &e))?)
    }

    /// Everything that was collected, one batch per table, in config order.
    pub fn finish(mut self) -> Result<IndexMap<String, RecordBatch>> {
        // First, because an error about the config is worth more than batches
        // with columns that are empty for no visible reason.
        self.check_unmatched()?;
        self.take(false)
    }

    /// What several documents gave, since the last [`Engine::take`].
    ///
    /// If all of them failed, nothing is said about unmatched fields: the caller
    /// has had an error for each, and those are the ones to look at.
    pub fn finish_documents(mut self) -> Result<IndexMap<String, RecordBatch>> {
        if self.any_document {
            self.check_unmatched()?;
        }
        self.take(false)
    }

    /// Hands out the rows of every table.
    pub fn take(&mut self, more_rows_expected: bool) -> Result<IndexMap<String, RecordBatch>> {
        let plan = Arc::clone(&self.plan);
        plan.tables
            .iter()
            .enumerate()
            .filter(|(_, table)| !table.is_structural)
            .map(|(index, table)| {
                let batch = self.flush(index, more_rows_expected)?;
                Ok((table.name.to_string(), batch))
            })
            .collect()
    }

    /// Under `error_on_unmatched_fields`, fails if a column found nothing in
    /// anything that was read. Names all of them, so that a broken config takes one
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
    pub fn duplicate_value(&self, column: usize) -> Error {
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
    pub fn unresolved_reference<const EXTRAS: bool>(&self, name: &[u8]) -> Result<()> {
        match self.reader::<EXTRAS>() {
            Some(column) => Err(self.mid_row_error(column, name, ParseKind::UnresolvedEntity)),
            None => Ok(()),
        }
    }

    /// An element opens in one that may only have text in it.
    #[cold]
    #[inline(never)]
    fn markup_in_plain_text(&self, around: NodeId, element: &[u8]) -> Error {
        let refuses = |column: &usize| self.plan.columns[*column].refuses_markup;
        let common = self.plan.nodes[around.index()].text.iter().copied();
        let column = common.chain(self.readers_in_extras(around)).find(refuses);
        let column = column.expect("that is why the element is refused");
        self.mid_row_error(column, element, ParseKind::MarkupInText)
    }

    /// An error in a row that is not complete yet. It will be the one the
    /// table's counter is at.
    fn mid_row_error(&self, column: usize, value: &[u8], kind: ParseKind) -> Error {
        let plan = &self.plan.columns[column];
        self.with_row(invalid(plan, value, kind), plan.table)
    }

    /// Fails if the row that just ended would take a column past the text it can
    /// hold. Not marked cold: above half the limit it runs for every row.
    #[inline(never)]
    fn check_text_fits(&self, table: usize) -> Result<()> {
        let plan = &self.plan.tables[table];
        let too_large = |field: &str| {
            Err(Error::ColumnTooLarge {
                table: Arc::clone(&plan.name),
                field: Arc::from(field),
            })
        };
        let extras = self.extras.as_ref();
        for (place, numbers) in self.tables[table].numbers.iter().enumerate() {
            if let (Numbers::Name(index), Some(extras)) = (numbers, extras) {
                let text = index.kept.text_bytes() + index.rows.values_slice().len();
                if text + extras.element_name(table).len() > self.max_text_bytes {
                    let place = plan.order.iter().position(|made| *made == place);
                    return too_large(plan.schema.field(place.unwrap_or_default()).name());
                }
            }
        }
        for index in plan.columns.clone() {
            let column = &self.columns[index];
            let column_plan = &self.plan.columns[index];
            let value = match extras.filter(|extras| extras.collects(index)) {
                Some(extras) => extras.value(table, index),
                None => &column.value,
            };
            let default = match &column_plan.missing {
                Missing::Default(default) => default.text.len(),
                _ => 0,
            };
            let more = value.len().max(default);
            if column.is_text() && column.text_bytes() + more > self.max_text_bytes {
                return too_large(column_plan.field.name());
            }
        }
        Ok(())
    }
}

#[cold]
#[inline(never)]
fn row_index_overflow(plan: &Plan, table: usize) -> Error {
    Error::RowIndexOverflow {
        table: Arc::clone(&plan.tables[table].name),
    }
}

impl Numbers {
    fn new(plan: &NumberPlan) -> Self {
        match plan {
            NumberPlan::Nothing | NumberPlan::Position { .. } | NumberPlan::OpenPosition(_) => {
                Self::Narrow(Index::default())
            }
            NumberPlan::Key(_) | NumberPlan::OpenKey(_) | NumberPlan::Parent(_) => {
                Self::Wide(Index::default())
            }
            NumberPlan::ElementName => Self::Name(Index::default()),
        }
    }

    fn undo_document(&mut self, rows: usize) {
        match self {
            Self::Narrow(index) => index.undo_document(rows),
            Self::Wide(index) => index.undo_document(rows),
            Self::Name(index) => index.undo_document(rows),
        }
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        match self {
            Self::Narrow(index) => index.finish(),
            Self::Wide(index) => index.finish(),
            Self::Name(index) => index.finish(),
        }
    }

    /// See [`Column::reserve`].
    fn reserve(&mut self, rows: usize) {
        match self {
            Self::Narrow(index) => index.rows = UInt32Builder::with_capacity(rows),
            Self::Wide(index) => index.rows = UInt64Builder::with_capacity(rows),
            // Its text is most likely short, and grows on its own.
            Self::Name(index) => index.rows = StringBuilder::with_capacity(rows, 0),
        }
    }
}

impl<T: ArrowPrimitiveType> Index<PrimitiveBuilder<T>> {
    fn finish(&mut self) -> Result<ArrayRef> {
        self.kept.join(Arc::new(self.rows.finish()))
    }

    fn undo_document(&mut self, rows: usize) {
        let keep = rows - self.kept.rows();
        if self.rows.len() == keep {
            return;
        }
        let all: ArrayRef = Arc::new(self.rows.finish());
        if let Some(copy) = self.kept.cut(&all, keep) {
            self.rows.append_array(copy.as_primitive());
        }
    }
}

impl Index<StringBuilder> {
    fn finish(&mut self) -> Result<ArrayRef> {
        self.kept.join(Arc::new(self.rows.finish()))
    }

    /// See the other `Index::undo_document`.
    fn undo_document(&mut self, rows: usize) {
        let keep = rows - self.kept.rows();
        if self.rows.len() == keep {
            return;
        }
        let all: ArrayRef = Arc::new(self.rows.finish());
        if let Some(copy) = self.kept.cut(&all, keep) {
            let appended = self.rows.append_array(copy.as_string());
            appended.expect("the text fitted in one column before");
        }
    }
}

#[cold]
#[inline(never)]
fn batch_error(table: &TablePlan, reason: &ArrowError) -> ArrowError {
    ArrowError::InvalidArgumentError(format!(
        "Failed to create RecordBatch for table with name {} and XML path {}: {reason}",
        table.name, table.path
    ))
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

    fn open(engine: &mut Engine, name: &[u8]) -> Result<bool> {
        engine.open::<false>(engine.find(name), name)
    }

    fn item(engine: &mut Engine, value: &[u8]) -> Result<bool> {
        open(engine, b"item")?;
        open(engine, b"v")?;
        engine.text::<false>(value, true)?;
        engine.close::<false>()?;
        engine.close::<false>()
    }

    #[test]
    #[cfg(target_pointer_width = "64")] // u32::MAX + 1 needs a 64-bit usize
    fn an_index_past_u32_is_an_error_and_does_not_wrap() {
        // 2^32 real rows are too many for a test, so the counter is moved.
        let mut engine = Engine::new(plan(), usize::MAX, usize::MAX);
        open(&mut engine, b"data").unwrap();

        engine.tables[0].row = u32::MAX as usize;
        item(&mut engine, b"1").unwrap();

        assert_eq!(engine.tables[0].row, u32::MAX as usize + 1);
        let err = item(&mut engine, b"2").unwrap_err();
        assert!(matches!(err, Error::RowIndexOverflow { .. }));
        assert!(err.to_string().contains("items"));
    }

    fn text_plan() -> Arc<Plan> {
        Arc::new(lower(&config_from_yaml!(
            r#"
tables:
  - name: items
    xml_path: /data
    levels: []
    fields:
      - {name: a, xml_path: /data/item/v, data_type: Utf8}
      - {name: n, xml_path: /data/item/n, data_type: Int32, nullable: true}
"#
        )))
    }

    #[test]
    fn a_column_out_of_room_for_text_is_an_error_and_not_a_panic() {
        let mut engine = Engine::new(text_plan(), usize::MAX, usize::MAX);
        engine.max_text_bytes = 10;
        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        item(&mut engine, b"12345678").unwrap();
        // Exactly full is fine.
        item(&mut engine, b"90").unwrap();
        engine.close::<false>().unwrap();
        engine.end_document(0).unwrap();

        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        item(&mut engine, b"").unwrap();
        let err = item(&mut engine, b"x").unwrap_err();
        assert!(
            matches!(&err, Error::ColumnTooLarge { table, field }
                if &**table == "items" && &**field == "a"),
            "{err:?}"
        );
        engine.undo_document();

        // Taking the tables makes room, and the document then fits.
        assert_eq!(engine.take(true).unwrap()["items"].num_rows(), 2);
        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        item(&mut engine, b"x").unwrap();
        engine.close::<false>().unwrap();
        engine.end_document(1).unwrap();
        assert_eq!(engine.finish_documents().unwrap()["items"].num_rows(), 1);
    }

    #[test]
    fn text_kept_from_before_an_undone_document_counts_towards_the_limit() {
        let mut engine = Engine::new(text_plan(), usize::MAX, usize::MAX);
        engine.max_text_bytes = 10;
        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        for _ in 0..4 {
            item(&mut engine, b"12").unwrap();
        }
        engine.end_document(0).unwrap();
        // One small row, so the four before it are kept and not copied.
        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        item(&mut engine, b"1").unwrap();
        engine.undo_document();
        assert_eq!(engine.tables[0].bytes_in_batch, 8);

        engine.begin_document();
        open(&mut engine, b"data").unwrap();
        let err = item(&mut engine, b"345").unwrap_err();
        assert!(matches!(err, Error::ColumnTooLarge { .. }));
    }

    #[test]
    fn lists_and_element_names_count_towards_the_limit_on_text() {
        let list = "<a><v>1</v><v>2</v></a>".repeat(4);
        let cases = [
            (
                "v: {path: v, type: list<string>}",
                list.as_str(),
                "<a><v>3</v><v>4</v></a>",
                "<a><v>3</v><v>45</v></a>",
            ),
            (
                "v: {info: element}",
                "<ab/><ab/><ab/><ab/>",
                "<cd/>",
                "<cde/>",
            ),
        ];
        for (column, start, fits, does_not) in cases {
            let yaml = format!(
                "version: 2-preview\ntables: {{t: {{rows: '/r/*', columns: {{{column}}}}}}}"
            );
            let mapping = crate::mapping::Mapping::from_yaml(&yaml).unwrap();
            let parser = crate::Parser::from_mapping(&mapping).unwrap();
            let plan = Arc::new(crate::lower_v2::lower(&mapping).unwrap());
            let mut engine = Engine::new(plan, usize::MAX, usize::MAX);
            engine.max_text_bytes = 10;
            let mut read = |rows: &str, end: &str| {
                engine.begin_document();
                let result = parser.read_slice(format!("<r>{rows}{end}").as_bytes(), &mut engine);
                match &result {
                    Ok(()) => engine.end_document(0).unwrap(),
                    Err(_) => engine.undo_document(),
                }
                result
            };
            read(start, "</r>").unwrap();
            // Small, so the rows before it are kept and not copied.
            read("<a/>", "</x>").unwrap_err();
            let err = read(does_not, "</r>").unwrap_err();
            assert!(
                matches!(&err, Error::ColumnTooLarge { field, .. } if &**field == "v"),
                "{err:?}"
            );
            read(fits, "</r>").unwrap();
            assert_eq!(engine.finish_documents().unwrap()["t"].num_rows(), 5);
        }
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
        assert!(!engine.close::<false>().unwrap());
        open(&mut engine, b"data").unwrap();
        item(&mut engine, b"1").unwrap();
        engine.close::<false>().unwrap();
        assert!(!engine.close::<false>().unwrap());
        assert_eq!(engine.finish().unwrap()["items"].num_rows(), 1);
    }

    #[test]
    fn nothing_inside_an_unknown_element_is_known() {
        let mut engine = Engine::new(plan(), usize::MAX, usize::MAX);
        open(&mut engine, b"data").unwrap();
        open(&mut engine, b"other").unwrap();
        // The same names as a configured path, but not at that path.
        item(&mut engine, b"1").unwrap();
        assert!(!engine.is_known::<false>());
        engine.close::<false>().unwrap();
        assert!(engine.is_known::<false>());
        assert_eq!(engine.open_elements(), 1);
        assert_eq!(engine.finish().unwrap()["items"].num_rows(), 0);
    }
}
