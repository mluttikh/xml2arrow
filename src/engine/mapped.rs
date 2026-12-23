//! The engine's steps under the version 2 rules.
//!
//! They have the shape of the version 1 steps in the parent module, and share
//! its tables, batches and sessions. They are methods of their own because the
//! rules differ at every step, and version 1 should not pay for asking which
//! ones apply. The event loop is compiled for one or the other.
//!
//! Which node has something to do is in [`Actions`], next to the tree.

use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Builder, UInt64Builder};

use super::cell::{Cell, Refusal};
use super::{Engine, Index};
use crate::columns::{Column, missing, value_too_large};
use crate::errors::{Error, ParseKind, Result};
use crate::plan::{Actions, CellRules, ColumnPlan, MappedPlan, Missing, NodeId, NumberPlan};

/// What only the version 2 rules need to keep.
pub(super) struct Mapped {
    /// Aligned with `Plan::columns`.
    cells: Vec<Cell>,
    /// Aligned with [`MappedPlan::counters`].
    counters: Vec<Counter>,
    /// The number columns of each table, aligned with `MappedTable::numbers`.
    numbers: Vec<Vec<Numbers>>,
    /// Columns that take all text inside an element that is open, one entry for
    /// each such element.
    whole: Vec<usize>,
    /// Tables that reached a batch limit in the same step as
    /// `Engine::full_table`.
    pub more_full_tables: Vec<usize>,
}

/// Numbers rows from 0, in the order in which they start.
#[derive(Default)]
struct Counter {
    /// For the next row.
    next: u64,
    /// Of the row that is open.
    open: u64,
    /// `next` when the document began.
    before_document: u64,
}

enum Numbers {
    Key(Index<UInt64Builder>),
    Position(Index<UInt32Builder>),
}

impl Mapped {
    pub fn new(plan: &MappedPlan) -> Self {
        let column = |number: &NumberPlan| match plan.counters[number.counter].is_key {
            true => Numbers::Key(Index::default()),
            false => Numbers::Position(Index::default()),
        };
        Self {
            cells: plan
                .rules
                .iter()
                .map(|rules| Cell::new(rules.scopes.len()))
                .collect(),
            counters: plan.counters.iter().map(|_| Counter::default()).collect(),
            numbers: plan
                .tables
                .iter()
                .map(|table| table.numbers.iter().map(column).collect())
                .collect(),
            whole: Vec::new(),
            more_full_tables: Vec::new(),
        }
    }

    pub fn begin_document(&mut self, plan: &MappedPlan) {
        for cell in &mut self.cells {
            cell.begin_document();
        }
        for (counter, plan) in self.counters.iter_mut().zip(&plan.counters) {
            // Keys go on, so that they stay unique in a session.
            if !plan.is_key {
                counter.next = 0;
            }
            counter.before_document = counter.next;
        }
        self.whole.clear();
    }

    /// A failed document uses no numbers.
    pub fn undo_document(&mut self) {
        for counter in &mut self.counters {
            counter.next = counter.before_document;
        }
    }

    pub fn undo_rows(&mut self, table: usize, rows: usize) {
        for numbers in &mut self.numbers[table] {
            match numbers {
                Numbers::Key(index) => index.undo_document(rows),
                Numbers::Position(index) => index.undo_document(rows),
            }
        }
    }

    pub fn finish_numbers(&mut self, table: usize, arrays: &mut Vec<ArrayRef>) -> Result<()> {
        for numbers in &mut self.numbers[table] {
            arrays.push(match numbers {
                Numbers::Key(index) => index.finish()?,
                Numbers::Position(index) => index.finish()?,
            });
        }
        Ok(())
    }

    pub fn reserve_numbers(&mut self, table: usize, rows: usize) {
        for numbers in &mut self.numbers[table] {
            match numbers {
                Numbers::Key(index) => index.rows = UInt64Builder::with_capacity(rows),
                Numbers::Position(index) => index.rows = UInt32Builder::with_capacity(rows),
            }
        }
    }
}

/// The plan and the state, which always exist together.
macro_rules! mapped {
    ($engine:ident) => {
        match (&$engine.plan.mapped, &mut $engine.mapped) {
            (Some(plan), Some(state)) => (&**plan, &mut **state),
            _ => unreachable!("the event loop is chosen by the plan"),
        }
    };
}

impl Engine {
    /// Comes before the first element. The rows of `rows: /` start here.
    pub fn start_document_mapped(&mut self) {
        let (plan, state) = mapped!(self);
        state.start_rows(&plan.actions[NodeId::ROOT.index()]);
    }

    /// The document is complete, or a stop path ended it: also then the rows of
    /// `rows: /` are written, so that a header can be read this way.
    pub fn end_document_mapped(&mut self) -> Result<()> {
        self.end_rows(NodeId::ROOT)
    }

    /// See [`Engine::open`].
    #[inline(always)]
    pub fn open_mapped(&mut self, name: &[u8]) -> Result<bool> {
        let outer = self.current;
        self.parents.push(outer);
        let child = match self.plan.node(outer) {
            Some(node) => {
                let (plan, _) = mapped!(self);
                if let Some(column) = plan.actions[outer.index()].plain {
                    return Err(self.markup_in_plain_text(column, name));
                }
                node.children.get(name)
            }
            None => None,
        };
        let Some(id) = child else {
            self.current = NodeId::UNKNOWN;
            return Ok(false);
        };
        self.current = id;
        let (plan, state) = mapped!(self);
        let actions = &plan.actions[id.index()];
        for &(column, scope) in &actions.forgets {
            state.cells[column].forget(scope);
        }
        for &counter in &actions.restarts {
            state.counters[counter].next = 0;
        }
        state.start_rows(actions);
        for &(column, scope) in &actions.takes {
            self.columns[column].matched = true;
            if let Err(refusal) = state.cells[column].begin_element(scope, &plan.rules[column]) {
                return Err(self.refused(column, &refusal));
            }
        }
        state.whole.extend_from_slice(&actions.whole);
        Ok(!self.plan.nodes[id.index()].attributes.is_empty())
    }

    /// An attribute found with [`Engine::attribute`]. Its value comes next, in
    /// one or more pieces.
    #[inline]
    pub fn begin_attribute_mapped(&mut self, attribute: NodeId) -> Result<()> {
        let (plan, state) = mapped!(self);
        for &(column, scope) in &plan.actions[attribute.index()].takes {
            self.columns[column].matched = true;
            if let Err(refusal) = state.cells[column].begin_attribute(scope, &plan.rules[column]) {
                return Err(self.refused(column, &refusal));
            }
        }
        Ok(())
    }

    #[inline]
    pub fn attribute_value_mapped(
        &mut self,
        attribute: NodeId,
        piece: &[u8],
        literal: bool,
    ) -> Result<()> {
        let (plan, state) = mapped!(self);
        for &(column, _) in &plan.actions[attribute.index()].takes {
            if let Err(refusal) = state.cells[column].push(piece, literal, &plan.rules[column]) {
                return Err(self.refused(column, &refusal));
            }
        }
        Ok(())
    }

    /// See [`Engine::text`].
    #[inline(always)]
    pub fn text_mapped(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let (plan, state) = mapped!(self);
        let own = match plan.actions.get(self.current.index()) {
            Some(actions) => actions.text.as_slice(),
            None => &[],
        };
        for &column in own.iter().chain(&state.whole) {
            if let Err(refusal) = state.cells[column].push_text(piece, literal, &plan.rules[column])
            {
                return Err(self.refused(column, &refusal));
            }
        }
        Ok(())
    }

    /// See [`Engine::close`].
    #[inline(always)]
    pub fn close_mapped(&mut self) -> Result<bool> {
        let Some(parent) = self.parents.pop() else {
            return Ok(false);
        };
        let closed = std::mem::replace(&mut self.current, parent);
        let Some(node) = self.plan.node(closed) else {
            return Ok(false);
        };
        let stops = node.stops;
        let (plan, state) = mapped!(self);
        let actions = &plan.actions[closed.index()];
        state
            .whole
            .truncate(state.whole.len() - actions.whole.len());
        // Rows outside this element must not find its values either.
        for &(column, scope) in &actions.forgets {
            state.cells[column].forget(scope);
        }
        if !actions.rows.is_empty() {
            self.end_rows(closed)?;
        }
        if stops {
            self.end_document_mapped()?;
        }
        Ok(stops)
    }

    /// Whether a reference in the text here would be part of a value.
    #[inline]
    pub fn is_reading_text_mapped(&mut self) -> bool {
        self.first_reader().is_some()
    }

    fn first_reader(&mut self) -> Option<usize> {
        let (plan, state) = mapped!(self);
        let own = plan.actions.get(self.current.index());
        let own = own.and_then(|actions| actions.text.first());
        own.or(state.whole.first()).copied()
    }

    fn end_rows(&mut self, node: NodeId) -> Result<()> {
        // Several tables may have the same `rows`.
        let mut done = 0;
        while let Some(&table) = mapped!(self).0.actions[node.index()].rows.get(done) {
            self.end_row_mapped(table)?;
            done += 1;
        }
        Ok(())
    }

    fn end_row_mapped(&mut self, table: usize) -> Result<()> {
        let table_plan = &self.plan.tables[table];
        if !table_plan.is_structural {
            if self.tables[table].bytes_in_batch > self.max_text_bytes / 2 {
                self.check_text_fits_mapped(table)?;
            }
            let (plan, state) = mapped!(self);
            let number_plans = &plan.tables[table].numbers;
            for (numbers, number_plan) in state.numbers[table].iter_mut().zip(number_plans) {
                let row = state.counters[number_plan.counter].open;
                match numbers {
                    Numbers::Key(index) => index.rows.append_value(row),
                    Numbers::Position(index) => match u32::try_from(row) {
                        Ok(row) => index.rows.append_value(row),
                        Err(_) => {
                            let of = plan.counters[number_plan.counter].table;
                            return Err(self.row_index_overflow(of));
                        }
                    },
                }
            }
            let rows = &mut self.tables[table];
            let mut bytes = 0;
            for index in table_plan.columns.clone() {
                let column_plan = &self.plan.columns[index];
                let (column, cell) = (&mut self.columns[index], &mut state.cells[index]);
                bytes += append(column, cell, column_plan, &plan.rules[index])
                    .map_err(|error| error.with_row(rows.row))?;
            }
            rows.rows_in_batch += 1;
            rows.bytes_in_batch = rows.bytes_in_batch.saturating_add(bytes);
            if rows.rows_in_batch >= self.max_rows_per_batch
                || rows.bytes_in_batch >= self.max_bytes_per_batch
            {
                match self.full_table {
                    None => self.full_table = Some(table),
                    Some(_) => state.more_full_tables.push(table),
                }
            }
        }
        self.tables[table].row += 1;
        Ok(())
    }

    // --- Errors ---

    #[cold]
    #[inline(never)]
    fn refused(&self, column: usize, refusal: &Refusal) -> Error {
        let kind = match refusal {
            Refusal::Repeat => ParseKind::DuplicateValue,
            Refusal::Late => ParseKind::LateValue,
        };
        let mapped = self.mapped.as_ref().expect("only called with cells");
        self.mid_row_error(column, &mapped.cells[column].value, kind)
    }

    #[cold]
    #[inline(never)]
    fn markup_in_plain_text(&self, column: usize, element: &[u8]) -> Error {
        self.mid_row_error(column, element, ParseKind::MarkupInText)
    }

    /// See [`Engine::unresolved_reference`].
    #[cold]
    #[inline(never)]
    pub fn unresolved_reference_mapped(&mut self, name: &[u8]) -> Result<()> {
        match self.first_reader() {
            Some(column) => Err(self.mid_row_error(column, name, ParseKind::UnresolvedEntity)),
            None => Ok(()),
        }
    }

    /// See [`Engine::check_text_fits`].
    #[inline(never)]
    fn check_text_fits_mapped(&self, table: usize) -> Result<()> {
        let (Some(plan), Some(state)) = (&self.plan.mapped, &self.mapped) else {
            return Ok(());
        };
        let table_plan = &self.plan.tables[table];
        for index in table_plan.columns.clone() {
            let column = &self.columns[index];
            let default = match &plan.rules[index].missing {
                Missing::Default(default) => default.text.len(),
                Missing::Null | Missing::Error => 0,
            };
            let more = state.cells[index].value.len().max(default);
            if column.is_text() && column.text_bytes() + more > self.max_text_bytes {
                return Err(Error::ColumnTooLarge {
                    table: Arc::clone(&table_plan.name),
                    field: Arc::from(self.plan.columns[index].field.name().as_str()),
                });
            }
        }
        Ok(())
    }
}

impl Mapped {
    #[inline]
    fn start_rows(&mut self, actions: &Actions) {
        for &counter in &actions.counts {
            let counter = &mut self.counters[counter];
            counter.open = counter.next;
            counter.next += 1;
        }
    }
}

/// Adds the row's value to the column, and returns its length.
#[inline]
fn append(
    column: &mut Column,
    cell: &mut Cell,
    plan: &ColumnPlan,
    rules: &CellRules,
) -> Result<usize> {
    if cell.too_large {
        return Err(value_too_large(plan, rules.max_value_bytes));
    }
    let value = cell.value.as_slice();
    // Text tells an absent element from an empty one, other types do not.
    let is_absent = match rules.is_text {
        true => !cell.is_present(),
        false => value.trim_ascii().is_empty(),
    };
    let mut length = value.len();
    let mut is_missing = is_absent || rules.null_values.iter().any(|null| null == value);
    if !is_missing {
        match column.append(value, plan) {
            Ok(()) => {}
            Err(Error::ParseError { .. }) if rules.invalid_is_missing => is_missing = true,
            Err(error) => return Err(error),
        }
    }
    if is_missing {
        match &rules.missing {
            Missing::Error => return Err(missing(plan)),
            Missing::Null => column.append_null(plan),
            Missing::Default(default) => {
                length = default.text.len();
                column.append(&default.text, &default.plan)?;
            }
        }
    }
    cell.end_row(is_absent);
    Ok(length)
}
