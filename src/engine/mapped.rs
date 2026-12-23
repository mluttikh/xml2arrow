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

use super::cell::{At, Cell, Refusal};
use super::{Engine, Index};
use crate::columns::{Column, missing, value_too_large};
use crate::errors::{Error, ParseKind, Result};
use crate::plan::{
    Actions, CellRules, Choice, ColumnPlan, From, MappedPlan, Missing, NodeId, NumberPlan, Plan,
    Take,
};

/// What only the version 2 rules need to keep.
pub(super) struct Mapped {
    /// Aligned with `Plan::columns`.
    cells: Vec<Cell>,
    /// Aligned with [`MappedPlan::counters`].
    counters: Vec<Counter>,
    /// The number columns of each table, aligned with `MappedTable::numbers`.
    numbers: Vec<Vec<Numbers>>,
    /// The number of open rows of each table. They lie inside each other.
    open_rows: Vec<usize>,
    /// Columns that take all text inside an element that is open, one entry for
    /// each such element.
    whole: Vec<(usize, At)>,
    /// Tables that reached a batch limit in the same step as
    /// `Engine::full_table`.
    pub more_full_tables: Vec<usize>,
}

/// Numbers rows from 0, in the order in which they start.
#[derive(Default)]
struct Counter {
    /// For the next row.
    next: u64,
    /// Of the rows that are open, outermost first.
    open: Vec<u64>,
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
            open_rows: vec![0; plan.tables.len()],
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
            counter.open.clear();
        }
        self.open_rows.fill(0);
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
        state.start_rows(&plan.actions[NodeId::ROOT.index()], &self.plan);
    }

    /// The document is complete, or a stop path ended it: also then the rows of
    /// `rows: /` are written, so that a header can be read this way.
    pub fn end_document_mapped(&mut self) -> Result<()> {
        self.end_rows(NodeId::ROOT)
    }

    /// Where an element called `name` leads. That can be a choice, for which its
    /// attributes have to be looked at first.
    #[inline(always)]
    pub fn find_mapped(&self, name: &[u8]) -> Result<NodeId> {
        let Some(node) = self.plan.node(self.current) else {
            return Ok(NodeId::UNKNOWN);
        };
        let Some(plan) = &self.plan.mapped else {
            return Ok(NodeId::UNKNOWN);
        };
        let actions = &plan.actions[self.current.index()];
        if let Some(column) = actions.plain {
            return Err(self.markup_in_plain_text(column, name));
        }
        Ok(node.children.get(name).unwrap_or(actions.other))
    }

    #[inline]
    pub fn choice_mapped(&self, id: NodeId) -> Option<&Choice> {
        let index = id.as_choice()?;
        self.plan.mapped.as_ref()?.choices.get(index)
    }

    /// An element opens, at a node. Returns whether its attributes are needed;
    /// if so, they come next.
    #[inline(always)]
    pub fn open_mapped(&mut self, id: NodeId) -> Result<bool> {
        self.parents.push(self.current);
        self.current = id;
        let Some(node) = self.plan.node(id) else {
            return Ok(false);
        };
        let depth = self.parents.len();
        let (plan, state) = mapped!(self);
        let actions = &plan.actions[id.index()];
        for &(column, scope) in &actions.forgets {
            state.cells[column].forget(scope);
        }
        for &counter in &actions.restarts {
            state.counters[counter].next = 0;
        }
        if !actions.rows.is_empty() || !actions.counts.is_empty() {
            state.start_rows(actions, &self.plan);
        }
        for &take in &actions.takes {
            let (column, at) = (take.column, state.at(take));
            self.columns[column].matched = true;
            let (cell, rules) = (&mut state.cells[column], &plan.rules[column]);
            if let Err(refusal) = cell.begin_element(at, depth, rules) {
                return Err(self.refused(column, at, &refusal));
            }
        }
        for &take in &actions.whole {
            state.whole.push((take.column, state.at(take)));
        }
        Ok(!node.attributes.is_empty())
    }

    /// An attribute found with [`Engine::attribute`]. Its value comes next, in
    /// one or more pieces.
    #[inline]
    pub fn begin_attribute_mapped(&mut self, attribute: NodeId) -> Result<()> {
        let depth = self.parents.len();
        let (plan, state) = mapped!(self);
        for &take in &plan.actions[attribute.index()].takes {
            let (column, at) = (take.column, state.at(take));
            self.columns[column].matched = true;
            let (cell, rules) = (&mut state.cells[column], &plan.rules[column]);
            if let Err(refusal) = cell.begin_attribute(at, depth, rules) {
                return Err(self.refused(column, at, &refusal));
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
        for &take in &plan.actions[attribute.index()].takes {
            let (column, at) = (take.column, state.at(take));
            let (cell, rules) = (&mut state.cells[column], &plan.rules[column]);
            if let Err(refusal) = cell.push(at, piece, literal, rules) {
                return Err(self.refused(column, at, &refusal));
            }
        }
        Ok(())
    }

    /// See [`Engine::text`].
    #[inline(always)]
    pub fn text_mapped(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let (plan, state) = mapped!(self);
        if let Some(actions) = plan.actions.get(self.current.index()) {
            for &take in &actions.text {
                let (column, at) = (take.column, state.at(take));
                let (cell, rules) = (&mut state.cells[column], &plan.rules[column]);
                if let Err(refusal) = cell.push_text(at, piece, literal, rules) {
                    return Err(self.refused(column, at, &refusal));
                }
            }
        }
        for &(column, at) in &state.whole {
            let (cell, rules) = (&mut state.cells[column], &plan.rules[column]);
            if let Err(refusal) = cell.push_text(at, piece, literal, rules) {
                return Err(self.refused(column, at, &refusal));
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
        for &take in &actions.takes {
            let at = state.at(take);
            state.cells[take.column].end_element(at);
        }
        state
            .whole
            .truncate(state.whole.len() - actions.whole.len());
        // Rows outside this element must not find its values either.
        for &(column, scope) in &actions.forgets {
            state.cells[column].forget(scope);
        }
        if !actions.rows.is_empty() || !actions.counts.is_empty() {
            self.end_rows(closed)?;
        }
        if stops {
            let (plan, state) = mapped!(self);
            state.drop_open_rows(&plan.actions[NodeId::ROOT.index()]);
            self.end_document_mapped()?;
        }
        Ok(stops)
    }

    /// Whether a reference in the text here would be part of a value.
    #[inline]
    pub fn is_reading_text_mapped(&self) -> bool {
        self.first_reader().is_some()
    }

    fn first_reader(&self) -> Option<usize> {
        let own = self.plan.mapped.as_ref()?.actions.get(self.current.index());
        let own = own.and_then(|actions| actions.text.first());
        let whole = || {
            self.mapped
                .as_ref()?
                .whole
                .first()
                .map(|(column, _)| *column)
        };
        own.map(|take| take.column).or_else(whole)
    }

    fn end_rows(&mut self, node: NodeId) -> Result<()> {
        // Several tables may have the same `rows`.
        let mut done = 0;
        while let Some(&table) = mapped!(self).0.actions[node.index()].rows.get(done) {
            self.end_row_mapped(table, node)?;
            done += 1;
        }
        let (plan, state) = mapped!(self);
        let actions = &plan.actions[node.index()];
        for &table in &actions.rows {
            state.open_rows[table] -= 1;
        }
        for &counter in &actions.counts {
            state.counters[counter].open.pop();
        }
        Ok(())
    }

    fn end_row_mapped(&mut self, table: usize, node: NodeId) -> Result<()> {
        let table_plan = &self.plan.tables[table];
        if !table_plan.is_structural {
            if self.tables[table].bytes_in_batch > self.max_text_bytes / 2 {
                self.check_text_fits_mapped(table)?;
            }
            let (plan, state) = mapped!(self);
            let counts = &plan.actions[node.index()].counts;
            let number_plans = &plan.tables[table].numbers;
            for (numbers, number_plan) in state.numbers[table].iter_mut().zip(number_plans) {
                let open = &state.counters[number_plan.counter].open;
                match numbers {
                    Numbers::Key(index) if number_plan.is_parent => {
                        // The innermost may be this very element.
                        let own = usize::from(counts.contains(&number_plan.counter));
                        index
                            .rows
                            .append_option(open.iter().rev().nth(own).copied());
                    }
                    Numbers::Key(index) => index.rows.append_value(innermost(open)),
                    Numbers::Position(index) => match u32::try_from(innermost(open)) {
                        Ok(row) => index.rows.append_value(row),
                        Err(_) => {
                            let of = plan.counters[number_plan.counter].table;
                            return Err(self.row_index_overflow(of));
                        }
                    },
                }
            }
            let rows = &mut self.tables[table];
            let row = state.open_rows[table] - 1;
            let mut bytes = 0;
            for index in table_plan.columns.clone() {
                let column_plan = &self.plan.columns[index];
                let (column, cell) = (&mut self.columns[index], &mut state.cells[index]);
                bytes += append(column, cell, row, column_plan, &plan.rules[index])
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
    fn refused(&self, column: usize, at: At, refusal: &Refusal) -> Error {
        let kind = match refusal {
            Refusal::Repeat => ParseKind::DuplicateValue,
            Refusal::Late => ParseKind::LateValue,
        };
        let mapped = self.mapped.as_ref().expect("only called with cells");
        let row = match at {
            At::Row(row) => row,
            At::Outside(_) => 0,
        };
        let (value, _) = mapped.cells[column].value(row);
        self.mid_row_error(column, value, kind)
    }

    #[cold]
    #[inline(never)]
    fn markup_in_plain_text(&self, column: usize, element: &[u8]) -> Error {
        self.mid_row_error(column, element, ParseKind::MarkupInText)
    }

    /// See [`Engine::unresolved_reference`].
    #[cold]
    #[inline(never)]
    pub fn unresolved_reference_mapped(&self, name: &[u8]) -> Result<()> {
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
            let (value, _) = state.cells[index].value(state.open_rows[table] - 1);
            let more = value.len().max(default);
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
    fn start_rows(&mut self, actions: &Actions, plan: &Plan) {
        for &counter in &actions.counts {
            let counter = &mut self.counters[counter];
            counter.open.push(counter.next);
            counter.next += 1;
        }
        for &table in &actions.rows {
            self.open_rows[table] += 1;
            if self.open_rows[table] > 1 {
                for column in plan.tables[table].columns.clone() {
                    self.cells[column].make_room(self.open_rows[table]);
                }
            }
        }
    }

    /// A stop path ended the document. Rows that are still open are not written,
    /// except for that of the document, which is the outermost.
    fn drop_open_rows(&mut self, document: &Actions) {
        for &table in &document.rows {
            self.open_rows[table] = 1;
        }
        for &counter in &document.counts {
            self.counters[counter].open.truncate(1);
        }
    }

    /// Which value of its column something is for.
    #[inline]
    fn at(&self, take: Take) -> At {
        match take.from {
            // A place in a row is only ever met while one is open.
            From::Row(table) => At::Row(self.open_rows[table] - 1),
            From::Outside(scope) => At::Outside(scope),
        }
    }
}

/// A row only asks for the number of one that it surely lies in.
#[inline]
fn innermost(open: &[u64]) -> u64 {
    *open.last().expect("checked when the config was loaded")
}

/// Adds the row's value to the column, and returns its length.
#[inline]
fn append(
    column: &mut Column,
    cell: &mut Cell,
    row: usize,
    plan: &ColumnPlan,
    rules: &CellRules,
) -> Result<usize> {
    let (value, too_large) = cell.value(row);
    if too_large {
        return Err(value_too_large(plan, rules.max_value_bytes));
    }
    // Text tells an absent element from an empty one, other types do not.
    let is_absent = match rules.is_text {
        true => !cell.is_present(row),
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
    cell.end_row(row, is_absent);
    Ok(length)
}
