//! The engine's steps under the version 2 rules.
//!
//! They have the shape of the version 1 steps in the parent module, and share
//! its tables, batches and sessions. They are methods of their own because the
//! rules differ at every step, and version 1 should not pay for asking which
//! ones apply. The event loop is compiled for one or the other.
//!
//! Which node has something to do is in [`Actions`], next to the tree.

use std::sync::Arc;

use arrow::array::{ArrayBuilder, ArrayRef, AsArray, StringBuilder, UInt32Builder, UInt64Builder};

use super::cell::{At, Cell, Refusal};
use super::namespaces::Namespaces;
use super::{Engine, Index};
use crate::columns::{Column, missing, value_too_large};
use crate::errors::{Error, ParseKind, Result};
use crate::mapping::Info;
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
    /// Where the open rows of each table start, outermost first, if a column
    /// asks for it. Never fewer than there have been at once, like `Cell::rows`.
    starts: Vec<Vec<RowStart>>,
    /// Where the reader is, if a column asks for it.
    here: Position,
    namespaces: Namespaces,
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

/// The start of a tag, or of anything else the reader reads at once.
#[derive(Default, Clone, Copy)]
struct Position {
    byte: u64,
    /// The number of line breaks before it.
    lines: u64,
}

#[derive(Default)]
struct RowStart {
    at: Position,
    name: Vec<u8>,
}

enum Numbers {
    Wide(Index<UInt64Builder>),
    Narrow(Index<UInt32Builder>),
    /// Not a number, but filled in the same way: the name of the row's element.
    Name(Index<StringBuilder>),
}

impl Mapped {
    pub fn new(plan: &MappedPlan) -> Self {
        let column = |number: &NumberPlan| match number {
            NumberPlan::Key(_)
            | NumberPlan::Parent(_)
            | NumberPlan::Info(Info::Line | Info::Byte) => Numbers::Wide(Index::default()),
            NumberPlan::Position(_) | NumberPlan::Info(Info::Document) => {
                Numbers::Narrow(Index::default())
            }
            NumberPlan::Info(Info::Element) => Numbers::Name(Index::default()),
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
            starts: plan.tables.iter().map(|_| Vec::new()).collect(),
            here: Position::default(),
            namespaces: Namespaces::default(),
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
        self.here = Position::default();
        self.namespaces.clear();
    }

    /// The rows since the last document are of this one. In `info: document` that
    /// is only filled in here, because a failed document has no number.
    pub fn end_document(&mut self, plan: &MappedPlan, number: u32, table: usize, rows: usize) {
        for (numbers, plan) in self.numbers[table]
            .iter_mut()
            .zip(&plan.tables[table].numbers)
        {
            if let (Numbers::Narrow(index), NumberPlan::Info(Info::Document)) = (numbers, plan) {
                index.rows.append_value_n(number, rows);
            }
        }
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
                Numbers::Wide(index) => index.undo_document(rows),
                Numbers::Narrow(index) => index.undo_document(rows),
                Numbers::Name(index) => index.undo_document(rows),
            }
        }
    }

    pub fn finish_numbers(
        &mut self,
        plan: &MappedPlan,
        table: usize,
        rows: usize,
        arrays: &mut Vec<ArrayRef>,
    ) -> Result<()> {
        for (numbers, plan) in self.numbers[table]
            .iter_mut()
            .zip(&plan.tables[table].numbers)
        {
            if let (Numbers::Narrow(index), NumberPlan::Info(Info::Document)) =
                (&mut *numbers, plan)
            {
                // Outside a session nothing ends a document. It is the first.
                let filled = index.kept.rows() + index.rows.len();
                index.rows.append_value_n(0, rows - filled);
            }
            arrays.push(match numbers {
                Numbers::Wide(index) => index.finish()?,
                Numbers::Narrow(index) => index.finish()?,
                Numbers::Name(index) => index.finish()?,
            });
        }
        Ok(())
    }

    pub fn reserve_numbers(&mut self, table: usize, rows: usize) {
        for numbers in &mut self.numbers[table] {
            match numbers {
                Numbers::Wide(index) => index.rows = UInt64Builder::with_capacity(rows),
                Numbers::Narrow(index) => index.rows = UInt32Builder::with_capacity(rows),
                // Its text is most likely short, and grows on its own.
                Numbers::Name(index) => index.rows = StringBuilder::with_capacity(rows, 0),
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
        state.start_rows(&plan.actions[NodeId::ROOT.index()], &self.plan, b"");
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
        match node.children.get(name) {
            Some(child) => Ok(child),
            None => self.find_other(name),
        }
    }

    /// Where an element leads whose name no path asks for here.
    fn find_other(&self, name: &[u8]) -> Result<NodeId> {
        let Some(plan) = &self.plan.mapped else {
            return Ok(NodeId::UNKNOWN);
        };
        let actions = &plan.actions[self.current.index()];
        match actions.plain {
            Some(column) => Err(self.markup_in_plain_text(column, name)),
            None => Ok(actions.other),
        }
    }

    #[inline]
    pub fn choice_mapped(&self, id: NodeId) -> Option<&Choice> {
        let index = id.as_choice()?;
        self.plan.mapped.as_ref()?.choices.get(index)
    }

    /// Whether the reader has to say where it is, with [`Engine::set_position`].
    #[inline]
    pub fn tracks_position(&self) -> bool {
        self.plan.tracks_position()
    }

    /// The next step comes from this place in the document.
    pub fn set_position(&mut self, byte: u64, lines: u64) {
        if let Some(state) = &mut self.mapped {
            state.here = Position { byte, lines };
        }
    }

    /// Whether the reader has to look for declarations of namespaces.
    #[inline]
    pub fn needs_namespaces(&self) -> bool {
        // Inside an element that is not configured no name matters.
        let mapped = self.plan.mapped.as_ref();
        mapped.is_some_and(|plan| !plan.namespaces.is_empty()) && self.is_known()
    }

    /// The element that opens next declares a namespace.
    pub fn declare_namespace(&mut self, prefix: &[u8], uri: &[u8]) {
        let depth = self.parents.len() + 1;
        let (plan, state) = mapped!(self);
        state
            .namespaces
            .declare(depth, prefix, uri, &plan.namespaces);
    }

    /// The number of the namespace of an element or attribute, if a path names
    /// it. An attribute without a prefix is in none.
    pub fn namespace(&self, prefix: &[u8]) -> Option<usize> {
        let plan = self.plan.mapped.as_ref()?;
        let state = self.mapped.as_ref()?;
        state.namespaces.find(prefix, &plan.namespaces)
    }

    /// An element opens, at a node. Returns whether its attributes are needed;
    /// if so, they come next.
    #[inline(always)]
    pub fn open_mapped(&mut self, id: NodeId, name: &[u8]) -> Result<bool> {
        self.parents.push(self.current);
        self.current = id;
        let Some(node) = self.plan.node(id) else {
            return Ok(false);
        };
        let has_attributes = !node.attributes.is_empty();
        match node.has_actions {
            true => self.start_actions(id, name)?,
            false => self.begin_simple(id)?,
        }
        Ok(has_attributes)
    }

    /// An element or attribute begins that only simple columns read.
    #[inline(always)]
    fn begin_simple(&mut self, id: NodeId) -> Result<()> {
        let (_, state) = mapped!(self);
        for &column in &*self.plan.nodes[id.index()].present {
            self.columns[column].matched = true;
            if let Err(refusal) = state.cells[column].begin_simple() {
                return Err(self.refused(column, At::Row(0), &refusal));
            }
        }
        Ok(())
    }

    /// Everything in [`Actions`] for a start tag.
    fn start_actions(&mut self, id: NodeId, name: &[u8]) -> Result<()> {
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
            state.start_rows(actions, &self.plan, name);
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
        Ok(())
    }

    /// An attribute whose value is simply what is written, as nearly all are.
    #[inline]
    pub fn plain_attribute_mapped(&mut self, attribute: NodeId, value: &[u8]) -> Result<()> {
        let node = &self.plan.nodes[attribute.index()];
        if node.has_actions {
            self.begin_attribute_mapped(attribute)?;
            return self.attribute_value_mapped(attribute, value, true);
        }
        let (plan, state) = mapped!(self);
        for &column in &*node.present {
            self.columns[column].matched = true;
            let cell = &mut state.cells[column];
            if let Err(refusal) = cell.begin_simple() {
                return Err(self.refused(column, At::Row(0), &refusal));
            }
            cell.push_simple(value, true, &plan.rules[column]);
        }
        Ok(())
    }

    /// An attribute found with [`Engine::attribute`]. Its value comes next, in
    /// one or more pieces.
    #[inline]
    pub fn begin_attribute_mapped(&mut self, attribute: NodeId) -> Result<()> {
        if !self.plan.nodes[attribute.index()].has_actions {
            return self.begin_simple(attribute);
        }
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
        let node = &self.plan.nodes[attribute.index()];
        if !node.has_actions {
            for &column in &*node.present {
                state.cells[column].push_simple(piece, literal, &plan.rules[column]);
            }
            return Ok(());
        }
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
        if let Some(node) = self.plan.node(self.current) {
            for &column in &*node.text {
                state.cells[column].push_simple(piece, literal, &plan.rules[column]);
            }
            if node.has_actions {
                self.text_actions(piece, literal)?;
            }
        }
        // All text inside such an element counts, also where no path leads.
        match self
            .mapped
            .as_ref()
            .is_some_and(|state| !state.whole.is_empty())
        {
            true => self.text_whole(piece, literal),
            false => Ok(()),
        }
    }

    fn text_actions(&mut self, piece: &[u8], literal: bool) -> Result<()> {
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
        Ok(())
    }

    fn text_whole(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let (plan, state) = mapped!(self);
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
        let depth = self.parents.len();
        if let Some(state) = &mut self.mapped {
            state.namespaces.leave(depth);
        }
        let Some(node) = self.plan.node(closed) else {
            return Ok(false);
        };
        let stops = node.stops;
        if node.has_actions {
            self.end_actions(closed)?;
        }
        if stops {
            let (plan, state) = mapped!(self);
            state.drop_open_rows(&plan.actions[NodeId::ROOT.index()]);
            self.end_document_mapped()?;
        }
        Ok(stops)
    }

    /// Everything in [`Actions`] for an end tag.
    fn end_actions(&mut self, closed: NodeId) -> Result<()> {
        let (plan, state) = mapped!(self);
        let actions = &plan.actions[closed.index()];
        for &take in &actions.takes {
            let at = state.at(take);
            state.cells[take.column].end_element(at, &plan.rules[take.column]);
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
        Ok(())
    }

    /// Whether a reference in the text here would be part of a value.
    #[inline]
    pub fn is_reading_text_mapped(&self) -> bool {
        self.first_reader().is_some()
    }

    fn first_reader(&self) -> Option<usize> {
        let index = self.current.index();
        let simple = self.plan.nodes.get(index);
        let simple = simple.and_then(|node| node.text.first()).copied();
        let own = self.plan.mapped.as_ref()?.actions.get(index);
        let own = own.and_then(|actions| actions.text.first());
        let whole = || {
            self.mapped
                .as_ref()?
                .whole
                .first()
                .map(|(column, _)| *column)
        };
        simple.or(own.map(|take| take.column)).or_else(whole)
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
            let row = state.open_rows[table] - 1;
            let mut bytes = 0;
            for (numbers, number_plan) in state.numbers[table].iter_mut().zip(number_plans) {
                match (numbers, *number_plan) {
                    (Numbers::Wide(index), NumberPlan::Key(counter)) => {
                        let open = &state.counters[counter].open;
                        index.rows.append_value(innermost(open));
                    }
                    (Numbers::Wide(index), NumberPlan::Parent(counter)) => {
                        // The innermost may be this very element.
                        let own = usize::from(counts.contains(&counter));
                        let around = state.counters[counter].open.iter().rev().nth(own);
                        index.rows.append_option(around.copied());
                    }
                    (Numbers::Narrow(index), NumberPlan::Position(counter)) => {
                        match u32::try_from(innermost(&state.counters[counter].open)) {
                            Ok(row) => index.rows.append_value(row),
                            Err(_) => {
                                return Err(self.row_index_overflow(plan.counters[counter].table));
                            }
                        }
                    }
                    (Numbers::Wide(index), NumberPlan::Info(info)) => {
                        let at = &state.starts[table][row].at;
                        index.rows.append_value(match info {
                            Info::Byte => at.byte,
                            _ => at.lines + 1,
                        });
                    }
                    (Numbers::Name(index), _) => {
                        let name = std::str::from_utf8(&state.starts[table][row].name)?;
                        index.rows.append_value(name);
                        bytes += name.len();
                    }
                    // `info: document` waits for the end of the document.
                    _ => {}
                }
            }
            let rows = &mut self.tables[table];
            for index in table_plan.columns.clone() {
                let column_plan = &self.plan.columns[index];
                let (column, cell) = (&mut self.columns[index], &mut state.cells[index]);
                let rules = &plan.rules[index];
                let added = if rules.is_simple {
                    append_simple(column, cell, column_plan, rules)
                } else if rules.is_list {
                    append_list(column, cell, row, column_plan, rules)
                } else {
                    append(column, cell, row, column_plan, rules)
                };
                bytes += added.map_err(|error| error.with_row(rows.row))?;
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
        for (place, numbers) in state.numbers[table].iter().enumerate() {
            let Numbers::Name(index) = numbers else {
                continue;
            };
            let more = state.starts[table][state.open_rows[table] - 1].name.len();
            if index.kept.text_bytes() + index.rows.values_slice().len() + more
                > self.max_text_bytes
            {
                let order = &plan.tables[table].order;
                let field = order
                    .iter()
                    .position(|made| *made == place)
                    .unwrap_or_default();
                return Err(Error::ColumnTooLarge {
                    table: Arc::clone(&table_plan.name),
                    field: Arc::from(table_plan.schema.field(field).name().as_str()),
                });
            }
        }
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
    fn start_rows(&mut self, actions: &Actions, plan: &Plan, name: &[u8]) {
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
            if plan
                .mapped
                .as_ref()
                .is_some_and(|plan| plan.tables[table].keeps_start)
            {
                let (starts, row) = (&mut self.starts[table], self.open_rows[table] - 1);
                if starts.len() == row {
                    starts.push(RowStart::default());
                }
                starts[row].at = self.here;
                starts[row].name.clear();
                starts[row].name.extend_from_slice(name);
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

/// Adds the row's items to the column, and returns their length.
fn append_list(
    column: &mut Column,
    cell: &mut Cell,
    row: usize,
    plan: &ColumnPlan,
    rules: &CellRules,
) -> Result<usize> {
    let (items, too_large) = cell.items(row);
    if too_large {
        return Err(value_too_large(plan, rules.max_value_bytes));
    }
    let mut length = 0;
    column.append_list(items.inspect(|item| length += item.len()), plan)?;
    cell.end_row(row, false);
    Ok(length)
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
        length = append_missing(column, plan, rules)?.unwrap_or(length);
    }
    cell.end_row(row, is_absent);
    Ok(length)
}

/// [`append`] for a [simple](CellRules::is_simple) column.
#[inline]
fn append_simple(
    column: &mut Column,
    cell: &mut Cell,
    plan: &ColumnPlan,
    rules: &CellRules,
) -> Result<usize> {
    let (value, too_large) = cell.simple_value(rules);
    if too_large {
        return Err(value_too_large(plan, rules.max_value_bytes));
    }
    let length = match value {
        Some(value) => {
            column.append(value, plan)?;
            value.len()
        }
        None => append_missing(column, plan, rules)?.unwrap_or(0),
    };
    cell.end_simple_row();
    Ok(length)
}

/// Adds what the config says about a missing value. Returns the length of the
/// default, if it is one.
fn append_missing(
    column: &mut Column,
    plan: &ColumnPlan,
    rules: &CellRules,
) -> Result<Option<usize>> {
    match &rules.missing {
        Missing::Error => return Err(missing(plan)),
        Missing::Null => column.append_null(plan),
        Missing::Default(default) => {
            column.append(&default.text, &default.plan)?;
            return Ok(Some(default.text.len()));
        }
    }
    Ok(None)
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
