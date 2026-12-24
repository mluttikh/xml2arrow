//! What the engine does for [`plan::Extras`](crate::plan::Extras).
//!
//! The common steps, in the parent module, come here when a node or a column asks
//! for more than they do. Most configs have nothing of the kind, and the event
//! loop for those is compiled without any of this.

use super::cell::{At, Cell, Refusal};
use super::namespaces::Namespaces;
use super::{Engine, Numbers, row_index_overflow};
use crate::columns::{Column, value_too_large};
use crate::errors::{Error, ParseKind, Result};
use crate::plan::{
    self, Actions, CellRules, Choice, ColumnPlan, From, NodeId, NumberPlan, Plan, Take,
};

pub(super) struct Extras {
    /// Aligned with `Plan::columns`. `None` is a column that the common steps take
    /// care of.
    cells: Vec<Option<Cell>>,
    /// Aligned with [`plan::Extras::counters`].
    counters: Vec<Counter>,
    /// What the elements of the open rows of each table are called, outermost
    /// first. Never fewer than there have been at once, like `Cell::rows`.
    names: Vec<Vec<Vec<u8>>>,
    namespaces: Namespaces,
    /// The number of open rows of each table that has [tracked](Actions::rows)
    /// ones. They lie inside each other.
    open_rows: Vec<usize>,
    /// Columns that take all text inside an element that is open, one entry for
    /// each such element.
    whole: Vec<(usize, At)>,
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

/// The plan and the state, which always exist together.
macro_rules! extras {
    ($engine:ident) => {
        match (&$engine.plan.extras, &mut $engine.extras) {
            (Some(plan), Some(state)) => (&**plan, &mut **state),
            _ => unreachable!("the event loop is chosen by the plan"),
        }
    };
}

// --- Following the document ---

impl Engine {
    #[inline]
    pub fn choice(&self, id: NodeId) -> Option<&Choice> {
        let index = id.as_choice()?;
        self.plan.extras.as_ref()?.choices.get(index)
    }

    /// Whether the reader has to look for declarations of namespaces.
    #[inline]
    pub fn needs_namespaces(&self) -> bool {
        // Inside an element that is not configured no name matters.
        let extras = self.plan.extras.as_ref();
        extras.is_some_and(|plan| !plan.namespaces.is_empty())
            && self.plan.node(self.current).is_some()
    }

    /// The element that opens next declares a namespace.
    pub fn declare_namespace(&mut self, prefix: &[u8], uri: &[u8]) {
        let depth = self.parents.len() + 1;
        let (plan, state) = extras!(self);
        state
            .namespaces
            .declare(depth, prefix, uri, &plan.namespaces);
    }

    /// The declarations of the element that just closed no longer hold.
    #[inline]
    pub(super) fn leave_namespaces(&mut self) {
        let depth = self.parents.len();
        extras!(self).1.namespaces.leave(depth);
    }

    /// The number of the namespace of an element or attribute, if a path names
    /// it. An attribute without a prefix is in none.
    pub fn namespace(&self, prefix: &[u8]) -> Option<usize> {
        let plan = self.plan.extras.as_ref()?;
        let state = self.extras.as_ref()?;
        state.namespaces.find(prefix, &plan.namespaces)
    }

    /// Everything in [`Actions`] for a start tag.
    pub(super) fn start_actions(&mut self, id: NodeId, name: &[u8]) -> Result<()> {
        let depth = self.parents.len();
        let (plan, state) = extras!(self);
        let actions = &plan.actions[id.index()];
        for &(column, scope) in &actions.forgets {
            state.cell(column).forget(scope);
        }
        for &counter in &actions.restarts {
            state.counters[counter].next = 0;
        }
        state.start_rows(actions, &self.plan, name);
        for &take in &actions.takes {
            let (column, at) = (take.column, state.at(take));
            self.columns[column].matched = true;
            let begun = state
                .cell(column)
                .begin_element(at, depth, plan.rules(column));
            if let Err(refusal) = begun {
                return Err(self.refused(column, at, &refusal));
            }
        }
        for &take in &actions.whole {
            state.whole.push((take.column, state.at(take)));
        }
        Ok(())
    }

    pub(super) fn begin_attribute_actions(&mut self, attribute: NodeId) -> Result<()> {
        let depth = self.parents.len();
        let (plan, state) = extras!(self);
        for &take in &plan.actions[attribute.index()].takes {
            let (column, at) = (take.column, state.at(take));
            self.columns[column].matched = true;
            let begun = state
                .cell(column)
                .begin_attribute(at, depth, plan.rules(column));
            if let Err(refusal) = begun {
                return Err(self.refused(column, at, &refusal));
            }
        }
        Ok(())
    }

    pub(super) fn attribute_actions(
        &mut self,
        attribute: NodeId,
        piece: &[u8],
        literal: bool,
    ) -> Result<()> {
        let (plan, state) = extras!(self);
        for &take in &plan.actions[attribute.index()].takes {
            let (column, at) = (take.column, state.at(take));
            let cell = state.cell(column);
            if let Err(refusal) = cell.push(at, piece, literal, plan.rules(column)) {
                return Err(self.refused(column, at, &refusal));
            }
        }
        Ok(())
    }

    /// Text of the current element.
    pub(super) fn text_actions(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let (plan, state) = extras!(self);
        for &take in &plan.actions[self.current.index()].text {
            let (column, at) = (take.column, state.at(take));
            let cell = state.cell(column);
            if let Err(refusal) = cell.push_text(at, piece, literal, plan.rules(column)) {
                return Err(self.refused(column, at, &refusal));
            }
        }
        Ok(())
    }

    /// Text for the columns that take all of it, also where no path leads.
    #[inline]
    pub(super) fn text_whole(&mut self, piece: &[u8], literal: bool) -> Result<()> {
        let (plan, state) = extras!(self);
        for index in 0..state.whole.len() {
            let (column, at) = state.whole[index];
            let cell = state.cell(column);
            if let Err(refusal) = cell.push_text(at, piece, literal, plan.rules(column)) {
                return Err(self.refused(column, at, &refusal));
            }
        }
        Ok(())
    }

    #[inline]
    pub(super) fn is_in_whole(&self) -> bool {
        let extras = self.extras.as_ref();
        extras.is_some_and(|extras| !extras.whole.is_empty())
    }

    /// The columns that take the text there, which is where the document is.
    pub(super) fn readers_in_extras(&self, at: NodeId) -> impl Iterator<Item = usize> {
        let actions = self.plan.extras.as_ref();
        let actions = actions.and_then(|plan| plan.actions.get(at.index()));
        let own = actions.into_iter().flat_map(|actions| &actions.text);
        let whole = self.extras.iter().flat_map(|extras| &extras.whole);
        own.map(|take| take.column)
            .chain(whole.map(|(column, _)| *column))
    }

    /// Everything in [`Actions`] for an end tag, except for the rows. These come
    /// next, with the values that are complete now.
    pub(super) fn end_actions(&mut self, closed: NodeId) {
        let (plan, state) = extras!(self);
        let actions = &plan.actions[closed.index()];
        for &take in &actions.takes {
            let at = state.at(take);
            let rules = plan.rules(take.column);
            state.cell(take.column).end_element(at, rules);
        }
        state
            .whole
            .truncate(state.whole.len() - actions.whole.len());
        // Rows outside this element must not find its values either.
        for &(column, scope) in &actions.forgets {
            state.cell(column).forget(scope);
        }
    }

    /// The element is also a row of other tables, or of one with tracked rows.
    pub(super) fn end_more_rows(&mut self, closed: NodeId) -> Result<()> {
        let more = |engine: &Self, done| {
            let extras = engine.plan.extras.as_ref()?;
            extras.actions[closed.index()].more_rows.get(done).copied()
        };
        let mut done = 0;
        while let Some(table) = more(self, done) {
            self.end_row::<true>(table, closed)?;
            done += 1;
        }
        let (plan, state) = extras!(self);
        let actions = &plan.actions[closed.index()];
        for &table in &actions.more_rows {
            self.tables[table].row += 1;
        }
        for &table in &actions.rows {
            state.open_rows[table] -= 1;
        }
        for &counter in &actions.counts {
            state.counters[counter].open.pop();
        }
        Ok(())
    }

    /// The document is over. Rows that are still open are not written, except for
    /// that of the document, which is the outermost.
    pub(super) fn drop_open_rows(&mut self) {
        let (plan, state) = extras!(self);
        let document = &plan.actions[NodeId::ROOT.index()];
        for &table in &document.rows {
            state.open_rows[table] = 1;
        }
        for &counter in &document.counts {
            state.counters[counter].open.truncate(1);
        }
    }

    #[cold]
    #[inline(never)]
    fn refused(&self, column: usize, at: At, refusal: &Refusal) -> Error {
        let kind = match refusal {
            Refusal::Repeat => ParseKind::DuplicateValue,
            Refusal::Late => ParseKind::LateValue,
        };
        let row = match at {
            At::Row(row) => row,
            At::Outside(_) => 0,
        };
        let cells = self.extras.iter().flat_map(|extras| &extras.cells[column]);
        let value = cells.map(|cell| cell.value(row).0).next();
        self.mid_row_error(column, value.unwrap_or_default(), kind)
    }
}

impl plan::Extras {
    #[inline]
    fn rules(&self, column: usize) -> &CellRules {
        let rules = self.rules[column].as_ref();
        rules.expect("only these columns are in the actions")
    }
}

// --- State ---

impl Extras {
    pub fn new(plan: &Plan) -> Self {
        let (rules, counters) = match &plan.extras {
            Some(extras) => (&extras.rules[..], &extras.counters[..]),
            None => (&[][..], &[][..]),
        };
        let cell = |rules: &Option<CellRules>| Some(Cell::new(rules.as_ref()?.scopes.len()));
        Self {
            cells: rules.iter().map(cell).collect(),
            counters: counters.iter().map(|_| Counter::default()).collect(),
            names: plan.tables.iter().map(|_| Vec::new()).collect(),
            namespaces: Namespaces::default(),
            open_rows: vec![0; plan.tables.len()],
            whole: Vec::new(),
        }
    }

    pub fn begin_document(&mut self, plan: &Plan) {
        let Some(extras) = &plan.extras else { return };
        for cell in self.cells.iter_mut().flatten() {
            cell.begin_document();
        }
        for (counter, plan) in self.counters.iter_mut().zip(&extras.counters) {
            // Keys go on, so that they stay unique in a session.
            if !plan.is_key {
                counter.next = 0;
            }
            counter.before_document = counter.next;
            counter.open.clear();
        }
        self.open_rows.fill(0);
        self.whole.clear();
        self.namespaces.clear();
        // The document itself can be a row.
        self.start_rows(&extras.actions[NodeId::ROOT.index()], plan, b"");
    }

    /// A failed document uses no numbers.
    pub fn undo_document(&mut self) {
        for counter in &mut self.counters {
            counter.next = counter.before_document;
        }
    }

    #[inline]
    fn cell(&mut self, column: usize) -> &mut Cell {
        let cell = self.cells[column].as_mut();
        cell.expect("only these columns are in the actions")
    }

    fn start_rows(&mut self, actions: &Actions, plan: &Plan, name: &[u8]) {
        for &counter in &actions.counts {
            let counter = &mut self.counters[counter];
            counter.open.push(counter.next);
            counter.next += 1;
        }
        for &table in &actions.rows {
            self.open_rows[table] += 1;
            let open = self.open_rows[table];
            let plan = &plan.tables[table];
            if open > 1 {
                for cell in self.cells[plan.columns.clone()].iter_mut().flatten() {
                    cell.make_room(open);
                }
            }
            if plan.numbers.contains(&NumberPlan::ElementName) {
                let names = &mut self.names[table];
                if names.len() < open {
                    names.push(Vec::new());
                }
                names[open - 1].clear();
                names[open - 1].extend_from_slice(name);
            }
        }
    }

    /// Which value of its column something is for.
    #[inline]
    fn at(&self, take: Take) -> At {
        match take.from {
            From::Row(table) => At::Row(self.row(table)),
            From::Outside(scope) => At::Outside(scope),
        }
    }

    /// The innermost open row, counted from the outermost. If the rows are not
    /// tracked there is only one: a place in a row is only met while it is open.
    #[inline]
    fn row(&self, table: usize) -> usize {
        self.open_rows[table].saturating_sub(1)
    }

    // --- Ending a row ---

    /// Whether the column's values are collected here.
    #[inline]
    pub fn collects(&self, column: usize) -> bool {
        self.cells[column].is_some()
    }

    /// The value of the open row so far.
    pub fn value(&self, table: usize, column: usize) -> &[u8] {
        let cell = self.cells[column].as_ref();
        cell.map_or(&[], |cell| cell.value(self.row(table)).0)
    }

    /// The element that is the open row.
    pub fn element_name(&self, table: usize) -> &[u8] {
        &self.names[table][self.row(table)]
    }

    /// Fills in a number that depends on which rows are open, for the one that
    /// `node` is. Returns the length of the text it added.
    pub fn append_number(
        &self,
        plan: &Plan,
        (table, node): (usize, NodeId),
        number: NumberPlan,
        numbers: &mut Numbers,
    ) -> Result<usize> {
        let Some(extras) = &plan.extras else {
            return Ok(0);
        };
        let innermost = |counter: usize| {
            let open = self.counters[counter].open.last();
            *open.expect("checked when the config was loaded")
        };
        match (numbers, number) {
            (Numbers::Wide(index), NumberPlan::OpenKey(counter)) => {
                index.rows.append_value(innermost(counter));
            }
            (Numbers::Wide(index), NumberPlan::Parent(counter)) => {
                // The innermost may be this very element.
                let own = extras.actions[node.index()].counts.contains(&counter);
                let mut around = self.counters[counter].open.iter().rev();
                index
                    .rows
                    .append_option(around.nth(usize::from(own)).copied());
            }
            (Numbers::Narrow(index), NumberPlan::OpenPosition(counter)) => {
                let Ok(row) = u32::try_from(innermost(counter)) else {
                    return Err(row_index_overflow(plan, extras.counters[counter].table));
                };
                index.rows.append_value(row);
            }
            (Numbers::Name(index), NumberPlan::ElementName) => {
                let name = std::str::from_utf8(self.element_name(table))?;
                index.rows.append_value(name);
                return Ok(name.len());
            }
            _ => unreachable!("the builder was made for this plan"),
        }
        Ok(0)
    }

    /// Adds the value of the open row to its column, and returns its length.
    #[inline]
    pub fn end_row(
        &mut self,
        plan: &Plan,
        table: usize,
        index: usize,
        column: &mut Column,
    ) -> Result<usize> {
        let row = self.row(table);
        let (Some(extras), Some(cell)) = (&plan.extras, &mut self.cells[index]) else {
            return Ok(0);
        };
        let (plan, rules) = (&plan.columns[index], extras.rules(index));
        match rules.is_list {
            true => append_list(column, cell, row, plan, rules),
            false => append(column, cell, row, plan, rules),
        }
    }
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
            Ok(has_value) => is_missing = !has_value,
            Err(Error::ParseError { .. }) if rules.invalid_is_missing => is_missing = true,
            Err(error) => return Err(error),
        }
    }
    if is_missing {
        length = column.append_missing(plan)?;
    }
    cell.end_row(row, is_absent);
    Ok(length)
}
