//! The values a column is collecting, under the version 2 rules.
//!
//! Version 1 keeps one value, in [`Column`](crate::columns::Column). Here there
//! can be more: rows of one table can lie inside each other, and each open row
//! has its own. A value from outside the rows is shared by all of them.

use crate::mapping::{OnRepeat, Whitespace};
use crate::plan::CellRules;

/// Where a value is for.
#[derive(Debug, Clone, Copy)]
pub(super) enum At {
    /// An open row of the column's table, counted from the outermost.
    Row(usize),
    /// The rows inside an element, as an index into `CellRules::scopes`.
    Outside(usize),
}

pub(super) struct Cell {
    /// For the outermost open row, which is nearly always the only one.
    first: Reading,
    /// For the open rows inside it. Never fewer than there have been at once, so
    /// that the buffers are used again.
    inner: Vec<Reading>,
    outside: Reading,
    /// The scope that the value in `outside` came from.
    origin: usize,
    scopes: Vec<Scope>,
}

/// A value, which arrives in pieces.
#[derive(Default)]
struct Reading {
    value: Vec<u8>,
    /// Whether there is a value, which may be an empty one: `<![CDATA[]]>`.
    has_value: bool,
    /// Whether a matching element or attribute occurred in the row.
    present: bool,
    /// Whether a piece was refused because of `max_value_bytes`.
    too_large: bool,
    /// How deep the matching element lies that is open. 0 if there is none.
    element: usize,
    /// Whether an attribute was read last. If text follows, it is of the same
    /// element.
    after_attribute: bool,
    /// What to do with the text that comes in.
    intake: Intake,
    /// Where the items of a list start in `value`.
    items: Vec<usize>,
    /// Where the value starts: 0, or for a list its last item.
    start: usize,
    /// Whether the open element has its item. An attribute of it comes first.
    has_text_item: bool,
    /// Whitespace after the value so far. Only part of it if more follows.
    held_whitespace: Vec<u8>,
}

/// What is known about an element that is shared with the rows.
#[derive(Default, Clone)]
struct Scope {
    /// Whether a matching element or attribute occurred.
    present: bool,
    /// Whether a row was written that would have needed the value.
    went_without: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum Intake {
    #[default]
    Add,
    /// `on_repeat: first`, and there is a value.
    Skip,
    /// `on_repeat: last`, and there is a value. It goes when the next one turns
    /// out not to be empty.
    Replace,
    /// There is a value from an attribute of this same element, and no second
    /// one is allowed. An error unless the element turns out to be empty.
    RefuseRepeat,
    /// A row went without the value. An error unless it turns out to be empty.
    RefuseLate,
}

/// Why a value cannot be taken.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    Repeat,
    Late,
}

impl Cell {
    pub fn new(scopes: usize) -> Self {
        Self {
            first: Reading::default(),
            inner: Vec::new(),
            outside: Reading::default(),
            origin: 0,
            scopes: vec![Scope::default(); scopes],
        }
    }

    /// Makes sure there is a place for so many open rows.
    pub fn make_room(&mut self, rows: usize) {
        if self.inner.len() + 1 < rows {
            self.inner.resize_with(rows - 1, Reading::default);
        }
    }

    #[inline(always)]
    fn row(&self, row: usize) -> &Reading {
        match row {
            0 => &self.first,
            _ => &self.inner[row - 1],
        }
    }

    #[inline(always)]
    fn row_mut(&mut self, row: usize) -> &mut Reading {
        match row {
            0 => &mut self.first,
            _ => &mut self.inner[row - 1],
        }
    }

    // From here to `is_present` everything runs once or more for each value. As
    // calls, these small steps cost about 4% of a parse.
    #[inline(always)]
    fn reading(&mut self, at: At) -> &mut Reading {
        match at {
            At::Row(row) => self.row_mut(row),
            At::Outside(_) => &mut self.outside,
        }
    }

    // --- Taking values in ---

    /// A matching element begins.
    #[inline(always)]
    pub fn begin_element(
        &mut self,
        at: At,
        depth: usize,
        rules: &CellRules,
    ) -> Result<(), Refusal> {
        // Inside another one, `<title>a<title>b</title>c</title>`, there is no
        // telling which is first and which is last.
        if self.reading(at).element != 0 {
            return Err(Refusal::Repeat);
        }
        if rules.is_list {
            self.reading(at).has_text_item = false;
        } else {
            self.begin(at, rules)?;
        }
        let reading = self.reading(at);
        reading.element = depth;
        reading.after_attribute = false;
        Ok(())
    }

    #[inline(always)]
    pub fn end_element(&mut self, at: At, rules: &CellRules) {
        let reading = self.reading(at);
        reading.element = 0;
        // An empty element is an empty item, not a missing one.
        if rules.is_list && !reading.has_text_item {
            reading.begin_item();
        }
    }

    /// A matching attribute begins, of an element at this depth.
    #[inline]
    pub fn begin_attribute(
        &mut self,
        at: At,
        depth: usize,
        rules: &CellRules,
    ) -> Result<(), Refusal> {
        // Those of the matching element itself come before all of its text.
        let element = self.reading(at).element;
        if element != 0 && element != depth {
            return Err(Refusal::Repeat);
        }
        if rules.is_list {
            self.reading(at).begin_item();
            return Ok(());
        }
        self.begin(at, rules)?;
        self.reading(at).after_attribute = true;
        Ok(())
    }

    #[inline(always)]
    fn begin(&mut self, at: At, rules: &CellRules) -> Result<(), Refusal> {
        if let At::Outside(scope) = at {
            let scope = &mut self.scopes[scope];
            // An empty element is a value to text. For other types it is late
            // only if something is in it.
            if scope.went_without && rules.is_text {
                return Err(Refusal::Late);
            }
            scope.present = true;
        }
        let intake = match self.intake(at, rules) {
            Intake::RefuseRepeat => return Err(Refusal::Repeat),
            intake => intake,
        };
        let reading = self.reading(at);
        reading.present = true;
        reading.intake = intake;
        reading.held_whitespace.clear();
        Ok(())
    }

    /// What `on_repeat` says about a value that begins now.
    #[inline(always)]
    fn intake(&self, at: At, rules: &CellRules) -> Intake {
        let (has_value, lasts_longer) = match at {
            At::Row(row) => (self.row(row).has_value || self.outside.has_value, false),
            At::Outside(scope) => {
                if self.scopes[scope].went_without {
                    return Intake::RefuseLate;
                }
                // Both are open, so the one further out ends later.
                let outlives = || rules.scopes[scope] < rules.scopes[self.origin];
                let has_value = self.outside.has_value;
                (has_value, has_value && outlives())
            }
        };
        match rules.on_repeat {
            _ if !has_value => Intake::Add,
            OnRepeat::Error => Intake::RefuseRepeat,
            // Skipped, it would be missing in the rows after the first value.
            OnRepeat::First if lasts_longer => Intake::RefuseRepeat,
            OnRepeat::First => Intake::Skip,
            OnRepeat::Last => Intake::Replace,
        }
    }

    /// Text of an element. `literal` is false for text that was written as CDATA
    /// or a reference, whose whitespace always counts.
    #[inline(always)]
    pub fn push_text(
        &mut self,
        at: At,
        piece: &[u8],
        literal: bool,
        rules: &CellRules,
    ) -> Result<(), Refusal> {
        if rules.is_list {
            let reading = self.reading(at);
            if !reading.has_text_item {
                reading.begin_item();
                reading.has_text_item = true;
            }
        } else if self.reading(at).after_attribute {
            // `path: [price, price/@value]`. Both in one row are a repeat, but
            // only if both are filled.
            let intake = self.intake(at, rules);
            let reading = self.reading(at);
            reading.after_attribute = false;
            reading.held_whitespace.clear();
            reading.intake = intake;
        }
        self.push(at, piece, literal, rules)
    }

    /// A piece of a value.
    #[inline(always)]
    pub fn push(
        &mut self,
        at: At,
        piece: &[u8],
        literal: bool,
        rules: &CellRules,
    ) -> Result<(), Refusal> {
        let reading = self.reading(at);
        let had_value = reading.has_value;
        reading.push(piece, literal, rules)?;
        // Unless the value is an old one, which nothing was added to.
        let is_new = reading.has_value && (!had_value || reading.intake == Intake::Add);
        if let At::Outside(scope) = at
            && is_new
        {
            self.origin = scope;
        }
        Ok(())
    }

    // --- Simple columns ---
    //
    // What is above comes down to this if `CellRules::is_simple`. Such a column
    // only needs `first`, and of that the value, `has_value`, `present`,
    // `too_large` and `held_whitespace`. The steps above can still take a value
    // in, where the element has more to do. They leave nothing else behind that
    // matters here.

    /// A matching element or attribute begins.
    #[inline(always)]
    pub fn begin_simple(&mut self) -> Result<(), Refusal> {
        let reading = &mut self.first;
        if reading.has_value {
            return Err(Refusal::Repeat);
        }
        reading.present = true;
        reading.held_whitespace.clear();
        Ok(())
    }

    /// See [`Cell::push_text`] and [`Cell::push`].
    #[inline(always)]
    pub fn push_simple(&mut self, piece: &[u8], literal: bool, rules: &CellRules) {
        let reading = &mut self.first;
        // Nearly always there is nothing to trim or to leave out, and nothing
        // held back that this piece would decide about.
        if let [first, .., last] | [first @ last] = piece
            && (rules.whitespace == Whitespace::Keep
                || !first.is_ascii_whitespace() && !last.is_ascii_whitespace())
            && reading.held_whitespace.is_empty()
            && reading.value.len() + piece.len() <= rules.max_value_bytes
        {
            reading.has_value = true;
            reading.value.extend_from_slice(piece);
        } else {
            reading.push_rest(piece, literal, rules);
        }
    }

    /// The value of the open row, or `None` if it is absent, and whether it is
    /// too large.
    #[inline(always)]
    pub fn simple_value(&self, rules: &CellRules) -> (Option<&[u8]>, bool) {
        let reading = &self.first;
        // Text tells an absent element from an empty one, other types do not.
        let is_there = match rules.is_text {
            true => reading.present,
            false => reading.has_value,
        };
        (is_there.then_some(&reading.value), reading.too_large)
    }

    /// The row is written.
    #[inline(always)]
    pub fn end_simple_row(&mut self) {
        let reading = &mut self.first;
        reading.value.clear();
        reading.has_value = false;
        reading.present = false;
        reading.held_whitespace.clear();
    }

    // --- Rows ---

    /// The value of the open row, and whether it is too large.
    #[inline(always)]
    pub fn value(&self, row: usize) -> (&[u8], bool) {
        let own = self.row(row);
        let reading = match !own.has_value && self.outside.has_value {
            true => &self.outside,
            false => own,
        };
        (&reading.value, reading.too_large)
    }

    /// The items of a list, and whether one is too large.
    pub fn items(&self, row: usize) -> (impl Iterator<Item = &[u8]>, bool) {
        let own = self.row(row);
        let ends = own.items.iter().skip(1).copied().chain([own.value.len()]);
        let items = own.items.iter().zip(ends);
        let items = items.map(|(&start, end)| &own.value[start..end]);
        (items, own.too_large)
    }

    /// Whether the row has a matching element or attribute at all, with or
    /// without text.
    #[inline(always)]
    pub fn is_present(&self, row: usize) -> bool {
        self.row(row).present || self.scopes.iter().any(|scope| scope.present)
    }

    /// The row is written. A value from outside it stays.
    ///
    /// `is_absent` says that nothing was found, so that a value that comes later
    /// comes too late. A value that counts as missing for another reason, such
    /// as `null_values`, was there in time.
    #[inline(always)]
    pub fn end_row(&mut self, row: usize, is_absent: bool) {
        self.row_mut(row).reset();
        if is_absent {
            for scope in &mut self.scopes {
                scope.went_without = true;
            }
        }
    }

    /// The element shared with the row starts or ends. What was found in it is
    /// only for the rows in it. Both times, because rows of another kind can
    /// lie between two of them, and these went without a value for good reason.
    #[inline]
    pub fn forget(&mut self, scope: usize) {
        self.scopes[scope] = Scope::default();
        if self.origin == scope {
            self.outside.reset();
        }
    }

    pub fn begin_document(&mut self) {
        self.first.reset();
        for reading in &mut self.inner {
            reading.reset();
        }
        self.outside.reset();
        self.scopes.fill(Scope::default());
    }
}

impl Reading {
    fn reset(&mut self) {
        self.value.clear();
        self.has_value = false;
        self.present = false;
        self.too_large = false;
        self.element = 0;
        self.after_attribute = false;
        self.intake = Intake::Add;
        self.held_whitespace.clear();
        self.items.clear();
        self.start = 0;
        self.has_text_item = false;
    }

    /// What comes in from now on is the next item of the list.
    fn begin_item(&mut self) {
        self.start = self.value.len();
        self.items.push(self.start);
        self.has_value = false;
        self.held_whitespace.clear();
    }

    /// [`Reading::push`] for a simple column, as a call, because it is rare.
    #[inline(never)]
    fn push_rest(&mut self, piece: &[u8], literal: bool, rules: &CellRules) {
        let pushed = self.push(piece, literal, rules);
        debug_assert_eq!(pushed, Ok(()), "a repeat was refused at its start");
    }

    #[inline(always)]
    fn push(&mut self, piece: &[u8], literal: bool, rules: &CellRules) -> Result<(), Refusal> {
        if self.intake == Intake::Skip {
            return Ok(());
        }
        match rules.whitespace {
            _ if !literal => self.store(piece, rules),
            // Only an attribute gives an empty piece here: it is present, but
            // has no value.
            Whitespace::Keep if piece.is_empty() => Ok(()),
            Whitespace::Keep => self.store(piece, rules),
            Whitespace::Trim => self.push_trimmed(piece, rules),
            Whitespace::Collapse => self.push_collapsed(piece, rules),
        }
    }

    /// Whether whitespace at this point is at the start of the value.
    fn is_at_start(&self) -> bool {
        (self.value.len() == self.start || self.intake != Intake::Add)
            && self.held_whitespace.is_empty()
    }

    fn push_trimmed(&mut self, piece: &[u8], rules: &CellRules) -> Result<(), Refusal> {
        let piece = match self.is_at_start() {
            true => piece.trim_ascii_start(),
            false => piece,
        };
        let (content, trailing) = piece.split_at(piece.trim_ascii_end().len());
        if !content.is_empty() {
            self.store(content, rules)?;
        }
        // Past the limit, putting it back is refused whatever its length.
        if self.held_whitespace.len() <= rules.max_value_bytes {
            self.held_whitespace.extend_from_slice(trailing);
        }
        Ok(())
    }

    fn push_collapsed(&mut self, piece: &[u8], rules: &CellRules) -> Result<(), Refusal> {
        for (index, word) in piece.split(u8::is_ascii_whitespace).enumerate() {
            // Between any two parts of the split there was whitespace.
            if index > 0 && !self.is_at_start() && self.held_whitespace.is_empty() {
                self.held_whitespace.push(b' ');
            }
            if !word.is_empty() {
                self.store(word, rules)?;
            }
        }
        Ok(())
    }

    /// Adds what is certainly part of the value.
    #[inline]
    fn store(&mut self, content: &[u8], rules: &CellRules) -> Result<(), Refusal> {
        let is_new = !self.has_value || self.intake != Intake::Add;
        if is_new && !rules.is_text && content.trim_ascii().is_empty() {
            // `<![CDATA[ ]]>` is a text, but not a number. It is only kept
            // because `null_values` are compared with all of the value.
            if self.held_whitespace.len() <= rules.max_value_bytes {
                self.held_whitespace.extend_from_slice(content);
            }
            return Ok(());
        }
        match self.intake {
            Intake::Add | Intake::Skip => {}
            Intake::RefuseRepeat => return Err(Refusal::Repeat),
            Intake::RefuseLate => return Err(Refusal::Late),
            Intake::Replace => {
                self.intake = Intake::Add;
                self.value.clear();
                self.too_large = false;
            }
        }
        self.has_value = true;
        if content.is_empty() {
            // `<![CDATA[]]>`. The whitespace before it may still be the last.
            return Ok(());
        }
        let length = self.value.len() - self.start + self.held_whitespace.len() + content.len();
        // Refused, not cut short: a value that stops midway is corrupt data.
        if length > rules.max_value_bytes {
            self.too_large = true;
            return Ok(());
        }
        self.value.append(&mut self.held_whitespace);
        self.value.extend_from_slice(content);
        Ok(())
    }
}
