//! The value a column is collecting, under the version 2 rules.
//!
//! Version 1 keeps this in [`Column`](crate::columns::Column). Here a value can
//! also come from outside the row, and then stays for the rows after it.

use crate::mapping::{OnRepeat, Whitespace};
use crate::plan::CellRules;

/// Which of the places outside the row a value comes from, as an index into
/// [`Cell::scopes`]. `None` is the row itself.
pub(crate) type Scope = Option<usize>;

pub(super) struct Cell {
    pub value: Vec<u8>,
    /// Whether there is a value, which may be an empty one: `<![CDATA[]]>`.
    pub has_value: bool,
    /// Where the value came from, if there is one.
    origin: Scope,
    /// Whether a matching element or attribute occurred in the row.
    present: bool,
    /// One for each element that the column shares with its rows and reads
    /// from, see `Place::shared`.
    scopes: Vec<Outside>,
    /// Where the element or attribute being read is.
    scope: Scope,
    /// The same for the last element, to return to after its attributes.
    element_scope: Scope,
    /// What to do with the text that comes in.
    intake: Intake,
    /// Whether an attribute was read last. If text follows, it is of the element
    /// the attribute is on, which began before it.
    after_attribute: bool,
    /// Whitespace after the value so far. Only part of it if more follows.
    held_whitespace: Vec<u8>,
    /// A piece was refused because of `max_value_bytes`.
    pub too_large: bool,
}

#[derive(Default, Clone)]
struct Outside {
    /// Whether a matching element or attribute occurred.
    present: bool,
    /// Whether a row was written that would have needed the value.
    went_without: bool,
}

#[derive(PartialEq, Eq)]
enum Intake {
    Add,
    /// `on_repeat: first`, and there is a value.
    Skip,
    /// `on_repeat: last`, and there is a value. It goes when the next one turns
    /// out not to be empty.
    Replace,
    /// There is a value from an attribute of this same element, and no second
    /// one is allowed. An error unless the element turns out to be empty.
    Refuse,
}

/// Why a value cannot be taken.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    Repeat,
    Late,
}

impl CellRules {
    /// Whether a value from the one place is there for longer than one from the
    /// other. Both are open, so the one further out ends later.
    fn outlives(&self, one: Scope, other: Scope) -> bool {
        match (one, other) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(one), Some(other)) => self.scopes[one] < self.scopes[other],
        }
    }
}

impl Cell {
    pub fn new(scopes: usize) -> Self {
        Self {
            value: Vec::with_capacity(32),
            has_value: false,
            origin: None,
            present: false,
            scopes: vec![Outside::default(); scopes],
            scope: None,
            element_scope: None,
            intake: Intake::Add,
            after_attribute: false,
            held_whitespace: Vec::new(),
            too_large: false,
        }
    }

    /// A matching element begins.
    #[inline]
    pub fn begin_element(&mut self, scope: Scope, rules: &CellRules) -> Result<(), Refusal> {
        self.element_scope = scope;
        self.begin(scope, rules)
    }

    #[inline]
    fn begin(&mut self, scope: Scope, rules: &CellRules) -> Result<(), Refusal> {
        self.intake = Intake::Add;
        if self.has_value {
            match rules.on_repeat {
                OnRepeat::Error => return Err(Refusal::Repeat),
                // Skipped, a value that lasts longer than the first would be
                // missing in the rows after that.
                OnRepeat::First if rules.outlives(scope, self.origin) => {
                    return Err(Refusal::Repeat);
                }
                OnRepeat::First => self.intake = Intake::Skip,
                OnRepeat::Last => self.intake = Intake::Replace,
            }
        }
        self.held_whitespace.clear();
        self.after_attribute = false;
        self.scope = scope;
        match scope {
            None => self.present = true,
            Some(scope) => {
                let outside = &mut self.scopes[scope];
                // An empty element is a value to text. For other types it is
                // late only if something is in it, which `store` finds out.
                if outside.went_without && rules.is_text {
                    return Err(Refusal::Late);
                }
                outside.present = true;
            }
        }
        Ok(())
    }

    /// A matching attribute begins.
    #[inline]
    pub fn begin_attribute(&mut self, scope: Scope, rules: &CellRules) -> Result<(), Refusal> {
        self.begin(scope, rules)?;
        self.after_attribute = true;
        Ok(())
    }

    /// [`Cell::push`] for the text of an element.
    #[inline]
    pub fn push_text(
        &mut self,
        piece: &[u8],
        literal: bool,
        rules: &CellRules,
    ) -> Result<(), Refusal> {
        if self.after_attribute {
            // `path: [price, price/@value]`. Both in one row are a repeat, but
            // only if both are filled.
            self.after_attribute = false;
            self.held_whitespace.clear();
            self.scope = self.element_scope;
            self.intake = match rules.on_repeat {
                _ if !self.has_value => Intake::Add,
                OnRepeat::Error => Intake::Refuse,
                OnRepeat::First if rules.outlives(self.scope, self.origin) => Intake::Refuse,
                OnRepeat::First => Intake::Skip,
                OnRepeat::Last => Intake::Replace,
            };
        }
        self.push(piece, literal, rules)
    }

    /// A piece of the value. `literal` is false for text that was written as
    /// CDATA or a reference, whose whitespace always counts.
    #[inline]
    pub fn push(&mut self, piece: &[u8], literal: bool, rules: &CellRules) -> Result<(), Refusal> {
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
        self.value.is_empty() || matches!(self.intake, Intake::Replace | Intake::Refuse)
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
        if let Some(scope) = self.scope
            && self.scopes[scope].went_without
        {
            return Err(Refusal::Late);
        }
        if self.intake == Intake::Refuse {
            return Err(Refusal::Repeat);
        }
        if self.intake == Intake::Replace {
            self.intake = Intake::Add;
            self.value.clear();
            self.too_large = false;
        }
        self.has_value = true;
        self.origin = self.scope;
        if content.is_empty() {
            // `<![CDATA[]]>`. The whitespace before it may still be the last.
            return Ok(());
        }
        let length = self.value.len() + self.held_whitespace.len() + content.len();
        // Refused, not cut short: a value that stops midway is corrupt data.
        if length > rules.max_value_bytes {
            self.too_large = true;
            return Ok(());
        }
        self.value.append(&mut self.held_whitespace);
        self.value.extend_from_slice(content);
        Ok(())
    }

    /// Whether the row has a matching element or attribute at all, with or
    /// without text.
    #[inline]
    pub fn is_present(&self) -> bool {
        self.has_value || self.present || self.scopes.iter().any(|outside| outside.present)
    }

    /// Goes on to the next row. A value from outside this one stays.
    ///
    /// `is_absent` says that nothing was found, so that a value that comes later
    /// comes too late. A value that counts as missing for another reason, such
    /// as `null_values`, was there in time.
    #[inline]
    pub fn end_row(&mut self, is_absent: bool) {
        if self.origin.is_none() {
            self.value.clear();
            self.has_value = false;
            self.too_large = false;
        }
        self.present = false;
        if is_absent {
            for outside in &mut self.scopes {
                outside.went_without = true;
            }
        }
    }

    /// The element shared with the row starts or ends. What was found in it is
    /// only for the rows in it. Both times, because rows of another kind can
    /// lie between two of them, and these went without a value for good reason.
    #[inline]
    pub fn forget(&mut self, scope: usize) {
        self.scopes[scope] = Outside::default();
        if self.origin == Some(scope) {
            self.clear_value();
        }
    }

    pub fn begin_document(&mut self) {
        self.clear_value();
        self.present = false;
        self.scopes.fill(Outside::default());
    }

    fn clear_value(&mut self) {
        self.value.clear();
        self.has_value = false;
        self.origin = None;
        self.too_large = false;
    }
}
