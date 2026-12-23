//! One output column: the value it is collecting for the current row, and the
//! Arrow builder that holds the rows before it.
//!
//! A value can arrive in pieces, because text is split around entities, CDATA
//! sections, comments and child elements. The pieces are gathered as raw bytes
//! and converted once, when the row is complete.

use std::ops::{Add, Mul};
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, ArrowPrimitiveType, BooleanBuilder, Float32Builder, Float64Builder, Int8Builder,
    Int16Builder, Int32Builder, Int64Builder, PrimitiveBuilder, StringBuilder, UInt8Builder,
    UInt16Builder, UInt32Builder, UInt64Builder,
};

use crate::config::DType;
use crate::errors::{Error, ParseKind, Result};
use crate::plan::ColumnPlan;

pub(crate) struct Column {
    values: Values,
    /// The current row's value so far.
    pub value: Vec<u8>,
    /// Whether the row has a value, which may be an empty one: `<![CDATA[]]>`
    /// is a value, `<v/>` is not. A second element after this is a duplicate.
    pub has_value: bool,
    /// Whether the element occurred in the row, with or without text. XML tells
    /// an absent element from an empty one, and so does a `Utf8` column: the
    /// first is null, the second `""`.
    ///
    /// Apart from `has_value`, so that `<v/><v>2</v>` stays legal.
    present: bool,
    /// Whether anything was found for this column in the whole document, for
    /// `error_on_unmatched_fields`. Never reset.
    pub matched: bool,
    /// Set when a piece was refused because of `max_value_bytes`. Reported when
    /// the row is complete.
    too_large: bool,
    /// Whitespace read after the value so far, under `trim_text`. Whether it is
    /// trailing is unknown until the row is complete: if more content follows,
    /// it was inside the value and is put back; if not, it is dropped.
    held_whitespace: Vec<u8>,
}

impl Column {
    pub fn new(plan: &ColumnPlan) -> Self {
        Self {
            values: Values::new(plan.data_type),
            value: Vec::with_capacity(128),
            has_value: false,
            present: false,
            matched: false,
            too_large: false,
            held_whitespace: Vec::new(),
        }
    }

    /// Notes that the column's element occurred in this row.
    #[inline]
    pub fn mark_present(&mut self) {
        self.present = true;
        self.matched = true;
    }

    /// Adds a piece to the current value.
    #[inline]
    pub fn push(&mut self, piece: &[u8], max_value_bytes: usize) {
        self.has_value = true;
        self.matched = true;
        // Refused, not cut short: a value that stops midway is corrupt data.
        if self.value.len() + piece.len() > max_value_bytes {
            self.too_large = true;
            return;
        }
        self.value.extend_from_slice(piece);
    }

    /// `push` under `trim_text`: leaves out the whitespace around the value.
    ///
    /// The XML reader cannot do this, because it sees pieces, not values:
    /// trimming each piece turned `x &amp; y` into `x&y`.
    ///
    /// `literal` is false for text the document spelled out, as CDATA or a
    /// reference. Its whitespace was written on purpose and is kept, even at
    /// the edges.
    pub fn push_trimmed(&mut self, piece: &[u8], literal: bool, max_value_bytes: usize) {
        let (content, trailing) = if literal {
            let piece = if self.value.is_empty() {
                piece.trim_ascii_start()
            } else {
                piece
            };
            piece.split_at(piece.trim_ascii_end().len())
        } else {
            (piece, &[][..])
        };

        if !content.is_empty() {
            if !self.held_whitespace.is_empty() {
                // Taken and handed back, so the buffer keeps its allocation.
                let mut held = std::mem::take(&mut self.held_whitespace);
                self.push(&held, max_value_bytes);
                held.clear();
                self.held_whitespace = held;
            }
            self.push(content, max_value_bytes);
        } else if !literal {
            // An empty CDATA section is a value; blank text is not, so that
            // `<v> </v><v>2</v>` stays legal.
            self.push(content, max_value_bytes);
        }

        // Held whitespace is no part of the value yet, so it must not trip
        // `max_value_bytes`. It is still bounded by it: once past the cap,
        // putting it back would be refused whatever its exact length.
        if self.held_whitespace.len() <= max_value_bytes {
            self.held_whitespace.extend_from_slice(trailing);
        }
    }

    /// Converts the current value, appends it, and starts the next row.
    #[inline]
    pub fn end_row(&mut self, plan: &ColumnPlan, max_value_bytes: usize) -> Result<()> {
        if self.too_large {
            return Err(value_too_large(plan, max_value_bytes));
        }
        let is_missing = !(self.has_value || self.present);
        self.values.append(&self.value, is_missing, plan)?;
        self.value.clear();
        self.has_value = false;
        self.present = false;
        self.held_whitespace.clear();
        Ok(())
    }

    pub fn finish(&mut self) -> ArrayRef {
        self.values.finish()
    }

    /// Makes room for another batch like the last one. Arrow's `finish` leaves
    /// a builder without capacity, so without this every batch would grow every
    /// column from nothing again.
    pub fn reserve(&mut self, rows: usize, bytes: usize) {
        self.values = Values::with_capacity(self.values.data_type(), rows, bytes);
    }
}

/// The Arrow builder, as an enum so that appending needs no dynamic dispatch.
enum Values {
    Boolean(BooleanBuilder),
    Int8(Int8Builder),
    UInt8(UInt8Builder),
    Int16(Int16Builder),
    UInt16(UInt16Builder),
    Int32(Int32Builder),
    UInt32(UInt32Builder),
    Int64(Int64Builder),
    UInt64(UInt64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
}

/// Runs the same expression on whichever builder there is.
macro_rules! each_builder {
    ($values:expr, $builder:ident => $body:expr) => {
        match $values {
            Values::Boolean($builder) => $body,
            Values::Int8($builder) => $body,
            Values::UInt8($builder) => $body,
            Values::Int16($builder) => $body,
            Values::UInt16($builder) => $body,
            Values::Int32($builder) => $body,
            Values::UInt32($builder) => $body,
            Values::Int64($builder) => $body,
            Values::UInt64($builder) => $body,
            Values::Float32($builder) => $body,
            Values::Float64($builder) => $body,
            Values::Utf8($builder) => $body,
        }
    };
}

impl Values {
    fn new(data_type: DType) -> Self {
        // Arrow's own default for a builder of unknown size.
        Self::with_capacity(data_type, 1024, 1024)
    }

    /// `bytes` is for the text of a `Utf8` column; `rows` only covers its
    /// offsets.
    fn with_capacity(data_type: DType, rows: usize, bytes: usize) -> Self {
        match data_type {
            DType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(rows)),
            DType::Int8 => Self::Int8(Int8Builder::with_capacity(rows)),
            DType::UInt8 => Self::UInt8(UInt8Builder::with_capacity(rows)),
            DType::Int16 => Self::Int16(Int16Builder::with_capacity(rows)),
            DType::UInt16 => Self::UInt16(UInt16Builder::with_capacity(rows)),
            DType::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            DType::UInt32 => Self::UInt32(UInt32Builder::with_capacity(rows)),
            DType::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            DType::UInt64 => Self::UInt64(UInt64Builder::with_capacity(rows)),
            DType::Float32 => Self::Float32(Float32Builder::with_capacity(rows)),
            DType::Float64 => Self::Float64(Float64Builder::with_capacity(rows)),
            DType::Utf8 => Self::Utf8(StringBuilder::with_capacity(rows, bytes)),
        }
    }

    fn data_type(&self) -> DType {
        match self {
            Self::Boolean(_) => DType::Boolean,
            Self::Int8(_) => DType::Int8,
            Self::UInt8(_) => DType::UInt8,
            Self::Int16(_) => DType::Int16,
            Self::UInt16(_) => DType::UInt16,
            Self::Int32(_) => DType::Int32,
            Self::UInt32(_) => DType::UInt32,
            Self::Int64(_) => DType::Int64,
            Self::UInt64(_) => DType::UInt64,
            Self::Float32(_) => DType::Float32,
            Self::Float64(_) => DType::Float64,
            Self::Utf8(_) => DType::Utf8,
        }
    }

    fn finish(&mut self) -> ArrayRef {
        each_builder!(self, builder => Arc::new(builder.finish()))
    }

    /// `is_missing` tells an absent element from an empty one, which only
    /// matters to text. To a number or a boolean, nothing but whitespace is no
    /// value either way.
    #[inline]
    fn append(&mut self, value: &[u8], is_missing: bool, plan: &ColumnPlan) -> Result<()> {
        match self {
            Self::Utf8(builder) => {
                if !is_missing {
                    // The only place text is checked to be UTF-8: once per
                    // value, not once per piece.
                    builder.append_value(std::str::from_utf8(value)?);
                } else if plan.nullable {
                    builder.append_null();
                } else {
                    builder.append_value("");
                }
                Ok(())
            }
            Self::Int8(builder) => append_int(builder, value, plan, "i8"),
            Self::UInt8(builder) => append_int(builder, value, plan, "u8"),
            Self::Int16(builder) => append_int(builder, value, plan, "i16"),
            Self::UInt16(builder) => append_int(builder, value, plan, "u16"),
            Self::Int32(builder) => append_int(builder, value, plan, "i32"),
            Self::UInt32(builder) => append_int(builder, value, plan, "u32"),
            Self::Int64(builder) => append_int(builder, value, plan, "i64"),
            Self::UInt64(builder) => append_int(builder, value, plan, "u64"),
            #[allow(clippy::cast_possible_truncation)] // An f32 column scales in f32.
            Self::Float32(builder) => append_float(builder, value, plan, "f32", |x| x as f32),
            Self::Float64(builder) => append_float(builder, value, plan, "f64", |x| x),
            Self::Boolean(builder) => append_bool(builder, value, plan),
        }
    }
}

// --- Conversion ---
//
// Whitespace around a number or boolean is always ignored: data XML is often
// pretty-printed, and `trim_text` does not cover attributes. An error still
// quotes the value as the document has it.

#[inline]
fn append_int<T>(
    builder: &mut PrimitiveBuilder<T>,
    value: &[u8],
    plan: &ColumnPlan,
    type_name: &'static str,
) -> Result<()>
where
    T: ArrowPrimitiveType,
    T::Native: atoi::FromRadix10SignedChecked + FromStr<Err = std::num::ParseIntError>,
{
    let digits = value.trim_ascii();
    if digits.is_empty() {
        if !plan.nullable {
            return Err(missing(plan));
        }
        builder.append_null();
        return Ok(());
    }
    // Not `atoi::atoi`, which reads the longest numeric prefix and drops the
    // rest: "3x" became 3. This one says how many bytes it used. Whatever it
    // does not read completely goes to `str::parse`, for its precise error.
    let number = match atoi::FromRadix10SignedChecked::from_radix_10_signed_checked(digits) {
        (Some(number), used) if used == digits.len() => number,
        _ => std::str::from_utf8(digits)
            .unwrap_or("")
            .parse()
            .map_err(|e: std::num::ParseIntError| invalid_number(plan, value, type_name, &e))?,
    };
    builder.append_value(number);
    Ok(())
}

#[inline]
fn append_float<T>(
    builder: &mut PrimitiveBuilder<T>,
    value: &[u8],
    plan: &ColumnPlan,
    type_name: &'static str,
    cast: impl Fn(f64) -> T::Native,
) -> Result<()>
where
    T: ArrowPrimitiveType,
    T::Native: fast_float2::FastFloat + Mul<Output = T::Native> + Add<Output = T::Native>,
{
    let digits = value.trim_ascii();
    if digits.is_empty() {
        if !plan.nullable {
            return Err(missing(plan));
        }
        builder.append_null();
        return Ok(());
    }
    let mut number: T::Native =
        fast_float2::parse(digits).map_err(|e| invalid_number(plan, value, type_name, &e))?;
    if let Some(scale) = plan.scale {
        number = number * cast(scale);
    }
    if let Some(offset) = plan.offset {
        number = number + cast(offset);
    }
    builder.append_value(number);
    Ok(())
}

#[inline]
fn append_bool(builder: &mut BooleanBuilder, value: &[u8], plan: &ColumnPlan) -> Result<()> {
    let token = value.trim_ascii();
    let is_any = |words: &[&str]| {
        words
            .iter()
            .any(|word| token.eq_ignore_ascii_case(word.as_bytes()))
    };
    if token.is_empty() {
        if !plan.nullable {
            return Err(missing(plan));
        }
        builder.append_null();
    } else if is_any(&["false", "0", "no", "n", "f", "off"]) {
        builder.append_value(false);
    } else if is_any(&["true", "1", "yes", "y", "t", "on"]) {
        builder.append_value(true);
    } else {
        return Err(invalid(plan, value, ParseKind::InvalidBoolean));
    }
    Ok(())
}

// --- Errors ---
//
// Out of line, so that the conversions above stay small. The row and the byte
// position are filled in by the callers that know them.

#[cold]
#[inline(never)]
fn missing(plan: &ColumnPlan) -> Error {
    Error::MissingRequiredField {
        field: Arc::from(plan.field.name().as_str()),
        path: Arc::from(plan.path.as_str()),
        location: Box::default(),
    }
}

#[cold]
#[inline(never)]
fn value_too_large(plan: &ColumnPlan, limit: usize) -> Error {
    Error::ValueTooLarge {
        field: Arc::from(plan.field.name().as_str()),
        path: Arc::from(plan.path.as_str()),
        limit,
        location: Box::default(),
    }
}

#[cold]
#[inline(never)]
fn invalid_number(
    plan: &ColumnPlan,
    value: &[u8],
    type_name: &'static str,
    reason: &dyn std::fmt::Display,
) -> Error {
    let reason = reason.to_string();
    invalid(plan, value, ParseKind::InvalidNumber { type_name, reason })
}

#[cold]
#[inline(never)]
pub(crate) fn invalid(plan: &ColumnPlan, value: &[u8], kind: ParseKind) -> Error {
    Error::ParseError {
        field: Arc::from(plan.field.name().as_str()),
        path: Arc::from(plan.path.as_str()),
        value: String::from_utf8_lossy(value).into_owned(),
        kind,
        location: Box::default(),
    }
}
