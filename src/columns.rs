//! One output column: the value it is collecting for the current row, and the
//! Arrow builder that holds the rows before it.
//!
//! A value can arrive in pieces, because text is split around entities, CDATA
//! sections, comments and child elements. The pieces are gathered as raw bytes
//! and converted once, when the row is complete.

use std::ops::{Add, Mul};
use std::panic::AssertUnwindSafe;
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayBuilder, ArrayData, ArrayRef, ArrowPrimitiveType, AsArray, BooleanBuilder,
    Date32Builder, Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder,
    Int64Builder, ListArray, MutableArrayData, PrimitiveBuilder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
    TimestampSecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder, make_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use arrow::error::ArrowError;

use crate::config::DType;
use crate::errors::{Error, ParseKind, Result};
use crate::mapping::{Scalar, Type, Unit};
use crate::plan::{ColumnPlan, Missing, Whitespace};
use crate::times;

/// The length an Arrow `Utf8` array can address with its `i32` offsets. The
/// builder panics when it is passed.
pub(crate) const MAX_TEXT_BYTES: usize = i32::MAX as usize;

pub(crate) struct Column {
    data_type: Type,
    whitespace: Whitespace,
    values: Values,
    /// The rows before the ones in `values`, after a document was undone.
    kept: Kept,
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
    /// Whether anything was found for this column, for
    /// `error_on_unmatched_fields`. Only undoing a document resets it.
    pub matched: bool,
    /// `matched` as it was when the document began.
    matched_before: bool,
    /// Set when a piece was refused because of `max_value_bytes`. Reported when
    /// the row is complete.
    too_large: bool,
    /// Whitespace read after the value so far, if it is trimmed. Whether it is
    /// trailing is unknown until the row is complete: if more content follows,
    /// it was inside the value and is put back; if not, it is dropped.
    held_whitespace: Vec<u8>,
}

impl Column {
    pub fn new(plan: &ColumnPlan) -> Self {
        Self {
            data_type: plan.data_type,
            whitespace: plan.whitespace,
            values: Values::new(plan.data_type),
            kept: Kept::default(),
            value: Vec::with_capacity(128),
            has_value: false,
            present: false,
            matched: false,
            matched_before: false,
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

    /// Adds a piece to the current value. `literal` is false for text that the
    /// document spelled out, as CDATA or a reference.
    #[inline]
    pub fn push(&mut self, piece: &[u8], literal: bool, max_value_bytes: usize) {
        // Nearly always there is nothing to trim, and nothing held back that this
        // piece would decide about.
        if self.whitespace == Whitespace::Keep
            || has_clean_ends(piece) && self.held_whitespace.is_empty()
        {
            self.add(piece, max_value_bytes);
        } else {
            self.push_trimmed(piece, literal, max_value_bytes);
        }
    }

    /// The first piece of an attribute's value, and nearly always all of it.
    #[inline(always)]
    pub fn push_attribute(&mut self, piece: &[u8], max_value_bytes: usize) {
        if self.whitespace == Whitespace::Keep {
            self.add(piece, max_value_bytes);
        } else {
            // Blank ones are there too.
            self.mark_present();
            self.push(piece, true, max_value_bytes);
        }
    }

    #[inline]
    fn add(&mut self, piece: &[u8], max_value_bytes: usize) {
        self.has_value = true;
        self.matched = true;
        // Refused, not cut short: a value that stops midway is corrupt data.
        if self.value.len() + piece.len() > max_value_bytes {
            self.too_large = true;
            return;
        }
        self.value.extend_from_slice(piece);
    }

    /// `push`, leaving out the whitespace around the value.
    ///
    /// The XML reader cannot do this, because it sees pieces, not values:
    /// trimming each piece turned `x &amp; y` into `x&y`.
    ///
    /// Whitespace that is not `literal` was written on purpose and is kept, even
    /// at the edges, unless it cannot matter to this type of value.
    #[inline(never)]
    fn push_trimmed(&mut self, piece: &[u8], literal: bool, max_value_bytes: usize) {
        let literal = literal || self.whitespace == Whitespace::Ignore;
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
                self.add(&held, max_value_bytes);
                held.clear();
                self.held_whitespace = held;
            }
            self.add(content, max_value_bytes);
        } else if !literal {
            // An empty CDATA section is a value; blank text is not, so that
            // `<v> </v><v>2</v>` stays legal.
            self.add(content, max_value_bytes);
        }

        // Held whitespace is no part of the value yet, so it must not trip
        // `max_value_bytes`. It is still bounded by it: once past the cap,
        // putting it back would be refused whatever its exact length.
        if self.held_whitespace.len() <= max_value_bytes {
            self.held_whitespace.extend_from_slice(trailing);
        }
    }

    /// Converts the current value, appends it, and starts the next row. Returns
    /// false if there was no value, as [`Column::append`] does.
    #[inline]
    pub fn end_row(&mut self, plan: &ColumnPlan, max_value_bytes: usize) -> Result<bool> {
        if self.too_large {
            return Err(value_too_large(plan, max_value_bytes));
        }
        let is_absent = !(self.has_value || self.present);
        let is_done = self.values.append(&self.value, is_absent, plan)?;
        self.value.clear();
        self.has_value = false;
        self.present = false;
        self.held_whitespace.clear();
        Ok(is_done)
    }

    /// Appends a value that was collected elsewhere. Returns false if there is
    /// none in it, and [`Column::append_missing`] has to say what goes there.
    #[inline]
    pub fn append(&mut self, value: &[u8], plan: &ColumnPlan) -> Result<bool> {
        self.values.append(value, false, plan)
    }

    /// Adds a list. `plan` is the column's, so an error is about an item.
    pub fn append_list<'v>(
        &mut self,
        items: impl Iterator<Item = &'v [u8]>,
        plan: &ColumnPlan,
    ) -> Result<()> {
        for item in items {
            if !self.values.append(item, false, plan)? {
                return Err(missing(plan));
            }
        }
        if let Values::List(lists) = &mut self.values {
            let end =
                i32::try_from(lists.items.len()).map_err(|_| too_many_items(lists.items.len()))?;
            lists.ends.push(end);
        }
        Ok(())
    }

    /// Appends what the config says about a missing value, and returns its length.
    #[inline(never)]
    pub fn append_missing(&mut self, plan: &ColumnPlan) -> Result<usize> {
        let (text, plan) = match &plan.missing {
            Missing::Error => return Err(missing(plan)),
            Missing::Null => {
                self.values.append_null();
                return Ok(0);
            }
            Missing::Empty => (&[][..], plan),
            Missing::Default(default) => (&default.text[..], &default.plan),
        };
        self.values.append(text, false, plan)?;
        Ok(text.len())
    }

    pub fn finish(&mut self) -> Result<ArrayRef> {
        self.kept.join(self.values.finish())
    }

    /// Prepares for the next document of a session. The last one may have left
    /// a value behind that no row took, if it stopped early.
    pub fn begin_document(&mut self) {
        self.clear_value();
        self.matched_before = self.matched;
    }

    /// Goes back to the first `rows` rows, and forgets that the document
    /// matched anything.
    pub fn undo_document(&mut self, rows: usize) {
        self.clear_value();
        self.matched = self.matched_before;
        let keep = rows - self.kept.rows();
        if self.values.len() == keep {
            return;
        }
        let all = self.values.finish();
        self.values = Values::new(self.data_type);
        if let Some(copy) = self.kept.cut(&all, keep) {
            self.values.append_array(&copy);
        }
    }

    pub fn clear_value(&mut self) {
        self.value.clear();
        self.has_value = false;
        self.present = false;
        self.too_large = false;
        self.held_whitespace.clear();
    }

    /// The bytes of text in the rows so far; zero if the column holds no text.
    pub fn text_bytes(&self) -> usize {
        self.kept.text_bytes() + self.values.text_bytes()
    }

    pub fn is_text(&self) -> bool {
        let (Type::One(scalar) | Type::List(scalar)) = self.data_type;
        scalar == Scalar::Plain(DType::Utf8)
    }

    /// Makes room for another batch like the last one. Arrow's `finish` leaves
    /// a builder without capacity, so without this every batch would grow every
    /// column from nothing again.
    pub fn reserve(&mut self, rows: usize, bytes: usize) {
        self.values = Values::with_capacity(self.data_type, rows, bytes);
    }
}

#[inline]
fn has_clean_ends(piece: &[u8]) -> bool {
    match piece {
        [first, .., last] => !first.is_ascii_whitespace() && !last.is_ascii_whitespace(),
        [only] => !only.is_ascii_whitespace(),
        [] => false,
    }
}

/// The leading rows of a column that had to be closed off from its builder.
///
/// Arrow's builders cannot drop rows. To undo a document, the builder is
/// finished, the rows before the document are kept here, and a new builder
/// takes over. So documents that parse pay nothing for the ones that do not.
///
/// Nearly always empty, so it is no more than an empty pointer then: every
/// column of every parse has one, and a small document notices.
#[derive(Default)]
pub(crate) struct Kept(Option<Box<Pieces>>);

#[derive(Default)]
struct Pieces {
    /// `dyn Array` does not promise to be unwind safe, and without the promise
    /// `BatchStream` would no longer be. It holds here: arrays never change.
    arrays: AssertUnwindSafe<Vec<ArrayRef>>,
    rows: usize,
    text_bytes: usize,
}

impl Kept {
    pub fn rows(&self) -> usize {
        self.0.as_ref().map_or(0, |pieces| pieces.rows)
    }

    pub fn text_bytes(&self) -> usize {
        self.0.as_ref().map_or(0, |pieces| pieces.text_bytes)
    }

    /// Keeps the first `rows` rows of `array`, or returns them if the caller
    /// should copy them into the new builder instead.
    ///
    /// A piece shares the memory of the whole array, undone rows included. That
    /// is fine as long as they are the smaller part. If they are not, a large
    /// broken document would stay in memory, and copying costs less than
    /// reading that document did.
    pub fn cut(&mut self, array: &ArrayRef, rows: usize) -> Option<ArrayRef> {
        if rows == 0 {
            return None;
        }
        let piece = array.slice(0, rows);
        let text = text_bytes(&piece);
        if array.len() - rows >= rows || text_bytes(array) - text > text {
            return Some(piece);
        }
        let pieces = self.0.get_or_insert_default();
        pieces.rows += rows;
        pieces.text_bytes += text;
        pieces.arrays.push(piece);
        None
    }

    /// All rows as one array, of which `last` are the ones not kept here.
    #[inline]
    pub fn join(&mut self, last: ArrayRef) -> Result<ArrayRef> {
        let Some(pieces) = self.0.take() else {
            return Ok(last);
        };
        let AssertUnwindSafe(mut arrays) = pieces.arrays;
        arrays.push(last);
        // Not `arrow::compute::concat`, which has code of its own for every type
        // there is. That made the Python library almost a megabyte larger, for
        // something that only a session with a failed document needs.
        let rows = arrays.iter().map(Array::len).sum();
        let arrays: Vec<ArrayData> = arrays.iter().map(Array::to_data).collect();
        let mut all = MutableArrayData::new(arrays.iter().collect(), false, rows);
        for (index, array) in arrays.iter().enumerate() {
            all.try_extend(index, 0, array.len())?;
        }
        Ok(make_array(all.freeze()))
    }
}

fn text_bytes(array: &ArrayRef) -> usize {
    if let Some(lists) = array.as_list_opt::<i32>() {
        let ends = lists.value_offsets();
        let (first, last) = (ends[0] as usize, ends[ends.len() - 1] as usize);
        return text_bytes(&lists.values().slice(first, last - first));
    }
    array.as_string_opt::<i32>().map_or(0, |text| {
        let offsets = text.value_offsets();
        (offsets[offsets.len() - 1] - offsets[0]) as usize
    })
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
    // Only version 2 has the ones below.
    Date(Date32Builder),
    Second(TimestampSecondBuilder),
    Millisecond(TimestampMillisecondBuilder),
    Microsecond(TimestampMicrosecondBuilder),
    Nanosecond(TimestampNanosecondBuilder),
    List(Box<Lists>),
}

/// Lists of values. Arrow's own builder has no way to undo or to size its parts.
struct Lists {
    field: FieldRef,
    items: Values,
    /// Where each list ends in `items`. Starts with a 0.
    ends: Vec<i32>,
}

impl Lists {
    fn len(&self) -> usize {
        self.ends.len() - 1
    }

    fn finish(&mut self) -> ListArray {
        let ends = std::mem::replace(&mut self.ends, vec![0]);
        ListArray::new(
            Arc::clone(&self.field),
            OffsetBuffer::new(ends.into()),
            self.items.finish(),
            None,
        )
    }

    fn append_null(&mut self) {
        unreachable!("a list without items is empty, and never null");
    }

    fn append_array(&mut self, lists: &ListArray) {
        let ends = lists.value_offsets();
        let (first, last) = (ends[0], ends[ends.len() - 1]);
        let items = lists
            .values()
            .slice(first as usize, (last - first) as usize);
        self.items.append_array(&items);
        let start = self.ends[self.ends.len() - 1];
        self.ends
            .extend(ends[1..].iter().map(|end| start + end - first));
    }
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
            Values::Date($builder) => $body,
            Values::Second($builder) => $body,
            Values::Millisecond($builder) => $body,
            Values::Microsecond($builder) => $body,
            Values::Nanosecond($builder) => $body,
            Values::List($builder) => $body,
        }
    };
}

impl Values {
    fn new(data_type: Type) -> Self {
        // Arrow's own default for a builder of unknown size.
        Self::with_capacity(data_type, 1024, 1024)
    }

    /// `bytes` is for the text of a `Utf8` column; `rows` only covers its
    /// offsets.
    fn with_capacity(data_type: Type, rows: usize, bytes: usize) -> Self {
        let scalar = match data_type {
            Type::One(scalar) => scalar,
            Type::List(item) => {
                return Self::List(Box::new(Lists {
                    field: Arc::new(Field::new_list_field(scalar_type(item), false)),
                    items: Self::with_capacity(Type::One(item), rows, bytes),
                    ends: vec![0],
                }));
            }
        };
        let plain = match scalar {
            Scalar::Plain(plain) => plain,
            Scalar::Date => return Self::Date(Date32Builder::with_capacity(rows)),
            Scalar::Timestamp(unit) | Scalar::Datetime(unit) => {
                let data_type = scalar_type(scalar);
                macro_rules! times {
                    ($unit:ident, $builder:ident) => {
                        Self::$unit($builder::with_capacity(rows).with_data_type(data_type))
                    };
                }
                return match unit {
                    Unit::Second => times!(Second, TimestampSecondBuilder),
                    Unit::Millisecond => times!(Millisecond, TimestampMillisecondBuilder),
                    Unit::Microsecond => times!(Microsecond, TimestampMicrosecondBuilder),
                    Unit::Nanosecond => times!(Nanosecond, TimestampNanosecondBuilder),
                };
            }
        };
        match plain {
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

    fn text_bytes(&self) -> usize {
        match self {
            Self::Utf8(builder) => builder.values_slice().len(),
            Self::List(lists) => lists.items.text_bytes(),
            _ => 0,
        }
    }

    fn len(&self) -> usize {
        each_builder!(self, builder => builder.len())
    }

    /// Appends rows that came out of a builder of the same type.
    fn append_array(&mut self, array: &ArrayRef) {
        match self {
            Self::Boolean(builder) => builder.append_array(array.as_boolean()),
            Self::Int8(builder) => builder.append_array(array.as_primitive()),
            Self::UInt8(builder) => builder.append_array(array.as_primitive()),
            Self::Int16(builder) => builder.append_array(array.as_primitive()),
            Self::UInt16(builder) => builder.append_array(array.as_primitive()),
            Self::Int32(builder) => builder.append_array(array.as_primitive()),
            Self::UInt32(builder) => builder.append_array(array.as_primitive()),
            Self::Int64(builder) => builder.append_array(array.as_primitive()),
            Self::UInt64(builder) => builder.append_array(array.as_primitive()),
            Self::Float32(builder) => builder.append_array(array.as_primitive()),
            Self::Float64(builder) => builder.append_array(array.as_primitive()),
            Self::Date(builder) => builder.append_array(array.as_primitive()),
            Self::Second(builder) => builder.append_array(array.as_primitive()),
            Self::Millisecond(builder) => builder.append_array(array.as_primitive()),
            Self::Microsecond(builder) => builder.append_array(array.as_primitive()),
            Self::Nanosecond(builder) => builder.append_array(array.as_primitive()),
            Self::List(lists) => lists.append_array(array.as_list()),
            Self::Utf8(builder) => builder
                .append_array(array.as_string())
                .expect("the text fitted in one column before"),
        }
    }

    fn append_null(&mut self) {
        each_builder!(self, builder => builder.append_null());
    }

    fn finish(&mut self) -> ArrayRef {
        each_builder!(self, builder => Arc::new(builder.finish()))
    }

    /// If there is no value, a nullable column gets a null here, where the type is
    /// known. Any other gets nothing yet, and the result is false.
    ///
    /// `is_absent` tells an absent element from an empty one, which only
    /// matters to text. To a number or a boolean, nothing but whitespace is no
    /// value either way.
    #[inline]
    fn append(&mut self, value: &[u8], is_absent: bool, plan: &ColumnPlan) -> Result<bool> {
        match self {
            Self::Utf8(builder) => {
                if !is_absent {
                    // The only place text is checked to be UTF-8: once per
                    // value, not once per piece.
                    builder.append_value(std::str::from_utf8(value)?);
                }
                Ok(!is_absent || append_if_null(plan, || builder.append_null()))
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
            Self::Date(builder) => append_time(builder, value, plan, times::date),
            Self::Second(builder) => append_moment(builder, value, plan, Unit::Second),
            Self::Millisecond(builder) => append_moment(builder, value, plan, Unit::Millisecond),
            Self::Microsecond(builder) => append_moment(builder, value, plan, Unit::Microsecond),
            Self::Nanosecond(builder) => append_moment(builder, value, plan, Unit::Nanosecond),
            // One value is an item. `Column::append_list` ends the list.
            Self::List(lists) => lists.items.append(value, is_absent, plan),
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
) -> Result<bool>
where
    T: ArrowPrimitiveType,
    T::Native: atoi::FromRadix10SignedChecked + FromStr<Err = std::num::ParseIntError>,
{
    let digits = value.trim_ascii();
    if digits.is_empty() {
        return Ok(append_if_null(plan, || builder.append_null()));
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
    Ok(true)
}

#[inline]
fn append_float<T>(
    builder: &mut PrimitiveBuilder<T>,
    value: &[u8],
    plan: &ColumnPlan,
    type_name: &'static str,
    cast: impl Fn(f64) -> T::Native,
) -> Result<bool>
where
    T: ArrowPrimitiveType,
    T::Native: fast_float2::FastFloat + Mul<Output = T::Native> + Add<Output = T::Native>,
{
    let digits = value.trim_ascii();
    if digits.is_empty() {
        return Ok(append_if_null(plan, || builder.append_null()));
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
    Ok(true)
}

/// Returns whether a missing value is null.
#[inline]
fn append_if_null(plan: &ColumnPlan, append: impl FnOnce()) -> bool {
    let is_null = matches!(plan.missing, Missing::Null);
    if is_null {
        append();
    }
    is_null
}

fn append_time<T: ArrowPrimitiveType>(
    builder: &mut PrimitiveBuilder<T>,
    value: &[u8],
    plan: &ColumnPlan,
    read: impl Fn(&[u8]) -> std::result::Result<T::Native, times::Problem>,
) -> Result<bool> {
    let text = value.trim_ascii();
    if text.is_empty() {
        return Ok(append_if_null(plan, || builder.append_null()));
    }
    builder.append_value(read(text).map_err(|problem| invalid_time(plan, value, problem))?);
    Ok(true)
}

fn append_moment<T: ArrowPrimitiveType<Native = i64>>(
    builder: &mut PrimitiveBuilder<T>,
    value: &[u8],
    plan: &ColumnPlan,
    unit: Unit,
) -> Result<bool> {
    let (Type::One(scalar) | Type::List(scalar)) = plan.data_type;
    let utc = matches!(scalar, Scalar::Timestamp(_));
    append_time(builder, value, plan, |text| times::moment(text, unit, utc))
}

#[inline]
fn append_bool(builder: &mut BooleanBuilder, value: &[u8], plan: &ColumnPlan) -> Result<bool> {
    let token = value.trim_ascii();
    let is_any = |words: &[&str]| {
        words
            .iter()
            .any(|word| token.eq_ignore_ascii_case(word.as_bytes()))
    };
    if token.is_empty() {
        return Ok(append_if_null(plan, || builder.append_null()));
    }
    if is_any(&["false", "0", "no", "n", "f", "off"]) {
        builder.append_value(false);
    } else if is_any(&["true", "1", "yes", "y", "t", "on"]) {
        builder.append_value(true);
    } else {
        return Err(invalid(plan, value, ParseKind::InvalidBoolean));
    }
    Ok(true)
}

/// Whether `text` is a value of the type. For checking a config, not for the
/// hot path.
pub(crate) fn converts(scalar: Scalar, text: &str) -> bool {
    let data_type = Type::One(scalar);
    let plan = ColumnPlan {
        field: Arc::new(Field::new("", arrow_type(data_type), false)),
        path: String::new(),
        table: 0,
        data_type,
        missing: Missing::Error,
        whitespace: Whitespace::Keep,
        refuses_markup: false,
        scale: None,
        offset: None,
    };
    let mut values = Values::with_capacity(data_type, 1, text.len());
    matches!(values.append(text.as_bytes(), false, &plan), Ok(true))
}

pub(crate) fn arrow_type(data_type: Type) -> DataType {
    match data_type {
        Type::One(scalar) => scalar_type(scalar),
        Type::List(item) => {
            DataType::List(Arc::new(Field::new_list_field(scalar_type(item), false)))
        }
    }
}

fn scalar_type(scalar: Scalar) -> DataType {
    let unit = |unit| match unit {
        Unit::Second => TimeUnit::Second,
        Unit::Millisecond => TimeUnit::Millisecond,
        Unit::Microsecond => TimeUnit::Microsecond,
        Unit::Nanosecond => TimeUnit::Nanosecond,
    };
    match scalar {
        Scalar::Plain(plain) => plain.as_arrow_type(),
        Scalar::Date => DataType::Date32,
        // Not "UTC", which the arrow crate can only print with an extra feature.
        Scalar::Timestamp(of) => DataType::Timestamp(unit(of), Some("+00:00".into())),
        Scalar::Datetime(of) => DataType::Timestamp(unit(of), None),
    }
}

// --- Errors ---
//
// Out of line, so that the conversions above stay small. The row and the byte
// position are filled in by the callers that know them.

#[cold]
#[inline(never)]
pub(crate) fn missing(plan: &ColumnPlan) -> Error {
    Error::MissingRequiredField {
        field: Arc::from(plan.field.name().as_str()),
        path: Arc::from(plan.path.as_str()),
        location: Box::default(),
    }
}

#[cold]
#[inline(never)]
pub(crate) fn value_too_large(plan: &ColumnPlan, limit: usize) -> Error {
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
fn invalid_time(plan: &ColumnPlan, value: &[u8], problem: times::Problem) -> Error {
    let (Type::One(scalar) | Type::List(scalar)) = plan.data_type;
    let (type_name, reason) = (scalar.to_string(), problem.to_string());
    invalid(plan, value, ParseKind::InvalidTime { type_name, reason })
}

/// Arrow counts the items of all lists in a batch with an `i32`.
#[cold]
#[inline(never)]
fn too_many_items(items: usize) -> Error {
    ArrowError::OffsetOverflowError(items).into()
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    #[test]
    fn lists_are_copied_from_any_part_of_an_array() {
        let item = Scalar::Plain(DType::Utf8);
        let field = Arc::new(Field::new_list_field(scalar_type(item), false));
        let text = Arc::new(StringArray::from(vec!["a", "bb", "ccc", "d"]));
        let ends = OffsetBuffer::new(vec![0, 1, 1, 3, 4].into());
        let all: ArrayRef = Arc::new(ListArray::new(field, ends, text, None));

        let mut values = Values::new(Type::List(item));
        values.append_array(&all.slice(2, 1));
        values.append_array(&all.slice(0, 2));
        assert_eq!((values.len(), values.text_bytes()), (3, 6));
        let copy = values.finish();
        assert_eq!(copy.slice(0, 1).as_ref(), all.slice(2, 1).as_ref());
        assert_eq!(copy.slice(1, 2).as_ref(), all.slice(0, 2).as_ref());
        assert_eq!(text_bytes(&all.slice(2, 2)), 6);
    }

    #[test]
    fn kept_rows_do_not_hold_on_to_a_large_undone_document() {
        let text = |values: &[&str]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };

        // Mostly rows to keep: they stay where they are.
        let mut kept = Kept::default();
        assert!(kept.cut(&text(&["aaaa", "bbbb", "x"]), 2).is_none());
        assert_eq!((kept.rows(), kept.text_bytes()), (2, 8));
        let all = kept.join(text(&["c"])).unwrap();
        assert_eq!(all.as_ref(), text(&["aaaa", "bbbb", "c"]).as_ref());
        // Used up, for the next batch.
        assert_eq!((kept.rows(), kept.text_bytes()), (0, 0));

        // Mostly undone, by the number of rows or by the length of the text.
        assert!(kept.cut(&text(&["aa", "b", "c"]), 1).is_some());
        assert!(kept.cut(&text(&["a", "b", "long text"]), 2).is_some());
        assert!(kept.cut(&text(&["a"]), 0).is_none());
        assert_eq!(kept.rows(), 0);
    }
}
