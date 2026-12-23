//! The version 2 rules a second time, straight from their definitions, to hold
//! the engine against on random configs and documents.
//!
//! The engine reads a document once and remembers as little as it can. Here the
//! whole document is a tree, and every question is answered by searching it.
//! Being slow and simple is the point.

use crate::check::{Reason, check};
use crate::errors::Error;
use crate::mapping::schema::assert_agrees;
use std::fmt::Write;

use super::tests::{outcome_of, show};
use crate::Parser;
use crate::config::DType;
use crate::mapping::{
    Column, Info, Mapping, Missing, Name, OnRepeat, Place, Read, Scalar, Source, Step, Table, Text,
    Type, Whitespace,
};

// --- Documents ---

/// An element with its place in the document. `start` and `end` are moments, in
/// the order in which a reader meets the tags; an attribute has a moment too.
struct Element {
    /// Without its prefix.
    name: &'static str,
    namespace: Option<&'static str>,
    /// The element around it, as a moment in it: its start.
    parent: Option<usize>,
    /// Where its start tag begins.
    byte: usize,
    line: usize,
    start: usize,
    end: usize,
    attributes: Vec<Attribute>,
    /// The text of the element and of those inside it, in order.
    text: Vec<Piece>,
    has_elements: bool,
}

struct Attribute {
    name: &'static str,
    prefix: &'static str,
    namespace: Option<&'static str>,
    value: &'static str,
    at: usize,
}

struct Piece {
    text: &'static str,
    /// False for CDATA.
    literal: bool,
    /// Directly in the element, not in one inside it.
    own: bool,
    at: usize,
}

struct Random(u32);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 8) as usize % limit
    }

    fn one_in(&mut self, chance: usize) -> bool {
        self.below(chance) == 0
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())]
    }
}

struct Writer<'r> {
    random: &'r mut Random,
    xml: String,
    now: usize,
    elements: Vec<Element>,
    /// What the prefixes `""`, `m` and `n` stand for, declared last at the end.
    declared: Vec<(&'static str, &'static str)>,
    /// Whether the document has namespaces and line breaks in its tags.
    is_fancy: bool,
}

impl Writer<'_> {
    fn space(&mut self) {
        if self.is_fancy && self.random.one_in(4) {
            self.xml.push('\n');
        }
    }

    fn namespace(&self, prefix: &str) -> Option<&'static str> {
        let mut declared = self.declared.iter().rev();
        let found = declared.find(|(known, _)| *known == prefix);
        found.map(|(_, uri)| *uri).filter(|uri| !uri.is_empty())
    }

    fn tick(&mut self) -> usize {
        self.now += 1;
        self.now
    }

    /// Writes an element and returns its place in `elements`.
    fn element(&mut self, name: &'static str, parent: Option<usize>, depth: usize) -> usize {
        let start = self.tick();
        let byte = self.xml.len();
        let line = 1 + self.xml.matches('\n').count();
        let outer = self.declared.len();
        // A prefix may only be used where it is declared.
        let is_known = |declared: &[(&str, &str)], prefix: &str| {
            prefix.is_empty() || declared.iter().any(|(known, _)| *known == prefix)
        };
        let mut declarations = String::new();
        if self.is_fancy && (depth == 1 || self.random.one_in(5)) {
            for (prefix, attribute) in [("m", "xmlns:m"), ("n", "xmlns:n"), ("", "xmlns")] {
                if self.random.one_in(2) {
                    let uri = match prefix {
                        "" => self.random.pick(&["u1", "u2", "other", ""]),
                        _ => self.random.pick(&["u1", "u2", "other"]),
                    };
                    self.declared.push((prefix, uri));
                    write!(declarations, " {attribute}='{uri}'").unwrap();
                }
            }
        }
        let prefix = self.random.pick(&["", "", "m", "n"]);
        let prefix = if is_known(&self.declared, prefix) {
            prefix
        } else {
            ""
        };
        let tag = match prefix {
            "" => name.to_string(),
            _ => format!("{prefix}:{name}"),
        };
        write!(self.xml, "<{tag}{declarations}").unwrap();
        self.space();
        let mut attributes = Vec::new();
        for (prefix, name) in [("m", "i"), ("", "i"), ("", "j")] {
            let is_there = self.random.one_in(if prefix.is_empty() { 2 } else { 4 });
            if is_there && is_known(&self.declared, prefix) {
                let value = self
                    .random
                    .pick(&["", "1", "1", "1", "2", " 3 ", "x", "a  b"]);
                let colon = if prefix.is_empty() { "" } else { ":" };
                write!(self.xml, " {prefix}{colon}{name}='{value}'").unwrap();
                self.space();
                attributes.push(Attribute {
                    name,
                    prefix,
                    // Without a prefix it is in no namespace, whatever `xmlns` says.
                    namespace: match prefix {
                        "" => None,
                        _ => self.namespace(prefix),
                    },
                    value,
                    at: self.tick(),
                });
            }
        }
        self.xml.push('>');
        let mut text = Vec::new();
        let mut has_elements = false;
        let children = match depth {
            1 => 2 + self.random.below(4),
            2 | 3 => self.random.below(5),
            _ => self.random.below(2),
        };
        for _ in 0..children {
            if self.is_fancy && self.random.one_in(6) {
                self.xml.push_str("<!--\n<a>-->");
            }
            if depth < 6 && !self.random.one_in(4) {
                let name = self.random.pick(&["a", "b", "c"]);
                let child = self.element(name, Some(start), depth + 1);
                has_elements = true;
                text.extend(self.elements[child].text.iter().map(|piece| Piece {
                    own: false,
                    ..*piece
                }));
            } else {
                let literal = !self.random.one_in(4);
                let piece = self.random.pick(&["1", "2", " 7 ", "x", " ", "p  q", ""]);
                if literal {
                    self.xml.push_str(piece);
                } else {
                    write!(self.xml, "<![CDATA[{piece}]]>").unwrap();
                }
                if !literal || !piece.is_empty() {
                    let at = self.tick();
                    text.push(Piece {
                        text: piece,
                        literal,
                        own: true,
                        at,
                    });
                }
            }
        }
        write!(self.xml, "</{tag}").unwrap();
        self.space();
        self.xml.push('>');
        let end = self.tick();
        let namespace = self.namespace(prefix);
        self.declared.truncate(outer);
        self.elements.push(Element {
            name,
            namespace,
            parent,
            byte,
            line,
            start,
            end,
            attributes,
            text,
            has_elements,
        });
        self.elements.len() - 1
    }
}

// --- Configs ---

fn config(random: &mut Random) -> String {
    let has_namespaces = random.one_in(3);
    let mut yaml = "version: 2-preview\n".to_string();
    if has_namespaces {
        yaml.push_str("options: {namespaces: {m: u1, k: u2}}\n");
    }
    yaml.push_str("tables:\n");
    // Some configs have no wildcards or conditions, some a few, some many.
    let elements: &[&str] = match random.below(4) {
        _ if has_namespaces => &["a", "a", "b", "c", "m:a", "k:b", "*", "**", "b[@m:i='1']"],
        0 => &["a", "b", "c"],
        1 | 2 => &["a", "b", "c", "*", "**", "a[@i='1']", "b[@i='1']"],
        _ => &["a", "*", "**", "a[@i='1']", "b[@j='2']", "*[@i='1']"],
    };
    let attributes: &[&str] = match has_namespaces {
        true => &["i", "j", "m:i"],
        false => &["i", "j"],
    };
    for table in ["t", "u"] {
        let row = |random: &mut Random| {
            let mut path = "/r".to_string();
            for _ in 0..=random.below(3) {
                write!(path, "/{}", random.pick(elements)).unwrap();
            }
            path
        };
        let mut rows = row(random);
        if random.one_in(2) {
            rows = format!("{rows}\", \"{}", row(random));
        } else if random.one_in(12) {
            rows = "/".to_string();
        }
        writeln!(yaml, "  {table}:\n    rows: [\"{rows}\"]\n    columns:").unwrap();
        for column in 0..=random.below(3) {
            let path = |random: &mut Random| {
                let mut path = random
                    .pick(&["", "", "../", "../", "../../", "/r/"])
                    .to_string();
                if random.one_in(8) {
                    // Only for the first kind of row.
                    path = format!("{}/", rows.split('"').next().unwrap());
                    if path == "//" {
                        path = "/".to_string();
                    }
                }
                let steps = random.below(3);
                for _ in 0..steps {
                    write!(path, "{}/", random.pick(elements)).unwrap();
                }
                if steps == 0 || random.one_in(2) {
                    write!(path, "@{}", random.pick(attributes)).unwrap();
                }
                path.trim_end_matches('/').to_string()
            };
            let mut block = match random.below(10) {
                9 => format!(
                    "info: {}",
                    random.pick(&["element", "line", "byte", "document"])
                ),
                0 => format!("key: {}", random.pick(&["t", "u"])),
                1 => format!("position: {}", random.pick(&["t", "u"])),
                2 => format!("position: {}, in: /r", random.pick(&["t", "u"])),
                3 => format!("parent: {}", random.pick(&["t", "u"])),
                4 | 5 => format!("path: [\"{}\", \"{}\"]", path(random), path(random)),
                _ => format!("path: \"{}\"", path(random)),
            };
            if block.starts_with("path") {
                if random.one_in(3) {
                    // Short paths, which find more than one of them.
                    let path =
                        random.pick(&["a", "b", "'*'", "'@i'", "a/@i", "[a, a/@i]", "'**/a'"]);
                    block = format!("path: {path}");
                    block.push_str(random.pick(&[
                        ", type: list<string>",
                        ", type: list<string>, whitespace: keep",
                        ", type: list<int8>",
                    ]));
                    if !path.ends_with("@i") && !path.ends_with("@i'") {
                        block.push_str(random.pick(&[", text: own", ", text: all"]));
                    }
                    writeln!(yaml, "      c{column}: {{{block}}}").unwrap();
                    continue;
                }
                let is_number = random.one_in(3);
                if is_number {
                    block.push_str(", type: int8");
                }
                let repeat = [
                    "",
                    ", on_repeat: first",
                    ", on_repeat: first",
                    ", on_repeat: last",
                ];
                block.push_str(random.pick(&repeat));
                if !block.contains("/@") && !block.contains("\"@") {
                    block.push_str(random.pick(&["", ", text: own", ", text: all"]));
                }
                let missing = ["", ", nullable: true", ", nullable: true", ", default: 9"];
                let missing = random.pick(&missing);
                block.push_str(missing);
                if !missing.is_empty() {
                    if is_number {
                        block.push_str(random.pick(&["", ", on_invalid: missing"]));
                    }
                    block.push_str(random.pick(&["", "", ", null_values: ['2', '']"]));
                }
                if !is_number {
                    let whitespace = ["", ", whitespace: keep", ", whitespace: collapse"];
                    block.push_str(random.pick(&whitespace));
                }
            }
            writeln!(yaml, "      c{column}: {{{block}}}").unwrap();
        }
    }
    yaml
}

// --- The rules ---

/// The document cannot be read with this config.
#[derive(Debug)]
struct Refused;

/// A matching element or attribute, and what it holds.
struct Found {
    at: usize,
    /// The row it belongs to, or `None` if it lies outside the rows.
    row: Option<Row>,
    /// While this lasts, the value is there for rows: the shared element, or
    /// the row itself.
    holder: Row,
    /// `None` if it is empty.
    value: Option<String>,
}

struct Document<'d> {
    elements: &'d [Element],
    end: usize,
}

/// Whether the steps lead to the last of these elements, from the one around the
/// first.
fn leads_to(steps: &[Step], chain: &[&Element]) -> bool {
    match (steps, chain) {
        ([], chain) => chain.is_empty(),
        ([Step::AnyDepth, rest @ ..], chain) => {
            leads_to(rest, chain) || !chain.is_empty() && leads_to(steps, &chain[1..])
        }
        ([Step::Element { .. }, ..], []) => false,
        ([Step::Element { name, condition }, rest @ ..], [element, inner @ ..]) => {
            let is_in = |name: &Name, namespace| {
                let uri = name.namespace.as_deref();
                uri.is_none() || uri == namespace
            };
            name.as_ref()
                .is_none_or(|name| name.local == element.name && is_in(name, element.namespace))
                && condition.as_ref().is_none_or(|condition| {
                    let is_meant = |a: &&Attribute| {
                        condition.attribute.local == a.name
                            && is_in(&condition.attribute, a.namespace)
                    };
                    let meant: Vec<_> = element.attributes.iter().filter(is_meant).collect();
                    // The one without a prefix, or else the first.
                    let exact = meant.iter().find(|a| a.prefix.is_empty()).or(meant.first());
                    exact.is_some_and(|a| a.value == condition.value)
                })
                && leads_to(rest, inner)
        }
    }
}

/// One row, or any other element, as the moments at which it starts and ends.
type Row = (usize, usize);

impl Document<'_> {
    /// The elements from the outermost to this one.
    fn chain<'s>(&'s self, element: &'s Element) -> Vec<&'s Element> {
        let mut chain = vec![element];
        while let Some(parent) = chain[0].parent {
            let parent = self.elements.iter().find(|e| e.start == parent);
            chain.insert(0, parent.unwrap());
        }
        chain
    }

    /// In the order in which they end.
    fn rows(&self, table: &Table) -> Vec<Row> {
        let mut rows: Vec<Row> = Vec::new();
        for element in self.elements {
            let chain = self.chain(element);
            if table.rows.iter().any(|rows| leads_to(&rows.steps, &chain)) {
                rows.push((element.start, element.end));
            }
        }
        if table.rows.iter().any(|rows| rows.steps.is_empty()) {
            rows.push((0, self.end));
        }
        rows.sort_by_key(|row| row.1);
        rows
    }

    /// The number of the row of `table` that `row` is or lies in, counted from
    /// `since`.
    fn number(&self, table: &Table, row: Row, since: usize) -> String {
        let rows = self.rows(table);
        let around = innermost(&rows, |of| of.0 <= row.0 && row.1 <= of.1).unwrap();
        let before = rows.iter().filter(|of| of.0 >= since && of.0 < around.0);
        before.count().to_string()
    }

    /// The number of the nearest row of `table` around `row`.
    fn parent(&self, table: &Table, row: Row) -> String {
        let rows = self.rows(table);
        let Some(around) = innermost(&rows, |of| of.0 < row.0 && row.1 < of.1) else {
            return "~".to_string();
        };
        let before = rows.iter().filter(|of| of.0 < around.0);
        before.count().to_string()
    }

    /// The element so many steps down the chain, or the document.
    fn at_depth(&self, chain: &[&Element], depth: usize) -> Row {
        match depth {
            0 => (0, self.end),
            _ => (chain[depth - 1].start, chain[depth - 1].end),
        }
    }

    /// Whether `place` leads to the last element of `chain`, and if so for which
    /// rows its value is.
    fn holder(
        &self,
        table: &Table,
        rows: &[Row],
        place: &Place,
        chain: &[&Element],
    ) -> Option<Row> {
        if let Some(shared) = place.shared {
            // There is no `**` in the shared part, so its length is known.
            return leads_to(&place.steps, chain).then(|| self.at_depth(chain, shared));
        }
        // From the innermost row, which has to be of the right kind.
        let element = chain[chain.len() - 1];
        let row = innermost(rows, |row| row.0 <= element.start && element.end <= row.1)?;
        let above = chain.iter().filter(|e| e.start <= row.0).count();
        let steps = &table.rows[place.row.unwrap()].steps;
        let is_right_kind = leads_to(steps, &chain[..above]);
        let is_there = leads_to(&place.steps[steps.len()..], &chain[above..]);
        (is_right_kind && is_there).then_some(row)
    }

    fn found(&self, table: &Table, read: &Read, rows: &[Row]) -> Result<Vec<Found>, Refused> {
        let mut all: Vec<Found> = Vec::new();
        // Elements whose text is read, with the row they are for.
        let mut read_elements: Vec<(Row, Option<Row>)> = Vec::new();
        let mut attributes_in: Vec<(Row, Option<Row>)> = Vec::new();
        for element in self.elements {
            let chain = self.chain(element);
            // Several places can be the same element or attribute. It is there
            // for the longest of their times.
            let longest = |attribute: Option<&Attribute>| {
                let same = |place: &&Place| match (&place.attribute, attribute) {
                    (Some(name), Some(a)) => {
                        let uri = name.namespace.as_deref();
                        name.local == a.name && (uri.is_none() || uri == a.namespace)
                    }
                    (None, None) => true,
                    _ => false,
                };
                let places = read.places.iter().filter(same);
                let held = places.filter_map(|place| {
                    let holder = self.holder(table, rows, place, &chain)?;
                    Some((holder, place.shared.is_none().then_some(holder)))
                });
                held.min_by_key(|(holder, _)| holder.0)
            };
            let moments = (element.start, element.end);
            for attribute in &element.attributes {
                if let Some((holder, row)) = longest(Some(attribute)) {
                    attributes_in.push((moments, row));
                    all.push(Found {
                        at: attribute.at,
                        row,
                        holder,
                        value: value_of(&[(attribute.value, true)], read),
                    });
                }
            }
            if let Some((holder, row)) = longest(None) {
                if read.text == Text::Plain && element.has_elements {
                    return Err(Refused);
                }
                read_elements.push((moments, row));
                let counts = |piece: &&Piece| piece.own || read.text == Text::All;
                let pieces: Vec<&Piece> = element.text.iter().filter(counts).collect();
                let texts: Vec<_> = pieces.iter().map(|p| (p.text, p.literal)).collect();
                let value = value_of(&texts, read);
                // The text comes after an attribute of the same element. If
                // there is none, there is nothing to come second.
                let at = match &value {
                    Some(_) => pieces[0].at,
                    // An empty item of a list comes after the attributes too.
                    None if matches!(read.data_type, Type::List(_)) => element.end,
                    None => element.start,
                };
                all.push(Found {
                    at,
                    row,
                    holder,
                    value,
                });
            }
        }
        // Inside an element that is read there cannot be anything else for the
        // same row. Its own attributes are not inside it.
        for (outer, row) in &read_elements {
            let is_inside = |(inner, of): &(Row, Option<Row>)| {
                of == row && outer.0 < inner.0 && inner.1 < outer.1
            };
            if read_elements.iter().chain(&attributes_in).any(is_inside) {
                return Err(Refused);
            }
        }
        all.sort_by_key(|found| found.at);
        Ok(all)
    }

    fn column(&self, table: &Table, read: &Read, rows: &[Row]) -> Result<Vec<String>, Refused> {
        let is_text = read.data_type == Type::One(Scalar::Plain(DType::Utf8));
        let all = self.found(table, read, rows)?;
        if let Type::List(item) = read.data_type {
            let is_text = item == Scalar::Plain(DType::Utf8);
            let list = |row: &Row| {
                let items = all.iter().filter(|found| found.row == Some(*row));
                let items = items.map(|found| match found.value.as_deref() {
                    value if is_text => Ok(value.unwrap_or_default().to_string()),
                    Some(value) => match value.trim().parse::<i8>() {
                        Ok(number) => Ok(number.to_string()),
                        Err(_) => Err(Refused),
                    },
                    None => Err(Refused),
                });
                let items: Result<Vec<String>, Refused> = items.collect();
                Ok(format!("[{}]", items?.join(", ")))
            };
            return rows.iter().map(list).collect();
        }

        // A second one while the first is still there.
        let mut taken: Vec<&Found> = Vec::new();
        for second in &all {
            let mut before = taken.iter().rev();
            let first = before.find(|first| {
                let is_there = first.row.is_none() || first.row == second.row;
                first.value.is_some() && is_there && second.at < first.holder.1
            });
            match (first, read.on_repeat) {
                (None, _) | (_, OnRepeat::Last) => taken.push(second),
                (Some(_), OnRepeat::Error) => return Err(Refused),
                // Which value would rows after the first one's time get?
                (Some(first), OnRepeat::First) if second.holder.1 > first.holder.1 => {
                    return Err(Refused);
                }
                (Some(_), OnRepeat::First) => {}
            }
        }

        let mut cells = Vec::new();
        for row in rows {
            let there: Vec<&Found> = all
                .iter()
                .filter(|found| match found.row {
                    Some(of) => of == *row,
                    None => found.at < row.1 && found.holder.1 >= row.1,
                })
                .collect();
            let mut values = there.iter().filter_map(|found| found.value.as_deref());
            let value = match read.on_repeat {
                OnRepeat::Error | OnRepeat::First => values.next(),
                OnRepeat::Last => values.next_back(),
            };
            let value = value.or((is_text && !there.is_empty()).then_some(""));
            if value.is_none() {
                // Anything that could have been the value, had it come earlier.
                let too_late = |found: &Found| {
                    let holder = found.holder;
                    let was_open = holder.0 <= row.0 && row.1 <= holder.1;
                    let is_late = found.row.is_none() && found.at > row.1 && was_open;
                    is_late && (is_text || found.value.is_some())
                };
                if all.iter().any(too_late) {
                    return Err(Refused);
                }
            }
            let value = value.filter(|value| !read.null_values.iter().any(|null| null == value));
            let value = match value {
                Some(value) if !is_text && value.trim().is_empty() => None,
                Some(value) if !is_text => match value.trim().parse::<i8>() {
                    Ok(number) => Some(number.to_string()),
                    Err(_) if read.invalid_is_missing => None,
                    Err(_) => return Err(Refused),
                },
                value => value.map(str::to_string),
            };
            cells.push(match (value, &read.missing) {
                (Some(value), _) => value,
                (None, Missing::Null) => "~".to_string(),
                (None, Missing::Default(default)) => default.clone(),
                (None, Missing::Error) => return Err(Refused),
            });
        }
        Ok(cells)
    }

    fn table(&self, mapping: &Mapping, table: &Table) -> Result<String, Refused> {
        let rows = self.rows(table);
        let mut columns = Vec::new();
        for column in &table.columns {
            columns.push(match &column.source {
                Source::Read(read) => self.column(table, read, &rows)?,
                Source::Key(of) => {
                    let of = &mapping.tables[*of];
                    rows.iter().map(|row| self.number(of, *row, 0)).collect()
                }
                Source::Parent(of) => {
                    let of = &mapping.tables[*of];
                    rows.iter().map(|row| self.parent(of, *row)).collect()
                }
                Source::Position { table: of, within } => {
                    let of = &mapping.tables[*of];
                    let number = |row: &Row| {
                        let element = self.elements.iter().find(|e| e.start == row.0);
                        // Without `**`, its length says which element it is.
                        let since = element.map_or(0, |element| {
                            self.at_depth(&self.chain(element), within.len()).0
                        });
                        self.number(of, *row, since)
                    };
                    rows.iter().map(number).collect()
                }
                Source::Info(info) => {
                    let of = |row: &Row| {
                        let element = self.elements.iter().find(|e| e.start == row.0);
                        match info {
                            Info::Element => element.unwrap().name.to_string(),
                            Info::Line => element.map_or(1, |e| e.line).to_string(),
                            Info::Byte => element.map_or(0, |e| e.byte).to_string(),
                            Info::Document => "0".to_string(),
                        }
                    };
                    rows.iter().map(of).collect()
                }
            });
        }
        let line = |row: usize| {
            let cells: Vec<&str> = columns.iter().map(|column| column[row].as_str()).collect();
            cells.join("|")
        };
        Ok((0..rows.len()).map(line).collect::<Vec<_>>().join(";"))
    }
}

fn innermost(rows: &[Row], is_around: impl Fn(&Row) -> bool) -> Option<Row> {
    rows.iter()
        .copied()
        .filter(is_around)
        .max_by_key(|row| row.0)
}

/// The text of an element, or `None` if there is none.
fn value_of(pieces: &[(&str, bool)], read: &Read) -> Option<String> {
    let mut letters: Vec<(char, bool)> = Vec::new();
    for (piece, literal) in pieces {
        letters.extend(piece.chars().map(|c| (c, *literal)));
    }
    let is_blank = |letter: &(char, bool)| letter.1 && letter.0 == ' ';
    let (Type::One(scalar) | Type::List(scalar)) = read.data_type;
    let is_text = scalar == Scalar::Plain(DType::Utf8);
    let whitespace = match is_text || !read.null_values.is_empty() {
        true => read.whitespace,
        false => Whitespace::Trim,
    };
    if whitespace == Whitespace::Collapse {
        letters.dedup_by(|b, a| is_blank(a) && is_blank(b));
    }
    if whitespace != Whitespace::Keep {
        while letters.first().is_some_and(is_blank) {
            letters.remove(0);
        }
        while letters.last().is_some_and(is_blank) {
            letters.pop();
        }
    }
    if !is_text && letters.iter().all(|letter| letter.0 == ' ') {
        return None;
    }
    let has_cdata = pieces.iter().any(|(_, literal)| !literal);
    (has_cdata || !letters.is_empty()).then(|| letters.iter().map(|letter| letter.0).collect())
}

/// A document, its elements, and the moment at which it ends.
fn document(random: &mut Random) -> (String, Vec<Element>, usize) {
    let mut writer = Writer {
        random,
        xml: String::new(),
        now: 0,
        elements: Vec::new(),
        declared: Vec::new(),
        is_fancy: false,
    };
    writer.is_fancy = writer.random.one_in(2);
    writer.element("r", None, 1);
    let end = writer.now + 1;
    (writer.xml, writer.elements, end)
}

/// `ORACLE_SEED=7 cargo test oracle` tries other configs and documents. After a
/// change to the rules, try a few dozen: some differences take that many.
#[test]
fn the_engine_agrees_with_the_definitions() {
    let seed = std::env::var("ORACLE_SEED").map_or(1, |seed| seed.parse().expect("a number"));
    let mut random = Random(seed);
    let (mut configs, mut read, mut refused, mut rows) = (0, 0, 0, 0);
    // Documents in which the less common rules had something to do.
    let (mut nested, mut parents, mut conditions) = (0, 0, 0);
    let (mut lists, mut namespaces) = (0, 0);
    while configs < 1_500 {
        let yaml = config(&mut random);
        assert_agrees(&yaml);
        // Most of the paths out of a row are not allowed, and some configs have
        // no plan yet.
        let Ok(mapping) = Mapping::from_yaml(&yaml) else {
            continue;
        };
        let Ok(parser) = Parser::from_mapping(&mapping) else {
            continue;
        };
        configs += 1;
        for _ in 0..8 {
            let (xml, elements, end) = document(&mut random);
            let document = Document {
                elements: &elements,
                end,
            };
            let expected: Result<Vec<String>, Refused> = mapping
                .tables
                .iter()
                .map(|table| document.table(&mapping, table))
                .collect();
            match (outcome_of(&parser, &xml), expected) {
                (Ok(tables), Ok(expected)) => {
                    let found: Vec<String> = tables.values().map(show).collect();
                    assert_eq!(found, expected, "\n{yaml}\n{xml}");
                    read += 1;
                    rows += tables.values().map(|table| table.num_rows()).sum::<usize>();
                    nested += usize::from(mapping.tables.iter().any(|table| {
                        let rows = document.rows(table);
                        rows.windows(2).any(|pair| pair[1].0 < pair[0].0)
                    }));
                    parents += usize::from(mapping.tables.iter().any(|table| {
                        let is_parent =
                            |column: &&Column| matches!(column.source, Source::Parent(_));
                        let of = table.columns.iter().filter(is_parent).count();
                        of > 0 && !document.rows(table).is_empty()
                    }));
                    let has_rows = tables.values().all(|table| table.num_rows() > 0);
                    conditions += usize::from(has_rows && yaml.contains("[@"));
                    namespaces += usize::from(has_rows && yaml.contains("m:a"));
                    // At least two items.
                    lists += usize::from(expected.iter().any(|table| table.contains(", ")));
                }
                (Err(_), Err(Refused)) => refused += 1,
                (found, expected) => panic!("{found:?}\n{expected:?}\n{yaml}\n{xml}"),
            }
        }
    }
    // Otherwise this test looks at nothing.
    let counts = [
        read, refused, rows, nested, parents, conditions, lists, namespaces,
    ];
    let enough = [5_000, 1_500, 5_000, 200, 200, 200, 200, 50];
    let is_enough = counts
        .iter()
        .zip(enough)
        .all(|(count, enough)| *count > enough);
    assert!(is_enough, "{counts:?}");
    println!("{counts:?}");
}

/// `check` looks paths up in its own way. It must not miss what the engine finds,
/// and has to explain everything that finds nothing.
#[test]
fn a_check_of_a_document_agrees_with_the_engine() {
    let seed = std::env::var("ORACLE_SEED").map_or(1, |seed| seed.parse().expect("a number"));
    let mut random = Random(seed);
    let (mut lost, mut unused, mut without_rows, mut fine) = (0, 0, 0, 0);
    let mut configs = 0;
    while configs < 1_000 {
        let yaml = config(&mut random);
        let Ok(mapping) = Mapping::from_yaml(&yaml) else {
            continue;
        };
        let mut strict = mapping.clone();
        strict.options.unmatched_is_error = true;
        let Ok(parser) = Parser::from_mapping(&strict) else {
            continue;
        };
        configs += 1;
        for _ in 0..4 {
            let (xml, _, _) = document(&mut random);
            let unmatched = match parser.parse_slice(xml.as_bytes()) {
                Ok(_) => Vec::new(),
                Err(Error::UnmatchedFields { fields, .. }) => fields,
                Err(_) => continue,
            };
            let report = check(&mapping, xml.as_bytes()).unwrap();
            assert!(report.error.is_none());
            let context = format!("{yaml}\n{xml}\n{report}");
            for (table, rows) in &report.rows {
                let of_rows = format!("'rows' of table '{table}'");
                let about = |place: &str| -> Vec<&Reason> {
                    let findings = report.findings.iter();
                    let findings = findings.filter(|finding| finding.place == place);
                    findings.map(|finding| &finding.reason).collect()
                };
                let table_config = mapping.tables.iter().find(|t| t.name == *table).unwrap();
                let about_rows = about(&of_rows);
                let has_no_rows = about_rows.len() == table_config.rows.len();
                assert_eq!(has_no_rows, *rows == 0, "{context}");
                without_rows += usize::from(has_no_rows);
                if has_no_rows {
                    continue;
                }
                for column in &table_config.columns {
                    let Source::Read(_) = column.source else {
                        continue;
                    };
                    let is_unmatched = unmatched
                        .iter()
                        .any(|field| field.table == *table && field.field == column.name);
                    let of = format!("'path' of column '{}' in table '{table}'", column.name);
                    let about = about(&of);
                    match about[..] {
                        [] if is_unmatched => assert!(!about_rows.is_empty(), "{context}"),
                        [] => fine += 1,
                        [reason] => {
                            assert!(is_unmatched, "{context}");
                            match reason {
                                Reason::NotThere { .. } => lost += 1,
                                Reason::NeverUsed { .. } => unused += 1,
                            }
                        }
                        _ => panic!("{context}"),
                    }
                }
            }
        }
    }
    println!("{lost} {unused} {without_rows} {fine}");
    assert!(lost > 100 && unused > 25 && without_rows > 200 && fine > 500);
}
