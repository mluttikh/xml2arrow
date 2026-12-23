//! The version 2 rules a second time, straight from their definitions, to hold
//! the engine against on random configs and documents.
//!
//! The engine reads a document once and remembers as little as it can. Here the
//! whole document is a tree, and every question is answered by searching it.
//! Being slow and simple is the point.

use std::fmt::Write;

use super::tests::{outcome_of, show};
use crate::Parser;
use crate::config::DType;
use crate::mapping::{
    Column, Mapping, Missing, OnRepeat, Place, Read, Scalar, Source, Step, Table, Text, Type,
    Whitespace,
};

// --- Documents ---

/// An element with its place in the document. `start` and `end` are moments, in
/// the order in which a reader meets the tags; an attribute has a moment too.
struct Element {
    name: &'static str,
    /// The element around it, as a moment in it: its start.
    parent: Option<usize>,
    start: usize,
    end: usize,
    attributes: Vec<(&'static str, String, usize)>,
    /// The text of the element and of those inside it, in order.
    text: Vec<Piece>,
    has_elements: bool,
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
}

impl Writer<'_> {
    fn tick(&mut self) -> usize {
        self.now += 1;
        self.now
    }

    /// Writes an element and returns its place in `elements`.
    fn element(&mut self, name: &'static str, parent: Option<usize>, depth: usize) -> usize {
        write!(self.xml, "<{name}").unwrap();
        let start = self.tick();
        let mut attributes = Vec::new();
        for name in ["i", "j"] {
            if self.random.one_in(2) {
                let value = self
                    .random
                    .pick(&["", "1", "1", "1", "2", " 3 ", "x", "a  b"]);
                write!(self.xml, " {name}='{value}'").unwrap();
                attributes.push((name, value.to_string(), self.tick()));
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
        write!(self.xml, "</{name}>").unwrap();
        let end = self.tick();
        self.elements.push(Element {
            name,
            parent,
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
    let mut yaml = "version: 2-preview\ntables:\n".to_string();
    // Some configs have no wildcards or conditions, some a few, some many.
    let elements: &[&str] = match random.below(4) {
        0 => &["a", "b", "c"],
        1 | 2 => &["a", "b", "c", "*", "**", "a[@i='1']", "b[@i='1']"],
        _ => &["a", "*", "**", "a[@i='1']", "b[@j='2']", "*[@i='1']"],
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
                let steps = random.below(3);
                for _ in 0..steps {
                    write!(path, "{}/", random.pick(elements)).unwrap();
                }
                if steps == 0 || random.one_in(2) {
                    write!(path, "@{}", random.pick(&["i", "j"])).unwrap();
                }
                path.trim_end_matches('/').to_string()
            };
            let mut block = match random.below(9) {
                0 => format!("key: {}", random.pick(&["t", "u"])),
                1 => format!("position: {}", random.pick(&["t", "u"])),
                2 => format!("position: {}, in: /r", random.pick(&["t", "u"])),
                3 => format!("parent: {}", random.pick(&["t", "u"])),
                4 | 5 => format!("path: [\"{}\", \"{}\"]", path(random), path(random)),
                _ => format!("path: \"{}\"", path(random)),
            };
            if block.starts_with("path") {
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
            name.as_ref().is_none_or(|name| name.local == element.name)
                && condition.as_ref().is_none_or(|condition| {
                    let mut attributes = element.attributes.iter();
                    attributes.any(|a| a.0 == condition.attribute.local && a.1 == condition.value)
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
            let longest = |attribute: Option<&str>| {
                let same = |place: &&Place| {
                    place.attribute.as_ref().map(|name| name.local.as_str()) == attribute
                };
                let places = read.places.iter().filter(same);
                let held = places.filter_map(|place| {
                    let holder = self.holder(table, rows, place, &chain)?;
                    Some((holder, place.shared.is_none().then_some(holder)))
                });
                held.min_by_key(|(holder, _)| holder.0)
            };
            let moments = (element.start, element.end);
            for (name, value, at) in &element.attributes {
                if let Some((holder, row)) = longest(Some(name)) {
                    attributes_in.push((moments, row));
                    all.push(Found {
                        at: *at,
                        row,
                        holder,
                        value: value_of(&[(value, true)], read),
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
                _ => panic!("not in these configs"),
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
    let is_text = read.data_type == Type::One(Scalar::Plain(DType::Utf8));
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

/// `ORACLE_SEED=7 cargo test oracle` tries other configs and documents. After a
/// change to the rules, try a few dozen: some differences take that many.
#[test]
fn the_engine_agrees_with_the_definitions() {
    let seed = std::env::var("ORACLE_SEED").map_or(1, |seed| seed.parse().expect("a number"));
    let mut random = Random(seed);
    let (mut configs, mut read, mut refused, mut rows) = (0, 0, 0, 0);
    // Documents in which the less common rules had something to do.
    let (mut nested, mut parents, mut conditions) = (0, 0, 0);
    while configs < 1_500 {
        let yaml = config(&mut random);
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
            let mut writer = Writer {
                random: &mut random,
                xml: String::new(),
                now: 0,
                elements: Vec::new(),
            };
            writer.element("r", None, 1);
            let end = writer.now + 1;
            let Writer { xml, elements, .. } = writer;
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
                }
                (Err(_), Err(Refused)) => refused += 1,
                (found, expected) => panic!("{found:?}\n{expected:?}\n{yaml}\n{xml}"),
            }
        }
    }
    // Otherwise this test looks at nothing.
    let counts = [read, refused, rows, nested, parents, conditions];
    let enough = [5_000, 2_000, 5_000, 300, 300, 300];
    let is_enough = counts
        .iter()
        .zip(enough)
        .all(|(count, enough)| *count > enough);
    assert!(is_enough, "{counts:?}");
    println!("{counts:?}");
}
