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
    Mapping, Missing, OnRepeat, Read, Scalar, Source, Step, Table, Text, Type, Whitespace,
};

// --- Documents ---

/// An element with its place in the document. `start` and `end` are moments, in
/// the order in which a reader meets the tags; an attribute has a moment too.
struct Element {
    path: Vec<&'static str>,
    start: usize,
    /// After the start tag, so also after the attributes.
    content: usize,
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
    fn element(&mut self, path: &[&'static str]) -> usize {
        let name = path[path.len() - 1];
        write!(self.xml, "<{name}").unwrap();
        let start = self.tick();
        let mut attributes = Vec::new();
        for name in ["i", "j"] {
            if self.random.one_in(3) {
                let value = self.random.pick(&["", "1", "2", " 3 ", "x", "a  b"]);
                write!(self.xml, " {name}='{value}'").unwrap();
                attributes.push((name, value.to_string(), self.tick()));
            }
        }
        self.xml.push('>');
        let content = self.tick();
        let mut text = Vec::new();
        let mut has_elements = false;
        let children = match path.len() {
            1 => 2 + self.random.below(4),
            2 | 3 => self.random.below(5),
            _ => self.random.below(2),
        };
        for _ in 0..children {
            if path.len() < 5 && !self.random.one_in(4) {
                let name = self.random.pick(&["a", "b", "c"]);
                let child = self.element(&[path, &[name]].concat());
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
                    text.push(Piece {
                        text: piece,
                        literal,
                        own: true,
                    });
                }
            }
        }
        write!(self.xml, "</{name}>").unwrap();
        let end = self.tick();
        self.elements.push(Element {
            path: path.to_vec(),
            start,
            content,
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
    let elements = ["a", "b", "c"];
    for table in ["t", "u"] {
        let row = |random: &mut Random| {
            let mut path = "/r".to_string();
            for _ in 0..=random.below(2) {
                write!(path, "/{}", random.pick(&elements)).unwrap();
            }
            path
        };
        let mut rows = row(random);
        if random.one_in(2) {
            rows = format!("[{rows}, {}]", row(random));
        } else if random.one_in(12) {
            rows = "/".to_string();
        }
        writeln!(yaml, "  {table}:\n    rows: {rows}\n    columns:").unwrap();
        for column in 0..=random.below(3) {
            let path = |random: &mut Random| {
                let mut path = random
                    .pick(&["", "", "../", "../", "../../", "/r/"])
                    .to_string();
                let steps = random.below(3);
                for _ in 0..steps {
                    write!(path, "{}/", random.pick(&elements)).unwrap();
                }
                if steps == 0 || random.one_in(2) {
                    write!(path, "@{}", random.pick(&["i", "j"])).unwrap();
                }
                path.trim_end_matches('/').to_string()
            };
            let mut block = match random.below(8) {
                0 => format!("key: {}", random.pick(&["t", "u"])),
                1 => format!("position: {}", random.pick(&["t", "u"])),
                2 => format!("position: {}, in: /r", random.pick(&["t", "u"])),
                3 | 4 => format!("path: [\"{}\", \"{}\"]", path(random), path(random)),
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
                if !block.contains("@") {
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
    /// While this lasts, the value is there for rows: the shared element, or
    /// the row itself.
    until: usize,
    /// `None` if it is empty.
    value: Option<String>,
}

struct Document<'d> {
    elements: &'d [Element],
    end: usize,
}

fn names(steps: &[Step]) -> Vec<&str> {
    let name = |step| match step {
        &Step::Element {
            name: Some(ref name),
            ..
        } => name.local.as_str(),
        _ => panic!("no wildcards here"),
    };
    steps.iter().map(name).collect()
}

/// One row, as the moments at which it starts and ends.
type Row = (usize, usize);

impl Document<'_> {
    fn at<'s>(&'s self, path: &'s [&'s str]) -> impl Iterator<Item = &'s Element> {
        self.elements
            .iter()
            .filter(move |element| element.path == path)
    }

    /// In the order in which they end.
    fn rows(&self, table: &Table) -> Vec<Row> {
        let mut rows: Vec<Row> = Vec::new();
        for path in &table.rows {
            if path.steps.is_empty() {
                rows.push((0, self.end));
            }
            rows.extend(self.at(&names(&path.steps)).map(|row| (row.start, row.end)));
        }
        rows.sort_by_key(|row| row.1);
        rows.dedup();
        rows
    }

    /// The element at `path` around a moment, or the document.
    fn around(&self, path: &[&str], moment: usize) -> Row {
        if path.is_empty() {
            return (0, self.end);
        }
        let mut found = self
            .at(path)
            .filter(|e| e.start <= moment && moment <= e.end);
        found
            .next()
            .map(|e| (e.start, e.end))
            .expect("an element around it")
    }

    /// The number of the row of `table` that `row` is or lies in, counted from
    /// `since`.
    fn number(&self, table: &Table, row: Row, since: usize) -> String {
        let started = |of: &Row| of.0 >= since && of.0 <= row.0;
        let count = self.rows(table).into_iter().filter(started).count();
        (count - 1).to_string()
    }

    fn found(&self, read: &Read, rows: &[Row]) -> Result<Vec<Found>, Refused> {
        let mut all = Vec::new();
        for place in &read.places {
            let path = names(&place.steps);
            for element in self.at(&path) {
                let until = match place.shared {
                    Some(shared) => self.around(&path[..shared], element.start).1,
                    None => {
                        let mut rows = rows.iter();
                        let row = rows.find(|r| r.0 <= element.start && element.end <= r.1);
                        row.expect("the row it is in").1
                    }
                };
                let (at, pieces) = match &place.attribute {
                    Some(name) => {
                        let mut attributes = element.attributes.iter();
                        let Some((_, value, at)) = attributes.find(|a| a.0 == name.local) else {
                            continue;
                        };
                        (*at, vec![(value.as_str(), true)])
                    }
                    None if read.text == Text::Plain && element.has_elements => {
                        return Err(Refused);
                    }
                    None => {
                        let counts = |piece: &&Piece| piece.own || read.text == Text::All;
                        let pieces = element.text.iter().filter(counts);
                        (element.start, pieces.map(|p| (p.text, p.literal)).collect())
                    }
                };
                let value = value(&pieces, read);
                // The text comes after an attribute of the same element. If
                // there is none, there is nothing to come second.
                let at = match (&place.attribute, &value) {
                    (None, Some(_)) => element.content,
                    _ => at,
                };
                all.push(Found { at, until, value });
            }
        }
        all.sort_by_key(|found| found.at);
        Ok(all)
    }

    fn column(&self, read: &Read, rows: &[Row]) -> Result<Vec<String>, Refused> {
        let is_text = read.data_type == Type::One(Scalar::Plain(DType::Utf8));
        let all = self.found(read, rows)?;

        // A second one while the first is still there.
        let mut taken: Vec<&Found> = Vec::new();
        for second in &all {
            let mut before = taken.iter().rev();
            let first = before.find(|first| first.value.is_some() && second.at < first.until);
            match (first, read.on_repeat) {
                (None, _) | (_, OnRepeat::Last) => taken.push(second),
                (Some(_), OnRepeat::Error) => return Err(Refused),
                // Which value would rows after the first one's time get?
                (Some(first), OnRepeat::First) if second.until > first.until => {
                    return Err(Refused);
                }
                (Some(_), OnRepeat::First) => {}
            }
        }

        let mut cells = Vec::new();
        for row in rows {
            let there: Vec<&Found> = all
                .iter()
                .filter(|found| found.at < row.1 && found.until >= row.1)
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
                    let was_open = self.was_open(read, found, *row);
                    found.at > row.1 && was_open && (is_text || found.value.is_some())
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

    /// Whether the row lies in the element the value is remembered for.
    fn was_open(&self, read: &Read, found: &Found, row: Row) -> bool {
        read.places.iter().any(|place| {
            place.shared.is_some_and(|shared| {
                let path = names(&place.steps);
                let holder = match shared {
                    0 => Some((0, self.end)),
                    _ => self
                        .at(&path[..shared])
                        .map(|e| (e.start, e.end))
                        .find(|e| e.0 <= found.at && found.at < e.1),
                };
                holder.is_some_and(|holder| {
                    holder.1 == found.until && holder.0 <= row.0 && row.1 <= holder.1
                })
            })
        })
    }

    fn table(&self, mapping: &Mapping, table: &Table) -> Result<String, Refused> {
        let rows = self.rows(table);
        let mut columns = Vec::new();
        for column in &table.columns {
            columns.push(match &column.source {
                Source::Read(read) => self.column(read, &rows)?,
                Source::Key(of) => {
                    let of = &mapping.tables[*of];
                    rows.iter().map(|row| self.number(of, *row, 0)).collect()
                }
                Source::Position { table: of, within } => {
                    let of = &mapping.tables[*of];
                    let within = names(within);
                    let number = |row: &Row| self.number(of, *row, self.around(&within, row.0).0);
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

/// The text of an element, or `None` if there is none.
fn value(pieces: &[(&str, bool)], read: &Read) -> Option<String> {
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
            writer.element(&["r"]);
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
                }
                (Err(_), Err(Refused)) => refused += 1,
                (found, expected) => panic!("{found:?}\n{expected:?}\n{yaml}\n{xml}"),
            }
        }
    }
    // Otherwise this test looks at nothing.
    assert!(
        read > 5_000 && refused > 2_000 && rows > 5_000,
        "{read} {refused} {rows}"
    );
}
