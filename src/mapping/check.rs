//! From the file as written to a [`Mapping`], or to everything wrong with it.
//!
//! A problem never stops the checks, so one run reports all of them. What
//! depends on something that is already wrong is skipped: a table whose `rows`
//! is misspelled should give one message, not one for each of its columns.

use super::path::{Meeting, Path, PathProblem, Start, differ, is_name, meet};
use super::yaml::{
    Entries, Paths, RawBlock, RawColumn, RawDefaults, RawFile, RawOptions, RawTable,
};
use super::{
    At, Column, Hint, Info, Kind, Mapping, Missing, Names, OnRepeat, Options, Place, Problem, Read,
    Rows, Scalar, Source, Step, Table, Text, Type, Unit, Whitespace,
};
use crate::columns;
use crate::config::DType;

/// What a file has to say to be read by this module.
const VERSION: &str = "2-preview";

/// The keys of which a column needs exactly one.
const SOURCES: [&str; 5] = ["path", "key", "parent", "position", "info"];

/// Keys of version 1 that version 2 does not have, at any level.
const VERSION_1_KEYS: [&str; 13] = [
    "xml_path",
    "levels",
    "fields",
    "name",
    "data_type",
    "parser_options",
    "trim_text",
    "stop_at_paths",
    "validate_closing_tags",
    "validate_attributes",
    "strip_namespaces",
    "error_on_unmatched_fields",
    "allow_truncated_input",
];

pub(super) fn check(file: RawFile) -> Result<Mapping, Vec<Problem>> {
    // In a file for another version, anything else would be a wild guess.
    let version = file.version.clone().flatten();
    if version.as_deref() != Some(VERSION) {
        let kind = Kind::Version { found: version };
        return Err(vec![Problem { at: At::File, kind }]);
    }
    let mut checker = Checker::default();
    let mapping = checker.file(file);
    if checker.problems.is_empty() {
        Ok(mapping)
    } else {
        Err(checker.problems)
    }
}

#[derive(Default)]
struct Checker {
    problems: Vec<Problem>,
    names: Names,
}

/// A table of which only the rows are known. Columns can refer to any table, so
/// they have to wait until all of these are there.
struct Draft {
    name: String,
    /// `None` if there is a problem with them.
    rows: Option<Vec<Rows>>,
    columns: Vec<(String, Option<RawColumn>)>,
    defaults: Settings,
}

/// The settings that `defaults` can hold, as far as they are given.
#[derive(Default)]
struct Settings {
    whitespace: Option<Whitespace>,
    text: Option<Text>,
    on_repeat: Option<OnRepeat>,
    invalid_is_missing: Option<bool>,
    null_values: Option<Vec<String>>,
}

// --- File, options and tables ---

impl Checker {
    fn file(&mut self, file: RawFile) -> Mapping {
        self.keys(&At::File, &file.unknown, &file.repeated, RawFile::KEYS);
        let options = self.given(&At::File, "options", file.options);
        let options = self.options(options.unwrap_or_default());
        let defaults = self.given(&At::File, "defaults", file.defaults);
        let defaults = self.defaults(&At::Defaults(None), defaults.unwrap_or_default());

        let tables = match file.tables {
            None => {
                self.report(&At::File, Kind::MissingKey { key: "tables" });
                Vec::new()
            }
            Some(tables) => {
                let tables = tables.map_or_else(Vec::new, |Entries(tables)| tables);
                if tables.is_empty() {
                    self.report(&At::File, Kind::NoTables);
                }
                tables
            }
        };
        self.unique(&At::File, "table", &tables);
        let mut drafts: Vec<Draft> = tables
            .into_iter()
            .map(|(name, table)| self.draft(name, table.unwrap_or_default()))
            .collect();

        let columns: Vec<_> = drafts
            .iter_mut()
            .map(|draft| std::mem::take(&mut draft.columns))
            .collect();
        let columns: Vec<Vec<Column>> = columns
            .into_iter()
            .enumerate()
            .map(|(table, columns)| self.columns(&drafts, table, columns, &defaults))
            .collect();
        let tables = drafts.into_iter().zip(columns);
        Mapping {
            tables: tables
                .map(|(draft, columns)| Table {
                    name: draft.name,
                    rows: draft.rows.unwrap_or_default(),
                    columns,
                })
                .collect(),
            options,
        }
    }

    fn options(&mut self, raw: RawOptions) -> Options {
        let at = At::Options;
        self.keys(&at, &raw.unknown, &raw.repeated, RawOptions::KEYS);

        // First of all, because it decides how every path is read.
        let names = [("local", false), ("literal", true)];
        self.names.literal = self.word(&at, "names", raw.names, &names).unwrap_or(false);
        if let Some(Entries(prefixes)) = self.given(&at, "namespaces", raw.namespaces) {
            if self.names.literal {
                self.report(&at, Kind::LiteralWithNamespaces);
            }
            self.unique(&at, "prefix", &prefixes);
            for (prefix, uri) in prefixes {
                if !is_name(&prefix) || matches!(prefix.as_str(), "xml" | "xmlns") {
                    if !prefix.is_empty() {
                        self.report(&at, Kind::BadPrefix { prefix });
                    }
                    continue;
                }
                let uri = uri.unwrap_or_default();
                if uri.is_empty() {
                    let expected = "a map from prefixes to URIs";
                    self.not_one_of::<()>(&at, "namespaces", format!("{prefix}: "), expected);
                }
                // Also without a URI, or every path with the prefix would be
                // reported too.
                self.names.prefixes.push((prefix, uri.into()));
            }
        }

        let stop_after = self.given(&at, "stop_after", raw.stop_after);
        let stop_after = stop_after.unwrap_or_default();
        let stop_after = stop_after.into_iter().filter_map(|path| {
            let steps = self.elements(&at, "stop_after", &path)?;
            if steps.is_empty() {
                self.bad_path(&at, "stop_after", &path, PathProblem::WholeDocument);
                return None;
            }
            Some(steps)
        });
        let stop_after = stop_after.collect();
        let unmatched = [("ignore", false), ("error", true)];
        let unmatched = self.word(&at, "unmatched", raw.unmatched, &unmatched);
        let truncated = [("error", false), ("accept", true)];
        let truncated = self.word(&at, "truncated", raw.truncated, &truncated);
        let limit = self.given(&at, "max_value_bytes", raw.max_value_bytes);
        let limit = limit.and_then(|limit| match limit.parse() {
            Ok(limit) => Some(limit),
            Err(_) => self.not_one_of(&at, "max_value_bytes", limit, "a whole number"),
        });
        Options {
            names: self.names.clone(),
            stop_after,
            unmatched_is_error: unmatched.unwrap_or(false),
            accept_truncated: truncated.unwrap_or(false),
            max_value_bytes: limit,
        }
    }

    fn draft(&mut self, name: String, raw: RawTable) -> Draft {
        let at = At::Table(name.clone());
        self.keys(&at, &raw.unknown, &raw.repeated, RawTable::KEYS);
        if raw.rows.is_none() {
            self.report(&at, Kind::MissingKey { key: "rows" });
        }
        let rows = self.paths(&at, "rows", raw.rows);
        let rows = rows.and_then(|paths| {
            // Not straight into an `Option`, which would stop at the first
            // problem.
            let rows: Vec<Option<Rows>> = paths
                .into_iter()
                .map(|path| {
                    let steps = self.elements(&at, "rows", &path)?;
                    Some(Rows { path, steps })
                })
                .collect();
            rows.into_iter().collect()
        });
        if raw.columns.is_none() {
            self.report(&at, Kind::MissingKey { key: "columns" });
        }
        let columns = self.given(&at, "columns", raw.columns);
        let columns = columns.map_or_else(Vec::new, |Entries(columns)| columns);
        self.unique(&at, "column", &columns);
        let defaults = self
            .given(&at, "defaults", raw.defaults)
            .unwrap_or_default();
        let defaults = self.defaults(&At::Defaults(Some(name.clone())), defaults);
        Draft {
            name,
            rows,
            columns,
            defaults,
        }
    }

    fn defaults(&mut self, at: &At, raw: RawDefaults) -> Settings {
        self.keys(at, &raw.unknown, &raw.repeated, RawDefaults::KEYS);
        Settings {
            whitespace: self.whitespace(at, raw.whitespace),
            text: self.text(at, raw.text),
            on_repeat: self.on_repeat(at, raw.on_repeat),
            invalid_is_missing: self.on_invalid(at, raw.on_invalid),
            null_values: self.given(at, "null_values", raw.null_values),
        }
    }
}

// --- Columns ---

impl Checker {
    fn columns(
        &mut self,
        tables: &[Draft],
        table: usize,
        columns: Vec<(String, Option<RawColumn>)>,
        file_defaults: &Settings,
    ) -> Vec<Column> {
        let defaults = [&tables[table].defaults, file_defaults];
        let mut checked = Vec::with_capacity(columns.len());
        for (name, column) in columns {
            let at = At::Column {
                table: tables[table].name.clone(),
                column: name.clone(),
            };
            let block = match column {
                None => RawBlock::default(),
                Some(RawColumn::Block(block)) => *block,
                Some(RawColumn::Path(path)) => RawBlock {
                    path: Some(Some(Paths(vec![path]))),
                    ..RawBlock::default()
                },
            };
            if let Some(source) = self.source(&at, tables, table, block, defaults) {
                checked.push(Column { name, source });
            }
        }
        checked
    }

    fn source(
        &mut self,
        at: &At,
        tables: &[Draft],
        table: usize,
        block: RawBlock,
        defaults: [&Settings; 2],
    ) -> Option<Source> {
        self.keys(at, &block.unknown, &block.repeated, RawBlock::KEYS);
        let present = block.present();
        let found: Vec<_> = SOURCES
            .into_iter()
            .filter(|source| present.contains(source))
            .collect();
        let &[source] = found.as_slice() else {
            self.report(at, Kind::Sources { found });
            return None;
        };
        for key in present {
            let on = match (source, key) {
                ("position", "in") => continue,
                (_, "in") => "without 'position'".to_string(),
                ("path", _) => continue,
                _ if key == source => continue,
                _ => format!("with '{source}'"),
            };
            self.report(at, Kind::NoEffect { key, on });
        }

        let rows = tables[table].rows.as_deref();
        match source {
            "path" => self.read(at, rows, block, defaults),
            "key" => {
                let of = self.table(at, tables, "key", block.key)?;
                self.surely_inside(at, "key", rows?, &tables[of])?;
                Some(Source::Key(of))
            }
            "parent" => {
                let of = self.table(at, tables, "parent", block.parent)?;
                let (rows, outer) = (rows?, tables[of].rows.as_deref()?);
                if !any_meets(outer, rows, |meeting| meeting.around) {
                    let row = rows[0].path.clone();
                    let table = tables[of].name.clone();
                    self.report(at, Kind::NeverInside { row, table });
                    return None;
                }
                Some(Source::Parent(of))
            }
            "position" => {
                let of = self.table(at, tables, "position", block.position)?;
                self.surely_inside(at, "position", rows?, &tables[of])?;
                let within = self.within(at, &tables[of], block.within)?;
                Some(Source::Position { table: of, within })
            }
            _ => self.info(at, rows, block.info),
        }
    }

    fn info(
        &mut self,
        at: &At,
        rows: Option<&[Rows]>,
        info: Option<Option<String>>,
    ) -> Option<Source> {
        let words = [
            ("element", Info::Element),
            ("line", Info::Line),
            ("byte", Info::Byte),
            ("document", Info::Document),
        ];
        let info = self.word(at, "info", info, &words)?;
        if info == Info::Element && rows?.iter().any(|rows| rows.steps.is_empty()) {
            let expected = "line, byte or document for a row that is the whole document";
            return self.not_one_of(at, "info", "element".to_string(), expected);
        }
        Some(Source::Info(info))
    }

    // --- References to tables ---

    fn table(
        &mut self,
        at: &At,
        tables: &[Draft],
        key: &'static str,
        name: Option<Option<String>>,
    ) -> Option<usize> {
        let name = self.given(at, key, name)?;
        let found = tables.iter().position(|table| table.name == name);
        if found.is_none() {
            let names = tables.iter().map(|table| table.name.as_str());
            let meant = closest(&name, names).map(str::to_string);
            self.report(at, Kind::UnknownTable { name, meant });
        }
        found
    }

    /// Whether every row is, or lies in, a row of `table`. That is certain only
    /// if the path to it starts with a path of that table.
    fn surely_inside(
        &mut self,
        at: &At,
        key: &'static str,
        rows: &[Rows],
        table: &Draft,
    ) -> Option<()> {
        let outer = table.rows.as_deref()?;
        let is_inside = |row: &&Rows| {
            outer
                .iter()
                .any(|outer| row.steps.starts_with(&outer.steps))
        };
        let Some(outside) = rows.iter().find(|row| !is_inside(row)) else {
            return Some(());
        };
        let paths: Vec<&str> = outer.iter().map(|rows| rows.path.as_str()).collect();
        let kind = Kind::NotSurelyInside {
            key,
            row: outside.path.clone(),
            table: table.name.clone(),
            rows: paths.join(", "),
            possible: any_meets(outer, std::slice::from_ref(outside), |meeting| {
                meeting.same || meeting.around
            }),
        };
        self.report(at, kind);
        None
    }

    /// The element in which `position` counts the rows of `table`.
    fn within(
        &mut self,
        at: &At,
        table: &Draft,
        within: Option<Option<String>>,
    ) -> Option<Vec<Step>> {
        let name = || table.name.clone();
        let rows = table.rows.as_deref()?;
        if rows.iter().all(|rows| rows.steps.is_empty()) {
            self.report(at, Kind::PositionInDocument { table: name() });
            return None;
        }
        if within.is_some() {
            let path = self.given(at, "in", within)?;
            let steps = self.elements(at, "in", &path)?;
            if steps.contains(&Step::AnyDepth) {
                self.bad_path(at, "in", &path, PathProblem::AnyDepthNotHere);
                return None;
            }
            let is_around =
                |rows: &Rows| rows.steps.len() > steps.len() && rows.steps.starts_with(&steps);
            if !rows.iter().all(is_around) {
                let table = name();
                self.report(at, Kind::InNotAround { path, table });
                return None;
            }
            return Some(steps);
        }
        let parent = |rows: &Rows| rows.steps.split_last().map(|(_, parent)| parent.to_vec());
        let first = parent(&rows[0]);
        let why = if rows.iter().any(|rows| rows.steps.contains(&Step::AnyDepth)) {
            "can be at any depth"
        } else if rows.iter().any(|rows| parent(rows) != first) {
            "have different parent elements"
        } else {
            return first;
        };
        self.report(at, Kind::PositionNeedsIn { table: name(), why });
        None
    }
}

/// Whether the rows of one table and those of another can lie like that.
fn any_meets(outer: &[Rows], inner: &[Rows], how: impl Fn(Meeting) -> bool) -> bool {
    outer.iter().any(|outer| {
        inner
            .iter()
            .any(|inner| how(meet(&outer.steps, &inner.steps)))
    })
}

// --- Values from the document ---

impl Checker {
    fn read(
        &mut self,
        at: &At,
        rows: Option<&[Rows]>,
        block: RawBlock,
        defaults: [&Settings; 2],
    ) -> Option<Source> {
        let given = block.present();
        let written = self.paths(at, "path", block.path);
        let places = match (&written, rows) {
            (Some(paths), Some(rows)) => self.places(at, paths, rows),
            // Even without rows to start from, a path can be misspelled.
            (Some(paths), None) => {
                for path in paths {
                    self.path(at, "path", path);
                }
                None
            }
            (None, _) => None,
        };
        let data_type = match block.data_type {
            None => Some(Type::One(Scalar::Plain(DType::Utf8))),
            Some(name) => self.data_type(at, name),
        };
        let own = Settings {
            whitespace: self.whitespace(at, block.whitespace),
            text: self.text(at, block.text),
            on_repeat: self.on_repeat(at, block.on_repeat),
            invalid_is_missing: self.on_invalid(at, block.on_invalid),
            null_values: self.given(at, "null_values", block.null_values),
        };
        let booleans = [
            ("true", true),
            ("True", true),
            ("TRUE", true),
            ("false", false),
            ("False", false),
            ("FALSE", false),
        ];
        let nullable = self.word_among(at, "nullable", block.nullable, &booleans, "true or false");
        if block.default == Some(None) {
            self.report(at, Kind::DefaultIsNull);
        }
        let scale = self.number(at, "scale", block.scale);
        let offset = self.number(at, "offset", block.offset);

        // The rest is about how the settings go together, for which the type
        // has to be known.
        let data_type = data_type?;
        let is_list = matches!(data_type, Type::List(_));
        let (Type::One(scalar) | Type::List(scalar)) = data_type;
        let is_text = scalar == Scalar::Plain(DType::Utf8);
        let is_float = matches!(scalar, Scalar::Plain(DType::Float32 | DType::Float64));
        for key in given {
            let on = match key {
                "nullable" | "default" | "on_repeat" | "on_invalid" | "null_values" | "scale"
                | "offset"
                    if is_list =>
                {
                    "on a list".to_string()
                }
                "scale" | "offset" if !is_float => format!("on type {data_type}"),
                "on_invalid" if is_text => format!("on type {data_type}"),
                _ => continue,
            };
            self.report(at, Kind::NoEffect { key, on });
        }

        let can_be_missing = !is_list && (nullable == Some(true) || block.default.is_some());
        let missing = match block.default.flatten() {
            _ if is_list => Missing::Error,
            Some(value) => {
                if nullable == Some(true) {
                    self.report(at, Kind::NullableWithDefault);
                }
                if !columns::converts(scalar, &value) {
                    let (value, data_type) = (value.clone(), data_type.to_string());
                    self.report(at, Kind::BadDefault { value, data_type });
                }
                Missing::Default(value)
            }
            None if nullable == Some(true) => Missing::Null,
            None => Missing::Error,
        };
        if !can_be_missing && !is_list {
            if own
                .null_values
                .as_ref()
                .is_some_and(|texts| !texts.is_empty())
            {
                self.report(at, Kind::MissingIsAnError { key: "null_values" });
            }
            if own.invalid_is_missing == Some(true) && !is_text {
                self.report(at, Kind::MissingIsAnError { key: "on_invalid" });
            }
        }

        // From here on defaults count too: the nearest one, and only where the
        // setting has an effect.
        let levels = [&own, defaults[0], defaults[1]];
        let null_values = if can_be_missing {
            let nearest = levels.iter().find_map(|level| level.null_values.clone());
            nearest.unwrap_or_default()
        } else {
            Vec::new()
        };
        let invalid_is_missing = can_be_missing
            && !is_text
            && levels
                .iter()
                .find_map(|level| level.invalid_is_missing)
                .unwrap_or(false);
        if own.whitespace.is_some() && !is_text && null_values.is_empty() {
            let on = match is_list {
                true => format!("on type {data_type}"),
                false => format!("on type {data_type} without 'null_values'"),
            };
            let key = "whitespace";
            self.report(at, Kind::NoEffect { key, on });
        }

        let (places, paths) = places?;
        let is_attribute = places.iter().all(|place| place.attribute.is_some());
        if own.text.is_some() && is_attribute {
            let on = "on an attribute".to_string();
            self.report(at, Kind::NoEffect { key: "text", on });
        }
        let is_outside = places.iter().any(|place| place.shared.is_some());
        if is_outside {
            let path = written.unwrap_or_default().join(", ");
            if is_list {
                let what = "a list type";
                self.report(at, Kind::OutsideRow { path, what });
            } else if own.on_repeat == Some(OnRepeat::Last) {
                let what = "'on_repeat: last'";
                self.report(at, Kind::OutsideRow { path, what });
            }
        }
        let on_repeat = levels
            .iter()
            .filter_map(|level| level.on_repeat)
            .find(|on_repeat| !(is_outside && *on_repeat == OnRepeat::Last));
        Some(Source::Read(Box::new(Read {
            data_type,
            missing,
            whitespace: levels
                .iter()
                .find_map(|level| level.whitespace)
                .unwrap_or_default(),
            text: match is_attribute {
                true => Text::default(),
                false => levels
                    .iter()
                    .find_map(|level| level.text)
                    .unwrap_or_default(),
            },
            on_repeat: match is_list {
                true => OnRepeat::default(),
                false => on_repeat.unwrap_or_default(),
            },
            invalid_is_missing,
            null_values,
            scale,
            offset,
            places,
            paths,
        })))
    }

    /// Everywhere the paths can lead, from every kind of row.
    fn places(&mut self, at: &At, paths: &[String], rows: &[Rows]) -> Option<Places> {
        let mut places: Vec<Place> = Vec::new();
        let mut leads_to = Vec::new();
        let mut outside = Vec::new();
        let mut is_complete = true;
        for text in paths {
            let found = self.path(at, "path", text).map(|path| {
                let of_row = |row| Some(place(&path, row, rows).transpose()?.map(|p| (row, p)));
                (0..rows.len())
                    .filter_map(of_row)
                    .collect::<Result<Vec<_>, _>>()
            });
            match found {
                None => is_complete = false,
                Some(Err(reason)) => {
                    self.bad_path(at, "path", text, reason);
                    is_complete = false;
                }
                Some(Ok(found)) => {
                    let mut indexes = Vec::new();
                    for (row, place) in found {
                        if let Some(shared) = place.shared {
                            outside.push(Outside {
                                row,
                                shared,
                                place: place.clone(),
                                path: text,
                            });
                        }
                        let known = places.iter().position(|known| {
                            known.steps == place.steps
                                && known.attribute == place.attribute
                                && known.row == place.row
                        });
                        indexes.push(known.unwrap_or(places.len()));
                        if known.is_none() {
                            places.push(place);
                        }
                    }
                    leads_to.push((text.clone(), indexes));
                }
            }
        }
        if let Some((from, other)) = reaches_another_kind(&outside, rows) {
            let (row, other) = (rows[from.row].path.clone(), rows[other].path.clone());
            let reason = PathProblem::ForOtherRows { row, other };
            self.bad_path(at, "path", from.path, reason);
            is_complete = false;
        }
        is_complete.then_some((places, leads_to))
    }
}

/// Where a path leads out of one kind of row.
struct Outside<'p> {
    /// Which of the table's `rows`.
    row: usize,
    shared: usize,
    place: Place,
    path: &'p str,
}

/// A column remembers one value from outside the row, and gives it to every row in
/// the shared element. So all kinds of row that can be in there must look for it at
/// the same place, seen from that element. Otherwise a row could get a value that
/// its own path does not lead to. Returns a place for which that is so, and the
/// other kind of row.
fn reaches_another_kind<'o, 'p>(
    outside: &'o [Outside<'p>],
    rows: &[Rows],
) -> Option<(&'o Outside<'p>, usize)> {
    outside.iter().find_map(|from| {
        let steps = &from.place.steps;
        let looks_there_too = |other: &Outside| {
            other.shared == from.shared
                && other.place.steps[other.shared..] == steps[from.shared..]
                && other.place.attribute == from.place.attribute
        };
        let other = (0..rows.len()).find(|&row| {
            meet(&steps[..from.shared], &rows[row].steps).around
                && !outside.iter().any(|o| o.row == row && looks_there_too(o))
        });
        other.map(|other| (from, other))
    })
}

/// `Read::places` and `Read::paths`.
type Places = (Vec<Place>, Vec<(String, Vec<usize>)>);

/// Where `path` leads from a row of the kind `rows[index]`. `None` is nowhere:
/// the path is for rows of another kind.
fn place(path: &Path, index: usize, rows: &[Rows]) -> Result<Option<Place>, PathProblem> {
    let row = &rows[index];
    let start: &[Step] = match path.start {
        Start::Document => &[],
        Start::Row(0) => &row.steps,
        Start::Row(up) => {
            // One element up from `**/b` is no particular element.
            if row.steps.contains(&Step::AnyDepth) {
                return Err(PathProblem::OutThroughAnyDepth);
            }
            let left = row.steps.len().checked_sub(up);
            &row.steps[..left.ok_or(PathProblem::AboveDocument)?]
        }
    };
    let steps = [start, &path.steps].concat();
    let attribute = path.attribute.clone();
    if steps.is_empty() {
        return Err(match attribute {
            Some(_) => PathProblem::DocumentHasNoAttributes,
            None => PathProblem::DocumentHasNoText,
        });
    }

    let pairs = steps.iter().zip(&row.steps);
    let common = pairs.take_while(|(step, row)| step == row).count();
    if common == row.steps.len() {
        return Ok(Some(Place {
            steps,
            attribute,
            shared: None,
            row: Some(index),
        }));
    }
    // `/r/a/x` with `rows: [/r/a, /r/b]`. Written from the top, it says itself
    // which rows it is for.
    let is_for = |other: &Rows| steps.starts_with(&other.steps);
    if path.start == Start::Document && rows.iter().any(is_for) {
        return Ok(None);
    }

    // The value comes from outside the row.
    if steps[..common].contains(&Step::AnyDepth) {
        return Err(PathProblem::OutThroughAnyDepth);
    }
    for other in rows {
        let meeting = meet(&other.steps, &steps);
        if meeting.same || meeting.around {
            let row = other.path.clone();
            return Err(PathProblem::MayLeadBack { row });
        }
    }
    if let (Some(step), step_of_row) = (steps.get(common), &row.steps[common]) {
        // `**` is never sure to differ, but that it does not lead into a row is
        // settled above.
        let is_deep = [step, step_of_row].contains(&&Step::AnyDepth);
        if !is_deep && !differ(step, step_of_row) {
            let row = row.path.clone();
            return Err(PathProblem::PartsUnclearly { row });
        }
    }
    if attribute.is_none() && rows.iter().any(|row| meet(&steps, &row.steps).around) {
        return Err(PathProblem::TextAroundRow);
    }
    Ok(Some(Place {
        steps,
        attribute,
        shared: Some(common),
        row: None,
    }))
}

// --- Single values ---

impl Checker {
    fn report(&mut self, at: &At, kind: Kind) {
        let at = at.clone();
        self.problems.push(Problem { at, kind });
    }

    fn bad_path(&mut self, at: &At, key: &'static str, path: &str, reason: PathProblem) {
        let path = path.to_string();
        self.report(at, Kind::BadPath { key, path, reason });
    }

    /// Always `None`, for a caller that has nothing to go on with.
    fn not_one_of<T>(
        &mut self,
        at: &At,
        key: &'static str,
        value: String,
        expected: &str,
    ) -> Option<T> {
        let expected = expected.to_string();
        let kind = Kind::NotOneOf {
            key,
            value,
            expected,
        };
        self.report(at, kind);
        None
    }

    fn keys(
        &mut self,
        at: &At,
        unknown: &[String],
        repeated: &[&'static str],
        known: &'static [&'static str],
    ) {
        for key in unknown {
            let hint = if VERSION_1_KEYS.contains(&key.as_str()) {
                Hint::Version1
            } else if let Some(meant) = closest(key, known.iter().copied()) {
                Hint::Meant(meant)
            } else {
                Hint::Known(known)
            };
            let key = key.clone();
            self.report(at, Kind::UnknownKey { key, hint });
        }
        for key in repeated {
            self.report(at, Kind::KeyTwice { key });
        }
    }

    /// Checks the names the user chose.
    fn unique<T>(&mut self, at: &At, what: &'static str, entries: &[(String, T)]) {
        for (index, (name, _)) in entries.iter().enumerate() {
            if name.is_empty() {
                self.report(at, Kind::EmptyName { what });
            } else if entries[..index].iter().any(|(before, _)| before == name) {
                let name = name.clone();
                self.report(at, Kind::NameTwice { what, name });
            }
        }
    }

    /// Reports a key with nothing after the colon.
    fn given<T>(&mut self, at: &At, key: &'static str, value: Option<Option<T>>) -> Option<T> {
        if matches!(value, Some(None)) {
            self.report(at, Kind::NoValue { key });
        }
        value.flatten()
    }

    fn word<T: Copy>(
        &mut self,
        at: &At,
        key: &'static str,
        value: Option<Option<String>>,
        words: &[(&str, T)],
    ) -> Option<T> {
        let (last, before) = words.split_last().expect("there are words to choose from");
        let before: Vec<&str> = before.iter().map(|(word, _)| *word).collect();
        let expected = format!("{} or {}", before.join(", "), last.0);
        self.word_among(at, key, value, words, &expected)
    }

    fn word_among<T: Copy>(
        &mut self,
        at: &At,
        key: &'static str,
        value: Option<Option<String>>,
        words: &[(&str, T)],
        expected: &str,
    ) -> Option<T> {
        let value = self.given(at, key, value)?;
        match words.iter().find(|(word, _)| *word == value) {
            Some((_, meaning)) => Some(*meaning),
            None => self.not_one_of(at, key, value, expected),
        }
    }

    fn number(&mut self, at: &At, key: &'static str, value: Option<Option<String>>) -> Option<f64> {
        let value = self.given(at, key, value)?;
        match value.parse::<f64>() {
            Ok(number) if number.is_finite() => Some(number),
            _ => self.not_one_of(at, key, value, "a number"),
        }
    }

    fn paths(
        &mut self,
        at: &At,
        key: &'static str,
        paths: Option<Option<Paths>>,
    ) -> Option<Vec<String>> {
        let Paths(paths) = self.given(at, key, paths)?;
        if paths.is_empty() {
            self.report(at, Kind::NoValue { key });
            return None;
        }
        Some(paths)
    }

    fn path(&mut self, at: &At, key: &'static str, text: &str) -> Option<Path> {
        match Path::parse(text, &self.names) {
            Ok(path) => Some(path),
            Err(reason) => {
                self.bad_path(at, key, text, reason);
                None
            }
        }
    }

    /// A path that has to name elements, from the top of the document.
    fn elements(&mut self, at: &At, key: &'static str, text: &str) -> Option<Vec<Step>> {
        match self.path(at, key, text)?.into_elements() {
            Ok(steps) => Some(steps),
            Err(reason) => {
                self.bad_path(at, key, text, reason);
                None
            }
        }
    }

    fn whitespace(&mut self, at: &At, value: Option<Option<String>>) -> Option<Whitespace> {
        let words = [
            ("trim", Whitespace::Trim),
            ("keep", Whitespace::Keep),
            ("collapse", Whitespace::Collapse),
        ];
        self.word(at, "whitespace", value, &words)
    }

    fn text(&mut self, at: &At, value: Option<Option<String>>) -> Option<Text> {
        let words = [
            ("plain", Text::Plain),
            ("own", Text::Own),
            ("all", Text::All),
        ];
        self.word(at, "text", value, &words)
    }

    fn on_repeat(&mut self, at: &At, value: Option<Option<String>>) -> Option<OnRepeat> {
        let words = [
            ("error", OnRepeat::Error),
            ("first", OnRepeat::First),
            ("last", OnRepeat::Last),
        ];
        self.word(at, "on_repeat", value, &words)
    }

    fn on_invalid(&mut self, at: &At, value: Option<Option<String>>) -> Option<bool> {
        let words = [("error", false), ("missing", true)];
        self.word(at, "on_invalid", value, &words)
    }

    fn data_type(&mut self, at: &At, name: Option<String>) -> Option<Type> {
        let name = self.given(at, "type", Some(name))?;
        let inner = name.strip_prefix("list<").and_then(|n| n.strip_suffix('>'));
        let found = match inner {
            Some(inner) => scalar(inner).map(Type::List),
            None => scalar(&name).map(Type::One),
        };
        if found.is_none() {
            self.report(at, Kind::UnknownType { name });
        }
        found
    }
}

/// The types of version 1 and their names in version 2.
const PLAIN_TYPES: [(&str, DType); 12] = [
    ("string", DType::Utf8),
    ("bool", DType::Boolean),
    ("int8", DType::Int8),
    ("int16", DType::Int16),
    ("int32", DType::Int32),
    ("int64", DType::Int64),
    ("uint8", DType::UInt8),
    ("uint16", DType::UInt16),
    ("uint32", DType::UInt32),
    ("uint64", DType::UInt64),
    ("float32", DType::Float32),
    ("float64", DType::Float64),
];

const UNITS: [(&str, Unit); 4] = [
    ("s", Unit::Second),
    ("ms", Unit::Millisecond),
    ("us", Unit::Microsecond),
    ("ns", Unit::Nanosecond),
];

fn scalar(name: &str) -> Option<Scalar> {
    if name == "date" {
        return Some(Scalar::Date);
    }
    if let Some((_, plain)) = PLAIN_TYPES.iter().find(|(plain, _)| *plain == name) {
        return Some(Scalar::Plain(*plain));
    }
    let (kind, unit) = name.strip_suffix(')')?.split_once('(')?;
    let (_, unit) = UNITS.iter().find(|(name, _)| *name == unit)?;
    match kind {
        "timestamp" => Some(Scalar::Timestamp(*unit)),
        "datetime" => Some(Scalar::Datetime(*unit)),
        _ => None,
    }
}

/// Every name that [`Checker::data_type`] knows.
#[cfg(test)]
pub(super) fn type_names() -> Vec<String> {
    let plain = PLAIN_TYPES.iter().map(|(name, _)| name.to_string());
    let units = UNITS.iter().map(|(unit, _)| unit);
    let times = units.flat_map(|unit| [format!("timestamp({unit})"), format!("datetime({unit})")]);
    let scalars: Vec<String> = plain.chain(["date".to_string()]).chain(times).collect();
    let lists = scalars.iter().map(|name| format!("list<{name}>"));
    lists.chain(scalars.iter().cloned()).collect()
}

fn name<T: PartialEq>(names: &[(&'static str, T)], of: &T) -> &'static str {
    let found = names.iter().find(|(_, value)| value == of);
    found.map_or("unknown", |(name, _)| name)
}

impl std::fmt::Display for Unit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(name(&UNITS, self))
    }
}

impl std::fmt::Display for Scalar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(plain) => f.write_str(name(&PLAIN_TYPES, plain)),
            Self::Date => f.write_str("date"),
            Self::Timestamp(unit) => write!(f, "timestamp({unit})"),
            Self::Datetime(unit) => write!(f, "datetime({unit})"),
        }
    }
}

impl std::fmt::Display for Type {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::One(scalar) => scalar.fmt(f),
            Self::List(scalar) => write!(f, "list<{scalar}>"),
        }
    }
}

// --- Suggestions ---

/// The candidate that `name` is probably a misspelling of.
pub(crate) fn closest<'a>(
    name: &str,
    candidates: impl Iterator<Item = &'a str>,
) -> Option<&'a str> {
    // Up to a third of the letters: `rows` for `row`, but not for `path`.
    let limit = name.chars().count().div_ceil(3);
    candidates
        .map(|candidate| (distance(name, candidate), candidate))
        .filter(|(distance, _)| *distance <= limit)
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, candidate)| candidate)
}

/// How many letters to add, drop or change to turn one name into the other.
/// Upper and lower case count as the same letter.
fn distance(a: &str, b: &str) -> usize {
    let letters = |text: &str| -> Vec<char> { text.to_lowercase().chars().collect() };
    let (a, b) = (letters(a), letters(b));
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, letter) in a.iter().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, other) in b.iter().enumerate() {
            let change = diagonal + usize::from(letter != other);
            diagonal = row[j + 1];
            row[j + 1] = change.min(row[j] + 1).min(diagonal + 1);
        }
    }
    row[b.len()]
}

#[cfg(test)]
mod tests {
    use super::super::Refused;
    use super::super::schema::assert_agrees;
    use super::*;
    use rstest::rstest;

    // --- Files that are fine ---

    fn load(yaml: &str) -> Mapping {
        assert_agrees(yaml);
        Mapping::from_yaml(yaml).unwrap_or_else(|refused| match refused {
            Refused::Problems(problems) => {
                let lines: Vec<String> = problems.iter().map(Problem::to_string).collect();
                panic!("{yaml}\n{}", lines.join("\n"))
            }
            Refused::Unreadable(error) => panic!("{yaml}\n{error}"),
        })
    }

    /// The columns of a table `t`, next to a few others to refer to.
    fn file(rows: &str, columns: &str) -> String {
        format!(
            "version: 2-preview\n\
             tables:\n  \
               stations: {{rows: /r/station, columns: {{}}}}\n  \
               deep: {{rows: /r/**/deep, columns: {{}}}}\n  \
               trades: {{rows: [/r/buy, /r/x/sell], columns: {{}}}}\n  \
               doc: {{rows: /, columns: {{}}}}\n  \
               t: {{rows: {rows}, columns: {{{columns}}}}}\n"
        )
    }

    fn column(rows: &str, column: &str) -> Source {
        let mapping = load(&file(rows, &format!("v: {column}")));
        mapping.tables[4].columns[0].source.clone()
    }

    fn read(rows: &str, block: &str) -> Read {
        match column(rows, block) {
            Source::Read(read) => *read,
            other => panic!("expected a value from the document, got {other:?}"),
        }
    }

    fn steps(path: &str) -> Vec<Step> {
        Path::parse(path, &Names::default()).unwrap().steps
    }

    #[test]
    fn the_example_of_the_format_is_understood() {
        let mapping = load(
            r#"
version: 2-preview
tables:
  stations:
    rows: /report/station
    columns:
      station_id: {key: stations}
      code:       "@id"
      name:       {path: name, nullable: true}
  readings:
    rows: /report/station/readings/reading
    columns:
      station_id: {key: stations}
      time:       {path: "@time", type: timestamp(ms)}
      value:      {path: value, type: float64, nullable: true}
      unit:       ../@unit
"#,
        );
        assert_eq!(mapping.options, Options::default());
        let [stations, readings] = mapping.tables.as_slice() else {
            panic!("expected two tables")
        };
        let names = |table: &Table| -> Vec<String> {
            table
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect()
        };
        assert_eq!(names(stations), ["station_id", "code", "name"]);
        assert_eq!(names(readings), ["station_id", "time", "value", "unit"]);
        assert_eq!(readings.columns[0].source, Source::Key(0));
        let read = |index: usize| match &readings.columns[index].source {
            Source::Read(read) => read,
            other => panic!("expected a value from the document, got {other:?}"),
        };
        let time = Type::One(Scalar::Timestamp(Unit::Millisecond));
        assert_eq!(read(1).data_type, time);
        assert_eq!(read(2).missing, Missing::Null);
        let unit = &read(3).places[0];
        assert_eq!(unit.steps, steps("/report/station/readings"));
        assert_eq!(unit.attribute.as_ref().unwrap().local, "unit");
        assert_eq!(unit.shared, Some(3));
    }

    #[test]
    fn the_nearest_default_counts_where_it_has_an_effect() {
        let mapping = load(
            r#"
version: 2-preview
defaults: {whitespace: keep, null_values: [N/A, "-"], on_invalid: missing, on_repeat: last}
tables:
  items:
    rows: /data/item
    defaults: {text: own, on_repeat: first}
    columns:
      note:  {path: note, nullable: true}
      code:  {path: "@code", null_values: []}
      count: {path: count, type: int32, default: 0}
      tags:  {path: tag, type: list<string>}
  others:
    rows: /data/other
    columns:
      inside:  value
      outside: ../@unit
"#,
        );
        let read = |table: usize, column: usize| match &mapping.tables[table].columns[column].source
        {
            Source::Read(read) => read.as_ref().clone(),
            other => panic!("expected a value from the document, got {other:?}"),
        };
        let (note, code, count, tags) = (read(0, 0), read(0, 1), read(0, 2), read(0, 3));
        assert_eq!(note.whitespace, Whitespace::Keep);
        assert_eq!(note.null_values, ["N/A", "-"]);
        assert_eq!((note.text, note.on_repeat), (Text::Own, OnRepeat::First));
        // Text cannot be invalid, and an attribute has no markup.
        assert!(!note.invalid_is_missing);
        assert_eq!(code.text, Text::Plain);
        assert!(code.null_values.is_empty());
        assert!(count.invalid_is_missing);
        assert_eq!(count.missing, Missing::Default("0".to_string()));
        assert!(tags.null_values.is_empty());
        assert_eq!((tags.text, tags.on_repeat), (Text::Own, OnRepeat::Error));

        assert_eq!(read(1, 0).on_repeat, OnRepeat::Last);
        assert!(read(1, 0).null_values.is_empty());
        // Which would give the rows before the last value another one.
        assert_eq!(read(1, 1).on_repeat, OnRepeat::Error);
    }

    #[test]
    fn options_are_read() {
        let mapping = load(
            r#"
version: 2-preview
options:
  namespaces: {m: "http://example.com/measure"}
  stop_after: [/m:report/header, /**/end]
  unmatched: error
  truncated: accept
  max_value_bytes: 1000
tables:
  readings: {rows: "/m:report/m:reading", columns: {v: "m:value", id: "@id", l: "@xml:lang"}}
"#,
        );
        let options = &mapping.options;
        assert_eq!(options.stop_after.len(), 2);
        assert!(options.unmatched_is_error && options.accept_truncated);
        assert_eq!(options.max_value_bytes, Some(1000));
        let Step::Element { name, .. } = &mapping.tables[0].rows[0].steps[1] else {
            panic!("expected an element")
        };
        let name = name.as_ref().unwrap();
        assert_eq!(
            name.namespace.as_deref(),
            Some("http://example.com/measure")
        );

        let literal = load(
            "{version: 2-preview, options: {names: literal}, \
             tables: {t: {rows: '/m:r', columns: {}}}}",
        );
        assert!(literal.options.names.literal);
        assert!(literal.tables[0].columns.is_empty());
    }

    /// `path | shared`, where nothing is shared if the value is in the row.
    #[rstest]
    #[case("/r/a", "x/y", "/r/a/x/y", None)]
    #[case("/r/a", ".", "/r/a", None)]
    #[case("/", "/r/x", "/r/x", None)]
    #[case("/", "r/x", "/r/x", None)]
    #[case("/r/a", "/r/a/x", "/r/a/x", None)]
    #[case("/r/a", "../a/x", "/r/a/x", None)]
    #[case("/r/a", "../x", "/r/x", Some(1))]
    #[case("/r/a/b", "../../x/y", "/r/x/y", Some(1))]
    #[case("/r/a", "../../@x", "/", None)]
    #[case("/r/p[@t='x']", "../p[@t='y']/v", "/r/p[@t='y']/v", Some(1))]
    #[case("/r/**/a", "**/x", "/r/**/a/**/x", None)]
    #[case("/r/**/a", "/r/**/a/x", "/r/**/a/x", None)]
    fn a_path_leads_from_the_row(
        #[case] rows: &str,
        #[case] path: &str,
        #[case] expected: &str,
        #[case] shared: Option<usize>,
    ) {
        let block = format!("{{path: \"{path}\"}}");
        if expected == "/" {
            let problems = problems(&file(&format!("\"{rows}\""), &format!("v: {block}")));
            assert!(problems[0].contains("the document itself has no attributes"));
            return;
        }
        let read = read(&format!("\"{rows}\""), &block);
        assert_eq!(read.places.len(), 1);
        assert_eq!(read.places[0].steps, steps(expected));
        assert_eq!(read.places[0].shared, shared);
    }

    #[test]
    fn rows_below_a_wildcard_can_read_attributes_that_are_surely_outside() {
        for (path, shared) in [("/r/@x", 1), ("/r/head/@x", 1)] {
            let read = read("/r/**/a", &format!("\"{path}\""));
            assert_eq!(read.places[0].shared, Some(shared), "{path}");
        }
    }

    #[test]
    fn every_kind_of_row_has_its_own_places() {
        let read_places = |rows, path| read(rows, path).places;
        let places = read_places("[/r/buy, /r/sell]", "{path: [new, old]}");
        let found: Vec<_> = places.iter().map(|place| place.steps.clone()).collect();
        let expected = ["/r/buy/new", "/r/sell/new", "/r/buy/old", "/r/sell/old"];
        assert_eq!(found, expected.map(steps));
        // The same place from both, which the prototype read twice.
        let places = read_places("[/r/buy, /r/sell]", "../@date");
        assert_eq!(places.len(), 1);
        assert_eq!(places[0].shared, Some(1));
    }

    /// The rows in one element share its value, so it has to be the right one for
    /// all of them.
    #[rstest]
    #[case("[/r/a, /r/b]", "../@x", None)]
    #[case("[/r/g/a, /r/b]", "/r/@x", None)]
    #[case("[/r/g/a, /r/b]", "/r/h/x", None)]
    #[case("[/r/g/a, /r/h/b]", "../@x", None)]
    #[case("[/r/g/a, '/r/*/b']", "../@x", None)]
    #[case("[/r/g/a, /r/b]", "../@x", Some(("/r/b", "/r/g/a")))]
    #[case("[/r/b, /r/g/a]", "../@x", Some(("/r/b", "/r/g/a")))]
    #[case("[/r/g/a, /r/b]", "/r/g/@x", Some(("/r/b", "/r/g/a")))]
    #[case("[/r/g/a, /r/b]", "[/r/g/x, ../x/@y]", Some(("/r/b", "/r/g/a")))]
    #[case("[/r/g/a, '/r/*/c/b']", "../@x", Some(("/r/g/a", "/r/*/c/b")))]
    #[case("[/r/a/b/b, '/r/*/c/c']", "['@j', ../../b/@j]", Some(("/r/*/c/c", "/r/a/b/b")))]
    fn a_value_from_outside_is_for_all_rows_there(
        #[case] rows: &str,
        #[case] path: &str,
        #[case] expected: Option<(&str, &str)>,
    ) {
        let yaml = file(rows, &format!("v: {{path: {path}}}"));
        let found = match Mapping::from_yaml(&yaml) {
            Ok(_) => vec![],
            Err(_) => problems(&yaml),
        };
        let expected = expected.map(|(row, other)| {
            format!(
                "what it finds for a row at '{row}' would also be given to the rows near it at \
                 '{other}', which look elsewhere; use one table for each kind of row"
            )
        });
        assert_eq!(found.len(), usize::from(expected.is_some()), "{found:?}");
        if let Some(expected) = expected {
            assert!(found[0].ends_with(&expected), "{found:?}");
        }
    }

    #[rstest]
    #[case("/r/station", "{key: stations}", Source::Key(0))]
    #[case("/r/station/x", "{key: stations}", Source::Key(0))]
    #[case("/r/**/deep/x", "{key: deep}", Source::Key(1))]
    #[case("[/r/buy/x, /r/x/sell]", "{key: trades}", Source::Key(2))]
    #[case("/a", "{key: doc}", Source::Key(3))]
    #[case("/a", "{key: t}", Source::Key(4))]
    #[case("/r/**/x", "{parent: stations}", Source::Parent(0))]
    #[case("/r/**/deep", "{parent: deep}", Source::Parent(1))]
    #[case("/r/**/x", "{parent: t}", Source::Parent(4))]
    #[case("/a", "{parent: doc}", Source::Parent(3))]
    #[case("/a", "{info: element}", Source::Info(Info::Element))]
    #[case("/", "{info: document}", Source::Info(Info::Document))]
    fn rows_are_numbered(#[case] rows: &str, #[case] block: &str, #[case] expected: Source) {
        assert_eq!(column(rows, block), expected);
    }

    #[rstest]
    #[case("/r/station/x", "{position: stations}", 0, "/r")]
    #[case("/r/station/x", "{position: stations, in: /}", 0, "/")]
    #[case("/r/station", "{position: t}", 4, "/r")]
    #[case("/a", "{position: t}", 4, "/")]
    #[case("/r/**/deep", "{position: deep, in: /r}", 1, "/r")]
    #[case("/r/buy", "{position: trades, in: /r}", 2, "/r")]
    fn positions_count_within_an_element(
        #[case] rows: &str,
        #[case] block: &str,
        #[case] table: usize,
        #[case] within: &str,
    ) {
        let within = steps(within);
        assert_eq!(column(rows, block), Source::Position { table, within });
    }

    #[rstest]
    #[case("string", "string")]
    #[case("bool", "bool")]
    #[case("uint8", "uint8")]
    #[case("float32", "float32")]
    #[case("date", "date")]
    #[case("timestamp(ns)", "timestamp(ns)")]
    #[case("datetime(s)", "datetime(s)")]
    #[case("list<int64>", "list<int64>")]
    #[case("list<timestamp(us)>", "list<timestamp(us)>")]
    fn types_have_one_name(#[case] name: &str, #[case] expected: &str) {
        let read = read("/r/a", &format!("{{path: v, type: {name}}}"));
        assert_eq!(read.data_type.to_string(), expected);
    }

    #[test]
    fn a_default_is_the_text_as_written() {
        let default = |block: &str| read("/r/a", block).missing;
        let text = |text: &str| Missing::Default(text.to_string());
        assert_eq!(default("{path: v, default: 1.50}"), text("1.50"));
        assert_eq!(default("{path: v, default: true}"), text("true"));
        assert_eq!(default("{path: v, default: ''}"), text(""));
        assert_eq!(
            default("{path: v, type: float64, default: NaN}"),
            text("NaN")
        );
        assert_eq!(default("{path: v, nullable: false}"), Missing::Error);
        let scaled = read("/r/a", "{path: v, type: float32, scale: 1e-3, offset: -2}");
        assert_eq!((scaled.scale, scaled.offset), (Some(1e-3), Some(-2.0)));
    }

    // --- Files that are not ---

    fn problems(yaml: &str) -> Vec<String> {
        assert_agrees(yaml);
        match Mapping::from_yaml(yaml) {
            Err(Refused::Problems(problems)) => problems.iter().map(Problem::to_string).collect(),
            Err(Refused::Unreadable(error)) => panic!("{yaml}\n{error}"),
            Ok(_) => Vec::new(),
        }
    }

    #[rstest]
    #[case("tables: {}", "The config does not say 'version: 2-preview'")]
    #[case("version: 2", "Version 2 of the config format is still a preview")]
    #[case("version: 3", "Unknown config version '3'")]
    #[case("version: 2-preview", "The config has no 'tables'")]
    #[case("{version: 2-preview, tables: {}}", "The config has no tables")]
    #[case("{version: 2-preview, tables: }", "The config has no tables")]
    fn a_file_says_what_it_is(#[case] yaml: &str, #[case] expected: &str) {
        let problems = problems(yaml);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].starts_with(expected), "{problems:?}");
    }

    #[rstest]
    #[case("t: {row: /a, columns: {}}", &[
        "Unknown key 'row' in table 't'; did you mean 'rows'?",
        "Table 't' has no 'rows'",
    ])]
    #[case("t: {rows: /a, xml_path: /a, columns: {}}", &[
        "Unknown key 'xml_path' in table 't'; that is version 1. The 'migrate' tool of \
         xml2arrow converts a file",
    ])]
    #[case("t: {rows: /a, columns: {}, color: red}", &[
        "Unknown key 'color' in table 't'; the keys here are rows, columns, defaults",
    ])]
    #[case("t: {rows: /a, rows: /b, columns: {}}", &["'rows' is written twice in table 't'"])]
    #[case("t: {rows: /a, columns: {v: x, v: y}}", &[
        "Column 'v' is written twice in table 't'; the first one would be lost",
    ])]
    #[case("t: {rows: /a, columns: {}}, t: {rows: /b, columns: {}}", &[
        "Table 't' is written twice in the config; the first one would be lost",
    ])]
    #[case("'': {rows: /a, columns: {'': x}}", &[
        "A table in the config has an empty name",
        "A column in table '' has an empty name",
    ])]
    #[case("t: ", &["Table 't' has no 'rows'", "Table 't' has no 'columns'"])]
    #[case("t: {rows: , columns: }", &[
        "'rows' in table 't' has no value",
        "'columns' in table 't' has no value; write 'columns: {}' for a table that only counts \
         its rows",
    ])]
    #[case("t: {rows: [], columns: {}}", &["'rows' in table 't' has no value"])]
    #[case("t: {rows: item, columns: {}}", &[
        "Path 'item' in 'rows' of table 't': it must start with '/'",
    ])]
    #[case("t: {rows: //item, columns: {v: x, w: '@y'}}", &[
        "Path '//item' in 'rows' of table 't': '//' is not supported; write '/**/item' for any \
         depth",
    ])]
    #[case("t: {rows: [a, /b/@c], columns: {}}", &[
        "Path 'a' in 'rows' of table 't': it must start with '/'",
        "Path '/b/@c' in 'rows' of table 't': it must name an element, not an attribute",
    ])]
    #[case("t: {rows: /a, columns: {}, defaults: {type: int8, whitespace: strip}}", &[
        "Unknown key 'type' in 'defaults' of table 't'; the keys here are whitespace, text, \
         on_repeat, on_invalid, null_values",
        "'whitespace' in 'defaults' of table 't' must be trim, keep or collapse, not 'strip'",
    ])]
    fn tables_are_checked(#[case] tables: &str, #[case] expected: &[&str]) {
        let yaml = format!("version: 2-preview\ntables: {{{tables}}}");
        assert_eq!(problems(&yaml), expected);
    }

    #[rstest]
    #[case(
        "{names: exact}",
        "'names' in 'options' must be local or literal, not 'exact'"
    )]
    #[case(
        "{names: literal, namespaces: {m: u}}",
        "'names: literal' compares names"
    )]
    #[case("{namespaces: {xml: u}}", "'xml' cannot be used as a prefix")]
    #[case("{namespaces: {'a:b': u}}", "'a:b' cannot be used as a prefix")]
    #[case(
        "{namespaces: {m: }}",
        "'namespaces' in 'options' must be a map from prefixes"
    )]
    #[case(
        "{namespaces: {m: u, m: w}}",
        "Prefix 'm' is written twice in 'options'"
    )]
    #[case(
        "{stop_after: [/]}",
        "Path '/' in 'stop_after' of 'options': it is the whole document"
    )]
    #[case(
        "{stop_after: [a]}",
        "Path 'a' in 'stop_after' of 'options': it must start with '/'"
    )]
    #[case(
        "{stop_at_paths: [/a]}",
        "Unknown key 'stop_at_paths' in 'options'; that is version 1"
    )]
    #[case(
        "{unmatched: true}",
        "'unmatched' in 'options' must be ignore or error, not 'true'"
    )]
    #[case("{truncated: }", "'truncated' in 'options' has no value")]
    #[case(
        "{max_value_bytes: -1}",
        "'max_value_bytes' in 'options' must be a whole number"
    )]
    fn options_are_checked(#[case] options: &str, #[case] expected: &str) {
        let tables = "tables: {t: {rows: /a, columns: {}}}";
        let problems = problems(&format!("version: 2-preview\noptions: {options}\n{tables}"));
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].starts_with(expected), "{problems:?}");
    }

    #[rstest]
    // Sources.
    #[case(
        "/r/a",
        "",
        "Column 'v' in table 't' needs exactly one of 'path', 'key', 'parent', 'position' and 'info'"
    )]
    #[case(
        "/r/a",
        "{path: x, key: t}",
        "needs exactly one of 'path', 'key', 'parent', 'position' and 'info', but has 'path' and 'key'"
    )]
    #[case(
        "/r/a",
        "{key: t, type: int8}",
        "sets 'type', which has no effect with 'key'"
    )]
    #[case(
        "/r/a",
        "{key: t, in: /r}",
        "sets 'in', which has no effect without 'position'"
    )]
    #[case(
        "/r/a",
        "{path: x, nulable: true}",
        "Unknown key 'nulable' in column 'v' in table 't'; did you mean 'nullable'?"
    )]
    // Tables.
    #[case(
        "/r/a",
        "{key: station}",
        "refers to table 'station', which does not exist; did you mean 'stations'?"
    )]
    #[case("/r/a", "{key: q}", "refers to table 'q', which does not exist")]
    #[case(
        "/r/*",
        "{key: stations}",
        "a row at '/r/*' does not always lie in a row of 'stations' (/r/station); use 'parent: stations', which can be null"
    )]
    #[case(
        "/r/a",
        "{key: stations}",
        "a row at '/r/a' never lies in a row of 'stations' (/r/station)"
    )]
    #[case(
        "[/r/buy, /r/a]",
        "{key: trades}",
        "a row at '/r/a' never lies in a row of 'trades' (/r/buy, /r/x/sell)"
    )]
    #[case(
        "/r/a",
        "{position: stations}",
        "a row at '/r/a' never lies in a row of 'stations' (/r/station)"
    )]
    #[case(
        "/r/a",
        "{parent: stations}",
        "a row at '/r/a' never lies inside a row of 'stations', so 'parent' would always be null"
    )]
    #[case("/r/a", "{parent: t}", "so 'parent' would always be null")]
    #[case("/r/a", "{position: doc}", "table 'doc' has one row per document")]
    #[case(
        "/r/**/deep",
        "{position: deep}",
        "the rows of 'deep' can be at any depth, so add 'in'"
    )]
    #[case(
        "/r/buy",
        "{position: trades}",
        "the rows of 'trades' have different parent elements, so add 'in'"
    )]
    #[case(
        "/r/a",
        "{position: t, in: /r/a}",
        "'in: /r/a' is not an element around the rows of 't'"
    )]
    #[case(
        "/r/a",
        "{position: t, in: /**/r}",
        "Path '/**/r' in 'in' of column 'v' in table 't': '**' could mean several elements"
    )]
    #[case(
        "/",
        "{info: element}",
        "'info' in column 'v' in table 't' must be line, byte or document for a row that is the whole document, not 'element'"
    )]
    // Paths out of the row.
    #[case("/r/a", "../../../@x", "it leads above the top of the document")]
    #[case("/r/a", "/", "the document itself has no text")]
    #[case("/r/**/a", "../@x", "it leaves the row through '**'")]
    #[case("/r/**/a", "../../@x", "it leaves the row through '**'")]
    #[case("/r/**/a/b", "/r/**/a/@x", "it leaves the row through '**'")]
    #[case("/r/a", "..", "only its attributes can be read")]
    #[case("/r/**/a", "/r/head", "only its attributes can be read")]
    #[case("/r/a", "{path: '../*'}", "could also lead into the row at '/r/a'")]
    #[case("/r/a", "{path: '../*/@x'}", "could also lead into the row at '/r/a'")]
    #[case("/r/a", "/r/**/@x", "could also lead into the row at '/r/a'")]
    #[case("[/r/a, /r/b]", "../a/@x", "could also lead into the row at '/r/a'")]
    #[case("[/r/a, /r/b]", "../*/x/@y", "could also lead into the row at '/r/a'")]
    #[case(
        "\"/r/p[@t='1']/a\"",
        "{path: \"/r/p[@u='2']/x\"}",
        "it leaves the row path '/r/p[@t='1']/a' at a step that could still be the same"
    )]
    #[case(
        "/r/a",
        "{path: ../@x, type: list<string>}",
        "reads '../@x' from outside the row, so it cannot have a list type"
    )]
    #[case(
        "/r/a",
        "{path: ../x, on_repeat: last}",
        "reads '../x' from outside the row, so it cannot have 'on_repeat: last'"
    )]
    // Settings.
    #[case(
        "/r/a",
        "{path: x, type: decimal(10}",
        "Unknown type 'decimal(10' for column 'v' in table 't'; put a type with a comma in quotes"
    )]
    #[case(
        "/r/a",
        "{path: x, type: timestamp}",
        "Unknown type 'timestamp' for column 'v'"
    )]
    #[case(
        "/r/a",
        "{path: x, type: list<list<int8>>}",
        "Unknown type 'list<list<int8>>'"
    )]
    #[case(
        "/r/a",
        "{path: x, default: }",
        "has 'default: null'; write 'nullable: true' instead"
    )]
    #[case(
        "/r/a",
        "{path: x, default: null}",
        "has 'default: null'; write 'nullable: true' instead"
    )]
    #[case(
        "/r/a",
        "{path: x, default: a, nullable: true}",
        "has both 'nullable: true' and 'default'"
    )]
    #[case(
        "/r/a",
        "{path: x, type: int8, default: 300}",
        "The default '300' of column 'v' in table 't' is not a valid int8"
    )]
    #[case(
        "/r/a",
        "{path: x, type: int8, default: ''}",
        "The default '' of column 'v' in table 't' is not a valid int8"
    )]
    #[case(
        "/r/a",
        "{path: x, nullable: yes}",
        "'nullable' in column 'v' in table 't' must be true or false, not 'yes'"
    )]
    #[case(
        "/r/a",
        "{path: x, null_values: [a]}",
        "sets 'null_values', which makes a value count as missing"
    )]
    #[case(
        "/r/a",
        "{path: x, type: int8, on_invalid: missing}",
        "sets 'on_invalid', which makes a value count as missing"
    )]
    #[case(
        "/r/a",
        "{path: x, on_invalid: error}",
        "sets 'on_invalid', which has no effect on type string"
    )]
    #[case(
        "/r/a",
        "{path: x, type: int8, scale: 2}",
        "sets 'scale', which has no effect on type int8"
    )]
    #[case(
        "/r/a",
        "{path: x, type: float32, scale: inf}",
        "'scale' in column 'v' in table 't' must be a number, not 'inf'"
    )]
    #[case(
        "/r/a",
        "{path: x, type: list<int8>, nullable: true}",
        "sets 'nullable', which has no effect on a list"
    )]
    #[case(
        "/r/a",
        "{path: x, type: list<string>, null_values: [a]}",
        "sets 'null_values', which has no effect on a list"
    )]
    #[case(
        "/r/a",
        "{path: x, type: int8, whitespace: keep}",
        "sets 'whitespace', which has no effect on type int8 without 'null_values'"
    )]
    #[case(
        "/r/a",
        "{path: '@x', text: own}",
        "sets 'text', which has no effect on an attribute"
    )]
    fn columns_are_checked(#[case] rows: &str, #[case] column: &str, #[case] expected: &str) {
        let is_plain = !column.starts_with('{') && !column.is_empty();
        let column = match is_plain {
            true => format!("\"{column}\""),
            false => column.to_string(),
        };
        let problems = problems(&file(rows, &format!("v: {column}")));
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains(expected), "{}", problems[0]);
    }

    #[test]
    fn all_problems_are_reported_at_once() {
        let problems = problems(
            "version: 2-preview\n\
             option: {}\n\
             tables:\n  \
               a: {rows: x, columns: {v: y//z, w: {path: q, nullable: maybe}}}\n  \
               b: {rows: /b, columns: {k: {key: a}, l: {key: c}, m: {path: x, type: text}}}\n",
        );
        let expected = [
            "Unknown key 'option' in the config; did you mean 'options'?",
            "Path 'x' in 'rows' of table 'a': it must start with '/'",
            "Path 'y//z' in 'path' of column 'v' in table 'a'",
            "'nullable' in column 'w' in table 'a' must be true or false",
            "Column 'l' in table 'b' refers to table 'c', which does not exist",
            "Unknown type 'text' for column 'm' in table 'b'",
        ];
        assert_eq!(problems.len(), expected.len(), "{problems:#?}");
        for (problem, expected) in problems.iter().zip(expected) {
            assert!(problem.starts_with(expected), "{problem}");
        }
    }

    /// Whatever is in a file, it is accepted or refused, and nothing panics.
    #[test]
    fn damaged_files_do_not_panic() {
        let whole = file(
            "[/r/a, \"/r/**/p[@t='1']\"]",
            "a: '../@x', b: {path: [x, ./y], type: list<int8>}, c: {position: t, in: /r}, \
             d: {path: z, type: float64, default: 1.5, scale: 2, null_values: ['', é]}",
        );
        let pieces = [
            "", "/", "..", "**", "'", "[", "]", "{", ":", " ", "@", "é", "\n", "null",
        ];
        // A small generator of its own, so that a failure can be repeated.
        let mut state = 1_u32;
        let mut random = |below: usize| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 8) as usize % below
        };
        let (mut accepted, mut refused) = (0, 0);
        for _ in 0..5_000 {
            let mut letters: Vec<String> = whole.chars().map(String::from).collect();
            for _ in 0..=random(3) {
                let at = random(letters.len());
                letters[at] = pieces[random(pieces.len())].to_string();
            }
            assert_agrees(&letters.concat());
            match Mapping::from_yaml(letters.concat()) {
                Ok(_) => accepted += 1,
                Err(Refused::Problems(problems)) => {
                    refused += 1;
                    assert!(
                        problems
                            .iter()
                            .all(|problem| !problem.to_string().is_empty())
                    );
                }
                Err(Refused::Unreadable(_)) => {}
            }
        }
        // Otherwise this test looks at nothing.
        assert!(refused > 500, "{accepted} accepted, {refused} refused");
    }
}
