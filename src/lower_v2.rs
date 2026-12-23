//! Version 2 of the configuration format, as a plan.
//!
//! The checks have settled what a file means, so there is little left to decide
//! here. What remains is to turn "where does this column get its value" into
//! "what is there to do at this element", which is what the engine asks.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};

use crate::config::DType;
use crate::mapping::{self, Mapping, Read, Scalar, Source, Step, Type, Whitespace};
use crate::plan::{
    CellRules, ColumnPlan, CounterPlan, DefaultValue, MappedPlan, MappedTable, Missing, NumberPlan,
    Options, Plan, TablePlan, Take,
};
use paths::{DOCUMENT, Paths, Spot, TakeMark};

mod paths;

/// Why a checked file has no plan.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// A part of the format that is not finished.
    NotYet(&'static str),
    /// So many `**` that the paths together can be in too many states.
    TooLarge,
    /// A path that can never find anything, because what it leads to lies in
    /// another row of the same table.
    OnlyInInnerRows {
        table: String,
        column: String,
        path: String,
    },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotYet(what) => write!(f, "{what} cannot be used yet"),
            Self::TooLarge => f.write_str(
                "the paths can be combined in too many ways, because of '**' followed by '*', or \
                 conditions on many different attributes; use names instead where possible",
            ),
            Self::OnlyInInnerRows {
                table,
                column,
                path,
            } => write!(
                f,
                "Path '{path}' in 'path' of column '{column}' in table '{table}' never finds \
                 anything: it leads into another row of the same table, and values belong to the \
                 innermost row; use 'parent' to link the two rows"
            ),
        }
    }
}

pub(crate) fn lower(mapping: &Mapping) -> Result<Plan, Refused> {
    let mut lowering = Lowering {
        paths: Paths::new(),
        counters: Vec::new(),
        written: Vec::new(),
    };
    let options = &mapping.options;
    let max_value_bytes = options.max_value_bytes.unwrap_or(usize::MAX);

    let mut tables = Vec::with_capacity(mapping.tables.len());
    let mut mapped_tables = Vec::with_capacity(mapping.tables.len());
    let mut columns = Vec::new();
    let mut rules = Vec::new();
    for (index, table) in mapping.tables.iter().enumerate() {
        lowering.paths.add_table(table.rows.len());
        for (kind, rows) in table.rows.iter().enumerate() {
            let spot = lowering.paths.follow(DOCUMENT, &rows.steps)?;
            lowering.paths.marks(spot).rows.push((index, kind));
        }

        let first = columns.len();
        let mut numbers = Vec::new();
        // For each column of the schema, whether it is a value.
        let mut made = Vec::with_capacity(table.columns.len());
        let mut fields = Vec::with_capacity(table.columns.len());
        for column in &table.columns {
            let mut number = |counter, is_parent, data_type| {
                numbers.push(NumberPlan { counter, is_parent });
                (false, Field::new(&column.name, data_type, is_parent))
            };
            let (is_value, field) = match &column.source {
                Source::Key(of) => {
                    let counter = lowering.counter(mapping, *of, None)?;
                    number(counter, false, DataType::UInt64)
                }
                Source::Parent(of) => {
                    let counter = lowering.counter(mapping, *of, None)?;
                    number(counter, true, DataType::UInt64)
                }
                Source::Position { table: of, within } => {
                    let counter = lowering.counter(mapping, *of, Some(within))?;
                    number(counter, false, DataType::UInt32)
                }
                Source::Read(read) => {
                    let scopes = lowering.places(table, index, columns.len(), read)?;
                    let plan = column_plan(&column.name, index, read)?;
                    let field = plan.field.as_ref().clone();
                    rules.push(cell_rules(read, &plan, scopes, max_value_bytes));
                    columns.push(plan);
                    (true, field)
                }
                Source::Info(_) => return Err(Refused::NotYet("info")),
            };
            made.push(is_value);
            fields.push(Arc::new(field));
        }

        let (mut number, mut value) = (0, numbers.len());
        let order = made.into_iter().map(|is_value| {
            let next = if is_value { &mut value } else { &mut number };
            *next += 1;
            *next - 1
        });
        mapped_tables.push(MappedTable {
            order: order.collect(),
            numbers,
        });
        let paths: Vec<&str> = table.rows.iter().map(|rows| rows.path.as_str()).collect();
        tables.push(TablePlan {
            name: Arc::from(table.name.as_str()),
            path: paths.join(", "),
            schema: Arc::new(Schema::new(fields)),
            counters: Vec::new(),
            columns: first..columns.len(),
            is_structural: table.columns.is_empty(),
        });
    }
    for steps in &options.stop_after {
        let spot = lowering.paths.follow(DOCUMENT, steps)?;
        lowering.paths.marks(spot).stops = true;
    }

    let Lowering {
        paths,
        counters,
        written,
    } = lowering;
    let compiled = paths.compile()?;
    let is_lost = |written: &Written| written.spots.iter().all(|&spot| !compiled.reached[spot]);
    if let Some(lost) = written.into_iter().find(is_lost) {
        let column: &ColumnPlan = &columns[lost.column];
        return Err(Refused::OnlyInInnerRows {
            table: mapping.tables[column.table].name.clone(),
            column: column.field.name().clone(),
            path: lost.path,
        });
    }
    Ok(Plan {
        tables,
        columns,
        nodes: compiled.nodes,
        options: Options {
            check_end_names: true,
            check_attributes: true,
            strip_namespaces: !options.names.literal,
            trim_text: false,
            allow_truncated_input: options.accept_truncated,
            error_on_unmatched_fields: options.unmatched_is_error,
            max_value_bytes,
            reads_attributes: true,
            has_stop_paths: !options.stop_after.is_empty(),
        },
        mapped: Some(Box::new(MappedPlan {
            actions: compiled.actions,
            rules,
            counters: counters.into_iter().map(|(_, plan)| plan).collect(),
            choices: compiled.choices,
            tables: mapped_tables,
        })),
    })
}

/// A table, and the element in which its rows are counted. `None` is a key,
/// which goes on forever.
type Counted = (usize, Option<Vec<Step>>);

struct Lowering {
    paths: Paths,
    counters: Vec<(Counted, CounterPlan)>,
    written: Vec<Written>,
}

/// A path as it is in the file, to check that it can find anything.
struct Written {
    column: usize,
    path: String,
    /// Everywhere it leads. Some kinds of row may not have such a place.
    spots: Vec<Spot>,
}

impl Lowering {
    /// The counter for the rows of a table. Columns that count the same share
    /// one.
    fn counter(
        &mut self,
        mapping: &Mapping,
        table: usize,
        within: Option<&Vec<Step>>,
    ) -> Result<usize, Refused> {
        let counted = (table, within.cloned());
        if let Some(known) = self
            .counters
            .iter()
            .position(|(known, _)| *known == counted)
        {
            return Ok(known);
        }
        let counter = self.counters.len();
        for rows in &mapping.tables[table].rows {
            let spot = self.paths.follow(DOCUMENT, &rows.steps)?;
            push_new(&mut self.paths.marks(spot).counts, counter);
        }
        if let Some(within) = within {
            let spot = self.paths.follow(DOCUMENT, within)?;
            self.paths.marks(spot).restarts.push(counter);
        }
        let is_key = within.is_none();
        self.counters.push((counted, CounterPlan { table, is_key }));
        Ok(counter)
    }

    /// Enters the places a column reads, and returns `CellRules::scopes`.
    fn places(
        &mut self,
        table: &mapping::Table,
        index: usize,
        column: usize,
        read: &Read,
    ) -> Result<Vec<usize>, Refused> {
        let mut spots = Vec::with_capacity(read.places.len());
        let mut scopes: Vec<Spot> = Vec::new();
        let mut depths = Vec::new();
        for place in &read.places {
            let (element, take) = match place.shared {
                None => {
                    // Checked: these steps start with those of the row.
                    let kind = place.row.unwrap_or_default();
                    let steps = &place.steps[table.rows[kind].steps.len()..];
                    let row = self.paths.row(index, kind);
                    let element = self.paths.follow(row, steps)?;
                    (element, Take::in_row(column, index))
                }
                Some(shared) => {
                    let spot = self.paths.follow(DOCUMENT, &place.steps[..shared])?;
                    let known = scopes.iter().position(|scope| *scope == spot);
                    let scope = known.unwrap_or_else(|| {
                        scopes.push(spot);
                        depths.push(shared);
                        let forgets = &mut self.paths.marks(spot).forgets;
                        forgets.push((column, scopes.len() - 1));
                        scopes.len() - 1
                    });
                    let element = self.paths.follow(DOCUMENT, &place.steps)?;
                    (element, Take::outside(column, scope))
                }
            };
            let (spot, text) = match &place.attribute {
                Some(name) => (self.paths.attribute(element, name)?, None),
                None => (element, Some(read.text)),
            };
            spots.push(spot);
            let takes = &mut self.paths.marks(spot).takes;
            // Two kinds of row read the same place, seen from the row.
            if takes.iter().all(|mark| mark.take.column != column) {
                takes.push(TakeMark { take, text });
            }
        }
        for (path, places) in &read.paths {
            self.written.push(Written {
                column,
                path: path.clone(),
                spots: places.iter().map(|&place| spots[place]).collect(),
            });
        }
        Ok(depths)
    }
}

fn push_new<T: PartialEq>(list: &mut Vec<T>, item: T) {
    if !list.contains(&item) {
        list.push(item);
    }
}

fn column_plan(name: &str, table: usize, read: &Read) -> Result<ColumnPlan, Refused> {
    let Type::One(Scalar::Plain(data_type)) = read.data_type else {
        return Err(Refused::NotYet(match read.data_type {
            Type::List(_) => "lists",
            Type::One(_) => "dates and times",
        }));
    };
    let nullable = read.missing == mapping::Missing::Null;
    let mut places: Vec<String> = Vec::new();
    for place in &read.places {
        push_new(&mut places, place.to_string());
    }
    Ok(ColumnPlan {
        field: Arc::new(Field::new(name, data_type.as_arrow_type(), nullable)),
        path: places.join(", "),
        table,
        data_type,
        nullable,
        scale: read.scale,
        offset: read.offset,
    })
}

fn cell_rules(
    read: &Read,
    plan: &ColumnPlan,
    scopes: Vec<usize>,
    max_value_bytes: usize,
) -> CellRules {
    let is_text = plan.data_type == DType::Utf8;
    CellRules {
        scopes,
        is_text,
        // Around a number or boolean whitespace never matters, except that
        // `null_values` are compared with what is left. Trimmed, a blank
        // element is an empty one, and may be followed by one with a value.
        whitespace: match is_text || !read.null_values.is_empty() {
            true => read.whitespace,
            false => Whitespace::Trim,
        },
        on_repeat: read.on_repeat,
        max_value_bytes,
        null_values: read
            .null_values
            .iter()
            .map(|text| text.as_bytes().to_vec())
            .collect(),
        invalid_is_missing: read.invalid_is_missing,
        missing: match &read.missing {
            mapping::Missing::Error => Missing::Error,
            mapping::Missing::Null => Missing::Null,
            mapping::Missing::Default(text) => Missing::Default(Box::new(DefaultValue {
                text: text.as_bytes().to_vec(),
                plan: ColumnPlan {
                    field: Arc::clone(&plan.field),
                    path: plan.path.clone(),
                    scale: None,
                    offset: None,
                    ..*plan
                },
            })),
        },
    }
}

#[cfg(test)]
mod oracle;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BatchOptions, Error, Parser, SessionOptions};
    use arrow::array::RecordBatch;
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use indexmap::IndexMap;
    use rstest::rstest;

    // --- Helpers ---

    fn parser(yaml: &str) -> Parser {
        let mapping = Mapping::from_yaml(yaml).unwrap_or_else(|refused| panic!("{refused:?}"));
        Parser::from_mapping(&mapping).unwrap()
    }

    /// One table `t`.
    fn table(rows: &str, columns: &str) -> String {
        format!("version: 2-preview\ntables: {{t: {{rows: {rows}, columns: {{{columns}}}}}}}")
    }

    /// Reads a document in every way there is, which must agree.
    fn parse(yaml: &str, xml: &str) -> Result<IndexMap<String, RecordBatch>, Error> {
        outcome_of(&parser(yaml), xml)
    }

    pub(super) fn outcome_of(
        parser: &Parser,
        xml: &str,
    ) -> Result<IndexMap<String, RecordBatch>, Error> {
        let result = parser.parse_slice(xml.as_bytes());

        // A reader that hands out one byte at a time.
        let small = std::io::BufReader::with_capacity(1, xml.as_bytes());
        let read = parser.parse(small);
        let mut session = parser.session(SessionOptions::default()).unwrap();
        let in_session = session.parse_slice(xml.as_bytes());
        let in_session = in_session.and_then(|()| session.finish());
        let streamed = |rows| {
            let options = BatchOptions::default().with_max_rows_per_batch(rows);
            let batches = parser.parse_batches_slice(xml.as_bytes(), options);
            let batches: Vec<_> = batches.collect::<Result<_, _>>()?;
            let mut tables: IndexMap<String, Vec<RecordBatch>> = IndexMap::new();
            for batch in batches {
                assert!((1..=rows).contains(&batch.batch.num_rows()));
                let table = tables.entry(batch.table.to_string()).or_default();
                table.push(batch.batch);
            }
            Ok::<_, Error>(tables)
        };
        match &result {
            Ok(tables) => {
                assert_eq!(&read.unwrap(), tables);
                assert_eq!(&in_session.unwrap(), tables);
                for rows in [1, 2, 1000] {
                    let streamed = streamed(rows).unwrap();
                    for (name, table) in tables {
                        let batches = streamed.get(name).map_or(&[][..], Vec::as_slice);
                        let schema = table.schema();
                        let joined = arrow::compute::concat_batches(&schema, batches).unwrap();
                        assert_eq!(&joined, table, "streamed by {rows}");
                    }
                }
            }
            Err(error) => {
                let error = error.to_string();
                assert_eq!(read.unwrap_err().to_string(), error);
                assert_eq!(in_session.unwrap_err().to_string(), error);
                assert_eq!(streamed(1000).unwrap_err().to_string(), error);
            }
        }
        result
    }

    /// Rows as `a|b;c|d`, with `~` for null.
    pub(super) fn show(batch: &RecordBatch) -> String {
        let options = FormatOptions::new().with_null("~");
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
            .collect();
        let rows: Vec<String> = (0..batch.num_rows())
            .map(|row| {
                let cells: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
                cells.join("|")
            })
            .collect();
        rows.join(";")
    }

    /// The outcome of table `t`: its rows, or the error without its location.
    fn outcome(yaml: &str, xml: &str) -> String {
        match parse(yaml, xml) {
            Ok(tables) => show(&tables["t"]),
            Err(error) => {
                let error = error.to_string();
                let end = error.rfind(" (row ").or(error.rfind(" (byte "));
                format!("error: {}", &error[..end.unwrap_or(error.len())])
            }
        }
    }

    // --- Rows and numbers ---

    #[test]
    fn the_example_of_the_format_gives_its_tables() {
        // Without `time`, whose type comes later.
        let yaml = r#"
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
      time:       "@time"
      value:      {path: value, type: float64, nullable: true}
      unit:       ../@unit
"#;
        let xml = r#"
<report>
  <station id="S1">
    <name>North</name>
    <readings unit="hPa">
      <reading time="08:00"><value>1.5</value></reading>
      <reading time="09:00"/>
    </readings>
  </station>
  <station id="S2">
    <readings unit="K">
      <reading time="08:00"><value>3.0</value></reading>
    </readings>
  </station>
</report>"#;
        let tables = parse(yaml, xml).unwrap();
        assert_eq!(show(&tables["stations"]), "0|S1|North;1|S2|~");
        let expected = "0|08:00|1.5|hPa;0|09:00|~|hPa;1|08:00|3.0|K";
        assert_eq!(show(&tables["readings"]), expected);
        let schema = tables["readings"].schema();
        let types = schema
            .fields()
            .iter()
            .map(|f| (f.data_type(), f.is_nullable()));
        assert_eq!(
            types.collect::<Vec<_>>(),
            [
                (&DataType::UInt64, false),
                (&DataType::Utf8, false),
                (&DataType::Float64, true),
                (&DataType::Utf8, false),
            ]
        );
    }

    #[rstest]
    // Only the row element makes rows.
    #[case(
        "/r/a",
        "v: {path: v, nullable: true}",
        "<r><b/><a><v>1</v></a><a/></r>",
        "1;~"
    )]
    #[case("/r/a", "v: x", "<r/>", "")]
    #[case("/r/a", "v: x", "<q><a><x>1</x></a></q>", "")]
    // The element itself, and deeper ones.
    #[case("/r/a", "v: .", "<r><a>1</a><a> 2 </a></r>", "1;2")]
    #[case(
        "/r/a",
        "v: b/c, w: b/@d",
        "<r><a><b d='2'><c>1</c></b></a></r>",
        "1|2"
    )]
    // Two kinds of element in one table.
    #[case(
        "[/r/a, /r/x/b]",
        "v: '@i', w: w",
        "<r><a i='1'><w>x</w></a><x><b i='2'><w>y</w></b></x></r>",
        "1|x;2|y"
    )]
    #[case("[/r/a, /r/a]", "v: '@i'", "<r><a i='1'/></r>", "1")]
    // The whole document.
    #[case("/", "v: r/x, k: {key: t}", "<r><x>1</x></r>", "1|0")]
    #[case("/", "v: /r/@x", "<r x='1'/>", "1")]
    // Columns come out in the order they are written.
    #[case(
        "/r/a",
        "v: x, k: {key: t}, w: y, p: {position: t}",
        "<r><a><y>2</y><x>1</x></a></r>",
        "1|0|2|0"
    )]
    fn rows_are_made(
        #[case] rows: &str,
        #[case] columns: &str,
        #[case] xml: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(outcome(&table(rows, columns), xml), expected);
    }

    #[test]
    fn keys_go_on_and_positions_start_again() {
        let yaml = r"
version: 2-preview
tables:
  s: {rows: /r/g/s, columns: {}}
  t:
    rows: /r/g/s/i
    columns:
      key: {key: s}
      own: {key: t}
      in_g: {position: s}
      in_r: {position: s, in: /r}
      in_s: {position: t}
      in_document: {position: t, in: /}
";
        let xml = "<r><g><s><i/><i/></s><s/><s><i/></s></g><g><s><i/></s></g></r>";
        let expected = "0|0|0|0|0|0;0|1|0|0|1|1;2|2|2|2|0|2;3|3|0|3|0|3";
        assert_eq!(outcome(yaml, xml), expected);
        // A table without columns only counts.
        assert!(!parse(yaml, xml).unwrap().contains_key("s"));
    }

    #[test]
    fn tables_with_the_same_rows_are_independent() {
        let yaml = "
version: 2-preview
tables:
  t: {rows: /r/a, columns: {v: x, k: {key: u}}}
  u: {rows: /r/a, columns: {v: x, w: {path: y, nullable: true}}}
  w: {rows: /r/a, columns: {v: '@n'}}
";
        let xml = "<r><a n='1'><x>1</x></a><a n='2'><x>2</x><y>3</y></a></r>";
        let tables = parse(yaml, xml).unwrap();
        assert_eq!(show(&tables["t"]), "1|0;2|1");
        assert_eq!(show(&tables["u"]), "1|~;2|3");
        assert_eq!(show(&tables["w"]), "1;2");
    }

    // --- Values from outside the row ---

    #[rstest]
    #[case("u: ../@u", "<r><g u='1'><a/><a/></g><g u='2'><a/></g></r>", "1;1;2")]
    #[case(
        "u: ../u",
        "<r><g><u>1</u><a/><a/></g><g><u>2</u><a/></g></r>",
        "1;1;2"
    )]
    #[case("u: /r/u/v", "<r><u><v>1</v></u><g><a/></g><g><a/></g></r>", "1;1")]
    #[case("u: /r/@u", "<r u='1'><g><a/></g><g><a/></g></r>", "1;1")]
    // Not passed on to the next group.
    #[case(
        "u: {path: ../@u, nullable: true}",
        "<r><g u='1'><a/></g><g><a/></g></r>",
        "1;~"
    )]
    #[case(
        "u: {path: ../u, nullable: true}",
        "<r><g><u>1</u></g><g><a/></g></r>",
        "~"
    )]
    // An empty text is a value, an empty number is not.
    #[case("u: ../u", "<r><g><u/><a/><a/></g></r>", ";")]
    #[case(
        "u: {path: ../u, type: int8, nullable: true}",
        "<r><g><u/><a/><u/><a/></g></r>",
        "~;~"
    )]
    // Too late, unless no row needed it.
    #[case(
        "u: {path: ../u, nullable: true}",
        "<r><g><a/><u>1</u></g></r>",
        "error: Value for column 'u' at /r/g/u comes after a row that needed it; put it in a table \
         of its own and join"
    )]
    #[case(
        "u: {path: ../u, default: x}",
        "<r><g><a/><u/></g></r>",
        "error: Value for column 'u' at /r/g/u comes after a row that needed it; put it in a table \
         of its own and join"
    )]
    #[case(
        "u: {path: /r/u, type: int8, default: 0}",
        "<r><g><a/></g><g/><u>1</u></r>",
        "error: Value for column 'u' at /r/u comes after a row that needed it; put it in a table \
         of its own and join"
    )]
    #[case(
        "u: {path: ../u, nullable: true}",
        "<r><g><a/></g><g><u>1</u></g></r>",
        "~"
    )]
    // There in time, though it counts as missing.
    #[case(
        "u: {path: ../u, nullable: true, null_values: [x]}",
        "<r><g><u>x</u><a/><a/></g></r>",
        "~;~"
    )]
    // A second one is a repeat, also with rows in between.
    #[case(
        "u: ../u",
        "<r><g><u>1</u><a/><u>2</u></g></r>",
        "error: Duplicate value for field 'u' at path /r/g/u: element appeared more than once in a \
         single row (value already captured: '1')"
    )]
    #[case(
        "u: {path: ../u, on_repeat: first}",
        "<r><g><u>1</u><a/><u>2</u><a/></g></r>",
        "1;1"
    )]
    // From the row or from around it.
    #[case(
        "u: {path: ['@u', ../@u]}",
        "<r><g u='1'><a/></g><g><a u='2'/><a u='3'/></g></r>",
        "1;2;3"
    )]
    #[case(
        "u: {path: ['@u', ../@u], on_repeat: first}",
        "<r><g u='1'><a u='2'/><a/></g></r>",
        "1;1"
    )]
    #[case("u: {path: [u, ../u]}", "<r><g><u/><a><u>1</u></a><a/></g></r>", "1;")]
    // From two levels. The outer value outlives the inner element.
    #[case(
        "u: {path: [../@u, ../../@u]}",
        "<r u='1'><g><a/></g><g><a/></g></r>",
        "1;1"
    )]
    #[case(
        "u: {path: [../@u, ../../u], nullable: true}",
        "<r><g u='1'><a/></g><g><a/></g><g/><u>1</u></r>",
        "error: Value for column 'u' at /r/g/@u, /r/u comes after a row that needed it; put it in a \
         table of its own and join"
    )]
    fn values_from_outside_the_row(
        #[case] column: &str,
        #[case] xml: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(outcome(&table("/r/g/a", column), xml), expected);
    }

    #[test]
    fn different_kinds_of_row_have_different_surroundings() {
        let yaml = table("[/r/g/a, /r/h/b]", "u: {path: ../@u, nullable: true}");
        let xml = "<r><g u='1'><a/></g><h><b/></h><h u='2'><b/></h><g><a/></g></r>";
        assert_eq!(outcome(&yaml, xml), "1;~;2;~");
        // The first value ends with `g`. Skipping the second one would leave the
        // rows after `g` without it.
        let column = "u: {path: [../@u, /r/g/@z], on_repeat: first, nullable: true}";
        let yaml = table("[/r/g/a, /r/b]", column);
        let xml = "<r><g u='1' z='2'><a/></g><b/></r>";
        assert!(outcome(&yaml, xml).contains("Duplicate value"));
        assert_eq!(outcome(&yaml, "<r><g z='2'><a/></g><b/></r>"), "2;2");
        // The text lasts for all of `r`, the attribute on it only for `g`.
        let column = |more: &str| format!("u: {{path: [/r/g/u, ../u/@i], nullable: true{more}}}");
        let yaml = |more: &str| table("[/r/g/a, /r/b]", &column(more));
        let xml = |i: &str| format!("<r><g><u i='{i}'>1</u><a/></g><b/></r>");
        assert_eq!(outcome(&yaml(""), &xml("")), "1;1");
        let first = outcome(&yaml(", on_repeat: first"), &xml("2"));
        assert!(first.contains("Duplicate value"), "{first}");
        // A row elsewhere went without, which says nothing about this one.
        let yaml = table("[/r/g/a, /r/h/b]", "u: {path: ../u, nullable: true}");
        let xml = "<r><g><u>1</u><a/></g><h><b/></h><g><u>2</u><a/></g></r>";
        assert_eq!(outcome(&yaml, xml), "1;~;2");
    }

    // --- From XML to value ---

    #[rstest]
    // Whitespace.
    #[case("path: v", "<v>  a  b </v>", "a  b")]
    #[case("path: v, whitespace: keep", "<v>  a  b </v>", "  a  b ")]
    #[case("path: v, whitespace: collapse", "<v>  a \n b </v>", "a b")]
    #[case("path: v", "<v> a &amp; b </v>", "a & b")]
    #[case(
        "path: v, whitespace: collapse",
        "<v> a  &amp;  b<!-- x --> </v>",
        "a & b"
    )]
    #[case("path: v", "<v> <![CDATA[ a ]]> </v>", " a ")]
    #[case(
        "path: v, whitespace: collapse",
        "<v>  <![CDATA[  a ]]>  b</v>",
        "  a  b"
    )]
    #[case("path: v", "<v>&#32;a&#32;</v>", " a ")]
    #[case("path: v", "<v>a <![CDATA[]]></v>", "a")]
    #[case("path: v", "<v>a <![CDATA[]]>b</v>", "a b")]
    #[case("path: v, whitespace: collapse", "<v>a &#32; b</v>", "a   b")]
    // The same for attributes.
    #[case("path: v/@v", "<v v='  a  b '/>", "a  b")]
    #[case("path: v/@v, whitespace: keep", "<v v=' a\tb '/>", " a b ")]
    #[case("path: v/@v, whitespace: collapse", "<v v=' a\n\n b '/>", "a b")]
    #[case("path: v/@v", "<v v=' &#32;a &amp; b&#32; '/>", " a & b ")]
    #[case("path: v/@v, whitespace: collapse", "<v v='  a  &amp;  b '/>", "a & b")]
    #[case(
        "path: v/@v, whitespace: keep",
        "<v v=' a  &amp;\tb&#9;c '/>",
        " a  & b\tc "
    )]
    // Markup.
    #[case("path: v, text: own", "<v>a <b>bold</b> word</v>", "a  word")]
    #[case(
        "path: v, text: all",
        "<v>a <b>bo<i>l</i>d</b> word<c/></v>",
        "a bold word"
    )]
    #[case("path: v, text: all", "<v><b>&lt;</b><![CDATA[x]]></v>", "<x")]
    #[case(
        "path: v",
        "<v>a <b>bold</b></v>",
        "error: Element <b> inside column 'v' at /r/a/v, which reads plain text; set 'text: all' to \
         include its text, or 'text: own' to leave it out"
    )]
    #[case("path: v", "<v>a<!-- b --><?c d?>e</v>", "ae")]
    // Repeats.
    #[case(
        "path: v",
        "<v>1</v><v>2</v>",
        "error: Duplicate value for field 'v' at path /r/a/v: element appeared more than once in a \
         single row (value already captured: '1')"
    )]
    #[case(
        "path: v/@i",
        "<v i='1'/><v i='2'/>",
        "error: Duplicate value for field 'v' at path /r/a/v/@i: attribute appeared more than once \
         in a single row (value already captured: '1')"
    )]
    #[case("path: v", "<v/><v> </v><v>2</v>", "2")]
    #[case("path: v, on_repeat: first", "<v/><v>1 </v><v> 2</v>", "1")]
    #[case("path: v, on_repeat: last", "<v>1 </v><v> 2 </v><v> </v><v/>", "2")]
    #[case(
        "path: v, on_repeat: last, whitespace: collapse",
        "<v>1 </v><v> 2 3 </v>",
        "2 3"
    )]
    #[case("path: v/@i, on_repeat: last", "<v i='1'/><v i='2'/><v i=''/>", "2")]
    #[case("path: [new, old], on_repeat: first", "<old>1</old><new>2</new>", "1")]
    #[case("path: [new, old]", "<old>1</old>", "1")]
    // An element or its attribute.
    #[case("path: [v, v/@i]", "<v>1</v>", "1")]
    #[case("path: [v, v/@i]", "<v i='1'> </v>", "1")]
    #[case("path: [v, v/@i]", "<v i=''> 1 </v>", "1")]
    #[case(
        "path: [v, v/@i]",
        "<v i='1'> 2</v>",
        "error: Duplicate value for field 'v' at path /r/a/v, /r/a/v/@i: attribute appeared more \
         than once in a single row (value already captured: '1')"
    )]
    #[case("path: [v, v/@i], on_repeat: first", "<v i='1 '> 2</v>", "1")]
    #[case("path: [v, v/@i], on_repeat: last", "<v i='1 '> 2 </v>", "2")]
    #[case("path: [v, v/@i], on_repeat: last", "<v i='1 '> </v>", "1")]
    // Missing or not.
    #[case(
        "path: v",
        "",
        "error: Missing value for non-nullable field 'v' at path /r/a/v"
    )]
    #[case("path: v", "<v/>", "")]
    #[case("path: v, nullable: true", "<v></v>", "")]
    #[case("path: v, nullable: true", "", "~")]
    #[case("path: v, default: x", "", "x")]
    #[case("path: v, default: x", "<v/>", "")]
    #[case("path: v, default: x, null_values: ['', N/A]", "<v/>", "x")]
    #[case("path: v, nullable: true, null_values: ['', N/A]", "<v> N/A </v>", "~")]
    #[case(
        "path: v, nullable: true, null_values: [N/A], whitespace: keep",
        "<v> N/A</v>",
        " N/A"
    )]
    #[case("path: v, nullable: true, null_values: [N/A]", "<v>n/a</v>", "n/a")]
    // Types.
    #[case("path: v, type: int8", "<v> 12 </v>", "12")]
    #[case(
        "path: v, type: int8",
        "<v> </v>",
        "error: Missing value for non-nullable field 'v' at path /r/a/v"
    )]
    #[case("path: v, type: int8, nullable: true", "<v/>", "~")]
    #[case("path: v, type: int8, default: 7", "<v/>", "7")]
    #[case("path: v, type: int8", "<v> </v><v>3</v>", "3")]
    #[case("path: v, type: bool", "<v>Yes</v>", "true")]
    #[case(
        "path: v, type: int8, nullable: true, on_invalid: missing",
        "<v>300</v>",
        "~"
    )]
    #[case(
        "path: v, type: bool, default: false, on_invalid: missing",
        "<v>maybe</v>",
        "false"
    )]
    #[case(
        "path: v, type: int8, nullable: true, null_values: ['-']",
        "<v>-</v>",
        "~"
    )]
    #[case(
        "path: v, type: int8, nullable: true, null_values: ['-'], whitespace: keep",
        "<v> 1 </v>",
        "1"
    )]
    #[case("path: v, type: float64, scale: 2, offset: 1", "<v>3</v>", "7.0")]
    #[case("path: v, type: float64, scale: 2, offset: 1, default: 3", "", "3.0")]
    #[case(
        "path: v, type: int8",
        "<v>1&nbsp;</v>",
        "error: Unresolved entity reference '&nbsp;' for field 'v' at path /r/a/v: only predefined \
         entities (amp, lt, gt, quot, apos) and character references are supported"
    )]
    #[case(
        "path: v, text: all",
        "<v><b>&nbsp;</b></v>",
        "error: Unresolved entity reference '&nbsp;' for field 'v' at path /r/a/v: only predefined \
         entities (amp, lt, gt, quot, apos) and character references are supported"
    )]
    #[case("path: v", "<w>&nbsp;</w><v>1</v>", "1")]
    fn a_value_is_read(#[case] column: &str, #[case] inside: &str, #[case] expected: &str) {
        let xml = format!("<r><a>{inside}</a></r>");
        assert_eq!(
            outcome(&table("/r/a", &format!("v: {{{column}}}")), &xml),
            expected
        );
    }

    #[test]
    fn a_value_does_not_reach_the_next_row() {
        let columns = "v: {path: v, nullable: true}, l: {path: v, on_repeat: last, nullable: true}, \
                       f: {path: v, on_repeat: first, nullable: true}";
        let xml = "<r><a><v>1</v></a><a/><a><v>2</v></a><a><v/></a></r>";
        let expected = "1|1|1;~|~|~;2|2|2;||";
        assert_eq!(outcome(&table("/r/a", columns), xml), expected);
    }

    // --- Options ---

    fn with_options(options: &str, rows: &str, columns: &str) -> String {
        table(rows, columns).replace("tables:", &format!("options: {options}\ntables:"))
    }

    #[test]
    fn prefixes_count_only_if_names_are_literal() {
        let xml = "<m:r xmlns:m='u' xmlns:id='w'><m:a id='1' m:x='2'/></m:r>";
        let yaml = table("/r/a", "v: '@id', w: '@x'");
        assert_eq!(outcome(&yaml, xml), "1|2");
        let yaml = with_options("{names: literal}", "/m:r/m:a", "v: '@id', w: '@m:x'");
        assert_eq!(outcome(&yaml, xml), "1|2");
        let yaml = with_options("{names: literal}", "/r/a", "v: '@id'");
        assert_eq!(outcome(&yaml, xml), "");
        // Two attributes for one path.
        let xml = "<r><a id='1' m:id='2'/></r>";
        let yaml = |more: &str| table("/r/a", &format!("v: {{path: '@id'{more}}}"));
        assert!(outcome(&yaml(""), xml).contains("Duplicate value"));
        assert_eq!(outcome(&yaml(", on_repeat: last"), xml), "2");
        // The very same one twice is no XML.
        let xml = "<r><a id='1' id='2'/></r>";
        assert!(outcome(&yaml(", on_repeat: last"), xml).starts_with("error"));
    }

    #[test]
    fn stopping_writes_the_document_but_no_other_open_row() {
        let xml = "<r><h><d>1</d></h><a><v>2</v><end/></a><a><v>";
        let yaml = with_options("{stop_after: [/r/h]}", "/", "d: r/h/d");
        assert_eq!(outcome(&yaml, xml), "1");
        let yaml = with_options("{stop_after: [/r/a/end]}", "/r/a", "v: v");
        assert_eq!(outcome(&yaml, xml), "");
        // The row that ends there is complete.
        let yaml = with_options("{stop_after: [/r/a]}", "/r/a", "v: v");
        assert_eq!(outcome(&yaml, xml), "2");
    }

    #[test]
    fn a_document_that_breaks_off_keeps_its_complete_rows() {
        let xml = "<r><a><v>1</v></a><a><v>2";
        assert!(outcome(&table("/r/a", "v: v"), xml).contains("still open"));
        let yaml = |rows, column| with_options("{truncated: accept}", rows, column);
        assert_eq!(outcome(&yaml("/r/a", "v: v"), xml), "1");
        assert_eq!(
            outcome(&yaml("/", "v: {path: r/x, nullable: true}"), xml),
            ""
        );
    }

    #[test]
    fn limits_and_unmatched_columns_are_reported() {
        let yaml = with_options("{max_value_bytes: 3}", "/r/a", "v: v");
        assert_eq!(outcome(&yaml, "<r><a><v>  123  </v></a></r>"), "123");
        assert!(outcome(&yaml, "<r><a><v>12 34</v></a></r>").contains("max_value_bytes"));
        let columns = "v: {path: v, nullable: true}, w: {path: '@w', nullable: true}";
        let yaml = with_options("{unmatched: error}", "/r/a", columns);
        let error = outcome(&yaml, "<r><a><v/></a></r>");
        assert!(
            error.contains("/r/a/@w") && !error.contains("/r/a/v"),
            "{error}"
        );
    }

    // --- Sessions ---

    #[test]
    fn a_failed_document_leaves_no_rows_and_uses_no_numbers() {
        let yaml = "
version: 2-preview
tables:
  t:
    rows: /r/g/a
    columns:
      k: {key: t}
      p: {position: t}
      d: {position: t, in: /}
      u: {path: ../@u, nullable: true}
      v: {path: ., type: int8}
  doc: {rows: /, columns: {k: {key: doc}, n: r/@n}}
";
        let mut session = parser(yaml).session(SessionOptions::default()).unwrap();
        let good = |n| format!("<r n='{n}'><g u='{n}'><a>1</a><a>2</a></g><g><a>3</a></g></r>");
        session.parse_slice(good(1).as_bytes()).unwrap();
        for bad in [
            "<r n='x'><g u='9'><a>1</a><a>x</a></g></r>",
            "<r n='x'><g u='9'><a>1</a>",
        ] {
            session.parse_slice(bad.as_bytes()).unwrap_err();
        }
        session.parse_slice(good(2).as_bytes()).unwrap();
        let first = session.take().unwrap();
        assert_eq!(
            show(&first["t"]),
            "0|0|0|1|1;1|1|1|1|2;2|0|2|~|3;3|0|0|2|1;4|1|1|2|2;5|0|2|~|3"
        );
        assert_eq!(show(&first["doc"]), "0|1;1|2");
        session.parse_slice(good(3).as_bytes()).unwrap();
        let rest = session.finish().unwrap();
        assert_eq!(show(&rest["t"]), "6|0|0|3|1;7|1|1|3|2;8|0|2|~|3");
        assert_eq!(show(&rest["doc"]), "2|3");
    }

    #[test]
    fn a_document_that_stops_inside_a_value_does_not_reach_the_next_one() {
        let yaml = table(
            "/r/a",
            "v: {path: v, text: all}, u: {path: ../@u, default: none}",
        );
        let mut session = parser(&yaml).session(SessionOptions::default()).unwrap();
        session.parse_slice(b"<r u='1'><a><v>x<b>y").unwrap_err();
        session.parse_slice(b"<r>s<a>t<v>1</v></a></r>").unwrap();
        assert_eq!(show(&session.finish().unwrap()["t"]), "1|none");
    }

    // --- Wildcards and conditions ---

    #[rstest]
    #[case("/r/*", "v: '@i'", "<r><a i='1'/><b i='2'><c i='3'/></b></r>", "1;2")]
    #[case(
        "/r/*/c",
        "v: .",
        "<r><c>0</c><a><c>1</c></a><b><c>2</c></b></r>",
        "1;2"
    )]
    // `**` is any number of elements, also none.
    #[case(
        "/r/**/c",
        "v: .",
        "<r><c>0</c><a><c>1</c><b><c>2</c></b></a></r>",
        "0;1;2"
    )]
    #[case("/**/r", "v: '@i'", "<r i='1'><r i='2'/></r>", "2;1")]
    #[case(
        "/r/a",
        "v: '**/@i'",
        "<r><a><b><c i='1'/></b></a><a i='2'/></r>",
        "1;2"
    )]
    #[case(
        "/r/a",
        "v: b/**/c",
        "<r><a><c>0</c><b><x><c>1</c></x></b></a></r>",
        "1"
    )]
    // One element by several ways at once.
    #[case("/r/**/b/**/c", "v: .", "<r><b><b><b><c>1</c></b></b></b></r>", "1")]
    #[case("/r/a", "v: '*', w: b", "<r><a><b>1</b></a></r>", "1|1")]
    #[case("/r/a", "v: {path: [b, '*', '**/b']}", "<r><a><b>1</b></a></r>", "1")]
    #[case(
        "/r/a",
        "v: b/x, w: '*/y'",
        "<r><a><b><x>1</x><y>2</y></b></a></r>",
        "1|2"
    )]
    // An element that is on the way for one path only.
    #[case(
        "/r/a",
        "v: b/x, w: '**/y'",
        "<r><a><c><b><x>0</x><y>2</y></b></c><b><x>1</x></b></a></r>",
        "1|2"
    )]
    // Conditions.
    #[case(
        "/r/a",
        "v: \"p[@n='t']\", w: \"p[@n='h']/@u\"",
        "<r><a><p n='h' u='%'>1</p><p>2</p><p n='t' u='C'>3</p><p n='x'>4</p></a></r>",
        "3|%"
    )]
    #[case(
        "\"/r/a[@k='1']\"",
        "v: '@i'",
        "<r><a k='1' i='1'/><a k='2' i='2'/><a i='3'/><a k=' 1' i='4'/></r>",
        "1"
    )]
    // The value as XML means it, not as it is written.
    #[case(
        "/r/a",
        "v: \"p[@n='a&b/c']\"",
        "<r><a><p n='a&amp;b&#47;c'>1</p></a></r>",
        "1"
    )]
    // Conditions on different attributes of the same elements.
    #[case(
        "/r/a",
        "v: \"p[@n='1']\", w: \"p[@m='1']\", x: \"*[@m='2']\", y: p/@m",
        "<r><a><p m='1' n='1'>one</p><q m='2'>two</q></a></r>",
        "one|one|two|1"
    )]
    #[case(
        "/r/a",
        "v: {path: \"p[@n='1']\", on_repeat: last}, w: {path: p, on_repeat: last}",
        "<r><a><p n='1'>1</p><p n='2'>2</p></a></r>",
        "1|2"
    )]
    // Outside the row.
    #[case(
        "\"/r/g[@k='1']/a\"",
        "v: ../@u, w: \"/r/h[@n='x']/@v\"",
        "<r><h n='y' v='0'/><h n='x' v='9'/><g k='1' u='1'><a/></g><g u='2'><a/></g></r>",
        "1|9"
    )]
    #[case("/r/**/a", "v: /r/@u", "<r u='1'><a><a/></a></r>", "1;1")]
    #[case(
        "/r/*/a",
        "v: ../@u",
        "<r><x u='1'><a/></x><y u='2'><a/></y></r>",
        "1;2"
    )]
    fn wildcards_and_conditions_find_elements(
        #[case] rows: &str,
        #[case] columns: &str,
        #[case] xml: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(outcome(&table(rows, columns), xml), expected);
    }

    #[rstest]
    #[case("'*'", "<a><b>1</b><c>2</c></a>")]
    #[case("'**/b'", "<a><b>1</b><c><b>2</b></c></a>")]
    #[case("[b, \"*[@i='1']\"]", "<a><b>1</b><c i='1'>2</c></a>")]
    fn several_elements_for_one_path_are_a_repeat(#[case] path: &str, #[case] xml: &str) {
        let yaml = table("/a", &format!("v: {{path: {path}}}"));
        assert!(outcome(&yaml, xml).contains("more than once"), "{xml}");
    }

    // --- Rows inside each other ---

    #[rstest]
    // The inner row ends first. What is in it is not in the outer one.
    #[case(
        "/r/**/f",
        "k: {key: t}, p: {parent: t}, n: n, i: {path: '@i', nullable: true}",
        "<r><f i='1'><n>a</n><f><n>b</n><f i='3'><n>c</n></f></f><f><n>d</n></f></f><f><n>e</n></f></r>",
        "2|1|c|3;1|0|b|~;3|0|d|~;0|~|a|1;4|~|e|~"
    )]
    // The outer row goes on after the inner one, also in the middle of a text.
    #[case(
        "/r/**/f",
        "t: {path: ., text: own}, n: {path: n, nullable: true}",
        "<r><f>a<f>b<n>1</n></f>c<n>2</n></f></r>",
        "b|1;ac|2"
    )]
    // `text: all` of an outer row's element takes in what is inside it.
    #[case(
        "/r/**/f",
        "t: {path: ., text: all}",
        "<r><f>a<f>b</f>c</f></r>",
        "b;abc"
    )]
    // A path that goes past the next row finds nothing there.
    #[case(
        "/r/**/f",
        "v: {path: x/n, nullable: true}",
        "<r><f><x><f><n>0</n></f><n>1</n></x></f></r>",
        "~;1"
    )]
    // Two kinds of row, one inside the other.
    #[case(
        "[/r/a, /r/a/b]",
        "v: v, p: {parent: t}",
        "<r><a><v>1</v><b><v>2</v></b></a></r>",
        "2|0;1|~"
    )]
    // A path from the top is for one of the kinds only.
    #[case(
        "[/r/a, /r/a/b]",
        "v: {path: /r/a/b/v, nullable: true}",
        "<r><a><v>1</v><b><v>2</v></b></a></r>",
        "2;~"
    )]
    fn rows_can_lie_inside_each_other(
        #[case] rows: &str,
        #[case] columns: &str,
        #[case] xml: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(outcome(&table(rows, columns), xml), expected);
    }

    #[test]
    fn a_parent_is_the_nearest_row_around() {
        let yaml = r"
version: 2-preview
tables:
  f: {rows: /r/**/f, columns: {k: {key: f}, up: {parent: f}}}
  t:
    rows: [/r/**/i, /r/f]
    columns:
      f: {parent: f}
      own: {key: t}
      n: {position: t, in: /r}
";
        let xml = "<r><i/><f><i/><f><i/><x><i/></x></f><i/></f></r>";
        let tables = parse(yaml, xml).unwrap();
        assert_eq!(show(&tables["f"]), "1|0;0|~");
        // The last is the outer `f`, which does not lie in itself.
        assert_eq!(show(&tables["t"]), "~|0|0;0|2|2;1|3|3;1|4|4;0|5|5;~|1|1");
        let schema = tables["t"].schema();
        assert!(schema.field(0).is_nullable() && !schema.field(1).is_nullable());
    }

    #[rstest]
    #[case("[v, v/w]", "<r><a><v>1<w/></v></a></r>")]
    #[case("['**/v']", "<r><a><v><v>1</v></v></a></r>")]
    #[case("[v, v/w/@i]", "<r><a><v><w i='1'/></v></a></r>")]
    fn matches_inside_each_other_are_refused(#[case] path: &str, #[case] xml: &str) {
        for repeat in ["error", "first", "last"] {
            let column = format!("v: {{path: {path}, text: own, on_repeat: {repeat}}}");
            let outcome = outcome(&table("/r/a", &column), xml);
            assert!(outcome.contains("more than once"), "{outcome}");
        }
        // Next to each other they are not special.
        let column = format!("v: {{path: {path}, text: own}}");
        let next = outcome(&table("/r/a", &column), "<r><a><x/><v>1</v></a></r>");
        assert_eq!(next, "1");
    }

    #[test]
    fn a_stop_drops_the_open_rows_but_not_the_document() {
        let yaml = r"
version: 2-preview
options: {stop_after: [/r/a/s]}
tables:
  t:
    rows: [/, /r/**/a]
    columns: {k: {key: t}, p: {parent: t}, v: {path: r/@i, nullable: true}}
";
        let xml = "<r i='0'><a i='1'/><a i='2'><s/><a i='3'/></a></r>";
        assert_eq!(outcome(yaml, xml), "1|0|~;0|~|0");
    }

    #[test]
    fn a_failed_document_leaves_no_open_rows() {
        let yaml = table("/r/**/f", "k: {key: t}, p: {parent: t}, v: '@i'");
        let mut session = parser(&yaml).session(SessionOptions::default()).unwrap();
        session
            .parse_slice(b"<r><f i='1'><f i='2'><f>")
            .unwrap_err();
        session
            .parse_slice(b"<r><f i='3'><f i='4'/></f></r>")
            .unwrap();
        assert_eq!(show(&session.finish().unwrap()["t"]), "1|0|4;0|~|3");
    }

    // --- What has no plan ---

    #[rstest]
    #[case("a/v", Some("a/v"))]
    #[case("[v, a/v]", Some("a/v"))]
    // `b/a` can be a row too, but the `x` in between is enough for this one.
    #[case("x/v", None)]
    fn a_path_that_never_finds_anything_is_refused(#[case] path: &str, #[case] lost: Option<&str>) {
        let yaml = table("/r/**/a", &format!("v: {{path: {path}, nullable: true}}"));
        let refused = lower(&Mapping::from_yaml(&yaml).unwrap()).err();
        let expected = lost.map(|path| Refused::OnlyInInnerRows {
            table: "t".to_string(),
            column: "v".to_string(),
            path: path.to_string(),
        });
        assert_eq!(refused, expected);
        if let Some(refused) = refused {
            let start = "Path 'a/v' in 'path' of column 'v' in table 't' never finds anything: ";
            assert!(refused.to_string().starts_with(start), "{refused}");
        }
    }

    #[test]
    fn blank_cdata_is_no_number() {
        let columns = |repeat| format!("v: {{path: v, type: int8, on_repeat: {repeat}}}");
        let xml = "<r><a><v><![CDATA[ ]]></v><v>1</v><v> <![CDATA[]]></v></a></r>";
        for repeat in ["first", "last"] {
            assert_eq!(outcome(&table("/r/a", &columns(repeat)), xml), "1");
        }
        let xml = "<r><a><v><![CDATA[ ]]></v><v>1</v></a></r>";
        assert_eq!(outcome(&table("/r/a", &columns("error")), xml), "1");
        // Outside the row it is not there in time either.
        let yaml = table("/r/a", "v: {path: ../v, type: int8, default: 9}");
        let late = outcome(&yaml, "<r><v><![CDATA[]]></v><a/><v>1</v></r>");
        assert!(late.contains("comes after a row"), "{late}");
        assert_eq!(outcome(&yaml, "<r><v/><a/><v><![CDATA[ ]]></v></r>"), "9");
        // But it does count for `null_values`.
        let nulls = "v: {path: v, type: int8, whitespace: keep, null_values: [' 1'], default: 9}";
        let yaml = table("/r/a", nulls);
        let xml = |v: &str| format!("<r><a><v>{v}</v></a></r>");
        assert_eq!(outcome(&yaml, &xml("<![CDATA[ ]]>1")), "9");
        assert_eq!(outcome(&yaml, &xml("1")), "1");
        // The space before the 1 is not at the start of the value.
        let nulls = "v: {path: v, type: int8, null_values: ['  1'], default: 9}";
        assert_eq!(
            outcome(&table("/r/a", nulls), &xml(" <![CDATA[ ]]> 1 ")),
            "9"
        );
    }

    #[test]
    fn a_condition_looks_at_attributes_and_not_at_namespaces() {
        let yaml = table("/r/a", "v: \"p[@id='1']\"");
        let xml = "<r><a><p xmlns:id='1'>0</p><p xmlns:x='u' x:id='1'>1</p></a></r>";
        assert_eq!(outcome(&yaml, xml), "1");
        // With `names: literal` the prefix is part of the name.
        let yaml = format!("{yaml}\noptions: {{names: literal}}");
        let xml = "<r><a><p xmlns:x='u' x:id='1'>0</p><p id='1'>1</p></a></r>";
        assert_eq!(outcome(&yaml, xml), "1");
    }

    #[test]
    fn plans_have_a_largest_size() {
        // After each further `*`, twice as many sets of places are possible.
        let lower_with = |stars: usize| {
            let rows = format!("/r/**/a{}", "/*".repeat(stars));
            lower(&Mapping::from_yaml(&table(&rows, "v: '@i'")).unwrap())
        };
        assert!(lower_with(6).is_ok());
        assert_eq!(lower_with(40).err(), Some(Refused::TooLarge));

        // Many conditions on one attribute are a single choice.
        let columns: Vec<String> = (0..2_000)
            .map(|n| format!("c{n}: \"p[@n='{n}']\""))
            .collect();
        let yaml = table("/r/a", &columns.join(", "));
        assert!(lower(&Mapping::from_yaml(&yaml).unwrap()).is_ok());
        // On different ones, any combination can occur.
        let columns: Vec<String> = (0..40).map(|n| format!("c{n}: \"p[@n{n}='1']\"")).collect();
        let yaml = table("/r/a", &columns.join(", "));
        let mapping = Mapping::from_yaml(&yaml).unwrap();
        assert_eq!(lower(&mapping).err(), Some(Refused::TooLarge));
    }

    #[rstest]
    #[case("/r/a", "v: '@xml:lang'", "namespaces")]
    #[case("/r/a", "v: {path: v, type: date}", "dates and times")]
    #[case("/r/a", "v: {path: v, type: list<int8>}", "lists")]
    #[case("/r/a", "v: {info: line}", "info")]
    fn some_of_the_format_has_no_plan_yet(
        #[case] rows: &str,
        #[case] columns: &str,
        #[case] what: &'static str,
    ) {
        let mapping = Mapping::from_yaml(&table(rows, columns)).unwrap();
        assert_eq!(lower(&mapping).err(), Some(Refused::NotYet(what)));
    }
}
