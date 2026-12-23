//! Version 2 of the configuration format, as a plan.
//!
//! The checks have settled what a file means, so there is little left to decide
//! here. What remains is to turn "where does this column get its value" into
//! "what is there to do at this element", which is what the engine asks.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};

use crate::config::DType;
use crate::mapping::{
    self, Mapping, Place, Read, Scalar, Source, Step, Text, Type, Whitespace, meet,
};
use crate::plan::{
    Actions, CellRules, ColumnPlan, CounterPlan, DefaultValue, MappedPlan, MappedTable, Missing,
    NodeId, NumberPlan, Options, PathTree, Plan, TablePlan,
};

/// A part of the format that has no plan yet.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NotYet(pub &'static str);

pub(crate) fn lower(mapping: &Mapping) -> Result<Plan, NotYet> {
    let mut lowering = Lowering {
        tree: PathTree::new(),
        actions: Vec::new(),
        counters: Vec::new(),
    };
    let options = &mapping.options;
    let max_value_bytes = options.max_value_bytes.unwrap_or(usize::MAX);

    let mut tables = Vec::with_capacity(mapping.tables.len());
    let mut mapped_tables = Vec::with_capacity(mapping.tables.len());
    let mut columns = Vec::new();
    let mut rules = Vec::new();
    for (index, table) in mapping.tables.iter().enumerate() {
        for (position, rows) in table.rows.iter().enumerate() {
            // Then two rows of one table can be open at once.
            let mut others = table.rows.iter().take(position);
            let nests = |a: &[Step], b: &[Step]| meet(a, b).around || meet(b, a).around;
            if others.any(|other| nests(&other.steps, &rows.steps)) {
                return Err(NotYet("rows of one table inside each other"));
            }
            let node = lowering.element(&rows.steps)?;
            push_new(&mut lowering.actions(node).rows, index);
        }

        let first = columns.len();
        let mut numbers = Vec::new();
        // For each column of the schema, whether it is a value and which one.
        let mut made = Vec::with_capacity(table.columns.len());
        let mut fields = Vec::with_capacity(table.columns.len());
        for column in &table.columns {
            let (is_value, field) = match &column.source {
                Source::Key(of) => {
                    let counter = lowering.counter(mapping, *of, None)?;
                    numbers.push(NumberPlan { counter });
                    (false, Field::new(&column.name, DataType::UInt64, false))
                }
                Source::Position { table: of, within } => {
                    let counter = lowering.counter(mapping, *of, Some(within))?;
                    numbers.push(NumberPlan { counter });
                    (false, Field::new(&column.name, DataType::UInt32, false))
                }
                Source::Read(read) => {
                    let scopes = lowering.places(columns.len(), read)?;
                    let plan = column_plan(&column.name, index, read)?;
                    let field = plan.field.as_ref().clone();
                    rules.push(cell_rules(read, &plan, scopes, max_value_bytes));
                    columns.push(plan);
                    (true, field)
                }
                Source::Parent(_) => return Err(NotYet("parent")),
                Source::Info(_) => return Err(NotYet("info")),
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
        let node = lowering.element(steps)?;
        lowering.tree.nodes[node.index()].stops = true;
    }

    let Lowering {
        tree,
        mut actions,
        counters,
    } = lowering;
    actions.resize_with(tree.nodes.len(), Actions::default);
    Ok(Plan {
        tables,
        columns,
        nodes: tree.nodes,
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
            actions,
            rules,
            counters: counters.into_iter().map(|(_, plan)| plan).collect(),
            tables: mapped_tables,
        })),
    })
}

/// A table, and the element in which its rows are counted. `None` is a key,
/// which goes on forever.
type Counted = (usize, Option<Vec<Step>>);

struct Lowering {
    tree: PathTree,
    /// Aligned with the nodes of the tree, as far as they were needed.
    actions: Vec<Actions>,
    counters: Vec<(Counted, CounterPlan)>,
}

impl Lowering {
    fn actions(&mut self, node: NodeId) -> &mut Actions {
        if self.actions.len() <= node.index() {
            self.actions.resize_with(node.index() + 1, Actions::default);
        }
        &mut self.actions[node.index()]
    }

    fn element(&mut self, steps: &[Step]) -> Result<NodeId, NotYet> {
        self.node(steps, None)
    }

    fn node(
        &mut self,
        steps: &[Step],
        attribute: Option<&mapping::Name>,
    ) -> Result<NodeId, NotYet> {
        let mut names = Vec::with_capacity(steps.len() + 1);
        for step in steps {
            let Step::Element { name, condition } = step else {
                return Err(NotYet("**"));
            };
            if condition.is_some() {
                return Err(NotYet("conditions"));
            }
            names.push(local(name.as_ref().ok_or(NotYet("*"))?)?.to_string());
        }
        if let Some(attribute) = attribute {
            names.push(format!("@{}", local(attribute)?));
        }
        Ok(self.tree.intern(names.iter().map(String::as_bytes)))
    }

    /// The counter for the rows of a table. Columns that count the same share
    /// one.
    fn counter(
        &mut self,
        mapping: &Mapping,
        table: usize,
        within: Option<&Vec<Step>>,
    ) -> Result<usize, NotYet> {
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
            let node = self.element(&rows.steps)?;
            push_new(&mut self.actions(node).counts, counter);
        }
        if let Some(within) = within {
            let node = self.element(within)?;
            self.actions(node).restarts.push(counter);
        }
        let is_key = within.is_none();
        self.counters.push((counted, CounterPlan { table, is_key }));
        Ok(counter)
    }

    /// Enters the places a column reads, and returns `CellRules::scopes`.
    fn places(&mut self, column: usize, read: &Read) -> Result<Vec<usize>, NotYet> {
        let mut scopes: Vec<NodeId> = Vec::new();
        let mut depths = Vec::new();
        for (position, place) in read.places.iter().enumerate() {
            // Inside an element whose text the column takes, for either of the two.
            let is_inside = |outer: &Place, inner: &Place| {
                outer.attribute.is_none() && meet(&outer.steps, &inner.steps).around
            };
            let mut others = read.places[..position].iter();
            if others.any(|other| is_inside(other, place) || is_inside(place, other)) {
                return Err(NotYet("elements inside each other in one column"));
            }

            let scope = match place.shared {
                None => None,
                Some(shared) => {
                    let node = self.element(&place.steps[..shared])?;
                    let known = scopes.iter().position(|scope| *scope == node);
                    Some(known.unwrap_or_else(|| {
                        scopes.push(node);
                        depths.push(shared);
                        self.actions(node).forgets.push((column, scopes.len() - 1));
                        scopes.len() - 1
                    }))
                }
            };
            let node = self.node(&place.steps, place.attribute.as_ref())?;
            let actions = self.actions(node);
            actions.takes.push((column, scope));
            if place.attribute.is_none() {
                match read.text {
                    Text::All => actions.whole.push(column),
                    Text::Own => actions.text.push(column),
                    Text::Plain => {
                        actions.text.push(column);
                        actions.plain.get_or_insert(column);
                    }
                }
            }
        }
        Ok(depths)
    }
}

/// The name as the reader is asked for it: without prefix, or with
/// `names: literal` all of it.
fn local(name: &mapping::Name) -> Result<&str, NotYet> {
    match name.namespace {
        None => Ok(&name.local),
        Some(_) => Err(NotYet("namespaces")),
    }
}

fn push_new(list: &mut Vec<usize>, item: usize) {
    if !list.contains(&item) {
        list.push(item);
    }
}

fn column_plan(name: &str, table: usize, read: &Read) -> Result<ColumnPlan, NotYet> {
    let Type::One(Scalar::Plain(data_type)) = read.data_type else {
        return Err(NotYet(match read.data_type {
            Type::List(_) => "lists",
            Type::One(_) => "dates and times",
        }));
    };
    let nullable = read.missing == mapping::Missing::Null;
    let places: Vec<String> = read.places.iter().map(Place::to_string).collect();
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

    // --- What comes later ---

    #[rstest]
    #[case("/r/*", "v: v", "*")]
    #[case("/r/**/a", "v: v", "**")]
    #[case("/r/a", "v: \"v[@x='1']\"", "conditions")]
    #[case("/r/a", "v: '@xml:lang'", "namespaces")]
    #[case("/r/a", "v: {path: v, type: date}", "dates and times")]
    #[case("/r/a", "v: {path: v, type: list<int8>}", "lists")]
    #[case("/r/a", "v: {info: line}", "info")]
    #[case("[/r/a, /r/a/b]", "v: v", "rows of one table inside each other")]
    #[case(
        "/r/a",
        "v: {path: [v, v/w]}",
        "elements inside each other in one column"
    )]
    #[case(
        "/r/a",
        "v: {path: [v/w/@i, v], text: own}",
        "elements inside each other in one column"
    )]
    fn some_of_the_format_has_no_plan_yet(
        #[case] rows: &str,
        #[case] columns: &str,
        #[case] what: &'static str,
    ) {
        let mapping = Mapping::from_yaml(&table(rows, columns)).unwrap();
        assert_eq!(lower(&mapping).err(), Some(NotYet(what)));
    }
}
