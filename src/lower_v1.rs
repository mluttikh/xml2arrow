//! Version 1 of the configuration format, as a plan.
//!
//! This is the one place that knows the version 1 rules:
//!
//! - A table's `xml_path` is a scope. Closing any *configured* child element of
//!   it completes a row. Elements nobody configured never do.
//! - A value belongs to the innermost table whose scope is open. A field that
//!   lies inside another table's scope is therefore never filled.
//! - `levels` name the row counters of the open tables, outermost first. A
//!   counter restarts whenever its scope opens.
//! - The root table (`xml_path: /`) is open for the whole document, but only if
//!   it has fields, and it never counts as a level.
//!
//! They sound like rules about what is open at run time, but an element's path
//! already fixes which scopes are open around it. So each one can be settled
//! here, per path, and the engine only sees the result.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};

use crate::config::{Config, DType, TableConfig};
use crate::mapping::{Scalar, Type};
use crate::plan::{
    ColumnPlan, Missing, NodeId, NumberPlan, Options, PathTree, Plan, TablePlan, Whitespace,
};

/// Turns a validated config into a plan.
pub(crate) fn lower(config: &Config) -> Plan {
    let mut tree = PathTree::new();

    // Every path has to be in the tree before anything is decided: whether an
    // element completes a row depends on it being configured at all, by a
    // table, a field or a stop path.
    let scopes: Vec<NodeId> = config
        .tables
        .iter()
        .map(|table| tree.intern(steps(table.scope())))
        .collect();
    let column_count = config.tables.iter().map(|table| table.fields.len()).sum();
    let mut columns = Vec::with_capacity(column_count);
    let mut targets = Vec::with_capacity(column_count);
    let mut outputs = Vec::with_capacity(config.tables.len());
    for (table, table_config) in config.tables.iter().enumerate() {
        let first = columns.len();
        let schema = Arc::new(schema(table_config));
        let fields = &schema.fields()[table_config.levels.len()..];
        for (field, output) in table_config.fields.iter().zip(fields) {
            targets.push(tree.intern(steps(field.path())));
            columns.push(ColumnPlan {
                field: Arc::clone(output),
                path: field.path().to_string(),
                table,
                data_type: Type::One(Scalar::Plain(field.data_type)),
                // Missing text is an empty one, where a missing number is an error.
                missing: match field.data_type {
                    _ if field.nullable => Missing::Null,
                    DType::Utf8 => Missing::Empty,
                    _ => Missing::Error,
                },
                // `trim_text` is about text, and never about attributes.
                whitespace: match config.parser_options.trim_text {
                    true if !is_attribute(field.path()) => Whitespace::Trim,
                    _ => Whitespace::Keep,
                },
                refuses_markup: false,
                scale: field.scale,
                offset: field.offset,
            });
        }
        outputs.push((schema, first..columns.len()));
    }
    for path in &config.parser_options.stop_at_paths {
        // An attribute has no end tag to stop at. The element it is on counts
        // as configured all the same.
        let elements = steps(path).take_while(|step| !step.starts_with(b"@"));
        let is_element = steps(path).all(|step| !step.starts_with(b"@"));
        let node = tree.intern(elements);
        tree.nodes[node.index()].stops |= is_element;
    }

    // The table whose scope opens at each node, if any.
    let mut opens = vec![None; tree.nodes.len()];
    for (table, scope) in scopes.iter().enumerate() {
        let is_inert_root = *scope == NodeId::ROOT && config.tables[table].fields.is_empty();
        if !is_inert_root && !tree.origins[scope.index()].is_attribute {
            opens[scope.index()] = Some(table);
        }
    }

    // The innermost open table inside each node. Parents come first in the
    // list, so one pass is enough.
    let mut innermost = opens.clone();
    for index in 1..tree.nodes.len() {
        let origin = tree.origins[index];
        let parent = origin.parent.index();
        innermost[index] = opens[index].or(innermost[parent]);
        if !origin.is_attribute {
            // Each table has the counter with its own number.
            tree.nodes[index].restarts = opens[index].into_iter().collect();
            tree.nodes[index].row = opens[parent];
        }
    }

    for (column, target) in targets.iter().enumerate() {
        let owner = Some(columns[column].table);
        let origin = tree.origins[target.index()];
        let node = &mut tree.nodes[target.index()];
        // The element itself is met while the table around it is still the
        // innermost. If it opens a scope of its own, its text then goes there.
        if *target != NodeId::ROOT
            && !origin.is_attribute
            && innermost[origin.parent.index()] == owner
        {
            node.present.push(column);
        }
        if innermost[target.index()] == owner {
            node.text.push(column);
            // An attribute of the scope itself goes to the first row in it. If
            // there is no row, the next scope must not find the value.
            if origin.is_attribute && opens[origin.parent.index()] == owner {
                tree.nodes[origin.parent.index()].renews.push(column);
            }
        }
    }

    let tables = config
        .tables
        .iter()
        .zip(&scopes)
        .zip(outputs)
        .enumerate()
        .map(|(index, ((table, scope), (schema, columns)))| {
            // Each table has the counter with its own number.
            let position = |table| NumberPlan::Position {
                table,
                counter: table,
            };
            let open = enclosing_tables(*scope, &opens, &tree);
            TablePlan {
                name: Arc::from(table.name.as_str()),
                path: table.scope().to_string(),
                schema,
                numbers: (0..table.levels.len())
                    .map(|level| open.get(level).copied())
                    .map(|of| of.map_or(NumberPlan::Nothing, position))
                    .collect(),
                order: Vec::new(),
                error_counter: Some(index),
                is_structural: columns.is_empty(),
                columns,
            }
        })
        .collect();

    let options = &config.parser_options;
    Plan {
        tables,
        columns,
        options: Options {
            check_end_names: options.validate_closing_tags,
            check_attributes: options.validate_attributes,
            strip_namespaces: options.strip_namespaces,
            trims_attributes: false,
            allow_truncated_input: options.allow_truncated_input,
            error_on_unmatched_fields: options.error_on_unmatched_fields,
            checks_all_references: true,
            max_value_bytes: options.max_value_bytes.unwrap_or(usize::MAX),
            reads_attributes: config.requires_attribute_parsing(),
            has_stop_paths: !options.stop_at_paths.is_empty(),
        },
        nodes: tree.nodes,
        counters: (0..config.tables.len()).collect(),
        extras: None,
    }
}

fn is_attribute(path: &str) -> bool {
    steps(path)
        .last()
        .is_some_and(|step| step.starts_with(b"@"))
}

/// Leading, trailing and doubled slashes mean nothing.
///
/// Splits bytes, not `str`: steps are a few bytes long, and there the search
/// that `str::split` does costs more than it saves.
fn steps(path: &str) -> impl Iterator<Item = &[u8]> {
    let steps = path.as_bytes().split(|&byte| byte == b'/');
    steps.filter(|step| !step.is_empty())
}

/// The tables open while `scope` is, outermost first and `scope`'s own table
/// last. The root table is never among them.
fn enclosing_tables(scope: NodeId, opens: &[Option<usize>], tree: &PathTree) -> Vec<usize> {
    let mut tables = Vec::new();
    let mut node = scope;
    while node != NodeId::ROOT {
        tables.extend(opens[node.index()]);
        node = tree.origins[node.index()].parent;
    }
    tables.reverse();
    tables
}

/// One non-nullable index column per level, named `<level>`, then the fields.
fn schema(table: &TableConfig) -> Schema {
    let levels = table
        .levels
        .iter()
        .map(|level| Field::new(format!("<{level}>"), DataType::UInt32, false));
    let fields = table
        .fields
        .iter()
        .map(|field| Field::new(&field.name, field.data_type.as_arrow_type(), field.nullable));
    Schema::new(levels.chain(fields).collect::<Vec<_>>())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn position(table: usize) -> NumberPlan {
        let counter = table;
        NumberPlan::Position { table, counter }
    }
    use crate::config_from_yaml;
    use crate::plan::Node;

    fn node<'p>(plan: &'p Plan, path: &str) -> &'p Node {
        let mut node = &plan.nodes[0];
        for step in steps(path) {
            let next = match step.strip_prefix(b"@") {
                Some(name) => node.attributes.get(name),
                None => node.children.get(step),
            };
            node = plan.node(next.expect("a configured path")).unwrap();
        }
        node
    }

    /// `outer` reads a value below its rows, `inner` lies deeper in them.
    fn nested() -> Plan {
        lower(&config_from_yaml!(
            r#"
tables:
  - name: outer
    xml_path: /data
    levels: [item]
    fields:
      - {name: v, xml_path: /data/item/v, data_type: Int32}
      - {name: lost, xml_path: /data/item/sub/row/w, data_type: Int32}
  - name: inner
    xml_path: /data/item/sub
    levels: [item, row, extra]
    fields:
      - {name: w, xml_path: /data/item/sub/row/w, data_type: Int32}
"#
        ))
    }

    #[test]
    fn a_configured_child_of_a_scope_completes_a_row_of_it() {
        let plan = nested();
        assert_eq!(node(&plan, "/data/item").row, Some(0));
        assert_eq!(node(&plan, "/data/item/sub/row").row, Some(1));
        // Deeper elements do not, and opening a scope makes no difference.
        assert_eq!(node(&plan, "/data/item/v").row, None);
        assert_eq!(node(&plan, "/data/item/sub").row, None);
        assert_eq!(node(&plan, "/data").row, None);
    }

    #[test]
    fn a_scope_inside_a_scope_ends_a_row_and_restarts_a_counter() {
        let plan = lower(&config_from_yaml!(
            r#"
tables:
  - name: outer
    xml_path: /data
    levels: []
    fields: [{name: n, xml_path: /data/n, data_type: Int32}]
  - name: inner
    xml_path: /data/group
    levels: []
    fields: [{name: v, xml_path: /data/group/row/v, data_type: Int32}]
"#
        ));
        let group = node(&plan, "/data/group");
        assert_eq!((group.row, &group.restarts[..]), (Some(0), &[1][..]));
    }

    #[test]
    fn a_value_goes_to_the_innermost_table_only() {
        let plan = nested();
        // Column 0 is `v`, column 1 `lost` and column 2 `w`.
        assert_eq!(node(&plan, "/data/item/v").text[..], [0]);
        let w = node(&plan, "/data/item/sub/row/w");
        assert_eq!((&w.text[..], &w.present[..]), (&[2][..], &[2][..]));
    }

    #[test]
    fn a_field_on_another_tables_scope_is_present_but_gets_no_text() {
        let plan = lower(&config_from_yaml!(
            r#"
tables:
  - name: outer
    xml_path: /data
    levels: []
    fields: [{name: group, xml_path: /data/group, data_type: Utf8}]
  - name: inner
    xml_path: /data/group
    levels: []
    fields: [{name: v, xml_path: /data/group/v, data_type: Int32}]
"#
        ));
        let group = node(&plan, "/data/group");
        assert_eq!((&group.text[..], &group.present[..]), (&[][..], &[0][..]));
    }

    #[test]
    fn levels_follow_the_open_tables_and_run_out() {
        let plan = nested();
        assert_eq!(plan.tables[0].numbers, [position(0)]);
        assert_eq!(
            plan.tables[1].numbers,
            [position(0), position(1), NumberPlan::Nothing]
        );
    }

    #[test]
    fn an_attribute_belongs_to_the_scope_its_element_opens() {
        let plan = lower(&config_from_yaml!(
            r#"
tables:
  - name: outer
    xml_path: /data
    levels: []
    fields: [{name: lost, xml_path: /data/group/@id, data_type: Utf8}]
  - name: inner
    xml_path: /data/group
    levels: []
    fields: [{name: id, xml_path: /data/group/@id, data_type: Utf8}]
"#
        ));
        let id = node(&plan, "/data/group/@id");
        assert_eq!(id.text[..], [1]);
        // Attributes come and go inside a start tag, so they complete nothing.
        assert_eq!((id.row, id.present.len()), (None, 0));
        assert!(plan.options.reads_attributes);
    }

    #[test]
    fn a_stop_path_configures_its_element() {
        let plan = lower(&config_from_yaml!(
            r#"
parser_options:
  stop_at_paths: [/data/marker]
tables:
  - name: items
    xml_path: /data
    levels: []
    fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
"#
        ));
        let marker = node(&plan, "/data/marker");
        assert_eq!((marker.stops, marker.row), (true, Some(0)));
    }

    #[test]
    fn the_root_table_is_open_only_if_it_has_fields_and_is_never_a_level() {
        let config = |fields: &str| {
            let yaml = format!(
                "tables:
  - {{name: doc, xml_path: /, levels: [], fields: {fields}}}
  - name: items
    xml_path: /report
    levels: [item]
    fields: [{{name: v, xml_path: /report/item/v, data_type: Int32}}]"
            );
            lower(&Config::from_yaml_str(&yaml).unwrap())
        };
        let open = config("[{name: title, xml_path: /report/title, data_type: Utf8}]");
        assert_eq!(node(&open, "/report").row, Some(0));
        assert_eq!(open.tables[1].numbers, [position(1)]);

        let inert = config("[]");
        assert_eq!(node(&inert, "/report").row, None);
        assert_eq!(inert.tables[1].numbers, [position(1)]);
    }
}
