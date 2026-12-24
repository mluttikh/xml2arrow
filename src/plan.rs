//! The compiled form of a mapping: what the engine follows, and all it knows.
//!
//! A configuration is written in terms of tables, scopes and paths. The engine
//! works on elements, one at a time. The plan is what connects them: a tree of
//! the paths that matter, where every node lists what to do when its element
//! opens, holds text, or closes. All of that is decided once, when the config
//! loads, so the engine never compares a path or asks which table is open.
//!
//! The plan has no notion of a configuration version. `lower_v1` holds the
//! version 1 rules and turns them into a plan.

use std::ops::{Deref, Range};
use std::sync::Arc;

use arrow::datatypes::{FieldRef, SchemaRef};
use fxhash::FxHashMap;

use crate::mapping::{Info, OnRepeat, Type, Whitespace};

/// Everything `Parser::new` compiles, immutable and shared by all its parses.
pub(crate) struct Plan {
    pub tables: Vec<TablePlan>,
    /// The columns of all tables, table by table. One flat list, so a node can
    /// name a column by a single index.
    pub columns: Vec<ColumnPlan>,
    /// The path tree; `NodeId::ROOT` is the document itself.
    pub nodes: Vec<Node>,
    pub options: Options,
    /// Set if the version 2 rules apply. Then [`Node`] only holds the tree,
    /// `stops` and the [simple](CellRules::is_simple) columns, and everything else
    /// to do is in here.
    pub mapped: Option<Box<MappedPlan>>,
}

/// The parser options the engine reads, by their effect on it.
pub(crate) struct Options {
    pub check_end_names: bool,
    pub check_attributes: bool,
    pub strip_namespaces: bool,
    pub trim_text: bool,
    pub allow_truncated_input: bool,
    pub error_on_unmatched_fields: bool,
    /// `usize::MAX` when there is no limit, so that the check on the hot path
    /// is a plain comparison.
    pub max_value_bytes: usize,
    /// Whether any path reads an attribute. If not, the event loop is compiled
    /// without the code for them.
    pub reads_attributes: bool,
    /// Only for the wording of an unmatched-fields error.
    pub has_stop_paths: bool,
}

pub(crate) struct TablePlan {
    pub name: Arc<str>,
    /// The element the config names for this table, for error messages.
    pub path: String,
    pub schema: SchemaRef,
    /// The tables whose row counters fill the leading index columns.
    ///
    /// `None` is a level the config names but no open table can supply. Its
    /// column stays empty, so building a batch that has rows fails.
    pub counters: Vec<Option<usize>>,
    /// This table's part of [`Plan::columns`].
    pub columns: Range<usize>,
    /// Whether the table only counts rows, for the number columns of others,
    /// and is no part of the output.
    pub is_structural: bool,
}

pub(crate) struct ColumnPlan {
    /// The column in the output schema, which holds its name.
    pub field: FieldRef,
    /// The configured path, for error messages.
    pub path: String,
    pub table: usize,
    /// Only version 2 has more than a plain type.
    pub data_type: Type,
    pub nullable: bool,
    pub scale: Option<f64>,
    pub offset: Option<f64>,
}

/// An element or attribute some path goes through, and what to do there.
///
/// At a start tag the engine takes `present`, `restarts` and `attributes`, in
/// that order. At an end tag it takes `ends_row`, then `stops`.
#[derive(Default)]
pub(crate) struct Node {
    pub children: Children,
    /// Attributes by name, without the `@`. An attribute's node only ever has
    /// `text`.
    pub attributes: Children,
    /// Columns that take the element's text, or the attribute's value.
    pub text: ColumnList,
    /// Columns for which the element counts as present, even without text, and
    /// for which a second one in the same row is a duplicate.
    pub present: ColumnList,
    /// The table whose row counter starts again at zero.
    pub restarts: Option<usize>,
    /// Columns of that table that read an attribute of this very element. A
    /// value left over from the previous one belongs to no row and is dropped.
    pub renews: ColumnList,
    /// The table of which a row is complete.
    pub ends_row: Option<usize>,
    /// Whether the parse is done after this element.
    pub stops: bool,
    /// Only in version 2: whether what to do is in [`Actions`]. If not, there are
    /// only simple columns here. Those are in `present`, and in `text` as well if
    /// they take the element's text.
    pub has_actions: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NodeId(u32);

impl Default for NodeId {
    fn default() -> Self {
        Self::UNKNOWN
    }
}

impl NodeId {
    pub const ROOT: Self = Self(0);
    /// An element no path goes through, or anything inside one. It is past the
    /// end of any node list, so looking it up finds nothing.
    pub const UNKNOWN: Self = Self(u32::MAX);
    /// From here on it is not a node but a [`Choice`]. Being past the end too, it
    /// is never taken for a node.
    const FIRST_CHOICE: u32 = 1 << 31;

    pub fn new(index: usize) -> Self {
        let id = u32::try_from(index).ok();
        let id = id.filter(|id| *id < Self::FIRST_CHOICE);
        Self(id.expect("far fewer nodes"))
    }

    pub fn choice(index: usize) -> Self {
        Self(Self::new(index).0 + Self::FIRST_CHOICE)
    }

    #[inline]
    pub fn as_choice(self) -> Option<usize> {
        if self.0 < Self::FIRST_CHOICE || self == Self::UNKNOWN {
            return None;
        }
        Some((self.0 - Self::FIRST_CHOICE) as usize)
    }

    #[inline]
    pub fn index(self) -> usize {
        self.0 as usize
    }
}

impl Plan {
    /// Whether the reader has to say where in the document it is.
    #[inline]
    pub fn tracks_position(&self) -> bool {
        self.mapped
            .as_ref()
            .is_some_and(|mapped| mapped.tracks_position)
    }

    /// The node, or `None` for [`NodeId::UNKNOWN`]. One bounds check answers
    /// both whether the element is known and where its node is.
    #[inline]
    pub fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(id.index())
    }
}

// --- Version 2 ---

/// What the version 2 rules add to a [`Plan`].
pub(crate) struct MappedPlan {
    /// Aligned with [`Plan::nodes`].
    pub actions: Vec<Actions>,
    /// Aligned with [`Plan::columns`].
    pub rules: Vec<CellRules>,
    pub counters: Vec<CounterPlan>,
    pub choices: Vec<Choice>,
    /// Aligned with [`Plan::tables`].
    pub tables: Vec<MappedTable>,
    /// The namespaces that paths name. If there are none, the declarations in a
    /// document do not matter.
    pub namespaces: Vec<Arc<str>>,
    /// Whether the reader has to say where in the document it is.
    pub tracks_position: bool,
}

/// What to do at an element or attribute.
///
/// At a start tag the engine takes the fields in the order they have here. An end
/// tag undoes what has to be undone and completes the `rows`.
#[derive(Default)]
pub(crate) struct Actions {
    /// A column that reads its text and accepts no elements in there. The node
    /// then has no children, so this is only asked when none was found.
    pub plain: Option<usize>,
    /// Columns that remember a value from inside this element, for as long as it
    /// is open. With which of their scopes that is.
    pub forgets: Vec<(usize, usize)>,
    /// Counters that start at 0 inside this element.
    pub restarts: Vec<usize>,
    /// Counters of the tables in `rows`.
    pub counts: Vec<usize>,
    /// Columns for which the element or attribute is a place to read.
    pub takes: Vec<Take>,
    /// Those of them that take the element's own text only.
    pub text: Vec<Take>,
    /// Those of them that also take the text of the elements inside it.
    pub whole: Vec<Take>,
    /// Tables of which this element is a row.
    pub rows: Vec<usize>,
    /// Where an element leads that is not among the node's children.
    pub other: NodeId,
}

/// That a column reads a value here.
#[derive(Clone, Copy)]
pub(crate) struct Take {
    pub column: usize,
    pub from: From,
}

#[derive(Clone, Copy)]
pub(crate) enum From {
    /// The innermost open row of this table, the column's own.
    Row(usize),
    /// Outside the row, for as long as the element of this scope is open.
    Outside(usize),
}

/// Where an element or attribute leads depends on more than its name.
pub(crate) enum Choice {
    /// `m:value`. By the number of the namespace.
    Namespace {
        values: Vec<(usize, NodeId)>,
        /// In another namespace, or in none.
        other: NodeId,
    },
    /// `p[@name='t']`.
    Attribute {
        name: Box<[u8]>,
        namespace: Option<usize>,
        /// By the value of the attribute.
        values: Children,
        /// With another value, or without the attribute.
        other: NodeId,
    },
}

/// How the text of a column becomes its value.
pub(crate) struct CellRules {
    /// Whether every value is either the only one in its row or an error, and
    /// rows and matches never lie inside each other. Nearly all columns are like
    /// that, and the engine has a short way for them.
    pub is_simple: bool,
    /// The elements the column shares with its rows, for values from outside the
    /// row, as how deep each of them lies.
    pub scopes: Vec<usize>,
    /// Whether the value, or each item of the list, is a string.
    pub is_text: bool,
    /// Every match is an item, so there are no repeats.
    pub is_list: bool,
    pub whitespace: Whitespace,
    pub on_repeat: OnRepeat,
    pub max_value_bytes: usize,
    pub null_values: Vec<Vec<u8>>,
    pub invalid_is_missing: bool,
    pub missing: Missing,
}

pub(crate) enum Missing {
    Error,
    Null,
    Default(Box<DefaultValue>),
}

pub(crate) struct DefaultValue {
    pub text: Vec<u8>,
    /// The column's, but without scale and offset: a default is final.
    pub plan: ColumnPlan,
}

/// Something that numbers the rows of a table.
pub(crate) struct CounterPlan {
    pub table: usize,
    /// A key is never used twice, not even in a session, and is a `u64`. The
    /// other kind, a position, starts again in every document and in the
    /// elements that say so, and is a `u32`.
    pub is_key: bool,
}

pub(crate) struct MappedTable {
    /// The columns that are filled from a counter, or know where the row is.
    pub numbers: Vec<NumberPlan>,
    /// The arrays of a batch are made in the order numbers, values. This says
    /// which of them comes first, second and so on in the schema.
    pub order: Vec<usize>,
    /// Whether a column says where the row starts, or what it is called.
    pub keeps_start: bool,
}

/// A column whose value is not read from the document. The number is that of the
/// counter.
#[derive(Clone, Copy)]
pub(crate) enum NumberPlan {
    /// The row that this one is, or lies in.
    Key(usize),
    /// The nearest row around this one, or null.
    Parent(usize),
    Position(usize),
    Info(Info),
}

/// Column numbers. Nearly always none or one, which then need no allocation and
/// no second memory access.
#[derive(Default)]
pub(crate) enum ColumnList {
    #[default]
    None,
    One(usize),
    Many(Vec<usize>),
}

impl ColumnList {
    pub fn push(&mut self, column: usize) {
        match self {
            Self::None => *self = Self::One(column),
            Self::One(first) => *self = Self::Many(vec![*first, column]),
            Self::Many(columns) => columns.push(column),
        }
    }
}

impl Deref for ColumnList {
    type Target = [usize];

    #[inline]
    fn deref(&self) -> &[usize] {
        match self {
            Self::None => &[],
            Self::One(column) => std::slice::from_ref(column),
            Self::Many(columns) => columns,
        }
    }
}

/// Above this many names, hashing beats comparing them one by one. Most
/// elements have fewer configured children.
const SMALL_CHILDREN_THRESHOLD: usize = 8;

/// The names that lead on from a node.
pub(crate) enum Children {
    Small(Vec<(Box<[u8]>, NodeId)>),
    Large(FxHashMap<Box<[u8]>, NodeId>),
}

impl Default for Children {
    fn default() -> Self {
        Self::Small(Vec::new())
    }
}

impl Children {
    #[inline]
    pub fn get(&self, name: &[u8]) -> Option<NodeId> {
        match self {
            Self::Small(entries) => entries
                .iter()
                .find(|(child, _)| child.as_ref() == name)
                .map(|&(_, id)| id),
            Self::Large(map) => map.get(name).copied(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        // Only a list that outgrew the threshold becomes a map.
        matches!(self, Self::Small(entries) if entries.is_empty())
    }

    /// Adds a name that is not there yet.
    pub fn insert(&mut self, name: &[u8], id: NodeId) {
        match self {
            Self::Small(entries) if entries.len() < SMALL_CHILDREN_THRESHOLD => {
                entries.push((name.into(), id));
            }
            Self::Small(entries) => {
                let mut map: FxHashMap<_, _> = entries.drain(..).collect();
                map.insert(name.into(), id);
                *self = Self::Large(map);
            }
            Self::Large(map) => {
                map.insert(name.into(), id);
            }
        }
    }
}

/// Builds the node list from paths. Paths that share their first steps share
/// the nodes for them.
pub(crate) struct PathTree {
    pub nodes: Vec<Node>,
    /// How each node was reached, aligned with `nodes`. Only needed while
    /// lowering. A node always comes after its parent.
    pub origins: Vec<Origin>,
}

#[derive(Clone, Copy)]
pub(crate) struct Origin {
    pub parent: NodeId,
    pub is_attribute: bool,
}

impl PathTree {
    pub fn new() -> Self {
        Self {
            nodes: vec![Node::default()],
            origins: vec![Origin {
                parent: NodeId::ROOT,
                is_attribute: false,
            }],
        }
    }

    /// The node at the end of a path, created if needed. A step that starts
    /// with `@` is an attribute.
    pub fn intern<'a>(&mut self, steps: impl Iterator<Item = &'a [u8]>) -> NodeId {
        steps.fold(NodeId::ROOT, |parent, step| {
            let (name, is_attribute) = match step.strip_prefix(b"@") {
                Some(name) => (name, true),
                None => (step, false),
            };
            let next = NodeId(u32::try_from(self.nodes.len()).expect("fewer than 2^32 paths"));
            let node = &mut self.nodes[parent.index()];
            let known = if is_attribute {
                &mut node.attributes
            } else {
                &mut node.children
            };
            if let Some(id) = known.get(name) {
                return id;
            }
            known.insert(name, next);
            self.nodes.push(Node::default());
            self.origins.push(Origin {
                parent,
                is_attribute,
            });
            next
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(tree: &mut PathTree, path: &str) -> NodeId {
        tree.intern(path.trim_start_matches('/').split('/').map(str::as_bytes))
    }

    #[test]
    fn paths_share_the_nodes_of_their_common_steps() {
        let mut tree = PathTree::new();
        let a = path(&mut tree, "/r/a");
        let b = path(&mut tree, "/r/b");
        assert_ne!(a, b);
        assert_eq!(path(&mut tree, "/r/a"), a);
        assert_eq!(tree.nodes.len(), 4, "the root, r, a and b");
    }

    #[test]
    fn an_attribute_and_a_child_of_one_name_are_different_nodes() {
        let mut tree = PathTree::new();
        let child = path(&mut tree, "/r/id");
        let attribute = path(&mut tree, "/r/@id");
        assert_ne!(child, attribute);
        let r = path(&mut tree, "/r");
        let r = &tree.nodes[r.index()];
        assert_eq!(r.children.get(b"id"), Some(child));
        assert_eq!(r.attributes.get(b"id"), Some(attribute));
        assert_eq!(r.children.get(b"@id"), None);
    }

    #[test]
    fn children_are_found_on_both_sides_of_the_hashing_threshold() {
        let names: Vec<String> = (0..SMALL_CHILDREN_THRESHOLD * 2)
            .map(|i| format!("n{i}"))
            .collect();
        let mut tree = PathTree::new();
        for (count, name) in names.iter().enumerate() {
            path(&mut tree, name);
            let root = &tree.nodes[0].children;
            assert_eq!(
                matches!(root, Children::Large(_)),
                count + 1 > SMALL_CHILDREN_THRESHOLD
            );
            for (index, known) in names[..=count].iter().enumerate() {
                assert_eq!(
                    root.get(known.as_bytes()).map(NodeId::index),
                    Some(index + 1)
                );
            }
            assert_eq!(root.get(b"absent"), None);
        }
    }
}
