//! The compiled form of a mapping: what the engine follows, and all it knows.
//!
//! A configuration is written in terms of tables, scopes and paths. The engine
//! works on elements, one at a time. The plan is what connects them: a tree of
//! the paths that matter, where every node lists what to do when its element
//! opens, holds text, or closes. All of that is decided once, when the config
//! loads, so the engine never compares a path or asks which table is open.
//!
//! The plan has no notion of a configuration version. `lower_v1` and `lower_v2`
//! hold the rules of each, and turn them into a plan. Most of what version 2 can
//! say comes down to the same steps as version 1. What does not is in [`Extras`].

use std::ops::{Deref, Range};
use std::sync::Arc;

use arrow::datatypes::{FieldRef, SchemaRef};
use fxhash::FxHashMap;

use crate::mapping::{self, OnRepeat, Type};

/// Everything `Parser::new` compiles, immutable and shared by all its parses.
pub(crate) struct Plan {
    pub tables: Vec<TablePlan>,
    /// The columns of all tables, table by table. One flat list, so a node can
    /// name a column by a single index.
    pub columns: Vec<ColumnPlan>,
    /// The path tree; `NodeId::ROOT` is the document itself.
    pub nodes: Vec<Node>,
    pub options: Options,
    /// For each counter the table whose rows it counts. A counter starts again
    /// where a node [says so](Node::restarts), and in every document.
    pub counters: Vec<usize>,
    /// `None` if nothing in the config needs them, which goes for version 1 and
    /// for most of version 2. The engine then takes steps that never ask.
    pub extras: Option<Box<Extras>>,
}

/// The parser options the engine reads, by their effect on it.
pub(crate) struct Options {
    pub check_end_names: bool,
    pub check_attributes: bool,
    pub strip_namespaces: bool,
    /// Whether the whitespace around an attribute's value can be trimmed. It then
    /// matters which of it was written as a reference.
    pub trims_attributes: bool,
    pub allow_truncated_input: bool,
    pub error_on_unmatched_fields: bool,
    /// Whether a character reference that means nothing is an error everywhere a
    /// path goes through, and not only in the text of a column.
    pub checks_all_references: bool,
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
    /// The columns that number rows. A batch has them first, then the others.
    pub numbers: Vec<NumberPlan>,
    /// Where the columns go that a batch makes in that order: for each column of
    /// the schema, which one it is. Empty if they are in place already.
    pub order: Vec<usize>,
    /// The counter that says which row an error is in. Without one, that is the
    /// number of rows before it in the document.
    pub error_counter: Option<usize>,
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
    pub missing: Missing,
    pub whitespace: Whitespace,
    /// Whether an element inside the text is an error.
    pub refuses_markup: bool,
    pub scale: Option<f64>,
    pub offset: Option<f64>,
}

/// A column that numbers rows, or something else that is filled in like that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumberPlan {
    /// A version 1 level that no open table can supply. The column stays empty,
    /// so building a batch that has rows fails.
    Nothing,
    /// Of this table since the counter started, as a `u32`.
    Position {
        table: usize,
        counter: usize,
    },
    /// Of this table, as a `u64` that goes on from one document of a session to
    /// the next.
    Key(usize),
    // These need `Extras`. The number is that of a counter in there.
    OpenPosition(usize),
    OpenKey(usize),
    /// The nearest row around this one, or null.
    Parent(usize),
    /// Not a number: the name of the row's element.
    ElementName,
}

/// What a row gets if there is no value for a column.
pub(crate) enum Missing {
    Error,
    Null,
    /// A text of length zero, which is what version 1 does for text.
    Empty,
    Default(Box<DefaultValue>),
}

pub(crate) struct DefaultValue {
    pub text: Vec<u8>,
    /// The column's, but without scale and offset: a default is final.
    pub plan: ColumnPlan,
}

/// What to do with whitespace at both ends of a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Whitespace {
    Keep,
    /// It goes, unless it is written as CDATA or as a reference.
    Trim,
    /// It goes, however it is written. A value of nothing else is none.
    Ignore,
}

/// An element or attribute some path goes through, and what to do there.
///
/// At a start tag the engine takes `present`, `restarts` and `attributes`, in
/// that order. At an end tag it takes `row`, then `stops`.
#[derive(Default)]
pub(crate) struct Node {
    pub children: Children,
    /// Where an element leads that is not among the children.
    pub other: NodeId,
    /// Attributes by name, without the `@`. An attribute's node only ever has
    /// `text`.
    pub attributes: Children,
    /// Columns that take the element's text, or the attribute's value.
    pub text: IndexList,
    /// Columns for which the element counts as present, even without text, and
    /// for which a second one in the same row is a duplicate.
    pub present: IndexList,
    /// Counters that start again at zero.
    pub restarts: IndexList,
    /// Columns that read an attribute of this very element, for the rows inside
    /// it. A value left over from the previous one belongs to no row and is
    /// dropped. Only if there are `restarts`.
    pub renews: IndexList,
    /// The table of which a row is complete.
    pub row: Option<usize>,
    /// Whether the parse is done after this element.
    pub stops: bool,
    /// Whether there is more to do, in [`Extras::actions`].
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
    /// An element that must not be here, because a column reads the text around
    /// it as plain text.
    pub const REFUSED: Self = Self(u32::MAX - 1);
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
        if self.0 < Self::FIRST_CHOICE || self.0 >= Self::REFUSED.0 {
            return None;
        }
        Some((self.0 - Self::FIRST_CHOICE) as usize)
    }

    #[inline]
    pub fn is_node(self) -> bool {
        self.0 < Self::FIRST_CHOICE
    }

    #[inline]
    pub fn index(self) -> usize {
        self.0 as usize
    }
}

impl Plan {
    /// The node, or `None` for [`NodeId::UNKNOWN`]. One bounds check answers
    /// both whether the element is known and where its node is.
    #[inline]
    pub fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(id.index())
    }
}

// --- Extras ---

/// What some version 2 configs need on top: values that a row can have several
/// of, or that come from outside it, rows that lie inside each other, namespaces
/// and conditions.
pub(crate) struct Extras {
    /// Aligned with [`Plan::nodes`].
    pub actions: Vec<Actions>,
    /// Aligned with [`Plan::columns`]. `None` is a column that the common steps
    /// take care of.
    pub rules: Vec<Option<CellRules>>,
    /// Counters for tables with [tracked](Actions::rows) rows.
    pub counters: Vec<OpenCounter>,
    pub choices: Vec<Choice>,
    /// The namespaces that paths name. If there are none, the declarations in a
    /// document do not matter.
    pub namespaces: Vec<Arc<str>>,
}

/// What else to do at an element or attribute.
///
/// At a start tag the engine takes the fields in the order they have here. An end
/// tag undoes what has to be undone.
#[derive(Default)]
pub(crate) struct Actions {
    /// Columns that remember a value from inside this element, for as long as it
    /// is open. With which of their scopes that is.
    pub forgets: Vec<(usize, usize)>,
    /// Counters that start at 0 inside this element.
    pub restarts: Vec<usize>,
    /// Counters of the tables in `rows`.
    pub counts: Vec<usize>,
    /// Tables of which this element is a row, if it matters which rows are open:
    /// they can lie inside each other, or a column asks what is around it.
    pub rows: Vec<usize>,
    /// Tables of which a row is complete, besides [`Node::row`].
    pub more_rows: Vec<usize>,
    /// Columns for which the element or attribute is a place to read.
    pub takes: Vec<Take>,
    /// Those of them that take the element's own text only.
    pub text: Vec<Take>,
    /// Those of them that also take the text of the elements inside it.
    pub whole: Vec<Take>,
}

impl Actions {
    pub fn is_empty(&self) -> bool {
        self.forgets.is_empty()
            && self.restarts.is_empty()
            && self.counts.is_empty()
            && self.rows.is_empty()
            && self.more_rows.is_empty()
            && self.takes.is_empty()
    }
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
    /// The elements the column shares with its rows, for values from outside the
    /// row, as how deep each of them lies.
    pub scopes: Vec<usize>,
    /// Whether the value, or each item of the list, is a string.
    pub is_text: bool,
    /// Every match is an item, so there are no repeats.
    pub is_list: bool,
    pub whitespace: mapping::Whitespace,
    pub on_repeat: OnRepeat,
    pub max_value_bytes: usize,
    pub null_values: Vec<Vec<u8>>,
    pub invalid_is_missing: bool,
}

/// Numbers the rows of a table in the order in which they start, and knows which
/// of them are open.
pub(crate) struct OpenCounter {
    pub table: usize,
    /// A key is never used twice, not even in a session. The other kind, a
    /// position, starts again in every document and in the elements that say so.
    pub is_key: bool,
}

/// Indexes of columns, tables or counters. Nearly always none or one, which then
/// need no allocation and no second memory access.
#[derive(Default)]
pub(crate) enum IndexList {
    #[default]
    None,
    One(usize),
    Many(Vec<usize>),
}

impl IndexList {
    pub fn push(&mut self, index: usize) {
        match self {
            Self::None => *self = Self::One(index),
            Self::One(first) => *self = Self::Many(vec![*first, index]),
            Self::Many(all) => all.push(index),
        }
    }

    /// Without looking at the indexes, as `[usize]::is_empty` would.
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }
}

impl FromIterator<usize> for IndexList {
    fn from_iter<T: IntoIterator<Item = usize>>(indexes: T) -> Self {
        let mut list = Self::default();
        indexes.into_iter().for_each(|index| list.push(index));
        list
    }
}

impl Deref for IndexList {
    type Target = [usize];

    #[inline]
    fn deref(&self) -> &[usize] {
        match self {
            Self::None => &[],
            Self::One(index) => std::slice::from_ref(index),
            Self::Many(all) => all,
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
