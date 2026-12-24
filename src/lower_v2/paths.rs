//! All paths of a file as one state machine.
//!
//! With wildcards, one element can be at several places at once: under the paths
//! `/r/**/a` and `/r/*/b`, an element `x` in `r` is on its way along both. The
//! engine should not have to follow each of them. So every *set* of places that
//! can occur together becomes a node here, and finding the next node is one
//! lookup by name, with or without wildcards.
//!
//! The number of sets can grow exponentially with the number of `**`. That takes
//! contrived files, and is refused above a limit.

use std::sync::Arc;

use fxhash::FxHashMap;

use super::Refused;
use crate::mapping::{self, Step, Text};
use crate::plan::{Actions, Children, Choice, From, Node, NodeId, Take};

/// Nodes and choices allowed on top of a few for each place.
const EXTRA_NODES: usize = 10_000;

/// A place in the paths: the elements that the steps so far lead to.
pub(super) type Spot = usize;

/// The top of the document, where the paths start that do not start at a row.
pub(super) const DOCUMENT: Spot = 0;

pub(super) struct Paths {
    spots: Vec<SpotData>,
    known: FxHashMap<(Spot, Step), Spot>,
    /// For each table and each of its `rows`, the spot from which the paths
    /// inside such a row start.
    rows: Vec<Vec<Spot>>,
    /// Those that the paths name. A name refers to one by its index.
    namespaces: Vec<Arc<str>>,
}

#[derive(Default)]
struct SpotData {
    /// The table, for a spot inside a row.
    table: Option<usize>,
    edges: Vec<Edge>,
    /// The spot after a `**`, which can take no element too.
    any_depth: Option<Spot>,
    /// Whether this is such a spot. Then it still holds one element further.
    is_any_depth: bool,
    attributes: Vec<(Name, Spot)>,
    marks: Marks,
}

/// A name as the reader is asked for it: without prefix, or with
/// `names: literal` all of it.
#[derive(Clone, PartialEq, Eq)]
struct Name {
    local: Box<[u8]>,
    namespace: Option<usize>,
}

struct Edge {
    /// `None` is `*`.
    name: Option<Box<[u8]>>,
    /// What else has to be true. All of it.
    conditions: Vec<Is>,
    to: Spot,
}

/// Something about an element or attribute that its local name does not settle.
#[derive(Clone)]
enum Is {
    InNamespace(usize),
    WithAttribute { attribute: Name, value: Box<[u8]> },
}

impl Is {
    /// Whether both are about the same thing, of which there is only one. Then
    /// a single lookup settles them both.
    fn has_subject_of(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::InNamespace(_), Self::InNamespace(_)) => true,
            (
                Self::WithAttribute { attribute: a, .. },
                Self::WithAttribute { attribute: b, .. },
            ) => a == b,
            _ => false,
        }
    }

    fn agrees_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::InNamespace(a), Self::InNamespace(b)) => a == b,
            (Self::WithAttribute { value: a, .. }, Self::WithAttribute { value: b, .. }) => a == b,
            _ => false,
        }
    }
}

/// A spot that is only reached if all of this holds.
type Open = (Vec<Is>, Spot);

/// What a path wants to happen at its end. Merged into [`Node`] and [`Actions`].
#[derive(Default)]
pub(super) struct Marks {
    /// A table, and which of its `rows` this is.
    pub rows: Vec<(usize, usize)>,
    /// See [`Node::restarts`].
    pub node_restarts: Vec<usize>,
    pub counts: Vec<usize>,
    pub restarts: Vec<usize>,
    pub forgets: Vec<(usize, usize)>,
    pub takes: Vec<TakeMark>,
    pub stops: bool,
}

pub(super) struct TakeMark {
    pub take: Take,
    /// `None` for an attribute.
    pub text: Option<Text>,
}

pub(super) struct Compiled {
    pub nodes: Vec<Node>,
    pub actions: Vec<Actions>,
    pub choices: Vec<Choice>,
    pub namespaces: Vec<Arc<str>>,
    /// Whether an element or attribute can be at each spot.
    pub reached: Vec<bool>,
}

impl Paths {
    pub fn new() -> Self {
        Self {
            spots: vec![SpotData::default()],
            known: FxHashMap::default(),
            rows: Vec::new(),
            namespaces: Vec::new(),
        }
    }

    /// Adds the next table, which has so many `rows`.
    pub fn add_table(&mut self, rows: usize) {
        let first = self.spots.len();
        let table = Some(self.rows.len());
        self.spots.extend((0..rows).map(|_| SpotData {
            table,
            ..SpotData::default()
        }));
        self.rows.push((first..first + rows).collect());
    }

    pub fn row(&self, table: usize, kind: usize) -> Spot {
        self.rows[table][kind]
    }

    pub fn marks(&mut self, spot: Spot) -> &mut Marks {
        &mut self.spots[spot].marks
    }

    fn add(&mut self, from: Spot) -> Spot {
        self.spots.push(SpotData {
            table: self.spots[from].table,
            ..SpotData::default()
        });
        self.spots.len() - 1
    }

    /// The spot the steps lead to. Paths share the spots of their first steps.
    pub fn follow(&mut self, from: Spot, steps: &[Step]) -> Spot {
        let mut spot = from;
        for step in steps {
            let key = (spot, step.clone());
            if let Some(&known) = self.known.get(&key) {
                spot = known;
                continue;
            }
            let to = self.add(spot);
            match step {
                Step::AnyDepth => {
                    self.spots[to].is_any_depth = true;
                    self.spots[spot].any_depth = Some(to);
                }
                Step::Element { name, condition } => {
                    let name = name.as_ref().map(|name| self.name(name));
                    let namespace = name.as_ref().and_then(|name| name.namespace);
                    let mut conditions: Vec<Is> =
                        namespace.map(Is::InNamespace).into_iter().collect();
                    if let Some(condition) = condition {
                        conditions.push(Is::WithAttribute {
                            attribute: self.name(&condition.attribute),
                            value: condition.value.as_bytes().into(),
                        });
                    }
                    self.spots[spot].edges.push(Edge {
                        name: name.map(|name| name.local),
                        conditions,
                        to,
                    });
                }
            }
            self.known.insert(key, to);
            spot = to;
        }
        spot
    }

    pub fn attribute(&mut self, of: Spot, name: &mapping::Name) -> Spot {
        let name = self.name(name);
        let mut attributes = self.spots[of].attributes.iter();
        if let Some((_, known)) = attributes.find(|(known, _)| *known == name) {
            return *known;
        }
        let spot = self.add(of);
        self.spots[of].attributes.push((name, spot));
        spot
    }

    fn name(&mut self, name: &mapping::Name) -> Name {
        let namespace = name.namespace.as_ref().map(|uri| {
            let known = self.namespaces.iter().position(|known| known == uri);
            known.unwrap_or_else(|| {
                self.namespaces.push(Arc::clone(uri));
                self.namespaces.len() - 1
            })
        });
        Name {
            local: name.local.as_bytes().into(),
            namespace,
        }
    }

    pub fn compile(self) -> Result<Compiled, Refused> {
        let mut compiler = Compiler {
            limit: EXTRA_NODES + 4 * self.spots.len(),
            reached: vec![false; self.spots.len()],
            paths: self,
            nodes: Vec::new(),
            actions: Vec::new(),
            choices: Vec::new(),
            sets: Vec::new(),
            known: FxHashMap::default(),
            known_attributes: FxHashMap::default(),
        };
        let document = compiler.node(vec![DOCUMENT])?;
        debug_assert_eq!(document, NodeId::ROOT);
        // Nodes are added at the end while this goes on.
        let mut index = 0;
        while index < compiler.nodes.len() {
            compiler.connect(index)?;
            index += 1;
        }
        Ok(Compiled {
            nodes: compiler.nodes,
            actions: compiler.actions,
            choices: compiler.choices,
            namespaces: compiler.paths.namespaces,
            reached: compiler.reached,
        })
    }
}

struct Compiler {
    paths: Paths,
    limit: usize,
    reached: Vec<bool>,
    nodes: Vec<Node>,
    actions: Vec<Actions>,
    choices: Vec<Choice>,
    /// The spots of each node. Empty for an attribute, which leads nowhere.
    sets: Vec<Vec<Spot>>,
    known: FxHashMap<Vec<Spot>, NodeId>,
    known_attributes: FxHashMap<Vec<Spot>, NodeId>,
}

impl Compiler {
    /// The node for an element that the paths lead to by all of these spots.
    fn node(&mut self, mut spots: Vec<Spot>) -> Result<NodeId, Refused> {
        let rows: Vec<(usize, usize)> = spots
            .iter()
            .flat_map(|&spot| self.paths.spots[spot].marks.rows.iter().copied())
            .collect();
        // What lies in a row belongs to that row, and no longer to one of the
        // same table around it.
        let is_open = |spot: &Spot| {
            let table = self.paths.spots[*spot].table;
            table.is_none_or(|table| rows.iter().all(|row| row.0 != table))
        };
        spots.retain(is_open);
        spots.extend(
            rows.iter()
                .map(|&(table, kind)| self.paths.rows[table][kind]),
        );
        // `**` can be no element at all.
        let mut index = 0;
        while index < spots.len() {
            spots.extend(self.paths.spots[spots[index]].any_depth);
            index += 1;
        }
        spots.sort_unstable();
        spots.dedup();
        if spots.is_empty() {
            return Ok(NodeId::UNKNOWN);
        }
        if let Some(&known) = self.known.get(&spots) {
            return Ok(known);
        }
        let id = self.add(&spots, spots.clone())?;
        self.known.insert(spots, id);
        Ok(id)
    }

    fn add(&mut self, spots: &[Spot], leads_on: Vec<Spot>) -> Result<NodeId, Refused> {
        self.check_size()?;
        let id = NodeId::new(self.nodes.len());
        let mut actions = Actions::default();
        let mut restarts = Vec::new();
        let mut stops = false;
        let mut takes: Vec<&TakeMark> = Vec::new();
        for &spot in spots {
            self.reached[spot] = true;
            let marks = &self.paths.spots[spot].marks;
            let tables: Vec<usize> = marks.rows.iter().map(|row| row.0).collect();
            extend_new(&mut actions.rows, &tables);
            extend_new(&mut actions.counts, &marks.counts);
            extend_new(&mut actions.restarts, &marks.restarts);
            extend_new(&mut restarts, &marks.node_restarts);
            extend_new(&mut actions.forgets, &marks.forgets);
            stops |= marks.stops;
            for mark in &marks.takes {
                // Several paths of a column can lead to one element, which is
                // still one value. They then hold it equally long, or the config
                // would not have loaded: a path that parts from the row's sooner
                // cannot lead to the same place, and the same goes for the paths
                // of another kind of row in the shared element.
                if takes.iter().all(|t| t.take.column != mark.take.column) {
                    takes.push(mark);
                }
            }
        }
        for mark in takes {
            actions.takes.push(mark.take);
            match mark.text {
                None => {}
                Some(Text::All) => actions.whole.push(mark.take),
                Some(Text::Own | Text::Plain) => actions.text.push(mark.take),
            }
        }
        self.nodes.push(Node {
            restarts: restarts.into_iter().collect(),
            stops,
            ..Node::default()
        });
        self.actions.push(actions);
        self.sets.push(leads_on);
        Ok(id)
    }

    fn check_size(&self) -> Result<(), Refused> {
        match self.nodes.len() + self.choices.len() < self.limit {
            true => Ok(()),
            false => Err(Refused::TooLarge),
        }
    }

    /// Finds where each name leads from a node, and which attributes it reads.
    fn connect(&mut self, index: usize) -> Result<(), Refused> {
        let spots = std::mem::take(&mut self.sets[index]);
        let stay = |&spot: &Spot| self.paths.spots[spot].is_any_depth;
        let stay: Vec<Spot> = spots.iter().copied().filter(stay).collect();

        let mut names: Vec<Box<[u8]>> = Vec::new();
        let mut by_name: FxHashMap<Box<[u8]>, Vec<Open>> = FxHashMap::default();
        let mut any_name: Vec<Open> = Vec::new();
        let mut attributes: Vec<(Box<[u8]>, Vec<Open>)> = Vec::new();
        for &spot in &spots {
            let data = &self.paths.spots[spot];
            for edge in &data.edges {
                let open = (edge.conditions.clone(), edge.to);
                match &edge.name {
                    None => any_name.push(open),
                    Some(name) => {
                        let edges = by_name.entry(name.clone()).or_insert_with(|| {
                            names.push(name.clone());
                            Vec::new()
                        });
                        edges.push(open);
                    }
                }
            }
            for (name, to) in &data.attributes {
                let conditions = name.namespace.map(Is::InNamespace).into_iter().collect();
                let open = (conditions, *to);
                match attributes
                    .iter_mut()
                    .find(|(known, _)| *known == name.local)
                {
                    Some((_, spots)) => spots.push(open),
                    None => attributes.push((name.local.clone(), vec![open])),
                }
            }
        }

        for name in names {
            let mut edges = by_name.remove(&name).unwrap_or_default();
            edges.extend_from_slice(&any_name);
            let to = self.choose(stay.clone(), edges, Self::node, 0)?;
            self.nodes[index].children.insert(&name, to);
        }
        self.nodes[index].other = self.choose(stay, any_name, Self::node, 0)?;
        for (name, open) in attributes {
            let to = self.choose(Vec::new(), open, Self::attribute, 0)?;
            self.nodes[index].attributes.insert(&name, to);
        }
        Ok(())
    }

    /// The node for an attribute that is at all of these spots.
    fn attribute(&mut self, mut spots: Vec<Spot>) -> Result<NodeId, Refused> {
        if spots.is_empty() {
            return Ok(NodeId::UNKNOWN);
        }
        spots.sort_unstable();
        if let Some(&known) = self.known_attributes.get(&spots) {
            return Ok(known);
        }
        let id = self.add(&spots, Vec::new())?;
        self.known_attributes.insert(spots, id);
        Ok(id)
    }

    /// Where something leads that is at `spots` in any case, and at the `open`
    /// ones if their conditions hold. `end` makes the node.
    ///
    /// Settles one subject at a time, such as the value of one attribute.
    fn choose(
        &mut self,
        mut spots: Vec<Spot>,
        mut open: Vec<Open>,
        end: fn(&mut Self, Vec<Spot>) -> Result<NodeId, Refused>,
        depth: usize,
    ) -> Result<NodeId, Refused> {
        open.retain(|(conditions, to)| {
            if conditions.is_empty() {
                spots.push(*to);
            }
            !conditions.is_empty()
        });
        let Some(subject) = open.first().map(|(conditions, _)| conditions[0].clone()) else {
            return end(self, spots);
        };
        // Each subject doubles the number of nodes. No limit allows for this many,
        // and finding that out one by one would take a while.
        if depth > 32 {
            return Err(Refused::TooLarge);
        }
        let mut values: Vec<Is> = Vec::new();
        for condition in open.iter().flat_map(|(conditions, _)| conditions) {
            let is_known = values.iter().any(|known| known.agrees_with(condition));
            if condition.has_subject_of(&subject) && !is_known {
                values.push(condition.clone());
            }
        }
        // What is still open if the subject has this value, or none of them.
        let settle = |value: Option<&Is>| -> Vec<Open> {
            let after = |(conditions, to): &Open| {
                let (settled, rest): (Vec<Is>, Vec<Is>) = conditions
                    .iter()
                    .cloned()
                    .partition(|condition| condition.has_subject_of(&subject));
                let holds =
                    |condition: &Is| value.is_some_and(|value| value.agrees_with(condition));
                settled.iter().all(holds).then_some((rest, *to))
            };
            open.iter().filter_map(after).collect()
        };

        let other = self.choose(spots.clone(), settle(None), end, depth + 1)?;
        let mut leads = Vec::with_capacity(values.len());
        for value in &values {
            leads.push(self.choose(spots.clone(), settle(Some(value)), end, depth + 1)?);
        }
        self.check_size()?;
        self.choices.push(match subject {
            Is::InNamespace(_) => {
                let number = |value| match value {
                    Is::InNamespace(number) => number,
                    Is::WithAttribute { .. } => unreachable!("they have the same subject"),
                };
                Choice::Namespace {
                    values: values.into_iter().map(number).zip(leads).collect(),
                    other,
                }
            }
            Is::WithAttribute { attribute, .. } => {
                let mut to = Children::default();
                for (value, lead) in values.iter().zip(leads) {
                    if let Is::WithAttribute { value, .. } = value {
                        to.insert(value, lead);
                    }
                }
                Choice::Attribute {
                    name: attribute.local,
                    namespace: attribute.namespace,
                    values: to,
                    other,
                }
            }
        });
        Ok(NodeId::choice(self.choices.len() - 1))
    }
}

fn extend_new<T: Copy + PartialEq>(list: &mut Vec<T>, items: &[T]) {
    for item in items {
        if !list.contains(item) {
            list.push(*item);
        }
    }
}

impl Take {
    pub(super) fn in_row(column: usize, table: usize) -> Self {
        Self {
            column,
            from: From::Row(table),
        }
    }

    pub(super) fn outside(column: usize, scope: usize) -> Self {
        Self {
            column,
            from: From::Outside(scope),
        }
    }
}
