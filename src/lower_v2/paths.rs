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
    attributes: Vec<(Box<[u8]>, Spot)>,
    marks: Marks,
}

struct Edge {
    /// `None` is `*`.
    name: Option<Box<[u8]>>,
    condition: Option<Is>,
    to: Spot,
}

/// The attribute must have this value.
#[derive(Clone)]
struct Is {
    attribute: Box<[u8]>,
    value: Box<[u8]>,
}

/// What a path wants to happen at its end. Merged into [`Actions`].
#[derive(Default)]
pub(super) struct Marks {
    /// A table, and which of its `rows` this is.
    pub rows: Vec<(usize, usize)>,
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
    /// Whether an element or attribute can be at each spot.
    pub reached: Vec<bool>,
}

impl Paths {
    pub fn new() -> Self {
        Self {
            spots: vec![SpotData::default()],
            known: FxHashMap::default(),
            rows: Vec::new(),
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
    pub fn follow(&mut self, from: Spot, steps: &[Step]) -> Result<Spot, Refused> {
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
                    let name = name.as_ref().map(as_written).transpose()?;
                    let condition = condition.as_ref().map(|condition| {
                        Ok(Is {
                            attribute: as_written(&condition.attribute)?,
                            value: condition.value.as_bytes().into(),
                        })
                    });
                    self.spots[spot].edges.push(Edge {
                        name,
                        condition: condition.transpose()?,
                        to,
                    });
                }
            }
            self.known.insert(key, to);
            spot = to;
        }
        Ok(spot)
    }

    pub fn attribute(&mut self, of: Spot, name: &mapping::Name) -> Result<Spot, Refused> {
        let name = as_written(name)?;
        let mut attributes = self.spots[of].attributes.iter();
        if let Some((_, known)) = attributes.find(|(known, _)| *known == name) {
            return Ok(*known);
        }
        let spot = self.add(of);
        self.spots[of].attributes.push((name, spot));
        Ok(spot)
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
            reached: compiler.reached,
        })
    }
}

/// The name as the reader is asked for it: without prefix, or with
/// `names: literal` all of it.
fn as_written(name: &mapping::Name) -> Result<Box<[u8]>, Refused> {
    match name.namespace {
        None => Ok(name.local.as_bytes().into()),
        Some(_) => Err(Refused::NotYet("namespaces")),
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
        let mut stops = false;
        let mut takes: Vec<&TakeMark> = Vec::new();
        for &spot in spots {
            self.reached[spot] = true;
            let marks = &self.paths.spots[spot].marks;
            let tables: Vec<usize> = marks.rows.iter().map(|row| row.0).collect();
            extend_new(&mut actions.rows, &tables);
            extend_new(&mut actions.counts, &marks.counts);
            extend_new(&mut actions.restarts, &marks.restarts);
            extend_new(&mut actions.forgets, &marks.forgets);
            stops |= marks.stops;
            for mark in &marks.takes {
                // Several paths of a column can lead to one element, which is
                // still one value. They then hold it equally long: a path that
                // parts from the row's sooner cannot lead to the same place, or
                // the config would not have loaded.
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
                Some(Text::Own) => actions.text.push(mark.take),
                Some(Text::Plain) => {
                    actions.text.push(mark.take);
                    actions.plain.get_or_insert(mark.take.column);
                }
            }
        }
        self.nodes.push(Node {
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
        let mut by_name: FxHashMap<Box<[u8]>, Vec<(Spot, usize)>> = FxHashMap::default();
        let mut any_name = Vec::new();
        let mut attributes: Vec<(Box<[u8]>, Vec<Spot>)> = Vec::new();
        for &spot in &spots {
            let data = &self.paths.spots[spot];
            for (edge, name) in data.edges.iter().map(|edge| &edge.name).enumerate() {
                match name {
                    None => any_name.push((spot, edge)),
                    Some(name) => {
                        let edges = by_name.entry(name.clone()).or_insert_with(|| {
                            names.push(name.clone());
                            Vec::new()
                        });
                        edges.push((spot, edge));
                    }
                }
            }
            for (name, to) in &data.attributes {
                match attributes.iter_mut().find(|(known, _)| known == name) {
                    Some((_, spots)) => spots.push(*to),
                    None => attributes.push((name.clone(), vec![*to])),
                }
            }
        }

        for name in names {
            let mut edges = by_name.remove(&name).unwrap_or_default();
            edges.extend_from_slice(&any_name);
            let to = self.after(&stay, &edges)?;
            self.nodes[index].children.insert(&name, to);
        }
        self.actions[index].other = self.after(&stay, &any_name)?;
        for (name, mut spots) in attributes {
            spots.sort_unstable();
            let id = match self.known_attributes.get(&spots) {
                Some(&known) => known,
                None => {
                    let id = self.add(&spots, Vec::new())?;
                    self.known_attributes.insert(spots, id);
                    id
                }
            };
            self.nodes[index].attributes.insert(&name, id);
        }
        Ok(())
    }

    /// Where an element leads that takes these edges, as far as their conditions
    /// allow. `spots` are reached in any case.
    fn after(&mut self, spots: &[Spot], edges: &[(Spot, usize)]) -> Result<NodeId, Refused> {
        let mut spots = spots.to_vec();
        let mut conditions = Vec::new();
        for &(spot, edge) in edges {
            let edge = &self.paths.spots[spot].edges[edge];
            match &edge.condition {
                None => spots.push(edge.to),
                Some(condition) => conditions.push((condition.clone(), edge.to)),
            }
        }
        self.choose(spots, &conditions)
    }

    /// One attribute at a time. An element has only one value for each, so all
    /// conditions on the same attribute are settled by a single lookup.
    fn choose(&mut self, spots: Vec<Spot>, conditions: &[(Is, Spot)]) -> Result<NodeId, Refused> {
        let Some((Is { attribute, .. }, _)) = conditions.first() else {
            return self.node(spots);
        };
        let (now, later): (Vec<_>, Vec<_>) = conditions
            .iter()
            .cloned()
            .partition(|(condition, _)| condition.attribute == *attribute);
        let mut values: Vec<(&[u8], Vec<Spot>)> = Vec::new();
        for (Is { value, .. }, to) in &now {
            match values.iter_mut().find(|(known, _)| **known == **value) {
                Some((_, more)) => more.push(*to),
                None => values.push((value, vec![*to])),
            }
        }
        let mut choice = Choice {
            attribute: attribute.clone(),
            values: Children::default(),
            other: self.choose(spots.clone(), &later)?,
        };
        for (value, mut more) in values {
            more.extend_from_slice(&spots);
            choice.values.insert(value, self.choose(more, &later)?);
        }
        self.check_size()?;
        self.choices.push(choice);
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
