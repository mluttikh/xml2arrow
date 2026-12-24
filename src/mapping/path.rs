//! Paths, as text and as steps, and what two of them say about each other.

use std::fmt;
use std::sync::Arc;

/// The namespace of `xml:lang` and `xml:id`. XML defines this prefix itself, so
/// neither a document nor a config has to declare it.
const XML_NAMESPACE: &str = "http://www.w3.org/XML/1998/namespace";

/// A path as written, before it is known what it is relative to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Path {
    pub start: Start,
    pub steps: Vec<Step>,
    pub attribute: Option<Name>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// The top of the document: the path begins with `/`.
    Document,
    /// So many elements above the row, one for each `..`. Zero is the row.
    Row(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Step {
    Element {
        /// `None` is `*`.
        name: Option<Name>,
        condition: Option<Condition>,
    },
    /// `**`: any number of elements, also none.
    AnyDepth,
}

/// `[@attribute='value']`
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Condition {
    pub attribute: Name,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Name {
    /// The URI. `None` matches the name in any namespace.
    pub namespace: Option<Arc<str>>,
    /// The name without prefix, or all of it with `names: literal`.
    pub local: String,
}

/// How the names in paths are to be read, from `options`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Names {
    /// Compare names as the document writes them, prefix included.
    pub literal: bool,
    pub prefixes: Vec<(String, Arc<str>)>,
}

/// Why a path cannot be used. Displays as the end of a sentence about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PathProblem {
    Empty,
    DoubleSlash { instead: String },
    SlashAtEnd { instead: String },
    Dot { instead: String },
    UpInTheMiddle,
    UpFromDocument,
    AttributeNotLast,
    AnyDepthLast,
    NotAName { name: String },
    UnknownPrefix { prefix: String },
    BadCondition,
    SeveralConditions,
    // What depends on where the path is used.
    NotAbsolute,
    NotAnElement,
    WholeDocument,
    AboveDocument,
    DocumentHasNoAttributes,
    DocumentHasNoText,
    OutThroughAnyDepth,
    TextAroundRow,
    MayLeadBack { row: String },
    PartsUnclearly { row: String },
    ForOtherRows { row: String, other: String },
    AnyDepthNotHere,
}

impl Path {
    pub fn parse(text: &str, names: &Names) -> Result<Self, PathProblem> {
        if text.is_empty() {
            return Err(PathProblem::Empty);
        }
        let mut path = Self {
            start: if text.starts_with('/') {
                Start::Document
            } else {
                Start::Row(0)
            },
            steps: Vec::new(),
            attribute: None,
        };
        if matches!(text, "/" | ".") {
            return Ok(path);
        }
        let parts = split(text.strip_prefix('/').unwrap_or(text))?;
        check_spelling(text, &parts)?;
        for part in parts {
            if path.attribute.is_some() {
                return Err(PathProblem::AttributeNotLast);
            }
            if part == ".." {
                match &mut path.start {
                    Start::Document => return Err(PathProblem::UpFromDocument),
                    Start::Row(up) if path.steps.is_empty() => *up += 1,
                    Start::Row(_) => return Err(PathProblem::UpInTheMiddle),
                }
            } else if part == "**" {
                // `**/**` says nothing more than `**`.
                if path.steps.last() != Some(&Step::AnyDepth) {
                    path.steps.push(Step::AnyDepth);
                }
            } else if let Some(name) = part.strip_prefix('@') {
                path.attribute = Some(names.read(name)?);
            } else {
                path.steps.push(element(part, names)?);
            }
        }
        if path.attribute.is_none() && path.steps.last() == Some(&Step::AnyDepth) {
            return Err(PathProblem::AnyDepthLast);
        }
        Ok(path)
    }

    /// The steps of a path that has to name elements from the top of the
    /// document, as `rows` does. No steps is the document itself.
    pub fn into_elements(self) -> Result<Vec<Step>, PathProblem> {
        if self.start != Start::Document {
            return Err(PathProblem::NotAbsolute);
        }
        if self.attribute.is_some() {
            return Err(PathProblem::NotAnElement);
        }
        Ok(self.steps)
    }
}

/// Splits at the slashes, except inside a condition: `p[@href='a/b']` is one part.
fn split(text: &str) -> Result<Vec<&str>, PathProblem> {
    let mut parts = Vec::new();
    let (mut start, mut in_condition, mut quote) = (0, false, None);
    for (index, c) in text.char_indices() {
        match (quote, c) {
            (Some(open), _) => {
                if c == open {
                    quote = None;
                }
            }
            (None, '\'' | '"') if in_condition => quote = Some(c),
            (None, '[') => in_condition = true,
            (None, ']') => in_condition = false,
            (None, '/') if !in_condition => {
                parts.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    if in_condition || quote.is_some() {
        return Err(PathProblem::BadCondition);
    }
    parts.push(&text[start..]);
    Ok(parts)
}

/// Turns down the forms that have another spelling, and gives that one.
fn check_spelling(text: &str, parts: &[&str]) -> Result<(), PathProblem> {
    let top = if text.starts_with('/') { "/" } else { "" };
    let (last, before) = parts.split_last().expect("splitting gives a part");
    if before.iter().any(|part| part.is_empty()) {
        let part = |part: &&str| if part.is_empty() { "**" } else { *part }.to_string();
        let instead: Vec<String> = parts.iter().map(part).collect();
        return Err(PathProblem::DoubleSlash {
            instead: format!("{top}{}", instead.join("/")),
        });
    }
    if last.is_empty() {
        let instead = format!("{top}{}", before.join("/"));
        return Err(PathProblem::SlashAtEnd { instead });
    }
    if parts.contains(&".") {
        let others: Vec<&str> = parts.iter().copied().filter(|part| *part != ".").collect();
        let instead = match others.is_empty() {
            true if top.is_empty() => ".".to_string(),
            _ => format!("{top}{}", others.join("/")),
        };
        return Err(PathProblem::Dot { instead });
    }
    Ok(())
}

/// `name`, `*` or either with a condition.
fn element(part: &str, names: &Names) -> Result<Step, PathProblem> {
    let (name, condition) = match part.split_once('[') {
        Some((name, rest)) => (name, Some(condition(rest, names)?)),
        None => (part, None),
    };
    let name = match name {
        "*" => None,
        name => Some(names.read(name)?),
    };
    Ok(Step::Element { name, condition })
}

/// What follows the `[`.
fn condition(rest: &str, names: &Names) -> Result<Condition, PathProblem> {
    let inside = rest.strip_suffix(']').ok_or(PathProblem::BadCondition)?;
    let inside = inside.trim().strip_prefix('@');
    let (name, value) = inside
        .and_then(|inside| inside.split_once('='))
        .ok_or(PathProblem::BadCondition)?;
    let value = value.trim_start();
    let quote = value.chars().next().filter(|c| matches!(c, '\'' | '"'));
    let quote = quote.ok_or(PathProblem::BadCondition)?;
    let (value, after) = value[1..]
        .split_once(quote)
        .ok_or(PathProblem::BadCondition)?;
    match after.trim_start() {
        "" => {}
        after if after.starts_with(']') => return Err(PathProblem::SeveralConditions),
        _ => return Err(PathProblem::BadCondition),
    }
    Ok(Condition {
        attribute: names.read(name.trim_end())?,
        value: value.to_string(),
    })
}

impl Names {
    fn read(&self, text: &str) -> Result<Name, PathProblem> {
        let (prefix, local) = match text.split_once(':') {
            Some((prefix, local)) => (Some(prefix), local),
            None => (None, text),
        };
        if !is_name(local) || prefix.is_some_and(|prefix| !is_name(prefix)) {
            let name = text.to_string();
            return Err(PathProblem::NotAName { name });
        }
        if self.literal {
            return Ok(Name {
                namespace: None,
                local: text.to_string(),
            });
        }
        let namespace = match prefix {
            None => None,
            Some("xml") => Some(Arc::from(XML_NAMESPACE)),
            Some(prefix) => {
                let mut known = self.prefixes.iter();
                let uri = known.find(|(known, _)| known == prefix).map(|(_, uri)| uri);
                Some(Arc::clone(uri.ok_or_else(|| {
                    PathProblem::UnknownPrefix {
                        prefix: prefix.to_string(),
                    }
                })?))
            }
        };
        Ok(Name {
            namespace,
            local: local.to_string(),
        })
    }
}

/// Close to the rule in the XML specification, which lists the letters. Beyond
/// ASCII any character will do: it can only make a path that matches nothing.
pub(crate) fn is_name(text: &str) -> bool {
    let is_start = |c: char| c.is_ascii_alphabetic() || c == '_' || !c.is_ascii();
    let is_part = |c: char| is_start(c) || c.is_ascii_digit() || matches!(c, '-' | '.');
    text.starts_with(is_start) && text.chars().all(is_part)
}

// --- Relations ---

/// Whether the steps can never lead to the same element from the same parent.
pub(crate) fn differ(a: &Step, b: &Step) -> bool {
    let (
        Step::Element {
            name: name_a,
            condition: condition_a,
        },
        Step::Element {
            name: name_b,
            condition: condition_b,
        },
    ) = (a, b)
    else {
        return false;
    };
    let names_differ = matches!((name_a, name_b), (Some(a), Some(b)) if a.excludes(b));
    let conditions_differ = matches!(
        (condition_a, condition_b),
        (Some(a), Some(b)) if a.attribute == b.attribute && a.value != b.value
    );
    names_differ || conditions_differ
}

impl Name {
    fn excludes(&self, other: &Self) -> bool {
        self.local != other.local
            || matches!((&self.namespace, &other.namespace), (Some(a), Some(b)) if a != b)
    }
}

/// Where the elements that two paths match can be, seen from each other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Meeting {
    /// Some element matches both.
    pub same: bool,
    /// An element of the first can lie around one of the second.
    pub around: bool,
}

/// Walks down from the document along both paths at once. A state is how many
/// steps of each are done, and a move takes one more element, or none for `**`.
pub(crate) fn meet(a: &[Step], b: &[Step]) -> Meeting {
    let mut meeting = Meeting::default();
    let mut seen = vec![false; (a.len() + 1) * (b.len() + 1)];
    let mut states = vec![(0, 0)];
    while let Some((i, j)) = states.pop() {
        if std::mem::replace(&mut seen[i * (b.len() + 1) + j], true) {
            continue;
        }
        let (step_a, step_b) = (a.get(i), b.get(j));
        let deep_a = step_a == Some(&Step::AnyDepth);
        let deep_b = step_b == Some(&Step::AnyDepth);
        if deep_a {
            states.push((i + 1, j));
        }
        if deep_b {
            states.push((i, j + 1));
        }
        match (step_a, step_b) {
            (None, None) => meeting.same = true,
            // All of `a` is done, and `b` goes on below it.
            (None, Some(_)) => meeting.around = true,
            (Some(_), None) => {}
            // If both are `**`, the next element changes nothing.
            (Some(_), Some(_)) if deep_a && deep_b => {}
            (Some(_), Some(_)) if deep_a => states.push((i, j + 1)),
            (Some(_), Some(_)) if deep_b => states.push((i + 1, j)),
            (Some(step_a), Some(step_b)) => {
                if !differ(step_a, step_b) {
                    states.push((i + 1, j + 1));
                }
            }
        }
    }
    meeting
}

/// As a path from the top of the document, for messages about a value.
impl fmt::Display for super::Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for step in &self.steps {
            match step {
                Step::AnyDepth => f.write_str("/**")?,
                Step::Element { name, condition } => {
                    let name = name.as_ref().map_or("*", |name| &name.local);
                    write!(f, "/{name}")?;
                    if let Some(Condition { attribute, value }) = condition {
                        write!(f, "[@{}='{value}']", attribute.local)?;
                    }
                }
            }
        }
        match &self.attribute {
            Some(attribute) => write!(f, "/@{}", attribute.local),
            None => Ok(()),
        }
    }
}

impl fmt::Display for PathProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("it is empty; write '.' for the row element itself"),
            Self::DoubleSlash { instead } => {
                write!(f, "'//' is not supported; write '{instead}' for any depth")
            }
            Self::SlashAtEnd { instead } => {
                write!(f, "it ends in a slash; write '{instead}'")
            }
            Self::Dot { instead } => {
                write!(f, "'.' can only stand alone; write '{instead}'")
            }
            Self::UpInTheMiddle => f.write_str("'..' is only possible at the start"),
            Self::UpFromDocument => f.write_str(
                "'..' counts from the row upwards, so it cannot follow the '/' at the start",
            ),
            Self::AttributeNotLast => {
                f.write_str("an attribute has nothing inside it, so it must be the last step")
            }
            Self::AnyDepthLast => f.write_str(
                "it ends in '**', which would be every element below; name the element to read",
            ),
            Self::NotAName { name } if name.is_empty() => f.write_str("a name is missing"),
            Self::NotAName { name } => write!(f, "'{name}' is not a name XML allows"),
            Self::UnknownPrefix { prefix } => write!(
                f,
                "the prefix '{prefix}' is not listed under 'namespaces' in 'options'; add it \
                 there, or leave the prefix out to match any namespace"
            ),
            Self::BadCondition => f.write_str("a condition must have the form [@name='value']"),
            Self::SeveralConditions => f.write_str("an element can have only one condition"),
            Self::NotAbsolute => f.write_str("it must start with '/'"),
            Self::NotAnElement => f.write_str("it must name an element, not an attribute"),
            Self::WholeDocument => {
                f.write_str("it is the whole document, which cannot be used here")
            }
            Self::AboveDocument => f.write_str("it leads above the top of the document"),
            Self::DocumentHasNoAttributes => {
                f.write_str("the document itself has no attributes; name an element first")
            }
            Self::DocumentHasNoText => {
                f.write_str("the document itself has no text; name an element")
            }
            Self::OutThroughAnyDepth => f.write_str(
                "it leaves the row through '**', so it could mean several elements; use \
                 'parent' and join instead",
            ),
            Self::TextAroundRow => f.write_str(
                "the element can lie around the row, and then its text is not complete when the \
                 row is written; only its attributes can be read",
            ),
            Self::MayLeadBack { row } => write!(
                f,
                "it goes around the row, but could also lead into the row at '{row}'; name the \
                 elements in it more exactly"
            ),
            Self::PartsUnclearly { row } => write!(
                f,
                "it leaves the row path '{row}' at a step that could still be the same element; \
                 use different names there, or different values for the same attribute"
            ),
            Self::ForOtherRows { row, other } => write!(
                f,
                "what it finds for a row at '{row}' would also be given to the rows near it at \
                 '{other}', which look elsewhere; use one table for each kind of row"
            ),
            Self::AnyDepthNotHere => {
                f.write_str("'**' could mean several elements, so it cannot be used here")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn name(local: &str) -> Name {
        Name {
            namespace: None,
            local: local.to_string(),
        }
    }

    fn el(local: &str) -> Step {
        Step::Element {
            name: Some(name(local)),
            condition: None,
        }
    }

    fn any() -> Step {
        Step::Element {
            name: None,
            condition: None,
        }
    }

    fn with(step: Step, attribute: &str, value: &str) -> Step {
        let Step::Element { name: step, .. } = step else {
            panic!("only an element takes a condition")
        };
        Step::Element {
            name: step,
            condition: Some(Condition {
                attribute: name(attribute),
                value: value.to_string(),
            }),
        }
    }

    fn parse(text: &str) -> Result<Path, PathProblem> {
        let prefixes = vec![("m".to_string(), Arc::from("http://m"))];
        let names = Names {
            literal: false,
            prefixes,
        };
        Path::parse(text, &names)
    }

    #[rstest]
    #[case("/", Start::Document, vec![], None)]
    #[case(".", Start::Row(0), vec![], None)]
    #[case("name", Start::Row(0), vec![el("name")], None)]
    #[case("a/b", Start::Row(0), vec![el("a"), el("b")], None)]
    #[case("@id", Start::Row(0), vec![], Some("id"))]
    #[case("a/@id", Start::Row(0), vec![el("a")], Some("id"))]
    #[case("../@unit", Start::Row(1), vec![], Some("unit"))]
    #[case("../../h/date", Start::Row(2), vec![el("h"), el("date")], None)]
    #[case("..", Start::Row(1), vec![], None)]
    #[case("/report/@date", Start::Document, vec![el("report")], Some("date"))]
    #[case("/a/*/c", Start::Document, vec![el("a"), any(), el("c")], None)]
    #[case("/fs/**/f", Start::Document, vec![el("fs"), Step::AnyDepth, el("f")], None)]
    #[case("**/**/f", Start::Row(0), vec![Step::AnyDepth, el("f")], None)]
    #[case("a/**/@id", Start::Row(0), vec![el("a"), Step::AnyDepth], Some("id"))]
    #[case("p[@name='t']", Start::Row(0), vec![with(el("p"), "name", "t")], None)]
    #[case("p[@name=\"it's\"]/v", Start::Row(0), vec![with(el("p"), "name", "it's"), el("v")], None)]
    #[case("*[ @k = '' ]", Start::Row(0), vec![with(any(), "k", "")], None)]
    #[case("p[@u='a/b]']/@v", Start::Row(0), vec![with(el("p"), "u", "a/b]")], Some("v"))]
    #[case("größe/x-1.b_c", Start::Row(0), vec![el("größe"), el("x-1.b_c")], None)]
    fn a_path_is_read(
        #[case] text: &str,
        #[case] start: Start,
        #[case] steps: Vec<Step>,
        #[case] attribute: Option<&str>,
    ) {
        let expected = Path {
            start,
            steps,
            attribute: attribute.map(name),
        };
        assert_eq!(parse(text), Ok(expected));
    }

    #[rstest]
    #[case("", "it is empty")]
    #[case("//item", "write '/**/item'")]
    #[case("a//b//c", "write 'a/**/b/**/c'")]
    #[case("/a/", "write '/a'")]
    #[case("a/", "write 'a'")]
    #[case("./a", "write 'a'")]
    #[case("/a/./b", "write '/a/b'")]
    #[case("/.", "write '/'")]
    #[case("./.", "write '.'")]
    #[case("a/../b", "'..' is only possible at the start")]
    #[case("/../b", "cannot follow the '/'")]
    #[case("@id/a", "must be the last step")]
    #[case("@id/..", "must be the last step")]
    #[case("a/**", "every element below")]
    #[case("**", "every element below")]
    #[case("a b", "'a b' is not a name")]
    #[case("text()", "'text()' is not a name")]
    #[case("1a", "'1a' is not a name")]
    #[case("a/@", "a name is missing")]
    #[case("@*", "'*' is not a name")]
    #[case("a***", "'a***' is not a name")]
    #[case("m:n:o", "'m:n:o' is not a name")]
    #[case(":a", "':a' is not a name")]
    #[case("x:a", "the prefix 'x' is not listed")]
    #[case("p[1]", "[@name='value']")]
    #[case("p[name='t']", "[@name='value']")]
    #[case("p[@name=t]", "[@name='value']")]
    #[case("p[@name='t'", "[@name='value']")]
    #[case("p[@name='t]", "[@name='value']")]
    #[case("p[@name='t'x]", "[@name='value']")]
    #[case("p[@name='t']x", "[@name='value']")]
    #[case("p[]", "[@name='value']")]
    #[case("p[@a='1'][@b='2']", "only one condition")]
    #[case("[@a='1']", "a name is missing")]
    fn a_bad_path_is_explained(#[case] text: &str, #[case] expected: &str) {
        let problem = parse(text).unwrap_err().to_string();
        assert!(problem.contains(expected), "{text}: {problem}");
    }

    #[test]
    fn a_prefix_stands_for_its_namespace_unless_names_are_literal() {
        let first = |path: Path| match path.steps.into_iter().next() {
            Some(Step::Element { name, .. }) => name.unwrap(),
            _ => panic!("expected an element"),
        };
        let value = first(parse("m:value").unwrap());
        assert_eq!(value.namespace.as_deref(), Some("http://m"));
        assert_eq!(value.local, "value");
        let lang = parse("@xml:lang").unwrap().attribute.unwrap();
        assert_eq!(lang.namespace.as_deref(), Some(XML_NAMESPACE));

        let literal = Names {
            literal: true,
            prefixes: vec![],
        };
        let value = first(Path::parse("x:value", &literal).unwrap());
        assert_eq!(value, name("x:value"));
    }

    #[rstest]
    #[case("a", "b", true)]
    #[case("a", "a", false)]
    #[case("a", "*", false)]
    #[case("m:a", "a", false)]
    #[case("m:a", "xml:a", true)]
    #[case("p[@t='x']", "p[@t='y']", true)]
    #[case("p[@t='x']", "p[@t='x']", false)]
    #[case("p[@t='x']", "p[@u='y']", false)]
    #[case("p[@t='x']", "p", false)]
    #[case("*[@t='x']", "p[@t='y']", true)]
    fn steps_differ_only_if_no_element_matches_both(
        #[case] a: &str,
        #[case] b: &str,
        #[case] expected: bool,
    ) {
        let step = |text| parse(text).unwrap().steps.remove(0);
        assert_eq!(differ(&step(a), &step(b)), expected);
        assert_eq!(differ(&step(b), &step(a)), expected);
        assert!(!differ(&Step::AnyDepth, &step(a)));
    }

    #[rstest]
    #[case("/", "/a", "around")]
    #[case("/a", "/a/b", "around")]
    #[case("/a", "/a", "same")]
    #[case("/a/b", "/a", "never")]
    #[case("/a/x", "/a/b/c", "never")]
    #[case("/a/*", "/a/b/c", "around")]
    #[case("/a/*", "/a/b", "same")]
    #[case("/fs/**/f", "/fs/**/f", "both")]
    #[case("/fs/**/f", "/fs/f", "same")]
    #[case("/fs/**/f", "/fs/f/f", "both")]
    #[case("/fs/**/f", "/fs/a/b/c", "never")]
    #[case("/fs/**/f", "/fs/title", "never")]
    #[case("/fs/title", "/fs/**/f", "around")]
    #[case("/x/a", "/fs/**/f", "never")]
    #[case("/**/a/b", "/**/c/d", "around")]
    #[case("/a/p[@t='x']", "/a/p[@t='y']/v", "never")]
    fn paths_meet(#[case] a: &str, #[case] b: &str, #[case] expected: &str) {
        let steps = |text| parse(text).unwrap().into_elements().unwrap();
        let found = match meet(&steps(a), &steps(b)) {
            Meeting {
                same: true,
                around: true,
            } => "both",
            Meeting { same: true, .. } => "same",
            Meeting { around: true, .. } => "around",
            _ => "never",
        };
        assert_eq!(found, expected);
    }

    /// Against the definition, on all small documents: chains of elements.
    #[test]
    fn meeting_agrees_with_matching_every_chain_of_elements() {
        fn matches(steps: &[Step], chain: &[&str]) -> bool {
            match (steps.split_first(), chain.split_first()) {
                (None, None) => true,
                (Some((Step::AnyDepth, rest)), _) => {
                    matches(rest, chain) || (!chain.is_empty() && matches(steps, &chain[1..]))
                }
                (Some((step, rest)), Some((name, below))) => {
                    !differ(step, &el(name)) && matches(rest, below)
                }
                _ => false,
            }
        }
        let mut chains: Vec<Vec<&str>> = vec![vec![]];
        for start in 0..364 {
            // Three names, up to six deep. "c" is in no path, so it stands for
            // all other names.
            for name in ["a", "b", "c"] {
                chains.push([&chains[start][..], &[name]].concat());
            }
        }
        let alphabet = [el("a"), el("b"), any(), Step::AnyDepth];
        let mut paths: Vec<Vec<Step>> = vec![vec![]];
        for start in 0..21 {
            for step in &alphabet {
                paths.push([&paths[start][..], std::slice::from_ref(step)].concat());
            }
        }
        for a in &paths {
            for b in &paths {
                let of_b = chains.iter().filter(|chain| matches(b, chain));
                let mut expected = Meeting::default();
                for chain in of_b {
                    expected.same |= matches(a, chain);
                    expected.around |= (0..chain.len()).any(|end| matches(a, &chain[..end]));
                }
                assert_eq!(meet(a, b), expected, "{a:?} and {b:?}");
            }
        }
    }
}
