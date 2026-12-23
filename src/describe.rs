//! What is in a document: which elements and attributes, how often, and what
//! kind of values they hold.
//!
//! For someone about to write a config, and for [`check`](crate::check), which
//! looks for the paths of a config in it. It only reports what this document has.
//! It never becomes a config by itself: whether a value that is always there may
//! be missing in the next document, no document can tell.

use std::fmt;
use std::sync::Arc;

use quick_xml::encoding::Decoder;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::PrefixDeclaration;
use quick_xml::{Reader, XmlVersion, escape};

use crate::columns;
use crate::config::DType;
use crate::errors::{Error, Result};
use crate::mapping::{Scalar, Unit};

/// Elements and attributes with different paths that are kept apart. Documents
/// that need more have data in their element names, and nobody reads the result.
const MAX_ENTRIES: usize = 10_000;

/// The length at which an example is cut off, in characters.
const EXAMPLE_LENGTH: usize = 40;

/// The namespace of `xml:lang` and `xml:id`, whose prefix is never declared.
const XML_NAMESPACE: &str = "http://www.w3.org/XML/1998/namespace";

#[derive(Debug)]
pub(crate) struct Description {
    /// The first is the document itself. An element comes after the one around
    /// it, in the order in which they first occur.
    pub entries: Vec<Entry>,
    /// Every prefix with every namespace it was declared for.
    pub namespaces: Vec<(String, Arc<str>)>,
    /// False if there was more than fits.
    pub is_complete: bool,
}

/// All elements with one path, or all attributes.
#[derive(Debug)]
pub(crate) struct Entry {
    /// As the document writes it, so with its prefix.
    pub name: String,
    pub namespace: Option<Arc<str>>,
    pub is_attribute: bool,
    /// The element it is in or on, as an index into `entries`.
    pub parent: usize,
    pub children: Vec<usize>,
    pub count: usize,
    /// How many of its parents have at least one.
    pub parents: usize,
    /// The most that one parent has.
    pub most: usize,
    /// How many the parent that was read last has.
    current: usize,
    /// Which one that was, counted from 1.
    current_parent: usize,
    pub values: Values,
}

/// The values of an entry, without whitespace around them.
#[derive(Debug, Default)]
pub(crate) struct Values {
    /// How many are not empty.
    pub count: usize,
    /// The first of these.
    pub example: String,
    /// The types that all of them fit, best first. A string always does.
    types: Option<Vec<Scalar>>,
}

/// Fails if the document is broken.
pub(crate) fn describe(xml: &[u8]) -> Result<Description> {
    let (description, end) = describe_until_error(xml);
    end.map(|()| description)
}

/// Also returns what was read before the document broke off.
pub(crate) fn describe_until_error(xml: &[u8]) -> (Description, Result<()>) {
    let mut describer = Describer {
        description: Description {
            entries: vec![Entry::new(String::new(), None, false, 0)],
            namespaces: Vec::new(),
            is_complete: true,
        },
        open: vec![Some(0)],
        texts: vec![String::new()],
        declared: Vec::new(),
    };
    describer.description.entries[0].count = 1;
    let end = describer.read(xml);
    (describer.description, end)
}

struct Describer {
    description: Description,
    /// The entries of the open elements. `None` is one that did not fit.
    open: Vec<Option<usize>>,
    /// The text of each open element so far. Longer than `open` if the document
    /// has been deeper, so that the buffers are used again.
    texts: Vec<String>,
    /// The namespaces that hold now: at which depth they were declared, the
    /// prefix, and the namespace.
    declared: Vec<(usize, String, Arc<str>)>,
}

impl Describer {
    fn read(&mut self, xml: &[u8]) -> Result<()> {
        let mut reader = Reader::from_reader(xml);
        let decoder = reader.decoder();
        loop {
            match reader.read_event().map_err(Error::from_reader)? {
                Event::Start(start) => self.start(&start, decoder)?,
                Event::Empty(start) => {
                    self.start(&start, decoder)?;
                    self.end();
                }
                Event::End(_) => self.end(),
                Event::Text(text) => {
                    self.text(
                        &decoder
                            .decode(&text)
                            .map_err(|e| Error::from_reader(e.into()))?,
                    );
                }
                Event::CData(text) => {
                    self.text(
                        &decoder
                            .decode(&text)
                            .map_err(|e| Error::from_reader(e.into()))?,
                    );
                }
                Event::GeneralRef(reference) => {
                    let character = reference.resolve_char_ref().map_err(Error::from_reader)?;
                    let name = String::from_utf8_lossy(&reference).into_owned();
                    match (character, escape::resolve_predefined_entity(&name)) {
                        (Some(character), _) => self.text(character.encode_utf8(&mut [0; 4])),
                        (None, Some(text)) => self.text(text),
                        // Not known here. Whether that matters is up to a config.
                        (None, None) => self.text(&format!("&{name};")),
                    }
                }
                Event::Eof => break,
                _ => {}
            }
        }
        match self.open.len() - 1 {
            0 => Ok(()),
            open_elements => Err(Error::TruncatedInput { open_elements }),
        }
    }

    fn start(&mut self, start: &BytesStart<'_>, decoder: Decoder) -> Result<()> {
        let depth = self.open.len();
        let mut attributes = Vec::new();
        for attribute in start.attributes() {
            let attribute = attribute.map_err(Error::from_attribute)?;
            let value = attribute.decoded_and_normalized_value(XmlVersion::Implicit1_0, decoder);
            // With an unknown entity the value is still worth showing.
            let value = value.map_or_else(
                |_| String::from_utf8_lossy(&attribute.value).into_owned(),
                std::borrow::Cow::into_owned,
            );
            let prefix = match attribute.key.as_namespace_binding() {
                None => {
                    attributes.push((text_of(attribute.key.into_inner()), value));
                    continue;
                }
                Some(PrefixDeclaration::Default) => String::new(),
                Some(PrefixDeclaration::Named(prefix)) => text_of(prefix),
            };
            let uri: Arc<str> = Arc::from(value);
            let namespaces = &mut self.description.namespaces;
            let is_known = namespaces
                .iter()
                .any(|known| known.0 == prefix && known.1 == uri);
            if !is_known && !uri.is_empty() && namespaces.len() < MAX_ENTRIES {
                namespaces.push((prefix.clone(), Arc::clone(&uri)));
            }
            self.declared.push((depth, prefix, uri));
        }

        let name = text_of(start.name().into_inner());
        let entry = self.open[depth - 1].and_then(|parent| {
            let namespace = self.namespace(&name, true);
            self.entry(parent, name, namespace, false)
        });
        self.open.push(entry);
        match self.texts.get_mut(depth) {
            Some(text) => text.clear(),
            None => self.texts.push(String::new()),
        }
        let Some(entry) = entry else {
            return Ok(());
        };
        for (name, value) in attributes {
            let namespace = self.namespace(&name, false);
            if let Some(attribute) = self.entry(entry, name, namespace, true) {
                self.description.entries[attribute].values.add(&value);
            }
        }
        Ok(())
    }

    fn text(&mut self, text: &str) {
        let open = self.open.len() - 1;
        self.texts[open].push_str(text);
    }

    fn end(&mut self) {
        let depth = self.open.len() - 1;
        if let Some(Some(entry)) = self.open.pop() {
            self.description.entries[entry]
                .values
                .add(&self.texts[depth]);
        }
        self.declared.retain(|(declared, _, _)| *declared < depth);
    }

    /// The namespace of an element, or of an attribute, which `xmlns` is not for.
    fn namespace(&self, name: &str, is_element: bool) -> Option<Arc<str>> {
        let prefix = match name.split_once(':') {
            Some(("xml", _)) => return Some(Arc::from(XML_NAMESPACE)),
            Some((prefix, _)) => prefix,
            None if is_element => "",
            None => return None,
        };
        let mut declared = self.declared.iter().rev();
        let (_, _, uri) = declared.find(|(_, known, _)| known == prefix)?;
        (!uri.is_empty()).then(|| Arc::clone(uri))
    }

    /// Counts one more, and returns its entry if there is room for it.
    fn entry(
        &mut self,
        parent: usize,
        name: String,
        namespace: Option<Arc<str>>,
        is_attribute: bool,
    ) -> Option<usize> {
        let entries = &mut self.description.entries;
        let is_same = |entry: &Entry| {
            entry.is_attribute == is_attribute && entry.name == name && entry.namespace == namespace
        };
        let mut children = entries[parent].children.iter().copied();
        let index = match children.find(|&child| is_same(&entries[child])) {
            Some(index) => index,
            None if entries.len() == MAX_ENTRIES => {
                self.description.is_complete = false;
                return None;
            }
            None => {
                entries.push(Entry::new(name, namespace, is_attribute, parent));
                let index = entries.len() - 1;
                entries[parent].children.push(index);
                index
            }
        };
        let parent = entries[parent].count;
        let entry = &mut entries[index];
        if entry.current_parent != parent {
            entry.current_parent = parent;
            entry.current = 0;
            entry.parents += 1;
        }
        entry.count += 1;
        entry.current += 1;
        entry.most = entry.most.max(entry.current);
        Some(index)
    }
}

fn text_of(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

impl Entry {
    fn new(name: String, namespace: Option<Arc<str>>, is_attribute: bool, parent: usize) -> Self {
        Self {
            name,
            namespace,
            is_attribute,
            parent,
            children: Vec::new(),
            count: 0,
            parents: 0,
            most: 0,
            current: 0,
            current_parent: 0,
            values: Values::default(),
        }
    }

    /// The name without its prefix.
    pub fn local(&self) -> &str {
        self.name
            .split_once(':')
            .map_or(&self.name, |(_, local)| local)
    }
}

impl Values {
    fn add(&mut self, value: &str) {
        let value = value.trim_ascii();
        if value.is_empty() {
            return;
        }
        self.count += 1;
        if self.count == 1 {
            self.example = value.chars().take(EXAMPLE_LENGTH).collect();
            if self.example.len() < value.len() {
                self.example.push('…');
            }
        }
        let types = self.types.get_or_insert_with(candidates);
        types.retain(|scalar| fits(*scalar, value));
    }

    /// The type for a column that reads these. `None` if there are no values.
    pub fn best_type(&self) -> Option<Scalar> {
        let types = self.types.as_ref()?;
        Some(types.first().copied().unwrap_or(Scalar::Plain(DType::Utf8)))
    }
}

/// All but the string, which is for when none of these is left.
fn candidates() -> Vec<Scalar> {
    let units = [
        Unit::Second,
        Unit::Millisecond,
        Unit::Microsecond,
        Unit::Nanosecond,
    ];
    let mut types = vec![
        Scalar::Plain(DType::Int64),
        Scalar::Plain(DType::UInt64),
        Scalar::Plain(DType::Float64),
        Scalar::Plain(DType::Boolean),
        Scalar::Date,
    ];
    types.extend(units.map(Scalar::Timestamp));
    types.extend(units.map(Scalar::Datetime));
    types
}

/// Stricter than reading such a column: that a text *can* be read as a type does
/// not mean that it was meant as one.
fn fits(scalar: Scalar, value: &str) -> bool {
    let digits = value.trim_start_matches(['+', '-']);
    let is_code = {
        // `007` and `+31` are not the numbers 7 and 31.
        let mut rest = digits.chars();
        value.starts_with('+')
            || rest.next() == Some('0') && rest.next().is_some_and(|c| c.is_ascii_digit())
    };
    let looks_right = match scalar {
        Scalar::Plain(DType::Boolean) => {
            value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false")
        }
        Scalar::Plain(DType::Float64) => {
            // Digits only are too large for an integer here, and an identifier.
            let is_number = value.contains('.') || digits.len() < 16;
            !is_code && is_number && digits.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        }
        Scalar::Plain(_) => !is_code,
        _ => true,
    };
    looks_right && columns::converts(scalar, value)
}

// --- As text ---

impl fmt::Display for Description {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (prefix, uri) in &self.namespaces {
            match prefix.is_empty() {
                true => writeln!(f, "namespace {uri:?}, without prefix")?,
                false => writeln!(f, "namespace {uri:?}, prefix {prefix}")?,
            }
        }
        // Not recursive, because nothing limits how deep a document is.
        let mut open: Vec<(usize, usize)> = vec![(0, 0)];
        while let Some((index, depth)) = open.pop() {
            let entry = &self.entries[index];
            if index > 0 {
                write!(f, "{:1$}", "", 2 * (depth - 1))?;
                self.write_entry(f, entry)?;
            }
            // Attributes first, as in the document. The last one in comes out first.
            for is_attribute in [false, true] {
                let children = entry.children.iter().rev();
                open.extend(
                    children
                        .filter(|child| self.entries[**child].is_attribute == is_attribute)
                        .map(|child| (*child, depth + 1)),
                );
            }
        }
        match self.is_complete {
            true => Ok(()),
            false => writeln!(
                f,
                "There are more than {MAX_ENTRIES} different paths; the rest is left out"
            ),
        }
    }
}

impl Description {
    fn write_entry(&self, f: &mut fmt::Formatter<'_>, entry: &Entry) -> fmt::Result {
        let at = if entry.is_attribute { "@" } else { "" };
        write!(f, "{at}{}: {}", entry.name, entry.count)?;
        let parent = &self.entries[entry.parent];
        if entry.most > 1 {
            write!(f, ", up to {} in one {}", entry.most, parent.label())?;
        }
        if entry.parents < parent.count {
            let missing = parent.count - entry.parents;
            write!(
                f,
                ", not in {missing} of {} {}",
                parent.count,
                parent.label()
            )?;
        }
        if let Some(best) = entry.values.best_type() {
            write!(f, ", {best} such as {:?}", entry.values.example)?;
            let empty = entry.count - entry.values.count;
            // An element with elements in it is expected to have no text.
            if empty > 0 {
                write!(f, ", {empty} empty")?;
            }
        }
        writeln!(f)
    }
}

impl Entry {
    fn label(&self) -> &str {
        match self.name.as_str() {
            "" => "document",
            name => name,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[test]
    fn a_description_shows_how_often_and_what() {
        let xml = r#"<?xml version="1.0"?>
<report xmlns="http://r" xmlns:m="http://m">
  <station id="S1">
    <name>North &amp; <![CDATA[East]]></name>
    <reading m:time="2026-01-01T08:00:00Z"><value>1</value></reading>
    <reading m:time="2026-01-01T09:00:00.5Z"><value> 2.5 </value></reading>
  </station>
  <station id="007" xmlns:m="http://other"><m:x/><reading><value/></reading></station>
</report>"#;
        let expected = r#"namespace "http://r", without prefix
namespace "http://m", prefix m
namespace "http://other", prefix m
report: 1
  station: 2, up to 2 in one report
    @id: 2, string such as "S1"
    name: 1, not in 1 of 2 station, string such as "North & East"
    reading: 3, up to 2 in one station
      @m:time: 2, not in 1 of 3 reading, timestamp(ms) such as "2026-01-01T08:00:00Z"
      value: 3, float64 such as "1", 1 empty
    m:x: 1, not in 1 of 2 station
"#;
        assert_eq!(describe(xml.as_bytes()).unwrap().to_string(), expected);
    }

    #[rstest]
    #[case(&["1", "-2"], "int64")]
    #[case(&["18446744073709551615"], "uint64")]
    #[case(&["18446744073709551615", "-1"], "string")]
    #[case(&["1", "2.5", "1e3"], "float64")]
    #[case(&["0.5", "0"], "float64")]
    // Codes, which would lose something as a number.
    #[case(&["7", "007"], "string")]
    #[case(&["+31612345678"], "string")]
    #[case(&["12345678901234567890123"], "string")]
    #[case(&["NaN"], "string")]
    #[case(&["true", "False"], "bool")]
    #[case(&["N", "Y"], "string")]
    #[case(&["2026-01-31"], "date")]
    #[case(&["2026-01-31", "2026-02-30"], "string")]
    #[case(&["2026-01-31T00:00:00", "2026-01-31T00:00:00.000001"], "datetime(us)")]
    #[case(&["2026-01-31T00:00:00Z", "2026-01-31T00:00:00"], "string")]
    #[case(&["1", "x", "1"], "string")]
    fn the_type_fits_all_values(#[case] values: &[&str], #[case] expected: &str) {
        let mut found = Values::default();
        assert_eq!(found.best_type(), None);
        for value in values {
            found.add(value);
        }
        assert_eq!(found.best_type().unwrap().to_string(), expected);
    }

    #[test]
    fn a_broken_document_is_an_error_but_leaves_what_was_read() {
        for xml in [
            "<r><a>1</a><b>",
            "<r><a>1</a></q>",
            "<r><a>1</a><b i='1' i='2'/></r>",
        ] {
            assert!(describe(xml.as_bytes()).is_err());
            let (description, _) = describe_until_error(xml.as_bytes());
            assert_eq!(description.entries[2].name, "a");
            assert_eq!(description.entries[2].values.count, 1);
        }
    }

    #[test]
    fn data_in_names_and_great_depth_have_a_limit() {
        let many: String = (0..MAX_ENTRIES).map(|i| format!("<a{i}/>")).collect();
        let description = describe(format!("<r>{many}</r>").as_bytes()).unwrap();
        assert!(!description.is_complete);
        assert!(description.to_string().ends_with("the rest is left out\n"));

        let depth = 70_000;
        let deep = "<a>".repeat(depth) + "x" + &"</a>".repeat(depth);
        let description = describe(deep.as_bytes()).unwrap();
        assert_eq!(description.entries.len(), MAX_ENTRIES);
        assert!(!description.is_complete);
    }
}
