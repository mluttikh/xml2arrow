//! Tries a config on a document, and says which of its paths find nothing.
//!
//! A misspelled path is not an error to the parser: an element that is not there
//! is normal in XML. The table is then empty, or a column is, or the parse stops
//! at the first row with "missing value". None of these says what is wrong. Here
//! the paths are looked up in the document itself, so it can say at which step a
//! path goes wrong, and what is there instead.
//!
//! Whether a file is valid at all is settled before, in `mapping`.

use std::fmt;

use crate::Parser;
use crate::describe::{Description, Entry, describe_until_error};
use crate::errors::Error;
use crate::lower_v2::Refused;
use crate::mapping::{Mapping, Name, Place, Source, Step, closest};

/// What came of it. All is well if there is neither an error nor a finding.
#[derive(Debug)]
pub(crate) struct Report {
    /// The number of rows of each table. Empty if there is an error.
    pub rows: Vec<(String, usize)>,
    pub error: Option<Error>,
    pub findings: Vec<Finding>,
}

/// A path that finds nothing in the document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Finding {
    /// Which key of what, for a message.
    pub place: String,
    /// As written.
    pub path: String,
    pub reason: Reason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reason {
    /// The path leads to `inside`, but not further.
    NotThere {
        /// The name that is not there. An attribute has its `@`.
        name: String,
        /// Where it should be, as a path.
        inside: String,
        hint: Option<Hint>,
    },
    /// By its names the path leads somewhere. So a condition does not hold, or it
    /// is not in a row, or it comes after the end of the parse.
    NeverUsed { has_condition: bool, stops: bool },
}

/// What was probably meant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Hint {
    /// Another name in the same place.
    Name(String),
    /// The same name in another namespace, or in none.
    Namespace(Option<String>),
    /// The same name in another place.
    Place(String),
}

pub(crate) fn check(mapping: &Mapping, xml: &[u8]) -> Result<Report, Refused> {
    // Two parses, because the list of columns that found nothing is an error, and
    // hides the number of rows.
    let with_unmatched = |is_error| {
        let mut mapping = mapping.clone();
        mapping.options.unmatched_is_error = is_error;
        Parser::from_mapping(&mapping)
    };
    let (rows, error) = match with_unmatched(false)?.parse_slice(xml) {
        Ok(tables) => {
            let rows = tables.iter();
            let rows = rows.map(|(name, batch)| (name.clone(), batch.num_rows()));
            (rows.collect(), None)
        }
        Err(error) => (Vec::new(), Some(error)),
    };
    let unmatched = match with_unmatched(true)?.parse_slice(xml) {
        Err(Error::UnmatchedFields { fields, .. }) => fields,
        _ => Vec::new(),
    };

    let (description, end) = describe_until_error(xml);
    let mut checker = Checker {
        mapping,
        description: &description,
        findings: Vec::new(),
    };
    // In a part of a document, or a part of a description, a path that finds
    // nothing is no surprise.
    let is_whole = end.is_ok() || mapping.options.accept_truncated && error.is_none();
    if is_whole && description.is_complete {
        for (index, table) in mapping.tables.iter().enumerate() {
            let is_unmatched = |column: &str| {
                let mut fields = unmatched.iter();
                fields.any(|field| field.table == table.name && field.field == column)
            };
            let mut counts = rows.iter();
            let count = counts.find(|(name, _)| *name == table.name);
            let is_empty = count.is_some_and(|(_, count)| *count == 0);
            checker.table(index, is_empty, is_unmatched);
        }
        for steps in &mapping.options.stop_after {
            let place = Place {
                steps: steps.clone(),
                attribute: None,
                shared: None,
                row: None,
            };
            if let Err(lost) = checker.look_up(&place) {
                let (path, reason) = (place.to_string(), checker.not_there(&place, &lost));
                checker.report("'stop_after'".to_string(), path, reason);
            }
        }
    }
    Ok(Report {
        rows,
        error,
        findings: checker.findings,
    })
}

struct Checker<'a> {
    mapping: &'a Mapping,
    description: &'a Description,
    findings: Vec<Finding>,
}

/// How far a path leads.
struct Lost {
    /// The number of steps that were found.
    steps: usize,
    /// Where these lead.
    entries: Vec<usize>,
}

impl Checker<'_> {
    fn table(&mut self, index: usize, is_empty: bool, is_unmatched: impl Fn(&str) -> bool) {
        let table = &self.mapping.tables[index];
        let mut has_kind = Vec::with_capacity(table.rows.len());
        for rows in &table.rows {
            let place = Place {
                steps: rows.steps.clone(),
                attribute: None,
                shared: None,
                row: None,
            };
            let reason = match self.look_up(&place) {
                Err(lost) => Some(self.not_there(&place, &lost)),
                Ok(()) if is_empty => Some(self.never_used(&place)),
                Ok(()) => None,
            };
            has_kind.push(reason.is_none());
            if let Some(reason) = reason {
                let of = format!("'rows' of table '{}'", table.name);
                self.report(of, rows.path.clone(), reason);
            }
        }
        // Without rows there is nothing to say about the columns.
        if !has_kind.contains(&true) {
            return;
        }

        for column in &table.columns {
            let Source::Read(read) = &column.source else {
                continue;
            };
            // One path of several is enough: that is what a list is for.
            let mut found = None;
            let mut farthest: Option<(usize, &Place, Lost)> = None;
            for (index, (_, places)) in read.paths.iter().enumerate() {
                let places = places.iter().map(|&place| &read.places[place]);
                for place in places.filter(|place| place.row.is_none_or(|row| has_kind[row])) {
                    match self.look_up(place) {
                        Ok(()) => found = found.or(Some((index, place))),
                        Err(lost) => {
                            let steps = farthest.as_ref().map(|(_, _, best)| best.steps);
                            if steps.is_none_or(|steps| lost.steps > steps) {
                                farthest = Some((index, place, lost));
                            }
                        }
                    }
                }
            }
            let (path, reason) = match (found, farthest) {
                (Some((path, place)), _) if is_unmatched(&column.name) => {
                    (path, self.never_used(place))
                }
                (None, Some((path, place, lost))) => (path, self.not_there(place, &lost)),
                _ => continue,
            };
            let of = format!(
                "'path' of column '{}' in table '{}'",
                column.name, table.name
            );
            self.report(of, read.paths[path].0.clone(), reason);
        }
    }

    fn report(&mut self, place: String, path: String, reason: Reason) {
        self.findings.push(Finding {
            place,
            path,
            reason,
        });
    }

    // --- Looking up ---

    /// Follows the names of a path, but not its conditions: a description does
    /// not keep all values.
    fn look_up(&self, place: &Place) -> Result<(), Lost> {
        let mut entries = vec![0];
        for (index, step) in place.steps.iter().enumerate() {
            let next = match step {
                Step::AnyDepth => self.below(entries.clone()),
                Step::Element { name, .. } => {
                    self.children(&entries, false, |entry| self.has_name(entry, name.as_ref()))
                }
            };
            if next.is_empty() {
                let steps = index;
                return Err(Lost { steps, entries });
            }
            entries = next;
        }
        if let Some(name) = &place.attribute
            && self
                .children(&entries, true, |entry| self.has_name(entry, Some(name)))
                .is_empty()
        {
            let steps = place.steps.len();
            return Err(Lost { steps, entries });
        }
        Ok(())
    }

    /// The entries and all elements in them, at any depth.
    fn below(&self, mut entries: Vec<usize>) -> Vec<usize> {
        let mut index = 0;
        while index < entries.len() {
            entries.extend(self.children(&entries[index..=index], false, |_| true));
            index += 1;
        }
        entries.sort_unstable();
        entries.dedup();
        entries
    }

    fn children(
        &self,
        of: &[usize],
        attributes: bool,
        matches: impl Fn(&Entry) -> bool,
    ) -> Vec<usize> {
        let entries = &self.description.entries;
        let children = of.iter().flat_map(|&entry| &entries[entry].children);
        children
            .copied()
            .filter(|&child| entries[child].is_attribute == attributes && matches(&entries[child]))
            .collect()
    }

    fn has_name(&self, entry: &Entry, name: Option<&Name>) -> bool {
        name.is_none_or(|name| {
            let is_in = name.namespace.is_none() || name.namespace == entry.namespace;
            self.name_of(entry) == name.local && is_in
        })
    }

    /// The name that is compared with those in the config.
    fn name_of<'e>(&self, entry: &'e Entry) -> &'e str {
        match self.mapping.options.names.literal {
            true => &entry.name,
            false => entry.local(),
        }
    }

    // --- Reasons ---

    fn never_used(&self, place: &Place) -> Reason {
        let has_condition = |step: &Step| {
            matches!(
                step,
                Step::Element {
                    condition: Some(_),
                    ..
                }
            )
        };
        Reason::NeverUsed {
            has_condition: place.steps.iter().any(has_condition),
            stops: !self.mapping.options.stop_after.is_empty(),
        }
    }

    fn not_there(&self, place: &Place, lost: &Lost) -> Reason {
        let (name, is_attribute) = match place.steps.get(lost.steps) {
            Some(Step::Element { name, .. }) => (name.as_ref(), false),
            _ => (place.attribute.as_ref(), true),
        };
        let at = |is_attribute| if is_attribute { "@" } else { "" };
        let local = name.map_or("*", |name| name.local.as_str());
        Reason::NotThere {
            name: format!("{}{local}", at(is_attribute)),
            inside: match &lost.entries[..] {
                [0, ..] => "/".to_string(),
                [entry, ..] => self.path_of(*entry),
                [] => unreachable!("a path starts at the document"),
            },
            hint: name.and_then(|name| self.hint(name, is_attribute, &lost.entries)),
        }
    }

    /// From the surest hint to the wildest guess.
    fn hint(&self, name: &Name, is_attribute: bool, inside: &[usize]) -> Option<Hint> {
        let entries = &self.description.entries;
        let same_name = |entry: &Entry| self.name_of(entry) == name.local;
        if let Some(&other) = self.children(inside, is_attribute, same_name).first() {
            let namespace = entries[other].namespace.as_ref();
            return Some(Hint::Namespace(namespace.map(ToString::to_string)));
        }
        let written = |entry: &Entry| match entry.is_attribute {
            true => format!("@{}", self.name_of(entry)),
            false => self.name_of(entry).to_string(),
        };
        // `id` for `@id`, or the other way around.
        if let Some(&other) = self.children(inside, !is_attribute, same_name).first() {
            return Some(Hint::Name(written(&entries[other])));
        }
        let around = self.children(inside, is_attribute, |_| true);
        let names = around.iter().map(|&entry| self.name_of(&entries[entry]));
        if let Some(meant) = closest(&name.local, names) {
            let at = if is_attribute { "@" } else { "" };
            return Some(Hint::Name(format!("{at}{meant}")));
        }
        let elsewhere = (1..entries.len()).find(|&entry| same_name(&entries[entry]));
        elsewhere.map(|entry| Hint::Place(self.path_of(entry)))
    }

    /// From the top of the document, as a config would write it.
    fn path_of(&self, entry: usize) -> String {
        let mut names = Vec::new();
        let mut index = entry;
        while index != 0 {
            let entry = &self.description.entries[index];
            let at = if entry.is_attribute { "/@" } else { "/" };
            names.push(format!("{at}{}", self.name_of(entry)));
            index = entry.parent;
        }
        names.reverse();
        names.concat()
    }
}

// --- As text ---

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(error) = &self.error {
            writeln!(f, "The document cannot be read: {error}")?;
        }
        for (table, rows) in &self.rows {
            writeln!(f, "Table '{table}' has {rows} row(s)")?;
        }
        for finding in &self.findings {
            writeln!(f, "{finding}")?;
        }
        Ok(())
    }
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            place,
            path,
            reason,
        } = self;
        write!(f, "Path '{path}' in {place} finds nothing: {reason}")
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotThere { name, inside, hint } => {
                write!(f, "there is no '{name}' in '{inside}'")?;
                match hint {
                    None => Ok(()),
                    Some(Hint::Name(meant)) => write!(f, "; did you mean '{meant}'?"),
                    Some(Hint::Namespace(None)) => {
                        f.write_str(" in this namespace; there is one without a namespace")
                    }
                    Some(Hint::Namespace(Some(uri))) => {
                        write!(f, " in this namespace; there is one in '{uri}'")
                    }
                    Some(Hint::Place(path)) => write!(f, "; there is one at '{path}'"),
                }
            }
            Self::NeverUsed {
                has_condition,
                stops,
            } => f.write_str(match (has_condition, stops) {
                (true, _) => "there are elements with these names, but none of them fits; look at the condition first",
                (false, true) => "it is there, but not in a row before the parse stops",
                (false, false) => "it is there, but never in a row of this table",
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    const XML: &str = r#"<report xmlns:m="http://m">
  <station id="S1" kind="a"><name>North</name>
    <readings unit="hPa"><reading><value>1</value></reading><reading><m:value>2</m:value></reading></readings>
  </station>
  <footer><end/></footer>
</report>"#;

    fn report(rows: &str, column: &str, options: &str) -> Report {
        let yaml = format!(
            "version: 2-preview\noptions: {{{options}}}\n\
             tables: {{t: {{rows: {rows}, columns: {{v: {column}}}}}}}"
        );
        let mapping = Mapping::from_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        check(&mapping, XML.as_bytes()).unwrap()
    }

    #[rstest]
    // Fine.
    #[case("/report/station", "name", "", "")]
    #[case("/report/**/reading", "{path: '**/value', nullable: true}", "", "")]
    #[case("/report/station", "{path: [title, name]}", "", "")]
    #[case(
        "[/report/station, /report/footer]",
        "{path: name, default: x}",
        "",
        ""
    )]
    // The first step that is wrong, and what is there.
    #[case(
        "/report/statoin",
        "nme",
        "",
        "Path '/report/statoin' in 'rows' of table 't' finds nothing: there is no 'statoin' in \
         '/report'; did you mean 'station'?"
    )]
    #[case(
        "/raport/station",
        "name",
        "",
        "Path '/raport/station' in 'rows' of table 't' finds nothing: there is no 'raport' in '/'; \
         did you mean 'report'?"
    )]
    #[case(
        "/report/station",
        "Name",
        "",
        "Path 'Name' in 'path' of column 'v' in table 't' finds nothing: there is no 'Name' in \
         '/report/station'; did you mean 'name'?"
    )]
    #[case(
        "/report/station",
        "id",
        "",
        "there is no 'id' in '/report/station'; did you mean '@id'?"
    )]
    #[case(
        "/report/station",
        "'@name'",
        "",
        "there is no '@name' in '/report/station'; did you mean 'name'?"
    )]
    #[case("/report/station", "'@kynd'", "", "did you mean '@kind'?")]
    #[case(
        "/report/station",
        "value",
        "",
        "there is no 'value' in '/report/station'; there is one at \
         '/report/station/readings/reading/value'"
    )]
    #[case(
        "/report/station",
        "{path: [a/b, readings/raeding/x]}",
        "",
        "'readings/raeding/x' in 'path' of"
    )]
    #[case(
        "/report/station",
        "zebra",
        "",
        "there is no 'zebra' in '/report/station'"
    )]
    #[case(
        "/report/**/reeding",
        "x",
        "",
        "there is no 'reeding' in '/report'; did you mean 'reading'?"
    )]
    #[case(
        "/report/station/readings/reading",
        "../@unt",
        "",
        "did you mean '@unit'?"
    )]
    #[case(
        "/report/station/name",
        "{path: '*', text: own}",
        "",
        "there is no '*' in"
    )]
    // Namespaces.
    #[case(
        "/report/station",
        "'k:name'",
        "namespaces: {k: 'http://m'}",
        "there is no 'name' in '/report/station' in this namespace; there is one without a namespace"
    )]
    #[case(
        "/report/station/readings/reading",
        "{path: 'k:value', nullable: true}",
        "namespaces: {k: 'http://k'}",
        "in this namespace; there is one without a namespace"
    )]
    #[case(
        "/report/station/readings/reading",
        "{path: 'm:valeu', nullable: true}",
        "names: literal",
        "there is no 'm:valeu' in '/report/station/readings/reading'; did you mean 'm:value'?"
    )]
    // There, but of no use.
    #[case(
        "\"/report/station[@kind='b']\"",
        "name",
        "",
        "there are elements with these names, but none of them fits; look at the condition first"
    )]
    #[case(
        "/report/station",
        "{path: \"readings[@unit='K']/reading/value\", nullable: true}",
        "",
        "there are elements with these names, but none of them fits; look at the condition first"
    )]
    #[case(
        "/report/footer",
        "{path: end}",
        "stop_after: [/report/station]",
        "it is there, but not in a row before the parse stops"
    )]
    #[case(
        "/report/station",
        "name",
        "stop_after: [/report/sttion]",
        "Path '/report/sttion' in 'stop_after' finds nothing: there is no 'sttion' in '/report'"
    )]
    fn paths_that_find_nothing_are_reported(
        #[case] rows: &str,
        #[case] column: &str,
        #[case] options: &str,
        #[case] expected: &str,
    ) {
        let findings = report(rows, column, options).findings;
        let findings: Vec<String> = findings.iter().map(ToString::to_string).collect();
        match expected {
            "" => assert_eq!(findings, [""; 0]),
            _ => {
                assert_eq!(findings.len(), 1, "{findings:#?}");
                assert!(findings[0].contains(expected), "{}", findings[0]);
            }
        }
    }

    #[test]
    fn a_report_reads_as_text() {
        let text = report(
            "/report/station/readings/reading",
            "{path: value, nullable: true}",
            "",
        );
        assert_eq!(text.to_string(), "Table 't' has 2 row(s)\n");
        // The parser only knows that something is missing.
        let text = report("/report/station", "nmae", "").to_string();
        let mut lines = text.lines();
        let first = lines.next().unwrap();
        assert!(
            first.starts_with("The document cannot be read: Missing value"),
            "{first}"
        );
        assert!(lines.next().unwrap().ends_with("did you mean 'name'?"));
        assert_eq!(lines.next(), None);
    }

    #[test]
    fn a_broken_document_says_nothing_about_the_paths() {
        let yaml = |options| {
            format!(
                "version: 2-preview\noptions: {{{options}}}\n\
                 tables: {{t: {{rows: /r/a, columns: {{v: {{path: x, nullable: true}}}}}}}}"
            )
        };
        let check = |options, xml: &str| {
            let mapping = Mapping::from_yaml(&yaml(options)).unwrap();
            check(&mapping, xml.as_bytes()).unwrap()
        };
        let report = check("", "<r><b/>");
        assert!(report.error.is_some() && report.findings.is_empty());
        let report = check("truncated: accept", "<r><b/>");
        assert!(report.error.is_none());
        assert_eq!(report.findings.len(), 1);
    }
}
