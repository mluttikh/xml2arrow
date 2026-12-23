//! The random corpus: generated configs and documents, held to recorded output.
//!
//! `frozen_corpus.rs` freezes the behavior someone thought to write a case for.
//! This suite covers what nobody thought of. It generates mappings (nested
//! scopes, tables that share elements, wrong level counts, every data type and
//! parser option) and documents to match (repeats, gaps, entities, CDATA,
//! prefixes, malformed markup), and checks two things about each document:
//!
//! - **Behavior**: the outcome is the one recorded in `random_corpus.txt`, for
//!   tables and for errors.
//! - **Driver parity**: the buffered, zero-copy and streaming entry points agree.
//!
//! A second test reads the documents of each case in one session, and holds that
//! to the separate parses.
//!
//! The recording is what makes it possible to replace the engine. A new one must
//! reproduce it, and the old one does not have to stay in the tree to compare
//! against.
//!
//! # When a document fails
//!
//! The failure prints the config, the document and the new outcome. Only a hash
//! of the old outcome is stored, so to see that, print the case on a revision
//! that passes:
//!
//! ```text
//! XML2ARROW_RANDOM_CASE=123 cargo test --test random_corpus -- --nocapture
//! ```
//!
//! If the hand-written corpus does not cover what the failure shows, add it
//! there: a named case explains itself, and a random one does not.
//!
//! Re-record only for an intentional change, and say in the commit message what
//! it was:
//!
//! ```text
//! XML2ARROW_FREEZE=1 cargo test --test random_corpus
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::fs;
use std::path::Path;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::UInt32Type;
use indexmap::IndexMap;
use xml2arrow::{Config, Error, Parser, Session, SessionOptions};

#[path = "common/snapshot.rs"]
mod snapshot;
use snapshot::{collect_streamed, snapshot_batch};

/// Set to re-record the outcomes instead of comparing against them.
const FREEZE_ENV: &str = "XML2ARROW_FREEZE";

/// Set to a case number to print that case instead of running the suite.
const CASE_ENV: &str = "XML2ARROW_RANDOM_CASE";

const CASES: u64 = 2000;
const DOCUMENTS_PER_CASE: usize = 6;

/// Enough to see whether failures share a cause, without flooding the log.
const MAX_REPORTED: usize = 3;

#[test]
fn random_corpus_output_is_unchanged() {
    if let Ok(number) = std::env::var(CASE_ENV) {
        print_case(number.parse().expect("a case number"));
        return;
    }

    let mut inputs = Fnv::new();
    let mut lines = Vec::new();
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut disagreements = Vec::new();
    for number in 0..CASES {
        let case = Case::generate(number);
        inputs.write(&case.config);
        let parser = compile(&case.config);
        let mut hashes = Vec::new();
        for (index, xml) in case.documents.iter().enumerate() {
            inputs.write(xml);
            let outcome = run(&parser, xml).unwrap_or_else(|message| {
                disagreements.push(describe(number, index, &case, &message));
                Outcome::new("disagreement", message)
            });
            *seen.entry(outcome.kind).or_default() += 1;
            hashes.push(format!("{:08x}", Fnv::hash(&outcome.text) as u32));
        }
        lines.push(hashes.join(" "));
    }
    assert!(
        disagreements.is_empty(),
        "the entry points disagree on {} document(s):\n\n{}",
        disagreements.len(),
        first_few(&disagreements)
    );
    assert_covers(&seen);

    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/random_corpus.txt");
    let header = format!("inputs {:016x}", inputs.0);
    if std::env::var_os(FREEZE_ENV).is_some() {
        fs::write(&path, format!("{header}\n{}\n", lines.join("\n"))).expect("write recording");
        println!("RE-RECORDED {CASES} random cases: {seen:?}");
        return;
    }

    let recorded = fs::read_to_string(&path).expect("read tests/random_corpus.txt");
    let mut recorded = recorded.lines();
    // Checked first: with different inputs every outcome differs, and that says
    // nothing about the parser.
    assert_eq!(
        recorded.next(),
        Some(header.as_str()),
        "the generator in this file now produces other inputs than the ones recorded. If that \
         is intended, re-record on a revision whose parser is known to be good."
    );
    let recorded: Vec<&str> = recorded.collect();
    assert_eq!(recorded.len(), lines.len(), "number of recorded cases");

    let mut changed = Vec::new();
    for (number, (old, new)) in recorded.iter().zip(&lines).enumerate() {
        for (index, (old, new)) in old.split(' ').zip(new.split(' ')).enumerate() {
            if old != new {
                changed.push((number as u64, index));
            }
        }
    }
    let details: Vec<String> = changed
        .iter()
        .take(MAX_REPORTED)
        .map(|&(number, index)| {
            let case = Case::generate(number);
            let outcome = run(&compile(&case.config), &case.documents[index]);
            let text = outcome.map_or_else(|message| message, |outcome| outcome.text);
            describe(number, index, &case, &format!("outcome now:\n{text}"))
        })
        .collect();
    assert!(
        changed.is_empty(),
        "{} of {} random documents changed outcome:\n\n{}\n\n\
         To see an old outcome, run with {CASE_ENV}=<case> on a revision that passes. \
         Re-record with {FREEZE_ENV}=1 only if the change is intended.",
        changed.len(),
        CASES as usize * DOCUMENTS_PER_CASE,
        first_few(&details)
    );
}

/// A session gives the tables of the documents that parse on their own, one below
/// the other, and for each of the others the error it gives on its own.
#[test]
fn sessions_match_separate_parses() {
    const UNMATCHED: &str = "error_on_unmatched_fields: true";

    let (mut failed, mut added) = (0, 0);
    for number in 0..CASES {
        let mut case = Case::generate(number);
        // The one option that means something else in a session.
        case.config = case.config.replace(UNMATCHED, "trim_text: false");
        let Ok(parser) = compile(&case.config) else {
            continue;
        };
        let options = SessionOptions::default().with_document_column("document");
        let mut numbered = parser.session(options).unwrap();
        let mut plain = parser.session(SessionOptions::default()).unwrap();
        let mut taken: Option<IndexMap<String, RecordBatch>> = None;
        let mut expected: Vec<(u32, IndexMap<String, RecordBatch>)> = Vec::new();

        // Twice, so that rows follow the ones that were undone more often.
        let documents = case.documents.iter().chain(&case.documents);
        for (index, xml) in documents.enumerate() {
            let in_session = |session: &mut Session| {
                let result = if index % 2 == 0 {
                    session.parse_slice(xml.as_bytes())
                } else {
                    session.parse(xml.as_bytes())
                };
                result.map_err(|error| Outcome::of_error(&error).text)
            };
            let outcomes = [in_session(&mut numbered), in_session(&mut plain)];
            let alone = parser.parse_slice(xml.as_bytes());
            let error = alone.as_ref().map(|_| ());
            let error = error.map_err(|error| Outcome::of_error(error).text);
            for outcome in outcomes {
                let place = describe(number, index % DOCUMENTS_PER_CASE, &case, "in a session");
                assert_eq!(outcome, error, "{place}");
            }
            match alone {
                Ok(tables) => expected.push((index as u32, tables)),
                Err(_) => failed += 1,
            }
            // Somewhere in the middle, and after a failure as often as not.
            if index as u64 == number % 12 {
                taken = Some(plain.take().unwrap());
            }
        }
        added += expected.len();

        let numbered = numbered.finish().unwrap();
        let rest = plain.finish().unwrap();
        for (name, batch) in &numbered {
            let context = format!("case {number}, table {name}\n{}", case.config);
            let schema = parser.schema(name).unwrap();
            let alone: Vec<&RecordBatch> = expected.iter().map(|(_, t)| &t[name]).collect();
            let alone = snapshot_batch(name, &concat_batches(&schema, alone).unwrap());

            let documents: Vec<u32> = expected
                .iter()
                .flat_map(|(index, tables)| vec![*index; tables[name].num_rows()])
                .collect();
            let column = batch.column(0).as_primitive::<UInt32Type>();
            assert_eq!(column.values(), documents.as_slice(), "{context}");
            assert_eq!(column.null_count(), 0);

            let mut without = batch.clone();
            without.remove_column(0);
            assert_eq!(snapshot_batch(name, &without), alone, "{context}");

            let parts = [&taken.as_ref().unwrap()[name], &rest[name]];
            let parts = concat_batches(&schema, parts).unwrap();
            assert_eq!(snapshot_batch(name, &parts), alone, "{context}");
        }
    }
    assert!(
        failed > 500 && added > 5000,
        "{failed} failed, {added} added"
    );
}

/// A generator that drifts into producing nothing but errors, or no errors,
/// would still pass every comparison. This keeps the recording worth having.
fn assert_covers(seen: &BTreeMap<String, usize>) {
    let total: usize = seen.values().sum();
    let rows = seen.get("rows").copied().unwrap_or(0);
    assert!(
        rows * 5 > total * 2,
        "too few documents produce rows: {seen:?} of {total}"
    );
    for kind in [
        "empty",
        "InvalidConfig",
        "XmlParsing",
        "XmlParseAttr",
        "ParseError InvalidNumber",
        "ParseError InvalidBoolean",
        "ParseError UnresolvedEntity",
        "ParseError DuplicateValue",
        "MissingRequiredField",
        "UnmatchedFields",
        "ValueTooLarge",
        "TruncatedInput",
    ] {
        assert!(
            seen.contains_key(kind),
            "no document ends in {kind}: {seen:?}"
        );
    }
}

fn first_few(reports: &[String]) -> String {
    reports[..reports.len().min(MAX_REPORTED)].join("\n\n")
}

fn describe(number: u64, index: usize, case: &Case, message: &str) -> String {
    format!(
        "--- case {number}, document {index} ---\n{}\n{}\n\n{message}",
        case.config, case.documents[index]
    )
}

fn print_case(number: u64) {
    let case = Case::generate(number);
    let parser = compile(&case.config);
    for (index, xml) in case.documents.iter().enumerate() {
        let text = run(&parser, xml).map_or_else(|message| message, |outcome| outcome.text);
        println!("{}\n", describe(number, index, &case, &text));
    }
}

// --- Outcomes ---

/// What a parse did: `kind` for counting coverage, `text` for comparing.
struct Outcome {
    kind: String,
    text: String,
}

impl Outcome {
    fn new(kind: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            text: text.into(),
        }
    }

    fn failed(&self) -> bool {
        self.kind != "rows" && self.kind != "empty"
    }

    fn of_error(error: &Error) -> Self {
        let kind = match error {
            Error::ParseError { kind, .. } => {
                let kind = format!("{kind:?}");
                let name = kind.split([' ', '{']).next().unwrap_or_default();
                format!("ParseError {name}")
            }
            other => {
                let debug = format!("{other:?}");
                debug.split([' ', '(', '{']).next().unwrap().to_string()
            }
        };
        // These carry a dependency's own message, which is not this crate's to
        // keep stable: an upgrade may reword it, and another tokenizer would.
        let text = match error {
            Error::XmlParsing(_) | Error::XmlParseAttr(_) | Error::Arrow(_) => kind.clone(),
            other => format!("{kind}: {other}"),
        };
        Self { kind, text }
    }

    fn of_tables(tables: &IndexMap<String, RecordBatch>) -> Self {
        let rows: usize = tables.values().map(RecordBatch::num_rows).sum();
        let text: String = tables
            .iter()
            .map(|(name, batch)| snapshot_batch(name, batch))
            .collect();
        Self::new(if rows > 0 { "rows" } else { "empty" }, text)
    }
}

/// A config that is refused is an outcome too: which mappings load, and what the
/// message says, has to survive a new engine like everything else.
fn compile(config: &str) -> Result<Parser, Outcome> {
    Config::from_yaml_str(config)
        .and_then(|config| Parser::new(&config))
        .map_err(|error| Outcome::of_error(&error))
}

/// Parses through all three entry points. `Err` describes a disagreement between
/// them; an ordinary parse failure is an `Ok` outcome.
fn run(parser: &Result<Parser, Outcome>, xml: &str) -> Result<Outcome, String> {
    let parser = match parser {
        Ok(parser) => parser,
        Err(refused) => return Ok(Outcome::new(refused.kind.clone(), refused.text.clone())),
    };
    let buffered = parser.parse(xml.as_bytes());
    let zero_copy = parser.parse_slice(xml.as_bytes());
    let streamed = collect_streamed(parser, xml.as_bytes()).map(|mut streamed| {
        // A table without rows never appears in a stream. Only a table that is
        // empty when collected may be filled in here.
        let Ok(collected) = &buffered else {
            return streamed;
        };
        let mut complete = IndexMap::new();
        for (name, batch) in collected {
            if let Some(found) = streamed.swap_remove(name) {
                complete.insert(name.clone(), found);
            } else if batch.num_rows() == 0 {
                complete.insert(name.clone(), batch.clone());
            }
        }
        complete.extend(streamed);
        complete
    });

    let [buffered, zero_copy, streamed] = [buffered, zero_copy, streamed].map(|result| {
        result.map_or_else(
            |error| Outcome::of_error(&error),
            |tables| Outcome::of_tables(&tables),
        )
    });
    for (path, other) in [("zero-copy", zero_copy), ("streaming", streamed)] {
        // With more levels than open tables no batch can be built. A stream
        // finds that at its first flush, the collecting paths after the last
        // byte, so an error further on in the document reaches them first.
        let unbuildable = path == "streaming" && other.kind == "Arrow" && buffered.failed();
        if other.text != buffered.text && !unbuildable {
            return Err(format!(
                "buffered:\n{}\n{path}:\n{}",
                buffered.text, other.text
            ));
        }
    }
    Ok(buffered)
}

// --- Generated inputs ---

/// One config and the documents to parse with it.
struct Case {
    config: String,
    documents: Vec<String>,
}

impl Case {
    /// Every case has its own seed, so case 123 stays the same whatever the
    /// cases before it look like.
    fn generate(number: u64) -> Self {
        let mut rng = Rng::new(number);
        let mapping = Mapping::generate(&mut rng);
        let documents = (0..DOCUMENTS_PER_CASE)
            .map(|_| document(&mut rng, &mapping))
            .collect();
        Self {
            config: mapping.yaml,
            documents,
        }
    }
}

/// The generated config, with what the document generator needs to know to
/// produce documents that mostly fit it.
struct Mapping {
    yaml: String,
    scopes: Vec<Vec<&'static str>>,
    /// The data type read at each path. An attribute's path ends in `@name`.
    fields: BTreeMap<Vec<&'static str>, &'static str>,
    names: [&'static str; 3],
}

const INTEGERS: [&str; 8] = [
    "Int8", "UInt8", "Int16", "UInt16", "Int32", "UInt32", "Int64", "UInt64",
];

impl Mapping {
    fn generate(rng: &mut Rng) -> Self {
        let strip_namespaces = !rng.one_in(6);
        // Without stripping, a path has to spell the prefix the document uses.
        let names = ["a", "b", if strip_namespaces { "c" } else { "n:c" }];

        // Few names and many shared prefixes: the interesting rules are about
        // tables that nest, touch or overlap.
        let mut scopes: Vec<Vec<&'static str>> = Vec::new();
        for _ in 0..1 + rng.below(3) {
            let mut scope = match scopes.last() {
                Some(outer) if !rng.one_in(3) => outer.clone(),
                _ => Vec::new(),
            };
            if scope.is_empty() && !rng.one_in(8) {
                scope.push("r");
            }
            if !scope.is_empty() {
                for _ in 0..rng.below(3) {
                    scope.push(rng.pick(&names));
                }
            }
            // Two tables on one element are refused, so mostly avoid them.
            if !scopes.contains(&scope) || rng.one_in(10) {
                scopes.push(scope);
            }
        }

        let mut yaml = options(rng, strip_namespaces, &names);
        let mut fields = BTreeMap::new();
        yaml.push_str("tables:\n");
        for (index, scope) in scopes.iter().enumerate() {
            let open = scopes
                .iter()
                .filter(|other| !other.is_empty() && scope.starts_with(other))
                .count();
            // One level per open table is right, and none is allowed.
            let levels = match rng.below(12) {
                0 => rng.below(open + 2),
                1..=4 => 0,
                _ => open,
            };
            let levels: Vec<String> = (0..levels).map(|level| format!("l{level}")).collect();
            write!(
                yaml,
                "  - name: t{index}\n    xml_path: {}\n    levels: [{}]\n    fields:",
                path(scope),
                levels.join(", ")
            )
            .unwrap();
            let count = if rng.one_in(6) { 0 } else { 1 + rng.below(4) };
            yaml.push_str(if count == 0 { " []\n" } else { "\n" });
            for field in 0..count {
                field_yaml(rng, &mut yaml, field, scope, &names, &mut fields);
            }
        }
        Self {
            yaml,
            scopes,
            fields,
            names,
        }
    }
}

fn options(rng: &mut Rng, strip_namespaces: bool, names: &[&'static str; 3]) -> String {
    let mut yaml = format!("parser_options:\n  strip_namespaces: {strip_namespaces}\n");
    if rng.one_in(4) {
        yaml.push_str("  trim_text: true\n");
    }
    if rng.one_in(8) {
        let stop = path(&["r", rng.pick(names)]);
        writeln!(yaml, "  stop_at_paths: [{stop}]").unwrap();
    }
    for (option, one_in) in [
        ("validate_closing_tags: false", 6),
        ("validate_attributes: false", 6),
        ("error_on_unmatched_fields: true", 12),
        ("allow_truncated_input: true", 6),
        ("max_value_bytes: 6", 12),
    ] {
        if rng.one_in(one_in) {
            writeln!(yaml, "  {option}").unwrap();
        }
    }
    yaml
}

fn field_yaml(
    rng: &mut Rng,
    yaml: &mut String,
    index: usize,
    scope: &[&'static str],
    names: &[&'static str; 3],
    fields: &mut BTreeMap<Vec<&'static str>, &'static str>,
) {
    let mut target = scope.to_vec();
    if target.is_empty() {
        target.push("r");
    }
    let attribute = rng.one_in(3);
    // Zero steps down names the table's own element. That is worth having but
    // not often: it is not a child, so it ends no rows.
    let steps = if rng.one_in(8) { 0 } else { 1 + rng.below(2) };
    for _ in 0..steps {
        target.push(rng.pick(names));
    }
    if attribute {
        target.push(rng.pick(&["@k", "@m"]));
    }

    let mut data_type = match rng.below(10) {
        0..=3 => "Utf8",
        4..=6 => rng.pick(&INTEGERS),
        7 | 8 => rng.pick(&["Float32", "Float64"]),
        _ => "Boolean",
    };
    // Two fields may read one path. As different types, one of them usually
    // fails, so mostly give them the same.
    match fields.get(&target) {
        Some(first) if !rng.one_in(6) => data_type = first,
        _ => {}
    }
    write!(
        yaml,
        "      - {{name: f{index}, xml_path: \"{}\", data_type: {data_type}, nullable: {}",
        path(&target),
        // A required field that is absent ends the parse, so keep that rare.
        data_type == "Utf8" && rng.one_in(2) || !rng.one_in(30)
    )
    .unwrap();
    if data_type.starts_with("Float") && rng.one_in(3) {
        yaml.push_str(", scale: 0.5, offset: -1.25");
    }
    yaml.push_str("}\n");
    fields.insert(target, data_type);
}

fn path(steps: &[&str]) -> String {
    format!("/{}", steps.join("/"))
}

fn document(rng: &mut Rng, mapping: &Mapping) -> String {
    let mut xml = String::new();
    if rng.one_in(20) {
        xml.push('\u{feff}');
    }
    if rng.one_in(3) {
        xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    }
    if rng.one_in(12) {
        xml.push_str("<!DOCTYPE r [<!ENTITY e \"<a>1</a>\">]>\n");
    }
    // The root is always the configured one: another gives an empty result,
    // which needs one test and not a third of them.
    let prefixes = rng.one_in(4);
    element(rng, mapping, &mut vec!["r"], prefixes, &mut xml);
    if rng.one_in(12) {
        damage(rng, &mut xml);
    }
    xml
}

/// Writes one element, choosing children and values that mostly fit the mapping.
fn element(
    rng: &mut Rng,
    mapping: &Mapping,
    at: &mut Vec<&'static str>,
    prefixes: bool,
    xml: &mut String,
) {
    let name = *at.last().unwrap();
    let prefix = if prefixes && !name.contains(':') && rng.one_in(3) {
        "n:"
    } else {
        ""
    };
    write!(xml, "<{prefix}{name}").unwrap();
    for attribute in ["@k", "@m"] {
        at.push(attribute);
        let data_type = mapping.fields.get(at).copied();
        at.pop();
        if rng.one_in(if data_type.is_some() { 1 } else { 12 }) && !rng.one_in(8) {
            let text = match value(rng, data_type.unwrap_or("Utf8")) {
                markup if markup.contains('<') => "1",
                plain => plain,
            };
            write!(xml, " {}=\"{text}\"", &attribute[1..]).unwrap();
        }
    }
    if at.len() > 1 && rng.one_in(14) {
        xml.push_str("/>");
        return;
    }
    xml.push('>');

    match mapping.fields.get(at).copied() {
        Some(data_type) if !rng.one_in(12) => xml.push_str(value(rng, data_type)),
        _ if rng.one_in(25) => xml.push_str("stray &amp; text"),
        _ => {}
    }

    // Each configured child, some number of times, in random order.
    let children: BTreeSet<&'static str> = mapping
        .scopes
        .iter()
        .chain(mapping.fields.keys())
        .filter(|path| path.len() > at.len() && path.starts_with(at))
        .map(|path| path[at.len()])
        .filter(|step| !step.starts_with('@'))
        .collect();
    let mut order = Vec::new();
    for child in children {
        // Below a scope a repeat is another row, and above one it is another
        // container. Elsewhere it is a duplicate value, which ends the parse.
        let repeats = mapping
            .scopes
            .iter()
            .any(|scope| scope == at || scope.starts_with(at) && scope[at.len()] == child);
        let count = match rng.below(60) {
            0 => 2,
            1..=5 => 0,
            _ if repeats => 1 + rng.below(3),
            _ => 1,
        };
        order.extend(std::iter::repeat_n(child, count));
    }
    if at.len() < 6 && rng.one_in(6) {
        order.push(if rng.one_in(2) {
            "unknown"
        } else {
            rng.pick(&mapping.names)
        });
    }
    let indented = rng.one_in(3);
    while !order.is_empty() {
        let child = order.swap_remove(rng.below(order.len()));
        if indented {
            xml.push_str("\n  ");
        }
        if rng.one_in(30) {
            xml.push_str("<!-- <a>9</a> --><?note <b/>?>");
        }
        at.push(child);
        element(rng, mapping, at, prefixes, xml);
        at.pop();
    }
    write!(xml, "</{prefix}{name}>").unwrap();
}

/// Text for a value of `data_type`: usually valid, in one of the forms a value
/// can take in XML, and now and then not.
fn value(rng: &mut Rng, data_type: &str) -> &'static str {
    if rng.one_in(150) {
        return rng.pick(&["", "  ", "wrong", "&undefined;", "99999999999999999999999"]);
    }
    match data_type {
        "Utf8" => rng.pick(&[
            "x",
            " two words ",
            "a &amp; b",
            "&#66;&#x43;",
            "&#32;kept ",
            "<![CDATA[ <raw> & ]]>",
            "a<!-- note -->b",
            "caf\u{e9} \u{1f600}",
            // Apart, so that mishandling one is not hidden by the other.
            "a\ttab",
            "a\nline",
            "",
        ]),
        "Boolean" => rng.pick(&["true", "FALSE", "1", "0", " yes ", "off", "t", "N"]),
        "Float32" | "Float64" => rng.pick(&[
            "1.5",
            "-2",
            " 3.25 ",
            "1e3",
            "0.1",
            "-0",
            "NaN",
            "inf",
            "4<!-- -->2",
            "&#55;",
        ]),
        _ => rng.pick(&[
            "0",
            "7",
            " 12 ",
            "127",
            "+5",
            "<![CDATA[3]]>",
            "4&#50;",
            "007",
        ]),
    }
}

/// Breaks the document the way real ones break: cut short, a wrong end tag, or
/// an attribute written twice.
fn damage(rng: &mut Rng, xml: &mut String) {
    match rng.below(4) {
        0 | 1 => {
            let mut cut = rng.below(xml.len());
            while !xml.is_char_boundary(cut) {
                cut -= 1;
            }
            xml.truncate(cut);
        }
        2 => {
            let ends: Vec<usize> = xml.match_indices("</").map(|(at, _)| at).collect();
            if !ends.is_empty() {
                xml.insert(rng.pick(&ends) + 2, 'q');
            }
        }
        _ => {
            if let Some(at) = xml.find(" k=") {
                xml.insert_str(at, " k=\"1\"");
            }
        }
    }
}

// --- Stable randomness and hashing ---
//
// Both are written out because the recording depends on them: a dependency, or
// std's `DefaultHasher`, may change its numbers in any release.

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

/// 64-bit FNV-1a.
struct Fnv(u64);

impl Fnv {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write(&mut self, text: &str) {
        // The extra byte keeps "ab" + "c" apart from "a" + "bc".
        for byte in text.bytes().chain([0xff]) {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn hash(text: &str) -> u64 {
        let mut hash = Self::new();
        hash.write(text);
        hash.0
    }
}
