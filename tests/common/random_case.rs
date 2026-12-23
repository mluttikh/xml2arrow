//! Random version 1 configs, each with documents that mostly fit it.
//!
//! `random_corpus.rs` holds them to recorded output, and the tests of
//! `src/migrate.rs` to their own conversion to version 2.
#![allow(dead_code, reason = "not every test uses all of it")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

pub const CASES: u64 = 2000;
pub const DOCUMENTS_PER_CASE: usize = 6;

/// One config and the documents to parse with it.
pub struct Case {
    pub config: String,
    pub documents: Vec<String>,
}

impl Case {
    /// Every case has its own seed, so case 123 stays the same whatever the
    /// cases before it look like.
    pub fn generate(number: u64) -> Self {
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
pub struct Fnv(pub u64);

impl Fnv {
    pub fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    pub fn write(&mut self, text: &str) {
        // The extra byte keeps "ab" + "c" apart from "a" + "bc".
        for byte in text.bytes().chain([0xff]) {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }

    pub fn hash(text: &str) -> u64 {
        let mut hash = Self::new();
        hash.write(text);
        hash.0
    }
}
