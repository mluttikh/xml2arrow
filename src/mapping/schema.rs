//! Holds the JSON Schema for editors, `schema/config-v2-preview.json`, to what
//! the loader does. Two things have to be true:
//!
//! - Whatever loads, fits the schema. Otherwise an editor marks a good config as
//!   wrong. One exception: numbers and booleans in quotes load, but editors ask
//!   to leave the quotes out.
//! - A key or word the loader does not know, does not fit. Most other problems
//!   are beyond a schema.
//!
//! The helpers that load configs in other tests call [`assert_agrees`], so every
//! config in them is looked at. The checker below knows only the keywords this
//! schema uses, and refuses others.

use std::sync::LazyLock;

use yaml_serde::Value;

use super::problem::{Kind, Problem};
use super::{Mapping, Refused};
use crate::config::without_byte_order_mark;

static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    // JSON is YAML too.
    yaml_serde::from_str(include_str!("../../schema/config-v2-preview.json")).unwrap()
});

/// Fails if the schema and the loader judge a file differently.
pub(crate) fn assert_agrees(yaml: &str) {
    let problems = match Mapping::from_yaml(yaml) {
        Ok(_) => Vec::new(),
        Err(Refused::Problems(problems)) => problems,
        Err(Refused::Unreadable(_)) => return,
    };
    // An editor takes a key that is there twice for an error by itself.
    let Ok(file) = yaml_serde::from_slice(without_byte_order_mark(yaml.as_bytes())) else {
        return;
    };
    let result = fits(&file, &SCHEMA);
    match &problems[..] {
        [] => assert_eq!(result, Ok(()), "this loads, but does not fit:\n{yaml}"),
        _ if problems.iter().any(is_for_schema) => {
            assert!(result.is_err(), "this fits: {problems:?}\n{yaml}");
        }
        _ => {}
    }
}

/// Whether the schema has to find it as well.
fn is_for_schema(problem: &Problem) -> bool {
    match &problem.kind {
        Kind::Version { .. }
        | Kind::UnknownKey { .. }
        | Kind::EmptyName { .. }
        | Kind::MissingKey { .. }
        | Kind::NoValue { .. }
        | Kind::NoTables
        | Kind::UnknownType { .. }
        | Kind::Sources { .. }
        | Kind::DefaultIsNull => true,
        // Except that a row for the whole document has no element.
        Kind::NotOneOf { value, .. } => value != "element",
        _ => false,
    }
}

/// Whether a value fits a part of the schema. The error says where not.
fn fits(value: &Value, schema: &Value) -> Result<(), String> {
    let count = |of: &Value| {
        let of = of.as_sequence().unwrap().iter();
        of.filter(|schema| fits(value, schema).is_ok()).count()
    };
    let words = |of: &Value| -> Vec<String> {
        let of = of.as_sequence().unwrap().iter();
        of.map(|word| word.as_str().unwrap().to_string()).collect()
    };
    let map = value.as_mapping();
    let has = |key: &str| map.is_some_and(|map| map.contains_key(key));
    for (keyword, rule) in schema.as_mapping().expect("a schema is a map") {
        let keyword = keyword.as_str().unwrap();
        let size = || rule.as_u64().unwrap() as usize;
        let is_fine = match keyword {
            "$schema" | "$id" | "title" | "description" | "definitions" => true,
            "$ref" => {
                let name = rule.as_str().unwrap().strip_prefix("#/definitions/");
                fits(value, &SCHEMA["definitions"][name.unwrap()])?;
                true
            }
            "type" => match rule.as_str() {
                Some(name) => is_type(value, name),
                None => words(rule).iter().any(|name| is_type(value, name)),
            },
            "const" => value == rule,
            "enum" => rule.as_sequence().unwrap().contains(value),
            "anyOf" => count(rule) > 0,
            "oneOf" => map.is_none() || count(rule) == 1,
            "minimum" => value
                .as_f64()
                .is_none_or(|number| number >= rule.as_f64().unwrap()),
            "minLength" => value
                .as_str()
                .is_none_or(|text| text.chars().count() >= size()),
            "pattern" => {
                assert_eq!(rule.as_str(), Some("^/"), "the only pattern known here");
                value.as_str().is_none_or(|text| text.starts_with('/'))
            }
            "minItems" => value.as_sequence().is_none_or(|list| list.len() >= size()),
            "items" => {
                for item in value.as_sequence().into_iter().flatten() {
                    fits(item, rule)?;
                }
                true
            }
            "minProperties" => map.is_none_or(|map| map.len() >= size()),
            "required" => map.is_none() || words(rule).iter().all(|key| has(key)),
            "dependencies" => rule.as_mapping().unwrap().iter().all(|(key, needs)| {
                !has(key.as_str().unwrap()) || words(needs).iter().all(|key| has(key))
            }),
            "propertyNames" => {
                for key in map.into_iter().flat_map(|map| map.keys()) {
                    fits(&Value::String(name_of(key)), rule)?;
                }
                true
            }
            "properties" => {
                for (key, rule) in rule.as_mapping().unwrap() {
                    if let Some(value) = map.and_then(|map| map.get(key)) {
                        fits(value, rule).map_err(|error| format!("{key:?}: {error}"))?;
                    }
                }
                true
            }
            "additionalProperties" => {
                let known = schema.get("properties").and_then(Value::as_mapping);
                for (key, value) in map.into_iter().flatten() {
                    if known.is_some_and(|known| known.contains_key(key)) {
                        continue;
                    }
                    if rule == &Value::Bool(false) {
                        return Err(format!("unknown key {key:?}"));
                    }
                    fits(value, rule).map_err(|error| format!("{key:?}: {error}"))?;
                }
                true
            }
            _ => panic!("the checker does not know '{keyword}'"),
        };
        if !is_fine {
            return Err(format!("{keyword} {rule:?} is not true of {value:?}"));
        }
    }
    Ok(())
}

/// Keys in JSON are texts, so `12: x` has the key "12" there.
fn name_of(key: &Value) -> String {
    let text = yaml_serde::to_string(key).unwrap();
    key.as_str().map_or(text.trim().to_string(), str::to_string)
}

fn is_type(value: &Value, name: &str) -> bool {
    match name {
        "object" => value.is_mapping(),
        "array" => value.is_sequence(),
        "string" => value.is_string(),
        "boolean" => value.is_bool(),
        "number" => value.is_number(),
        "integer" => value.is_u64() || value.is_i64(),
        "null" => value.is_null(),
        _ => panic!("the checker does not know type '{name}'"),
    }
}

mod tests {
    use super::super::check::type_names;
    use super::super::yaml;
    use super::*;

    fn at<'s>(path: &[&str]) -> &'s Value {
        path.iter().fold(&*SCHEMA, |value, key| &value[*key])
    }

    #[test]
    fn it_has_exactly_the_keys_of_the_loader() {
        let definitions = |name| at(&["definitions", name]);
        for (schema, keys) in [
            (&*SCHEMA, yaml::RawFile::KEYS),
            (definitions("table"), yaml::RawTable::KEYS),
            (definitions("block"), yaml::RawBlock::KEYS),
            (definitions("defaults"), yaml::RawDefaults::KEYS),
            (definitions("options"), yaml::RawOptions::KEYS),
        ] {
            let properties = schema["properties"].as_mapping().unwrap();
            let mut found: Vec<&str> = properties.keys().map(|key| key.as_str().unwrap()).collect();
            let mut keys = keys.to_vec();
            found.sort_unstable();
            keys.sort_unstable();
            assert_eq!(found, keys);
        }
    }

    #[test]
    fn it_has_exactly_the_types_of_the_loader() {
        let found = at(&["definitions", "block", "properties", "type", "enum"]);
        let found = found.as_sequence().unwrap().iter();
        let mut found: Vec<&str> = found.map(|name| name.as_str().unwrap()).collect();
        let mut names = type_names();
        found.sort_unstable();
        names.sort_unstable();
        assert_eq!(found, names);
    }

    /// Every word loads, and the loader knows no others.
    #[test]
    fn it_has_exactly_the_words_of_the_loader() {
        let mut count = 0;
        for (path, key) in [
            (&["definitions", "whitespace"][..], "whitespace"),
            (&["definitions", "text"], "text"),
            (&["definitions", "on_repeat"], "on_repeat"),
            (&["definitions", "on_invalid"], "on_invalid"),
            (&["definitions", "block", "properties", "info"], "info"),
            (&["definitions", "options", "properties", "names"], "names"),
            (
                &["definitions", "options", "properties", "unmatched"],
                "unmatched",
            ),
            (
                &["definitions", "options", "properties", "truncated"],
                "truncated",
            ),
        ] {
            let file = |word: &str| {
                let (options, column) = match key {
                    "info" => (String::new(), format!("info: {word}")),
                    "names" | "unmatched" | "truncated" => {
                        (format!("{key}: {word}"), "path: b".to_string())
                    }
                    _ => {
                        let column = "path: b, type: int8, nullable: true, null_values: [x]";
                        (String::new(), format!("{column}, {key}: {word}"))
                    }
                };
                format!(
                    "{{version: 2-preview, options: {{{options}}}, \
                     tables: {{t: {{rows: /r/a, columns: {{c: {{{column}}}}}}}}}}}"
                )
            };
            let words = at(path)["enum"].as_sequence().unwrap().iter();
            let mut words: Vec<&str> = words.map(|word| word.as_str().unwrap()).collect();
            for word in &words {
                let yaml = file(word);
                if let Err(refused) = Mapping::from_yaml(&yaml) {
                    panic!("{refused:?}\n{yaml}");
                }
                assert_agrees(&yaml);
                count += 1;
            }
            // The message lists them all.
            let Err(Refused::Problems(problems)) = Mapping::from_yaml(file("wrong")) else {
                panic!("'{key}: wrong' should be a problem");
            };
            let [
                Problem {
                    kind: Kind::NotOneOf { expected, .. },
                    ..
                },
            ] = &problems[..]
            else {
                panic!("{problems:?}");
            };
            let expected = expected.replace(" or ", ", ");
            let mut expected: Vec<&str> = expected.split(", ").collect();
            words.sort_unstable();
            expected.sort_unstable();
            assert_eq!(words, expected, "{key}");
        }
        assert_eq!(count, 21);
    }

    #[test]
    fn the_documentation_and_the_readme_fit() {
        let mut count = 0;
        for text in [
            include_str!("../../docs/config-v2.md"),
            include_str!("../../README.md"),
        ] {
            for block in text.split("```yaml\n").skip(1) {
                let yaml = block.split("```").next().unwrap();
                if yaml.contains("version: 2-preview") {
                    assert!(Mapping::from_yaml(yaml).is_ok(), "{yaml}");
                    assert_agrees(yaml);
                    count += 1;
                }
            }
        }
        assert!(count >= 4);
    }

    #[test]
    fn common_mistakes_do_not_fit() {
        let file = |table: &str| format!("{{version: 2-preview, tables: {{t: {{{table}}}}}}}");
        for yaml in [
            file("rows: a, columns: {}"),
            file("rows: [], columns: {}"),
            file("rows: /a, columns: {c: {path: b, nullable: 1}}"),
            file("rows: /a, columns: {c: {path: b, key: t}}"),
            file("rows: /a, columns: {c: {key: t, type: int8}}"),
            file("rows: /a, columns: {c: {path: b, in: /a}}"),
            file("rows: /a, columns: {c: [b]}"),
            "{tables: [{name: t, xml_path: /a, levels: [], fields: []}]}".to_string(),
        ] {
            let value = yaml_serde::from_str(&yaml).unwrap();
            assert!(fits(&value, &SCHEMA).is_err(), "{yaml}");
        }
    }
}
