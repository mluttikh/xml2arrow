//! Version 2 configs, from the outside: loading them, and their documentation.
//!
//! The rules of the format are tested in the crate, next to the code for them.

use std::io::Write;

use arrow::util::display::array_value_to_string;
use rstest::rstest;
use xml2arrow::errors::ConfigIssue;
use xml2arrow::{BatchOptions, Config, Error, Parser, SessionOptions};

const DOCUMENTATION: &str = include_str!("../docs/config-v2.md");
const README: &str = include_str!("../README.md");

/// The code blocks in one language.
fn blocks(text: &'static str, language: &str) -> Vec<&'static str> {
    let start = format!("```{language}\n");
    let blocks = text.split(start.as_str()).skip(1);
    blocks
        .map(|rest| rest.split("```").next().unwrap())
        .collect()
}

fn error_of(yaml: &str) -> Error {
    match Parser::from_yaml_str(yaml) {
        Ok(_) => panic!("this should not load:\n{yaml}"),
        Err(error) => error,
    }
}

// --- The documentation ---

#[test]
fn every_config_in_the_documentation_loads() {
    let configs = blocks(DOCUMENTATION, "yaml");
    assert!(configs.len() >= 3);
    let mut in_readme = blocks(README, "yaml");
    in_readme.retain(|yaml| yaml.starts_with("version: 2-preview"));
    assert_eq!(in_readme.len(), 1);
    for yaml in configs.into_iter().chain(in_readme) {
        if let Err(error) = Parser::from_yaml_str(yaml) {
            panic!("{error}\n{yaml}");
        }
    }
}

#[test]
fn the_first_example_gives_the_tables_shown() {
    let parser = Parser::from_yaml_str(blocks(DOCUMENTATION, "yaml")[0]).unwrap();
    let tables = parser
        .parse_slice(blocks(DOCUMENTATION, "xml")[0].as_bytes())
        .unwrap();
    for (name, batch) in &tables {
        let shown = DOCUMENTATION.split(&format!("\n`{name}`\n\n")).nth(1);
        let shown = shown.unwrap_or_else(|| panic!("no table for {name}"));
        let shown: Vec<Vec<&str>> = shown
            .lines()
            .take_while(|line| line.starts_with('|'))
            .filter(|line| !line.starts_with("|--"))
            .map(cells)
            .collect();
        let schema = batch.schema();
        let names = schema.fields().iter().map(|field| field.name().clone());
        let mut found: Vec<Vec<String>> = vec![names.collect()];
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|column| match column.is_null(row) {
                    true => "null".to_string(),
                    false => array_value_to_string(column, row).unwrap(),
                });
            found.push(values.collect());
        }
        assert_eq!(found, shown, "{name}");
    }
    assert_eq!(tables.len(), 2);
}

/// The cells of a line of a table.
fn cells(line: &str) -> Vec<&str> {
    line.trim_matches('|').split('|').map(str::trim).collect()
}

// --- Loading ---

const VERSION_1: &str = "
tables:
  - name: items
    xml_path: /data
    levels: []
    fields: [{name: v, xml_path: /data/item/v, data_type: Int32}]
";
const VERSION_2: &str = "
version: 2-preview
tables:
  items:
    rows: /data/item
    columns:
      v: {path: v, type: int32}
";
const XML: &[u8] = b"<data><item><v>1</v></item><item><v>2</v></item></data>";

#[rstest]
#[case::no_version(VERSION_1.to_string())]
#[case::version_1(format!("version: 1{VERSION_1}"))]
#[case::version_2(VERSION_2.to_string())]
#[case::version_2_quoted(VERSION_2.replace("2-preview", "'2-preview'"))]
#[case::version_2_with_a_byte_order_mark(format!("\u{feff}{}", VERSION_2.trim_start()))]
#[case::version_2_with_windows_line_ends(VERSION_2.replace('\n', "\r\n"))]
fn both_versions_load_and_parse_in_every_way(#[case] yaml: String) {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(yaml.as_bytes()).unwrap();
    for parser in [
        Parser::from_yaml_str(&yaml).unwrap(),
        Parser::from_yaml_file(file.path()).unwrap(),
    ] {
        let expected = parser.parse_slice(XML).unwrap();
        assert_eq!(expected["items"].num_rows(), 2);
        assert_eq!(parser.schema("items"), Some(expected["items"].schema()));
        assert_eq!(parser.parse(XML).unwrap(), expected);

        let options = BatchOptions::default;
        let batches = parser.parse_batches(XML, options());
        let batches: Vec<_> = batches.map(|batch| batch.unwrap().batch).collect();
        assert_eq!(batches, [expected["items"].clone()]);
        let reader = parser.parse_single_table(XML, options()).unwrap();
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        assert_eq!(batches, [expected["items"].clone()]);

        let mut session = parser.session(SessionOptions::default()).unwrap();
        session.parse_slice(XML).unwrap();
        session.parse_slice(XML).unwrap();
        assert_eq!(session.finish().unwrap()["items"].num_rows(), 4);
        assert!(parser.warnings().is_empty());
    }
}

#[test]
fn all_problems_are_reported_at_once() {
    let yaml = VERSION_2.replace("rows", "row").replace("int32", "int23");
    let error = error_of(&yaml);
    let Error::ConfigProblems { problems } = &error else {
        panic!("{error:?}");
    };
    let problems: Vec<String> = problems.iter().map(ToString::to_string).collect();
    assert!(problems.len() >= 2, "{problems:#?}");
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("did you mean 'rows'?"))
    );
    let text = error.to_string();
    assert!(text.starts_with(&format!("The config has {} problems:\n- ", problems.len())));
    for problem in problems {
        assert!(text.contains(&format!("\n- {problem}")), "{text}");
    }
}

/// One problem reads as a sentence, also if it only shows when the paths are
/// combined.
#[rstest]
#[case("rows: /data/item", "rows: data/item", "Path 'data/item' in 'rows'")]
#[case("2-preview", "2", "Version 2 of the config format is still a preview")]
#[case("2-preview", "3", "Unknown config version '3'")]
#[case("2-preview", "2.0", "Unknown config version '2.0'")]
#[case(
    "/data/item",
    "/data/**/a/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*/*",
    "The paths"
)]
fn one_problem_is_one_sentence(#[case] from: &str, #[case] to: &str, #[case] starts: &str) {
    let error = error_of(&VERSION_2.replace(from, to));
    assert!(matches!(&error, Error::ConfigProblems { problems } if problems.len() == 1));
    assert!(error.to_string().starts_with(starts), "{error}");
}

#[test]
fn files_that_cannot_be_read_keep_their_errors() {
    assert!(matches!(error_of("tables: [oops"), Error::Yaml(_)));
    assert!(matches!(error_of(""), Error::Yaml(_)));
    assert!(matches!(
        error_of("version: 2-preview\ntables: [a]"),
        Error::Yaml(_)
    ));
    assert!(matches!(
        error_of("version: '1'\ntables: []"),
        Error::Yaml(_)
    ));
    let twice = VERSION_1.replace("levels: []", "levels: []\n    name: items");
    assert_eq!(
        error_of(&twice).to_string(),
        Config::from_yaml_str(&twice).unwrap_err().to_string()
    );
    let missing = Parser::from_yaml_file("no/such/file.yaml").err();
    assert!(matches!(missing, Some(Error::Io(_))));
}

/// The user's own data can be anything, and only has a place at the top.
#[rstest]
#[case("metadata:")]
#[case("metadata: some text")]
#[case("metadata: {owner: me, rows: [1, {deep: ~}], 12: !unit nm}")]
#[case("metadata: {a: 1, a: 2}")]
fn metadata_is_not_looked_at(#[case] metadata: &str) {
    let yaml = format!("{VERSION_2}{metadata}\n");
    let parser = Parser::from_yaml_str(&yaml).unwrap();
    let expected = Parser::from_yaml_str(VERSION_2).unwrap();
    let xml = b"<data><item><v>1</v></item></data>";
    assert_eq!(
        parser.parse_slice(xml).unwrap(),
        expected.parse_slice(xml).unwrap()
    );

    let twice = error_of(&format!("{yaml}{metadata}\n")).to_string();
    assert!(twice.contains("'metadata' is written twice"), "{twice}");
}

/// A `Config` is version 1. It says where to go with another file.
#[rstest]
#[case("2-preview")]
#[case("'2-preview'")]
#[case("2")]
fn a_config_refuses_version_2_and_names_the_way(#[case] version: &str) {
    let error = Config::from_yaml_str(&VERSION_2.replace("2-preview", version)).unwrap_err();
    assert!(matches!(
        error,
        Error::InvalidConfig {
            reason: ConfigIssue::UnsupportedConfigVersion { version: 2 }
        }
    ));
    assert!(
        error.to_string().contains("Parser::from_yaml_file"),
        "{error}"
    );
}

// --- Parse errors ---

/// These errors name the option of version 1, because their texts are not to change.
/// The reference says what it is called in version 2.
#[rstest]
#[case(
    "",
    "<data><item>",
    "parser_options.allow_truncated_input",
    "| `truncated` |"
)]
#[case(
    "max_value_bytes: 1",
    "<data><item><v>123</v></item></data>",
    "parser_options.max_value_bytes",
    "| `max_value_bytes` |"
)]
#[case(
    "unmatched: error, stop_after: [/data/x]",
    "<data><x/></data>",
    "parser_options.stop_at_paths",
    "| `stop_after` |"
)]
fn the_reference_translates_options_in_errors(
    #[case] options: &str,
    #[case] xml: &str,
    #[case] name: &str,
    #[case] entry: &str,
) {
    let yaml = format!("{VERSION_2}options: {{{options}}}\n");
    let parser = Parser::from_yaml_str(&yaml).unwrap();
    let error = parser.parse_slice(xml.as_bytes()).unwrap_err().to_string();
    assert!(error.contains(name), "{error}");
    let reference = include_str!("../docs/config-v2.md");
    assert!(reference.contains("The text of some errors names"));
    assert!(reference.contains(entry));
}
