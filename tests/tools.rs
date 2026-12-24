//! The tools, from the outside: what they give and when they fail.
//!
//! What they find is tested in the crate, next to the code for it.

use rstest::rstest;
use xml2arrow::errors::ConfigIssue;
use xml2arrow::{Config, Error, Parser, tools};

const XML: &str = "<r><a id='1'><v>x</v></a><a id='2'><v>y</v></a></r>";

fn version_2(column: &str) -> String {
    format!("version: 2-preview\ntables: {{t: {{rows: /r/a, columns: {{c: {column}}}}}}}\n")
}

fn version_1(tables: &str) -> Config {
    Config::from_yaml_str(&format!("tables: [{tables}]")).unwrap()
}

/// The texts of all problems.
fn problems(error: Error) -> Vec<String> {
    let Error::ConfigProblems { problems } = error else {
        panic!("{error:?}");
    };
    problems.iter().map(ToString::to_string).collect()
}

// --- describe ---

#[test]
fn describe_prints_a_document() {
    let expected = "r: 1\n  a: 2, up to 2 in one r\n    @id: 2, int64 such as \"1\"\n    \
                    v: 2, string such as \"x\"";
    for xml in [XML.to_string(), format!("\u{feff}{XML}")] {
        let description = tools::describe(xml.as_bytes()).unwrap();
        assert_eq!(description.to_string(), expected);
        assert!(description.is_complete());
    }
    let names: String = (0..10_001).map(|n| format!("<a{n}/>")).collect();
    let description = tools::describe(format!("<r>{names}</r>").as_bytes()).unwrap();
    assert!(!description.is_complete());
}

#[test]
fn describe_refuses_a_broken_document() {
    let error = tools::describe(b"<r><a>").unwrap_err();
    assert!(matches!(error, Error::TruncatedInput { open_elements: 2 }));
    let error = tools::describe(b"<r></a>").unwrap_err();
    assert!(matches!(error, Error::XmlParsing(_)));
}

// --- check ---

#[test]
fn check_of_a_good_config_is_ok() {
    let checked = tools::check(&version_2("v"), XML.as_bytes()).unwrap();
    assert!(checked.is_ok());
    assert!(checked.error().is_none() && checked.findings().is_empty());
    assert_eq!(checked.rows(), [("t".to_string(), 2)]);
    assert_eq!(checked.to_string(), "Table 't' has 2 row(s)");
}

#[test]
fn check_separates_findings_from_a_failed_parse() {
    let nullable = version_2("{path: w, nullable: true}");
    let checked = tools::check(&nullable, XML.as_bytes()).unwrap();
    assert!(!checked.is_ok());
    assert!(checked.error().is_none());
    assert_eq!(checked.findings().len(), 1);

    // A value that does not fit the type: all paths are fine.
    let checked = tools::check(&version_2("{path: v, type: int8}"), XML.as_bytes()).unwrap();
    assert!(!checked.is_ok());
    assert!(matches!(checked.error(), Some(Error::ParseError { .. })));
    assert!(checked.findings().is_empty() && checked.rows().is_empty());
}

#[test]
fn check_fails_for_a_config_that_cannot_be_used() {
    let check = |yaml: &str| tools::check(yaml, XML.as_bytes()).unwrap_err();
    let found = problems(check(&version_2("{path: v, typ: int8}")));
    assert_eq!(
        found,
        ["Unknown key 'typ' in column 'c' in table 't'; did you mean 'type'?"]
    );

    let found = problems(check("tables: []"));
    assert!(
        found[0].starts_with("This is a version 1 config"),
        "{found:?}"
    );
    // The first thing to know about this one is something else.
    let nameless = "tables: [{name: '', xml_path: /r, levels: [], fields: []}]";
    assert!(matches!(
        check(nameless),
        Error::InvalidConfig {
            reason: ConfigIssue::EmptyTableName
        }
    ));
    assert!(matches!(check("tables: [oops"), Error::Yaml(_)));
}

#[test]
fn the_documentation_shows_what_the_tools_print() {
    const DOCUMENTATION: &str = include_str!("../docs/config-v2.md");
    let xml = b"<report><station id='S1'><name>North</name></station><station id='S2'/></report>";
    let yaml =
        "version: 2-preview\ntables: {stations: {rows: /report/statoin, columns: {n: name}}}";
    for shown in [
        tools::describe(xml).unwrap().to_string(),
        tools::check(yaml, xml).unwrap().to_string(),
    ] {
        assert!(
            DOCUMENTATION.contains(&format!("```text\n{shown}\n```")),
            "{shown}"
        );
    }
}

// --- migrate and diff ---

const FIELD: &str = "{name: c, xml_path: /r/a/v, data_type: Utf8}";

#[test]
fn a_migrated_config_gives_the_same_tables() {
    let old = version_1(&format!(
        "{{name: t, xml_path: /r, levels: [t], fields: [{FIELD}]}}"
    ));
    let migration = tools::migrate(&old).unwrap();
    assert_eq!(migration.notes(), [""; 0]);
    assert!(migration.yaml().ends_with('\n'));
    assert_eq!(migration.to_string() + "\n", migration.yaml());

    let old = Parser::new(&old).unwrap();
    let new = Parser::from_yaml_str(migration.yaml()).unwrap();
    let diff = tools::diff(&old, &new, XML.as_bytes()).unwrap();
    assert!(diff.is_empty(), "{diff}");
    assert_eq!(diff.to_string(), "No differences");
    assert!(
        tools::check(migration.yaml(), XML.as_bytes())
            .unwrap()
            .is_ok()
    );
}

#[test]
fn migrate_notes_what_changes() {
    // The attribute belongs to the element around the rows.
    let old = version_1(&format!(
        "{{name: t, xml_path: /r, levels: [], fields: [{FIELD}, \
         {{name: x, xml_path: /r/@x, data_type: Utf8}}]}}"
    ));
    let migration = tools::migrate(&old).unwrap();
    assert_eq!(migration.notes().len(), 1);
    let new = Parser::from_yaml_str(migration.yaml()).unwrap();
    let xml = b"<r x='1'><a><v>1</v></a><a><v>2</v></a></r>";
    let diff = tools::diff(&Parser::new(&old).unwrap(), &new, xml).unwrap();
    assert_eq!(diff.differences().len(), 1);
    assert_eq!(diff.to_string(), diff.differences()[0]);
}

#[rstest]
#[case::no_tables("", 1)]
#[case::only_a_root_to_count("{name: t, xml_path: /, levels: [], fields: []}", 1)]
#[case::a_path_that_matches_nothing("{name: t, xml_path: /r/@x, levels: [], fields: []}", 2)]
fn migrate_fails_if_nothing_is_left(#[case] tables: &str, #[case] count: usize) {
    let found = problems(tools::migrate(&version_1(tables)).unwrap_err());
    assert_eq!(found.len(), count);
    assert!(found[0].starts_with("Nothing of this config can be converted"));
}

#[test]
fn migrate_validates_first() {
    let table = "{name: t, xml_path: /r, levels: [], fields: []}";
    let mut config = version_1(table);
    config.tables[0].name.clear();
    let error = tools::migrate(&config).unwrap_err();
    assert!(matches!(error, Error::InvalidConfig { .. }));
}

#[test]
fn a_document_that_neither_config_can_read_is_an_error() {
    let parser = |column| Parser::from_yaml_str(&version_2(column)).unwrap();
    let (reads, fails) = (parser("v"), parser("{path: v, type: int8}"));
    let diff = |old, new, xml: &str| tools::diff(old, new, xml.as_bytes());
    assert!(diff(&reads, &reads, XML).unwrap().is_empty());
    assert_eq!(diff(&reads, &fails, XML).unwrap().differences().len(), 1);
    assert_eq!(diff(&fails, &reads, XML).unwrap().differences().len(), 1);
    assert!(matches!(
        diff(&fails, &fails, XML),
        Err(Error::ParseError { .. })
    ));
    assert!(matches!(
        diff(&reads, &reads, "<r>"),
        Err(Error::TruncatedInput { .. })
    ));
}
