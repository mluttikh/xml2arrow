//! `Session`: many documents in one set of tables.
//!
//! `random_corpus.rs` holds sessions to separate parses for thousands of
//! generated documents. The cases here are the ones that need a name.

use std::io::{BufReader, Read};
use std::panic::{AssertUnwindSafe, catch_unwind};

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{Int32Type, UInt32Type};
use indexmap::IndexMap;
use xml2arrow::errors::ConfigIssue;
use xml2arrow::{Error, Parser, Session, SessionOptions, config_from_yaml};

/// Stations with measurements: two linked tables, and a value outside them.
fn stations() -> Parser {
    Parser::new(&config_from_yaml!(
        r#"
tables:
  - name: report
    xml_path: /
    levels: []
    fields: [{name: title, xml_path: /report/title, data_type: Utf8, nullable: true}]
  - name: stations
    xml_path: /report/stations
    levels: [station]
    fields: [{name: id, xml_path: /report/stations/station/@id, data_type: Utf8}]
  - name: measurements
    xml_path: /report/stations/station/measurements
    levels: [station, measurement]
    fields:
      - {name: at, xml_path: /report/stations/station/measurements/measurement/@at, data_type: Utf8}
      - {name: value, xml_path: /report/stations/station/measurements/measurement/value, data_type: Int32}
"#
    ))
    .unwrap()
}

/// Two stations with two measurements each, numbered from `first`.
fn report(first: i32) -> String {
    let station = |id: &str, first: i32| {
        let second = first + 1;
        format!(
            "<station id=\"{id}\"><measurements>\
             <measurement at=\"t{first}\"><value>{first}</value></measurement>\
             <measurement at=\"t{second}\"><value>{second}</value></measurement>\
             </measurements></station>"
        )
    };
    format!(
        "<report><title>R{first}</title><stations>{}{}</stations></report>",
        station("A", first),
        station("B", first + 2)
    )
}

fn numbered(parser: &Parser) -> Session {
    let options = SessionOptions::default().with_document_column("document");
    parser.session(options).unwrap()
}

fn u32s(batch: &RecordBatch, column: &str) -> Vec<u32> {
    let column = batch.column_by_name(column).expect("the column exists");
    column.as_primitive::<UInt32Type>().values().to_vec()
}

fn i32s(batch: &RecordBatch, column: &str) -> Vec<i32> {
    let column = batch.column_by_name(column).expect("the column exists");
    column.as_primitive::<Int32Type>().values().to_vec()
}

/// What parsing each document on its own gives, joined.
fn separately(parser: &Parser, documents: &[&str]) -> IndexMap<String, RecordBatch> {
    let parsed: Vec<_> = documents
        .iter()
        .map(|xml| parser.parse_slice(xml.as_bytes()).unwrap())
        .collect();
    parsed[0]
        .iter()
        .map(|(name, first)| {
            let batches = parsed.iter().map(|tables| &tables[name]);
            let all = concat_batches(&first.schema(), batches).unwrap();
            (name.clone(), all)
        })
        .collect()
}

// --- The document column ---

#[test]
fn the_document_column_and_the_levels_identify_a_row() {
    let parser = stations();
    let mut session = numbered(&parser);
    session.parse_slice(report(10).as_bytes()).unwrap();
    session.parse(report(20).as_bytes()).unwrap();
    let schema = session.schema("measurements").unwrap();
    let tables = session.finish().unwrap();

    let batch = &tables["measurements"];
    assert_eq!(batch.schema(), schema);
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let expected = ["<document>", "<station>", "<measurement>", "at", "value"];
    assert_eq!(names, expected);
    assert!(!schema.field(0).is_nullable());
    assert_eq!(u32s(batch, "<document>"), [0, 0, 0, 0, 1, 1, 1, 1]);
    assert_eq!(u32s(batch, "<station>"), [0, 0, 1, 1, 0, 0, 1, 1]);
    assert_eq!(u32s(batch, "<measurement>"), [0, 1, 0, 1, 0, 1, 0, 1]);
    assert_eq!(i32s(batch, "value"), [10, 11, 12, 13, 20, 21, 22, 23]);
    assert_eq!(u32s(&tables["stations"], "<document>"), [0, 0, 1, 1]);
    assert_eq!(u32s(&tables["report"], "<document>"), [0, 1]);
}

#[test]
fn without_the_option_the_schema_is_that_of_the_parser() {
    let parser = stations();
    let session = parser.session(SessionOptions::default()).unwrap();
    assert_eq!(session.schema("stations"), parser.schema("stations"));
    assert_eq!(session.schema("no such table"), None);
    let tables = session.finish().unwrap();
    // As with `Parser::parse`, a table without rows is still there.
    assert_eq!(
        tables.keys().collect::<Vec<_>>(),
        ["report", "stations", "measurements"]
    );
    assert_eq!(tables["stations"].num_rows(), 0);
    assert_eq!(Some(tables["stations"].schema()), parser.schema("stations"));
}

#[test]
fn a_document_column_that_a_table_already_has_is_refused() {
    let options = SessionOptions::default().with_document_column("measurement");
    let err = stations().session(options).unwrap_err();
    let Error::InvalidConfig {
        reason: ConfigIssue::DuplicateFieldName { table, field },
    } = err
    else {
        panic!("unexpected error: {err:?}");
    };
    assert_eq!(
        (table.as_str(), field.as_str()),
        ("measurements", "<measurement>")
    );
}

// --- Documents that fail ---

#[test]
fn a_failed_document_leaves_no_rows_but_uses_its_number() {
    let parser = stations();
    let mut session = numbered(&parser);
    session.parse_slice(report(10).as_bytes()).unwrap();
    // In the last measurement, after six rows, and with `at` already stored.
    let broken = report(20).replace("<value>23<", "<value>oops<");
    let in_session = session.parse_slice(broken.as_bytes()).unwrap_err();
    session.parse_slice(report(30).as_bytes()).unwrap();
    let tables = session.finish().unwrap();

    assert_eq!(u32s(&tables["stations"], "<document>"), [0, 0, 2, 2]);
    assert_eq!(u32s(&tables["report"], "<document>"), [0, 2]);
    let values = i32s(&tables["measurements"], "value");
    assert_eq!(values, [10, 11, 12, 13, 30, 31, 32, 33]);
    // The row and position are those within the document.
    let alone = parser.parse_slice(broken.as_bytes()).unwrap_err();
    assert_eq!(in_session.to_string(), alone.to_string());
}

#[test]
fn a_document_cut_off_anywhere_leaves_nothing_behind() {
    let parser = stations();
    let (first, cut, last) = (report(10), report(20), report(30));
    let expected = separately(&parser, &[&first, &last]);
    for end in 0..cut.len() {
        let mut session = parser.session(SessionOptions::default()).unwrap();
        session.parse_slice(first.as_bytes()).unwrap();
        // An empty input is a document without elements, and no error.
        let result = session.parse_slice(&cut.as_bytes()[..end]);
        assert_eq!(result.is_err(), end > 0, "cut at {end}: {result:?}");
        session.parse_slice(last.as_bytes()).unwrap();
        assert_eq!(session.finish().unwrap(), expected, "cut at {end}");
    }
}

#[test]
fn a_session_of_nothing_but_failures_is_empty_and_usable() {
    let parser = stations();
    let mut session = parser.session(SessionOptions::default()).unwrap();
    for _ in 0..3 {
        session.parse_slice(b"<report><stations>").unwrap_err();
    }
    assert_eq!(session.take().unwrap()["stations"].num_rows(), 0);
    session.parse_slice(report(1).as_bytes()).unwrap();
    assert_eq!(session.finish().unwrap()["stations"].num_rows(), 2);
}

#[test]
fn a_table_that_cannot_be_built_fails_its_document_and_not_the_session() {
    // More levels than open tables only fails when a batch with rows is built.
    // For a session that is at the very end, with the rows of every document.
    let parser = Parser::new(&config_from_yaml!(
        r#"
tables:
  - name: items
    xml_path: /d/items
    levels: [group, item]
    fields: [{name: v, xml_path: /d/items/item/v, data_type: Int32}]
  - name: notes
    xml_path: /d/notes
    levels: []
    fields: [{name: n, xml_path: /d/notes/note/n, data_type: Int32}]
"#
    ))
    .unwrap();
    let notes = b"<d><notes><note><n>1</n></note></notes></d>";
    let both = b"<d><notes><note><n>2</n></note></notes><items><item><v>3</v></item></items></d>";

    let mut session = parser.session(SessionOptions::default()).unwrap();
    session.parse_slice(notes).unwrap();
    let in_session = session.parse_slice(both).unwrap_err();
    assert!(matches!(in_session, Error::Arrow(_)));
    let alone = parser.parse_slice(both).unwrap_err();
    assert_eq!(in_session.to_string(), alone.to_string());
    session.parse_slice(notes).unwrap();
    assert_eq!(i32s(&session.finish().unwrap()["notes"], "n"), [1, 1]);
}

#[test]
fn a_reader_that_panics_leaves_nothing_behind() {
    /// Hands out the document and then panics where the input would end.
    struct Panics<'a>(&'a [u8]);
    impl Read for Panics<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            assert!(!self.0.is_empty(), "the panic this test is about");
            self.0.read(buf)
        }
    }

    // Bindings turn a panic into an exception, after which the session is
    // still there.
    let parser = stations();
    let xml = report(10);
    let mut session = parser.session(SessionOptions::default()).unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        session.parse(BufReader::new(Panics(xml.as_bytes())))
    }));
    assert!(result.is_err());
    session.parse_slice(report(20).as_bytes()).unwrap();
    let values = i32s(&session.finish().unwrap()["measurements"], "value");
    assert_eq!(values, [20, 21, 22, 23]);
}

// --- What one document must not pass on to the next ---

#[test]
fn a_value_left_over_when_a_document_stops_early_is_dropped() {
    let parser = Parser::new(&config_from_yaml!(
        r#"
parser_options: {stop_at_paths: [/d/i/stop]}
tables:
  - name: items
    xml_path: /d
    levels: [i]
    fields: [{name: v, xml_path: /d/i/v, data_type: Int32, nullable: true}]
"#
    ))
    .unwrap();
    let mut session = parser.session(SessionOptions::default()).unwrap();
    // Stops inside the second row, which already has its value.
    let stops = b"<d><i><v>1</v></i><i><v>2</v><stop/></i></d>";
    session.parse_slice(stops).unwrap();
    session.parse_slice(b"<d><i><v>3</v></i></d>").unwrap();
    let tables = session.finish().unwrap();
    assert_eq!(i32s(&tables["items"], "v"), [1, 3]);
    assert_eq!(u32s(&tables["items"], "<i>"), [0, 0]);
}

// --- take ---

#[test]
fn taking_the_tables_does_not_restart_the_document_numbers() {
    let parser = stations();
    let mut session = numbered(&parser);
    session.parse_slice(report(10).as_bytes()).unwrap();
    let first = session.take().unwrap();
    session.parse_slice(report(20).as_bytes()).unwrap();
    let second = session.finish().unwrap();
    assert_eq!(u32s(&first["stations"], "<document>"), [0, 0]);
    assert_eq!(u32s(&second["stations"], "<document>"), [1, 1]);
    // Batches of one table must be possible to write to one file.
    assert_eq!(first["stations"].schema(), second["stations"].schema());
}

// --- error_on_unmatched_fields ---

fn strict() -> Session {
    Parser::new(&config_from_yaml!(
        r#"
parser_options: {error_on_unmatched_fields: true}
tables:
  - name: items
    xml_path: /d
    levels: []
    fields:
      - {name: a, xml_path: /d/i/a, data_type: Int32, nullable: true}
      - {name: b, xml_path: /d/i/b, data_type: Int32, nullable: true}
"#
    ))
    .unwrap()
    .session(SessionOptions::default())
    .unwrap()
}

#[test]
fn a_field_has_to_match_in_one_document_and_not_in_all() {
    let mut session = strict();
    session.parse_slice(b"<d><i><a>1</a></i></d>").unwrap();
    session.parse_slice(b"<d><i><b>2</b></i></d>").unwrap();
    assert_eq!(session.finish().unwrap()["items"].num_rows(), 2);
}

#[test]
fn a_failed_document_does_not_count_as_a_match() {
    let mut session = strict();
    session.parse_slice(b"<d><i><a>1</a></i></d>").unwrap();
    session.parse_slice(b"<d><i><b>2</b></i>").unwrap_err();
    let err = session.finish().unwrap_err();
    let Error::UnmatchedFields { fields, .. } = &err else {
        panic!("unexpected error: {err:?}");
    };
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field, "b");
}

#[test]
fn unmatched_fields_are_not_reported_if_every_document_failed() {
    let mut session = strict();
    session.parse_slice(b"<d><i>").unwrap_err();
    assert_eq!(session.finish().unwrap()["items"].num_rows(), 0);
}
