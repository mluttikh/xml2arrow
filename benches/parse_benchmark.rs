use codspeed_criterion_compat::{
    BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};
use std::time::Duration;
use xml2arrow::{BatchOptions, Config, Parser, SessionOptions};

/// Generate realistic XML matching industrial use case
fn generate_realistic_xml(num_measurements: usize, num_sensors: usize) -> String {
    let mut xml = String::with_capacity(num_measurements * 200 + 10000);

    xml.push_str(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<document>
    <header>
        <creation_time>2024-11-30T10:15:30Z</creation_time>
        <document_type>TimeSeriesData</document_type>
        <document_type_version>2.1.4</document_type_version>
        <creator>DataAcquisitionSystem</creator>
        <creator_version>5.2.1</creator_version>
        <site_id>12345</site_id>
        <facility_name>Manufacturing Plant A</facility_name>
        <comments>
            <comment timestamp="2024-11-30T09:00:00Z" user="operator1">Data collection started</comment>
            <comment timestamp="2024-11-30T09:15:00Z" user="operator1">Sensor calibration verified</comment>
            <comment timestamp="2024-11-30T10:00:00Z" user="supervisor">Quality check passed</comment>
        </comments>
        <sampling_rate_hz>1000</sampling_rate_hz>
        <number_of_sensors>"#,
    );
    xml.push_str(&num_sensors.to_string());
    xml.push_str(
        r#"</number_of_sensors>
        <total_measurements>"#,
    );
    xml.push_str(&(num_measurements * num_sensors).to_string());
    xml.push_str(
        r#"</total_measurements>
    </header>
    <data>
        <sensors>
"#,
    );

    for sensor_id in 0..num_sensors {
        xml.push_str(&format!(
            r#"            <sensor id="SENSOR_{:04}" type="pressure" unit="pascal" calibration_date="2024-11-01">
                <metadata>
                    <location>Zone-{}</location>
                    <manufacturer>SensorCorp</manufacturer>
                    <model>PC-{}00</model>
                    <serial_number>SN{:08}</serial_number>
                    <calibration_coefficient>{:.6}</calibration_coefficient>
                    <offset>{:.6}</offset>
                    <last_maintenance_hours>{}</last_maintenance_hours>
                </metadata>
                <measurements>
"#,
            sensor_id,
            sensor_id % 10,
            sensor_id % 50 + 10,
            sensor_id * 1000 + 12345678,
            1.0 + (sensor_id as f64) * 0.001,
            (sensor_id as f64) * 0.01,
            sensor_id * 100 + 500
        ));

        for measurement_idx in 0..num_measurements {
            let timestamp_ms = measurement_idx as u64;
            let value =
                101325.0 + (measurement_idx as f64).sin() * 5000.0 + (sensor_id as f64) * 100.0;
            let temperature = 20.0 + (measurement_idx as f64 / 100.0).sin() * 5.0;
            let quality = if measurement_idx % 97 == 0 { 1 } else { 0 };

            xml.push_str(&format!(
                r#"                    <measurement timestamp_ms="{}" quality="{}">
                        <value>{:.6}</value>
                        <temperature>{:.3}</temperature>
                    </measurement>
"#,
                timestamp_ms, quality, value, temperature
            ));
        }

        xml.push_str(
            r#"                </measurements>
            </sensor>
"#,
        );
    }

    xml.push_str(
        r#"        </sensors>
    </data>
</document>"#,
    );

    xml
}

fn get_config() -> Config {
    yaml_serde::from_str(
        r#"
parser_options:
  trim_text: false
  validate_closing_tags: false
  validate_attributes: false
  strip_namespaces: false
tables:
  - name: root
    xml_path: /
    levels: []
    fields:
      - name: creation_time
        xml_path: /document/header/creation_time
        data_type: Utf8
        nullable: false
      - name: document_type
        xml_path: /document/header/document_type
        data_type: Utf8
        nullable: false
      - name: document_type_version
        xml_path: /document/header/document_type_version
        data_type: Utf8
        nullable: false
      - name: creator
        xml_path: /document/header/creator
        data_type: Utf8
        nullable: false
      - name: creator_version
        xml_path: /document/header/creator_version
        data_type: Utf8
        nullable: false
      - name: site_id
        xml_path: /document/header/site_id
        data_type: Int32
        nullable: false
      - name: facility_name
        xml_path: /document/header/facility_name
        data_type: Utf8
        nullable: false
      - name: sampling_rate_hz
        xml_path: /document/header/sampling_rate_hz
        data_type: Int32
        nullable: false
      - name: number_of_sensors
        xml_path: /document/header/number_of_sensors
        data_type: Int32
        nullable: false
      - name: total_measurements
        xml_path: /document/header/total_measurements
        data_type: Int32
        nullable: false
  - name: comments
    xml_path: /document/header/comments
    levels:
      - comment
    fields:
      - name: timestamp
        xml_path: /document/header/comments/comment/@timestamp
        data_type: Utf8
        nullable: false
      - name: user
        xml_path: /document/header/comments/comment/@user
        data_type: Utf8
        nullable: false
      - name: text
        xml_path: /document/header/comments/comment
        data_type: Utf8
        nullable: false
  - name: sensors
    xml_path: /document/data/sensors
    levels:
      - sensor
    fields:
      - name: sensor_id
        xml_path: /document/data/sensors/sensor/@id
        data_type: Utf8
        nullable: false
      - name: sensor_type
        xml_path: /document/data/sensors/sensor/@type
        data_type: Utf8
        nullable: false
      - name: unit
        xml_path: /document/data/sensors/sensor/@unit
        data_type: Utf8
        nullable: false
      - name: calibration_date
        xml_path: /document/data/sensors/sensor/@calibration_date
        data_type: Utf8
        nullable: false
      - name: location
        xml_path: /document/data/sensors/sensor/metadata/location
        data_type: Utf8
        nullable: false
      - name: manufacturer
        xml_path: /document/data/sensors/sensor/metadata/manufacturer
        data_type: Utf8
        nullable: false
      - name: model
        xml_path: /document/data/sensors/sensor/metadata/model
        data_type: Utf8
        nullable: false
      - name: serial_number
        xml_path: /document/data/sensors/sensor/metadata/serial_number
        data_type: Utf8
        nullable: false
      - name: calibration_coefficient
        xml_path: /document/data/sensors/sensor/metadata/calibration_coefficient
        data_type: Float64
        nullable: false
      - name: offset
        xml_path: /document/data/sensors/sensor/metadata/offset
        data_type: Float64
        nullable: false
      - name: last_maintenance_hours
        xml_path: /document/data/sensors/sensor/metadata/last_maintenance_hours
        data_type: Int32
        nullable: false
  - name: measurements
    xml_path: /document/data/sensors/sensor/measurements
    levels:
      - sensor
      - measurement
    fields:
      - name: timestamp_ms
        xml_path: /document/data/sensors/sensor/measurements/measurement/@timestamp_ms
        data_type: UInt64
        nullable: false
      - name: quality
        xml_path: /document/data/sensors/sensor/measurements/measurement/@quality
        data_type: Int8
        nullable: false
      - name: value
        xml_path: /document/data/sensors/sensor/measurements/measurement/value
        data_type: Float64
        nullable: false
        scale: 0.001
      - name: temperature
        xml_path: /document/data/sensors/sensor/measurements/measurement/temperature
        data_type: Float64
        nullable: false
        offset: 273.15
"#,
    )
    .expect("Failed to parse config")
}

/// Tiny document used to isolate the *fixed* per-parse setup cost.
///
/// Every `Parser::new` call rebuilds the path tree and re-validates the
/// `Config` before reading a single byte. On large documents this is amortized
/// to nothing, but on a ~KB document it can dominate. By measuring a tiny parse
/// and a small parse we have two points on `time = setup + rate·bytes` and can
/// solve for `setup` — the ceiling for any "compile-once, parse-many" change.
fn bench_parse_tiny(c: &mut Criterion) {
    let xml = generate_realistic_xml(2, 1);
    let config = get_config();
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_tiny");
    group.sample_size(100);
    group.measurement_time(Duration::from_secs(10));
    group.warm_up_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_2_measurements_1_sensor",
            format!("{}B", size_bytes),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_2_measurements_1_sensor",
            format!("{}B", size_bytes),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    // Reused-`Parser` variants: the path trie is compiled once, outside the
    // measured loop, so each iteration pays only per-parse builder allocation —
    // the "compile-once, parse-many" workload. Comparing these against the two
    // benches above isolates the fixed setup cost a reused `Parser` eliminates.
    let parser = Parser::new(&config).expect("Failed to build parser");

    group.bench_with_input(
        BenchmarkId::new(
            "reused_parser_buffered_2_measurements_1_sensor",
            format!("{}B", size_bytes),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = parser.parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "reused_parser_zero_copy_2_measurements_1_sensor",
            format!("{}B", size_bytes),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = parser.parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

fn bench_parse_small(c: &mut Criterion) {
    let xml = generate_realistic_xml(1_000, 2);
    let config = get_config();
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_small");
    group.sample_size(100);
    group.measurement_time(Duration::from_secs(10));
    group.warm_up_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_1K_measurements_2_sensors",
            format!("{}KB", size_bytes / 1024),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_1K_measurements_2_sensors",
            format!("{}KB", size_bytes / 1024),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

fn bench_parse_medium(c: &mut Criterion) {
    let xml = generate_realistic_xml(10_000, 5);
    let config = get_config();
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_medium");
    group.sample_size(50);
    group.measurement_time(Duration::from_secs(15));
    group.warm_up_time(Duration::from_secs(5));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_10K_measurements_5_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_10K_measurements_5_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

fn bench_parse_large(c: &mut Criterion) {
    let xml = generate_realistic_xml(100_000, 10);
    let config = get_config();
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_large");
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(30));
    group.warm_up_time(Duration::from_secs(10));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_100K_measurements_10_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_100K_measurements_10_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

fn bench_parse_xlarge(c: &mut Criterion) {
    let xml = generate_realistic_xml(200_000, 5);
    let config = get_config();
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_xlarge");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(40));
    group.warm_up_time(Duration::from_secs(10));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_200K_measurements_5_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_200K_measurements_5_sensors",
            format!("{}MB", size_bytes / (1024 * 1024)),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

/// Generates XML where each `<record>` has many distinct child element names.
///
/// This stresses the path tree's child lookup: under a wide fan-out the
/// `record` trie node has `num_fields` siblings, so resolving each child name
/// requires the lookup to find one entry among many. The existing benches
/// all sit at low branching factor; this variant exercises the high-fan-out
/// regime so changes to child-storage strategy can be validated against it.
fn generate_wide_xml(num_records: usize, num_fields: usize) -> String {
    let mut xml = String::with_capacity(num_records * num_fields * 32 + 256);
    xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<root><records>\n");
    for record_idx in 0..num_records {
        xml.push_str("<record>");
        for field_idx in 0..num_fields {
            // Field names are deliberately similar so byte comparisons must
            // walk a few characters before diverging — closer to real XML
            // schemas than single-letter tags would be.
            xml.push_str(&format!(
                "<field_{:02}>{}</field_{:02}>",
                field_idx,
                record_idx * num_fields + field_idx,
                field_idx,
            ));
        }
        xml.push_str("</record>\n");
    }
    xml.push_str("</records></root>");
    xml
}

fn get_wide_config(num_fields: usize) -> Config {
    let mut yaml = String::from(
        "parser_options:\n  trim_text: false\n  validate_closing_tags: false\n  strip_namespaces: false\ntables:\n  - name: records\n    xml_path: /root/records\n    levels:\n      - record\n    fields:\n",
    );
    for field_idx in 0..num_fields {
        yaml.push_str(&format!(
            "      - name: field_{:02}\n        xml_path: /root/records/record/field_{:02}\n        data_type: Int64\n        nullable: false\n",
            field_idx, field_idx,
        ));
    }
    yaml_serde::from_str(&yaml).expect("Failed to parse wide config")
}

fn bench_parse_wide_fanout(c: &mut Criterion) {
    // 24 sibling element names per record is high enough to differentiate
    // hash-based from scan-based child lookup strategies. 5,000 records
    // gives a hot-path iteration count comparable to parse_small while
    // shifting cost from value parsing to element-name resolution.
    let xml = generate_wide_xml(5_000, 24);
    let config = get_wide_config(24);
    let size_bytes = xml.len();

    let mut group = c.benchmark_group("parse_wide_fanout");
    group.sample_size(50);
    group.measurement_time(Duration::from_secs(15));
    group.warm_up_time(Duration::from_secs(5));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    group.bench_with_input(
        BenchmarkId::new(
            "buffered_5K_records_24_fields",
            format!("{}KB", size_bytes / 1024),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new(
            "zero_copy_5K_records_24_fields",
            format!("{}KB", size_bytes / 1024),
        ),
        &xml,
        |b, xml| {
            b.iter(|| {
                let result = Parser::new(&config).unwrap().parse_slice(xml.as_bytes());
                result.unwrap()
            });
        },
    );

    group.finish();
}

/// The streaming entry point, which the collect-everything benchmarks never
/// reach: it flushes a batch every `max_rows_per_batch` rows, so it exercises
/// per-batch costs — builder teardown and regrowth, `RecordBatch` assembly —
/// that a single-batch parse pays exactly once.
///
/// Two batch sizes, because they stress different things. 8192 is the default
/// and represents ordinary use; 256 flushes 40x more often on the same
/// document, which is where per-flush overhead shows up if it exists.
fn bench_parse_streaming(c: &mut Criterion) {
    let xml = generate_realistic_xml(10_000, 5);
    let config = get_config();
    let size_bytes = xml.len();
    let parser = Parser::new(&config).unwrap();

    let mut group = c.benchmark_group("parse_streaming");
    group.sample_size(50);
    group.measurement_time(Duration::from_secs(10));
    group.warm_up_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes(size_bytes as u64));

    for rows in [8192usize, 256] {
        group.bench_with_input(
            BenchmarkId::new(
                format!("zero_copy_10K_measurements_5_sensors_{rows}_rows_per_batch"),
                format!("{}KB", size_bytes / 1024),
            ),
            &xml,
            |b, xml| {
                b.iter(|| {
                    let options = BatchOptions::default().with_max_rows_per_batch(rows);
                    let mut batches = 0usize;
                    for item in parser.parse_batches_slice(xml.as_bytes(), options) {
                        batches += item.unwrap().batch.num_rows();
                    }
                    batches
                });
            },
        );
    }

    group.finish();
}

/// Many small documents, each parsed on its own and all in one session.
///
/// Setting up the tables is most of the cost of a small document, and a session
/// pays it once. The broken documents show that undoing one costs the others
/// nothing.
fn bench_parse_many(c: &mut Criterion) {
    const DOCUMENTS: usize = 1000;
    let xml = generate_realistic_xml(2, 1);
    // Cut off after the rows. A wrong end tag would do nothing: this config does
    // not check them.
    let broken = &xml[..xml.rfind("</data>").unwrap()];
    let config = get_config();
    let parser = Parser::new(&config).unwrap();

    let mut group = c.benchmark_group("parse_many");
    group.sample_size(50);
    group.measurement_time(Duration::from_secs(10));
    group.warm_up_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes((xml.len() * DOCUMENTS) as u64));

    group.bench_function("separately_1K_documents", |b| {
        b.iter(|| {
            (0..DOCUMENTS)
                .map(|_| parser.parse_slice(xml.as_bytes()).unwrap())
                .collect::<Vec<_>>()
        });
    });
    for (name, broken_one_in) in [
        ("session_1K_documents", 0),
        ("session_1K_documents_1_in_100_broken", 100),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| {
                let options = SessionOptions::default().with_document_column("file");
                let mut session = parser.session(options).unwrap();
                for number in 1..=DOCUMENTS {
                    let is_broken = broken_one_in > 0 && number % broken_one_in == 0;
                    let document = if is_broken { broken } else { &xml };
                    let result = session.parse_slice(document.as_bytes());
                    assert_eq!(result.is_err(), is_broken);
                }
                session.finish().unwrap()
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_parse_tiny,
    bench_parse_small,
    bench_parse_medium,
    bench_parse_large,
    bench_parse_xlarge,
    bench_parse_wide_fanout,
    bench_parse_streaming,
    bench_parse_many
);
criterion_main!(benches);
