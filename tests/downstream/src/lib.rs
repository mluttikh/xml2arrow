//! Uses xml2arrow the way a separate crate does. See `Cargo.toml` for why.

#[test]
fn config_from_yaml_needs_no_other_dependency() {
    let config = xml2arrow::config_from_yaml!(
        r#"
        tables:
          - name: items
            xml_path: /data
            levels: []
            fields:
              - {name: v, xml_path: /data/item/v, data_type: Int32}
        "#
    );
    assert_eq!(config.tables.len(), 1);
}
