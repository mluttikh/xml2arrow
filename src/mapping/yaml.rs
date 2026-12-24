//! The YAML as written, before anything is checked.
//!
//! Deserializing straight into the final types would lose what the checks need:
//! a map keeps only the last of two equal keys, an unknown key disappears, and
//! `1.50` becomes the number 1.5. So here every map keeps all its keys in order,
//! and every scalar its text.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

/// A scalar, spelled as in the file.
type Text = String;

/// A map whose keys the user chooses. Keys may occur twice, and a value is
/// `None` if there is nothing after the colon.
#[derive(Debug)]
pub(super) struct Entries<T>(pub Vec<(String, Option<T>)>);

/// One path or a list of them.
#[derive(Debug)]
pub(super) struct Paths(pub Vec<String>);

#[derive(Debug)]
pub(super) enum RawColumn {
    /// `name: path`, short for `name: {path: path}`.
    Path(String),
    Block(Box<RawBlock>),
}

/// Defines a map with fixed keys. A value is `Some(None)` if there is nothing
/// after the colon.
macro_rules! block {
    ($(#[$doc:meta])* $name:ident { $($field:ident = $key:literal: $type:ty,)* }) => {
        $(#[$doc])*
        #[derive(Debug, Default)]
        pub(super) struct $name {
            $(pub $field: Option<Option<$type>>,)*
            /// Keys that are none of the above.
            pub unknown: Vec<String>,
            /// Known keys that occur again.
            pub repeated: Vec<&'static str>,
        }

        impl $name {
            pub const KEYS: &'static [&'static str] = &[$($key),*];

            /// The keys that are there, in the order they are listed above.
            #[allow(dead_code, reason = "not every block asks")]
            pub fn present(&self) -> Vec<&'static str> {
                let mut present = Vec::new();
                $(if self.$field.is_some() { present.push($key); })*
                present
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct BlockVisitor;
                impl<'de> Visitor<'de> for BlockVisitor {
                    type Value = $name;

                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        write!(f, "a map with the keys {}", $name::KEYS.join(", "))
                    }

                    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<$name, A::Error> {
                        let mut block = $name::default();
                        while let Some(key) = map.next_key::<String>()? {
                            match key.as_str() {
                                $($key => {
                                    if block.$field.replace(map.next_value()?).is_some() {
                                        block.repeated.push($key);
                                    }
                                })*
                                _ => {
                                    map.next_value::<IgnoredAny>()?;
                                    block.unknown.push(key);
                                }
                            }
                        }
                        Ok(block)
                    }
                }
                deserializer.deserialize_map(BlockVisitor)
            }
        }
    };
}

block!(RawFile {
    version = "version": Text,
    tables = "tables": Entries<RawTable>,
    defaults = "defaults": RawDefaults,
    options = "options": RawOptions,
    // The user's own data, whatever it is. Nothing here is looked at.
    metadata = "metadata": IgnoredAny,
});

block!(RawTable {
    rows = "rows": Paths,
    columns = "columns": Entries<RawColumn>,
    defaults = "defaults": RawDefaults,
});

block!(RawBlock {
    path = "path": Paths,
    key = "key": Text,
    parent = "parent": Text,
    position = "position": Text,
    info = "info": Text,
    within = "in": Text,
    data_type = "type": Text,
    nullable = "nullable": Text,
    default = "default": Text,
    whitespace = "whitespace": Text,
    text = "text": Text,
    on_repeat = "on_repeat": Text,
    on_invalid = "on_invalid": Text,
    null_values = "null_values": Vec<Text>,
    scale = "scale": Text,
    offset = "offset": Text,
});

block!(RawDefaults {
    whitespace = "whitespace": Text,
    text = "text": Text,
    on_repeat = "on_repeat": Text,
    on_invalid = "on_invalid": Text,
    null_values = "null_values": Vec<Text>,
});

block!(RawOptions {
    namespaces = "namespaces": Entries<Text>,
    names = "names": Text,
    stop_after = "stop_after": Vec<Text>,
    unmatched = "unmatched": Text,
    truncated = "truncated": Text,
    max_value_bytes = "max_value_bytes": Text,
});

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Entries<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for EntriesVisitor<T> {
            type Value = Entries<T>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map from names to values (version 1 has a list here)")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries<T>, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(Entries(entries))
            }
        }
        deserializer.deserialize_map(EntriesVisitor(PhantomData))
    }
}

/// For both of these YAML has to say what it found, and it reads a bare `true`
/// or `12` as something else than text. No path looks like that by accident.
macro_rules! expecting_path {
    ($what:literal) => {
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(concat!(
                $what,
                " (an element called true or null needs quotes)"
            ))
        }
    };
}

impl<'de> Deserialize<'de> for Paths {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PathsVisitor;
        impl<'de> Visitor<'de> for PathsVisitor {
            type Value = Paths;

            expecting_path!("a path or a list of paths");

            fn visit_str<E>(self, path: &str) -> Result<Paths, E> {
                Ok(Paths(vec![path.to_string()]))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Paths, A::Error> {
                let mut paths = Vec::new();
                while let Some(path) = list.next_element()? {
                    paths.push(path);
                }
                Ok(Paths(paths))
            }
        }
        deserializer.deserialize_any(PathsVisitor)
    }
}

impl<'de> Deserialize<'de> for RawColumn {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ColumnVisitor;
        impl<'de> Visitor<'de> for ColumnVisitor {
            type Value = RawColumn;

            expecting_path!("a path, or a map with 'path' or another source");

            fn visit_str<E>(self, path: &str) -> Result<RawColumn, E> {
                Ok(RawColumn::Path(path.to_string()))
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<RawColumn, A::Error> {
                let map = serde::de::value::MapAccessDeserializer::new(map);
                Ok(RawColumn::Block(Box::new(RawBlock::deserialize(map)?)))
            }
        }
        deserializer.deserialize_any(ColumnVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(yaml: &str) -> RawFile {
        yaml_serde::from_str(yaml).unwrap()
    }

    fn columns(yaml: &str) -> Vec<(String, Option<RawColumn>)> {
        let file = read(&format!("tables: {{t: {{columns: {yaml}}}}}"));
        let mut tables = file.tables.unwrap().unwrap().0;
        tables.remove(0).1.unwrap().columns.unwrap().unwrap().0
    }

    fn block(yaml: &str) -> RawBlock {
        match columns(&format!("{{v: {yaml}}}")).remove(0).1 {
            Some(RawColumn::Block(block)) => *block,
            other => panic!("expected a block, got {other:?}"),
        }
    }

    #[test]
    fn keys_keep_their_order_and_their_repeats() {
        let columns = columns("{b: x, a: y, b: z}");
        let names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["b", "a", "b"]);

        let file = read("version: 2\nrow: 1\ntables: {}\nversion: 3\nrow: {a: [1]}");
        assert_eq!(file.unknown, ["row", "row"]);
        assert_eq!(file.repeated, ["version"]);
        assert_eq!(file.present(), ["version", "tables"]);
    }

    #[test]
    fn scalars_keep_their_spelling() {
        let block = block(
            "{path: a, default: 007, scale: 1.50, nullable: True, null_values: [-, 1.0, null, NaN]}"
                .replace("[-,", "['-',")
                .as_str(),
        );
        assert_eq!(block.default, Some(Some("007".to_string())));
        assert_eq!(block.scale, Some(Some("1.50".to_string())));
        assert_eq!(block.nullable, Some(Some("True".to_string())));
        let texts = block.null_values.unwrap().unwrap();
        assert_eq!(texts, ["-", "1.0", "null", "NaN"]);
    }

    #[test]
    fn nothing_after_the_colon_is_not_the_word_null() {
        let null = block("{default: }");
        assert_eq!(null.default, Some(None));
        assert_eq!(block("{default: null}").default, Some(None));
        let quoted = block("{default: 'null'}");
        assert_eq!(quoted.default, Some(Some("null".to_string())));
        assert_eq!(quoted.path.map(|_| ()), None);
        assert!(columns("{v: }")[0].1.is_none());
    }

    #[test]
    fn a_column_is_a_path_or_a_block() {
        let columns = columns("{a: ../@id, b: {path: [x, y]}}");
        assert!(matches!(&columns[0].1, Some(RawColumn::Path(path)) if path == "../@id"));
        let Some(RawColumn::Block(block)) = &columns[1].1 else {
            panic!("expected a block");
        };
        assert_eq!(block.path.as_ref().unwrap().as_ref().unwrap().0, ["x", "y"]);
    }

    #[test]
    fn a_value_of_the_wrong_shape_is_located() {
        for (yaml, expected) in [
            ("tables: [{name: t}]", "version 1 has a list here"),
            (
                "tables: {t: {rows: /a, columns: {v: [x]}}}",
                "a path, or a map",
            ),
            ("tables: {t: {rows: 12}}", "a path or a list of paths"),
            ("options: {names: [a]}", "expected a string"),
        ] {
            let error = yaml_serde::from_str::<RawFile>(yaml)
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{yaml}: {error}");
            assert!(error.contains("line 1"), "{yaml}: {error}");
        }
    }
}
