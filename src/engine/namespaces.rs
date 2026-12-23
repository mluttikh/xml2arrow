//! Which namespace a prefix stands for, at the current place in the document.
//!
//! A namespace is known by its number in [`MappedPlan::namespaces`], because the
//! only question is which of the configured ones it is, if any.
//!
//! [`MappedPlan::namespaces`]: crate::plan::MappedPlan::namespaces

use std::sync::Arc;

/// The namespace of `xml:lang` and `xml:id`, whose prefix is never declared.
const XML: &str = "http://www.w3.org/XML/1998/namespace";

/// The declarations that hold now, in the order they were made. The last one for
/// a prefix counts.
#[derive(Default)]
pub(super) struct Namespaces {
    declared: Vec<Declared>,
    /// Their prefixes, one after the other.
    prefixes: Vec<u8>,
}

struct Declared {
    /// How deep the element lies that made it.
    depth: usize,
    /// Where its prefix starts. It ends where the next one starts.
    prefix: usize,
    /// `None` for a namespace that no path names.
    namespace: Option<usize>,
}

impl Namespaces {
    /// An empty prefix is `xmlns="..."`, for element names without a prefix.
    pub fn declare(&mut self, depth: usize, prefix: &[u8], uri: &[u8], known: &[Arc<str>]) {
        self.declared.push(Declared {
            depth,
            prefix: self.prefixes.len(),
            namespace: known.iter().position(|known| known.as_bytes() == uri),
        });
        self.prefixes.extend_from_slice(prefix);
    }

    /// Forgets what was declared deeper than this.
    #[inline]
    pub fn leave(&mut self, depth: usize) {
        while let Some(last) = self.declared.pop_if(|last| last.depth > depth) {
            self.prefixes.truncate(last.prefix);
        }
    }

    pub fn clear(&mut self) {
        self.declared.clear();
        self.prefixes.clear();
    }

    /// A prefix that was not declared stands for nothing.
    pub fn find(&self, prefix: &[u8], known: &[Arc<str>]) -> Option<usize> {
        if prefix == b"xml" {
            return known.iter().position(|known| &**known == XML);
        }
        let mut end = self.prefixes.len();
        for declared in self.declared.iter().rev() {
            if &self.prefixes[declared.prefix..end] == prefix {
                return declared.namespace;
            }
            end = declared.prefix;
        }
        None
    }
}
