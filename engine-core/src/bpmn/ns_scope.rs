//! In-scope XML namespace bindings for the BPMN tree walk (#2794).
//!
//! The walk used to keep one binding list per open element and resolve each
//! element's prefix by scanning every open ancestor's list, so the cost of a
//! document grew with (elements × ancestor bindings). [`NsScopes`] instead
//! keeps, per prefix, a stack of its currently visible URIs: opening an
//! element pushes only the bindings it declares, closing it pops exactly those,
//! and resolving a prefix is one map lookup over the distinct bound prefixes — independent of nesting depth and
//! of how many ancestors declared namespaces.

use std::collections::BTreeMap;

/// The namespace bindings in scope at the current point of the walk.
#[derive(Debug, Default)]
pub(super) struct NsScopes {
    /// prefix (`""` = default namespace) → stack of bound URIs, innermost last.
    by_prefix: BTreeMap<String, Vec<String>>,
    /// Per open element, the prefixes it declared (to pop on close).
    frames: Vec<Vec<String>>,
}

impl NsScopes {
    /// The URI `prefix` currently resolves to, if bound.
    pub(super) fn resolve(&self, prefix: &str) -> Option<&str> {
        self.by_prefix
            .get(prefix)
            .and_then(|s| s.last())
            .map(String::as_str)
    }

    /// Open an element that declares `own` bindings.
    pub(super) fn push(&mut self, own: Vec<(String, String)>) {
        let mut declared = Vec::with_capacity(own.len());
        for (prefix, uri) in own {
            self.by_prefix.entry(prefix.clone()).or_default().push(uri);
            declared.push(prefix);
        }
        self.frames.push(declared);
    }

    /// Close the innermost open element, dropping exactly its bindings. A
    /// close with no open element is a no-op (the walk tolerates stray ends).
    pub(super) fn pop(&mut self) {
        let Some(declared) = self.frames.pop() else {
            return;
        };
        for prefix in declared {
            if let Some(stack) = self.by_prefix.get_mut(&prefix) {
                stack.pop();
                if stack.is_empty() {
                    self.by_prefix.remove(&prefix);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn bound_prefixes(&self) -> usize {
        self.by_prefix.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(p: &str, u: &str) -> (String, String) {
        (p.to_string(), u.to_string())
    }

    #[test]
    fn should_shadow_and_restore_bindings() {
        let mut s = NsScopes::default();
        s.push(vec![b("", "d"), b("x", "1")]);
        s.push(vec![]);
        s.push(vec![b("x", "2")]);
        assert_eq!(s.resolve("x"), Some("2"));
        assert_eq!(s.resolve(""), Some("d"));
        s.pop();
        assert_eq!(s.resolve("x"), Some("1"));
        s.pop();
        s.pop();
        assert_eq!(s.resolve("x"), None);
        assert_eq!(s.bound_prefixes(), 0);
        s.pop(); // stray close is a no-op
        assert_eq!(s.resolve(""), None);
    }

    /// The defect class of #2794: scope state must be proportional to the
    /// *open* bindings, never accumulate across wide sibling runs.
    #[test]
    fn should_not_accumulate_state_across_wide_siblings() {
        let mut s = NsScopes::default();
        s.push(vec![b("bpmn", "B")]);
        for i in 0..10_000 {
            s.push(vec![b(&format!("p{i}"), "u")]);
            s.pop();
        }
        assert_eq!(s.bound_prefixes(), 1);
        assert_eq!(s.frames.len(), 1);
        assert_eq!(s.resolve("bpmn"), Some("B"));
    }
}
