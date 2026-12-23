//! Cluster-wide process-definition metadata for statistics responses (#3434).
//!
//! The statistics endpoints count instances across every owner (#3282), so the
//! metadata they attach — the latest version's name, `hasMultipleVersions`,
//! each version's name — must not depend on which gateway answers either. A
//! gateway's read model only holds what its local shards projected, which can
//! lag (or miss) a deployment another node made. Deployments are replicated to
//! every partition's engine, so the collector
//! ([`crate::ServerImpl::definition_catalogue`]) reads the replicated
//! deployment state and unions in the read-model rows; this module holds the
//! pure lookups over the result.

use std::collections::BTreeMap;

/// One deployed process-definition version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DefinitionMeta {
    pub(crate) key: u64,
    pub(crate) process_id: String,
    pub(crate) version: i32,
    pub(crate) name: Option<String>,
}

/// Every known definition version, deduplicated by key.
#[derive(Clone, Debug, Default)]
pub(crate) struct DefinitionCatalogue {
    by_key: BTreeMap<u64, DefinitionMeta>,
}

impl DefinitionCatalogue {
    /// Builds the catalogue from the replicated deployment state (`primary`)
    /// and the read model (`fallback`). A key present in both keeps the
    /// primary's entry; a fallback-only key (e.g. a version an engine restored
    /// from a pre-retention snapshot no longer retains) is kept too.
    pub(crate) fn new(
        primary: impl IntoIterator<Item = DefinitionMeta>,
        fallback: impl IntoIterator<Item = DefinitionMeta>,
    ) -> Self {
        let mut by_key = BTreeMap::new();
        for meta in fallback {
            by_key.insert(meta.key, meta);
        }
        for meta in primary {
            by_key.insert(meta.key, meta);
        }
        Self { by_key }
    }

    /// The name of the definition version `key`, if known and named.
    pub(crate) fn name_of(&self, key: u64) -> Option<String> {
        self.by_key.get(&key).and_then(|m| m.name.clone())
    }

    /// The latest version's name of `process_id`, and whether it has more
    /// than one deployed version.
    pub(crate) fn latest_name_and_multiple(&self, process_id: &str) -> (Option<String>, bool) {
        let mut versions = self.by_key.values().filter(|m| m.process_id == process_id);
        let Some(first) = versions.next() else {
            return (None, false);
        };
        let mut latest = first;
        let mut count = 1usize;
        for m in versions {
            count = count.saturating_add(1);
            if m.version > latest.version {
                latest = m;
            }
        }
        (latest.name.clone(), count > 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(key: u64, id: &str, version: i32, name: Option<&str>) -> DefinitionMeta {
        DefinitionMeta {
            key,
            process_id: id.to_string(),
            version,
            name: name.map(str::to_string),
        }
    }

    #[test]
    fn primary_wins_and_fallback_fills_gaps() {
        let c = DefinitionCatalogue::new(
            [meta(2, "p", 2, Some("New"))],
            [meta(1, "p", 1, Some("Old")), meta(2, "p", 2, Some("Stale"))],
        );
        assert_eq!(c.name_of(2).as_deref(), Some("New"));
        assert_eq!(c.name_of(1).as_deref(), Some("Old"));
        assert_eq!(
            c.latest_name_and_multiple("p"),
            (Some("New".to_string()), true)
        );
    }

    #[test]
    fn unknown_and_single_versions() {
        let c = DefinitionCatalogue::new([meta(1, "p", 1, None)], []);
        assert_eq!(c.latest_name_and_multiple("p"), (None, false));
        assert_eq!(c.latest_name_and_multiple("q"), (None, false));
        assert_eq!(c.name_of(9), None);
    }
}
