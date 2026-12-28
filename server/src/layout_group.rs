//! The gateway side of the layout group (#4714, ADR 0076 section 2): which data
//! directories take part, and the settings the first layout is made from. The
//! group itself is in `nano_server_raft::layout_group`.
//!
//! A clustered node takes part when its data directory was new at its first
//! start. Adoption of the layout by an existing cluster is a later slice, so an
//! existing directory has no layout file and starts no group. A single node, and
//! a node without a data directory, never have one.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use nano_server_raft::layout_group::{LayoutGroup, LayoutSettings, LayoutStore};
use nano_server_runtime::cluster::Topology;
use serde_json::{Value, json};

use crate::{ReplicationMode, ServerImpl, node_identity};

/// Set once the node starts its part of the group. Empty on a single node.
pub(crate) type Slot = Arc<OnceLock<Arc<LayoutGroup>>>;

/// The store and settings of a node that takes part.
pub(crate) struct Start {
    store: LayoutStore,
    settings: LayoutSettings,
}

/// The directory of `root`: an empty path means the current one.
fn directory(root: &Path) -> &Path {
    if root.as_os_str().is_empty() {
        Path::new(".")
    } else {
        root
    }
}

/// Whether a store of an earlier run is next to `path` (the journal or the read
/// model). Partitions and segments add suffixes to its name.
fn has_store(path: &Path) -> std::io::Result<bool> {
    let Some(stem) = path.file_stem() else {
        return Ok(false);
    };
    let stem = stem.to_string_lossy();
    let entries = match std::fs::read_dir(directory(path.parent().unwrap_or(Path::new("")))) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if name == "raft" || name.starts_with(stem.as_ref()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Creates the layout file on the first start of a clustered node, unless its
/// stores are older than that. Called before the identity is written, so a crash
/// in between is repeated, and never leaves a new directory without the file.
fn create_if_new(root: &Path, stores: &[&Path]) -> Result<(), String> {
    for store in stores {
        let used = has_store(store)
            .map_err(|e| format!("cannot list the directory of {}: {e}", store.display()))?;
        if used {
            tracing::info!(
                "this data directory is older than the stored cluster layout; the node runs \
                 without one"
            );
            return Ok(());
        }
    }
    LayoutStore::create(directory(root))
}

/// Checks the identity of the data directories at start, and opens the layout
/// file if this node takes part in the layout group. An `Err` is the reason to
/// refuse the start.
pub(crate) fn check_data_dirs(
    root: &Path,
    dirs: &[PathBuf],
    stores: &[Option<&Path>],
    topology: &Topology,
    mode: ReplicationMode,
) -> Result<Option<Start>, String> {
    let stores: Vec<&Path> = stores.iter().flatten().copied().collect();
    node_identity::check_or_record(root, dirs, topology, || create_if_new(root, &stores))?;
    if topology.is_single_node() {
        return Ok(None);
    }
    let Some((cluster_id, directory_id)) = node_identity::cluster_and_directory(root)? else {
        return Ok(None);
    };
    let Some(store) = LayoutStore::open(directory(root))? else {
        return Ok(None);
    };
    let replication_mode = match mode {
        ReplicationMode::Quorum => "quorum",
        ReplicationMode::LeaderDurable => "leader-durable",
    };
    Ok(Some(Start {
        store,
        settings: LayoutSettings {
            cluster_id,
            directory_id,
            replication_mode: replication_mode.into(),
            topology: topology.clone(),
        },
    }))
}

impl ServerImpl {
    /// Starts this node's part of the layout group in the background. Nothing
    /// waits for it, so the partitions serve without its quorum (V5).
    pub(crate) fn start_layout_group(&self, start: Option<Start>) {
        let Some(Start { store, settings }) = start else {
            return;
        };
        let group = Arc::new(LayoutGroup::new(
            settings,
            store,
            Arc::new(self.peers.clone()),
        ));
        if self.layout_group.set(group.clone()).is_ok() {
            tokio::spawn(async move { group.run().await });
        }
    }

    /// Answers another member's layout-group request: a status and a body.
    pub(crate) async fn answer_layout_group(&self, request: Value) -> (u16, Value) {
        let answer = match self.layout_group.get() {
            Some(group) => group.handle(request).await,
            None => Err("this node has no cluster layout".into()),
        };
        match answer {
            Ok(body) => (200, body),
            Err(reason) => (503, Value::String(reason)),
        }
    }
}

/// `GET /debug/layout`: the state of the layout group on this node, or `null`
/// when it has none.
pub(crate) fn router(slot: Slot) -> axum::Router {
    axum::Router::new().route(
        "/debug/layout",
        axum::routing::get(move || async move {
            axum::Json(slot.get().map_or(json!(null), |group| group.status()))
        }),
    )
}

#[cfg(test)]
mod tests {
    use nano_server_raft::layout_group::LAYOUT_FILE;

    use super::*;

    fn topology(nodes: Option<&str>) -> Topology {
        Topology::try_from_config(3, nodes, Some("0"), "", Some("2"))
            .unwrap_or_else(|(_, e)| panic!("{e}"))
    }

    const NODES: Option<&str> = Some("http://a.example.com,http://b.example.com");

    fn check(root: &Path, nodes: Option<&str>) -> Option<Start> {
        let (journal, db) = (root.join("journal.jsonl"), root.join("read-model.sqlite"));
        check_data_dirs(
            root,
            &[root.to_path_buf()],
            &[Some(&journal), Some(&db)],
            &topology(nodes),
            ReplicationMode::Quorum,
        )
        .unwrap()
    }

    #[test]
    fn a_new_clustered_directory_takes_part_also_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let start = check(dir.path(), NODES).unwrap();
        // The stores of its first run do not make it an old directory.
        std::fs::write(dir.path().join("journal.jsonl"), "").unwrap();
        let again = check(dir.path(), NODES).unwrap();
        assert_eq!(start.settings.directory_id, again.settings.directory_id);
    }

    #[test]
    fn an_existing_directory_gets_no_layout() {
        for old in [
            "journal.jsonl",
            "journal.p1.jsonl",
            "read-model.sqlite",
            "raft",
        ] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(old), "").unwrap();
            assert!(check(dir.path(), NODES).is_none(), "{old}");
            // Nor at the next start, when it has an identity.
            assert!(check(dir.path(), NODES).is_none(), "{old}");
            assert!(!dir.path().join(LAYOUT_FILE).exists());
        }
    }

    #[test]
    fn a_single_node_has_no_layout() {
        let dir = tempfile::tempdir().unwrap();
        assert!(check(dir.path(), None).is_none());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn an_unreadable_layout_refuses_the_start() {
        let dir = tempfile::tempdir().unwrap();
        check(dir.path(), NODES).unwrap();
        std::fs::write(dir.path().join(LAYOUT_FILE), "{").unwrap();
        let e = check_data_dirs(
            dir.path(),
            &[],
            &[],
            &topology(NODES),
            ReplicationMode::Quorum,
        );
        assert!(e.err().unwrap().contains("cannot read the cluster layout"));
    }
}
