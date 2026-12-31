//! The identity file of a clustered node's data directory (#4713, ADR 0076
//! section 2): `<data_dir>/node-identity.json`.
//!
//! A clustered node writes it on its first start, before it opens any other
//! file, and refuses to start when `NANOBPMN_NODE_ID` names another member.
//! The decision is the kernel [`identity_at_start`]; this module gathers its
//! inputs and does the I/O.
//!
//! An unreadable file refuses the start. Writing a new one instead would give
//! the directory a new id, which is how an emptied directory looks.

use std::path::{Path, PathBuf};

use nano_server_runtime::cluster::Topology;
use nano_server_runtime::node_identity::{IdentityStart, identity_at_start};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::promoted_lineage::{sync_dir, write_atomic};

const FILE: &str = "node-identity.json";
/// The only file format this release reads and writes.
const FORMAT: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredIdentity {
    format: u32,
    cluster_id: Uuid,
    member_id: u32,
    directory_id: Uuid,
    /// Whether this directory has a cluster layout file, so that a lost one is
    /// noticed. A release that does not know the field ignores it.
    #[serde(default)]
    layout_file: bool,
    /// Whether the cluster starts from one node and grows (#4337). Until the
    /// layout is stored, only this keeps the settings of an ordinary cluster or
    /// of a single node from placing the data elsewhere.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    growing: bool,
}

fn path(root: &Path) -> PathBuf {
    root.join(FILE)
}

/// The cluster id for a first start: derived from `NANOBPMN_NODES`, so members
/// started with the same list agree on it without talking to each other. It is
/// only the initial value. The stored one is never compared with the settings,
/// because the list changes when a member moves.
fn initial_cluster_id(peers: &[String]) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"nanobpm-cluster-id-v1");
    for peer in peers {
        hash.update(b"\n");
        hash.update(peer.as_bytes());
    }
    let digest = hash.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(id)
}

/// The stored identity, or `None` when the directory has none.
fn read(root: &Path) -> Result<Option<StoredIdentity>, String> {
    let path = path(root);
    let unusable = |e: &dyn std::fmt::Display| {
        format!(
            "cannot read the identity of this data directory ({}): {e}. Do not delete the file: \
             restore it from a backup of this node",
            path.display()
        )
    };
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        // Also the answer for a symlink whose target is gone, for example on an
        // unmounted disk. Only a missing entry means there is no identity.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return match std::fs::symlink_metadata(&path) {
                Err(entry) if entry.kind() == std::io::ErrorKind::NotFound => Ok(None),
                _ => Err(unusable(&e)),
            };
        }
        Err(e) => return Err(unusable(&e)),
    };
    // The format first: a later one may have other fields.
    #[derive(serde::Deserialize)]
    struct Header {
        format: u32,
    }
    let header: Header = serde_json::from_slice(&bytes).map_err(|e| unusable(&e))?;
    if header.format != FORMAT {
        return Err(format!(
            "{} has format {}, but this release reads only format {FORMAT}. Start this node with \
             the release that wrote it",
            path.display(),
            header.format
        ));
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| unusable(&e))
}

/// Replaces the identity in `root`, durably.
fn write(root: &Path, identity: &StoredIdentity) -> Result<(), String> {
    let path = path(root);
    serde_json::to_vec_pretty(identity)
        .map_err(std::io::Error::other)
        .and_then(|bytes| write_atomic(&path, &bytes))
        .map_err(|e| {
            format!(
                "cannot write the identity of this data directory ({}): {e}",
                path.display()
            )
        })
}

/// The identity in `dir`, if it has one. An `Err` is the reason to refuse the
/// start: `dir` belongs to another member, or its identity is unreadable.
fn checked(dir: &Path, topology: &Topology) -> Result<Option<StoredIdentity>, String> {
    let configured = topology.node_id;
    let clustered = !topology.is_single_node();
    let identity = read(dir)?;
    let stored = identity.as_ref().map(|s| s.member_id);
    match identity_at_start(stored, configured, clustered) {
        IdentityStart::Run | IdentityStart::Record => Ok(identity),
        IdentityStart::RefuseOtherMember => {
            let member = stored.unwrap_or(configured);
            let setting = if clustered {
                format!("NANOBPMN_NODE_ID is {configured}")
            } else {
                format!("without other nodes in NANOBPMN_NODES this node is member {configured}")
            };
            Err(format!(
                "the data directory {} belongs to cluster member {member}, but {setting}. Start \
                 it with the NANOBPMN_NODES list of its cluster and NANOBPMN_NODE_ID={member}, or \
                 point NANOBPMN_DATA_DIR (or NANOBPMN_JOURNAL and NANOBPMN_READ_DB) at the data \
                 directory of member {configured}",
                dir.display()
            ))
        }
    }
}

/// The cluster id and the directory id stored in `root`, if it has an identity.
pub(crate) fn cluster_and_directory(root: &Path) -> Result<Option<(String, String)>, String> {
    Ok(read(root)?.map(|s| (s.cluster_id.to_string(), s.directory_id.to_string())))
}

/// Whether the directory `root` is from a cluster that grows from one node.
/// `None` without an identity.
pub(crate) fn is_growing(root: &Path) -> Result<Option<bool>, String> {
    Ok(read(root)?.map(|s| s.growing))
}

/// Whether the directory `root` must have a cluster layout file.
pub(crate) fn has_layout_file(root: &Path) -> Result<bool, String> {
    Ok(read(root)?.is_some_and(|s| s.layout_file))
}

/// Checks the identity of the data directory `root` against the settings, and
/// writes it on a clustered node's first start. `dirs` are all directories the
/// node opens store files in ([`crate::serving_lock_dirs`]): `NANOBPMN_READ_DB`
/// or a symlink can put one in another member's directory, so each is checked.
/// Only `root` gets an identity, so another directory without one is accepted.
///
/// `topology` must come from valid settings ([`ClusterSettings::try_from_config`](nano_server_runtime::cluster::ClusterSettings::try_from_config))
/// or from a layout, so
/// that its node id is the configured one. An `Err` is the reason to refuse the
/// start; nothing was written then, unless the write itself failed.
/// `growing` is recorded with a new identity.
/// `create_layout_file` runs after the checks when the directory of a clustered
/// node is not known to have a layout file, before that is recorded. It gets the
/// directory id, which is on disk by then: a crash in between leaves no layout
/// file without the identity it belongs to.
pub(crate) fn check_or_record(
    root: &Path,
    dirs: &[PathBuf],
    topology: &Topology,
    growing: bool,
    create_layout_file: impl FnOnce(&str) -> Result<(), String>,
) -> Result<(), String> {
    let stored = checked(root, topology)?;
    for dir in dirs {
        checked(dir, topology)?;
    }
    if topology.is_single_node() || stored.as_ref().is_some_and(|s| s.layout_file) {
        // A crash may have come between the rename and its sync.
        return sync_dir(root)
            .map_err(|e| format!("cannot sync the data directory {}: {e}", root.display()));
    }
    let mut identity = match stored {
        Some(identity) => identity,
        None => {
            let identity = StoredIdentity {
                format: FORMAT,
                cluster_id: initial_cluster_id(&topology.peers),
                member_id: topology.node_id,
                directory_id: Uuid::new_v4(),
                layout_file: false,
                growing,
            };
            write(root, &identity)?;
            identity
        }
    };
    create_layout_file(&identity.directory_id.to_string())?;
    identity.layout_file = true;
    write(root, &identity)?;
    tracing::info!(
        "recorded this data directory as member {} of cluster {} (directory {})",
        identity.member_id,
        identity.cluster_id,
        identity.directory_id
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use nano_server_runtime::cluster::ClusterSettings;

    use super::*;

    fn topology(nodes: &str, id: &str) -> Topology {
        ClusterSettings::try_from_config(3, Some(nodes), Some(id), "", Some("3"))
            .map(Topology::genesis)
            .unwrap_or_else(|(_, e)| panic!("{e}"))
    }

    const NODES: &str = "http://a.example.com,http://b.example.com,http://c.example.com";

    fn check(root: &Path, nodes: &str, id: &str) -> Result<(), String> {
        check_or_record(
            root,
            &[root.to_path_buf()],
            &topology(nodes, id),
            false,
            |_| Ok(()),
        )
    }

    fn stored(root: &Path) -> StoredIdentity {
        read(root).unwrap().unwrap()
    }

    #[test]
    fn the_first_start_records_and_later_ones_keep_the_identity() {
        let dir = tempfile::tempdir().unwrap();
        check(dir.path(), NODES, "1").unwrap();
        let first = stored(dir.path());
        assert_eq!(first.member_id, 1);
        // A moved member changes the list, never the identity.
        check(
            dir.path(),
            "http://a.example.com,http://b.example.com,http://d.example.com",
            "1",
        )
        .unwrap();
        assert_eq!(stored(dir.path()), first);
    }

    /// The identity of a release without layouts keeps its ids and gains the
    /// flag, once.
    #[test]
    fn an_older_identity_learns_of_the_layout_file() {
        let dir = tempfile::tempdir().unwrap();
        check(dir.path(), NODES, "1").unwrap();
        let first = stored(dir.path());
        let mut old = serde_json::to_value(&first).unwrap();
        old.as_object_mut().unwrap().remove("layoutFile");
        std::fs::write(path(dir.path()), old.to_string()).unwrap();
        assert!(!has_layout_file(dir.path()).unwrap());
        let mut created = 0;
        for _ in 0..2 {
            check_or_record(dir.path(), &[], &topology(NODES, "1"), false, |_| {
                created += 1;
                Ok(())
            })
            .unwrap();
        }
        assert_eq!((created, stored(dir.path())), (1, first));
    }

    /// A crash or an error between the two files keeps the directory id, so that
    /// a layout file made for it still belongs to it.
    #[test]
    fn an_interrupted_first_start_keeps_the_directory_id() {
        let dir = tempfile::tempdir().unwrap();
        let mut ids = Vec::new();
        for result in [Err("stopped".to_string()), Ok(())] {
            let interrupted = result.is_err();
            let done = check_or_record(dir.path(), &[], &topology(NODES, "1"), false, |id| {
                assert_eq!(stored(dir.path()).directory_id.to_string(), id);
                ids.push(id.to_string());
                result
            });
            assert_eq!(done.is_err(), interrupted);
            assert_eq!(has_layout_file(dir.path()).unwrap(), !interrupted);
        }
        assert_eq!(ids[0], ids[1]);
    }

    #[test]
    fn members_agree_on_the_cluster_and_differ_in_the_directory() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        check(a.path(), NODES, "0").unwrap();
        check(b.path(), NODES, "1").unwrap();
        let (a, b) = (stored(a.path()), stored(b.path()));
        assert_eq!(a.cluster_id, b.cluster_id);
        assert_ne!(a.directory_id, b.directory_id);
    }

    #[test]
    fn another_member_is_refused_and_the_file_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        check(dir.path(), NODES, "1").unwrap();
        let before = std::fs::read(path(dir.path())).unwrap();
        let e = check(dir.path(), NODES, "2").unwrap_err();
        assert!(e.contains("belongs to cluster member 1"), "{e}");
        assert!(e.contains("NANOBPMN_NODE_ID is 2"), "{e}");
        // Without peers the node would run as member 0.
        let e =
            check_or_record(dir.path(), &[], &Topology::single(3), false, |_| Ok(())).unwrap_err();
        assert!(e.contains("this node is member 0"), "{e}");
        assert_eq!(std::fs::read(path(dir.path())).unwrap(), before);
    }

    #[test]
    fn a_single_node_gets_no_identity() {
        let dir = tempfile::tempdir().unwrap();
        check_or_record(dir.path(), &[], &Topology::single(3), false, |_| Ok(())).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    /// A store file outside the data directory, for example `NANOBPMN_READ_DB`,
    /// may lie in another member's directory.
    #[test]
    fn every_store_directory_is_checked_and_only_the_root_records() {
        let (root, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let dirs = [root.path().to_path_buf(), other.path().to_path_buf()];
        let files = |dir: &Path| std::fs::read_dir(dir).unwrap().count();

        check(other.path(), NODES, "1").unwrap();
        let e = check_or_record(root.path(), &dirs, &topology(NODES, "2"), false, |_| Ok(()))
            .unwrap_err();
        assert!(e.contains("belongs to cluster member 1"), "{e}");
        assert!(e.contains(&other.path().display().to_string()), "{e}");
        let e = check_or_record(root.path(), &dirs, &Topology::single(3), false, |_| Ok(()))
            .unwrap_err();
        assert!(e.contains("this node is member 0"), "{e}");
        std::fs::write(path(other.path()), "{").unwrap();
        check_or_record(root.path(), &dirs, &topology(NODES, "2"), false, |_| Ok(())).unwrap_err();
        assert_eq!(files(root.path()), 0, "a refused start records nothing");

        // A directory without an identity is accepted, and gets none.
        std::fs::remove_file(path(other.path())).unwrap();
        check_or_record(root.path(), &dirs, &topology(NODES, "2"), false, |_| Ok(())).unwrap();
        assert_eq!(stored(root.path()).member_id, 2);
        assert_eq!(files(other.path()), 0);
    }

    #[test]
    fn an_unreadable_identity_is_refused_and_not_replaced() {
        let dir = tempfile::tempdir().unwrap();
        for bad in ["", "{", r#"{"format":1}"#, r#"{"format":2,"x":0}"#] {
            std::fs::write(path(dir.path()), bad).unwrap();
            check(dir.path(), NODES, "1").unwrap_err();
            assert_eq!(std::fs::read_to_string(path(dir.path())).unwrap(), bad);
        }
    }

    /// An entry whose target is gone is not an absent identity.
    #[cfg(unix)]
    #[test]
    fn a_dangling_identity_symlink_is_refused_and_not_replaced() {
        let (dir, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let target = store.path().join("identity.json");
        std::os::unix::fs::symlink(&target, path(dir.path())).unwrap();
        let e = check(dir.path(), NODES, "1").unwrap_err();
        assert!(e.contains("cannot read the identity"), "{e}");
        assert_eq!(std::fs::read_link(path(dir.path())).unwrap(), target);
        assert!(!target.exists());
    }
}
