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
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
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

/// `NANOBPMN_NODE_ID` as this node uses it. `Topology` reads an invalid value
/// as member 0. That must not be written down as this node's identity, nor
/// pass as a match for member 0's directory, so a clustered node refuses it.
fn configured_member(topology: &Topology, raw: Option<&str>) -> Result<u32, String> {
    let raw = raw.map(str::trim).filter(|v| !v.is_empty());
    if let Some(raw) = raw
        && !topology.is_single_node()
        && raw.parse::<u32>().ok() != Some(topology.node_id)
    {
        return Err(format!(
            "NANOBPMN_NODE_ID={raw} is not a member of this cluster: NANOBPMN_NODES lists {} \
             nodes, so the id must be a number from 0 to {}",
            topology.num_nodes(),
            topology.num_nodes().saturating_sub(1)
        ));
    }
    Ok(topology.node_id)
}

/// Checks the identity of the data directory `root` against the settings, and
/// writes it on a clustered node's first start. `raw_node_id` is
/// `NANOBPMN_NODE_ID`. An `Err` is the reason to refuse the start; nothing was
/// written then, unless the write itself failed.
pub(crate) fn check_or_record(
    root: &Path,
    topology: &Topology,
    raw_node_id: Option<&str>,
) -> Result<(), String> {
    let configured = configured_member(topology, raw_node_id)?;
    let stored = read(root)?;
    let clustered = !topology.is_single_node();
    match identity_at_start(stored.as_ref().map(|s| s.member_id), configured, clustered) {
        IdentityStart::Run => {
            if stored.is_some() {
                // A crash may have come between the rename and its sync.
                sync_dir(root).map_err(|e| {
                    format!("cannot sync the data directory {}: {e}", root.display())
                })?;
            }
            Ok(())
        }
        IdentityStart::Record => {
            let identity = StoredIdentity {
                format: FORMAT,
                cluster_id: initial_cluster_id(&topology.peers),
                member_id: configured,
                directory_id: Uuid::new_v4(),
            };
            let path = path(root);
            serde_json::to_vec_pretty(&identity)
                .map_err(std::io::Error::other)
                .and_then(|bytes| write_atomic(&path, &bytes))
                .map_err(|e| {
                    format!(
                        "cannot write the identity of this data directory ({}): {e}",
                        path.display()
                    )
                })?;
            tracing::info!(
                "recorded this data directory as member {} of cluster {} (directory {})",
                identity.member_id,
                identity.cluster_id,
                identity.directory_id
            );
            Ok(())
        }
        IdentityStart::RefuseOtherMember => {
            let member = stored.map_or(configured, |s| s.member_id);
            let setting = if clustered {
                format!("NANOBPMN_NODE_ID is {configured}")
            } else {
                format!("without other nodes in NANOBPMN_NODES this node is member {configured}")
            };
            Err(format!(
                "the data directory {} belongs to cluster member {member}, but {setting}. Start \
                 it with the NANOBPMN_NODES list of its cluster and NANOBPMN_NODE_ID={member}, or \
                 point NANOBPMN_DATA_DIR at the data directory of member {configured}",
                root.display()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topology(nodes: &str, id: &str) -> Topology {
        Topology::try_from_config(3, Some(nodes), Some(id), "", Some("3"))
            .unwrap_or_else(|(_, e)| panic!("{e}"))
    }

    const NODES: &str = "http://a.example.com,http://b.example.com,http://c.example.com";

    fn check(root: &Path, nodes: &str, id: &str) -> Result<(), String> {
        check_or_record(root, &topology(nodes, id), Some(id))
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
        let e = check_or_record(dir.path(), &Topology::single(3), Some("1")).unwrap_err();
        assert!(e.contains("this node is member 0"), "{e}");
        assert_eq!(std::fs::read(path(dir.path())).unwrap(), before);
    }

    #[test]
    fn an_invalid_node_id_is_never_recorded_as_member_0() {
        let dir = tempfile::tempdir().unwrap();
        for id in ["3", "-1", "one"] {
            let e = check(dir.path(), NODES, id).unwrap_err();
            assert!(e.contains("from 0 to 2"), "{e}");
        }
        assert_eq!(read(dir.path()).unwrap(), None);
        // Unset stays the documented default.
        check_or_record(dir.path(), &topology(NODES, ""), None).unwrap();
        assert_eq!(stored(dir.path()).member_id, 0);
    }

    #[test]
    fn a_single_node_gets_no_identity() {
        let dir = tempfile::tempdir().unwrap();
        check_or_record(dir.path(), &Topology::single(3), Some("0")).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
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
}
