//! Which history store this node uses, and what that means for its history
//! (#4595, ADR 0075 section 2): per node or shared, and where it is incomplete.

use nanobpmn_read_model::history::Placement;
use nanobpmn_read_model::history::sqlite::SqliteHistory;

use crate::{ServerImpl, refuse_to_start};

pub(crate) const STORE_ENV: &str = "NANOBPMN_HISTORY_STORE";

/// Where the configured store keeps the history. Only the embedded store is
/// built in so far, and an unknown one is an error.
pub(crate) fn placement(value: Option<&str>) -> Result<Placement, String> {
    match value.map(str::trim).filter(|v| !v.is_empty()) {
        None | Some("sqlite") => Ok(SqliteHistory::PLACEMENT),
        Some("postgres") => Err(format!(
            "{STORE_ENV}=postgres: this release has no PostgreSQL history store; use sqlite"
        )),
        Some(other) => Err(format!(
            "{STORE_ENV}={other} is not a history store; use sqlite"
        )),
    }
}

/// [`placement`] of this node. Stops the start when there is none.
pub(crate) fn placement_from_env() -> Placement {
    placement(std::env::var(STORE_ENV).ok().as_deref()).unwrap_or_else(|e| refuse_to_start(&e))
}

/// What a cluster's operator has to know. `every_voter`: each voter keeps the
/// history of its partitions, not only their owner.
fn statement(placement: Placement, every_voter: bool) -> &'static str {
    match (placement, every_voter) {
        (Placement::Shared, _) => "History is stored in one database that all nodes share.",
        (Placement::PerNode, true) => {
            "History is stored on every node. Each node needs disk space for all of it."
        }
        (Placement::PerNode, false) => {
            "History is stored per node: only a partition's owner has the history of that \
             partition. While that node is away its history cannot be searched, and if its disk is \
             lost so is the history. NANOBPMN_READ_MODEL_REPLICAS=voters keeps it on every node."
        }
    }
}

impl ServerImpl {
    /// The partitions whose history on this node misses something. Waits for
    /// the stores.
    fn incomplete_history_blocking(&self) -> Vec<u64> {
        let voter = self.voter_reads.as_ref();
        let view = voter.map_or(&self.store, |v| v.view());
        let mut out: Vec<u64> = view
            .shards()
            .into_iter()
            .filter(|(p, store)| {
                voter.is_some_and(|v| v.misses_entries(*p))
                    || store.history_incomplete().unwrap_or(true)
            })
            .map(|(p, _)| p)
            .collect();
        out.sort_unstable();
        out
    }

    pub(crate) async fn incomplete_history(&self) -> Vec<u64> {
        let server = self.clone();
        tokio::task::spawn_blocking(move || server.incomplete_history_blocking())
            .await
            .unwrap_or_default()
    }

    /// Says once, at the start of a cluster's node, where the history is and
    /// what is missing from it here.
    pub(crate) async fn log_history_placement(&self) {
        let topology = self.engine.topology();
        if !topology.is_single_node() {
            let placement = placement_from_env();
            tracing::info!("{}", statement(placement, self.voter_reads.is_some()));
        }
        let incomplete = self.incomplete_history().await;
        if !incomplete.is_empty() {
            tracing::warn!(
                "The history on this node is incomplete for partitions {incomplete:?}. \
                 GET /health lists them as incompleteHistoryPartitions until it is complete."
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_known_store_starts() {
        for ok in [None, Some(""), Some(" sqlite ")] {
            assert_eq!(placement(ok), Ok(Placement::PerNode));
        }
        for bad in ["postgres", "mysql", "SQLite"] {
            assert!(placement(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn history_of_one_node_is_never_called_shared() {
        for every_voter in [false, true] {
            let said = statement(Placement::PerNode, every_voter);
            assert!(said.contains("node") && !said.contains("share"), "{said}");
        }
        assert!(statement(Placement::PerNode, true).contains("disk space for all of it"));
    }
}
