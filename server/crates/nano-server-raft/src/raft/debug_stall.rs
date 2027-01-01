//! Debug hook: a hosted member's Raft core stalls while the rest of the
//! process, its peer links included, keeps running (#4834).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak, mpsc};
use std::time::Duration;

use super::RaftPartition;

/// Names a file that lists partition ids, separated by whitespace. While a
/// partition is listed, the Raft core of the member this node hosts for it
/// handles nothing: inbound RPCs queue behind it, as behind a core stuck on a
/// slow disk. The upgrade harness writes and removes the file. Unset by
/// default; never set it in production.
pub const DEBUG_STALL_CORE_ENV: &str = "NANOBPMN_DEBUG_STALL_RAFT_CORE";

/// The log lines written once a core is stalled and once it runs again,
/// followed by ` partition=<id>`. The harness waits on them.
pub const DEBUG_CORE_STALLED_LINE: &str = "debug: raft core stalled";
pub const DEBUG_CORE_RELEASED_LINE: &str = "debug: raft core released";

const POLL: Duration = Duration::from_millis(20);

/// Watches the file of [`DEBUG_STALL_CORE_ENV`] for `part`. A no-op when the
/// variable is unset.
pub(super) fn watch(part: &Arc<RaftPartition>) {
    if let Some(file) = std::env::var_os(DEBUG_STALL_CORE_ENV).filter(|f| !f.is_empty()) {
        watch_file(part, file.into());
    }
}

fn watch_file(part: &Arc<RaftPartition>, file: PathBuf) {
    let partition = part.partition_id;
    let part = Arc::downgrade(part);
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        while let Some(released) = poll(&part, &file, &runtime) {
            // Also ends when the core shut down and dropped the request.
            if released.is_some_and(|r| r.recv().is_ok()) {
                tracing::warn!(target: super::LOG_TARGET, "{DEBUG_CORE_RELEASED_LINE} partition={partition}");
            }
            std::thread::sleep(POLL);
        }
    });
}

/// One look at `file`: `None` once the member is gone, otherwise the release
/// signal of the stall it started, if any.
fn poll(
    part: &Weak<RaftPartition>,
    file: &Path,
    runtime: &tokio::runtime::Handle,
) -> Option<Option<mpsc::Receiver<()>>> {
    let part = part.upgrade()?;
    let partition = part.partition_id;
    if !lists(file, partition) {
        return Some(None);
    }
    let (release, released) = mpsc::channel();
    let file = file.to_path_buf();
    let request = part.raft.external_request(move |_| {
        tracing::warn!(target: super::LOG_TARGET, "{DEBUG_CORE_STALLED_LINE} partition={partition}");
        // Hands the worker's other tasks over, so only the core stalls.
        tokio::task::block_in_place(|| {
            while lists(&file, partition) {
                std::thread::sleep(POLL);
            }
        });
        let _ = release.send(());
    });
    // A core that already shut down drops the request, which ends the stall.
    let _ = runtime.block_on(request);
    Some(Some(released))
}

fn lists(file: &Path, partition: u64) -> bool {
    std::fs::read_to_string(file)
        .is_ok_and(|ids| ids.split_whitespace().any(|id| id.parse() == Ok(partition)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deepthi::DeepthiHandle;
    use crate::journal::Journal;

    /// The core handles nothing while its partition is listed, whatever else
    /// is listed, and runs again once it is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_listed_partitions_core_stalls_until_it_is_unlisted() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(3), 0, None);
        let part = RaftPartition::bootstrap_single(0, 3, "http://self".into(), engine)
            .await
            .expect("bootstrap single-voter raft");
        let part = Arc::new(part);
        part.raft
            .wait(Some(Duration::from_secs(10)))
            .state(openraft::ServerState::Leader, "elected")
            .await
            .expect("the single voter leads");
        let dir = tempfile::tempdir().expect("scratch directory");
        let file = dir.path().join("stalled");
        watch_file(&part, file.clone());

        std::fs::write(&file, "2 33").expect("list other partitions");
        tokio::time::sleep(POLL * 5).await;
        part.ensure_linearizable().await.expect("not listed");

        std::fs::write(&file, "2 3").expect("list the partition");
        // A check admitted before the watcher looked still succeeds; one that
        // gets no answer for this long waits on the stalled core.
        let patience = Duration::from_millis(500);
        tokio::time::timeout(Duration::from_secs(10), async {
            while tokio::time::timeout(patience, part.ensure_linearizable())
                .await
                .is_ok()
            {}
        })
        .await
        .expect("the core stalls");

        std::fs::remove_file(&file).expect("release the core");
        tokio::time::timeout(Duration::from_secs(10), part.ensure_linearizable())
            .await
            .expect("the core runs again")
            .expect("a healthy leader");
    }
}
