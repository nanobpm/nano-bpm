//! The gauge of ended instances each partition replica keeps until the
//! projecting member has them in the read model (#4734).

use crate::*;

/// How long a scrape waits for the engines, all together.
const READ_BOUND: std::time::Duration = std::time::Duration::from_millis(200);

impl ServerImpl {
    /// Renders the gauge for the replicas this node hosts. A partition whose
    /// engine does not answer in time has no sample in this scrape.
    pub(crate) async fn awaiting_projection_metrics(&self) -> String {
        let reads = (0..self.engine.topology().num_partitions).filter_map(|p| {
            let handle = self.engine_handle_for(p)?;
            Some(async move {
                let pending = crate::store_read::within(
                    READ_BOUND,
                    handle.try_with(|journal| journal.awaiting_projection()),
                )
                .await;
                Some((p, pending.ok()???))
            })
        });
        let rows: Vec<(u64, usize)> = futures_util::future::join_all(reads)
            .await
            .into_iter()
            .flatten()
            .collect();
        render(&rows)
    }
}

fn render(rows: &[(u64, usize)]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    if rows.is_empty() {
        return out;
    }
    out.push_str(
        "# HELP nanobpm_instances_awaiting_projection Ended process instances this replica \
         keeps until they are projected into the read model, per partition (computed on \
         scrape).\n\
         # TYPE nanobpm_instances_awaiting_projection gauge\n",
    );
    for (partition, pending) in rows {
        let _ = writeln!(
            out,
            "nanobpm_instances_awaiting_projection{{partition=\"{partition}\"}} {pending}"
        );
    }
    out
}
