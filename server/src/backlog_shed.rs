//! `ServerImpl` glue of the active-backlog caps (#4353), kept out of `main.rs`:
//! the credit servo's setpoint, the post-credit shed cap and the shed message.
//! The cap decision itself lives in [`crate::backlog_cap`].

use std::sync::atomic::Ordering;

use crate::{NOMINAL_ACTIVE_BYTES, ServerImpl, ShedProbe, backlog_cap};

impl ServerImpl {
    /// Recomputes the servo setpoint from the live latency + memory signals and
    /// stores it in [`Self::effective_backlog_cap`]. Called each ~1 Hz monitor tick.
    /// Returns the setpoint and the term that bound it (`None` = no setpoint). This
    /// is the single throttle the whole system converges on:
    ///
    /// * `latency_cap` = the backlog governor's live output (the latency knee). Only
    ///   participates in `SlaMode::Latency`; admission mode prefers admitting over
    ///   bounding latency, so there the servo paces on memory alone.
    /// * `memory_cap` = the current backlog plus the number of additional nominal
    ///   active instances that fit in the remaining memory headroom before the
    ///   resident watermark. As RAM fills this shrinks toward the current backlog.
    ///   The servo compares the active-instance backlog against the setpoint, so
    ///   that is the count passed here.
    ///
    /// Keeping the setpoint separate from the shed cap is what stops the servo and
    /// the shed from colliding (the collision that caused the goodput collapse):
    /// * **servo setpoint** = `min(latency_cap, memory_cap, recovery_cap)` clamped to
    ///   `[floor, ceiling]` — the completion-paced credit servo bands against this,
    ///   so it owns the latency operating band.
    /// * **shed cap** ([`Self::backlog_shed_cap`]) = `memory_cap` alone, clamped — the
    ///   post-credit shed fires against this. Because it excludes the (low, latency-pinned) latency term it
    ///   sits *above* the servo's burst envelope, so the shed only bites when memory
    ///   is genuinely filling or a burst bypassed the credit window — never inside
    ///   the servo's normal operating range.
    ///
    /// With the backlog cap off there is no shed cap, and the setpoint is the live
    /// recovery clamp if any (else the servo uses its absolute band).
    pub(crate) fn refresh_effective_backlog_cap(
        &self,
        active_backlog: i64,
    ) -> Option<backlog_cap::BacklogCap> {
        let latency_cap = self.backlog_cap.load(Ordering::Relaxed);
        // The recovery throttle's cap (0 = no clamp) is honoured in *both* SLA modes
        // and even when the general backlog cap is off — it is a recovery liveness
        // rail, not a latency policy.
        let recovery_cap = self.recovery_backlog_cap.load(Ordering::Relaxed);
        let setpoint = backlog_cap::resolve(backlog_cap::BacklogCapInputs {
            latency: (self.sla_mode.get().sheds_for_latency() && latency_cap > 0)
                .then_some(latency_cap),
            recovery: (recovery_cap > 0).then_some(recovery_cap),
            ..self.memory_backlog_cap_inputs(
                active_backlog.max(0) as usize,
                self.mem_pressure_bytes.load(Ordering::Relaxed),
            )
        });
        self.effective_backlog_cap
            .store(setpoint.map_or(0, |c| c.cap), Ordering::Relaxed);
        setpoint
    }

    /// The configured bounds plus the memory backstop for `count`, shared by the
    /// setpoint and the shed cap. `count` must be the quantity the resulting cap is
    /// compared against (#4353).
    fn memory_backlog_cap_inputs(
        &self,
        count: usize,
        resident: u64,
    ) -> backlog_cap::BacklogCapInputs {
        backlog_cap::BacklogCapInputs {
            auto: self.backlog_gov.is_some(),
            floor: self.backlog_cap_floor,
            ceiling: self.backlog_cap_ceiling,
            latency: None,
            memory: backlog_cap::memory_backstop(
                count,
                self.mem_watermark_bytes,
                resident,
                NOMINAL_ACTIVE_BYTES,
            ),
            recovery: None,
        }
    }

    /// The cap at which a backlog of `count` (runnable jobs, or queued creates) is
    /// shed, and the term that bound it; `None` when the backlog cap is off. It is
    /// the configured ceiling, or the memory backstop once resident memory reaches
    /// the watermark, so it sits above the completion-paced credit servo's operating
    /// band and never collides with it. Derived per count at the decision, never
    /// cached, so both sides are always the same quantity (#4353).
    pub(crate) fn backlog_shed_cap(
        &self,
        count: usize,
        resident: u64,
    ) -> Option<backlog_cap::BacklogCap> {
        backlog_cap::resolve(self.memory_backlog_cap_inputs(count, resident))
    }

    /// Whether the active-backlog shed rail is armed: a ceiling is configured and
    /// the SLA mode sheds for latency. The one predicate both the admission
    /// decision and the published `backlog_shed` gauge read, so the gauge never
    /// shows a threshold admission does not enforce (#4353).
    pub(crate) fn backlog_rail_armed(&self) -> bool {
        self.backlog_cap_ceiling > 0 && self.sla_mode.get().sheds_for_latency()
    }

    /// The shed cap to publish: [`Self::backlog_shed_cap`] when the rail is armed,
    /// else `None`.
    pub(crate) fn published_backlog_shed_cap(
        &self,
        count: usize,
        resident: u64,
    ) -> Option<backlog_cap::BacklogCap> {
        if self.backlog_rail_armed() {
            self.backlog_shed_cap(count, resident)
        } else {
            None
        }
    }

    /// The shed caps to publish, one per backlog the rail compares, each derived
    /// from its own count: `shed` for runnable jobs, `create_shed` for queued
    /// creates. The memory backstop depends on the count, so a single gauge would
    /// misreport the threshold that rejected the other backlog (#4353).
    pub(crate) fn published_backlog_shed_caps(
        &self,
        runnable: usize,
        create_queue: usize,
        resident: u64,
    ) -> [(&'static str, &'static str, Option<backlog_cap::BacklogCap>); 2] {
        [
            (
                "shed",
                "backlog_shed",
                self.published_backlog_shed_cap(runnable, resident),
            ),
            (
                "create_shed",
                "create_backlog_shed",
                self.published_backlog_shed_cap(create_queue, resident),
            ),
        ]
    }

    /// Evaluates the active-backlog rail for one `count`: the shed message (naming
    /// the binding term) when it is at or above its cap, else `None`.
    pub(crate) fn backlog_shed(
        &self,
        probe: ShedProbe,
        reason: &str,
        what: impl FnOnce() -> String,
        count: usize,
        resident: u64,
    ) -> Option<String> {
        let shed = self
            .backlog_shed_cap(count, resident)
            .filter(|c| count >= c.cap)?;
        probe.record(reason);
        crate::metrics::record_admission_backlog_shed(reason, shed.term.label(), probe.label());
        Some(format!(
            "Admission control: {} at or above the active-backlog cap of {}.{}",
            what(),
            shed.cap,
            self.backlog_cap_explainer(shed.term, resident)
        ))
    }

    /// Trailing sentence for an active-backlog / create-backlog shed message that
    /// explains *why* the cap is what it is — so an operator isn't left staring at
    /// a shed threshold they never configured, or tuning a setting that is not the
    /// one shedding. `term` is the binding term [`backlog_cap::resolve`] returned
    /// with the cap, and `resident` the memory sample it was derived from.
    pub(crate) fn backlog_cap_explainer(
        &self,
        term: backlog_cap::BacklogCapTerm,
        resident: u64,
    ) -> String {
        match term {
            backlog_cap::BacklogCapTerm::Fixed => {
                " This is a fixed cap (NANOBPMN_ADMISSION_MAX_BACKLOG); \
                 raise it, or set NANOBPMN_SLA_MODE=admission to accept latency \
                 instead of shedding. Retry after a backoff."
                    .to_string()
            }
            backlog_cap::BacklogCapTerm::Auto => {
                let live = self.backlog_gov.as_ref().map_or_else(String::new, |gov| {
                    let obs = gov.obs();
                    format!(
                        " (floor {}, ceiling {} runnable jobs; engine actor saturation \
                         ρ {:.2} vs target {:.2}, backlog trend {:+}/s)",
                        gov.floor(),
                        gov.ceiling(),
                        obs.rho_permille.load(Ordering::Relaxed) as f64 / 1000.0,
                        obs.rho_target_permille.load(Ordering::Relaxed) as f64 / 1000.0,
                        obs.growth_per_s.load(Ordering::Relaxed),
                    )
                });
                format!(
                    " This cap is set by the auto-tuned active-backlog governor{live}. Retry \
                     after a backoff, set NANOBPMN_ADMISSION_MAX_BACKLOG for a fixed cap, or \
                     NANOBPMN_SLA_MODE=admission to accept latency instead of shedding."
                )
            }
            backlog_cap::BacklogCapTerm::Memory => format!(
                " This is the memory backstop, not the configured backlog cap: resident \
                 memory is {} MiB against a watermark of {} MiB. Raising \
                 NANOBPMN_ADMISSION_MAX_BACKLOG has no effect; let the backlog drain, or \
                 raise the watermark (NANOBPMN_MEM_WATERMARK_MB) if the host has memory to \
                 spare. Retry after a backoff.",
                resident / (1024 * 1024),
                self.mem_watermark_bytes / (1024 * 1024),
            ),
            backlog_cap::BacklogCapTerm::Recovery => {
                " This is the recovery clamp (NANOBPMN_RECOVERY_THROTTLE): the Raft-log \
                 disk is saturated while this node recovers, and the clamp lifts when \
                 recovery completes. Retry after a backoff."
                    .to_string()
            }
        }
    }
}
