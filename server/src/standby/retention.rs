//! The history retention settings both sides of a go-live must share (#4339).
//!
//! Retention runs on the leader only, is not in the journal and comes from each
//! node's own configuration. A new leader with other settings would delete, on
//! its first pass, history the source kept, or keep what it deletes.

use crate::RetentionCfg;
use crate::archive_target::ArchiveTarget;

/// What a node's configuration says about retention. Where the archive is does
/// not count (two nodes may not share one directory), only which kind it is.
/// A budget derived from the disk is named as such: its size differs by host.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct RetentionSettings {
    /// With an age limit another name ([`AGED`]), not only another field: a
    /// source of a release without the limit ignores the field, but refuses a
    /// mode that is not its own.
    mode: String,
    /// `NANOBPMN_HISTORY_MAX_INSTANCES`, in the `fixed` mode.
    max_instances: Option<u64>,
    /// `NANOBPMN_HISTORY_RETENTION_MB`, in the modes that have a budget.
    budget_mb: Option<u64>,
    archive: Option<String>,
    /// `NANOBPMN_HISTORY_MAX_AGE`, in the modes that delete. Left out when not
    /// set, as a release without the setting sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_age_ms: Option<u64>,
}

const AGED: &str = "age-limited ";

impl RetentionSettings {
    /// This process's settings. An error says why no server starts with them.
    pub(super) fn configured() -> Result<Self, String> {
        // The mode does not depend on the budget's size.
        Ok(Self::of(
            &crate::retention_from_env(0),
            crate::configured_history_mb(),
            crate::split_history::max_age_ms()?,
        ))
    }

    fn of(cfg: &RetentionCfg, configured_mb: Option<u64>, max_age_ms: Option<u64>) -> Self {
        let (max_instances, budget_mb, archive) = match cfg {
            RetentionCfg::Off => (None, None, None),
            RetentionCfg::Fixed(cap) => (Some(*cap as u64), None, None),
            RetentionCfg::Drop { .. } => (None, configured_mb, None),
            RetentionCfg::Archive { target, .. } => {
                let kind = match target {
                    ArchiveTarget::Dir(_) => "directory",
                    ArchiveTarget::Exporter(_) => "nano-exporter",
                    ArchiveTarget::S3(_) => "object storage",
                };
                (None, configured_mb, Some(kind.to_string()))
            }
        };
        let max_age_ms = max_age_ms.filter(|_| *cfg != RetentionCfg::Off);
        let aged = if max_age_ms.is_some() { AGED } else { "" };
        Self {
            mode: format!("{aged}{}", cfg.mode_label()),
            max_instances,
            budget_mb,
            archive,
            max_age_ms,
        }
    }

    /// Refuses a standby whose settings are not the source's (`self`).
    pub(super) fn check(&self, standby: &Self) -> Result<(), String> {
        if self == standby {
            return Ok(());
        }
        Err(format!(
            "go-live refused: the history retention settings differ (source: {self}; standby: \
             {standby}); run `standby go-live` with the source's NANOBPMN_HISTORY_* settings and \
             change them after the switch"
        ))
    }
}

impl std::fmt::Display for RetentionSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.mode)?;
        if let Some(kind) = &self.archive {
            write!(f, " to {kind}")?;
        }
        if let Some(cap) = self.max_instances {
            write!(f, ", {cap} instances")?;
        }
        if let Some(ms) = self.max_age_ms {
            write!(f, ", at most {} s old", ms / 1000)?;
        }
        match self.budget_mb {
            Some(mb) => write!(f, ", {mb} MiB"),
            None if self.mode.ends_with("drop") || self.mode.ends_with("archive") => {
                f.write_str(", budget from the disk")
            }
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn archive(dir: &str) -> RetentionCfg {
        RetentionCfg::Archive {
            total_high_bytes: 1,
            target: ArchiveTarget::Dir(dir.into()),
        }
    }

    #[test]
    fn every_retention_setting_must_match_but_not_where_the_archive_is() {
        let aged = RetentionSettings::of;
        let of = |cfg: &RetentionCfg, mb| aged(cfg, mb, None);
        let drop = RetentionCfg::Drop {
            total_high_bytes: 1,
        };
        let distinct = [
            of(&RetentionCfg::Off, None),
            of(&RetentionCfg::Fixed(10), None),
            of(&RetentionCfg::Fixed(11), None),
            of(&drop, None),
            of(&drop, Some(5)),
            of(&drop, Some(6)),
            aged(&drop, None, Some(5_000)),
            aged(&drop, None, Some(6_000)),
            of(&archive("/a"), None),
            of(&archive("/a"), Some(5)),
            of(
                &RetentionCfg::Archive {
                    total_high_bytes: 1,
                    target: ArchiveTarget::Exporter("http://localhost/archive".into()),
                },
                None,
            ),
        ];
        for (i, a) in distinct.iter().enumerate() {
            for (j, b) in distinct.iter().enumerate() {
                assert_eq!(a.check(b).is_ok(), i == j, "{a} / {b}");
            }
        }
        assert_eq!(of(&archive("/a"), None), of(&archive("/b"), None));
        // A budget that the mode does not use is no difference.
        assert_eq!(aged(&RetentionCfg::Off, Some(5), Some(5)), distinct[0]);
        let why = distinct[0].check(&distinct[4]).unwrap_err();
        assert!(why.contains("source: off; standby: drop, 5 MiB"), "{why}");
        // A source without the age limit ignores the field, but not the mode.
        let mut sent = serde_json::to_value(&distinct[6]).unwrap();
        assert!(sent.as_object_mut().unwrap().remove("max_age_ms").is_some());
        let read: RetentionSettings = serde_json::from_value(sent).unwrap();
        let why = distinct[3].check(&read).unwrap_err();
        assert!(why.contains("standby: age-limited drop"), "{why}");
        // A release without the age limit sends and takes the same settings.
        let json = serde_json::to_string(&distinct[4]).unwrap();
        assert!(!json.contains("age"), "{json}");
        assert_eq!(
            serde_json::from_str::<RetentionSettings>(&json).unwrap(),
            distinct[4]
        );
    }
}
