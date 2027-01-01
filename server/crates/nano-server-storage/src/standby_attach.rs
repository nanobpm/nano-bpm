//! The standby attach handshake (ADR 0074 sections 1 and 3, issue #4330).
//!
//! A standby attaches to a running single-node source over the source's
//! internal cluster listener. Before any byte of the base copy moves, the two
//! sides exchange an [`AttachInfo`] and the standby decides with
//! [`check_attach`] whether it can follow the source. The check is a pure
//! function of the two descriptions, so every refusal is unit-tested without
//! a network.
//!
//! The rules (ADR 0074 section 1, "a checked release window"):
//!
//! - the protocol versions agree;
//! - the source release is not newer than the standby's (downgrade is not
//!   supported this way);
//! - the source's snapshot format is not newer than the standby's;
//! - every model capability the source knows, the standby knows;
//! - the replication-relevant settings agree: partition count, durability
//!   tier, lean snapshots, journal compression and the journal layout.
//!
//! The cluster secret is checked by the source before it answers at all (an
//! attach to a source without a secret is refused there, see
//! [`SECRET_REQUIRED`]).

use serde::{Deserialize, Serialize};

/// The version of the attach protocol this build speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// The refusal text a source without a configured cluster secret answers with.
pub const SECRET_REQUIRED: &str = "standby attach refused: the source has no cluster secret \
configured (set NANOBPMN_CLUSTER_SECRET on both the source and the standby)";

/// The refusal text for a missing or wrong cluster secret.
pub const SECRET_REJECTED: &str =
    "standby attach refused: missing or wrong cluster secret (it must match the source's)";

/// One side's description of itself, exchanged at attach.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachInfo {
    /// [`PROTOCOL_VERSION`] of the sender.
    pub protocol: u32,
    /// The release (`major.minor.patch`, optional `-suffix`).
    pub release: String,
    /// The engine snapshot format the sender writes (and the newest it reads).
    pub snapshot_format: u32,
    /// The model capabilities the sender knows (`MODEL_CAPABILITIES`).
    pub model_capabilities: Vec<String>,
    /// `NANOBPMN_PARTITIONS`.
    pub partitions: u32,
    /// `NANOBPMN_DURABILITY` (`sync` or `async`).
    pub durability: String,
    /// `NANOBPMN_LEAN_SNAPSHOT`.
    pub lean_snapshots: bool,
    /// `NANOBPMN_JOURNAL_COMPRESS`.
    pub journal_compression: bool,
    /// The segmented journal layout (`NANOBPMN_JOURNAL_SEGMENTED`).
    pub segmented: bool,
    /// Whether secret resolution is enabled (reported, not compared: stored
    /// secrets live in the environment and are not moved).
    #[serde(default)]
    pub secret_resolution: bool,
}

/// Why an attach is refused. Every variant's message names both values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachRefusal {
    Protocol {
        source: u32,
        standby: u32,
    },
    UnparsableRelease(String),
    SourceNewer {
        source: String,
        standby: String,
    },
    SnapshotFormatNewer {
        source: u32,
        standby: u32,
    },
    MissingCapabilities(Vec<String>),
    Setting {
        name: &'static str,
        source: String,
        standby: String,
    },
}

impl std::fmt::Display for AttachRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "standby attach refused: ")?;
        match self {
            Self::Protocol { source, standby } => write!(
                f,
                "the source speaks attach protocol {source}, this standby {standby}"
            ),
            Self::UnparsableRelease(r) => write!(f, "cannot parse release {r:?}"),
            Self::SourceNewer { source, standby } => write!(
                f,
                "the source runs release {source}, newer than this standby's {standby}; \
                 a standby must run the same or a newer release"
            ),
            Self::SnapshotFormatNewer { source, standby } => write!(
                f,
                "the source writes snapshot format {source}, this standby reads up to {standby}"
            ),
            Self::MissingCapabilities(c) => write!(
                f,
                "the source knows model capabilities this standby does not: {}",
                c.join(", ")
            ),
            Self::Setting {
                name,
                source,
                standby,
            } => write!(
                f,
                "{name} differs: the source has {source}, this standby {standby}"
            ),
        }
    }
}

impl std::error::Error for AttachRefusal {}

/// Parses `major.minor.patch[-suffix]` into a comparable triple.
pub fn parse_release(release: &str) -> Option<(u64, u64, u64)> {
    parse_version(release).map(|v| v.core)
}

/// A release with its prerelease identifiers (build metadata dropped).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleaseVersion {
    pub core: (u64, u64, u64),
    pub pre: Vec<String>,
}

/// Parses `major.minor.patch[-pre][+build]`.
pub fn parse_version(release: &str) -> Option<ReleaseVersion> {
    let r = release.trim().trim_start_matches('v');
    let r = r.split('+').next()?;
    let (core, pre) = match r.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (r, None),
    };
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let pre = match pre {
        None => Vec::new(),
        Some(p) => {
            let ids: Vec<String> = p.split('.').map(str::to_string).collect();
            if ids.iter().any(String::is_empty) {
                return None;
            }
            ids
        }
    };
    Some(ReleaseVersion {
        core: (major, minor, patch),
        pre,
    })
}

/// Semantic-version precedence (a prerelease sorts before its release).
pub fn compare_versions(a: &ReleaseVersion, b: &ReleaseVersion) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match a.core.cmp(&b.core) {
        Ordering::Equal => {}
        o => return o,
    }
    match (a.pre.is_empty(), b.pre.is_empty()) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        _ => {}
    }
    for (x, y) in a.pre.iter().zip(&b.pre) {
        let o = match (x.parse::<u64>(), y.parse::<u64>()) {
            (Ok(m), Ok(n)) => m.cmp(&n),
            (Ok(_), Err(_)) => Ordering::Less,
            (Err(_), Ok(_)) => Ordering::Greater,
            _ => x.cmp(y),
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    a.pre.len().cmp(&b.pre.len())
}

/// Decides whether `standby` may follow `source` (see the module doc).
pub fn check_attach(source: &AttachInfo, standby: &AttachInfo) -> Result<(), AttachRefusal> {
    if source.protocol != standby.protocol {
        return Err(AttachRefusal::Protocol {
            source: source.protocol,
            standby: standby.protocol,
        });
    }
    let s = parse_version(&source.release)
        .ok_or_else(|| AttachRefusal::UnparsableRelease(source.release.clone()))?;
    let t = parse_version(&standby.release)
        .ok_or_else(|| AttachRefusal::UnparsableRelease(standby.release.clone()))?;
    if compare_versions(&s, &t) == std::cmp::Ordering::Greater {
        return Err(AttachRefusal::SourceNewer {
            source: source.release.clone(),
            standby: standby.release.clone(),
        });
    }
    if source.snapshot_format > standby.snapshot_format {
        return Err(AttachRefusal::SnapshotFormatNewer {
            source: source.snapshot_format,
            standby: standby.snapshot_format,
        });
    }
    let missing: Vec<String> = source
        .model_capabilities
        .iter()
        .filter(|c| !standby.model_capabilities.contains(c))
        .cloned()
        .collect();
    if !missing.is_empty() {
        return Err(AttachRefusal::MissingCapabilities(missing));
    }
    let settings: [(&'static str, String, String); 5] = [
        (
            "NANOBPMN_PARTITIONS",
            source.partitions.to_string(),
            standby.partitions.to_string(),
        ),
        (
            "NANOBPMN_DURABILITY",
            source.durability.clone(),
            standby.durability.clone(),
        ),
        (
            "NANOBPMN_LEAN_SNAPSHOT",
            source.lean_snapshots.to_string(),
            standby.lean_snapshots.to_string(),
        ),
        (
            "NANOBPMN_JOURNAL_COMPRESS",
            source.journal_compression.to_string(),
            standby.journal_compression.to_string(),
        ),
        (
            "segmented journal",
            source.segmented.to_string(),
            standby.segmented.to_string(),
        ),
    ];
    for (name, source, standby) in settings {
        if source != standby {
            return Err(AttachRefusal::Setting {
                name,
                source,
                standby,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info() -> AttachInfo {
        AttachInfo {
            protocol: PROTOCOL_VERSION,
            release: "0.29.0".into(),
            snapshot_format: 18,
            model_capabilities: vec!["receive-task".into()],
            partitions: 1,
            durability: "sync".into(),
            lean_snapshots: false,
            journal_compression: false,
            segmented: true,
            secret_resolution: false,
        }
    }

    #[test]
    fn same_build_attaches() {
        assert_eq!(check_attach(&info(), &info()), Ok(()));
    }

    #[test]
    fn older_source_attaches_newer_source_is_refused() {
        let mut source = info();
        source.release = "0.28.3".into();
        assert_eq!(check_attach(&source, &info()), Ok(()));
        source.release = "0.29.1-rc.1".into();
        let err = check_attach(&source, &info()).unwrap_err();
        assert!(matches!(err, AttachRefusal::SourceNewer { .. }));
        assert!(err.to_string().contains("newer than this standby"));
    }

    #[test]
    fn newer_snapshot_format_is_refused() {
        let mut source = info();
        source.snapshot_format = 19;
        assert!(matches!(
            check_attach(&source, &info()),
            Err(AttachRefusal::SnapshotFormatNewer {
                source: 19,
                standby: 18
            })
        ));
    }

    #[test]
    fn unknown_capability_is_refused() {
        let mut source = info();
        source.model_capabilities.push("future-thing".into());
        let err = check_attach(&source, &info()).unwrap_err();
        assert_eq!(
            err,
            AttachRefusal::MissingCapabilities(vec!["future-thing".into()])
        );
        // A standby knowing more than the source is fine.
        assert_eq!(check_attach(&info(), &source), Ok(()));
    }

    #[test]
    fn every_mismatched_setting_is_refused_by_name() {
        type Mutate = fn(&mut AttachInfo);
        let cases: [(&str, Mutate); 6] = [
            ("NANOBPMN_PARTITIONS", |i| i.partitions = 3),
            ("NANOBPMN_DURABILITY", |i| i.durability = "async".into()),
            ("NANOBPMN_LEAN_SNAPSHOT", |i| i.lean_snapshots = true),
            ("NANOBPMN_JOURNAL_COMPRESS", |i| {
                i.journal_compression = true
            }),
            ("segmented journal", |i| i.segmented = false),
            ("protocol", |i| i.protocol = 2),
        ];
        for (name, mutate) in cases {
            let mut source = info();
            mutate(&mut source);
            let err = check_attach(&source, &info()).unwrap_err();
            assert!(err.to_string().contains(name), "{name}: {err}");
        }
    }

    #[test]
    fn secret_resolution_is_reported_not_compared() {
        let mut source = info();
        source.secret_resolution = true;
        assert_eq!(check_attach(&source, &info()), Ok(()));
    }

    #[test]
    fn releases_parse() {
        assert_eq!(parse_release("v1.2.3"), Some((1, 2, 3)));
        assert_eq!(parse_release("1.2.3-rc.1+meta"), Some((1, 2, 3)));
        assert_eq!(parse_release("1.2"), None);
        assert_eq!(parse_release("1.2.3.4"), None);
    }

    #[test]
    fn prerelease_precedence_refuses_newer_source() {
        use std::cmp::Ordering::*;
        let v = |s: &str| parse_version(s).expect("version");
        assert_eq!(compare_versions(&v("0.29.0"), &v("0.29.0-rc.1")), Greater);
        assert_eq!(
            compare_versions(&v("0.29.0-rc.2"), &v("0.29.0-rc.1")),
            Greater
        );
        assert_eq!(
            compare_versions(&v("0.29.0-rc.10"), &v("0.29.0-rc.9")),
            Greater
        );
        assert_eq!(
            compare_versions(&v("1.0.0-alpha"), &v("1.0.0-alpha.1")),
            Less
        );
        assert_eq!(compare_versions(&v("1.0.0+a"), &v("1.0.0+b")), Equal);
        assert!(matches!(
            check_attach(
                &AttachInfo {
                    release: "x".into(),
                    ..info()
                },
                &info()
            ),
            Err(AttachRefusal::UnparsableRelease(_))
        ));
    }
}
