//! Where the intra-cluster `/cluster` channel is served (issue #2674, AGENTS.md
//! "Write Provable Code").
//!
//! A multi-node cluster **always** serves `/cluster` on a dedicated internal
//! cluster listener, never on the public client port: the control plane must be
//! firewallable apart from client traffic. The internal port is derived from
//! each node's `NANOBPMN_NODES` entry ([`internal_port`]), so every node knows
//! where to dial every peer without extra configuration.
//!
//! This module is the pure decision: no I/O, no allocation, no panics, no
//! loops. The collector (the gateway's `main`) reads the environment and the
//! topology and acts on [`plan_cluster_channel`]'s result. The Kani harnesses
//! at the bottom prove the plan total and that a multi-node cluster is never
//! left without a dedicated internal listener.

/// How far above a node's public (client) port its internal cluster listener
/// sits: a node advertised as `http://host:8080` serves `/cluster` on
/// `host:9080`. An offset, not one fixed port, so several nodes can share a
/// host (local and test clusters) without colliding. The single source of truth
/// for the derivation, shared by the listener and every peer dialler.
pub const CLUSTER_PORT_OFFSET: u16 = 1000;

/// The internal cluster port of a node whose public port is `public_port`, or
/// `None` when the derived port would overflow `u16` (the node must then refuse
/// to start rather than fall back to the public port).
pub fn internal_port(public_port: u16) -> Option<u16> {
    public_port.checked_add(CLUSTER_PORT_OFFSET)
}

/// The public port whose derived internal port is `internal`: the inverse of
/// [`internal_port`], for harnesses that bind an internal listener on an
/// OS-assigned port and must advertise the matching `NANOBPMN_NODES` entry.
/// `None` when `internal` is below [`CLUSTER_PORT_OFFSET`].
pub fn advertised_port_for_internal(internal: u16) -> Option<u16> {
    internal.checked_sub(CLUSTER_PORT_OFFSET)
}

/// Where `/cluster` is mounted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterMount {
    /// Not mounted at all: a single-node gateway has no peers, so the
    /// intra-cluster channel is pure attack surface.
    None,
    /// On the dedicated internal cluster listener, bound on `port`. There is
    /// deliberately no variant for the public listener (#2674).
    Internal { port: u16 },
}

/// Why the gateway refuses to start its intra-cluster channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterChannelError {
    /// A multi-node topology without `NANOBPMN_CLUSTER_SECRET`: the channel
    /// would accept unauthenticated peers, so boot fails closed.
    MissingSecret,
    /// This node's `NANOBPMN_NODES` entry has no usable port, or the derived
    /// internal port overflows: no internal listener can be planned.
    NoInternalPort,
    /// `NANOBPMN_INTERNAL_ADDR` binds a port other than the derived internal
    /// port, which is where peers dial: the cluster could never form.
    InternalPortMismatch { configured: u16, derived: u16 },
}

/// The inputs to [`plan_cluster_channel`], gathered by the collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelInputs {
    /// The topology names at most one node.
    pub single_node: bool,
    /// A cluster secret is configured.
    pub has_secret: bool,
    /// The port of this node's own `NANOBPMN_NODES` entry, if it has one.
    pub advertised_port: Option<u16>,
    /// The port of `NANOBPMN_INTERNAL_ADDR`, when that override is set.
    pub configured_internal_port: Option<u16>,
}

/// Decides whether and where to mount `/cluster`. Total: every input maps to a
/// plan or a fail-closed error, and no plan ever mounts the channel on the
/// public listener (the type has no such variant).
pub fn plan_cluster_channel(i: ChannelInputs) -> Result<ClusterMount, ClusterChannelError> {
    if i.single_node {
        return Ok(ClusterMount::None);
    }
    if !i.has_secret {
        return Err(ClusterChannelError::MissingSecret);
    }
    let derived = match i.advertised_port {
        Some(p) => match internal_port(p) {
            Some(d) => d,
            None => return Err(ClusterChannelError::NoInternalPort),
        },
        None => return Err(ClusterChannelError::NoInternalPort),
    };
    match i.configured_internal_port {
        Some(configured) if configured != derived => {
            Err(ClusterChannelError::InternalPortMismatch {
                configured,
                derived,
            })
        }
        _ => Ok(ClusterMount::Internal { port: derived }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ports() -> [Option<u16>; 5] {
        [
            None,
            Some(0),
            Some(8080),
            Some(u16::MAX - CLUSTER_PORT_OFFSET),
            Some(u16::MAX),
        ]
    }

    /// The defect class (#2674): over every input, no multi-node plan leaves
    /// `/cluster` anywhere but on the dedicated internal listener at the
    /// derived port, and a single node never mounts it.
    #[test]
    fn exhaustive_multi_node_never_mounts_on_the_public_listener() {
        for single_node in [false, true] {
            for has_secret in [false, true] {
                for advertised_port in ports() {
                    for configured_internal_port in ports() {
                        let i = ChannelInputs {
                            single_node,
                            has_secret,
                            advertised_port,
                            configured_internal_port,
                        };
                        let plan = plan_cluster_channel(i);
                        if single_node {
                            assert_eq!(plan, Ok(ClusterMount::None), "{i:?}");
                            continue;
                        }
                        match plan {
                            Ok(ClusterMount::None) => panic!("multi-node without /cluster: {i:?}"),
                            Ok(ClusterMount::Internal { port }) => {
                                assert!(has_secret, "unauthenticated /cluster: {i:?}");
                                let derived = advertised_port.and_then(internal_port);
                                assert_eq!(Some(port), derived, "{i:?}");
                                assert_ne!(Some(port), advertised_port, "public port: {i:?}");
                            }
                            Err(ClusterChannelError::MissingSecret) => assert!(!has_secret),
                            Err(ClusterChannelError::NoInternalPort) => {
                                assert!(advertised_port.and_then(internal_port).is_none())
                            }
                            Err(ClusterChannelError::InternalPortMismatch {
                                configured,
                                derived,
                            }) => {
                                assert_eq!(Some(configured), configured_internal_port);
                                assert_ne!(configured, derived);
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn internal_port_is_offset_and_overflow_safe() {
        assert_eq!(internal_port(8080), Some(9080));
        assert_eq!(
            internal_port(u16::MAX - CLUSTER_PORT_OFFSET),
            Some(u16::MAX)
        );
        assert_eq!(internal_port(u16::MAX - CLUSTER_PORT_OFFSET + 1), None);
        for p in [0, 1, 8080, u16::MAX - CLUSTER_PORT_OFFSET] {
            let i = internal_port(p).unwrap();
            assert_eq!(advertised_port_for_internal(i), Some(p));
        }
        assert_eq!(advertised_port_for_internal(CLUSTER_PORT_OFFSET - 1), None);
    }

    #[test]
    fn override_on_the_derived_port_is_accepted() {
        let plan = plan_cluster_channel(ChannelInputs {
            single_node: false,
            has_secret: true,
            advertised_port: Some(8080),
            configured_internal_port: Some(9080),
        });
        assert_eq!(plan, Ok(ClusterMount::Internal { port: 9080 }));
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// #2674: `plan_cluster_channel` is total, a single node never mounts
    /// `/cluster`, and a multi-node cluster either refuses to start or mounts it
    /// on the internal listener at exactly the derived port, which is never the
    /// public port, and only with a secret.
    #[kani::proof]
    fn cluster_channel_never_public() {
        let i = ChannelInputs {
            single_node: kani::any(),
            has_secret: kani::any(),
            advertised_port: kani::any(),
            configured_internal_port: kani::any(),
        };
        let plan = plan_cluster_channel(i);
        if i.single_node {
            assert!(plan == Ok(ClusterMount::None));
        } else {
            assert!(plan != Ok(ClusterMount::None));
            if let Ok(ClusterMount::Internal { port }) = plan {
                assert!(i.has_secret);
                assert!(Some(port) != i.advertised_port);
                assert!(i.advertised_port.and_then(internal_port) == Some(port));
                assert!(i.configured_internal_port.is_none_or(|c| c == port));
            }
        }
        kani::cover!(matches!(plan, Ok(ClusterMount::Internal { .. })));
        kani::cover!(matches!(
            plan,
            Err(ClusterChannelError::InternalPortMismatch { .. })
        ));
    }
}
