//! Free-port reservation shared by the security harnesses (#2533).
//!
//! Include with `#[path = "support/ports.rs"] mod ports;`.

// Each harness includes this module and uses a subset of it.
#![allow(dead_code, reason = "shared test support; each harness uses a subset")]

use std::net::{TcpListener, TcpStream, UdpSocket};
use std::sync::Mutex;
use std::time::Duration;

/// Below the ephemeral range of Linux (32768) and macOS (49152): no `bind` to
/// port 0 and no outgoing connection is ever given one of these ports.
pub const LEASED: std::ops::Range<u16> = 20_000..30_000;

/// This process's leases, held until it exits.
static LEASES: Mutex<Vec<UdpSocket>> = Mutex::new(Vec::new());

/// How long [`lease`] waits for the refusal of a port nothing listens on.
/// Windows repeats a refused connect for about two seconds before it reports it.
const REFUSAL: Duration = Duration::from_millis(if cfg!(windows) { 5_000 } else { 200 });

/// Takes `port` for this process if nothing uses it, or returns `None`. The
/// lease ends when the socket is dropped. Every allocator here goes through
/// this, so their ranges may overlap.
///
/// The lease is the UDP port of the same number: a server binds only the TCP
/// port, so it is not in its way. The kernel gives it to one process at a time,
/// whatever temp directory that process uses (#4929), and takes it back when
/// the process ends.
pub fn lease(port: u16) -> Option<UdpSocket> {
    let lease = UdpSocket::bind(("127.0.0.1", port)).ok()?;
    // A socket that is bound but does not listen only fails a trial `bind`.
    // port-owner: the lease. This only checks that the port is free.
    drop(TcpListener::bind(("127.0.0.1", port)).ok()?);
    // A listener answers (or stalls) a connect. This check comes last, because
    // the trial listener can still be open: macOS cannot open a socket
    // close-on-exec, so a server another thread spawned meanwhile may have
    // inherited it, and would hold the port for as long as it runs (#4929).
    // Bounded: a listener with a full accept backlog never answers, so an
    // unbounded connect would wait for the OS TCP timeout while the caller
    // holds `LEASES`. Only a prompt refusal proves nothing listens.
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    match TcpStream::connect_timeout(&addr, REFUSAL) {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => Some(lease),
        _ => None,
    }
}

/// Reserves `N` distinct free ports for as long as this process lives, also
/// while nothing is bound to them: a server that starts later, or restarts,
/// still finds its port free.
pub fn reserve_ports<const N: usize>() -> [u16; N] {
    let mut leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
    // Processes start at different ports, so they rarely try the same one.
    let len = LEASED.len();
    let start = std::process::id() as usize * 101 % len;
    let mut free = (0..len).filter_map(|i| {
        let port = LEASED.start + ((start + i) % len) as u16;
        leases.push(lease(port)?);
        Some(port)
    });
    std::array::from_fn(|_| free.next().expect("a free port to lease"))
}

/// The internal cluster port a node advertised on `port` serves `/cluster` on.
pub fn internal_port(port: u16) -> u16 {
    nano_server_net::cluster_channel_kernel::internal_port(port)
        .expect("a reserved node port leaves room for the internal port")
}

/// The first port the kernel hands to outgoing connections (and to `bind(0)`).
pub fn ephemeral_low() -> u16 {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|range| range.split_whitespace().next()?.parse().ok())
        .unwrap_or(32768)
}

/// Reserves `N` distinct node ports for a multi-node cluster (#2674): each
/// port's derived internal cluster port (`port + CLUSTER_PORT_OFFSET`, derived by the production kernel) is free
/// too, and no node's pair overlaps another's. Both ports of a pair are leased
/// for as long as this process lives, like those of [`reserve_ports`].
///
/// The pairs lie below the ephemeral range: a harness stops and restarts
/// members on these ports, and a peer's outgoing connection could otherwise
/// take one while its member is down.
pub fn reserve_node_ports<const N: usize>() -> [u16; N] {
    use std::hash::{BuildHasher, RandomState};

    // The walk starts at a random port, so concurrent harnesses rarely meet.
    let low = 10_000;
    let span = ephemeral_low()
        .checked_sub(low + (internal_port(low) - low))
        .filter(|&span| span > 0)
        .expect("room for node ports below the ephemeral range");
    let start = (RandomState::new().hash_one(0) % u64::from(span)) as u16;
    let mut leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
    let mut free = (start..span).chain(0..start).filter_map(|offset| {
        let port = low + offset;
        let pair = [lease(port)?, lease(internal_port(port))?];
        leases.extend(pair);
        Some(port)
    });
    std::array::from_fn(|_| {
        free.next()
            .expect("free node ports below the ephemeral range")
    })
}
