//! Free-port reservation shared by the security harnesses (#2533).
//!
//! Include with `#[path = "support/ports.rs"] mod ports;`.

// Each harness includes this module and uses a subset of it.
#![allow(dead_code, reason = "shared test support; each harness uses a subset")]

use std::fs::File;
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;

/// Below the ephemeral range of Linux (32768) and macOS (49152): no `bind` to
/// port 0 and no outgoing connection is ever given one of these ports.
pub const LEASED: std::ops::Range<u16> = 20_000..30_000;

/// The lock files of this process's leases, held until it exits.
static LEASES: Mutex<Vec<File>> = Mutex::new(Vec::new());

/// Reserves `N` distinct free ports for as long as this process lives, also
/// while nothing is bound to them: a server that starts later, or restarts,
/// still finds its port free. Test processes that share a temp directory
/// exclude each other with a lock file per port.
pub fn reserve_ports<const N: usize>() -> [u16; N] {
    let dir = std::env::temp_dir().join("nanobpmn-test-ports");
    std::fs::create_dir_all(&dir).unwrap();
    let mut leases = LEASES.lock().unwrap_or_else(|e| e.into_inner());
    // Processes start at different ports, so they rarely try the same one.
    let len = LEASED.len();
    let start = std::process::id() as usize * 101 % len;
    let mut free = (0..len).filter_map(|i| {
        let port = LEASED.start + ((start + i) % len) as u16;
        let lease = File::create(dir.join(format!("{port}.lock"))).ok()?;
        lease.try_lock().ok()?;
        // A listener answers (or stalls) a connect; a socket bound but not listening only
        // fails a trial `bind`. std opens sockets close-on-exec, so a server
        // another thread spawns meanwhile does not keep the probe open.
        // Bounded: a listener with a full accept backlog never answers, so an
        // unbounded connect would wait for the OS TCP timeout while holding
        // `LEASES`. Only a prompt refusal proves nothing listens.
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        match TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(200)) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {}
            _ => return None,
        }
        drop(TcpListener::bind(("127.0.0.1", port)).ok()?);
        leases.push(lease);
        Some(port)
    });
    std::array::from_fn(|_| free.next().expect("a free port to lease"))
}

/// The internal cluster port a node advertised on `port` serves `/cluster` on.
pub fn internal_port(port: u16) -> u16 {
    nano_server_net::cluster_channel_kernel::internal_port(port)
        .expect("a reserved node port leaves room for the internal port")
}

/// Reserves `N` distinct node ports for a multi-node cluster (#2674): each
/// port's derived internal cluster port (`port + CLUSTER_PORT_OFFSET`, derived by the production kernel) is free
/// too, and no node's pair overlaps another's. Every listener stays bound until
/// all `N` pairs are picked.
pub fn reserve_node_ports<const N: usize>() -> [u16; N] {
    let mut held: Vec<TcpListener> = Vec::new();
    let mut ports = [0u16; N];
    let mut picked = 0;
    while picked < N {
        let public = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = public.local_addr().unwrap().port();
        let internal = nano_server_net::cluster_channel_kernel::internal_port(port)
            .and_then(|p| TcpListener::bind(("127.0.0.1", p)).ok());
        held.push(public);
        if let Some(internal) = internal {
            held.push(internal);
            ports[picked] = port;
            picked += 1;
        }
    }
    ports
}
