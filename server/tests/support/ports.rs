//! Free-port reservation shared by the security harnesses (#2533).
//!
//! Include with `#[path = "support/ports.rs"] mod ports;`.

// Each harness includes this module and uses a subset of it.
#![allow(dead_code, reason = "shared test support; each harness uses a subset")]

use std::net::TcpListener;

/// Reserves `N` distinct free ports: every listener stays bound until all
/// `N` are picked, so two ports from one call cannot collide.
pub fn reserve_ports<const N: usize>() -> [u16; N] {
    let listeners: Vec<TcpListener> = (0..N)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let mut ports = [0u16; N];
    for (p, l) in ports.iter_mut().zip(&listeners) {
        *p = l.local_addr().unwrap().port();
    }
    ports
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
