//! Free-port reservation shared by the security harnesses (#2533).
//!
//! Include with `#[path = "support/ports.rs"] mod ports;`.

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
