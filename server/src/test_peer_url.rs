/// The `NANOBPMN_NODES` base URL of an in-process test node whose `/cluster`
/// listener is bound on loopback `internal_port`: peers dial the derived
/// internal port (#2674), so the advertised port is its inverse.
pub(crate) fn peer_url(internal_port: u16) -> String {
    let port = nano_server_net::cluster_channel_kernel::advertised_port_for_internal(internal_port)
        .expect("an ephemeral port lies above the cluster port offset");
    format!("http://127.0.0.1:{port}")
}
