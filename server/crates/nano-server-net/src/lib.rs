//! Low-level serve/listener primitives for the nanobpm gateway, extracted (ADR
//! 0064 Phase 3) so both the gateway binary and the console crate can name them.
//!
//! - [`NoDelayListener`] — an [`axum::serve::Listener`] wrapper that disables
//!   Nagle on every accepted connection.
//! - [`PeerAddr`] — the `ConnectInfo` newtype the binary registers via
//!   [`axum::serve::IncomingStream`]. The console's loopback-gated filesystem
//!   browser extracts `ConnectInfo<PeerAddr>`, so it must name the *exact* type
//!   the binary wired in. Because the [`Connected`] impl references the local
//!   [`NoDelayListener`], the type and the impl are co-located here to satisfy
//!   the orphan rule.
//!
//! [`Connected`]: axum::extract::connect_info::Connected

pub mod cluster_addr;
pub mod cluster_ca;
pub mod cluster_channel_kernel;
pub mod cluster_link;
pub mod cluster_tls;
pub mod cluster_tls_kernel;
pub mod public_tls;
pub mod remote_auth;
pub mod secret;
pub mod security;
use std::net::SocketAddr;

pub use secret::secret_eq;

/// An [`axum::serve::Listener`] wrapper that disables Nagle (`TCP_NODELAY`) on
/// every accepted connection. The gateway's WebSocket surfaces — the SDK command
/// stream and the inter-node peer/Raft lane — exchange small, latency-sensitive
/// request/response frames; with Nagle + delayed-ACK each round-trip can stall
/// ~40 ms, which collapses Raft commit and job-stream throughput. The frames are
/// explicitly length-delimited, so there is nothing to gain from TCP-level
/// coalescing. (The client/dialling side sets the same option in the peer uplink.)
pub struct NoDelayListener(pub tokio::net::TcpListener);

impl axum::serve::Listener for NoDelayListener {
    type Io = tokio::net::TcpStream;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((stream, addr)) => {
                    let _ = stream.set_nodelay(true);
                    return (stream, addr);
                }
                // Mirror axum's own TcpListener accept: a transient accept error
                // (e.g. fd exhaustion) is retried after a short backoff rather
                // than tearing down the server.
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(1)).await,
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// Connection peer address, wired through `ConnectInfo` so handlers can tell a
/// loopback client from a remote one (the console's filesystem browser is
/// loopback-only). A local newtype is required because the orphan rule forbids
/// implementing axum's `Connected` for the foreign `SocketAddr` directly.
#[derive(Clone, Copy)]
pub struct PeerAddr(
    // Read only by the console's loopback-gated filesystem browser; a server
    // built without the `console` feature still carries it but never inspects it.
    pub SocketAddr,
);

/// Request extension marking an app served by the native-TLS public listener
/// (issue #2627). On that listener plaintext is accepted only from loopback, so
/// a request from a non-loopback peer carrying this marker arrived over TLS —
/// URL builders use it to advertise `https` links the client can reach.
#[derive(Clone, Copy, Debug)]
pub struct NativeTlsListener;

/// Request extension carrying the DER leaf of the client certificate verified
/// at the connection's TLS handshake (#2630). Only [`with_tls_peer`] inserts
/// it, from the connection itself, so a client can never forge it.
#[derive(Clone, Debug)]
pub struct ClientCertificate(pub std::sync::Arc<[u8]>);

/// Connection info of a [`cluster_tls::TlsListener`] connection: the peer
/// address and the verified client certificate, if any. Serve with
/// `into_make_service_with_connect_info::<TlsPeer>()` on a router wrapped by
/// [`with_tls_peer`].
#[derive(Clone, Debug)]
pub struct TlsPeer {
    pub addr: SocketAddr,
    pub client_cert: Option<ClientCertificate>,
}

/// Re-exposes a [`TlsPeer`] connection as the `ConnectInfo<PeerAddr>` every
/// handler and the gate read, plus a [`ClientCertificate`] extension when the
/// client presented a verified certificate. Add it as the router's outermost
/// layer (after the gate), so it runs before the gate.
pub fn with_tls_peer<S>(router: axum::Router<S>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn(tls_peer_layer))
}

async fn tls_peer_layer(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let peer = req
        .extensions()
        .get::<axum::extract::ConnectInfo<TlsPeer>>()
        .map(|axum::extract::ConnectInfo(p)| p.clone());
    // A client-supplied value can never be present: extensions only come from
    // the server, but drop any stale one regardless (fail closed).
    req.extensions_mut().remove::<ClientCertificate>();
    if let Some(peer) = peer {
        req.extensions_mut()
            .insert(axum::extract::ConnectInfo(PeerAddr(peer.addr)));
        if let Some(cert) = peer.client_cert {
            req.extensions_mut().insert(cert);
        }
    }
    next.run(req).await
}

/// Enables `ConnectInfo<PeerAddr>` extraction when the app is served over the
/// custom [`NoDelayListener`]; axum ships a `Connected` impl for the stock
/// `TcpListener` but not for a wrapper, so we forward the peer address the
/// listener already yields.
impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, NoDelayListener>>
    for PeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, NoDelayListener>) -> Self {
        PeerAddr(*stream.remote_addr())
    }
}
