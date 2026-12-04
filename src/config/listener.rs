//! Listener specifications.

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;

use crate::client::Scheme;
use crate::config::{Ingress, ProfileId, UnixPeerTrust};

/// Where a listener's socket comes from.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenerSource {
    /// Bind this TCP address.
    Tcp(SocketAddr),
    /// Bind a Unix socket at this path.
    Unix(PathBuf),
    /// The socket systemd passed under this name (or by position when it
    /// passed no names); `fallback` is bound when the process was not
    /// socket-activated.
    Inherited {
        /// The `LISTEN_FDNAMES` entry to take.
        name: String,
        /// The address to bind without socket activation.
        fallback: Option<SocketAddr>,
    },
    /// A listening socket received from a supervisor (`handed_off`).
    HandedOff,
    /// The address resolved to nothing; `build` reports it (rule `AddressResolve`).
    Unresolved,
}

/// One listener: a name, where its socket comes from, how clients arrive, and
/// which profile its connections use.
///
/// ```
/// use serve_net::{Ingress, ListenerSpec, ProfileId, ProxySource, Scheme, TrustedProxies};
///
/// let site = ListenerSpec::tcp("site", "127.0.0.1:8080")
///     .ingress(Ingress::Proxy(ProxySource::forwarded_for(TrustedProxies::loopback())))
///     .scheme(Scheme::Https)
///     .profile(ProfileId(0))
///     .max_connections(20_000);
/// assert_eq!(site.name(), "site");
/// ```
#[must_use]
#[derive(Debug)]
pub struct ListenerSpec {
    pub(crate) name: String,
    pub(crate) source: ListenerSource,
    pub(crate) ingress: Ingress,
    pub(crate) profile: ProfileId,
    pub(crate) scheme: Scheme,
    pub(crate) backlog: Option<u32>,
    pub(crate) max_connections: Option<u32>,
    pub(crate) public_bind: Option<&'static str>,
    /// Why a request may name another host than the TLS server name.
    pub(crate) sni_mismatch: Option<&'static str>,
    pub(crate) broad_trust: Option<&'static str>,
    pub(crate) unix_mode: UnixMode,
    pub(crate) world_writable: Option<&'static str>,
    pub(crate) handle: Option<net_io::ListenerHandle>,
    pub(crate) listen_options: Option<net_io::ListenOptions>,
    pub(crate) transport: Option<net_io::Limits>,
    /// Reactor workers of this listener's own.
    pub(crate) workers: Option<u16>,
}

/// A Unix socket file's permissions.
///
/// ```
/// use serve_net::UnixMode;
/// let mode = UnixMode { group: Some(33), ..UnixMode::new(0o660) };
/// assert_eq!(mode.mode, 0o660);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnixMode {
    /// The permission bits (only the low 9 bits are used).
    pub mode: u32,
    /// The file's owner; `None` leaves it as created.
    pub owner: Option<u32>,
    /// The file's group; `None` leaves it as created.
    pub group: Option<u32>,
}

impl UnixMode {
    /// These permission bits, owner and group unchanged.
    #[must_use]
    pub const fn new(mode: u32) -> Self {
        UnixMode {
            mode,
            owner: None,
            group: None,
        }
    }
}

impl Default for UnixMode {
    /// `0o660`: the owner and the file's group may connect.
    fn default() -> Self {
        UnixMode::new(0o660)
    }
}

impl ListenerSpec {
    /// A TCP listener on the first address `addr` resolves to.
    pub fn tcp<A: ToSocketAddrs>(name: &str, addr: A) -> Self {
        let source = match addr.to_socket_addrs().ok().and_then(|mut a| a.next()) {
            Some(a) => ListenerSource::Tcp(a),
            None => ListenerSource::Unresolved,
        };
        ListenerSpec {
            name: name.to_owned(),
            source,
            ingress: Ingress::Direct,
            profile: ProfileId(0),
            scheme: Scheme::Http,
            backlog: None,
            max_connections: None,
            public_bind: None,
            sni_mismatch: None,
            broad_trust: None,
            unix_mode: UnixMode::default(),
            world_writable: None,
            handle: None,
            listen_options: None,
            transport: None,
            workers: None,
        }
    }

    /// The socket systemd passed under `name` (`LISTEN_FDNAMES`), or by
    /// position when the manager passed no names. With
    /// [`fallback_bind`](Self::fallback_bind) an address is bound when the
    /// process was not socket-activated. Inherited sockets no listener names
    /// are closed. A Unix socket needs `Ingress::Unix`.
    ///
    /// ```
    /// use serve_net::ListenerSpec;
    /// let web = ListenerSpec::inherited("web").fallback_bind("127.0.0.1:8080".parse().unwrap());
    /// assert_eq!(web.name(), "web");
    /// ```
    pub fn inherited(name: &str) -> Self {
        let mut spec = ListenerSpec::tcp(name, &[][..] as &[SocketAddr]);
        spec.source = ListenerSource::Inherited {
            name: name.to_owned(),
            fallback: None,
        };
        spec
    }

    /// The address an inherited listener binds when the process was not
    /// socket-activated (development, tests).
    pub fn fallback_bind(mut self, addr: SocketAddr) -> Self {
        if let ListenerSource::Inherited { fallback, .. } = &mut self.source {
            *fallback = Some(addr);
        }
        self
    }

    /// A listening socket received from a supervisor through net-io's
    /// hand-off functions (`recv_listeners`) or released by another server.
    /// A Unix socket needs `Ingress::Unix`.
    pub fn handed_off(name: &str, listener: net_io::ListenerHandle) -> Self {
        let mut spec = ListenerSpec::tcp(name, &[][..] as &[SocketAddr]);
        spec.source = ListenerSource::HandedOff;
        spec.handle = Some(listener);
        spec
    }

    /// A Unix socket listener at `path`. net-io binds it atomically, gives the
    /// file its mode before it listens, and removes a stale socket file only
    /// when nothing listens on it. The ingress defaults to
    /// `Ingress::Unix(UnixPeerTrust::SameUser, None)`.
    ///
    /// ```
    /// use serve_net::{Ingress, ListenerSpec, UnixPeerTrust};
    /// let api = ListenerSpec::unix("api", "/run/myapp/api.sock")
    ///     .ingress(Ingress::Unix(UnixPeerTrust::Users(vec![33]), None));
    /// assert_eq!(api.name(), "api");
    /// ```
    pub fn unix(name: &str, path: impl Into<PathBuf>) -> Self {
        let mut spec = ListenerSpec::tcp(name, &[][..] as &[SocketAddr]);
        spec.source = ListenerSource::Unix(path.into());
        spec.ingress = Ingress::Unix(UnixPeerTrust::SameUser, None);
        spec
    }

    /// The socket file's permissions (default `0o660`, Unix listeners only).
    pub fn unix_mode(mut self, mode: UnixMode) -> Self {
        self.unix_mode = mode;
        self
    }

    /// Permits a socket mode writable by others. The reason is kept and
    /// reported.
    pub fn allow_world_writable(mut self, reason: &'static str) -> Self {
        self.world_writable = Some(reason);
        self
    }

    /// How clients reach this listener.
    pub fn ingress(mut self, ingress: Ingress) -> Self {
        self.ingress = ingress;
        self
    }

    /// The profile its connections use (default 0).
    pub fn profile(mut self, id: ProfileId) -> Self {
        self.profile = id;
        self
    }

    /// The scheme to report when the front end says nothing about it.
    pub fn scheme(mut self, scheme: Scheme) -> Self {
        self.scheme = scheme;
        self
    }

    /// The accept queue length (1 to 65,535; default 1,024).
    pub fn backlog(mut self, n: u32) -> Self {
        self.backlog = Some(n);
        self
    }

    /// net-io's socket options for this listener (TCP): reuse port,
    /// IPv6-only, buffers, defer accept.
    pub fn listen_options(mut self, options: net_io::ListenOptions) -> Self {
        self.listen_options = Some(options);
        self
    }

    /// net-io values for this listener only; what serve-net maps from its
    /// own limits is set on top.
    pub fn transport_limits(mut self, limits: net_io::Limits) -> Self {
        self.transport = Some(limits);
        self
    }

    /// On the reactor, `n` workers of this listener's own besides the
    /// server's: its connections run only there and no other listener's do,
    /// so a flood on a public listener cannot take an admin listener's
    /// threads. Reactor only (`RuleId::ListenerWorkers` on the blocking
    /// driver, or for 0), and fixed when the server starts: a reload cannot
    /// add or change it. Each worker is a thread and an event loop.
    pub fn workers(mut self, n: u16) -> Self {
        self.workers = Some(n);
        self
    }

    /// The listener's soft connection cap.
    pub fn max_connections(mut self, n: u32) -> Self {
        self.max_connections = Some(n);
        self
    }

    /// Serves a request whose authority (`Host`) names another host than
    /// the server name the client asked the TLS layer for. By default such
    /// a request is answered `421 Misdirected Request` before `head` runs,
    /// because a TLS acceptor may choose its policy (client certificates,
    /// ALPN, ciphers) by that name (T-42). Turn the check off only when every
    /// host behind this listener has the same TLS policy, and give the
    /// reason. The names stay readable through `Envelope::tls`.
    pub fn allow_sni_mismatch(mut self, reason: &'static str) -> Self {
        self.sni_mismatch = Some(reason);
        self
    }

    /// Permits a proxy or FastCGI listener on a public or unspecified address.
    /// The reason is kept and reported.
    pub fn allow_public_bind(mut self, reason: &'static str) -> Self {
        self.public_bind = Some(reason);
        self
    }

    /// Permits trust entries broader than /8 (IPv4) or /32 (IPv6).
    pub fn allow_broad_trust(mut self, reason: &'static str) -> Self {
        self.broad_trust = Some(reason);
        self
    }

    /// The listener's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Where its socket comes from.
    #[must_use]
    pub fn source(&self) -> &ListenerSource {
        &self.source
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tcp_resolves_now() {
        let l = ListenerSpec::tcp("web", "127.0.0.1:8080");
        assert_eq!(
            l.source(),
            &ListenerSource::Tcp("127.0.0.1:8080".parse().unwrap())
        );
        let bad = ListenerSpec::tcp("web", "not an address");
        assert_eq!(bad.source(), &ListenerSource::Unresolved);
    }
}
