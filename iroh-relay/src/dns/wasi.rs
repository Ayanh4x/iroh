//! The name servers of WASI are the ones in `/etc/resolv.conf`, which the
//! embedder writes. It writes other ones when the device changes its network.
use std::{
    net::IpAddr,
    sync::{Arc, Mutex},
};

use anyhow::Result;
use hickory_resolver::{
    config::{NameServerConfig, ResolverConfig, ResolverOpts},
    lookup::{Ipv4Lookup, Ipv6Lookup, TxtLookup},
    proto::xfer::Protocol,
    ResolveError, TokioResolver,
};

const RESOLV_CONF: &str = "/etc/resolv.conf";

/// `hickory_resolver` reads the system configuration only on Unix and Windows.
pub(super) fn read_system_conf() -> Result<(ResolverConfig, ResolverOpts)> {
    let mut config = ResolverConfig::new();
    for line in std::fs::read_to_string(RESOLV_CONF)?.lines() {
        let mut words = line.split_whitespace();
        if words.next() != Some("nameserver") {
            continue;
        }
        let Some(Ok(ip)) = words.next().map(str::parse::<IpAddr>) else {
            continue;
        };
        for protocol in [Protocol::Udp, Protocol::Tcp] {
            config.add_name_server(NameServerConfig::new((ip, 53).into(), protocol));
        }
    }
    anyhow::ensure!(!config.name_servers().is_empty(), "no name servers");
    Ok((config, Default::default()))
}

/// A resolver that follows changes of `/etc/resolv.conf`, or a fixed one.
///
/// Clones share the resolver, so that connections that live longer than a
/// network find the name servers of the next one.
#[derive(Debug, Clone)]
pub(super) enum Resolver {
    System(Arc<Mutex<System>>),
    Fixed(TokioResolver),
}

#[derive(Debug)]
pub(super) struct System {
    /// The file that `resolver` was made from.
    file: Option<String>,
    resolver: TokioResolver,
}

impl Resolver {
    pub(super) fn system() -> Self {
        Self::System(Arc::new(Mutex::new(System {
            file: std::fs::read_to_string(RESOLV_CONF).ok(),
            resolver: super::system_resolver(),
        })))
    }

    pub(super) fn fixed(resolver: TokioResolver) -> Self {
        Self::Fixed(resolver)
    }

    fn current(&self) -> TokioResolver {
        match self {
            Self::Fixed(resolver) => resolver.clone(),
            Self::System(system) => {
                let mut system = system.lock().expect("poisoned");
                // Without a file, the name servers from before are the best guess.
                if let Ok(file) = std::fs::read_to_string(RESOLV_CONF) {
                    if system.file.as_ref() != Some(&file) {
                        *system = System {
                            file: Some(file),
                            resolver: super::system_resolver(),
                        };
                    }
                }
                system.resolver.clone()
            }
        }
    }

    pub(super) fn clear_cache(&self) {
        self.current().clear_cache();
    }

    pub(super) async fn txt_lookup(&self, host: String) -> Result<TxtLookup, ResolveError> {
        self.current().txt_lookup(host).await
    }

    pub(super) async fn ipv4_lookup(&self, host: String) -> Result<Ipv4Lookup, ResolveError> {
        self.current().ipv4_lookup(host).await
    }

    pub(super) async fn ipv6_lookup(&self, host: String) -> Result<Ipv6Lookup, ResolveError> {
        self.current().ipv6_lookup(host).await
    }
}
