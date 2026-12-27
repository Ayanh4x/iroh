//! Route monitor for WASI. The program that runs the wasm knows when the
//! network changes; it reports that through [`network_changed`].
use std::sync::LazyLock;

use n0_error::stack_error;
use n0_future::task::{spawn, AbortOnDropHandle};
use tokio::sync::{mpsc, watch};

use super::actor::NetworkMessage;

static NETWORK: LazyLock<watch::Sender<u64>> = LazyLock::new(Default::default);

/// Tells every monitor that this device is on another network now.
pub fn network_changed() {
    NETWORK.send_modify(|n| *n += 1);
}

/// Differs for each network, so that a change shows in the interface state.
pub(crate) fn network_name() -> String {
    format!("wasi{}", *NETWORK.borrow())
}

#[stack_error(derive, add_meta)]
pub struct Error;

#[derive(Debug)]
pub(super) struct RouteMonitor {
    _task: AbortOnDropHandle<()>,
}

impl RouteMonitor {
    pub(super) fn new(sender: mpsc::Sender<NetworkMessage>) -> Result<Self, Error> {
        let mut network = NETWORK.subscribe();
        let task = spawn(async move {
            while network.changed().await.is_ok() {
                if sender.send(NetworkMessage::Change).await.is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            _task: AbortOnDropHandle::new(task),
        })
    }
}
