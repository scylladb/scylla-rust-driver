#![allow(missing_docs)]

mod actions;
mod errors;
mod frame;
pub mod nlb;
mod prepared_statements;
mod proxy;
mod proxy_protocol;

pub type TargetShard = u16;

pub use actions::{
    Action, Condition, Reaction, RequestReaction, RequestRule, ResponseForger, ResponseReaction,
    ResponseRule, example_db_errors,
};
pub use errors::{DoorkeeperError, ForgedRowsError, ProxyError, ReadFrameError, WorkerError};
pub use frame::{FrameParams, RequestFrame, RequestOpcode, ResponseFrame, ResponseOpcode};
pub use proxy::{
    Node, NodeBuilder, Proxy, ProxyBuilder, RunningNode, RunningProxy, ShardAwareness,
    TransportFactory,
};

pub use proxy::get_exclusive_local_address;

/// Spawns a tokio task. The proxy calls this function, not `tokio::spawn`.
pub(crate) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[expect(
        clippy::disallowed_methods,
        reason = "The proxy is a test tool, and it has no session. The clippy.toml rule against tokio::spawn is for the driver."
    )]
    tokio::task::spawn(future)
}

#[cfg(test)]
pub(crate) fn setup_tracing() {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let testing_layer = tracing_subscriber::fmt::layer()
        .with_test_writer()
        .with_filter(tracing_subscriber::EnvFilter::from_default_env());
    let noop_layer = tracing_subscriber::fmt::layer().with_writer(std::io::sink);
    let _ = tracing_subscriber::registry()
        .with(testing_layer)
        .with(noop_layer)
        .try_init();
}
