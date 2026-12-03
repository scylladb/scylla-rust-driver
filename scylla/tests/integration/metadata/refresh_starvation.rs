//! A periodic full metadata fetch that takes longer than the refresh interval
//! must not starve explicit refresh requests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use scylla::client::session_builder::SessionBuilder;
use scylla::cluster::metadata::PeriodicFetchMode;
use scylla_proxy::{
    Condition, ProxyError, Reaction, RequestOpcode, RequestReaction, RequestRule, ShardAwareness,
    WorkerError,
};
use tokio::sync::mpsc;

use crate::utils::{setup_tracing, test_with_3_node_cluster, wait_until_all_nodes_are_connected};

const REFRESH_INTERVAL: Duration = Duration::from_millis(100);

/// Each metadata query is delayed this long, so a full fetch takes
/// longer than [`REFRESH_INTERVAL`].
const METADATA_QUERY_DELAY: Duration = Duration::from_millis(500);

const REFRESH_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn refresh_request_is_served_despite_slow_periodic_fetches() {
    assert!(refresh_is_served_with_interval(REFRESH_INTERVAL).await);
}

/// The same with the shortest possible interval: the next periodic fetch is
/// due the moment the previous one completes.
#[tokio::test]
async fn refresh_request_is_served_with_zero_refresh_interval() {
    // BUG (#2126): the request is never received.
    assert!(!refresh_is_served_with_interval(Duration::ZERO).await);
}

/// Whether an explicit refresh request is served within [`REFRESH_TIMEOUT`],
/// while every periodic fetch takes longer than `interval`.
async fn refresh_is_served_with_interval(interval: Duration) -> bool {
    setup_tracing();

    let served = Arc::new(AtomicBool::new(false));
    let served_in_test = Arc::clone(&served);

    let res = test_with_3_node_cluster(
        ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map.clone()))
                .fetch_schema_metadata(false)
                .periodic_metadata_fetch_mode(PeriodicFetchMode::FullMetadata)
                .cluster_metadata_refresh_interval(interval)
                .build()
                .await
                .unwrap();
            wait_until_all_nodes_are_connected(3, &session).await;

            // Installed only now, so that the initial fetch is unaffected.
            let (fetch_started_tx, mut fetch_started_rx) = mpsc::unbounded_channel();
            for node in running_proxy.running_nodes.iter_mut() {
                node.prepend_request_rules(vec![RequestRule(
                    Condition::ConnectionRegisteredAnyEvent.and(
                        Condition::RequestOpcode(RequestOpcode::Query)
                            .or(Condition::RequestOpcode(RequestOpcode::Execute)),
                    ),
                    RequestReaction::delay(METADATA_QUERY_DELAY)
                        .with_feedback_when_performed(fetch_started_tx.clone()),
                )]);
            }

            // A periodic fetch is in flight now.
            fetch_started_rx.recv().await.unwrap();

            // Every periodic fetch outlasts the interval; the request must
            // still be received between two of them.
            if let Ok(refresh) =
                tokio::time::timeout(REFRESH_TIMEOUT, session.refresh_metadata()).await
            {
                refresh.unwrap();
                served_in_test.store(true, Ordering::Relaxed);
            }

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }

    served.load(Ordering::Relaxed)
}
