//! Tests of partial metadata fetches: a server event announcing a change of one
//! metadata aspect must make the driver re-read that aspect alone, instead of
//! performing a full metadata fetch.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::cluster::ClusterState;
use scylla::cluster::metadata::{Peer, PeriodicFetchMode};
use scylla::errors::DbError;
use scylla::policies::host_filter::HostFilter;
use scylla_cql::frame::protocol_features::ProtocolFeatures;
use scylla_cql::frame::response::Error as ErrorResponse;
use scylla_proxy::{
    Condition, ProxyError, Reaction, RequestFrame, RequestOpcode, RequestReaction, RequestRule,
    ResponseFrame, ResponseOpcode, ResponseReaction, ResponseRule, RunningProxy, ShardAwareness,
    TargetShard, WorkerError,
};
use tokio::sync::mpsc;
use tracing::info;

use crate::utils::{
    PerformDDL as _, inject_keyspace_drop_event, inject_status_change_down,
    inject_status_change_up, inject_topology_change_moved_node, inject_topology_change_new_node,
    setup_tracing, test_with_3_node_cluster, unique_keyspace_name,
    wait_until_all_nodes_are_connected,
};

/// The requests a partial topology fetch issues: one for `system.peers` and one
/// for `system.local`. A full fetch would add at least one per schema table
/// (`system_schema.keyspaces`, `.tables`, `.columns`, ...).
const TOPOLOGY_FETCH_REQUESTS: usize = 2;

/// The requests a partial schema fetch issues at the full schema detail level:
/// one per schema table read for the affected keyspaces -
/// `system_schema.keyspaces`, `.types`, `.columns`, `.tables`, `.views`,
/// `.indexes`, `.scylla_tables` (partitioners) and `.scylla_keyspaces` (tablet
/// information). A full fetch would add `system.peers` and `system.local`.
/// Last 2 tables are not present on Cassandra, so they won't be queried.
const SCHEMA_FETCH_REQUESTS: usize = if cfg!(cassandra_tests) { 6 } else { 8 };

/// How long [`full_metadata_mode_picks_up_schema_changes_without_events`] waits
/// for the periodic full fetch to publish the new keyspace: many
/// [`SCHEMA_REFRESH_INTERVAL`]s, so that only a fetch that never happens times
/// out.
const FETCH_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Short enough for the periodic tick that resolves the accumulated schema
/// changes to come quickly, so that the tests need not wait a minute for it.
const SCHEMA_REFRESH_INTERVAL: Duration = Duration::from_millis(100);

/// The proxy's feedback channels for counting the metadata requests of the
/// control connection. See [`count_metadata_requests`] and [`drain_count`].
struct MetadataRequestFeedback {
    executes: mpsc::UnboundedReceiver<(RequestFrame, Option<TargetShard>)>,
    errors: mpsc::UnboundedReceiver<(ResponseFrame, Option<TargetShard>)>,
}

/// A TOPOLOGY_CHANGE event can only have changed the peer list, so the driver
/// must react with a partial topology fetch: re-read `system.peers` and
/// `system.local`, and nothing else.
#[tokio::test]
async fn topology_change_event_triggers_only_a_topology_fetch() {
    assert_event_triggers_only_a_topology_fetch(inject_topology_change_new_node).await;
}

/// A MOVED_NODE event is part of the protocol and must be handled like any other
/// TOPOLOGY_CHANGE; it must not break the control connection.
#[tokio::test]
async fn topology_change_moved_node_event_triggers_only_a_topology_fetch() {
    assert_event_triggers_only_a_topology_fetch(inject_topology_change_moved_node).await;
}

/// A STATUS_CHANGE UP event must trigger a partial topology fetch too.
///
/// A node's `rpc_address` can change while the node is neither added nor
/// removed - a restart under a new address, for instance - and no
/// TOPOLOGY_CHANGE announces that: the only events it produces are DOWN and UP.
/// Re-reading the peers on status changes is what keeps the driver from
/// addressing such a node by its stale address.
#[tokio::test]
async fn status_change_up_event_triggers_only_a_topology_fetch() {
    assert_event_triggers_only_a_topology_fetch(inject_status_change_up).await;
}

/// A STATUS_CHANGE DOWN event must trigger a partial topology fetch too, for
/// the reason given in [`status_change_up_event_triggers_only_a_topology_fetch`].
#[tokio::test]
async fn status_change_down_event_triggers_only_a_topology_fetch() {
    assert_event_triggers_only_a_topology_fetch(inject_status_change_down).await;
}

/// Injects one event with `inject_event` and requires the driver to react with
/// exactly one partial topology fetch: two metadata requests on the control
/// connection, followed by a new `ClusterState`.
///
/// A fetch that finds the topology unchanged publishes no new state, so it
/// would leave nothing to wait for. Hence the host filter: it starts rejecting
/// one node right before the event, so that the fetch has a change to publish -
/// that node, disabled.
async fn assert_event_triggers_only_a_topology_fetch(
    inject_event: impl FnOnce(&RunningProxy, SocketAddr),
) {
    setup_tracing();

    let res = test_with_3_node_cluster(
        ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            // Any node but the contact point, which the control connection
            // is established to.
            let rejected_node_ip = translation_map
                .iter()
                .find(|(_real_addr, proxy_addr)| proxy_addr.to_string() != proxy_uris[0])
                .map(|(real_addr, _proxy_addr)| real_addr.ip())
                .unwrap();
            let filter = Arc::new(SwitchableRejectFilter::for_node(rejected_node_ip));

            let session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map.clone()))
                .host_filter(Arc::clone(&filter) as Arc<dyn HostFilter>)
                // Far beyond the test duration: the only fetch on the
                // established control connection is the one the injected event
                // triggers.
                .cluster_metadata_refresh_interval(Duration::from_secs(10_000))
                .build()
                .await
                .unwrap();
            wait_until_all_nodes_are_connected(3, &session).await;

            let state_before_event = session.get_cluster_state();

            let mut metadata_requests = count_metadata_requests(&mut running_proxy);
            filter.start_rejecting();

            // The address named by the event does not matter for the fetch: the
            // driver reacts by re-reading the whole peer list anyway. An address
            // of no known node also keeps the status hints from provoking
            // anything else (a keepalive or a pool refill).
            inject_event(&running_proxy, SocketAddr::from(([127, 0, 0, 1], 9042)));

            // The fetched topology, with the rejected node disabled, is
            // published as a new `ClusterState`.
            let state_after_event =
                wait_for_state(&session, |state| !Arc::ptr_eq(state, &state_before_event)).await;

            let requests = drain_count(&mut metadata_requests);
            assert_eq!(
                requests, TOPOLOGY_FETCH_REQUESTS,
                "the control connection issued {requests} metadata requests, so the event \
                triggered something other than a partial topology fetch"
            );

            let nodes = state_after_event.get_nodes_info();
            assert_eq!(nodes.len(), 3);
            let rejected_node = nodes
                .iter()
                .find(|node| node.address.ip() == rejected_node_ip)
                .expect("the rejected node is still known");
            assert!(
                !rejected_node.is_enabled(),
                "the new state comes from a fetch that applied the filter"
            );

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }
}

/// A failed `system.peers` query must fail the whole topology fetch, so that the
/// driver keeps the topology it already knows. Skipping it as an invalid row
/// would leave only the local node and make the driver drop all the others.
#[tokio::test]
async fn failed_peers_query_does_not_shrink_the_topology() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let rejected_node_ip = translation_map
                .iter()
                .find(|(_real_addr, proxy_addr)| proxy_addr.to_string() != proxy_uris[0])
                .map(|(real_addr, _proxy_addr)| real_addr.ip())
                .unwrap();
            let filter = Arc::new(SwitchableRejectFilter::for_node(rejected_node_ip));

            let session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map.clone()))
                .host_filter(Arc::clone(&filter) as Arc<dyn HostFilter>)
                .cluster_metadata_refresh_interval(Duration::from_secs(10_000))
                .build()
                .await
                .unwrap();
            wait_until_all_nodes_are_connected(3, &session).await;

            let state_before = session.get_cluster_state();

            // Fail the EXECUTE of the `system.peers` statement on the control
            // connection (the only one registered for events).
            let (failed_peers_tx, mut failed_peers_rx) = mpsc::unbounded_channel();
            for node in running_proxy.running_nodes.iter_mut() {
                node.prepend_request_rules(vec![RequestRule(
                    Condition::ConnectionRegisteredAnyEvent
                        .and(Condition::RequestOpcode(RequestOpcode::Execute))
                        .and(Condition::ExecutedQueryContains("system.peers".into())),
                    RequestReaction::forge()
                        .overloaded()
                        .with_feedback_when_performed(failed_peers_tx.clone()),
                )]);
            }

            // This event triggers a topology fetch, in which `system.peers` fails.
            let event_addr = SocketAddr::from(([127, 0, 0, 1], 9042));
            inject_topology_change_new_node(&running_proxy, event_addr);
            failed_peers_rx.recv().await.unwrap();

            // Let the next fetch succeed. The filter makes it publish a new
            // state, so that there is something to wait for.
            running_proxy.turn_off_rules();
            filter.start_rejecting();
            inject_topology_change_new_node(&running_proxy, event_addr);

            let state_after = wait_for_state(&session, |state| {
                state
                    .get_nodes_info()
                    .iter()
                    .any(|node| node.address.ip() == rejected_node_ip && !node.is_enabled())
            })
            .await;

            // Nodes dropped by the failed fetch would be recreated by the next
            // one, so the survivors being the same objects shows that nothing
            // was dropped. The rejected node is recreated anyway, as disabled.
            let nodes_after = state_after.get_nodes_info();
            assert_eq!(nodes_after.len(), 3);
            let all_nodes_kept = nodes_after
                .iter()
                .filter(|node| node.address.ip() != rejected_node_ip)
                .all(|node| {
                    state_before
                        .get_nodes_info()
                        .iter()
                        .any(|old| Arc::ptr_eq(old, node))
                });
            assert!(
                all_nodes_kept,
                "the failed `system.peers` query shrank the topology"
            );

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }
}

/// A SCHEMA_CHANGE event names the keyspace it concerns, so the driver must
/// react by re-reading that keyspace's schema alone - not the whole metadata,
/// as it used to on every periodic refresh.
/// On keyspace drop, no queries should be issued.
#[tokio::test]
async fn schema_change_event_triggers_only_a_schema_fetch() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let keyspace = unique_keyspace_name();
            let session = new_schema_watching_session(&proxy_uris, &translation_map, &keyspace)
                .build()
                .await
                .unwrap();

            info!("Part 1: Creating keyspace");

            let mut metadata_requests = count_metadata_requests(&mut running_proxy);

            let state_before_event = session.get_cluster_state();
            assert!(state_before_event.get_keyspace(&keyspace).is_none());

            // First schema change, creating the keyspace.
            create_keyspace(&session, &keyspace).await;

            let _state_after_event_1 =
                wait_for_state(&session, |state| state.get_keyspace(&keyspace).is_some()).await;

            let requests = drain_count(&mut metadata_requests);
            assert_eq!(
                requests, SCHEMA_FETCH_REQUESTS,
                "the control connection issued {requests} metadata requests, so the event \
                triggered something other than a partial schema fetch"
            );

            info!("Part 2: Creating table");

            // Another schema change, modifying the keyspace.
            session
                .ddl(format!("CREATE TABLE {keyspace}.tbl (a int PRIMARY KEY)"))
                .await
                .unwrap();

            // The event alone proves nothing - the driver must have re-read the
            // keyspace and published the result.
            let _state_after_event_2 = wait_for_state(&session, |state| {
                state
                    .get_keyspace(&keyspace)
                    .is_some_and(|ks| ks.tables.contains_key("tbl"))
            })
            .await;

            let requests = drain_count(&mut metadata_requests);
            assert_eq!(
                requests, SCHEMA_FETCH_REQUESTS,
                "the control connection issued {requests} metadata requests, so the event \
                triggered something other than a partial schema fetch"
            );

            info!("Part 3: Dropping keyspace");

            // Only one more thing left to test: Dropping a keyspace must
            // remove it from state without issuing any queries.

            // The checks are intentionally commented out.
            // When dropping a keyspace that contains some tables, Scylla can send the events in the wrong order:
            //     2026-08-21T16:12:16.255229Z DEBUG scylla::cluster::metadata::worker: Received server event: SchemaChange(KeyspaceChange { change_type: Dropped, keyspace_name: "test_rust_4cf8c3ab7e0940cc8970ef8c2397c1fe" })
            //     2026-08-21T16:12:16.255279Z DEBUG scylla::cluster::metadata::worker: Received server event: SchemaChange(TableChange { change_type: Dropped, keyspace_name: "test_rust_4cf8c3ab7e0940cc8970ef8c2397c1fe", object_name: "tbl" })
            //

            // let requests = drain_count(&mut metadata_requests).await;
            // assert_eq!(
            //     requests, 0,
            //     "No queries should be needed to drop a keyspace"
            // );

            // To avoid this, we can inject the event manually.

            inject_keyspace_drop_event(&running_proxy, &keyspace);

            let _state_after_event_3 =
                wait_for_state(&session, |state| state.get_keyspace(&keyspace).is_none()).await;

            let requests = drain_count(&mut metadata_requests);
            assert_eq!(
                requests, 0,
                "No requests should be needed for drop of a keyspace"
            );

            session
                .ddl(format!("DROP KEYSPACE {keyspace}"))
                .await
                .unwrap();

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }
}

/// What [`PeriodicFetchMode::FullMetadata`] exists for: a cluster whose
/// `SCHEMA_CHANGE` events cannot be relied upon. With every EVENT frame dropped
/// by the proxy, the driver has nothing to react to, and only the periodic full
/// fetch can bring the new keyspace into the metadata.
#[tokio::test]
async fn full_metadata_mode_picks_up_schema_changes_without_events() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let keyspace = unique_keyspace_name();
            let session = new_schema_watching_session(&proxy_uris, &translation_map, &keyspace)
                .periodic_metadata_fetch_mode(PeriodicFetchMode::FullMetadata)
                .build()
                .await
                .unwrap();
            wait_until_all_nodes_are_connected(3, &session).await;

            // Installed after the session is up, so that the REGISTER handshake
            // is untouched and only the announcements are lost.
            drop_all_events(&mut running_proxy);

            assert!(
                session
                    .get_cluster_state()
                    .get_keyspace(&keyspace)
                    .is_none()
            );

            create_keyspace(&session, &keyspace).await;
            session
                .ddl(format!("CREATE TABLE {keyspace}.tbl (a int PRIMARY KEY)"))
                .await
                .unwrap();

            let _state = tokio::time::timeout(
                FETCH_WAIT_TIMEOUT,
                wait_for_state(&session, |state| {
                    state
                        .get_keyspace(&keyspace)
                        .is_some_and(|ks| ks.tables.contains_key("tbl"))
                }),
            )
            .await
            .expect(
                "the periodic full fetch did not pick up the new keyspace, so the mode depends \
                on the events it is meant to work without",
            );

            session
                .ddl(format!("DROP KEYSPACE {keyspace}"))
                .await
                .unwrap();

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }
}

/// A host filter that accepts every node until told to reject one of them.
///
/// Flipping it between two topology fetches makes the second one find a
/// change - the node to disable - where the peer list itself has none.
struct SwitchableRejectFilter {
    rejected_node_ip: IpAddr,
    rejecting: AtomicBool,
}

impl SwitchableRejectFilter {
    fn for_node(rejected_node_ip: IpAddr) -> Self {
        Self {
            rejected_node_ip,
            rejecting: AtomicBool::new(false),
        }
    }

    fn start_rejecting(&self) {
        self.rejecting.store(true, Ordering::Relaxed);
    }
}

impl HostFilter for SwitchableRejectFilter {
    fn accept(&self, peer: &Peer) -> bool {
        !(self.rejecting.load(Ordering::Relaxed) && peer.address.ip() == self.rejected_node_ip)
    }
}

/// Builds a session that reacts to schema changes quickly and only for
/// `keyspace`.
///
/// The keyspace restriction is what makes the request counting of the schema
/// tests meaningful: the cluster is shared with the other tests, whose DDL
/// produces SCHEMA_CHANGE events of its own, and a restricted session fetches
/// nothing for the keyspaces it was told to ignore.
fn new_schema_watching_session(
    proxy_uris: &[String],
    translation_map: &std::collections::HashMap<SocketAddr, SocketAddr>,
    keyspace: &str,
) -> SessionBuilder {
    SessionBuilder::new()
        .known_node(proxy_uris[0].as_str())
        .address_translator(Arc::new(translation_map.clone()))
        .cluster_metadata_refresh_interval(SCHEMA_REFRESH_INTERVAL)
        // Off, so that the DDL of the tests is answered by the event handling
        // under test rather than by an explicit full refresh.
        .refresh_metadata_on_auto_schema_agreement(false)
        .keyspaces_to_fetch([keyspace])
}

async fn create_keyspace(session: &Session, keyspace: &str) {
    session
        .ddl(format!(
            "CREATE KEYSPACE {keyspace} WITH REPLICATION = \
            {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
        ))
        .await
        .unwrap();
}

/// Starts counting the metadata requests of the control connection.
///
/// Only the control connection registers for events, hence the registration
/// condition. The driver prepares its metadata statements, so what identifies a
/// fetch is the number of EXECUTEs, not any query text. Installed on demand, so
/// that the requests preceding the behaviour under test are not counted.
///
/// The error responses are captured too, for [`drain_count`] to tell
/// repreparations apart from metadata requests.
fn count_metadata_requests(running_proxy: &mut RunningProxy) -> MetadataRequestFeedback {
    let (execute_tx, executes) = mpsc::unbounded_channel();
    let (error_tx, errors) = mpsc::unbounded_channel();
    for node in running_proxy.running_nodes.iter_mut() {
        node.prepend_request_rules(vec![RequestRule(
            Condition::ConnectionRegisteredAnyEvent
                .and(Condition::RequestOpcode(RequestOpcode::Execute)),
            RequestReaction::noop().with_feedback_when_performed(execute_tx.clone()),
        )]);
        node.prepend_response_rules(vec![ResponseRule(
            Condition::ConnectionRegisteredAnyEvent
                .and(Condition::ResponseOpcode(ResponseOpcode::Error)),
            ResponseReaction::noop().with_feedback_when_performed(error_tx.clone()),
        )]);
    }
    MetadataRequestFeedback { executes, errors }
}

/// Waits until the published `ClusterState` satisfies `is_expected`.
async fn wait_for_state(
    session: &Session,
    is_expected: impl Fn(&Arc<ClusterState>) -> bool,
) -> Arc<ClusterState> {
    loop {
        let state = session.get_cluster_state();
        if is_expected(&state) {
            return state;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Counts the metadata requests the feedback channels hold. Repreparing a
/// statement the server evicted from its cache is not a request.
fn drain_count(feedback: &mut MetadataRequestFeedback) -> usize {
    let mut executes = 0;
    while feedback.executes.try_recv().is_ok() {
        executes += 1;
    }

    // An evicted statement costs an UNPREPARED error plus a second EXECUTE.
    // Other errors do not come with an EXECUTE: Cassandra, for example,
    // rejects preparing the Scylla-only schema tables.
    let mut unprepared = 0;
    while let Ok((frame, _shard)) = feedback.errors.try_recv() {
        let error =
            ErrorResponse::deserialize(&ProtocolFeatures::default(), &mut &frame.body[..]).unwrap();
        if matches!(error.error, DbError::Unprepared { .. }) {
            unprepared += 1;
        }
    }

    executes - unprepared
}

/// Makes the cluster look mute to the driver: every EVENT frame the server
/// sends is dropped by the proxy.
fn drop_all_events(running_proxy: &mut RunningProxy) {
    for node in running_proxy.running_nodes.iter_mut() {
        node.prepend_response_rules(vec![ResponseRule(
            Condition::ResponseOpcode(ResponseOpcode::Event),
            ResponseReaction::drop_frame(),
        )]);
    }
}
