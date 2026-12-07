use bytes::{Bytes, BytesMut};
use futures::future::try_join_all;
use itertools::Either;
use scylla::client::caching_session::CachingSession;
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::{GenericSessionBuilder, SessionBuilder, SessionBuilderKind};
use scylla::cluster::ClusterState;
use scylla::cluster::NodeRef;
use scylla::cluster::metadata::ColumnType;
use scylla::deserialize::value::DeserializeValue;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError, WriteType};
use scylla::frame::types::Consistency;
use scylla::policies::host_filter::AllowListHostFilter;
use scylla::policies::load_balancing::{
    FallbackPlan, LoadBalancingPolicy, NodeIdentifier, RoutingInfo, SingleTargetLoadBalancingPolicy,
};
use scylla::policies::retry::{
    DefaultRetrySession, FallthroughRetryPolicy, RequestInfo, RetryDecision, RetryPolicy,
    RetrySession,
};
use scylla::response::query_result::QueryResult;
use scylla::routing::Shard;
use scylla::serialize::batch::BatchValues;
use scylla::serialize::row::SerializeRow;
use scylla::serialize::value::SerializeValue;
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
use scylla::statement::unprepared::Statement;
use scylla_cql::frame::protocol_features::ProtocolFeatures;
use scylla_cql::frame::request::{DeserializableRequest, Startup};
use scylla_cql::frame::response::Supported;
use std::borrow::Cow;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::process::Command;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, iter};
use tokio::sync::mpsc;
use tracing::{error, warn};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use uuid::Uuid;

use scylla_proxy::{
    Condition, Node, Proxy, ProxyError, Reaction, RequestOpcode, RequestReaction, RequestRule,
    ResponseOpcode, ResponseReaction, ResponseRule, RunningProxy, ShardAwareness, WorkerError,
};

pub(crate) fn setup_tracing() {
    let testing_layer = tracing_subscriber::fmt::layer()
        .with_test_writer()
        .with_filter(tracing_subscriber::EnvFilter::from_default_env());
    let noop_layer = tracing_subscriber::fmt::layer().with_writer(std::io::sink);
    let _ = tracing_subscriber::registry()
        .with(testing_layer)
        .with(noop_layer)
        .try_init();
}

/// Spawns a tokio task. The tests call this function, not `tokio::spawn`.
pub(crate) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[expect(
        clippy::disallowed_methods,
        reason = "Tests spawn tasks that belong to no session"
    )]
    tokio::task::spawn(future)
}

/// A `tracing` writer that accumulates the emitted log text in memory, so that a test can assert
/// on log-only driver behaviour.
#[derive(Clone, Default)]
pub(crate) struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

impl CapturedLogs {
    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogs;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Drives `test_body` to completion with everything it logs at `level` or above appended to
/// `capture`.
///
/// The driver emits the logs a test may want to assert on from tasks it spawns itself, so the
/// capturing subscriber has to be active while those tasks are polled. A **scoped** subscriber
/// suffices because the runtime built here is current-thread, so it polls every task on this very
/// thread, inside the `with_default` scope - which is also what `#[tokio::test]` does, hence the
/// hand-rolled runtime rather than that attribute.
///
/// A global subscriber is deliberately not used: `cargo test` runs the whole integration binary in
/// one process, where only the first installation would win and the buffer would additionally
/// receive errors from tests running concurrently.
///
/// Being thread-local is also what keeps the capture free of errors logged by tests running
/// concurrently in the same process. The flip side is that anything the driver logs off this
/// thread - currently only `tokio::task::spawn_blocking` work - falls back to the global
/// subscriber and is not captured.
pub(crate) fn run_capturing_logs<F: Future>(
    capture: &CapturedLogs,
    level: tracing::Level,
    test_body: F,
) -> F::Output {
    let testing_layer = tracing_subscriber::fmt::layer()
        .with_test_writer()
        .with_filter(tracing_subscriber::EnvFilter::from_default_env());
    let capturing_layer = tracing_subscriber::fmt::layer()
        .with_writer(capture.clone())
        .with_filter(tracing_subscriber::filter::LevelFilter::from_level(level));
    let subscriber = tracing_subscriber::registry()
        .with(testing_layer)
        .with(capturing_layer);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tracing::subscriber::with_default(subscriber, || runtime.block_on(test_body))
}

/// Finds the local IP address for a given destination IP address.
///
/// This function uses the `ip route get` command to get the routing information for the destination IP.
pub(crate) fn find_local_ip_for_destination(dest: IpAddr) -> Option<IpAddr> {
    let output = Command::new("ip")
        .arg("route")
        .arg("get")
        .arg(dest.to_string())
        .output()
        .ok()?;

    let output_str = std::str::from_utf8(&output.stdout).ok()?;

    // Example output for `ip route get 172.42.0.2`:
    //
    // 172.42.0.2 dev br-1e395ce79670 src 172.42.0.1 uid 1000
    //     cache
    let local_ip_str = output_str
        .split_whitespace()
        .skip_while(|s| *s != "src")
        .nth(1)?;

    IpAddr::from_str(local_ip_str).ok()
}

pub(crate) fn unique_keyspace_name() -> String {
    let id = Uuid::new_v4();
    let name = format!("test_rust_{}", id.as_simple(),);
    println!("Unique name: {name}");
    name
}

pub(crate) async fn test_with_3_node_cluster(
    shard_awareness: ShardAwareness,
    test: impl AsyncFnOnce([String; 3], HashMap<SocketAddr, SocketAddr>, RunningProxy) -> RunningProxy,
) -> Result<(), ProxyError> {
    let real1_uri = env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string());
    let proxy1_uri = format!("{}:9042", scylla_proxy::get_exclusive_local_address());
    let real2_uri = env::var("SCYLLA_URI2").unwrap_or_else(|_| "172.42.0.3:9042".to_string());
    let proxy2_uri = format!("{}:9042", scylla_proxy::get_exclusive_local_address());
    let real3_uri = env::var("SCYLLA_URI3").unwrap_or_else(|_| "172.42.0.4:9042".to_string());
    let proxy3_uri = format!("{}:9042", scylla_proxy::get_exclusive_local_address());

    let real1_addr = SocketAddr::from_str(real1_uri.as_str()).unwrap();
    let proxy1_addr = SocketAddr::from_str(proxy1_uri.as_str()).unwrap();
    let real2_addr = SocketAddr::from_str(real2_uri.as_str()).unwrap();
    let proxy2_addr = SocketAddr::from_str(proxy2_uri.as_str()).unwrap();
    let real3_addr = SocketAddr::from_str(real3_uri.as_str()).unwrap();
    let proxy3_addr = SocketAddr::from_str(proxy3_uri.as_str()).unwrap();

    let proxy = Proxy::new(
        [
            (proxy1_addr, real1_addr),
            (proxy2_addr, real2_addr),
            (proxy3_addr, real3_addr),
        ]
        .map(|(proxy_addr, real_addr)| {
            Node::builder()
                .real_address(real_addr)
                .proxy_address(proxy_addr)
                .shard_awareness(shard_awareness)
                .build()
        }),
    );

    let translation_map = proxy.translation_map();
    let running_proxy = proxy.run().await.unwrap();

    let running_proxy = test(
        [proxy1_uri, proxy2_uri, proxy3_uri],
        translation_map,
        running_proxy,
    )
    .await;

    running_proxy.finish().await
}

/// Retry policy for tests running LWTs. Retries the transient LWT failures
/// of the shared test cluster on the same target, so that assertions about
/// which node served a request still hold.
#[derive(Debug)]
pub(crate) struct LwtRetryPolicy {
    /// Whether to retry an LWT whose commit timed out. Such an LWT has already
    /// been applied, so the retry reports it as not applied. Tests asserting
    /// on LWT results must not retry it.
    pub(crate) retry_commit_timeouts: bool,
}
pub(crate) struct LwtRetryPolicySession {
    retries_left: usize,
    retry_commit_timeouts: bool,
    inner: DefaultRetrySession,
}

impl LwtRetryPolicySession {
    const MAX_RETRIES: usize = 20;
}

impl RetryPolicy for LwtRetryPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(LwtRetryPolicySession {
            retries_left: LwtRetryPolicySession::MAX_RETRIES,
            retry_commit_timeouts: self.retry_commit_timeouts,
            inner: DefaultRetrySession::new(),
        })
    }
}

impl RetrySession for LwtRetryPolicySession {
    fn decide_should_retry(&mut self, request_info: RequestInfo) -> RetryDecision {
        let is_transient_lwt_error = match request_info.error {
            // The first LWT on a table makes the server create its Paxos state
            // table, a schema change that is slow while other tests run DDL.
            // LWTs waiting for it time out.
            // A timeout at a non-serial consistency happens in the commit phase,
            // after the LWT has been decided.
            RequestAttemptError::DbError(
                DbError::WriteTimeout {
                    write_type: WriteType::Cas,
                    consistency,
                    ..
                },
                _,
            ) => consistency.is_serial() || self.retry_commit_timeouts,
            // That schema change goes through Raft group 0, whose read barrier
            // can time out as well; the server reports it as an internal error.
            RequestAttemptError::DbError(DbError::ServerError, message) => {
                message.contains("raft operation") && message.contains("timed out")
            }
            // Scylla bug: https://scylladb.atlassian.net/browse/SCYLLADB-3194
            RequestAttemptError::DbError(
                DbError::WriteFailure {
                    write_type: WriteType::Cas,
                    consistency: Consistency::LocalSerial,
                    ..
                },
                message,
            ) => message.contains("Failed to prepare ballot"),
            _ => false,
        };

        if !is_transient_lwt_error {
            return self.inner.decide_should_retry(request_info);
        }

        if self.retries_left == 0 {
            // Panic explicitly so that we know that retry policy worked, but
            // error kept happening.
            panic!(
                "Transient LWT error happened {} times in a row! e: {}",
                Self::MAX_RETRIES,
                request_info.error
            );
        }
        self.retries_left -= 1;
        RetryDecision::RetrySameTarget(None)
    }

    fn reset(&mut self) {
        self.retries_left = Self::MAX_RETRIES;
        self.inner.reset();
    }
}

/// Whether the server lists `feature` in `system.local.supported_features`.
/// Always `false` on Cassandra.
pub(crate) async fn supports_feature(session: &Session, feature: &str) -> bool {
    // Asked from the server rather than read from the cached schema, which
    // has no columns under `fetch_full_schema_metadata(false)`.
    let mut statement =
        Statement::new("SELECT supported_features FROM system.local WHERE key='local'");
    // Some tests use retry policies that turn errors into successes, which
    // would hide the `Invalid` error below.
    statement.set_retry_policy(Some(Arc::new(FallthroughRetryPolicy::new())));

    let result = match session.query_unpaged(statement, ()).await {
        Ok(result) => result,
        // Cassandra has no such column.
        Err(ExecutionError::LastAttemptError(RequestAttemptError::DbError(
            DbError::Invalid,
            _,
        ))) => return false,
        // Not `false`: that would silently disable the test gated on it.
        Err(error) => panic!("failed to read system.local.supported_features: {error}"),
    };

    let result = result.into_rows_result().unwrap();
    let (features,): (Option<&str>,) = result.single_row().unwrap();

    features
        .unwrap_or_default()
        .split(',')
        .any(|f| f == feature)
}

/// Whether the server advertises the `TABLETS` feature.
pub(crate) async fn scylla_supports_tablets(session: &Session) -> bool {
    supports_feature(session, "TABLETS").await
}

/// Returns the `CREATE KEYSPACE` option that disables tablets, if the cluster supports
/// tablets but does not support the given cluster feature - and an empty string otherwise.
///
/// ScyllaDB gained support for various functionalities on tablet keyspaces gradually,
/// each guarded by its own `*_WITH_TABLETS` cluster feature (`CDC_WITH_TABLETS`,
/// `LWT_WITH_TABLETS`, `VIEWS_WITH_TABLETS`, `COUNTERS_WITH_TABLETS`). A test relying on
/// such a functionality should run on the default, tablet-enabled setup wherever the
/// server supports it, and fall back to vnodes on older servers that do not.
pub(crate) async fn disable_tablets_unless_supported(
    session: &Session,
    feature: &str,
) -> &'static str {
    if scylla_supports_tablets(session).await && !supports_feature(session, feature).await {
        " AND TABLETS = {'enabled': false}"
    } else {
        ""
    }
}

// Creates a generic session builder based on conditional compilation configuration
// For SessionBuilder of DefaultMode type, adds localhost to known hosts, as all of the tests
// connect to localhost.
pub(crate) fn create_new_session_builder() -> GenericSessionBuilder<impl SessionBuilderKind> {
    let session_builder = {
        use scylla::client::session_builder::SessionBuilder;

        let uri = std::env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string());

        SessionBuilder::new().known_node(uri)
    };

    // The reason why we enable so long waiting for TracingInfo is... Cassandra. (Yes, again.)
    // In Cassandra Java Driver, the wait time for tracing info is 10 seconds, so here we do the same.
    // However, as Scylla usually gets TracingInfo ready really fast (our default interval is hence 3ms),
    // we stick to a not-so-much-terribly-long interval here.
    session_builder
        .tracing_info_fetch_attempts(NonZeroU32::new(200).unwrap())
        .tracing_info_fetch_interval(Duration::from_millis(50))
}

// Shorthands for better readability.
// Copied from Scylla because we don't want to make it public there.
pub(crate) trait DeserializeOwnedValue:
    for<'frame, 'metadata> DeserializeValue<'frame, 'metadata>
{
}
impl<T> DeserializeOwnedValue for T where
    T: for<'frame, 'metadata> DeserializeValue<'frame, 'metadata>
{
}

// This LBP produces a predictable query plan - it order the nodes
// by position in the ring.
// This is to make sure that all DDL queries land on the same node,
// to prevent errors from concurrent DDL queries executed on different nodes.
#[derive(Debug)]
struct SchemaQueriesLBP;

impl LoadBalancingPolicy for SchemaQueriesLBP {
    fn pick<'a>(
        &'a self,
        _query: &'a RoutingInfo,
        cluster: &'a ClusterState,
    ) -> Option<(NodeRef<'a>, Option<Shard>)> {
        // I'm not sure if Scylla can handle concurrent DDL queries to different shard,
        // in other words if its local lock is per-node or per shard.
        // Just to be safe, let's use explicit shard.
        cluster.get_nodes_info().first().map(|node| (node, Some(0)))
    }

    fn fallback<'a>(
        &'a self,
        _query: &'a RoutingInfo,
        cluster: &'a ClusterState,
    ) -> FallbackPlan<'a> {
        Box::new(cluster.get_nodes_info().iter().map(|node| (node, Some(0))))
    }

    fn name(&self) -> String {
        "SchemaQueriesLBP".to_owned()
    }
}

#[derive(Debug, Default)]
struct SchemaQueriesRetrySession {
    count: usize,
}

impl RetrySession for SchemaQueriesRetrySession {
    fn decide_should_retry(&mut self, request_info: RequestInfo) -> RetryDecision {
        match request_info.error {
            RequestAttemptError::DbError(DbError::ServerError, s)
                if s == "Failed to apply group 0 change due to concurrent modification" =>
            {
                self.count += 1;
                // Give up if there are many failures.
                // In this case we really should do something about it in the
                // core, because it is absurd for DDL queries to fail this often.
                if self.count >= 10 {
                    error!(
                        "Received TENTH(!) group 0 concurrent modification error during DDL. Please fix Scylla Core."
                    );
                    RetryDecision::DontRetry
                } else {
                    warn!(
                        "Received group 0 concurrent modification error during DDL. Performing retry #{}.",
                        self.count
                    );
                    RetryDecision::RetrySameTarget(None)
                }
            }
            _ => RetryDecision::DontRetry,
        }
    }

    fn reset(&mut self) {
        *self = Default::default()
    }
}

#[derive(Debug)]
struct SchemaQueriesRetryPolicy;

impl RetryPolicy for SchemaQueriesRetryPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(SchemaQueriesRetrySession::default())
    }
}

fn apply_ddl_lbp(query: &mut Statement) {
    let policy = query
        .get_execution_profile_handle()
        .map(|profile| profile.pointee_to_builder())
        .unwrap_or(ExecutionProfile::builder())
        .load_balancing_policy(Arc::new(SchemaQueriesLBP))
        .retry_policy(Arc::new(SchemaQueriesRetryPolicy))
        .build();
    query.set_execution_profile_handle(Some(policy.into_handle()));
}

// This is just to make it easier to call the above function:
// we'll be able to do session.ddl(...) instead of perform_ddl(&session, ...)
// or something like that.
#[async_trait::async_trait]
pub(crate) trait PerformDDL {
    async fn ddl(&self, query: impl Into<Statement> + Send) -> Result<(), ExecutionError>;
}

#[async_trait::async_trait]
impl PerformDDL for Session {
    async fn ddl(&self, query: impl Into<Statement> + Send) -> Result<(), ExecutionError> {
        let mut query = query.into();
        apply_ddl_lbp(&mut query);
        self.query_unpaged(query, &[]).await.map(|_| ())
    }
}

#[async_trait::async_trait]
impl PerformDDL for CachingSession {
    async fn ddl(&self, query: impl Into<Statement> + Send) -> Result<(), ExecutionError> {
        let mut query = query.into();
        apply_ddl_lbp(&mut query);
        self.execute_unpaged(query, &[]).await.map(|_| ())
    }
}

/// Calculates a list of nodes host ids, in the same order as passed proxy_uris.
/// Useful if a test wants to set rules on some node, and then send requests to this node.
pub(crate) fn calculate_proxy_host_ids(
    proxy_uris: &[String],
    translation_map: &HashMap<SocketAddr, SocketAddr>,
    session: &Session,
) -> Vec<Uuid> {
    // First we calculate lists of proxy and real ips of nodes.
    // Why only ips? Because they are always unique (at least in tests, but it should be true as a general statement too),
    // and dealing with ports would complicate code.
    let proxy_ips: Vec<IpAddr> = proxy_uris
        .iter()
        .map(|uri| uri.as_str().parse::<SocketAddr>().unwrap().ip())
        .collect::<Vec<_>>();

    let real_node_ips: Vec<IpAddr> = {
        let reversed_translation_map = translation_map
            .iter()
            .map(|(a, b)| (b.ip(), a.ip()))
            .collect::<HashMap<_, _>>();

        proxy_uris
            .iter()
            .map(|uri| {
                *reversed_translation_map
                    .get(&uri.as_str().parse::<SocketAddr>().unwrap().ip())
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(proxy_ips.len(), real_node_ips.len());

    let state = session.get_cluster_state();
    let nodes = state.get_nodes_info();

    // Now we can generate a list of host ids, by iterating over IPs, finding matching `Node` object
    // and retrieving its `host_id`.
    // Each Node object has either translated or untranslated address inside, so we need to
    // compare against both when searching.
    let host_ids: Vec<Uuid> = proxy_ips
        .into_iter()
        .zip(real_node_ips)
        .map(|(proxy_ip, real_ip)| {
            let node = nodes
                .iter()
                .find(|n| n.address.ip() == proxy_ip || n.address.ip() == real_ip)
                .unwrap();
            node.host_id
        })
        .collect();

    assert_eq!(host_ids.len(), proxy_uris.len());
    host_ids
}

async fn for_each_target_execute<T>(
    cluster: &ClusterState,
    execute: impl AsyncFn(Arc<scylla::cluster::Node>, Option<Shard>) -> Result<T, ExecutionError>,
) -> Result<Vec<T>, ExecutionError> {
    let tasks = cluster.get_nodes_info().iter().flat_map(|node| {
        let maybe_shard_count: Option<u16> = node.sharder().map(|sharder| sharder.nr_shards.into());
        match maybe_shard_count {
            Some(shard_count) => Either::Left(
                (0..shard_count).map(|shard| execute(node.clone(), Some(shard as u32))),
            ),
            None => Either::Right(std::iter::once(execute(node.clone(), None))),
        }
    });

    try_join_all(tasks).await
}

/// Runs `attempt`, retrying while concurrent tablet migrations invalidate what it observed.
///
/// Tablet migrations run in the background and can move a tablet's replicas -- or, for a
/// strongly-consistent table, its Raft leader -- while a test is measuring routing, which makes
/// an otherwise correct driver look wrong. `snapshot` captures the server-side tablet state
/// before and after each attempt: if the attempt failed but the snapshot is unchanged, the
/// failure is real and we panic; if it changed, a migration raced the test, so we retry.
///
/// The snapshot type is left to the caller, since different tests care about different amounts
/// of detail. Any value that compares equal iff "nothing relevant moved" works.
pub(crate) async fn with_migration_retry<Snapshot, TakeSnapshot, Attempt>(
    mut snapshot: TakeSnapshot,
    mut attempt: Attempt,
) where
    Snapshot: PartialEq,
    TakeSnapshot: AsyncFnMut() -> Snapshot,
    Attempt: AsyncFnMut(&Snapshot) -> Result<(), String>,
{
    const MAX_ATTEMPTS: usize = 5;

    let mut last_error = None;
    for _ in 0..MAX_ATTEMPTS {
        let before = snapshot().await;
        match attempt(&before).await {
            Ok(()) => return,
            Err(error) => {
                if snapshot().await == before {
                    // We failed, but there was no migration.
                    panic!("Test attempt failed despite no migration. Error: {error}");
                }
                // There was a migration, let's try again.
                tracing::info!("Tablet migration detected, retrying the attempt. Error: {error}");
                last_error = Some(error);
            }
        }
    }
    panic!(
        "There was a tablet migration during each of the {MAX_ATTEMPTS} attempts! \
         Last error: {}",
        last_error.unwrap()
    );
}

pub(crate) async fn execute_prepared_statement_everywhere(
    session: &Session,
    cluster: &ClusterState,
    statement: &PreparedStatement,
    values: &dyn SerializeRow,
) -> Result<Vec<QueryResult>, ExecutionError> {
    for_each_target_execute(cluster, async move |node, shard| {
        let mut stmt = statement.clone();
        let values_ref = &values;
        let policy = SingleTargetLoadBalancingPolicy::new(NodeIdentifier::Node(node), shard);
        stmt.set_load_balancing_policy(Some(policy));

        session.execute_unpaged(&stmt, values_ref).await
    })
    .await
}

pub(crate) async fn execute_batch_everywhere(
    session: &Session,
    cluster: &ClusterState,
    batch: &Batch,
    values: &(impl BatchValues + ?Sized),
) -> Result<Vec<QueryResult>, ExecutionError> {
    for_each_target_execute(cluster, async move |node, shard| {
        let policy = SingleTargetLoadBalancingPolicy::new(NodeIdentifier::Node(node), shard);

        let mut batch = batch.clone();
        batch.set_load_balancing_policy(Some(policy));

        session.batch(&batch, values).await
    })
    .await
}

pub(crate) async fn execute_unprepared_statement_everywhere(
    session: &Session,
    cluster: &ClusterState,
    statement: &Statement,
    values: &dyn SerializeRow,
) -> Result<Vec<QueryResult>, ExecutionError> {
    for_each_target_execute(cluster, async move |node, shard| {
        let policy = SingleTargetLoadBalancingPolicy::new(NodeIdentifier::Node(node), shard);

        let mut statement = statement.clone();
        statement.set_load_balancing_policy(Some(policy));

        session.query_unpaged(statement, values).await
    })
    .await
}

/// Whether `system.clients` has the `client_options` column. It was added in some
/// ScyllaDB version, so tests relying on it detect it instead of checking the version.
pub(crate) async fn system_clients_has_client_options(session: &Session) -> bool {
    session
        .query_unpaged(
            "SELECT column_name FROM system_schema.columns \
             WHERE keyspace_name = 'system' AND table_name = 'clients' \
             AND column_name = 'client_options'",
            &[],
        )
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .rows::<(String,)>()
        .unwrap()
        .next()
        .is_some()
}

/// The `STARTUP` options of `session`'s connections to `node`, read from `system.clients`.
/// The table is node-local, so it lists only the connections to `node`.
pub(crate) async fn session_client_options(
    session: &Session,
    node: NodeRef<'_>,
) -> Vec<HashMap<String, String>> {
    let mut statement = Statement::new("SELECT client_options FROM system.clients");
    statement.set_load_balancing_policy(Some(SingleTargetLoadBalancingPolicy::new(
        NodeIdentifier::Node(Arc::clone(node)),
        None,
    )));
    let session_id = session.session_id().to_string();
    session
        .query_unpaged(statement, &[])
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .rows::<(Option<HashMap<String, String>>,)>()
        .unwrap()
        .filter_map(|row| row.unwrap().0)
        .filter(|options| options.get("SESSION_ID") == Some(&session_id))
        .collect()
}

pub(crate) const HEALTHCHECK_QUERY: &str = "SELECT host_id FROM system.local WHERE key='local'";

/// Checks that the session is connected to a cluster with expected number of nodes,
/// that all nodes are connected (UP) and that a simple query can be executed everywhere.
#[cfg_attr(
    not(any(
        all(scylla_unstable, feature = "unstable-host-listener"),
        all(feature = "openssl-010", feature = "rustls-023")
    )),
    expect(dead_code)
)]
pub(crate) async fn check_session_works_and_fully_connected(
    expected_nodes: usize,
    session: &Session,
) {
    let state = session.get_cluster_state();
    assert_eq!(state.get_nodes_info().len(), expected_nodes);
    assert!(
        state
            .get_nodes_info()
            .iter()
            .inspect(|node| {
                tracing::debug!(
                    "Node {}, address: {}, connected: {}",
                    node.host_id,
                    node.address,
                    node.is_connected()
                )
            })
            .all(|node| node.is_connected())
    );
    execute_unprepared_statement_everywhere(session, &state, &HEALTHCHECK_QUERY.into(), &())
        .await
        .unwrap();
}

/// Upper bound for [`wait_until_all_nodes_are_connected`]. Generous, because it is
/// only ever reached when the driver fails to connect at all.
const ALL_NODES_CONNECTED_TIMEOUT: Duration = Duration::from_secs(10);

/// Waits until the driver knows `expected_nodes` nodes and holds a connection pool
/// for each of them.
///
/// Polling is unavoidable here: pool filling is asynchronous and the driver exposes
/// no completion signal for it. 1ms polls keep the wait imperceptible.
///
/// Beware that `Node::is_connected()` only means the pool holds *at least one*
/// connection, not that it reached its configured size. A test that must not race
/// with pool filling - e.g. one observing per-connection traffic - should therefore
/// also pin the pool to a single connection per node with `PoolSize::PerHost(1)`,
/// which makes the two coincide.
///
/// # Panics
///
/// Panics if the nodes do not all become connected within
/// [`ALL_NODES_CONNECTED_TIMEOUT`].
pub(crate) async fn wait_until_all_nodes_are_connected(expected_nodes: usize, session: &Session) {
    let wait = async {
        loop {
            {
                let state = session.get_cluster_state();
                let nodes = state.get_nodes_info();
                if nodes.len() == expected_nodes && nodes.iter().all(|node| node.is_connected()) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };

    tokio::time::timeout(ALL_NODES_CONNECTED_TIMEOUT, wait)
        .await
        .unwrap_or_else(|_| {
            let state = session.get_cluster_state();
            let seen: Vec<_> = state
                .get_nodes_info()
                .iter()
                .map(|node| (node.host_id, node.address, node.is_connected()))
                .collect();
            panic!(
                "Timed out after {ALL_NODES_CONNECTED_TIMEOUT:?} waiting for {expected_nodes} \
                 connected nodes; driver sees (host_id, address, connected): {seen:?}"
            )
        });
}

/// Upper bound for [`wait_until_all_shards_are_connected`].
const ALL_SHARDS_CONNECTED_TIMEOUT: Duration = Duration::from_secs(30);

/// Waits until the driver holds a connection to every shard of every node.
///
/// Pool filling is asynchronous and, through the proxy, needs retries to reach
/// every shard. Meanwhile a request meant for a shard without a connection is
/// sent to another shard of the node, which a test asserting on shard-level
/// routing would see as a misroute. The driver exposes no per-shard pool
/// state, so each shard is probed with a request pinned to it.
///
/// # Panics
///
/// Panics if the pools are not full within [`ALL_SHARDS_CONNECTED_TIMEOUT`].
pub(crate) async fn wait_until_all_shards_are_connected(session: &Session) {
    let statement = Statement::new(HEALTHCHECK_QUERY);
    let wait = async {
        loop {
            let state = session.get_cluster_state();
            let probes = for_each_target_execute(&state, async |node, shard| {
                let mut statement = statement.clone();
                statement.set_load_balancing_policy(Some(SingleTargetLoadBalancingPolicy::new(
                    NodeIdentifier::Node(node.clone()),
                    shard,
                )));
                let result = session.query_unpaged(statement, ()).await?;
                let coordinator = result.request_coordinator();
                Ok(coordinator.node().host_id == node.host_id && coordinator.shard() == shard)
            })
            .await;
            let all_reached = match probes {
                Ok(reached) => reached.into_iter().all(|reached| reached),
                // A node without any usable connection yet fails the probe.
                Err(_) => false,
            };
            if all_reached {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };

    tokio::time::timeout(ALL_SHARDS_CONNECTED_TIMEOUT, wait)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Timed out after {ALL_SHARDS_CONNECTED_TIMEOUT:?} waiting for connections to all shards"
            )
        });
}

pub(crate) struct SerializeValueWithFakeType<'typ, T> {
    fake_type: ColumnType<'typ>,
    value: T,
}

impl<T: SerializeValue> SerializeValue for SerializeValueWithFakeType<'_, T> {
    fn serialize<'b>(
        &self,
        _typ: &ColumnType,
        writer: scylla_cql::serialize::CellWriter<'b>,
    ) -> Result<scylla::serialize::writers::WrittenCellProof<'b>, scylla::errors::SerializationError>
    {
        <T as SerializeValue>::serialize(&self.value, &self.fake_type, writer)
    }
}

impl<'typ, T> SerializeValueWithFakeType<'typ, T> {
    pub(crate) fn new(value: T, fake_type: ColumnType<'typ>) -> Self {
        Self { fake_type, value }
    }
}

// Reads the hashmap of supported connection features from given endpoint.
// It is implemented using proxy, and session configured to be cheap to create.
// Better alternative would be to use scylla-cql to manually create a single connection
// and send OPTIONS request. If performance becomes a problem, we can do this.
pub(crate) async fn fetch_negotiated_features(server: Option<String>) -> ProtocolFeatures {
    let real1_uri =
        server.unwrap_or(env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string()));
    let proxy1_uri = format!("{}:9042", scylla_proxy::get_exclusive_local_address());
    let real1_addr = SocketAddr::from_str(real1_uri.as_str()).unwrap();
    let proxy1_addr = SocketAddr::from_str(proxy1_uri.as_str()).unwrap();

    let proxy = Proxy::new([(proxy1_addr, real1_addr)].map(|(proxy_addr, real_addr)| {
        Node::builder()
            .real_address(real_addr)
            .proxy_address(proxy_addr)
            .shard_awareness(ShardAwareness::Unaware)
            .build()
    }));

    let translation_map = proxy.translation_map();
    let mut running_proxy = proxy.run().await.unwrap();

    let (startup_feedback_tx, mut startup_feedback_rx) = mpsc::unbounded_channel();
    let (supported_feedback_tx, mut supported_feedback_rx) = mpsc::unbounded_channel();
    running_proxy.running_nodes[0].change_request_rules(Some(vec![RequestRule(
        Condition::RequestOpcode(RequestOpcode::Startup),
        RequestReaction::noop().with_feedback_when_performed(startup_feedback_tx),
    )]));
    running_proxy.running_nodes[0].change_response_rules(Some(vec![ResponseRule(
        Condition::ResponseOpcode(ResponseOpcode::Supported),
        ResponseReaction::noop().with_feedback_when_performed(supported_feedback_tx),
    )]));

    let _session = SessionBuilder::new()
        .address_translator(Arc::new(translation_map))
        // Rejects every node, so that no pools are opened.
        .host_filter(Arc::new(
            AllowListHostFilter::new(iter::empty::<&str>()).unwrap(),
        ))
        .disallow_shard_aware_port(true)
        .fetch_schema_metadata(false)
        .keyspaces_to_fetch(std::iter::empty::<String>())
        .known_node(proxy1_uri)
        .build()
        .await;

    let supported_frame = supported_feedback_rx.recv().await.unwrap().0;
    let mut supported = Supported::deserialize(&mut &*supported_frame.body)
        .unwrap()
        .options;
    let startup_frame = startup_feedback_rx.recv().await.unwrap().0;
    let startup = Startup::deserialize(&mut &*startup_frame.body, &Default::default())
        .unwrap()
        .options;
    // We only want to return negotiated features.
    supported.retain(|key, _| startup.contains_key(&Cow::Borrowed(key.as_str())));

    // The control connection's node is rejected too, so the driver drops that
    // connection once it fetched metadata on it.
    match running_proxy.finish().await {
        Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{err}"),
    }

    ProtocolFeatures::parse_from_supported(&supported)
}

/// Flags of the result metadata in a RESULT:Rows response.
///
/// They are read straight from the response body, so that tests can check
/// what the server sent rather than how the driver parsed it.
pub(crate) struct RowsMetadataFlags {
    pub(crate) no_metadata: bool,
    pub(crate) metadata_changed: bool,
}

impl RowsMetadataFlags {
    /// Reads the flags from the body of a RESULT response, with its extensions
    /// already parsed. Returns `None` if the result is not of kind Rows.
    pub(crate) fn from_result_body(mut body: &[u8]) -> Option<Self> {
        const ROWS_KIND: i32 = 0x0002;
        const NO_METADATA: i32 = 0x0004;
        const METADATA_CHANGED: i32 = 0x0008;

        let kind = scylla_cql::frame::types::read_int(&mut body).unwrap();
        if kind != ROWS_KIND {
            return None;
        }
        let flags = scylla_cql::frame::types::read_int(&mut body).unwrap();
        Some(Self {
            no_metadata: flags & NO_METADATA != 0,
            metadata_changed: flags & METADATA_CHANGED != 0,
        })
    }
}

/// A retry policy that captures the consistency seen on the second failure.
///
/// On the first `decide_should_retry` call it returns
/// `RetrySameTarget(Some(Consistency::Two))`, simulating a consistency
/// downgrade to `Two`.  On every subsequent call it sends
/// `request_info.consistency` to the channel and returns `DontRetry`.
///
/// This is used by regression tests for the bug where the session/pager
/// passed the original query consistency instead of `current_consistency`
/// to `RequestInfo`.
#[derive(Debug)]
pub(crate) struct CapturingRetryPolicy(pub(crate) mpsc::UnboundedSender<Consistency>);

impl RetryPolicy for CapturingRetryPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(CapturingRetrySession {
            tx: self.0.clone(),
            call_count: 0,
        })
    }
}

pub(crate) struct CapturingRetrySession {
    tx: mpsc::UnboundedSender<Consistency>,
    call_count: u32,
}

impl RetrySession for CapturingRetrySession {
    fn decide_should_retry(&mut self, request_info: RequestInfo) -> RetryDecision {
        self.call_count += 1;
        match self.call_count {
            // First failure: simulate a consistency downgrade (All → Two).
            1 => RetryDecision::RetrySameTarget(Some(Consistency::Two)),
            // Second failure: record what consistency was reported.
            _ => {
                let _ = self.tx.send(request_info.consistency);
                RetryDecision::DontRetry
            }
        }
    }

    fn reset(&mut self) {
        self.call_count = 0;
    }
}

/// Builds the body of an EVENT frame for `addr`: `[string] event_type`,
/// `[string] change`, `[inet] addr` - the shape shared by `STATUS_CHANGE` and
/// `TOPOLOGY_CHANGE` events.
fn cluster_change_event_body(event_type: &str, change: &str, addr: SocketAddr) -> Bytes {
    use scylla_cql::frame::types::{write_inet, write_string};

    let mut body = BytesMut::new();
    write_string(event_type, &mut body).unwrap();
    write_string(change, &mut body).unwrap();
    write_inet(addr, &mut body);
    body.freeze()
}

fn keyspace_drop_event_body(keyspace: &str) -> Bytes {
    use scylla_cql::frame::types::write_string;

    let mut body = BytesMut::new();
    write_string("SCHEMA_CHANGE", &mut body).unwrap();
    write_string("DROPPED", &mut body).unwrap();
    write_string("KEYSPACE", &mut body).unwrap();
    write_string(keyspace, &mut body).unwrap();
    body.freeze()
}

/// Injects a forged event into every proxy node's control connections.
///
/// Only one of the proxied nodes hosts the driver's control connection, hence
/// the broadcast; at least one injection must have found a registered control
/// connection.
fn inject_event_to_ccs(running_proxy: &RunningProxy, body: Bytes) {
    let injected = running_proxy
        .running_nodes
        .iter()
        .filter(|node| node.inject_event_to_cc(body.clone()))
        .count();
    assert!(
        injected > 0,
        "no proxy node had a registered control connection to inject the event into"
    );
}

/// Injects a forged `STATUS_CHANGE DOWN` event for `addr`.
pub(crate) fn inject_status_change_down(running_proxy: &RunningProxy, addr: SocketAddr) {
    inject_event_to_ccs(
        running_proxy,
        cluster_change_event_body("STATUS_CHANGE", "DOWN", addr),
    );
}

/// Injects a forged `STATUS_CHANGE UP` event for `addr`.
pub(crate) fn inject_status_change_up(running_proxy: &RunningProxy, addr: SocketAddr) {
    inject_event_to_ccs(
        running_proxy,
        cluster_change_event_body("STATUS_CHANGE", "UP", addr),
    );
}

/// Injects a forged `TOPOLOGY_CHANGE NEW_NODE` event for `addr`.
pub(crate) fn inject_topology_change_new_node(running_proxy: &RunningProxy, addr: SocketAddr) {
    inject_event_to_ccs(
        running_proxy,
        cluster_change_event_body("TOPOLOGY_CHANGE", "NEW_NODE", addr),
    );
}

/// Injects a forged `TOPOLOGY_CHANGE MOVED_NODE` event for `addr`.
pub(crate) fn inject_topology_change_moved_node(running_proxy: &RunningProxy, addr: SocketAddr) {
    inject_event_to_ccs(
        running_proxy,
        cluster_change_event_body("TOPOLOGY_CHANGE", "MOVED_NODE", addr),
    );
}

/// Injects a forged `SCHEMA_CHANGE DROPPED KEYSPACE` event for `ks`.
pub(crate) fn inject_keyspace_drop_event(running_proxy: &RunningProxy, ks: &str) {
    inject_event_to_ccs(running_proxy, keyspace_drop_event_body(ks));
}
