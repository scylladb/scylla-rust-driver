//! `Session` is the main object used in the driver.
//!
//! It manages all connections to the cluster and allows to execute CQL requests.

use super::execution::RequestPaging;
use super::execution_profile::{ExecutionProfile, ExecutionProfileHandle};
use super::in_flight::{InFlightGuard, InFlightRequests};
use super::pager::QueryPager;
use super::{Compression, PoolSize, SelfIdentity, WriteCoalescingDelay};
use crate::authentication::AuthenticatorProvider;
use crate::client::client_routes::ClientRoutesConfig;
use crate::client::driver_config::DriverConfigReporter;
use crate::client::execution::{
    NodeAttemptTarget, Request, RequestExecutionOutcome, RequestExecutionParams, RunRequestResult,
    choose_tablet_block_hint,
};
use crate::cluster::control_connection::MetadataRequestTimeouts;
use crate::cluster::metadata::{
    PeriodicFetchMode, SchemaMetadataFetchLevel, SchemaMetadataFetchMode,
};
use crate::cluster::node::KnownNode;
use crate::cluster::{Cluster, ClusterNeatDebug, ClusterState};
use crate::errors::DbError;
use crate::errors::{
    BadQuery, BrokenConnectionError, ConnectionPoolError, ExecutionError, MetadataError,
    NewSessionError, PagerExecutionError, PrepareError, RequestAttemptError, RequestError,
    SchemaAgreementError, SessionShutDownError, TracingError, UseKeyspaceError,
};
use crate::frame::request::batch::BatchRoutingHint;
use crate::frame::response::NonErrorResponse;
use crate::frame::response::result;
use crate::network::tls::TlsProvider;
use crate::network::{
    Connection, ConnectionConfig, ExecuteArgs, PoolConfig, TcpSocketOptions, VerifiedKeyspaceName,
};
use crate::observability::driver_tracing::{RequestSpan, await_in_span};
use crate::observability::metrics::Metrics;
use crate::observability::tracing::TracingInfo;
use crate::policies::address_translator::AddressTranslator;
use crate::policies::host_filter::HostFilter;
use crate::policies::load_balancing::{self, RoutingInfo};
use crate::policies::reconnect::{ExponentialReconnectPolicy, ReconnectPolicy};
use crate::policies::timestamp_generator::TimestampGenerator;
use crate::response::query_result::{MaybeFirstRowError, QueryResult, RowsError};
use crate::response::{
    Coordinator, NonErrorQueryResponse, PagingState, PagingStateResponse, QueryResponse,
};
use crate::routing::NodeLocationPreference;
use crate::routing::ShardAwarePortRange;
use crate::routing::partitioner::PartitionerName;
use crate::serialize::batch::BatchValues;
use crate::serialize::row::{SerializeRow, SerializedValues};
use crate::statement::batch::batch_values;
use crate::statement::batch::{Batch, BatchStatement};
use crate::statement::bound::BoundStatement;
use crate::statement::prepared::{PartitionKeyError, PreparedStatement};
use crate::statement::unprepared::Statement;
use crate::statement::{Consistency, PageSize};
use crate::utils::background_tasks::BackgroundTasks;
use arc_swap::ArcSwapOption;
use futures::future::join_all;
use futures::future::try_join_all;
use itertools::Itertools;
use std::borrow::Borrow;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use thiserror::Error;
use tokio::time::timeout;
use tracing::{debug, error, warn};
use uuid::Uuid;

pub(crate) const TABLET_CHANNEL_SIZE: usize = 8192;

/// Lent to unpaged requests. A constant rather than a temporary, which the
/// caller's future would keep while the request runs.
const START_PAGING_STATE: &PagingState = &PagingState::start();

// Query used for schema agreement checks
const SCHEMA_VERSION_QUERY_STR: &str = "SELECT schema_version FROM system.local WHERE key='local'";

/// Statements for internal driver operations.
///
/// We would like those to be prepared, but there are issues related to
/// changing connection keyspace: https://github.com/scylladb/scylla-rust-driver/issues/1561
#[derive(Default)]
struct InternalStatements {
    /// Statement for querying tracing session info from system_traces.sessions
    tracing_session: OnceLock<Statement>,
    /// Statement for querying tracing events from system_traces.events
    tracing_events: OnceLock<Statement>,
    /// Statement for fetching schema version during schema agreement checks
    schema_version: OnceLock<Statement>,
}

/// `Session` manages connections to the cluster and allows to execute CQL requests.
pub struct Session {
    cluster: Cluster,
    default_execution_profile_handle: ExecutionProfileHandle,
    schema_agreement_interval: Duration,
    metrics: Arc<Metrics>,
    /// Requests that public methods are executing. Pagers share it,
    /// because they fetch pages after the public method returns.
    in_flight: Arc<InFlightRequests>,
    /// The background tasks of the session, which a shutdown stops.
    background_tasks: BackgroundTasks,
    schema_agreement_timeout: Duration,
    schema_agreement_automatic_waiting: bool,
    refresh_metadata_on_auto_schema_agreement: bool,
    keyspace_name: Arc<ArcSwapOption<String>>,
    tracing_info_fetch_attempts: NonZeroU32,
    tracing_info_fetch_interval: Duration,
    tracing_info_fetch_consistency: Consistency,
    node_location_preference: Arc<NodeLocationPreference>,
    internal_statements: InternalStatements,
    session_id: Uuid,
}

/// This implementation deliberately omits some details from Cluster in order
/// to avoid cluttering the print with much information of little usability.
impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("Session");
        d.field("cluster", &ClusterNeatDebug(&self.cluster))
            .field(
                "default_execution_profile_handle",
                &self.default_execution_profile_handle,
            )
            .field("schema_agreement_interval", &self.schema_agreement_interval);

        d.field("metrics", &self.metrics);
        d.field("in_flight", &self.in_flight);
        d.field("background_tasks", &self.background_tasks);

        d.field(
            "auto_await_schema_agreement_timeout",
            &self.schema_agreement_timeout,
        )
        .field(
            "schema_agreement_automatic_waiting",
            &self.schema_agreement_automatic_waiting,
        )
        .field(
            "refresh_metadata_on_auto_schema_agreement",
            &self.refresh_metadata_on_auto_schema_agreement,
        )
        .field("keyspace_name", &self.keyspace_name)
        .field(
            "tracing_info_fetch_attempts",
            &self.tracing_info_fetch_attempts,
        )
        .field(
            "tracing_info_fetch_interval",
            &self.tracing_info_fetch_interval,
        )
        .field(
            "tracing_info_fetch_consistency",
            &self.tracing_info_fetch_consistency,
        )
        .field("node_location_preference", &self.node_location_preference)
        .field("session_id", &self.session_id)
        .finish()
    }
}

/// Dropping the session forces a shutdown, as [`Session::shutdown_forced`] does.
/// `drop` can not wait, so the connections close a short time after it returns.
impl Drop for Session {
    fn drop(&mut self) {
        // Without this, a pool that user code still holds (through a Node)
        // would continue to refill, and a pager would continue to fetch pages.
        self.in_flight.close();
        self.background_tasks.stop_all_no_wait();
    }
}

/// Represents a TLS context used to configure TLS connections to DB nodes.
/// Abstracts over various TLS implementations, such as OpenSSL and Rustls.
#[derive(Clone)] // Cheaply clonable - reference counted.
#[non_exhaustive]
pub enum TlsContext {
    /// TLS context backed by OpenSSL 0.10.
    ///
    /// Deprecated in favour of [`TlsContext::OpenSsl010Config`].
    #[cfg(feature = "openssl-010")]
    #[deprecated(
        since = "1.9.0",
        note = "the driver cannot configure a context it did not build, so this variant \
                cannot support TLS session tickets; use `OpenSsl010Config` instead"
    )]
    OpenSsl010(openssl::ssl::SslContext),
    /// TLS context backed by OpenSSL 0.10, created from a builder.
    #[cfg(feature = "openssl-010")]
    OpenSsl010Config(OpenSsl010Config),
    /// TLS context backed by Rustls 0.23.
    #[cfg(feature = "rustls-023")]
    Rustls023(Arc<rustls::ClientConfig>),
}

#[cfg(feature = "openssl-010")]
pub use crate::network::tls::openssl::OpenSsl010Config;

/// Deprecated since 1.9.0: prefer [`TlsContext::OpenSsl010Config`].
///
/// An already-built `SslContext` cannot be configured by the driver, so it cannot support
/// TLS session tickets.
// Documentation-only: rustc rejects `#[deprecated]` on a trait impl block and on a trait
// method inside one, so this conversion cannot warn at the call site.
#[cfg(feature = "openssl-010")]
impl From<openssl::ssl::SslContext> for TlsContext {
    fn from(value: openssl::ssl::SslContext) -> Self {
        #[expect(deprecated)] // This is the deprecated variant we still have to support.
        TlsContext::OpenSsl010(value)
    }
}

#[cfg(feature = "rustls-023")]
impl From<Arc<rustls::ClientConfig>> for TlsContext {
    fn from(value: Arc<rustls::ClientConfig>) -> Self {
        TlsContext::Rustls023(value)
    }
}

/// Configuration options for [`Session`].
/// Can be created manually, but usually it's easier to use
/// [SessionBuilder](super::session_builder::SessionBuilder)
#[derive(Clone)]
#[non_exhaustive]
pub struct SessionConfig {
    /// The preferred location of nodes to contact.
    ///
    /// When set to a specific datacenter (or datacenter and rack), the driver
    /// treats matching nodes as "local" and prioritizes them in query plans.
    /// This acts as a default that load balancing policies can use or override.
    /// The control connection, used to fetch cluster metadata, is kept on a
    /// local node too, whenever one is reachable.
    ///
    /// Default: [`NodeLocationPreference::Any`].
    pub node_location_preference: NodeLocationPreference,

    /// List of database servers known on Session startup.
    /// Session will connect to these nodes to retrieve information about other nodes in the cluster.
    /// Each node can be represented as a hostname or an IP address.
    pub known_nodes: Vec<KnownNode>,

    /// A local ip address to bind all driver's TCP sockets to.
    ///
    /// By default set to None, which is equivalent to:
    /// - `INADDR_ANY` for IPv4 ([`Ipv4Addr::UNSPECIFIED`][std::net::Ipv4Addr::UNSPECIFIED])
    /// - `in6addr_any` for IPv6 ([`Ipv6Addr::UNSPECIFIED`][std::net::Ipv6Addr::UNSPECIFIED])
    pub local_ip_address: Option<IpAddr>,

    /// Specifies the local port range used for shard-aware connections.
    ///
    /// By default set to [`ShardAwarePortRange::EPHEMERAL_PORT_RANGE`].
    pub shard_aware_local_port_range: ShardAwarePortRange,

    /// Preferred compression algorithm to use on connections.
    /// If it's not supported by database server Session will fall back to no compression.
    pub compression: Option<Compression>,

    /// Whether to set the nodelay TCP flag.
    pub tcp_nodelay: bool,

    /// TCP keepalive interval, which means how often keepalive messages
    /// are sent **on TCP layer** when a connection is idle.
    /// If `None`, no TCP keepalive messages are sent.
    pub tcp_keepalive_interval: Option<Duration>,

    /// Size of the TCP receive buffer in bytes.
    /// If `None`, the OS default is used.
    pub tcp_recv_buffer_size: Option<usize>,

    /// Size of the TCP send buffer in bytes.
    /// If `None`, the OS default is used.
    pub tcp_send_buffer_size: Option<usize>,

    /// Whether to set the `SO_REUSEADDR` socket option.
    /// If `None`, the OS default is used (typically `false`).
    pub tcp_reuse_address: Option<bool>,

    /// Linger duration for the socket.
    /// If `None`, the OS default is used (lingering disabled).
    /// Setting this to `Some(Duration::ZERO)` causes the connection to be reset (RST) on close.
    pub tcp_linger: Option<Duration>,

    /// Handle to the default execution profile, which is used
    /// for all statements that do not specify an execution profile.
    pub default_execution_profile_handle: ExecutionProfileHandle,

    /// Keyspace to be used on all connections.
    /// Each connection will send `"USE <keyspace_name>"` before sending any requests.
    /// This can be later changed with [`Session::use_keyspace`].
    pub used_keyspace: Option<String>,

    /// Whether the keyspace name is case-sensitive.
    /// This is used to determine how the keyspace name is sent to the server:
    /// - if case-insensitive, it is sent as-is,
    /// - if case-sensitive, it is enclosed in double quotes.
    pub keyspace_case_sensitive: bool,

    /// TLS context used configure TLS connections to DB nodes.
    pub tls_context: Option<TlsContext>,

    /// Custom authenticator provider to create an authenticator instance
    /// upon session creation.
    pub authenticator: Option<Arc<dyn AuthenticatorProvider>>,

    /// Timeout for establishing connections to a node.
    ///
    /// If it's higher than underlying os's default connection timeout, it won't have
    /// any effect.
    pub connect_timeout: Duration,

    /// Size of the per-node connection pool, i.e. how many connections the driver should keep to each node.
    /// The default is `PerShard(1)`, which is the recommended setting for ScyllaDB clusters.
    pub connection_pool_size: PoolSize,

    /// If true, prevents the driver from connecting to the shard-aware port, even if the node supports it.
    /// Generally, this options is best left as default (false).
    pub disallow_shard_aware_port: bool,

    /// Policy that determines how long the connection pool waits between attempts
    /// to fill connections to given host.
    #[cfg(all(scylla_unstable, feature = "unstable-reconnect-policy"))]
    pub reconnect_policy: Arc<dyn ReconnectPolicy>,

    ///  Timestamp generator used for generating timestamps on the client-side
    ///  If None, server-side timestamps are used.
    pub timestamp_generator: Option<Arc<dyn TimestampGenerator>>,

    /// If empty, fetch all keyspaces
    pub keyspaces_to_fetch: Vec<String>,

    /// If true, schema metadata is fetched with every metadata refresh.
    /// If false, NO schema metadata is fetched at all (no keyspaces, no tables, nothing).
    pub fetch_schema_metadata: bool,

    /// If true, full schema details (columns, partition keys, clustering keys, indexes, UDTs) are fetched.
    /// Only has effect when fetch_schema_metadata is true.
    /// If false, only lightweight metadata needed for routing (table names, partitioners, tablet info) is fetched.
    pub fetch_full_schema_metadata: bool,

    /// Custom server-side timeout for requests that query metadata. It is appended to
    /// metadata statements as a `USING TIMEOUT` clause, which is a ScyllaDB-only feature,
    /// so it has no effect on other targets (e.g. Cassandra).
    ///
    /// Whenever this timeout is configured, the driver additionally applies a client-side
    /// timeout of this value + 1s to control connection requests - on every target, even
    /// where the clause itself is ignored - as a guard against a node that stops
    /// responding without breaking the connection. See
    /// [`Self::metadata_request_clientside_timeout`] for how to override that derived value.
    pub metadata_request_serverside_timeout: Option<Duration>,

    /// Custom client-side timeout for each page fetch of a metadata or
    /// `system.client_routes` query executed on the control connection (it bounds single
    /// requests, not the whole multi-page iteration).
    ///
    /// If `None` (the default), the timeout is derived from
    /// [`Self::metadata_request_serverside_timeout`] + 1s, or is 30s if no server-side
    /// timeout is configured either. If `Some(d)`, `d` is applied instead.
    ///
    /// Setting it *below* [`Self::metadata_request_serverside_timeout`] is discouraged: the
    /// driver would then abort the request before the server can report its own, more
    /// informative timeout error.
    pub metadata_request_clientside_timeout: Option<Duration>,

    /// Interval of sending keepalive requests.
    /// If `None`, keepalives are never sent, so `Self::keepalive_timeout` has no effect.
    /// Besides the periodic schedule, a keepalive request is also sent immediately on every
    /// connection to a node for which a `STATUS_CHANGE DOWN` event was received, in order to
    /// verify those connections' liveness; setting this to `None` disables that too, since it
    /// disables keepalives entirely.
    pub keepalive_interval: Option<Duration>,

    /// Controls after what time of not receiving response to keepalives a connection is closed.
    /// If `None`, connections are never closed due to lack of response to a keepalive message.
    pub keepalive_timeout: Option<Duration>,

    /// How often the driver should ask if schema is in agreement.
    pub schema_agreement_interval: Duration,

    /// Controls the timeout for waiting for schema agreement.
    /// This works both for manual awaiting schema agreement and for
    /// automatic waiting after a schema-altering statement is sent.
    pub schema_agreement_timeout: Duration,

    /// Controls whether schema agreement is automatically awaited
    /// after sending a schema-altering statement.
    pub schema_agreement_automatic_waiting: bool,

    /// If true, full schema metadata is fetched after successfully reaching a schema agreement.
    /// It is true by default but can be disabled if successive schema-altering statements should be performed.
    pub refresh_metadata_on_auto_schema_agreement: bool,

    /// DNS hostname resolution timeout.
    /// If `None`, the driver will wait for hostname resolution indefinitely.
    pub hostname_resolution_timeout: Option<Duration>,

    /// The address translator is used to translate addresses received from ScyllaDB nodes
    /// (either with cluster metadata or with an event) to addresses that can be used to
    /// actually connect to those nodes. This may be needed e.g. when there is NAT
    /// between the nodes and the driver.
    pub address_translator: Option<Arc<dyn AddressTranslator>>,

    /// Routing configuration for Scylla Cloud. If set, Session will connect
    /// to Scylla Cloud clusters using custom routing based on `system.client_routes`.
    ///
    /// Prefer [`ClientRoutesSessionBuilder`](crate::client::session_builder::ClientRoutesSessionBuilder)
    /// to setting this field directly. Setting this field does not change other options.
    #[cfg(feature = "unstable-client-routes")]
    pub client_routes_config: Option<super::client_routes::ClientRoutesConfig>,

    /// The host filter decides whether any connections should be opened
    /// to the node or not. The control connection is not kept on filtered out
    /// nodes either, even if they are contact points.
    pub host_filter: Option<Arc<dyn HostFilter>>,

    #[cfg(all(scylla_unstable, feature = "unstable-host-listener"))]
    /// Optional listener for host events (ADD, REMOVE, UP, DOWN).
    pub host_listener: Option<Arc<dyn crate::policies::host_listener::HostListener>>,

    /// If true, the driver will inject a delay controlled by [`SessionConfig::write_coalescing_delay`]
    /// before flushing data to the socket.
    /// This gives the driver an opportunity to collect more write requests
    /// and write them in a single syscall, increasing the efficiency.
    ///
    /// However, this optimization may worsen latency if the rate of requests
    /// issued by the application is low, but otherwise the application is
    /// heavily loaded with other tasks on the same tokio executor.
    /// Please do performance measurements before committing to disabling
    /// this option.
    pub enable_write_coalescing: bool,

    /// Controls the write coalescing delay (if enabled).
    ///
    /// This option has no effect if [`SessionConfig::enable_write_coalescing`] is false.
    ///
    /// This option is [`WriteCoalescingDelay::SmallNondeterministic`] by default.
    pub write_coalescing_delay: WriteCoalescingDelay,

    /// Number of attempts to fetch [`TracingInfo`]
    /// in [`Session::get_tracing_info`]. Tracing info
    /// might not be available immediately on queried node - that's why
    /// the driver performs a few attempts with sleeps in between.
    pub tracing_info_fetch_attempts: NonZeroU32,

    /// Delay between attempts to fetch [`TracingInfo`]
    /// in [`Session::get_tracing_info`]. Tracing info
    /// might not be available immediately on queried node - that's why
    /// the driver performs a few attempts with sleeps in between.
    pub tracing_info_fetch_interval: Duration,

    /// Consistency level of fetching [`TracingInfo`]
    /// in [`Session::get_tracing_info`].
    pub tracing_info_fetch_consistency: Consistency,

    /// Interval between refreshing cluster metadata. This
    /// can be configured according to the traffic pattern
    /// for e.g: if they do not want unexpected traffic
    /// or they expect the topology to change frequently.
    pub cluster_metadata_refresh_interval: Duration,

    /// What the periodic metadata refresh re-reads. By default only the
    /// keyspaces whose schema `SCHEMA_CHANGE` events reported as changed.
    pub periodic_metadata_fetch_mode: PeriodicFetchMode,

    /// Driver and application self-identifying information,
    /// to be sent to server in STARTUP message.
    pub identity: SelfIdentity<'static>,

    /// Whether the driver describes its effective configuration to the server
    /// in the `DRIVER_CONFIG` STARTUP option.
    /// Turn it off if the client's configuration must not be disclosed to the
    /// cluster. Does not affect `SESSION_ID`, which describes nothing about the
    /// client.
    pub driver_config_reporting: bool,
}

impl SessionConfig {
    /// Creates a [`SessionConfig`] with default configuration
    /// # Default configuration
    /// * Compression: None
    /// * Load balancing policy: Token-aware Round-robin
    ///
    /// # Example
    /// ```
    /// # use scylla::client::session::SessionConfig;
    /// let config = SessionConfig::new();
    /// ```
    pub fn new() -> Self {
        SessionConfig {
            node_location_preference: NodeLocationPreference::Any,
            known_nodes: Vec::new(),
            local_ip_address: None,
            shard_aware_local_port_range: ShardAwarePortRange::EPHEMERAL_PORT_RANGE,
            compression: None,
            tcp_nodelay: true,
            tcp_keepalive_interval: None,
            tcp_recv_buffer_size: None,
            tcp_send_buffer_size: None,
            tcp_reuse_address: None,
            tcp_linger: None,
            schema_agreement_interval: Duration::from_millis(200),
            default_execution_profile_handle: ExecutionProfile::new_from_inner(Default::default())
                .into_handle(),
            used_keyspace: None,
            keyspace_case_sensitive: false,
            tls_context: None,
            authenticator: None,
            connect_timeout: Duration::from_secs(5),
            hostname_resolution_timeout: Some(Duration::from_secs(5)),
            connection_pool_size: Default::default(),
            disallow_shard_aware_port: false,
            #[cfg(all(scylla_unstable, feature = "unstable-reconnect-policy"))]
            reconnect_policy: Arc::new(ExponentialReconnectPolicy::new()),
            timestamp_generator: None,
            keyspaces_to_fetch: Vec::new(),
            fetch_schema_metadata: true,
            fetch_full_schema_metadata: true,
            metadata_request_serverside_timeout: Some(Duration::from_secs(30)),
            metadata_request_clientside_timeout: None,
            keepalive_interval: Some(Duration::from_secs(30)),
            keepalive_timeout: Some(Duration::from_secs(30)),
            schema_agreement_timeout: Duration::from_secs(60),
            schema_agreement_automatic_waiting: true,
            address_translator: None,
            host_filter: None,
            #[cfg(all(scylla_unstable, feature = "unstable-host-listener"))]
            host_listener: None,
            refresh_metadata_on_auto_schema_agreement: true,
            enable_write_coalescing: true,
            write_coalescing_delay: WriteCoalescingDelay::SmallNondeterministic,
            tracing_info_fetch_attempts: NonZeroU32::new(10).unwrap(),
            tracing_info_fetch_interval: Duration::from_millis(3),
            tracing_info_fetch_consistency: Consistency::One,
            cluster_metadata_refresh_interval: Duration::from_secs(60),
            periodic_metadata_fetch_mode: PeriodicFetchMode::AffectedKeyspaces,
            identity: SelfIdentity::default(),
            driver_config_reporting: true,
            #[cfg(feature = "unstable-client-routes")]
            client_routes_config: None,
        }
    }

    /// Adds a known database server with a hostname.
    /// If the port is not explicitly specified, 9042 is used as default
    /// # Example
    /// ```
    /// # use scylla::client::session::SessionConfig;
    /// let mut config = SessionConfig::new();
    /// config.add_known_node("127.0.0.1");
    /// config.add_known_node("db1.example.com:9042");
    /// ```
    pub fn add_known_node(&mut self, hostname: impl AsRef<str>) {
        self.known_nodes
            .push(KnownNode::Hostname(hostname.as_ref().to_string()));
    }

    /// Adds a known database server with an IP address
    /// # Example
    /// ```
    /// # use scylla::client::session::SessionConfig;
    /// # use std::net::{SocketAddr, IpAddr, Ipv4Addr};
    /// let mut config = SessionConfig::new();
    /// config.add_known_node_addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9042));
    /// ```
    pub fn add_known_node_addr(&mut self, node_addr: SocketAddr) {
        self.known_nodes.push(KnownNode::Address(node_addr));
    }

    /// Adds a list of known database server with hostnames.
    /// If the port is not explicitly specified, 9042 is used as default
    /// # Example
    /// ```
    /// # use scylla::client::session::SessionConfig;
    /// # use std::net::{SocketAddr, IpAddr, Ipv4Addr};
    /// let mut config = SessionConfig::new();
    /// config.add_known_nodes(&["127.0.0.1:9042", "db1.example.com"]);
    /// ```
    pub fn add_known_nodes(&mut self, hostnames: impl IntoIterator<Item = impl AsRef<str>>) {
        for hostname in hostnames {
            self.add_known_node(hostname);
        }
    }

    /// Adds a list of known database servers with IP addresses
    /// # Example
    /// ```
    /// # use scylla::client::session::SessionConfig;
    /// # use std::net::{SocketAddr, IpAddr, Ipv4Addr};
    /// let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 17, 0, 3)), 9042);
    /// let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 17, 0, 4)), 9042);
    ///
    /// let mut config = SessionConfig::new();
    /// config.add_known_nodes_addr(&[addr1, addr2]);
    /// ```
    pub fn add_known_nodes_addr(
        &mut self,
        node_addrs: impl IntoIterator<Item = impl Borrow<SocketAddr>>,
    ) {
        for address in node_addrs {
            self.add_known_node_addr(*address.borrow());
        }
    }
}

/// Creates default [`SessionConfig`], same as [`SessionConfig::new`]
impl Default for SessionConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionConfig {
    /// The socket options connections are opened with, mapping the individual
    /// `tcp_*` fields in one place rather than at the use site.
    pub(crate) fn tcp_socket_options(&self) -> TcpSocketOptions {
        TcpSocketOptions {
            nodelay: self.tcp_nodelay,
            keepalive_interval: self.tcp_keepalive_interval,
            recv_buffer_size: self.tcp_recv_buffer_size,
            send_buffer_size: self.tcp_send_buffer_size,
            reuse_address: self.tcp_reuse_address,
            linger: self.tcp_linger,
        }
    }

    /// The timeouts applied to requests on the control connection. Single source
    /// of the mapping, so that the configuration report cannot drift from it.
    pub(crate) fn metadata_request_timeouts(&self) -> MetadataRequestTimeouts {
        MetadataRequestTimeouts {
            serverside_override: self.metadata_request_serverside_timeout,
            clientside_override: self.metadata_request_clientside_timeout,
        }
    }

    /// [SessionConfig] may unfortunately represent invalid configurations. We need to rule them out
    /// at runtime by running validation.
    fn validate(&self) -> Result<(), NewSessionError> {
        // Ensure there is at least one known node
        if self.known_nodes.is_empty() {
            return Err(NewSessionError::EmptyKnownNodesList);
        }

        if self.keepalive_interval == Some(Duration::ZERO) {
            return Err(NewSessionError::IllegalConfig(
                "Keepalive interval must be non-zero".into(),
            ));
        }

        if !self.fetch_schema_metadata && self.fetch_full_schema_metadata {
            warn!(
                "Inconsistent schema metadata configuration: `fetch_schema_metadata` is `false`, \
                         but `fetch_full_schema_metadata` is `true`. Because overall schema metadata fetching \
                         is turned off, ALL schema metadata fetching is now disabled, and `fetch_full_schema_metadata` \
                         will have no effect. Token-aware and tablet-aware routing will NOT function."
            );
        }

        if self.clientside_timeout_below_serverside() {
            warn!(
                clientside_timeout = ?self.metadata_request_clientside_timeout,
                serverside_timeout = ?self.metadata_request_serverside_timeout,
                "`metadata_request_clientside_timeout` is lower than `metadata_request_serverside_timeout`: \
                against ScyllaDB, where the server-side timeout is honoured, requests on the control \
                connection will be aborted client-side before the server has a chance to report its own, \
                more informative timeout error. Set the client-side timeout to at least the server-side \
                one (ideally higher, to leave the server some margin)."
            );
        }

        // Ensure no illegal configuration with Client Routes
        #[cfg(feature = "unstable-client-routes")]
        if self.client_routes_config.is_some() {
            if self.address_translator.is_some() {
                return Err(NewSessionError::IllegalConfig(
                    "User-provided address translator is not supported if ClientRoutesConfig is provided, \
                        because the driver uses its own custom translator for client routes".into(),
                ));
            }

            if self.tls_context.is_some() {
                return Err(NewSessionError::IllegalConfig(
                    "TLS is not (yet) supported if ClientRoutesConfig is provided, \
                        because of architectural limitations that are out of the driver's scope"
                        .into(),
                ));
            }
        }

        Ok(())
    }

    /// Whether the configured client-side timeout of control connection requests is lower
    /// than the configured server-side one, which defeats the purpose of the latter.
    fn clientside_timeout_below_serverside(&self) -> bool {
        match (
            self.metadata_request_clientside_timeout,
            self.metadata_request_serverside_timeout,
        ) {
            (Some(clientside), Some(serverside)) => clientside < serverside,
            _ => false,
        }
    }
}

/// Represents a CQL session, which can be used to communicate
/// with the database
impl Session {
    /// Sends a request to the database and receives a response.
    ///
    /// Executes an unprepared CQL statement without paging, i.e. all results are received in a single response.
    ///
    /// This is the easiest way to execute a CQL statement, but performance is worse than that of prepared statements.
    ///
    /// It is discouraged to use this method with non-empty values argument ([`SerializeRow::is_empty()`]
    /// trait method returns false). In such case, statement first needs to be prepared (on a single connection), so
    /// driver will perform 2 round trips instead of 1. Please use [`Session::execute_unpaged()`] instead.
    ///
    /// As all results come in one response (no paging is done!), the memory footprint and latency may be huge
    /// for statements returning rows (i.e. SELECTs)! Prefer this method for non-SELECTs, and for SELECTs
    /// it is best to use paged requests:
    /// - to receive multiple pages and transparently iterate through them, use [query_iter](Session::query_iter).
    /// - to manually receive multiple pages and iterate through them, use [query_single_page](Session::query_single_page).
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/unprepared.html) for more information
    /// # Arguments
    /// * `statement` - statement to be executed, can be just a `&str` or the [`Statement`] struct.
    /// * `values` - values bound to the statement, the easiest way is to use a tuple of bound values.
    ///
    /// # Examples
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// // Insert an int and text into a table.
    /// session
    ///     .query_unpaged(
    ///         "INSERT INTO ks.tab (a, b) VALUES(?, ?)",
    ///         (2_i32, "some text")
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    ///
    /// // Read rows containing an int and text.
    /// // Keep in mind that all results come in one response (no paging is done!),
    /// // so the memory footprint and latency may be huge!
    /// // To prevent that, use `Session::query_iter` or `Session::query_single_page`.
    /// let query_rows = session
    ///     .query_unpaged("SELECT a, b FROM ks.tab", &[])
    ///     .await?
    ///     .into_rows_result()?;
    ///
    /// for row in query_rows.rows()? {
    ///     // Parse row as int and text.
    ///     let (int_val, text_val): (i32, &str) = row?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_unpaged(
        &self,
        statement: impl Into<Statement>,
        values: impl SerializeRow,
    ) -> Result<QueryResult, ExecutionError> {
        let request_token = self.enter_request()?;
        self.do_query_unpaged(&request_token, &statement.into(), values)
            .await
    }

    /// Queries a single page from the database, optionally continuing from a saved point.
    ///
    /// It is discouraged to use this method with non-empty values argument ([`SerializeRow::is_empty()`]
    /// trait method returns false). In such case, CQL statement first needs to be prepared (on a single connection), so
    /// driver will perform 2 round trips instead of 1. Please use [`Session::execute_single_page()`] instead.
    ///
    /// # Arguments
    ///
    /// * `statement` - statement to be executed
    /// * `values` - values bound to the statement
    /// * `paging_state` - previously received paging state or [PagingState::start()]
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use std::ops::ControlFlow;
    /// use scylla::response::PagingState;
    ///
    /// // Manual paging in a loop, unprepared statement.
    /// let mut paging_state = PagingState::start();
    /// loop {
    ///    let (res, paging_state_response) = session
    ///        .query_single_page("SELECT a, b, c FROM ks.tbl", &[], paging_state)
    ///        .await?;
    ///
    ///    // Do something with a single page of results.
    ///    for row in res
    ///        .into_rows_result()?
    ///        .rows::<(i32, &str)>()?
    ///    {
    ///        let (a, b) = row?;
    ///    }
    ///
    ///    match paging_state_response.into_paging_control_flow() {
    ///        ControlFlow::Break(()) => {
    ///            // No more pages to be fetched.
    ///            break;
    ///        }
    ///        ControlFlow::Continue(new_paging_state) => {
    ///            // Update paging state from the response, so that query
    ///            // will be resumed from where it ended the last time.
    ///            paging_state = new_paging_state;
    ///        }
    ///    }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_single_page(
        &self,
        statement: impl Into<Statement>,
        values: impl SerializeRow,
        paging_state: PagingState,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let request_token = self.enter_request()?;
        self.do_query_single_page(&request_token, &statement.into(), values, paging_state)
            .await
    }

    /// Execute an unprepared CQL statement with paging.
    ///
    /// This method will query all pages of the result.
    ///
    /// Returns an async iterator (stream) over all received rows.
    ///
    /// Page size can be specified in the [`Statement`] passed to the function
    ///
    /// It is discouraged to use this method with non-empty values argument ([`SerializeRow::is_empty()`]
    /// trait method returns false). In such case, statement first needs to be prepared (on a single connection), so
    /// driver will initially perform 2 round trips instead of 1. Please use [`Session::execute_iter()`] instead.
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/paged.html) for more information.
    ///
    /// # Arguments
    /// * `statement` - statement to be executed, can be just a `&str` or the [`Statement`] struct.
    /// * `values` - values bound to the statement, the easiest way is to use a tuple of bound values.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use futures::stream::StreamExt;
    ///
    /// let mut rows_stream = session
    ///    .query_iter("SELECT a, b FROM ks.t", &[])
    ///    .await?
    ///    .rows_stream::<(i32, i32)>()?;
    ///
    /// while let Some(next_row_res) = rows_stream.next().await {
    ///     let (a, b): (i32, i32) = next_row_res?;
    ///     println!("a, b: {}, {}", a, b);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_iter(
        &self,
        statement: impl Into<Statement>,
        values: impl SerializeRow,
    ) -> Result<QueryPager, PagerExecutionError> {
        let request_token = self.enter_request()?;
        self.do_query_iter(&request_token, statement.into(), values)
            .await
    }

    /// Execute a prepared statement. Requires a [PreparedStatement]
    /// generated using [`Session::prepare`](Session::prepare).
    ///
    /// Performs an unpaged request, i.e. all results are received in a single response.
    ///
    /// As all results come in one response (no paging is done!), the memory footprint and latency may be huge
    /// for statements returning rows (i.e. SELECTs)! Prefer this method for non-SELECTs, and for SELECTs
    /// it is best to use paged requests:
    /// - to receive multiple pages and transparently iterate through them, use [execute_iter](Session::execute_iter).
    /// - to manually receive multiple pages and iterate through them, use [execute_single_page](Session::execute_single_page).
    ///
    /// Prepared statements are much faster than unprepared statements:
    /// * Database doesn't need to parse the statement string upon each execution (only once)
    /// * They are properly load balanced using token aware routing
    ///
    /// > ***Warning***
    /// >
    /// > For token/shard aware load balancing to work properly, all partition key values
    /// > must be sent as bound values
    /// > (see [performance section](https://rust-driver.docs.scylladb.com/stable/statements/prepared.html#performance)).
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/prepared.html) for more information.
    ///
    /// # Arguments
    /// * `prepared` - the prepared statement to execute, generated using [`Session::prepare`](Session::prepare)
    /// * `values` - values bound to the statement, the easiest way is to use a tuple of bound values
    ///
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::prepared::PreparedStatement;
    ///
    /// // Prepare the statement for later execution
    /// let prepared: PreparedStatement = session
    ///     .prepare("INSERT INTO ks.tab (a) VALUES(?)")
    ///     .await?;
    ///
    /// // Execute the prepared statement with some values, just like an unprepared statement.
    /// let to_insert: i32 = 12345;
    /// session.execute_unpaged(&prepared, (to_insert,)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_unpaged(
        &self,
        prepared: &PreparedStatement,
        values: impl SerializeRow,
    ) -> Result<QueryResult, ExecutionError> {
        let request_token = self.enter_request()?;
        // Moved into a block, so that the values are dropped once serialized:
        // borrowing the argument would keep it in this future's state.
        let serialized_values = {
            let values = values;
            prepared.serialize_values(&values)?
        };
        let response = self
            .execute(
                &request_token,
                prepared,
                &serialized_values,
                None,
                START_PAGING_STATE,
                RequestPaging::Unpaged,
            )
            .await?;
        Self::unpaged_prepared_result(response)
    }

    /// Checks that an unpaged prepared request got its whole result in one page.
    ///
    /// A separate function rather than a common async fn calling
    /// [`Session::execute`], as each async fn layer adds its arguments to the
    /// future and its own polling to every request.
    fn unpaged_prepared_result(
        (result, paging_state): (QueryResult, PagingStateResponse),
    ) -> Result<QueryResult, ExecutionError> {
        if !paging_state.finished() {
            error!(
                "Unpaged prepared query returned a non-empty paging state! This is a driver-side or server-side bug."
            );
            return Err(ExecutionError::LastAttemptError(
                RequestAttemptError::NonfinishedPagingState,
            ));
        }
        Ok(result)
    }

    /// Executes a bound statement.
    ///
    /// Requires a [BoundStatement] generated by binding values to a [PreparedStatement].
    ///
    /// Performs an unpaged request, i.e. all results are received in a single response.
    ///
    /// As all results come in one response (no paging is done!), the memory footprint and latency may be huge
    /// for statements returning rows (i.e. SELECTs)! Prefer this method for non-SELECTs, and for SELECTs
    /// it is best to use paged requests:
    /// - to receive multiple pages and transparently iterate through them, use [execute_bound_iter](Session::execute_bound_iter).
    /// - to manually receive multiple pages and iterate through them, use [execute_bound_single_page](Session::execute_bound_single_page).
    ///
    /// > ***Warning***
    /// >
    /// > For token/shard aware load balancing to work properly, all partition key values
    /// > must be sent as bound values
    /// > (see [performance section](https://rust-driver.docs.scylladb.com/stable/statements/prepared.html#performance)).
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/bound.html) for more information.
    ///
    /// # Arguments
    /// * `bound` - the bound statement to execute, generated by binding values to a [PreparedStatement]
    ///
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::prepared::PreparedStatement;
    ///
    /// // Prepare the statement for later execution.
    /// let prepared: PreparedStatement = session
    ///     .prepare("INSERT INTO ks.tab (a) VALUES(?)")
    ///     .await?;
    ///
    /// // Bind values to the prepared statement.
    /// let bound = prepared.bind(&(12345,))?;
    ///
    /// // Execute the bound statement.
    /// session.execute_bound_unpaged(&bound).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_bound_unpaged(
        &self,
        bound: &BoundStatement,
    ) -> Result<QueryResult, ExecutionError> {
        let request_token = self.enter_request()?;
        let response = self
            .execute(
                &request_token,
                &bound.prepared,
                &bound.values,
                None,
                START_PAGING_STATE,
                RequestPaging::Unpaged,
            )
            .await?;
        Self::unpaged_prepared_result(response)
    }

    /// Executes a prepared statement, restricting results to single page.
    /// Optionally continues fetching results from a saved point.
    ///
    /// # Arguments
    ///
    /// * `prepared` - a statement prepared with [prepare](crate::client::session::Session::prepare)
    /// * `values` - values bound to the statement
    /// * `paging_state` - continuation based on a paging state received from a previous paged query or None
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use std::ops::ControlFlow;
    /// use scylla::statement::unprepared::Statement;
    /// use scylla::response::{PagingState, PagingStateResponse};
    ///
    /// let paged_prepared = session
    ///     .prepare(
    ///         Statement::new("SELECT a, b FROM ks.tbl")
    ///             .with_page_size(100.try_into().unwrap()),
    ///     )
    ///     .await?;
    ///
    /// // Manual paging in a loop, prepared statement.
    /// let mut paging_state = PagingState::start();
    /// loop {
    ///     let (res, paging_state_response) = session
    ///         .execute_single_page(&paged_prepared, &[], paging_state)
    ///         .await?;
    ///
    ///    // Do something with a single page of results.
    ///    for row in res
    ///        .into_rows_result()?
    ///        .rows::<(i32, &str)>()?
    ///    {
    ///        let (a, b) = row?;
    ///    }
    ///
    ///     match paging_state_response.into_paging_control_flow() {
    ///         ControlFlow::Break(()) => {
    ///             // No more pages to be fetched.
    ///             break;
    ///         }
    ///         ControlFlow::Continue(new_paging_state) => {
    ///             // Update paging continuation from the paging state, so that query
    ///             // will be resumed from where it ended the last time.
    ///             paging_state = new_paging_state;
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_single_page(
        &self,
        prepared: &PreparedStatement,
        values: impl SerializeRow,
        paging_state: PagingState,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let request_token = self.enter_request()?;
        // Moved into a block, so that the values are dropped once serialized:
        // borrowing the argument would keep it in this future's state.
        let serialized_values = {
            let values = values;
            prepared.serialize_values(&values)?
        };
        self.execute(
            &request_token,
            prepared,
            &serialized_values,
            Some(prepared.get_validated_page_size()),
            &paging_state,
            RequestPaging::Manual,
        )
        .await
    }

    /// Executes a bound statement, restricting results to single page.
    ///
    /// Optionally continues fetching results from a saved point.
    ///
    /// Requires a [BoundStatement] generated by binding values to a [PreparedStatement].
    ///
    /// # Arguments
    ///
    /// * `bound` - the bound statement to execute, generated by binding values to a [PreparedStatement]
    /// * `paging_state` - continuation based on a paging state received from a previous paged query or None
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use std::ops::ControlFlow;
    /// use scylla::statement::unprepared::Statement;
    /// use scylla::response::{PagingState, PagingStateResponse};
    ///
    /// let paged_prepared = session
    ///     .prepare(
    ///         Statement::new("SELECT a, b FROM ks.tbl")
    ///             .with_page_size(100.try_into().unwrap()),
    ///     )
    ///     .await?;
    /// let paged_bound = paged_prepared.bind(&())?;
    ///
    /// // Manual paging in a loop, prepared statement.
    /// let mut paging_state = PagingState::start();
    /// loop {
    ///     let (res, paging_state_response) = session
    ///         .execute_bound_single_page(&paged_bound, paging_state)
    ///         .await?;
    ///
    ///    // Do something with a single page of results.
    ///    for row in res
    ///        .into_rows_result()?
    ///        .rows::<(i32, &str)>()?
    ///    {
    ///        let (a, b) = row?;
    ///    }
    ///
    ///     match paging_state_response.into_paging_control_flow() {
    ///         ControlFlow::Break(()) => {
    ///             // No more pages to be fetched.
    ///             break;
    ///         }
    ///         ControlFlow::Continue(new_paging_state) => {
    ///             // Update paging continuation from the paging state, so that query
    ///             // will be resumed from where it ended the last time.
    ///             paging_state = new_paging_state;
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_bound_single_page(
        &self,
        bound: &BoundStatement,
        paging_state: PagingState,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let request_token = self.enter_request()?;
        self.execute(
            &request_token,
            &bound.prepared,
            &bound.values,
            Some(bound.prepared.get_validated_page_size()),
            &paging_state,
            RequestPaging::Manual,
        )
        .await
    }

    /// Execute a prepared statement with paging.
    /// This method will query all pages of the result.
    ///
    /// Returns an async iterator (stream) over all received rows.
    /// Page size can be specified in the [PreparedStatement] passed to the function.
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/paged.html) for more information.
    ///
    /// # Arguments
    /// * `prepared` - the prepared statement to execute, generated using [`Session::prepare`](Session::prepare)
    /// * `values` - values bound to the statement, the easiest way is to use a tuple of bound values
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use futures::StreamExt as _;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::prepared::PreparedStatement;
    ///
    /// // Prepare the statement for later execution
    /// let prepared: PreparedStatement = session
    ///     .prepare("SELECT a, b FROM ks.t")
    ///     .await?;
    ///
    /// // Execute the statement and receive all pages
    /// let mut rows_stream = session
    ///    .execute_iter(prepared, &[])
    ///    .await?
    ///    .rows_stream::<(i32, i32)>()?;
    ///
    /// while let Some(next_row_res) = rows_stream.next().await {
    ///     let (a, b): (i32, i32) = next_row_res?;
    ///     println!("a, b: {}, {}", a, b);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_iter(
        &self,
        prepared: impl Into<PreparedStatement>,
        values: impl SerializeRow,
    ) -> Result<QueryPager, PagerExecutionError> {
        let request_token = self.enter_request()?;
        // Scoped, so that the values are dropped once serialized: borrowed, the
        // values and the statement would be kept in this future's state.
        let (prepared, serialized_values) = {
            let values = values;
            let prepared = prepared.into();
            let serialized_values = prepared.serialize_values(&values)?;
            (prepared, serialized_values)
        };

        QueryPager::new_for_prepared_statement(&request_token, self, prepared, serialized_values)
            .await
    }

    /// Execute a bound statement with paging.
    ///
    /// This method will query all pages of the result.
    ///
    /// Requires a [BoundStatement] generated by binding values to a [PreparedStatement].
    ///
    /// Returns an async iterator (stream) over all received rows.
    ///
    /// Page size can be specified in the [PreparedStatement] passed to the function.
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/paged.html) for more information.
    ///
    /// # Arguments
    /// * `prepared` - the prepared statement to execute, generated using [`Session::prepare`](Session::prepare)
    /// * `values` - values bound to the statement, the easiest way is to use a tuple of bound values
    ///
    /// # Example
    ///
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use futures::StreamExt as _;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::prepared::PreparedStatement;
    ///
    /// // Prepare the statement for later execution
    /// let prepared: PreparedStatement = session
    ///     .prepare("SELECT a, b FROM ks.t")
    ///     .await?;
    ///
    /// let bound = prepared.bind(&())?;
    ///
    /// // Execute the statement and receive all pages
    /// let mut rows_stream = session
    ///    .execute_bound_iter(bound)
    ///    .await?
    ///    .rows_stream::<(i32, i32)>()?;
    ///
    /// while let Some(next_row_res) = rows_stream.next().await {
    ///     let (a, b): (i32, i32) = next_row_res?;
    ///     println!("a, b: {}, {}", a, b);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_bound_iter(
        &self,
        bound: BoundStatement,
    ) -> Result<QueryPager, PagerExecutionError> {
        let request_token = self.enter_request()?;
        QueryPager::new_for_prepared_statement(&request_token, self, bound.prepared, bound.values)
            .await
    }

    /// Execute a batch statement.
    ///
    /// Batch contains many `unprepared` or `prepared` statements which are executed at once.
    /// Batch doesn't return any rows.
    ///
    /// Batch values must contain values for each of the statements.
    ///
    /// Avoid using non-empty values ([`SerializeRow::is_empty()`] return false) for unprepared statements
    /// inside the batch. Such statements will first need to be prepared, so the driver will need to
    /// send (numer_of_unprepared_statements_with_values + 1) requests instead of 1 request, severly
    /// affecting performance.
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/batch.html) for more information
    ///
    /// # Arguments
    /// * `batch` - [Batch] to be performed
    /// * `values` - List of values for each statement, it's the easiest to use a tuple of tuples
    ///
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::batch::Batch;
    ///
    /// let mut batch: Batch = Default::default();
    ///
    /// // A statement with two bound values
    /// batch.append_statement("INSERT INTO ks.tab(a, b) VALUES(?, ?)");
    ///
    /// // A statement with one bound value
    /// batch.append_statement("INSERT INTO ks.tab(a, b) VALUES(3, ?)");
    ///
    /// // A statement with no bound values
    /// batch.append_statement("INSERT INTO ks.tab(a, b) VALUES(5, 6)");
    ///
    /// // Batch values is a tuple of 3 tuples containing values for each statement
    /// let batch_values = ((1_i32, 2_i32), // Tuple with two values for the first statement
    ///                     (4_i32,),       // Tuple with one value for the second statement
    ///                     ());            // Empty tuple/unit for the third statement
    ///
    /// // Run the batch
    /// session.batch(&batch, batch_values).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn batch(
        &self,
        batch: &Batch,
        values: impl BatchValues,
    ) -> Result<QueryResult, ExecutionError> {
        let request_token = self.enter_request()?;
        // Shard-awareness behavior for batch will be to pick shard based on first batch statement's shard
        // If users batch statements by shard, they will be rewarded with full shard awareness

        // check to ensure that we don't send a batch statement with more than u16::MAX queries
        let batch_statements_length = batch.statements.len();
        if batch_statements_length > u16::MAX as usize {
            return Err(ExecutionError::BadQuery(
                BadQuery::TooManyQueriesInBatchStatement(batch_statements_length),
            ));
        }

        let cluster_state = self.get_cluster_state();

        let execution_profile = batch
            .get_execution_profile_handle()
            .unwrap_or_else(|| self.get_default_execution_profile_handle())
            .access();

        let exec_params = RequestExecutionParams::new_for_session_apis(
            &batch.config,
            &execution_profile,
            &self.metrics,
            // Batch statements are always unpaged, because they can't contain SELECTs.
            RequestPaging::Unpaged,
        );

        let serial_consistency = exec_params.serial_consistency;

        // The token and table spec of the batch come from its first statement, if that one is prepared.
        let first_prepared = match batch.statements.first() {
            Some(BatchStatement::PreparedStatement(ps)) => Some(ps),
            Some(BatchStatement::Query(_)) | None => None,
        };

        let (first_value_token, values) = batch_values::peek_first_token(values, first_prepared)?;
        let values_ref = &values;

        // The server executes the whole batch as LWT if any of its statements
        // is conditional. This is only known for prepared statements.
        let is_confirmed_lwt = batch.statements.iter().any(|s| match s {
            BatchStatement::PreparedStatement(ps) => ps.is_confirmed_lwt(),
            BatchStatement::Query(_) => false,
        });

        let routing_info = RoutingInfo {
            consistency: exec_params.consistency,
            serial_consistency,
            token: first_value_token,
            table: first_prepared.and_then(PreparedStatement::get_table_spec),
            is_confirmed_lwt,
            node_location_preference: &self.node_location_preference,
        };

        // The batch is routed by its first statement exactly when a token could be computed
        // from it, which requires a prepared statement with partition key bind indices. That's
        // also what the server requires of the routing statement named in the hint.
        let routing_hint = match first_value_token {
            Some(_) => BatchRoutingHint::with_routing_statement(
                0,
                choose_tablet_block_hint(&cluster_state, routing_info.table, routing_info.token),
            ),
            None => BatchRoutingHint::without_routing_statement(),
        };

        let span = RequestSpan::new_batch();

        let run_request_once = move |connection: Arc<Connection>, consistency: Consistency| async move {
            connection
                .batch_with_consistency(
                    batch,
                    values_ref,
                    consistency,
                    serial_consistency,
                    routing_hint,
                )
                .await
                .and_then(QueryResponse::into_non_error_query_response)
        };
        let request = Request {
            params: exec_params,
            routing_info,
            run_once: run_request_once,
            span: &span,
        };
        let (run_request_result, coordinator): (
            RunRequestResult<NonErrorQueryResponse>,
            Coordinator,
        ) = await_in_span!(
            self.run_request(&request_token, &cluster_state, &request),
            span.span()
        )?;

        let result = match run_request_result {
            RunRequestResult::IgnoredWriteError => QueryResult::mock_empty(coordinator),
            RunRequestResult::Completed(non_error_query_response) => {
                let result = non_error_query_response.into_query_result(coordinator)?;
                span.record_result_fields(&result);
                result
            }
        };

        Ok(result)
    }

    /// Estabilishes a CQL session with the database
    ///
    /// Usually it's easier to use [SessionBuilder](crate::client::session_builder::SessionBuilder)
    /// instead of calling `Session::connect` directly, because it's more convenient.
    /// # Arguments
    /// * `config` - Connection configuration - known nodes, Compression, etc.
    ///   Must contain at least one known node.
    ///
    /// # Example
    /// ```rust
    /// # use std::error::Error;
    /// # async fn check_only_compiles() -> Result<(), Box<dyn Error>> {
    /// use scylla::client::session::{Session, SessionConfig};
    /// use scylla::cluster::KnownNode;
    ///
    /// let mut config = SessionConfig::new();
    /// config.known_nodes.push(KnownNode::Hostname("127.0.0.1:9042".to_string()));
    ///
    /// let session: Session = Session::connect(config).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect(config: SessionConfig) -> Result<Self, NewSessionError> {
        config.validate()?;

        let session_id = Uuid::new_v4();

        // The policy the connection pools will actually use. Derived here
        // because without the unstable feature the configuration carries no
        // policy at all and a default stands in for it.
        let reconnect_policy: Arc<dyn ReconnectPolicy> = cfg_select! {
            all(scylla_unstable, feature = "unstable-reconnect-policy") => {
                Arc::clone(&config.reconnect_policy)
            }
            _ => Arc::new(ExponentialReconnectPolicy::new()),
        };

        let tcp_socket_options = config.tcp_socket_options();

        let metadata_request_timeouts = config.metadata_request_timeouts();

        let driver_config_reporter = config.driver_config_reporting.then(|| {
            Arc::new(DriverConfigReporter::new(
                &config,
                tcp_socket_options.clone(),
                Arc::clone(&reconnect_policy),
                metadata_request_timeouts,
            ))
        });

        let node_location_preference = Arc::new(config.node_location_preference);
        let known_nodes = config.known_nodes;

        let (tablet_sender, tablet_receiver) = tokio::sync::mpsc::channel(TABLET_CHANNEL_SIZE);

        let tls_provider = if let Some(tls_context) = config.tls_context {
            // To silence warnings when TlsContext is an empty enum (tls features are disabled).
            // In such case, TlsProvider is uninhabited.
            #[cfg_attr(
                not(any(feature = "openssl-010", feature = "rustls-023")),
                expect(unused_variables)
            )]
            let provider = TlsProvider::new_with_global_context(tls_context);
            Some(provider)
        } else {
            None
        };

        let background_tasks = BackgroundTasks::new();
        let connection_config = ConnectionConfig {
            local_ip_address: config.local_ip_address,
            shard_aware_local_port_range: config.shard_aware_local_port_range,
            compression: config.compression,
            tcp_socket_options,
            timestamp_generator: config.timestamp_generator,
            tls_provider,
            authenticator: config.authenticator,
            connect_timeout: config.connect_timeout,
            address_translator: config.address_translator,
            write_coalescing_delay: config
                .enable_write_coalescing
                .then_some(config.write_coalescing_delay),
            keepalive_interval: config.keepalive_interval,
            keepalive_timeout: config.keepalive_timeout,
            identity: config.identity,
            session_id,
            background_tasks: background_tasks.clone(),
        };

        let pool_config = PoolConfig {
            tablet_sender,
            pool_size: config.connection_pool_size,
            can_use_shard_aware_port: !config.disallow_shard_aware_port,
            reconnect_policy,
        };

        let metrics = Arc::new(Metrics::new());

        let host_listener = cfg_select! {
            all(scylla_unstable, feature = "unstable-host-listener") => config.host_listener,
            _ => None,
        };

        let client_routes_config: Option<ClientRoutesConfig> = cfg_select! {
            feature = "unstable-client-routes" => config.client_routes_config,
            _ => None,
        };

        let schema_metadata_fetch_mode = match (
            config.fetch_schema_metadata,
            config.fetch_full_schema_metadata,
        ) {
            (false, _) => SchemaMetadataFetchMode::Disabled,
            (true, false) => SchemaMetadataFetchMode::Enabled(SchemaMetadataFetchLevel::Minimal),
            (true, true) => SchemaMetadataFetchMode::Enabled(SchemaMetadataFetchLevel::Full),
        };

        let cluster = Cluster::new(
            known_nodes,
            connection_config,
            pool_config,
            driver_config_reporter,
            config.keyspaces_to_fetch,
            schema_metadata_fetch_mode,
            metadata_request_timeouts,
            config.hostname_resolution_timeout,
            config.host_filter,
            host_listener,
            Arc::clone(&node_location_preference),
            config.cluster_metadata_refresh_interval,
            config.periodic_metadata_fetch_mode,
            tablet_receiver,
            metrics.as_ref().clone(),
            client_routes_config,
        )
        .await?;

        let default_execution_profile_handle = config.default_execution_profile_handle;

        let session = Self {
            cluster,
            default_execution_profile_handle,
            schema_agreement_interval: config.schema_agreement_interval,
            metrics,
            in_flight: Arc::new(InFlightRequests::new()),
            background_tasks,
            schema_agreement_timeout: config.schema_agreement_timeout,
            schema_agreement_automatic_waiting: config.schema_agreement_automatic_waiting,
            refresh_metadata_on_auto_schema_agreement: config
                .refresh_metadata_on_auto_schema_agreement,
            keyspace_name: Arc::new(ArcSwapOption::default()), // will be set by use_keyspace
            tracing_info_fetch_attempts: config.tracing_info_fetch_attempts,
            tracing_info_fetch_interval: config.tracing_info_fetch_interval,
            tracing_info_fetch_consistency: config.tracing_info_fetch_consistency,
            node_location_preference,
            internal_statements: InternalStatements::default(),
            session_id,
        };

        if let Some(keyspace_name) = config.used_keyspace {
            // Nothing can shut down the session before it is returned, so this does not fail.
            let request_token = session.enter_request().map_err(UseKeyspaceError::from)?;
            session
                .do_use_keyspace(
                    &request_token,
                    keyspace_name,
                    config.keyspace_case_sensitive,
                )
                .await?;
        }

        Ok(session)
    }

    /// Creates and returns ref to a shared statement for querying tracing session info.
    fn get_tracing_session_statement(&self) -> &Statement {
        self.internal_statements.tracing_session.get_or_init(|| {
            let mut stmt = Statement::new(crate::observability::tracing::TRACES_SESSION_QUERY_STR);
            stmt.set_page_size(crate::observability::tracing::TRACING_QUERY_PAGE_SIZE);
            stmt.set_consistency(self.tracing_info_fetch_consistency);
            stmt.set_is_idempotent(true);
            stmt
        })
    }

    /// Creates and returns ref to a shared statement for querying tracing events.
    fn get_tracing_events_statement(&self) -> &Statement {
        self.internal_statements.tracing_events.get_or_init(|| {
            let mut stmt = Statement::new(crate::observability::tracing::TRACES_EVENTS_QUERY_STR);
            stmt.set_page_size(crate::observability::tracing::TRACING_QUERY_PAGE_SIZE);
            stmt.set_consistency(self.tracing_info_fetch_consistency);
            stmt.set_is_idempotent(true);
            stmt
        })
    }

    /// Creates and returns ref to a shared statement for querying schema version.
    fn get_schema_version_statement(&self) -> &Statement {
        self.internal_statements.schema_version.get_or_init(|| {
            let mut statement = Statement::new(SCHEMA_VERSION_QUERY_STR);
            // Use ONE consistency for schema version queries - this is a local query
            // that reads from system.local, so ONE is appropriate.
            statement.set_consistency(Consistency::One);
            statement.set_is_idempotent(true);
            statement
        })
    }

    async fn do_query_unpaged(
        &self,
        request_token: &InFlightGuard,
        statement: &Statement,
        values: impl SerializeRow,
    ) -> Result<QueryResult, ExecutionError> {
        let (result, paging_state_response) = self
            .query(
                request_token,
                statement,
                values,
                None,
                PagingState::start(),
                RequestPaging::Unpaged,
            )
            .await?;
        if !paging_state_response.finished() {
            error!(
                "Unpaged unprepared query returned a non-empty paging state! This is a driver-side or server-side bug."
            );
            return Err(ExecutionError::LastAttemptError(
                RequestAttemptError::NonfinishedPagingState,
            ));
        }
        Ok(result)
    }

    async fn do_query_single_page(
        &self,
        request_token: &InFlightGuard,
        statement: &Statement,
        values: impl SerializeRow,
        paging_state: PagingState,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        self.query(
            request_token,
            statement,
            values,
            Some(statement.get_validated_page_size()),
            paging_state,
            RequestPaging::Manual,
        )
        .await
    }

    /// Sends a request to the database.
    /// Optionally continues fetching results from a saved point.
    ///
    /// This is now an internal method only.
    ///
    /// Tl;dr: use [Session::query_unpaged], [Session::query_single_page] or [Session::query_iter] instead.
    ///
    /// The rationale is that we believe that paging is so important concept (and it has shown to be error-prone as well)
    /// that we need to require users to make a conscious decision to use paging or not. For that, we expose
    /// the aforementioned 3 methods clearly differing in naming and API, so that no unconscious choices about paging
    /// should be made.
    async fn query(
        &self,
        request_token: &InFlightGuard,
        statement: &Statement,
        values: impl SerializeRow,
        page_size: Option<PageSize>,
        paging_state: PagingState,
        request_paging: RequestPaging,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let execution_profile = statement
            .get_execution_profile_handle()
            .unwrap_or_else(|| self.get_default_execution_profile_handle())
            .access();

        let cluster_state = self.get_cluster_state();

        let exec_params = RequestExecutionParams::new_for_session_apis(
            &statement.config,
            &execution_profile,
            &self.metrics,
            request_paging,
        );

        let serial_consistency = exec_params.serial_consistency;

        let routing_info = RoutingInfo {
            consistency: exec_params.consistency,
            serial_consistency,
            token: None,
            table: None,
            is_confirmed_lwt: false,
            node_location_preference: &self.node_location_preference,
        };

        let span = RequestSpan::new_query(&statement.contents);
        let run_request_once = async |connection: Arc<Connection>, consistency: Consistency| {
            if values.is_empty() {
                span.record_request_size(0);
                connection
                    .query_raw_with_consistency(
                        statement,
                        consistency,
                        serial_consistency,
                        page_size,
                        paging_state.clone(),
                    )
                    .await
                    .and_then(QueryResponse::into_non_error_query_response)
            } else {
                let prepared = connection.prepare(statement).await?;
                let serialized = prepared.serialize_values(&values)?;
                // We calculate the tablet hint to avoid getting unnecessary tablet feedbacks
                // from the server
                let tablet_hint = {
                    let maybe_token = prepared
                        .extract_partition_key_and_calculate_token(&serialized)
                        // The error is benign: we can still execute the request, just without the hint.
                        .unwrap_or(None)
                        // We only care about token to calculate tablet hint.
                        .map(|(_pk, token)| token);
                    choose_tablet_block_hint(&cluster_state, prepared.get_table_spec(), maybe_token)
                };

                span.record_request_size(serialized.buffer_size());
                connection
                    .execute_raw_with_consistency(&ExecuteArgs {
                        prepared_statement: &prepared,
                        values: &serialized,
                        consistency,
                        serial_consistency,
                        page_size,
                        paging_state: &paging_state,
                        tablet_block_hint: tablet_hint,
                    })
                    .await
                    .and_then(QueryResponse::into_non_error_query_response)
            }
        };
        let request = Request {
            params: exec_params,
            routing_info,
            run_once: run_request_once,
            span: &span,
        };
        let (run_request_result, coordinator): (
            RunRequestResult<NonErrorQueryResponse>,
            Coordinator,
        ) = await_in_span!(
            self.run_request(request_token, &cluster_state, &request),
            span.span()
        )?;

        let response = match run_request_result {
            RunRequestResult::IgnoredWriteError => NonErrorQueryResponse {
                response: NonErrorResponse::Result(result::Result::Void),
                tracing_id: None,
                warnings: Box::default(),
            },
            RunRequestResult::Completed(response) => response,
        };

        let (result, paging_state_response) =
            response.into_query_result_and_paging_state(coordinator)?;
        span.record_result_fields(&result);

        Ok((result, paging_state_response))
    }

    pub(crate) async fn handle_set_keyspace_response(
        &self,
        request_token: &InFlightGuard,
        response: &NonErrorQueryResponse,
    ) -> Result<(), UseKeyspaceError> {
        if let Some(set_keyspace) = response.as_set_keyspace() {
            debug!(
                "Detected USE KEYSPACE query, setting session's keyspace to {}",
                set_keyspace.keyspace_name
            );
            self.do_use_keyspace(request_token, set_keyspace.keyspace_name.clone(), true)
                .await?;
        }

        Ok(())
    }
}

#[derive(Debug, Error)]
/// Errors that can occur during automatic awaiting of schema agreement after a schema change.
pub(crate) enum AutoSchemaAwaitingError {
    /// Schema agreement could not be reached.
    #[error("Schema agreement could not be reached: {0}")]
    SchemaAgreement(#[from] SchemaAgreementError),
    /// Metadata refresh after reaching schema agreement failed.
    #[error("Metadata refresh after reaching schema agreement failed: {0}")]
    MetadataRefresh(#[from] MetadataError),
}

impl From<AutoSchemaAwaitingError> for ExecutionError {
    fn from(err: AutoSchemaAwaitingError) -> Self {
        match err {
            AutoSchemaAwaitingError::SchemaAgreement(e) => e.into(),
            AutoSchemaAwaitingError::MetadataRefresh(e) => e.into(),
        }
    }
}

impl From<AutoSchemaAwaitingError> for PagerExecutionError {
    fn from(err: AutoSchemaAwaitingError) -> Self {
        match err {
            AutoSchemaAwaitingError::SchemaAgreement(e) => e.into(),
            AutoSchemaAwaitingError::MetadataRefresh(e) => e.into(),
        }
    }
}

impl Session {
    pub(crate) async fn handle_auto_await_schema_agreement(
        &self,
        request_token: &InFlightGuard,
        response: &NonErrorQueryResponse,
        coordinator_id: Uuid,
    ) -> Result<(), AutoSchemaAwaitingError> {
        if self.schema_agreement_automatic_waiting && response.as_schema_change().is_some() {
            debug!("Detected schema change, so awaiting schema agreement automatically...");
            self.await_schema_agreement_with_required_node(request_token, Some(coordinator_id))
                .await?;
            debug!("Auto schema agreement awaiting: schema agreement reached.",);

            if self.refresh_metadata_on_auto_schema_agreement {
                self.do_refresh_metadata(request_token).await?;
            }
        }

        Ok(())
    }

    async fn do_query_iter(
        &self,
        request_token: &InFlightGuard,
        statement: Statement,
        values: impl SerializeRow,
    ) -> Result<QueryPager, PagerExecutionError> {
        if values.is_empty() {
            self.do_query_iter_without_values(request_token, statement)
                .await
        } else {
            // Making QueryPager::new_for_query work with values is too hard (if even possible)
            // so instead of sending one prepare to a specific connection on each iterator query,
            // we fully prepare a statement beforehand.
            let prepared = self.prepare_nongeneric(request_token, &statement).await?;
            let values = prepared.serialize_values(&values)?;
            QueryPager::new_for_prepared_statement(request_token, self, prepared, values).await
        }
    }

    /// `Session::query_iter` specialization for empty values.
    async fn do_query_iter_without_values(
        &self,
        request_token: &InFlightGuard,
        statement: Statement,
    ) -> Result<QueryPager, PagerExecutionError> {
        QueryPager::new_for_unprepared_statement_without_values(request_token, self, statement)
            .await
    }

    /// Prepares a statement on the server side and returns a prepared statement,
    /// which can later be used to perform more efficient requests.
    ///
    /// The statement is prepared on all nodes. This function finishes once all nodes respond
    /// with either success or an error.
    ///
    /// Prepared statements are much faster than unprepared statements:
    /// * Database doesn't need to parse the statement string upon each execution (only once)
    /// * They are properly load balanced using token aware routing
    ///
    /// <div class="warning">
    ///
    /// **Warning!**
    ///
    /// **Prepare a statement once** (e.g., store it in a variable, static, or struct field),
    /// then **execute it multiple times** with different values.
    /// Do **NOT** call `prepare()` repeatedly for the same statement before each execution -
    /// this defeats the purpose of prepared statements and significantly degrades performance.
    ///
    /// </div>
    ///
    /// <div class="warning">
    ///
    /// **Warning!**
    ///
    /// For token/shard aware load balancing to work properly, all partition key values
    /// must be sent as bound values
    /// (see [performance section](https://rust-driver.docs.scylladb.com/stable/statements/prepared.html#performance))
    ///
    /// </div>
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/prepared.html) for more information.
    /// See the documentation of [`PreparedStatement`].
    ///
    /// # Arguments
    /// * `statement` - statement to prepare, can be just a `&str` or the [`Statement`] struct.
    ///
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::prepared::PreparedStatement;
    ///
    /// // Prepare the statement ONCE for later execution
    /// let prepared: PreparedStatement = session
    ///     .prepare("INSERT INTO ks.tab (a) VALUES(?)")
    ///     .await?;
    ///
    /// // Execute the prepared statement multiple times
    /// let to_insert: i32 = 12345;
    /// session.execute_unpaged(&prepared, (to_insert,)).await?;
    ///
    /// let to_insert: i32 = 67890;
    /// session.execute_unpaged(&prepared, (to_insert,)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn prepare(
        &self,
        statement: impl Into<Statement>,
    ) -> Result<PreparedStatement, PrepareError> {
        let request_token = self.enter_request()?;
        let statement = statement.into();
        self.prepare_nongeneric(&request_token, &statement).await
    }

    // Introduced to avoid monomorphisation of this large function.
    async fn prepare_nongeneric(
        &self,
        _request_token: &InFlightGuard,
        statement: &Statement,
    ) -> Result<PreparedStatement, PrepareError> {
        let cluster_state = self.get_cluster_state();

        // Start by attempting preparation on a single (random) connection to every node.
        {
            let mut connections_to_nodes = cluster_state.iter_working_connections_to_nodes()?;
            let on_all_nodes_result =
                Self::prepare_on_all(statement, &cluster_state, &mut connections_to_nodes).await;
            if let Ok(prepared) = on_all_nodes_result {
                // We succeeded in preparing the statement on at least one node. We're done.
                // Other nodes could have failed to prepare the statement, but this will be handled
                // as `DbError::Unprepared` upon execution, followed by a repreparation attempt.
                return Ok(prepared);
            }
        }

        // We could have been just unlucky: we could have possibly chosen random connections all of which were defunct
        // (one possibility is that we targeted overloaded shards).
        // Let's try again, this time on connections to every shard. This is a "last call" fallback.
        {
            let mut connections_to_shards = cluster_state.iter_working_connections_to_shards()?;

            Self::prepare_on_all(statement, &cluster_state, &mut connections_to_shards).await
        }
    }

    /// Prepares the statement on all given connections.
    /// These are intended to be connections to either all nodes or all shards.
    ///
    /// ASSUMPTION: the `working_connections` Iterator is nonempty.
    ///
    /// Returns:
    /// - `Ok(PreparedStatement)`, if preparation succeeded on at least one connection;
    /// - `Err(PrepareError)`, if no connection is working or preparation failed on all attempted connections.
    // TODO: There are no timeouts here. So, just one stuck node freezes the driver here, potentially indefinitely long.
    // Also, what the driver requires to get from the cluster is the prepared statement metadata.
    // It suffices that it gets only one copy of it, just from one success response. Therefore, it's a possible
    // optimisation that the function only waits for one preparation to finish successfully, and then it returns.
    // For it to be done, other preparations must continue in the background, on a separate tokio task.
    // Describing issue: #1332.
    async fn prepare_on_all(
        statement: &Statement,
        cluster_state: &ClusterState,
        working_connections: &mut (dyn Iterator<Item = Arc<Connection>> + Send),
    ) -> Result<PreparedStatement, PrepareError> {
        // Find the first result that is Ok, or Err if all failed.
        let preparations =
            working_connections.map(|c| async move { c.prepare_raw(statement).await });
        let raw_prepared_statements_results = join_all(preparations).await;

        let mut raw_prepared_statements_results_iter = raw_prepared_statements_results.into_iter();

        // Safety: We pass a nonempty iterator, so there will be at least one result.
        let first_ok_or_error = raw_prepared_statements_results_iter
            .by_ref()
            .find_or_first(|res| res.is_ok())
            .unwrap(); // Safety: there is at least one connection.

        let mut prepared: PreparedStatement = first_ok_or_error
            .map_err(|first_attempt| PrepareError::AllAttemptsFailed { first_attempt })?
            .into_prepared_statement();

        // Validate prepared ids equality.
        for another_raw_prepared in raw_prepared_statements_results_iter.flatten() {
            if prepared.get_id() != another_raw_prepared.get_id() {
                tracing::error!(
                    "Got differing ids upon statement preparation: statement \"{}\", id1: {:?}, id2: {:?}",
                    prepared.get_statement(),
                    prepared.get_id(),
                    another_raw_prepared.get_id()
                );
                return Err(PrepareError::PreparedStatementIdsMismatch);
            }

            // Collect all tracing ids from prepare() queries in the final result
            prepared
                .prepare_tracing_ids
                .extend(another_raw_prepared.tracing_id());
        }

        // This is the first preparation that succeeded.
        // Let's return the PreparedStatement.
        prepared.set_partitioner_name(
            Self::extract_partitioner_name(&prepared, cluster_state)
                .and_then(PartitionerName::from_str)
                .unwrap_or_default(),
        );

        Ok(prepared)
    }

    fn extract_partitioner_name<'a>(
        prepared: &PreparedStatement,
        cluster_state: &'a ClusterState,
    ) -> Option<&'a str> {
        let table_spec = prepared.get_table_spec()?;
        cluster_state
            .keyspaces
            .get(table_spec.ks_name())?
            .tables
            .get(table_spec.table_name())?
            .partitioner
            .as_deref()
    }

    /// Executes a prepared statement with already-serialized values.
    ///
    /// This method is made public for the python-rs driver, which pre-serializes
    /// values on the Python side and passes raw serialized bytes directly.
    ///
    /// If `paged` is `true`, paging is enabled using the prepared statement's
    /// validated page size.
    #[cfg(all(scylla_unstable, feature = "unstable-python-rs"))]
    pub async fn execute_unstable(
        &self,
        prepared: &PreparedStatement,
        serialized_values: &SerializedValues,
        paged: bool,
        paging_state: PagingState,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        let request_token = self.enter_request()?;
        let (page_size, request_paging) = if paged {
            (
                Some(prepared.get_validated_page_size()),
                RequestPaging::Manual,
            )
        } else {
            (None, RequestPaging::Unpaged)
        };

        self.execute(
            &request_token,
            prepared,
            serialized_values,
            page_size,
            &paging_state,
            request_paging,
        )
        .await
    }

    /// Sends a prepared request to the database, optionally continuing from a saved point.
    ///
    /// This is now an internal method only.
    ///
    /// Tl;dr: use [Session::execute_unpaged], [Session::execute_single_page] or [Session::execute_iter] instead.
    ///
    /// The rationale is that we believe that paging is so important concept (and it has shown to be error-prone as well)
    /// that we need to require users to make a conscious decision to use paging or not. For that, we expose
    /// the aforementioned 3 methods clearly differing in naming and API, so that no unconscious choices about paging
    /// should be made.
    async fn execute(
        &self,
        request_token: &InFlightGuard,
        prepared: &PreparedStatement,
        serialized_values: &SerializedValues,
        page_size: Option<PageSize>,
        // Taken by reference: an async fn keeps arguments taken by value twice in
        // its state.
        paging_state: &PagingState,
        request_paging: RequestPaging,
    ) -> Result<(QueryResult, PagingStateResponse), ExecutionError> {
        // Scoped, so that the partition key, needed only for the span, is not kept
        // in this future's state while the request runs.
        let (token, span) = {
            let (partition_key, token) = prepared
                .extract_partition_key_and_calculate_token(serialized_values)
                .map_err(PartitionKeyError::into_execution_error)?
                .unzip();
            let span = RequestSpan::new_prepared(
                partition_key.as_ref().map(|pk| pk.iter()),
                token,
                serialized_values.buffer_size(),
            );
            (token, span)
        };

        let execution_profile = prepared
            .get_execution_profile_handle()
            .unwrap_or_else(|| self.get_default_execution_profile_handle())
            .access();

        let cluster_state = self.get_cluster_state();

        let exec_params = RequestExecutionParams::new_for_session_apis(
            &prepared.config,
            &execution_profile,
            &self.metrics,
            request_paging,
        );

        let serial_consistency = exec_params.serial_consistency;

        let table_spec = prepared.get_table_spec();

        let routing_info = RoutingInfo {
            consistency: exec_params.consistency,
            serial_consistency,
            token,
            table: table_spec,
            is_confirmed_lwt: prepared.is_confirmed_lwt(),
            node_location_preference: &self.node_location_preference,
        };

        let tablet_block_hint =
            choose_tablet_block_hint(&cluster_state, routing_info.table, routing_info.token);

        if !span.span().is_disabled()
            && let (Some(table_spec), Some(token)) = (routing_info.table, token)
            && let Ok(replicas) = cluster_state.get_token_endpoints_iter(table_spec, token)
        {
            span.record_replicas(replicas)
        }

        let run_request_once = move |connection: Arc<Connection>, consistency: Consistency| {
            // Built outside of the attempt's future, which then keeps only the
            // arguments, not also the values they are built from.
            let args = ExecuteArgs {
                prepared_statement: prepared,
                values: serialized_values,
                consistency,
                serial_consistency,
                page_size,
                paging_state,
                tablet_block_hint,
            };
            async move {
                connection
                    .execute_raw_with_consistency(&args)
                    .await
                    .and_then(QueryResponse::into_non_error_query_response)
            }
        };
        let request = Request {
            params: exec_params,
            routing_info,
            run_once: run_request_once,
            span: &span,
        };
        let (run_request_result, coordinator): (
            RunRequestResult<NonErrorQueryResponse>,
            Coordinator,
        ) = await_in_span!(
            self.run_request(request_token, &cluster_state, &request),
            span.span()
        )?;

        let response = match run_request_result {
            RunRequestResult::IgnoredWriteError => NonErrorQueryResponse {
                response: NonErrorResponse::Result(result::Result::Void),
                tracing_id: None,
                warnings: Box::default(),
            },
            RunRequestResult::Completed(response) => response,
        };

        let (result, paging_state_response) =
            response.into_query_result_and_paging_state(coordinator)?;
        span.record_result_fields(&result);

        Ok((result, paging_state_response))
    }

    /// Does the same as [`Session::execute_iter`], but takes values serialized
    /// by the caller, which wrapper drivers (e.g. C#-RS Driver) need. It is only
    /// available when the `unstable-csharp-rs` feature is enabled.
    ///
    /// This function is intended to be used by the C#-RS Driver's internals
    /// and it's potentially a footgun: if a user passes `SerializedValues`
    /// that don't match the prepared statement, the driver will misbehave
    /// (potentially leading to data corruption).
    /// Therefore, this function must not be exposed to end users of the Rust driver.
    #[cfg(all(scylla_unstable, feature = "unstable-csharp-rs"))]
    #[inline]
    pub async fn execute_iter_preserialized(
        &self,
        prepared: PreparedStatement,
        values: SerializedValues,
    ) -> Result<QueryPager, PagerExecutionError> {
        let request_token = self.enter_request()?;
        QueryPager::new_for_prepared_statement(&request_token, self, prepared, values).await
    }

    /// Prepares all statements within the batch and returns a new batch where every
    /// statement is prepared.
    ///
    /// # Example
    /// ```rust
    /// # extern crate scylla;
    /// # use scylla::client::session::Session;
    /// # use std::error::Error;
    /// # async fn check_only_compiles(session: &Session) -> Result<(), Box<dyn Error>> {
    /// use scylla::statement::batch::Batch;
    ///
    /// // Create a batch statement with unprepared statements
    /// let mut batch: Batch = Default::default();
    /// batch.append_statement("INSERT INTO ks.simple_unprepared1 VALUES(?, ?)");
    /// batch.append_statement("INSERT INTO ks.simple_unprepared2 VALUES(?, ?)");
    ///
    /// // Prepare all statements in the batch at once
    /// let prepared_batch: Batch = session.prepare_batch(&batch).await?;
    ///
    /// // Specify bound values to use with each statement
    /// let batch_values = ((1_i32, 2_i32),
    ///                     (3_i32, 4_i32));
    ///
    /// // Run the prepared batch
    /// session.batch(&prepared_batch, batch_values).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn prepare_batch(&self, batch: &Batch) -> Result<Batch, PrepareError> {
        let request_token = self.enter_request()?;
        let request_token = &request_token;
        let mut prepared_batch = batch.clone();

        try_join_all(
            prepared_batch
                .statements
                .iter_mut()
                .map(|statement| async move {
                    if let BatchStatement::Query(query) = statement {
                        let prepared = self.prepare_nongeneric(request_token, query).await?;
                        *statement = BatchStatement::PreparedStatement(prepared);
                    }
                    Ok::<(), PrepareError>(())
                }),
        )
        .await?;

        Ok(prepared_batch)
    }

    /// Sends `USE <keyspace_name>` request on all connections.
    ///
    /// This allows to write `SELECT * FROM table` instead of `SELECT * FROM keyspace.table`.
    ///
    /// Once this returns successfully, all connections of the session use the new keyspace.
    /// Requests executed while it is still running may go to connections that use either
    /// the new or the previous one.
    ///
    /// Calls are serialized: a switch does not start before the previous one finished on all
    /// connections. Which of two racing calls ends up as the session's keyspace is unspecified.
    ///
    /// A connection that fails to switch is closed, rather than left serving requests against
    /// the keyspace used before. A `use_keyspace` that fails on every connection therefore
    /// leaves the session unable to execute requests: if the keyspace does not exist, the
    /// connections opened to replace the closed ones cannot switch to it either. Setting a
    /// keyspace that exists makes the session recover.
    ///
    /// Note that even a failed `use_keyspace` can change the currently used keyspace - the
    /// request is sent on all connections and can overwrite the previously used keyspace.
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/statements/usekeyspace.html) for more information
    ///
    /// # Arguments
    ///
    /// * `keyspace_name` - keyspace name to use,
    ///   keyspace names can have up to 48 alphanumeric characters and contain underscores
    /// * `case_sensitive` - if set to true the generated statement will put keyspace name in quotes
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use scylla::client::session_builder::SessionBuilder;
    /// # use scylla::client::Compression;
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// # let session = SessionBuilder::new().known_node("127.0.0.1:9042").build().await?;
    /// session
    ///     .query_unpaged("INSERT INTO my_keyspace.tab (a) VALUES ('test1')", &[])
    ///     .await?;
    ///
    /// session.use_keyspace("my_keyspace", false).await?;
    ///
    /// // Now we can omit keyspace name in the statement
    /// session
    ///     .query_unpaged("INSERT INTO tab (a) VALUES ('test2')", &[])
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn use_keyspace(
        &self,
        keyspace_name: impl Into<String>,
        case_sensitive: bool,
    ) -> Result<(), UseKeyspaceError> {
        let request_token = self.enter_request()?;
        self.do_use_keyspace(&request_token, keyspace_name.into(), case_sensitive)
            .await
    }

    /// Implements [`Session::use_keyspace`].
    /// The driver calls this function directly, when a request that it
    /// executes needs to change the keyspace.
    pub(crate) async fn do_use_keyspace(
        &self,
        _request_token: &InFlightGuard,
        keyspace_name: String,
        case_sensitive: bool,
    ) -> Result<(), UseKeyspaceError> {
        self.keyspace_name
            .store(Some(Arc::new(keyspace_name.clone())));

        // Trying to pass keyspace as bound value in "USE ?" doesn't work
        // So we have to create a string for query: "USE " + new_keyspace
        // To avoid any possible CQL injections it's good to verify that the name is valid
        let verified_ks_name = VerifiedKeyspaceName::new(keyspace_name, case_sensitive)?;

        self.cluster.use_keyspace(verified_ks_name).await
    }

    /// Manually trigger a metadata refresh.
    ///
    /// The driver will fetch current nodes in the cluster and update its metadata.
    ///
    /// Normally this is not needed, the driver should automatically detect
    /// all metadata changes in the cluster.
    pub async fn refresh_metadata(&self) -> Result<(), MetadataError> {
        let request_token = self.enter_request()?;
        self.do_refresh_metadata(&request_token).await
    }

    /// Implements [`Session::refresh_metadata`].
    /// The driver calls this function directly, when a request that it
    /// executes needs fresh metadata.
    async fn do_refresh_metadata(
        &self,
        _request_token: &InFlightGuard,
    ) -> Result<(), MetadataError> {
        debug!("Session: requested metadata refresh");
        let res = self.cluster.refresh_metadata().await;
        debug!("Session: finished metadata refresh");
        res
    }

    /// Shuts down the session gracefully.
    ///
    /// The shutdown has these steps:
    /// 1. The session stops accepting new requests. Each method that sends
    ///    requests to the cluster then returns a `SessionShutDown` error,
    ///    for example [`ExecutionError::SessionShutDown`].
    ///    A [`QueryPager`] returns [`NextPageError::SessionShutDown`](crate::errors::NextPageError::SessionShutDown)
    ///    when it must fetch a new page.
    /// 2. The session waits until the requests in flight complete.
    ///    A page that a [`QueryPager`] fetched before the shutdown stays available.
    ///    The shutdown does not wait until you read it.
    /// 3. The session stops its background tasks, and closes all its
    ///    connections, including the control connection.
    ///
    /// When this method returns, all connections of the session are closed.
    /// You can not start the session again. Create a new session instead.
    ///
    /// # Timeouts
    ///
    /// This method waits for the requests in flight without a time limit.
    /// To set a limit, use [`shutdown_timeout`](Self::shutdown_timeout).
    /// To close the connections at once, use
    /// [`shutdown_forced`](Self::shutdown_forced).
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. If you cancel it, the session continues to
    /// reject new requests, but some background tasks can continue to run.
    /// To complete the shutdown, call a shutdown method again.
    ///
    /// You can call this method more than once, also concurrently.
    pub async fn shutdown(&self) {
        debug!("Session: shutdown started, rejecting new requests");
        self.in_flight.close();
        self.in_flight.wait_idle().await;

        debug!("Session: no requests in flight, stopping background tasks");
        self.background_tasks.stop_all().await;
        debug!("Session: shutdown complete");
    }

    /// Shuts down the session gracefully, but forces the shutdown if the
    /// requests in flight do not complete within `timeout`.
    ///
    /// First, this method does the steps of [`shutdown`](Self::shutdown).
    /// If they do not complete within `timeout`, it continues as
    /// [`shutdown_forced`](Self::shutdown_forced): the requests that are still
    /// in flight fail.
    ///
    /// When this method returns, all connections of the session are closed.
    ///
    /// Returns `true` if the requests in flight completed within `timeout`.
    /// Returns `false` if the shutdown was forced.
    ///
    /// # Example
    /// ```rust
    /// # use scylla::client::session::Session;
    /// # use std::time::Duration;
    /// # async fn example(session: &Session) {
    /// if !session.shutdown_timeout(Duration::from_secs(10)).await {
    ///     eprintln!("Some requests did not complete in 10 seconds");
    /// }
    /// # }
    /// ```
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe, as [`shutdown`](Self::shutdown) is.
    /// To complete the shutdown after a cancel, call a shutdown method again.
    pub async fn shutdown_timeout(&self, timeout: Duration) -> bool {
        if tokio::time::timeout(timeout, self.shutdown()).await.is_ok() {
            return true;
        }
        self.shutdown_forced().await;
        false
    }

    /// Shuts down the session at once, and does not wait for the requests in flight.
    ///
    /// The session stops accepting new requests, as in step 1 of
    /// [`shutdown`](Self::shutdown). Then it stops its background tasks, and
    /// closes all its connections. The requests in flight fail, for example
    /// with a broken connection error.
    ///
    /// When this method returns, all connections of the session are closed.
    /// The failed requests can return after this method returns.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. It stops the background tasks before it
    /// waits for them. To wait until all connections are closed after a
    /// cancel, call a shutdown method again.
    ///
    /// You can call this method during a graceful shutdown, and after it.
    ///
    /// Dropping the session does the same, but does not wait until the
    /// connections are closed.
    pub async fn shutdown_forced(&self) {
        debug!("Session: forced shutdown, rejecting new requests and stopping background tasks");
        self.in_flight.close();
        self.background_tasks.stop_all().await;
    }

    /// Returns `true` once a shutdown has started.
    ///
    /// A shutdown starts when the future of [`shutdown`](Self::shutdown),
    /// [`shutdown_timeout`](Self::shutdown_timeout) or
    /// [`shutdown_forced`](Self::shutdown_forced) is first polled. From then
    /// on, the session rejects new requests. Thus, this method returns `true`
    /// also while the shutdown is in progress, and after it was cancelled.
    ///
    /// Once this method returns `true`, it never returns `false` again.
    pub fn is_shutdown(&self) -> bool {
        self.in_flight.is_closed()
    }

    /// Access metrics collected by the driver.
    ///
    /// Driver collects various metrics like number of queries or query latencies.
    /// They can be read using this method.
    #[cfg(feature = "metrics")]
    pub fn get_metrics(&self) -> Arc<Metrics> {
        self.get_metrics_priv()
    }

    /// Admits a request that a public method starts.
    ///
    /// Each public method that sends requests to the cluster calls this
    /// first, and keeps the guard until it returns. The steps of an admitted
    /// request must not call it again: they must not be rejected halfway.
    ///
    /// The internal functions that send requests take a reference to the
    /// guard as an argument. So a public method that does not call this can
    /// not call them, and does not compile.
    fn enter_request(&self) -> Result<InFlightGuard, SessionShutDownError> {
        self.in_flight.try_enter().ok_or(SessionShutDownError)
    }

    pub(crate) fn get_in_flight_requests(&self) -> &Arc<InFlightRequests> {
        &self.in_flight
    }

    pub(crate) fn get_metrics_priv(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }

    /// Access cluster state visible by the driver.
    ///
    /// Driver collects various information about network topology or schema.
    /// It can be read using this method.
    pub fn get_cluster_state(&self) -> Arc<ClusterState> {
        self.cluster.get_state()
    }

    /// Get [`TracingInfo`] of a traced query performed earlier
    ///
    /// See [the book](https://rust-driver.docs.scylladb.com/stable/tracing/tracing.html)
    /// for more information about query tracing
    pub async fn get_tracing_info(&self, tracing_id: &Uuid) -> Result<TracingInfo, TracingError> {
        let request_token = self.enter_request()?;
        // tracing_info_fetch_attempts is NonZeroU32 so at least one attempt will be made
        for _ in 0..self.tracing_info_fetch_attempts.get() {
            let current_try: Option<TracingInfo> = self
                .try_getting_tracing_info(&request_token, tracing_id)
                .await?;

            match current_try {
                Some(tracing_info) => return Ok(tracing_info),
                None => tokio::time::sleep(self.tracing_info_fetch_interval).await,
            };
        }

        Err(TracingError::EmptyResults)
    }

    /// Gets the name of the keyspace that is currently set, or `None` if no
    /// keyspace was set.
    ///
    /// It will initially return the name of the keyspace that was set
    /// in the session configuration, but calling `use_keyspace` will update
    /// it.
    ///
    /// Note: the return value might be wrong if `use_keyspace` was called
    /// concurrently or it previously failed. It is also unspecified
    /// if `get_keyspace` is called concurrently with `use_keyspace`.
    #[inline]
    pub fn get_keyspace(&self) -> Option<Arc<String>> {
        self.keyspace_name.load_full()
    }

    /// Returns the identifier of this session.
    ///
    /// Every connection the session opens reports this value to the cluster
    /// under the `SESSION_ID` `STARTUP` option, where it lands in
    /// `system.clients.client_options`. Logging it, or attaching it as a metric
    /// label, is what allows client-side observations to be matched with those
    /// rows, instead of correlating by address and port.
    ///
    /// The identifier is assigned at session creation and never changes.
    #[inline]
    pub fn session_id(&self) -> Uuid {
        self.session_id
    }

    // Tries getting the tracing info
    // If the queries return 0 rows then returns None - the information didn't reach this node yet
    // If there is some other error returns this error
    async fn try_getting_tracing_info(
        &self,
        request_token: &InFlightGuard,
        tracing_id: &Uuid,
    ) -> Result<Option<TracingInfo>, TracingError> {
        // Get statements for tracing queries.
        // Consistency is set during construction based on session's tracing_info_fetch_consistency.
        let traces_session_stmt = self.get_tracing_session_statement();
        let traces_events_stmt = self.get_tracing_events_statement();

        // Using non-public do_query_unpaged allows us to avoid cloning.
        let (traces_session_res, traces_events_res) = tokio::try_join!(
            self.do_query_unpaged(request_token, traces_session_stmt, (tracing_id,)),
            self.do_query_unpaged(request_token, traces_events_stmt, (tracing_id,))
        )?;

        // Get tracing info
        let maybe_tracing_info: Option<TracingInfo> = traces_session_res
            .into_rows_result()
            .map_err(TracingError::TracesSessionIntoRowsResultError)?
            .maybe_first_row()
            .map_err(|err| match err {
                MaybeFirstRowError::TypeCheckFailed(e) => {
                    TracingError::TracesSessionInvalidColumnType(e)
                }
                MaybeFirstRowError::DeserializationFailed(e) => {
                    TracingError::TracesSessionDeserializationFailed(e)
                }
            })?;

        let Some(mut tracing_info) = maybe_tracing_info else {
            return Ok(None);
        };

        if tracing_info.duration.is_none() {
            return Ok(None);
        }

        // Get tracing events
        let tracing_event_rows_result = traces_events_res
            .into_rows_result()
            .map_err(TracingError::TracesEventsIntoRowsResultError)?;
        let tracing_event_rows = tracing_event_rows_result.rows().map_err(|err| match err {
            RowsError::TypeCheckFailed(err) => TracingError::TracesEventsInvalidColumnType(err),
        })?;

        tracing_info.events = tracing_event_rows
            .collect::<Result<_, _>>()
            .map_err(TracingError::TracesEventsDeserializationFailed)?;

        if tracing_info.events.is_empty() {
            return Ok(None);
        }

        Ok(Some(tracing_info))
    }
}

impl Session {
    /// This method allows to easily run a request using load balancing, retry policy etc.
    /// The request's `run_once` closure is used to execute the request once on a
    /// chosen connection.
    /// - query will use connection.query()
    /// - execute will use connection.execute()
    ///
    /// If this closure fails with some errors, retry policy is used to perform retries.
    /// On success, this request's result is returned.
    // The closure takes an `Arc`, because with `Fn` the returned future can't
    // borrow the connection. An `AsyncFn` bound would allow it, but rustc then
    // can't prove that the request futures are `Send` ("implementation of
    // `Send` is not general enough"), even for closures that don't borrow.
    async fn run_request<F, QueryFut>(
        &self,
        request_token: &InFlightGuard,
        state: &ClusterState,
        // Taken by reference: an async fn keeps arguments taken by value twice in
        // its state.
        request: &Request<'_, F>,
    ) -> Result<(RunRequestResult<NonErrorQueryResponse>, Coordinator), ExecutionError>
    where
        F: Fn(Arc<Connection>, Consistency) -> QueryFut,
        QueryFut: Future<Output = Result<NonErrorQueryResponse, RequestAttemptError>>,
    {
        let mut request_plan = load_balancing::Plan::new(
            request.params.load_balancing_policy,
            &request.routing_info,
            state,
        )
        .map(|(node, shard)| NodeAttemptTarget::new(node, shard));

        let RequestExecutionOutcome {
            result,
            coordinator,
        } = request
            .run_request_no_side_effects(&mut request_plan)
            .await
            .map_err(RequestError::into_execution_error)?;

        // Automatically handle meaningful responses. Checked before awaiting, so
        // that other responses don't pay for constructing the handlers' future.
        // Such responses are rare, so the future is boxed to keep it out of every
        // request's future.
        if let RunRequestResult::Completed(ref response) = result
            && (response.as_set_keyspace().is_some() || response.as_schema_change().is_some())
        {
            Box::pin(self.handle_response_side_effects(
                request_token,
                response,
                coordinator.node().host_id,
            ))
            .await?;
        }

        Ok((result, coordinator))
    }

    // Awaiting both handlers through one future keeps `run_request`'s result
    // alive across a single await point, so the compiler can overlap it with
    // the request's future instead of reserving separate space for it.
    async fn handle_response_side_effects(
        &self,
        request_token: &InFlightGuard,
        response: &NonErrorQueryResponse,
        coordinator_id: Uuid,
    ) -> Result<(), ExecutionError> {
        self.handle_set_keyspace_response(request_token, response)
            .await?;
        self.handle_auto_await_schema_agreement(request_token, response, coordinator_id)
            .await?;
        Ok(())
    }
}

impl Session {
    /// Awaits schema agreement among all reachable nodes.
    ///
    /// Issues an agreement check each `Session::schema_agreement_interval`.
    /// If agreement is not reached in `Session::schema_agreement_timeout`,
    /// `SchemaAgreementError::Timeout` is returned.
    pub async fn await_schema_agreement(&self) -> Result<Uuid, SchemaAgreementError> {
        let request_token = self.enter_request()?;
        self.await_schema_agreement_with_required_node(&request_token, None)
            .await
    }

    /// Decides if an error should result in await_schema_agreement stopping immediately,
    /// or if it's fine to try again (after schema agreement interval).
    /// The errors that should stop immediately are non-transient ones, for which
    /// there is little or no hope that a retry will succeed.
    fn classify_schema_check_error(error: &SchemaAgreementError) -> ControlFlow<()> {
        let classify_attempt_error = |request_attempt_error: &RequestAttemptError| {
            #[deny(clippy::wildcard_enum_match_arm)]
            match request_attempt_error {
                // It may be possible to recover from those errors.
                RequestAttemptError::UnableToAllocStreamId
                | RequestAttemptError::BrokenConnectionError(_)
                | RequestAttemptError::BodyExtensionsParseError(_)
                | RequestAttemptError::CqlResultParseError(_)
                | RequestAttemptError::CqlErrorParseError(_) => ControlFlow::Continue(()),

                // Those errors should not happen, but if they did, something is
                // really wrong. Let's return early.
                RequestAttemptError::SerializationError(_)
                | RequestAttemptError::CqlRequestSerialization(_)
                | RequestAttemptError::UnexpectedResponse(_)
                | RequestAttemptError::RepreparedIdChanged { .. }
                | RequestAttemptError::RepreparedIdMissingInBatch
                | RequestAttemptError::NonfinishedPagingState => ControlFlow::Break(()),

                #[deny(clippy::wildcard_enum_match_arm)]
                RequestAttemptError::DbError(db_error, _) => match db_error {
                    // Those errors should not happen, but if they did, something is
                    // really wrong. Let's return early.
                    DbError::SyntaxError
                    | DbError::Invalid
                    | DbError::AlreadyExists { .. }
                    | DbError::FunctionFailure { .. }
                    | DbError::AuthenticationError
                    | DbError::Unauthorized
                    | DbError::ConfigError
                    | DbError::TruncateError
                    | DbError::ProtocolError => ControlFlow::Break(()),

                    // Those errors likely won't go away on retry
                    DbError::Unavailable { .. }
                    | DbError::ReadFailure { .. }
                    | DbError::WriteFailure { .. }
                    | DbError::ServerError
                    | DbError::Other(_) => ControlFlow::Break(()),

                    DbError::Overloaded
                    | DbError::ReadTimeout { .. }
                    | DbError::WriteTimeout { .. }
                    | DbError::Unprepared { .. }
                    | DbError::RateLimitReached { .. }
                    | DbError::IsBootstrapping
                    | _ => ControlFlow::Continue(()),
                },
            }
        };
        #[deny(clippy::wildcard_enum_match_arm)]
        match error {
            // Unexpected format (type, row count, frame type etc) or deserialization error of response.
            // It should not happen, but if it did it indicates a serious issue.
            SchemaAgreementError::SingleRowError(_)
            | SchemaAgreementError::TracesEventsIntoRowsResultError(_) => ControlFlow::Break(()),

            // Should not be possible - we create this error only after returning here.
            // Let's not panic, but log a warning so that it gets noticed.
            SchemaAgreementError::Timeout(_) => {
                error!("Unexpected schema agreement error type: {}", error);
                ControlFlow::Break(())
            }

            // A forced shutdown closed the pools, and they never open again.
            SchemaAgreementError::ConnectionPoolError(ConnectionPoolError::Closed(_))
            | SchemaAgreementError::PrepareError(PrepareError::ConnectionPoolError(
                ConnectionPoolError::Closed(_),
            )) => ControlFlow::Break(()),

            // Definitely a transient error.
            SchemaAgreementError::ConnectionPoolError(_)
            | SchemaAgreementError::RequiredHostAbsent(_) => ControlFlow::Continue(()),

            // The session does not accept new requests, so retrying is pointless.
            SchemaAgreementError::SessionShutDown(_) => ControlFlow::Break(()),

            SchemaAgreementError::RequestError(request_attempt_error) => {
                classify_attempt_error(request_attempt_error)
            }
            SchemaAgreementError::PrepareError(err) => match err {
                PrepareError::ConnectionPoolError(_) => ControlFlow::Continue(()),
                PrepareError::AllAttemptsFailed { first_attempt } => {
                    classify_attempt_error(first_attempt)
                }
                PrepareError::PreparedStatementIdsMismatch | PrepareError::SessionShutDown(_) => {
                    ControlFlow::Break(())
                }
            },
        }
    }

    /// Awaits schema agreement among all reachable nodes.
    ///
    /// Issues an agreement check each `Session::schema_agreement_interval`.
    /// If agreement is not reached in `Session::schema_agreement_timeout`,
    /// `SchemaAgreementError::Timeout` is returned.
    ///
    /// If `required_node` is Some, only returns Ok if this node successfully
    /// returned its schema version during the agreement process.
    pub(crate) async fn await_schema_agreement_with_required_node(
        &self,
        request_token: &InFlightGuard,
        required_node: Option<Uuid>,
    ) -> Result<Uuid, SchemaAgreementError> {
        // None: no finished attempt recorded
        // Some(Ok(())): Last attempt successful, without agreement
        // Some(Err(_)): Last attempt failed
        let mut last_agreement_failure: Option<Result<(), SchemaAgreementError>> = None;
        // The future passed to timeout returns either Ok(Uuid) if agreement was
        // reached, or Err(SchemaAgreementError) if there was an error that should
        // stop the waiting before timeout.
        let agreement_result = timeout(self.schema_agreement_timeout, async {
            loop {
                let result = self
                    .check_schema_agreement_with_required_node(request_token, required_node)
                    .await;
                debug!("Schema agreement check result: {:?}", result);
                match result {
                    Ok(Some(agreed_version)) => return Ok(agreed_version),
                    Ok(None) => last_agreement_failure = Some(Ok(())),
                    Err(err) => {
                        let decision = Self::classify_schema_check_error(&err);
                        match decision {
                            ControlFlow::Continue(_) => {
                                last_agreement_failure = Some(Err(err));
                            }
                            ControlFlow::Break(_) => return Err(err),
                        }
                    }
                }
                tokio::time::sleep(self.schema_agreement_interval).await;
            }
        })
        .await;
        match agreement_result {
            Err(_timeout) => {
                // Timeout occurred. Either all attempts returned possibly-transient errors,
                // or just did not reach agreement in time.
                let effective_error = match last_agreement_failure {
                    // There were no finished attempts - the only error we can return is Timeout.
                    None => SchemaAgreementError::Timeout(self.schema_agreement_timeout),
                    // If the last finished attempt resulted in an error, this error will be more informative than Timeout.
                    Some(Err(err)) => err,
                    // This is the canonical case for timeout - last attempt finished successfully, but without agreement.
                    Some(Ok(())) => SchemaAgreementError::Timeout(self.schema_agreement_timeout),
                };
                Err(effective_error)
            }
            // Agreement encountered a non-transient error, we must return it.
            Ok(Err(inner_error)) => Err(inner_error),
            // Agreement successful
            Ok(Ok(uuid)) => Ok(uuid),
        }
    }

    /// Checks if all reachable nodes have the same schema version.
    ///
    /// If so, returns that agreed upon version.
    pub async fn check_schema_agreement(&self) -> Result<Option<Uuid>, SchemaAgreementError> {
        let request_token = self.enter_request()?;
        self.check_schema_agreement_with_required_node(&request_token, None)
            .await
    }

    /// Checks if all reachable nodes have the same schema version.
    /// If so, returns that agreed upon version.
    ///
    /// If `required_node` is Some, only returns Ok if this node successfully
    /// returned its schema version.
    async fn check_schema_agreement_with_required_node(
        &self,
        _request_token: &InFlightGuard,
        required_node: Option<Uuid>,
    ) -> Result<Option<Uuid>, SchemaAgreementError> {
        let cluster_state = self.get_cluster_state();
        // The iterator is guaranteed to be nonempty.
        let per_node_connections = cluster_state.iter_working_connections_per_node()?;

        // Therefore, this iterator is guaranteed to be nonempty, too.
        let handles = per_node_connections.map(|(host_id, pool)| async move {
            (host_id, self.read_node_schema_version(pool).await)
        });
        // Hence, this is nonempty, too.
        let versions_results = join_all(handles).await;

        // Verify that required host is present, and returned success.
        if let Some(required_node) = required_node {
            match versions_results
                .iter()
                .find(|(host_id, _)| *host_id == required_node)
            {
                Some((_, Ok(SchemaNodeResult::Success(_version)))) => (),
                // For other connections we can ignore Broken error, but for required
                // host we need an actual schema version.
                Some((_, Ok(SchemaNodeResult::BrokenConnection(e)))) => {
                    return Err(SchemaAgreementError::RequestError(
                        RequestAttemptError::BrokenConnectionError(e.clone()),
                    ));
                }
                Some((_, Err(e))) => return Err(e.clone()),
                None => return Err(SchemaAgreementError::RequiredHostAbsent(required_node)),
            }
        }

        // Now we no longer need all the errors. We can return if there is
        // irrecoverable one, and collect the Ok values otherwise.
        let versions_results: Vec<_> = versions_results
            .into_iter()
            .map(|(_, result)| result)
            .try_collect()?;

        // unwrap is safe because iterator is still not empty.
        let local_version = match versions_results
            .iter()
            .find_or_first(|r| matches!(r, SchemaNodeResult::Success(_)))
            .unwrap()
        {
            SchemaNodeResult::Success(v) => *v,
            SchemaNodeResult::BrokenConnection(err) => {
                // There are only broken connection errors. Nothing better to do
                // than to return an error.
                return Err(SchemaAgreementError::RequestError(
                    RequestAttemptError::BrokenConnectionError(err.clone()),
                ));
            }
        };

        let in_agreement = versions_results
            .into_iter()
            .filter_map(|v_r| match v_r {
                SchemaNodeResult::Success(v) => Some(v),
                SchemaNodeResult::BrokenConnection(_) => None,
            })
            .all(|v| v == local_version);
        Ok(in_agreement.then_some(local_version))
    }

    /// Iterate over connections to the node.
    /// If fetching succeeds on some connection, return first fetched schema version,
    /// as Ok(SchemaNodeResult::Success(...)).
    /// Otherwise it means there are only errors:
    /// - If, and only if, all connections returned ConnectionBrokenError, first such error will be returned,
    ///   as Ok(SchemaNodeResult::BrokenConnection(...)).
    /// - Otherwise there is some other type of error on some connection. First such error will be returned as Err(...).
    ///
    /// `connections_to_node` iterator must be non-empty!
    async fn read_node_schema_version(
        &self,
        connections_to_node: impl Iterator<Item = Arc<Connection>>,
    ) -> Result<SchemaNodeResult, SchemaAgreementError> {
        let mut first_broken_connection_err: Option<BrokenConnectionError> = None;
        let mut first_unignorable_err: Option<SchemaAgreementError> = None;
        for connection in connections_to_node {
            match self.fetch_connection_schema_version(&connection).await {
                Ok(schema_version) => return Ok(SchemaNodeResult::Success(schema_version)),
                Err(SchemaAgreementError::RequestError(
                    RequestAttemptError::BrokenConnectionError(conn_err),
                )) => {
                    if first_broken_connection_err.is_none() {
                        first_broken_connection_err = Some(conn_err);
                    }
                }
                Err(err) => {
                    if first_unignorable_err.is_none() {
                        first_unignorable_err = Some(err);
                    }
                }
            }
        }
        // The iterator was guaranteed to be nonempty, so there must have been at least one error.
        // It means at least one of `first_broken_connection_err` and `first_unrecoverable_err` is Some.
        if let Some(err) = first_unignorable_err {
            return Err(err);
        }

        Ok(SchemaNodeResult::BrokenConnection(
            first_broken_connection_err.unwrap(),
        ))
    }

    /// Fetches the schema version from a single connection.
    async fn fetch_connection_schema_version(
        &self,
        connection: &Connection,
    ) -> Result<Uuid, SchemaAgreementError> {
        let result = connection
            .query_unpaged(self.get_schema_version_statement())
            .await?;

        let (version_id,) = result
            .into_rows_result()
            .map_err(SchemaAgreementError::TracesEventsIntoRowsResultError)?
            .single_row::<(Uuid,)>()
            .map_err(SchemaAgreementError::SingleRowError)?;

        Ok(version_id)
    }

    /// Retrieves the handle to execution profile that is used by this session
    /// by default, i.e. when an executed statement does not define its own handle.
    pub fn get_default_execution_profile_handle(&self) -> &ExecutionProfileHandle {
        &self.default_execution_profile_handle
    }

    /// Retrieves the node location preference that is used by this session
    /// by default, i.e. when the used LBP does not define its own preference.
    pub(crate) fn get_node_location_preference(&self) -> &Arc<NodeLocationPreference> {
        &self.node_location_preference
    }
}

#[derive(Debug)]
enum SchemaNodeResult {
    Success(Uuid),
    BrokenConnection(BrokenConnectionError),
}

/// Additional API for interop-based code.
#[cfg(all(scylla_unstable, feature = "unstable-csharp-rs"))]
impl Session {
    /// Needed to bridge C#'s counterpart of `await_schema_agreement`
    /// which requires a specified host to participate in agreement checking.
    pub async fn await_schema_agreement_with_required_node_external(
        &self,
        required_node: Option<Uuid>,
    ) -> Result<Uuid, SchemaAgreementError> {
        let request_token = self.enter_request()?;
        self.await_schema_agreement_with_required_node(&request_token, required_node)
            .await
    }
}

#[cfg(test)]
#[path = "session_shutdown_tests.rs"]
mod shutdown_tests;
