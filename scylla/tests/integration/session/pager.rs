use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_util::task::task_tracker::{TaskTracker, TaskTrackerToken};

use futures::{StreamExt as _, TryStreamExt as _};
use scylla::statement::Consistency;
use scylla::{
    client::execution_profile::ExecutionProfile,
    cluster::{ClusterState, NodeRef},
    policies::{
        load_balancing::{FallbackPlan, LoadBalancingPolicy, RoutingInfo},
        retry::{DefaultRetryPolicy, RequestInfo, RetryDecision, RetryPolicy, RetrySession},
    },
    routing::Shard,
    statement::Statement,
    value::Row,
};
use scylla::{
    client::{session::Session, session_builder::SessionBuilder},
    errors::{NextPageError, NextRowError, PagerExecutionError, RequestError},
};
use scylla_cql::frame::response::result::{ColumnSpec, ColumnType, NativeType, TableSpec};
use scylla_proxy::{
    Condition, ProxyError, Reaction as _, RequestFrame, RequestOpcode, RequestReaction,
    RequestRule, ResponseFrame, WorkerError, example_db_errors,
};
use std::assert_matches;
use tracing::info;

use crate::utils::{
    CapturingRetryPolicy, PerformDDL as _, create_new_session_builder, fetch_negotiated_features,
    setup_tracing, test_with_3_node_cluster, unique_keyspace_name,
};

/// Basic pager functionality test
#[tokio::test]
async fn test_pager_basic() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!(
            "CREATE KEYSPACE IF NOT EXISTS {ks} WITH \
             REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"
        ))
        .await
        .unwrap();
    session
        .ddl(format!(
            "CREATE TABLE {ks}.t (pk int, ck int, PRIMARY KEY (pk, ck))"
        ))
        .await
        .unwrap();

    test_pager_single_page(&ks, &session).await;
    test_pager_multi_page(&ks, &session).await;

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

/// Verifies that a single-page result (all rows fit in one page) is returned
/// correctly.
async fn test_pager_single_page(ks: &str, session: &Session) {
    for ck in 0..3 {
        session
            .query_unpaged(format!("INSERT INTO {ks}.t (pk, ck) VALUES (1, ?)"), (ck,))
            .await
            .unwrap();
    }

    let mut prepared = session
        .prepare(format!("SELECT ck FROM {ks}.t WHERE pk = ?"))
        .await
        .unwrap();
    // page_size larger than row count — everything fits in one page.
    prepared.set_page_size(10);

    let mut row_stream = session
        .execute_iter(prepared, (1,))
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();

    let mut cks = Vec::new();
    while let Some(row) = row_stream.next().await {
        let (ck,) = row.unwrap();
        cks.push(ck);
    }

    assert_eq!(
        cks,
        vec![0, 1, 2],
        "Expected all 3 rows in clustering order"
    );
}

/// Verifies that multi-page paging returns all rows exactly once, in the
/// correct order. Each row is fetched on a separate page (page_size=1).
///
/// This is also a regression test for a bug where I did not update the paging
/// state after fetching the first page. The consequence was that the worker re-fetched
/// the first page, causing the first row to appear twice and the total row count to be N+1
/// instead of N.
async fn test_pager_multi_page(ks: &str, session: &Session) {
    let n = 10;
    for ck in 0..n {
        session
            .query_unpaged(format!("INSERT INTO {ks}.t (pk, ck) VALUES (1, ?)"), (ck,))
            .await
            .unwrap();
    }

    let mut prepared = session
        .prepare(format!("SELECT ck FROM {ks}.t WHERE pk = ?"))
        .await
        .unwrap();
    // page_size=1 forces one row per page: 1 fetched eagerly + 9 by the worker.
    prepared.set_page_size(1);

    let mut row_stream = session
        .execute_iter(prepared, (1,))
        .await
        .unwrap()
        .rows_stream::<(i32,)>()
        .unwrap();

    let mut cks = Vec::new();
    while let Some(row) = row_stream.next().await {
        let (ck,) = row.unwrap();
        cks.push(ck);
    }

    let expected: Vec<i32> = (0..n).collect();
    assert_eq!(
        cks, expected,
        "Expected exactly {n} rows in clustering order with no duplicates"
    );
}

/// Reproduces the problem with execute_iter mentioned in #608.
///
/// Verifies that the pager honours [`RetryDecision::IgnoreWriteError`]: when a request
/// fails and the retry policy tells the driver to ignore the error, `query_iter()` and
/// `execute_iter()` must yield an empty, successful result instead of propagating
/// the error.
#[tokio::test]
async fn test_iter_works_when_retry_policy_returns_ignore_write_error() {
    setup_tracing();
    // It's difficult to reproduce the issue with a real downgrading consistency policy,
    // as it would require triggering a WriteTimeout. We just need the policy
    // to return IgnoreWriteError, so we will trigger a different error
    // and use a custom retry policy which returns IgnoreWriteError.
    let retried_flag = Arc::new(AtomicBool::new(false));

    #[derive(Debug)]
    struct MyRetryPolicy(Arc<AtomicBool>);
    impl RetryPolicy for MyRetryPolicy {
        fn new_session(&self) -> Box<dyn RetrySession> {
            Box::new(MyRetrySession(self.0.clone()))
        }
    }

    struct MyRetrySession(Arc<AtomicBool>);
    impl RetrySession for MyRetrySession {
        fn decide_should_retry(&mut self, _: RequestInfo) -> RetryDecision {
            self.0.store(true, Ordering::Relaxed);
            RetryDecision::IgnoreWriteError
        }
        fn reset(&mut self) {}
    }

    let handle = ExecutionProfile::builder()
        .consistency(Consistency::All)
        .retry_policy(Arc::new(MyRetryPolicy(retried_flag.clone())))
        .build()
        .into_handle();

    // The handle is attached to the two statements under test rather than to the
    // session's default profile, so that the DDL below keeps the default retry policy
    // and a failing DDL is reported instead of being silently ignored.
    let session = create_new_session_builder().build().await.unwrap();

    let ks = unique_keyspace_name();
    session
        .ddl(format!(
            "CREATE KEYSPACE {ks} WITH \
             REPLICATION = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
        ))
        .await
        .unwrap();
    session.use_keyspace(&ks, true).await.unwrap();
    session
        .ddl("CREATE TABLE t (pk int PRIMARY KEY, v int)")
        .await
        .unwrap();

    assert!(!retried_flag.load(Ordering::Relaxed));
    // An unparseable statement fails on the server, and the policy tells us
    // to ignore the error.
    let mut unparseable = Statement::new("BLAH BLAH BLAH");
    unparseable.set_execution_profile_handle(Some(handle.clone()));
    let mut stream = session
        .query_iter(unparseable, ())
        .await
        .unwrap()
        .rows_stream::<Row>()
        .unwrap();

    assert!(retried_flag.load(Ordering::Relaxed));
    while stream.try_next().await.unwrap().is_some() {}

    retried_flag.store(false, Ordering::Relaxed);
    // Try the same with execute_iter(). An unparseable statement cannot be prepared,
    // so prepare a valid one and then remove the table it targets - this way it is
    // the execution, not the preparation, that fails.
    let mut p = session
        .prepare("INSERT INTO t (pk, v) VALUES (?, ?)")
        .await
        .unwrap();
    p.set_execution_profile_handle(Some(handle));
    session.ddl("DROP TABLE t").await.unwrap();
    let mut iter = session
        .execute_iter(p, (1, 2))
        .await
        .unwrap()
        .rows_stream::<Row>()
        .unwrap()
        .into_stream();

    assert!(retried_flag.load(Ordering::Relaxed));
    while iter.try_next().await.unwrap().is_some() {}

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_iter_methods_with_modification_statements() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!(
            "CREATE KEYSPACE IF NOT EXISTS {ks} WITH
        REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"
        ))
        .await
        .unwrap();
    session
        .ddl(format!(
            "CREATE TABLE IF NOT EXISTS {ks}.t (a int, b int, c text, primary key (a, b))"
        ))
        .await
        .unwrap();

    let mut query = Statement::from(format!("INSERT INTO {ks}.t (a, b, c) VALUES (1, 2, 'abc')"));
    query.set_tracing(true);
    let mut rows_stream = session
        .query_iter(query, &[])
        .await
        .unwrap()
        .rows_stream::<Row>()
        .unwrap();
    rows_stream.next().await.ok_or(()).unwrap_err(); // assert empty
    assert!(!rows_stream.tracing_ids().is_empty());

    let prepared_statement = session
        .prepare(format!("INSERT INTO {ks}.t (a, b, c) VALUES (?, ?, ?)"))
        .await
        .unwrap();
    let query_pager = session
        .execute_iter(prepared_statement, (2, 3, "cba"))
        .await
        .unwrap();
    query_pager
        .rows_stream::<()>()
        .unwrap()
        .next()
        .await
        .ok_or(())
        .unwrap_err(); // assert empty

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

// Regression test for https://github.com/scylladb/scylla-rust-driver/issues/1448
// PR with fix: https://github.com/scylladb/scylla-rust-driver/pull/1449
#[tokio::test]
async fn test_iter_methods_when_altering_table() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!(
            "CREATE KEYSPACE IF NOT EXISTS {ks} WITH
        REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"
        ))
        .await
        .unwrap();
    session
        .ddl(format!(
            "CREATE TABLE IF NOT EXISTS {ks}.t (a int, b int, d int, primary key (a, b))"
        ))
        .await
        .unwrap();

    let insert_stmt = session
        .prepare(format!("INSERT INTO {ks}.t (a, b, d) VALUES (?, ?, ?)"))
        .await
        .unwrap();
    // First let's insert some data
    for a in 0..10 {
        for b in 0..10 {
            session
                .execute_unpaged(&insert_stmt, (a, b, 1337))
                .await
                .unwrap();
        }
    }

    let mut select_stmt = session
        .prepare(format!("SELECT * FROM {ks}.t",))
        .await
        .unwrap();
    select_stmt.set_page_size(10);
    select_stmt.set_use_cached_result_metadata(false);
    let pager = session.execute_iter(select_stmt, &[]).await.unwrap();
    let mut stream = pager.rows_stream::<(i32, i32, Option<i32>)>().unwrap();

    // Let's fetch a few pages, but not all.
    for _ in 0..50 {
        let _row = stream.next().await.unwrap().unwrap();
    }

    session
        .query_unpaged(format!("ALTER TABLE {ks}.t ADD c text"), &())
        .await
        .unwrap();

    // With the bug (typecheck only being done for first page), the code panics!
    // At some point, requests will return pages with new schema.
    // It contains new column, and the new schema was not type checked.
    // DeserializeRow::deserialize impl will panic because invariants that should
    // be enforced by type check are violated.
    let err = loop {
        match stream.next().await {
            None => panic!("No error. Expected typecheck error."),
            Some(Ok(_row)) => continue,
            Some(Err(e)) => break e,
        }
    };

    assert_matches!(
        err,
        NextRowError::NextPageError(NextPageError::TypeCheckError(_))
    );

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_pager_timeouts() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            /* Prepare phase */
            let ks = unique_keyspace_name();

            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            session
                .ddl(format!(
                "CREATE KEYSPACE IF NOT EXISTS {ks} WITH
                    REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"
            ))
                .await
                .unwrap();

            session
                .ddl(format!(
                    "CREATE TABLE IF NOT EXISTS {ks}.t (a int PRIMARY KEY)"
                ))
                .await
                .unwrap();

            for i in 0..5 {
                session
                    .query_unpaged(format!("INSERT INTO {ks}.t (a) VALUES (?)"), (i,))
                    .await
                    .unwrap();
            }

            let mut prepared = session
                .prepare(format!("SELECT a FROM {ks}.t"))
                .await
                .unwrap();
            // Important to have multiple pages.
            prepared.set_page_size(1);
            // Important for retries to fire.
            prepared.set_is_idempotent(true);

            /* Test phase */

            // Case 1: the first page fetch times out.
            {
                let timeout = Duration::from_millis(10);
                prepared.set_request_timeout(Some(timeout));

                running_proxy.running_nodes.iter_mut().for_each(|node| {
                    node.change_request_rules(Some(vec![RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::delay(timeout + Duration::from_millis(10)),
                    )]));
                });

                let pager_err = session
                    .execute_iter(prepared.clone(), ())
                    .await
                    .unwrap_err();
                let PagerExecutionError::NextPageError(NextPageError::RequestFailure(
                    RequestError::RequestTimeout(got_timeout),
                )) = pager_err
                else {
                    panic!("Expected RequestTimeout error, got: {:?}", pager_err);
                };
                assert_eq!(got_timeout, timeout);
                info!("Case 1 passed.");
            }

            // Case 2: the second page fetch times out.
            {
                let timeout = Duration::from_millis(200);
                prepared.set_request_timeout(Some(timeout));

                // The first page is forged by the proxy, so that the test does not depend
                // on the DB responding within the timeout. The paging state makes the driver
                // request the second page.
                let ks_for_forge = ks.clone();
                let forge_first_page =
                    RequestReaction::forge_response(Arc::new(move |request: RequestFrame| {
                        let col_specs = [ColumnSpec::owned(
                            "a".to_owned(),
                            ColumnType::Native(NativeType::Int),
                            TableSpec::owned(ks_for_forge.clone(), "t".to_owned()),
                        )];
                        ResponseFrame::forged_rows(
                            request.params,
                            &col_specs,
                            [(0_i32,)],
                            Some(b"forged_paging_state"),
                        )
                        .unwrap()
                    }));

                running_proxy.running_nodes.iter_mut().for_each(|node| {
                    node.change_request_rules(Some(vec![
                        // Forge the first page, then delay all subsequent ones.
                        RequestRule(
                            Condition::RequestOpcode(RequestOpcode::Execute)
                                .and(Condition::not(Condition::ConnectionRegisteredAnyEvent))
                                .and(Condition::TrueForLimitedTimes(1)),
                            forge_first_page.clone(),
                        ),
                        RequestRule(
                            Condition::RequestOpcode(RequestOpcode::Execute)
                                .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                            RequestReaction::delay(timeout + Duration::from_millis(100)),
                        ),
                    ]));
                });

                let mut row_stream = session
                    .execute_iter(prepared.clone(), ())
                    .await
                    .unwrap()
                    .rows_stream::<(i32,)>()
                    .unwrap();

                // Observation that is not critical to the test, but good to note:
                // at this point, at most two pages have been fetched:
                // - the first page, fetched eagerly by execute_iter;
                // - possibly the second page, fetched lazily by rows_stream;
                // - no more pages may have been fetched yet, because the second page would be
                //   stuck on channel.send(), waiting for us to consume the first row.

                // First page (1 row) must have been fetched successfully.
                let (_a,) = row_stream.next().await.unwrap().unwrap();

                // The second page fetch must time out.
                let row_err = row_stream.next().await.unwrap().unwrap_err();
                let NextRowError::NextPageError(NextPageError::RequestFailure(
                    RequestError::RequestTimeout(got_timeout),
                )) = row_err
                else {
                    panic!("Expected RequestTimeout error, got: {:?}", row_err);
                };
                assert_eq!(got_timeout, timeout);
                info!("Case 2 passed.");
            }

            // Case 3: retries' cumulative duration exceed the timeout.
            {
                // Here, each retry will be delayed by 20ms.
                // With a 50ms timeout, this means that after 3 retries (60ms total delay),
                // the timeout will be exceeded.
                let per_retry_delay = Duration::from_millis(20);
                let timeout = Duration::from_millis(50);

                // Set timeout through the execution profile.
                {
                    let profile = ExecutionProfile::builder()
                        .request_timeout(Some(timeout))
                        .build();
                    let handle = profile.into_handle();
                    prepared.set_execution_profile_handle(Some(handle));
                    prepared.set_request_timeout(None);
                }

                running_proxy.running_nodes.iter_mut().for_each(|node| {
                    node.change_request_rules(Some(vec![RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::forge_with_error_lazy_delay(
                            Box::new(example_db_errors::overloaded),
                            Some(per_retry_delay),
                        ),
                    )]));
                });

                let pager_err = session.execute_iter(prepared, ()).await.unwrap_err();
                let PagerExecutionError::NextPageError(NextPageError::RequestFailure(
                    RequestError::RequestTimeout(got_timeout),
                )) = pager_err
                else {
                    panic!("Expected RequestTimeout error, got: {:?}", pager_err);
                };
                assert_eq!(got_timeout, timeout);
                info!("Case 3 passed.");
            }

            /* Teardown */
            running_proxy.turn_off_rules();
            session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();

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

/// Regression test for the bug where `PagerWorker` passed the original
/// `query_consistency` instead of `current_consistency` to `RequestInfo`
/// in the retry loop.
///
/// Two cases are tested here. In each case a custom retry policy:
/// 1. On the first failure: returns `RetrySameTarget(Some(Consistency::Two))`
///    (simulating a downgrade from `All`).
/// 2. On the second failure: sends the observed `RequestInfo::consistency`
///    to a channel and returns `DontRetry`.
///
/// Before the fix, `current_consistency` was not passed to `RequestInfo`;
/// the original `query_consistency` (`All`) was used instead. After the
/// fix the downgraded value (`Two`) is correctly forwarded.
#[tokio::test]
async fn test_pager_retry_receives_current_consistency() {
    setup_tracing();

    let execute_not_control = Condition::RequestOpcode(RequestOpcode::Execute)
        .and(Condition::not(Condition::ConnectionRegisteredAnyEvent));

    // Case 1: first page fetch.
    // All Execute requests are forged to fail immediately.
    let (tx1, mut rx1) = mpsc::unbounded_channel::<Consistency>();
    let profile1 = ExecutionProfile::builder()
        .consistency(Consistency::All)
        .retry_policy(Arc::new(CapturingRetryPolicy(tx1)))
        .build();

    // Case 2: second and further page fetches.
    // The first Execute is passed through (first page succeeds), all subsequent
    // ones are forged to fail.
    let (tx2, mut rx2) = mpsc::unbounded_channel::<Consistency>();
    let profile2 = ExecutionProfile::builder()
        .consistency(Consistency::All)
        .retry_policy(Arc::new(CapturingRetryPolicy(tx2)))
        .build();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            let mut prepared = session
                .prepare("SELECT peer FROM system.peers")
                .await
                .unwrap();
            prepared.set_is_idempotent(true);

            // --- Case 1: first page ---
            // Forge errors on all Execute requests.
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![RequestRule(
                    execute_not_control.clone(),
                    RequestReaction::forge().server_error(),
                )]));
            });
            prepared.set_execution_profile_handle(Some(profile1.into_handle()));
            let _ = session.execute_iter(prepared.clone(), ()).await;

            // --- Case 2: second page ---
            // system.peers has 2 rows in a 3-node cluster. With page_size=1,
            // the first page always returns HasMorePages on both ScyllaDB and
            // Cassandra (1 row returned, 1 still remaining), so the worker
            // is always spawned and the second Execute is reliably issued.
            //
            // Curiously, ScyllaDB returns HasMorePages on the second page as well
            // (1 row returned, 0 remaining, but HasMorePages=true since the server
            // hasn't yet tried to consume non-existing rows), while Cassandra returns
            // HasMorePages=false (the check `remaining_rows == 0` seems to happen eagerly).
            //
            // Pass the first Execute through (first page succeeds), then forge
            // errors on all subsequent Execute requests.
            prepared.set_page_size(1);
            prepared.set_execution_profile_handle(Some(profile2.into_handle()));
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    // 1st Execute per node: pass through.
                    RequestRule(
                        execute_not_control
                            .clone()
                            .and(Condition::TrueForLimitedTimes(1)),
                        RequestReaction::noop(),
                    ),
                    // All subsequent Executes: forge error.
                    RequestRule(
                        execute_not_control.clone(),
                        RequestReaction::forge().server_error(),
                    ),
                ]));
            });
            let pager = session.execute_iter(prepared, ()).await.unwrap();
            // Drive the stream until it errors (triggering worker spawn).
            let mut stream = pager.rows_stream::<Row>().unwrap();
            while stream.next().await.transpose().is_ok_and(|r| r.is_some()) {}

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }

    // Both retry sessions must have observed Consistency::Two (the downgraded
    // CL), not Consistency::All (the original query CL).
    for (label, rx) in [("first page", &mut rx1), ("second page", &mut rx2)] {
        let observed = rx.recv().await.unwrap_or_else(|| {
            panic!("[{label}] retry policy did not send an observed consistency")
        });
        assert_eq!(
            observed,
            Consistency::Two,
            "[{label}] pager must pass the downgraded consistency (Two) to \
             RequestInfo, not the original query consistency (All)"
        );
    }
}

/// Regression test: consistency must be reset to the original query value at
/// the start of each new page, even if a retry during a previous page
/// downgraded it.
///
/// The bug: `current_consistency` not reset before starting the first query attempt
/// for each page, so a downgrade performed during page N's retry
/// sequence persisted into page N+1's first attempt.
///
/// This test observes the consistency of each Execute frame **on the wire**
/// using proxy feedback channels, rather than inspecting what the retry policy
/// receives. This keeps the two concerns separate:
/// - `test_pager_retry_receives_current_consistency` verifies that the pager
///   correctly reports `current_consistency` (not `query_consistency`) to the
///   retry policy within a single page's retry loop.
/// - This test verifies that `current_consistency` is reset to `query_consistency`
///   at the start of each new page.
///
/// Execute sequence (all on the same node via coordinator stability):
///
/// | Execute # | Rule      | Consistency | Event                                       |
/// |-----------|-----------|-------------|---------------------------------------------|
/// | 1         | noop      | All         | Page 1 → success                            |
/// | 2         | forge+cap | All         | Page 2, att.1 → error → downgrade All → One |
/// | 3         | noop+cap  | One         | Page 2, att.2 → success                     |
/// | 4         | forge+cap | All         | Page 3, att.1 → error → stop                |
///
/// The key assertion: Execute #4 uses `All`, not `One` — proving the reset.
#[tokio::test]
async fn test_pager_consistency_reset_between_pages() {
    setup_tracing();

    // The retry policy only needs to downgrade on the first failure (page 2,
    // attempt 1) and give up on the second (page 3, attempt 1).
    #[derive(Debug)]
    struct DowngradeOnceThenStopPolicy;

    impl RetryPolicy for DowngradeOnceThenStopPolicy {
        fn new_session(&self) -> Box<dyn RetrySession> {
            Box::new(DowngradeOnceThenStopSession { retried: false })
        }
    }

    struct DowngradeOnceThenStopSession {
        retried: bool,
    }

    impl RetrySession for DowngradeOnceThenStopSession {
        fn decide_should_retry(&mut self, _: RequestInfo) -> RetryDecision {
            if !self.retried {
                self.retried = true;
                RetryDecision::RetrySameTarget(Some(Consistency::One))
            } else {
                RetryDecision::DontRetry
            }
        }

        fn reset(&mut self) {
            self.retried = false;
        }
    }

    let profile = ExecutionProfile::builder()
        .consistency(Consistency::All)
        .retry_policy(Arc::new(DowngradeOnceThenStopPolicy))
        .build();

    let features = fetch_negotiated_features(None).await;

    let execute_not_control = Condition::RequestOpcode(RequestOpcode::Execute)
        .and(Condition::not(Condition::ConnectionRegisteredAnyEvent));

    // Feedback channels: the proxy sends each matched frame here so we can
    // inspect its wire consistency after the test completes.
    let (forged_tx, mut forged_rx) = mpsc::unbounded_channel();
    let (passed_tx, mut passed_rx) = mpsc::unbounded_channel();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .default_execution_profile_handle(profile.into_handle())
                .build()
                .await
                .unwrap();

            // system_schema.tables has many built-in tables on both ScyllaDB
            // and Cassandra, giving us at least 5 pages regardless of
            // cluster size or backend.
            let mut prepared = session
                .prepare("SELECT keyspace_name FROM system_schema.tables LIMIT 5")
                .await
                .unwrap();
            prepared.set_page_size(1);
            prepared.set_is_idempotent(true);

            // Rule 1: pass page 1 through silently (no feedback needed).
            // Rule 2: forge server_error for every CL=All attempt; capture frame.
            // Rule 3: pass everything else (CL=One retries) through; capture frame.
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    RequestRule(
                        execute_not_control
                            .clone()
                            .and(Condition::TrueForLimitedTimes(1)),
                        RequestReaction::noop(),
                    ),
                    RequestRule(
                        execute_not_control
                            .clone()
                            .and(Condition::RequestConsistency(Consistency::All, features)),
                        RequestReaction::forge()
                            .server_error()
                            .with_feedback_when_performed(forged_tx.clone()),
                    ),
                    RequestRule(
                        execute_not_control.clone(),
                        RequestReaction::noop().with_feedback_when_performed(passed_tx.clone()),
                    ),
                ]));
            });

            let pager = session.execute_iter(prepared, ()).await.unwrap();
            let mut stream = pager.rows_stream::<Row>().unwrap();
            while stream.next().await.transpose().is_ok_and(|r| r.is_some()) {}

            running_proxy
        },
    )
    .await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }

    // Helper: extract the wire consistency from a captured frame.
    let cl = |frame: scylla_proxy::RequestFrame| {
        frame
            .deserialize(&features)
            .unwrap()
            .get_consistency()
            .unwrap()
    };

    // Execute 2 (page 2, attempt 1): must have been sent at All.
    let (page2_att1, _) = forged_rx.recv().await.expect("page 2 att.1 frame missing");
    assert_eq!(
        cl(page2_att1),
        Consistency::All,
        "page 2 att.1 must use All"
    );

    // Execute 3 (page 2, attempt 2): downgraded to One by the retry policy.
    let (page2_att2, _) = passed_rx.recv().await.expect("page 2 att.2 frame missing");
    assert_eq!(
        cl(page2_att2),
        Consistency::One,
        "page 2 att.2 must use One"
    );

    // Execute 4 (page 3, attempt 1): must be reset to All, not leaked One.
    let (page3_att1, _) = forged_rx.recv().await.expect("page 3 att.1 frame missing");
    assert_eq!(
        cl(page3_att1),
        Consistency::All,
        "page 3 att.1 must use All (reset to query_consistency), not One \
         (leaked from page 2 downgrade)"
    );
}

/// Regression test: `execute_iter` and `query_iter` must not return a spurious
/// `PartitionKeyError` for token-unaware queries.
///
/// The bug was in `new_for_prepared_statement`: it called
/// `extract_partition_key_and_calculate_token` unconditionally, whereas
/// previously (before the "fetch first page without spawning" refactor) that
/// call was only reached inside the spawned worker task, which was guarded by
/// `is_token_aware()`. For non-token-aware statements the call returns
/// `Ok(None)` today, so there is no actual failure — but this test locks in
/// the correct behaviour and will catch any future regression.
///
/// Three cases are exercised:
///
/// 1. Unprepared `Statement` + `query_iter` (token is always `None` here;
///    baseline sanity check).
/// 2. Token-unaware `PreparedStatement` with **no bind markers**
///    (`SELECT peer FROM system.peers` — the PK column `peer` never appears
///    as `?`, so the server returns `pk_indexes = []`).
/// 3. Token-unaware `PreparedStatement` with **bind markers on non-PK
///    columns** (`system_schema.columns WHERE keyspace_name = 'system' AND
///    position >= ?` — the PK `keyspace_name` is a hardcoded literal, so
///    again `pk_indexes = []`).
///
/// All three cases must succeed end-to-end and return at least one row, using
/// `page_size = 1` to force the multi-page `work()` code path.
#[tokio::test]
async fn test_token_unaware_pager() {
    setup_tracing();

    let session = create_new_session_builder().build().await.unwrap();

    // Drain a pager and assert it yields at least one row without error.
    async fn assert_pager_succeeds(
        mut stream: impl futures::Stream<Item = Result<Row, impl std::error::Error>> + Unpin,
        label: &str,
    ) {
        let mut count = 0_usize;
        while let Some(row) = stream.next().await {
            row.unwrap_or_else(|e| panic!("[{label}] unexpected stream error: {e:?}"));
            count += 1;
        }
        assert!(count >= 1, "[{label}] expected at least one row, got none");
    }

    // Case 1: unprepared Statement + query_iter.
    // new_for_query always sets token = None; no partition-key extraction is attempted.
    {
        let label = "case 1: unprepared Statement";
        let mut stmt = Statement::from("SELECT peer FROM system.peers");
        stmt.set_page_size(1);
        let stream = session
            .query_iter(stmt, ())
            .await
            .unwrap_or_else(|e| panic!("[{label}] query_iter failed: {e}"))
            .rows_stream::<Row>()
            .unwrap();
        assert_pager_succeeds(stream, label).await;
    }

    // Case 2: token-unaware PreparedStatement, no bind markers.
    // `SELECT peer FROM system.peers` has no `?` at all, so the server returns
    // pk_indexes = [] and is_token_aware() is false.
    {
        let label = "case 2: prepared, no bind markers";
        let mut prepared = session
            .prepare("SELECT peer FROM system.peers")
            .await
            .unwrap();
        assert!(
            !prepared.is_token_aware(),
            "[{label}] expected non-token-aware statement"
        );
        prepared.set_page_size(1);
        let stream = session
            .execute_iter(prepared, ())
            .await
            .unwrap_or_else(|e| panic!("[{label}] execute_iter failed: {e}"))
            .rows_stream::<Row>()
            .unwrap();
        assert_pager_succeeds(stream, label).await;
    }

    // Case 3: token-unaware PreparedStatement, bind markers on non-PK columns.
    // `keyspace_name = 'system'` is the partition key as a hardcoded literal,
    // so it does not appear in pk_indexes. `position >= ?` is a bind marker on
    // a regular (non-PK) column. The server therefore returns pk_indexes = []
    // and is_token_aware() is false, even though the statement has bind values.
    // The query returns many rows (all columns of all system tables), ensuring
    // the multi-page `work()` code path is exercised.
    {
        let label = "case 3: prepared, non-PK bind markers";
        let mut prepared = session
            .prepare(
                "SELECT column_name FROM system_schema.columns \
                 WHERE keyspace_name = 'system' AND position >= ? \
                 ALLOW FILTERING",
            )
            .await
            .unwrap();
        assert!(
            !prepared.is_token_aware(),
            "[{label}] expected non-token-aware statement"
        );
        prepared.set_page_size(1);
        let stream = session
            .execute_iter(prepared, (0_i32,))
            .await
            .unwrap_or_else(|e| panic!("[{label}] execute_iter failed: {e}"))
            .rows_stream::<Row>()
            .unwrap();
        assert_pager_succeeds(stream, label).await;
    }
}

// ---------- Shared infrastructure for pager plan tests ----------

/// Retry policy that always retries on the next target in the query plan.
#[derive(Debug)]
struct AlwaysRetryNextTargetPolicy;

impl RetryPolicy for AlwaysRetryNextTargetPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(AlwaysRetryNextTargetSession)
    }
}

struct AlwaysRetryNextTargetSession;

impl RetrySession for AlwaysRetryNextTargetSession {
    fn decide_should_retry(&mut self, _: RequestInfo) -> RetryDecision {
        RetryDecision::RetryNextTarget(None)
    }
    fn reset(&mut self) {}
}

/// Load balancing policy that always returns nodes in get_nodes_info() order.
#[derive(Debug)]
struct FixedOrderLBP;

impl LoadBalancingPolicy for FixedOrderLBP {
    fn pick<'a>(
        &'a self,
        _query: &'a RoutingInfo,
        cluster: &'a ClusterState,
    ) -> Option<(NodeRef<'a>, Option<Shard>)> {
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
        "FixedOrderLBP".to_owned()
    }
}

/// Load balancing policy that rotates which node is picked first on each call.
/// This is used to prove that coordinator stability overrides LBP preference.
#[derive(Debug)]
struct RotatingLBP {
    counter: AtomicUsize,
}

impl LoadBalancingPolicy for RotatingLBP {
    fn pick<'a>(
        &'a self,
        _query: &'a RoutingInfo,
        cluster: &'a ClusterState,
    ) -> Option<(NodeRef<'a>, Option<Shard>)> {
        let nodes = cluster.get_nodes_info();
        let idx = self.counter.fetch_add(1, Ordering::Relaxed) % nodes.len();
        Some((&nodes[idx], Some(0)))
    }

    fn fallback<'a>(
        &'a self,
        _query: &'a RoutingInfo,
        cluster: &'a ClusterState,
    ) -> FallbackPlan<'a> {
        Box::new(cluster.get_nodes_info().iter().map(|node| (node, Some(0))))
    }

    fn name(&self) -> String {
        "RotatingLBP".to_owned()
    }
}

// ---------- Tests ----------

/// Tests that per-page query plan creation prevents plan exhaustion across pages.
///
/// Each node allows the 1st request, errors on the 2nd, then recovers (3rd+ succeed).
/// With the old single-plan approach, after each node errors once, the plan is exhausted
/// and the query fails. With per-page plans, recovered nodes are retried on subsequent pages.
#[tokio::test]
async fn test_pager_per_page_plan_prevents_exhaustion() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            // Set up proxy rules: per node, 1st request ok, 2nd request error, 3rd+ ok.
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    // 1st Execute request: pass through.
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent))
                            .and(Condition::TrueForLimitedTimes(1)),
                        RequestReaction::noop(),
                    ),
                    // 2nd Execute request: return Overloaded error.
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent))
                            .and(Condition::TrueForLimitedTimes(1)),
                        RequestReaction::forge_with_error(example_db_errors::overloaded()),
                    ),
                    // 3rd+ Execute requests: pass through (node recovered).
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::noop(),
                    ),
                ]));
            });

            let profile = ExecutionProfile::builder()
                .load_balancing_policy(Arc::new(FixedOrderLBP))
                .retry_policy(Arc::new(AlwaysRetryNextTargetPolicy))
                .build()
                .into_handle();

            // system_schema.tables has many built-in tables on both ScyllaDB
            // and Cassandra, giving us at least 5 pages regardless of
            // cluster size or backend.
            let mut prepared = session
                .prepare("SELECT keyspace_name FROM system_schema.tables LIMIT 5")
                .await
                .unwrap();
            prepared.set_page_size(1);
            prepared.set_is_idempotent(true);
            prepared.set_execution_profile_handle(Some(profile));

            // With the old single-plan approach, this would fail at page 4
            // because the plan [A, B, C] gets exhausted after each node errors once.
            // With per-page plans, recovered nodes are retried successfully.
            let row_stream = session
                .execute_iter(prepared, ())
                .await
                .unwrap()
                .rows_stream::<(String,)>()
                .unwrap();

            let count = row_stream.map(|row| row.unwrap()).count().await;
            assert_eq!(count, 5, "All 5 rows must be consumed successfully");
            info!("test_pager_per_page_plan_prevents_exhaustion passed.");

            running_proxy.turn_off_rules();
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

/// Tests coordinator stability: once a node successfully serves a page, it is
/// tried first for subsequent pages, regardless of what the LBP would prefer.
///
/// Uses a rotating LBP that picks a different node each time. Without coordinator
/// stability, each page would go to a different node. With coordinator stability,
/// all pages after the first go to the same node that served the first page.
#[tokio::test]
async fn test_pager_coordinator_stability() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            // All nodes always succeed (no proxy rules needed beyond noop).
            // Proxy rules are off by default (pass through), which is what we want.
            running_proxy.turn_off_rules();

            let profile = ExecutionProfile::builder()
                .load_balancing_policy(Arc::new(RotatingLBP {
                    counter: AtomicUsize::new(0),
                }))
                .build()
                .into_handle();

            let mut prepared = session
                .prepare("SELECT keyspace_name FROM system_schema.tables LIMIT 5")
                .await
                .unwrap();
            prepared.set_page_size(1);
            prepared.set_is_idempotent(true);
            prepared.set_execution_profile_handle(Some(profile));

            let mut row_stream = session
                .execute_iter(prepared, ())
                .await
                .unwrap()
                .rows_stream::<(String,)>()
                .unwrap();

            // Consume all rows.
            while let Some(row) = row_stream.next().await {
                row.unwrap();
            }

            // Verify coordinator stability: all pages must have been served by
            // the same node, despite the rotating LBP preferring different nodes.
            let coordinators: Vec<_> = row_stream
                .request_coordinators()
                .map(|c| c.node().host_id)
                .collect();
            assert!(
                coordinators.len() >= 2,
                "Expected at least 2 pages, got {}",
                coordinators.len()
            );
            let first = coordinators[0];
            assert!(
                coordinators.iter().all(|&id| id == first),
                "Coordinator stability violated: expected all pages to be served by \
                 the same node {:?}, but got {:?}",
                first,
                coordinators
            );
            info!("test_pager_coordinator_stability passed.");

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

/// Tests that coordinator stability correctly switches to a new node when the
/// current coordinator starts erroring, and then remains stable on the new one.
///
/// Each node allows exactly 3 successful requests, then errors forever.
/// Expected coordinator pattern (with page_size=1, 7 rows = 7 pages):
///
/// - Page 1: node A, req 1 → ok (A: 1/3 used)
/// - Page 2: node A (coordinator stability), req 2 → ok (A: 2/3 used)
/// - Page 3: node A (coordinator stability), req 3 → ok (A: 3/3 used)
/// - Page 4: node A (coordinator stability), req 4 → error (A exhausted)
///   → RetryNextTarget → node B, req 1 → ok (B: 1/3 used)
/// - Page 5: node B (coordinator stability), req 2 → ok (B: 2/3 used)
/// - Page 6: node B (coordinator stability), req 3 → ok (B: 3/3 used)
/// - Page 7: node B (coordinator stability), req 4 → error (B exhausted)
///   → RetryNextTarget → node C, req 1 → ok (C: 1/3 used)
///
/// Coordinator pattern: [A, A, A, B, B, B, C] — stable within each tenure,
/// switches are one-directional.
#[tokio::test]
async fn test_pager_coordinator_switches_on_error() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            const N_ROWS: usize = 7;

            // Each node allows 3 Execute requests, then errors forever.
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent))
                            .and(Condition::TrueForLimitedTimes(3)),
                        RequestReaction::noop(),
                    ),
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::forge_with_error(example_db_errors::overloaded()),
                    ),
                ]));
            });

            let profile = ExecutionProfile::builder()
                .load_balancing_policy(Arc::new(FixedOrderLBP))
                .retry_policy(Arc::new(AlwaysRetryNextTargetPolicy))
                .build()
                .into_handle();

            // system_schema.tables has many built-in tables on both ScyllaDB
            // and Cassandra, giving us at least 7 pages regardless of
            // cluster size or backend.
            let mut prepared = session
                .prepare("SELECT keyspace_name FROM system_schema.tables LIMIT 7")
                .await
                .unwrap();
            prepared.set_page_size(1);
            prepared.set_is_idempotent(true);
            prepared.set_execution_profile_handle(Some(profile));

            let mut row_stream = session
                .execute_iter(prepared, ())
                .await
                .unwrap()
                .rows_stream::<(String,)>()
                .unwrap();

            let mut count = 0;
            while let Some(row) = row_stream.next().await {
                row.unwrap();
                count += 1;
            }
            assert_eq!(
                count, N_ROWS,
                "All {} rows must be consumed successfully",
                N_ROWS
            );

            // Verify the coordinator pattern: stable within each "tenure",
            // switches are one-directional (exhausted nodes never recover).
            let coordinators: Vec<_> = row_stream
                .request_coordinators()
                .map(|c| c.node().host_id)
                .collect();

            // At least 2 distinct coordinators (proving a switch happened).
            let distinct: std::collections::HashSet<_> = coordinators.iter().collect();
            assert!(
                distinct.len() >= 2,
                "Expected at least 2 distinct coordinators (switch must happen), \
                 but got {:?}",
                coordinators
            );

            // Verify one-directional switches: once we leave a coordinator, we
            // never go back (since exhausted nodes don't recover in this test).
            let mut seen_coordinators = Vec::new();
            for &coord in &coordinators {
                if seen_coordinators.last() != Some(&coord) {
                    assert!(
                        !seen_coordinators.contains(&coord),
                        "Coordinator {:?} re-appeared after being abandoned. \
                         Pattern: {:?}",
                        coord,
                        coordinators
                    );
                    seen_coordinators.push(coord);
                }
            }

            info!(
                "test_pager_coordinator_switches_on_error passed. \
                 Coordinator pattern: {:?}",
                coordinators
            );

            running_proxy.turn_off_rules();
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

/// Retry policy that delegates to the default one. Used to detect when
/// every holder of the policy and of its sessions is gone: both hold a
/// [`TaskTrackerToken`], which the tracker counts until it is dropped.
#[derive(Debug)]
struct TrackedRetryPolicy(TaskTrackerToken);

impl RetryPolicy for TrackedRetryPolicy {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(TrackedRetrySession {
            inner: DefaultRetryPolicy::new().new_session(),
            _token: self.0.clone(),
        })
    }
}

struct TrackedRetrySession {
    inner: Box<dyn RetrySession>,
    _token: TaskTrackerToken,
}

impl RetrySession for TrackedRetrySession {
    fn decide_should_retry(&mut self, request_info: RequestInfo) -> RetryDecision {
        self.inner.decide_should_retry(request_info)
    }

    fn reset(&mut self) {
        self.inner.reset()
    }
}

/// Dropping a pager while the background worker waits for a page response
/// must stop the worker, so it does not keep the request resources alive.
///
/// The worker owns clones of the statement's `Arc`s (e.g. the retry policy),
/// so the test waits until the policy and its sessions are dropped.
/// There is no request timeout, so the withheld response never times out.
#[tokio::test]
async fn test_pager_drop_cancels_in_flight_page_fetch() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let session: Session = SessionBuilder::new()
                .known_node(proxy_uris[0].as_str())
                .address_translator(Arc::new(translation_map))
                .build()
                .await
                .unwrap();

            let (withheld_tx, mut withheld_rx) = mpsc::unbounded_channel();
            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    // Pass the first page request, and withhold the response
                    // to all later ones.
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent))
                            .and(Condition::TrueForLimitedTimes(1)),
                        RequestReaction::noop(),
                    ),
                    RequestRule(
                        Condition::RequestOpcode(RequestOpcode::Execute)
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::drop_frame()
                            .with_feedback_when_performed(withheld_tx.clone()),
                    ),
                ]));
            });

            let tracker = TaskTracker::new();
            let policy = Arc::new(TrackedRetryPolicy(tracker.token()));
            let profile = ExecutionProfile::builder()
                .request_timeout(None)
                .retry_policy(policy)
                .build()
                .into_handle();

            let mut prepared = session
                .prepare("SELECT keyspace_name FROM system_schema.tables LIMIT 5")
                .await
                .unwrap();
            prepared.set_page_size(1);
            prepared.set_execution_profile_handle(Some(profile));

            // `prepared` and the profile are moved into the call, so only
            // the worker can keep the policy alive after the pager is dropped.
            let pager = session.execute_iter(prepared, ()).await.unwrap();

            // The worker requested the second page; its response is withheld.
            withheld_rx.recv().await.unwrap();
            drop(pager);

            // Currently the worker is not cancelled and holds the policy forever.
            tracker.close();
            let released = tokio::time::timeout(Duration::from_millis(500), tracker.wait()).await;
            assert!(
                released.is_err(),
                "worker released the policy; the pager drop bug seems fixed"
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
