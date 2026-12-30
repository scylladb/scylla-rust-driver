use std::collections::HashSet;
use std::env;
use std::sync::Arc;

use itertools::Itertools as _;
use scylla::{
    DeserializeValue, SerializeValue,
    client::session::Session,
    cluster::metadata::{CollectionType, ColumnKind, ColumnType, NativeType, UserDefinedType},
    value::Row,
};

use crate::utils::{
    PerformDDL as _, create_new_session_builder, disable_tablets_unless_supported,
    scylla_supports_tablets, setup_tracing, unique_keyspace_name,
};

fn udt_type_a_def(ks: &str) -> Arc<UserDefinedType<'_>> {
    Arc::new(UserDefinedType {
        name: "type_a".into(),
        keyspace: ks.into(),
        field_types: vec![
            (
                "a".into(),
                ColumnType::Collection {
                    frozen: false,
                    typ: CollectionType::Map(
                        Box::new(ColumnType::Collection {
                            frozen: true,
                            typ: CollectionType::List(Box::new(ColumnType::Native(
                                NativeType::Int,
                            ))),
                        }),
                        Box::new(ColumnType::Native(NativeType::Text)),
                    ),
                },
            ),
            (
                "b".into(),
                ColumnType::Collection {
                    frozen: true,
                    typ: CollectionType::Map(
                        Box::new(ColumnType::Collection {
                            frozen: true,
                            typ: CollectionType::List(Box::new(ColumnType::Native(
                                NativeType::Int,
                            ))),
                        }),
                        Box::new(ColumnType::Collection {
                            frozen: true,
                            typ: CollectionType::Set(Box::new(ColumnType::Native(
                                NativeType::Text,
                            ))),
                        }),
                    ),
                },
            ),
        ],
    })
}

fn udt_type_b_def(ks: &str) -> Arc<UserDefinedType<'_>> {
    Arc::new(UserDefinedType {
        name: "type_b".into(),
        keyspace: ks.into(),
        field_types: vec![
            ("a".into(), ColumnType::Native(NativeType::Int)),
            ("b".into(), ColumnType::Native(NativeType::Text)),
        ],
    })
}

fn udt_type_c_def(ks: &str) -> Arc<UserDefinedType<'_>> {
    Arc::new(UserDefinedType {
        name: "type_c".into(),
        keyspace: ks.into(),
        field_types: vec![(
            "a".into(),
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Collection {
                        frozen: true,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Text))),
                    }),
                    Box::new(ColumnType::UserDefinedType {
                        frozen: true,
                        definition: udt_type_b_def(ks),
                    }),
                ),
            },
        )],
    })
}

#[tokio::test]
async fn test_schema_types_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!("CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"))
        .await
        .unwrap();

    session
        .query_unpaged(format!("USE {ks}"), &[])
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TYPE IF NOT EXISTS type_a (
                    a map<frozen<list<int>>, text>,
                    b frozen<map<frozen<list<int>>, frozen<set<text>>>>
                   )",
        )
        .await
        .unwrap();

    session
        .ddl("CREATE TYPE IF NOT EXISTS type_b (a int, b text)")
        .await
        .unwrap();

    session
        .ddl("CREATE TYPE IF NOT EXISTS type_c (a map<frozen<set<text>>, frozen<type_b>>)")
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TABLE IF NOT EXISTS table_a (
                    a frozen<type_a> PRIMARY KEY,
                    b type_b,
                    c frozen<type_c>,
                    d map<text, frozen<list<int>>>,
                    e tuple<int, text>
                  )",
        )
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TABLE IF NOT EXISTS table_b (
                        a text PRIMARY KEY,
                        b frozen<map<int, int>>
                     )",
        )
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let tables = &cluster_state.get_keyspace(&ks).unwrap().tables;

    assert_eq!(
        tables.keys().sorted().collect::<Vec<_>>(),
        vec!["table_a", "table_b"]
    );

    let table_a_columns = &tables["table_a"].columns;

    assert_eq!(
        table_a_columns.keys().sorted().collect::<Vec<_>>(),
        vec!["a", "b", "c", "d", "e"]
    );

    let a = &table_a_columns["a"];

    assert_eq!(
        a.typ,
        ColumnType::UserDefinedType {
            frozen: true,
            definition: udt_type_a_def(&ks),
        }
    );

    let b = &table_a_columns["b"];

    assert_eq!(
        b.typ,
        ColumnType::UserDefinedType {
            frozen: false,
            definition: udt_type_b_def(&ks),
        }
    );

    let c = &table_a_columns["c"];

    assert_eq!(
        c.typ,
        ColumnType::UserDefinedType {
            frozen: true,
            definition: udt_type_c_def(&ks)
        }
    );

    let d = &table_a_columns["d"];

    assert_eq!(
        d.typ,
        ColumnType::Collection {
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::Text)),
                Box::new(ColumnType::Collection {
                    typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
                    frozen: true
                })
            ),
            frozen: false
        }
    );

    let e = &table_a_columns["e"];

    assert_eq!(
        e.typ,
        ColumnType::Tuple(vec![
            ColumnType::Native(NativeType::Int),
            ColumnType::Native(NativeType::Text)
        ],)
    );

    let table_b_columns = &tables["table_b"].columns;

    let a = &table_b_columns["a"];

    assert_eq!(a.typ, ColumnType::Native(NativeType::Text));

    let b = &table_b_columns["b"];

    assert_eq!(
        b.typ,
        ColumnType::Collection {
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::Int),),
                Box::new(ColumnType::Native(NativeType::Int),)
            ),
            frozen: true
        }
    );

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_user_defined_types_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!("CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"))
        .await
        .unwrap();

    session
        .query_unpaged(format!("USE {ks}"), &[])
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TYPE IF NOT EXISTS type_a (
                    a map<frozen<list<int>>, text>,
                    b frozen<map<frozen<list<int>>, frozen<set<text>>>>
                   )",
        )
        .await
        .unwrap();

    session
        .ddl("CREATE TYPE IF NOT EXISTS type_b (a int, b text)")
        .await
        .unwrap();

    session
        .ddl("CREATE TYPE IF NOT EXISTS type_c (a map<frozen<set<text>>, frozen<type_b>>)")
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let user_defined_types = &cluster_state.get_keyspace(&ks).unwrap().user_defined_types;

    assert_eq!(
        user_defined_types.keys().sorted().collect::<Vec<_>>(),
        vec!["type_a", "type_b", "type_c"]
    );

    let type_a = &user_defined_types["type_a"];

    assert_eq!(*type_a, udt_type_a_def(&ks));

    let type_b = &user_defined_types["type_b"];

    assert_eq!(*type_b, udt_type_b_def(&ks));

    let type_c = &user_defined_types["type_c"];

    assert_eq!(*type_c, udt_type_c_def(&ks));

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

// The server quotes these UDT names in type strings.
// Regression test for https://github.com/scylladb/scylla-rust-driver/issues/2213.
#[tokio::test]
async fn test_quoted_udt_names_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!("CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"))
        .await
        .unwrap();
    session.use_keyspace(&ks, false).await.unwrap();

    session
        .ddl(r#"CREATE TYPE "MixedCase" (x int)"#)
        .await
        .unwrap();
    session
        .ddl(r#"CREATE TYPE "a""b,<c>" (y int)"#)
        .await
        .unwrap();
    session
        .ddl(r#"CREATE TYPE wrapper (inner frozen<"a""b,<c>">)"#)
        .await
        .unwrap();
    session
        .ddl(
            r#"CREATE TABLE t (pk int PRIMARY KEY, m frozen<"MixedCase">,
                l list<frozen<"MixedCase">>, w frozen<wrapper>)"#,
        )
        .await
        .unwrap();

    let udt = |name: &str, field: &str, typ| {
        Arc::new(UserDefinedType {
            name: name.to_owned().into(),
            keyspace: ks.clone().into(),
            field_types: vec![(field.to_owned().into(), typ)],
        })
    };
    let frozen_udt = |definition| ColumnType::UserDefinedType {
        frozen: true,
        definition,
    };
    let mixed_case = udt("MixedCase", "x", ColumnType::Native(NativeType::Int));
    let quote_comma = udt("a\"b,<c>", "y", ColumnType::Native(NativeType::Int));
    let wrapper = udt("wrapper", "inner", frozen_udt(quote_comma));

    let assert_metadata = |session: &Session| {
        let cluster_state = session.get_cluster_state();
        let keyspace = cluster_state.get_keyspace(&ks).unwrap();
        assert_eq!(keyspace.user_defined_types["MixedCase"], mixed_case);
        assert_eq!(keyspace.user_defined_types["wrapper"], wrapper);

        let columns = &keyspace.tables["t"].columns;
        assert_eq!(columns["m"].typ, frozen_udt(Arc::clone(&mixed_case)));
        assert_eq!(
            columns["l"].typ,
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::List(Box::new(frozen_udt(Arc::clone(&mixed_case)))),
            }
        );
        assert_eq!(columns["w"].typ, frozen_udt(Arc::clone(&wrapper)));
    };
    // Metadata refreshed after the schema changes.
    assert_metadata(&session);
    // Metadata fetched when a session is created.
    assert_metadata(&create_new_session_builder().build().await.unwrap());

    #[derive(SerializeValue, DeserializeValue, Debug, PartialEq)]
    struct MixedCase {
        x: i32,
    }
    session
        .query_unpaged(
            "INSERT INTO t (pk, m) VALUES (0, ?)",
            (MixedCase { x: 42 },),
        )
        .await
        .unwrap();
    let (m,) = session
        .query_unpaged("SELECT m FROM t WHERE pk = 0", ())
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .single_row::<(MixedCase,)>()
        .unwrap();
    assert_eq!(m, MixedCase { x: 42 });

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_column_kinds_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!("CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"))
        .await
        .unwrap();

    session
        .query_unpaged(format!("USE {ks}"), &[])
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TABLE IF NOT EXISTS t (
                    a int,
                    b int,
                    c int,
                    d int STATIC,
                    e int,
                    f int,
                    PRIMARY KEY ((c, e), b, a)
                  )",
        )
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let columns = &cluster_state.get_keyspace(&ks).unwrap().tables["t"].columns;

    assert_eq!(columns["a"].kind, ColumnKind::Clustering);
    assert_eq!(columns["b"].kind, ColumnKind::Clustering);
    assert_eq!(columns["c"].kind, ColumnKind::PartitionKey);
    assert_eq!(columns["d"].kind, ColumnKind::Static);
    assert_eq!(columns["e"].kind, ColumnKind::PartitionKey);
    assert_eq!(columns["f"].kind, ColumnKind::Regular);

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_primary_key_ordering_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    session
        .ddl(format!("CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"))
        .await
        .unwrap();

    session
        .query_unpaged(format!("USE {ks}"), &[])
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TABLE IF NOT EXISTS t (
                    a int,
                    b int,
                    c int,
                    d int STATIC,
                    e int,
                    f int,
                    g int,
                    h int,
                    i int STATIC,
                    PRIMARY KEY ((c, e), b, a)
                  )",
        )
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let table = &cluster_state.get_keyspace(&ks).unwrap().tables["t"];

    assert_eq!(table.partition_key, vec!["c", "e"]);
    assert_eq!(table.clustering_key, vec!["b", "a"]);

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
#[cfg_attr(cassandra_tests, ignore)]
async fn test_table_partitioner_in_metadata() {
    setup_tracing();

    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    // This test uses CDC, which older ScyllaDB versions do not support on tablet keyspaces.
    let create_ks = format!(
        "CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}{}",
        disable_tablets_unless_supported(&session, "CDC_WITH_TABLETS").await
    );

    session.ddl(create_ks).await.unwrap();

    session
        .query_unpaged(format!("USE {ks}"), &[])
        .await
        .unwrap();

    session
        .ddl(
            "CREATE TABLE t (pk int, ck int, v int, PRIMARY KEY (pk, ck, v))WITH cdc = {'enabled':true}",
        )
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let tables = &cluster_state.get_keyspace(&ks).unwrap().tables;
    let table = &tables["t"];
    let cdc_table = &tables["t_scylla_cdc_log"];

    assert_eq!(table.partitioner, None);
    assert_eq!(
        cdc_table.partitioner.as_ref().unwrap(),
        "com.scylladb.dht.CDCPartitioner"
    );

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
#[cfg_attr(cassandra_tests, ignore)]
async fn test_views_in_schema_info() {
    setup_tracing();

    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    // This test uses materialized views, which older ScyllaDB versions do not support
    // on tablet keyspaces.
    let create_ks = format!(
        "CREATE KEYSPACE IF NOT EXISTS {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}{}",
        disable_tablets_unless_supported(&session, "VIEWS_WITH_TABLETS").await
    );
    session.ddl(create_ks).await.unwrap();
    session.use_keyspace(ks.clone(), false).await.unwrap();

    session
        .ddl("CREATE TABLE t(id int PRIMARY KEY, v int)")
        .await
        .unwrap();

    session.ddl("CREATE MATERIALIZED VIEW mv1 AS SELECT * FROM t WHERE v IS NOT NULL PRIMARY KEY (v, id)").await.unwrap();
    session.ddl("CREATE MATERIALIZED VIEW mv2 AS SELECT id, v FROM t WHERE v IS NOT NULL PRIMARY KEY (v, id)").await.unwrap();

    let keyspace_meta = session
        .get_cluster_state()
        .get_keyspace(&ks)
        .unwrap()
        .clone();

    let tables = keyspace_meta
        .tables
        .keys()
        .map(|s| s.as_str())
        .collect::<std::collections::HashSet<&str>>();

    let views = keyspace_meta
        .views
        .keys()
        .map(|s| s.as_str())
        .collect::<std::collections::HashSet<&str>>();
    let views_base_table = keyspace_meta
        .views
        .values()
        .map(|view_meta| view_meta.base_table_name.as_str())
        .collect::<std::collections::HashSet<&str>>();

    assert_eq!(tables, std::collections::HashSet::from(["t"]));
    assert_eq!(views, std::collections::HashSet::from(["mv1", "mv2"]));
    assert_eq!(views_base_table, std::collections::HashSet::from(["t"]));

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

/// This test case indicates that we support enough CQL types to parse schema keyspace information.
#[tokio::test]
async fn test_fetch_system_keyspace() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();

    let prepared_statement = session
        .prepare("SELECT * FROM system_schema.keyspaces")
        .await
        .unwrap();

    // We materialize all rows as Row, one by one, to assert that we are able of deserializing them.
    session
        .execute_unpaged(&prepared_statement, &[])
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .rows::<Row>()
        .unwrap()
        .for_each(|_| ());
}

#[tokio::test]
async fn test_durable_writes_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks_durable = unique_keyspace_name();
    let ks_non_durable = unique_keyspace_name();

    // Create a keyspace with durable_writes explicitly set to true
    session
        .ddl(format!(
            "CREATE KEYSPACE {ks_durable} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}} AND DURABLE_WRITES = true"
        ))
        .await
        .unwrap();

    // Create a keyspace with durable_writes explicitly set to false
    session
        .ddl(format!(
            "CREATE KEYSPACE {ks_non_durable} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}} AND DURABLE_WRITES = false"
        ))
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();

    let ks_durable_meta = cluster_state.get_keyspace(&ks_durable).unwrap();
    assert!(ks_durable_meta.durable_writes);

    let ks_non_durable_meta = cluster_state.get_keyspace(&ks_non_durable).unwrap();
    assert!(!ks_non_durable_meta.durable_writes);

    session
        .ddl(format!("DROP KEYSPACE {ks_durable}"))
        .await
        .unwrap();
    session
        .ddl(format!("DROP KEYSPACE {ks_non_durable}"))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_session_should_have_cluster_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let state = session.get_cluster_state();

    let expected_addresses: HashSet<String> = [
        env::var("SCYLLA_URI").unwrap_or_else(|_| "172.42.0.2:9042".to_string()),
        env::var("SCYLLA_URI2").unwrap_or_else(|_| "172.42.0.3:9042".to_string()),
        env::var("SCYLLA_URI3").unwrap_or_else(|_| "172.42.0.4:9042".to_string()),
    ]
    .into_iter()
    .collect();

    let got_addresses: HashSet<String> = state
        .get_nodes_info()
        .iter()
        .map(|node| node.address.to_string())
        .collect();

    assert_eq!(
        got_addresses, expected_addresses,
        "Cluster node addresses do not match environment variables"
    );

    assert_eq!(state.cluster_name(), "TestCluster");
}

#[tokio::test]
#[cfg_attr(cassandra_tests, ignore)]
async fn test_tablets_enabled_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();

    // This test only makes sense on ScyllaDB versions that support tablets.
    if !scylla_supports_tablets(&session).await {
        return;
    }

    let ks = unique_keyspace_name();

    // Create a keyspace with tablets explicitly enabled.
    session
        .ddl(format!(
            "CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}} AND TABLETS = {{'enabled': true}}"
        ))
        .await
        .unwrap();

    let cluster_state = session.get_cluster_state();
    let ks_meta = cluster_state.get_keyspace(&ks).unwrap();
    assert!(ks_meta.tablet_based);

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}

#[tokio::test]
async fn test_tablets_disabled_in_metadata() {
    setup_tracing();
    let session = create_new_session_builder().build().await.unwrap();
    let ks = unique_keyspace_name();

    // Create a keyspace with tablets explicitly disabled on ScyllaDB.
    // On Cassandra (and old ScyllaDB versions without tablets support) the
    // keyspace simply has no tablets, so we don't add the TABLETS option.
    let mut create_ks = format!(
        "CREATE KEYSPACE {ks} WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}"
    );
    if scylla_supports_tablets(&session).await {
        create_ks += " AND TABLETS = {'enabled': false}";
    }

    session.ddl(create_ks).await.unwrap();

    let cluster_state = session.get_cluster_state();
    let ks_meta = cluster_state.get_keyspace(&ks).unwrap();
    assert!(!ks_meta.tablet_based);

    session.ddl(format!("DROP KEYSPACE {ks}")).await.unwrap();
}
