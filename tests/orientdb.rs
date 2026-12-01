//! Tests against a real OrientDB (the official image, 3.2.58).
//!
//! They need `SPELAION_TEST_ORIENTDB=host:port` (the HTTP API) and, for TLS,
//! `SPELAION_TEST_ORIENTDB_TLS=host:port` (HTTPS with a certificate for `orientdb.spelaion.test`
//! signed by `testing/keys/ca.crt`). Database `spelaion`, user `admin`, password `spelaion`.
//! Locally: `ci/services.sh` and
//! `SPELAION_TEST_ORIENTDB=127.0.0.1:12480 SPELAION_TEST_ORIENTDB_TLS=127.0.0.1:12443 cargo test`.
//! Without the variables they are skipped with a notice, which does not count as tested.

use std::path::PathBuf;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, Secret, TlsMode,
};
use spelaion_driver_orientdb::OrientdbDriver;

fn addr(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("port")))
}

fn params(host: String, port: u16) -> ConnectParams {
    ConnectParams {
        host,
        port,
        user: "admin".into(),
        password: Some(Secret::new("spelaion")),
        database: "spelaion".into(),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

async fn connect() -> Option<Box<dyn Connection>> {
    let (host, port) = addr("SPELAION_TEST_ORIENTDB")?;
    Some(
        OrientdbDriver
            .connect(&params(host, port))
            .await
            .expect("connects"),
    )
}

async fn run(conn: &dyn Connection, statement: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(statement, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// Runs statements whose results are not looked at.
async fn setup(conn: &dyn Connection, statements: &[&str]) {
    for statement in statements {
        run(conn, statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// The result's columns (name, logical type, native type) and its batches.
async fn result(
    conn: &dyn Connection,
    statement: &str,
) -> (
    Vec<(String, LogicalType, String)>,
    Vec<arrow::array::RecordBatch>,
) {
    let events = run(conn, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let mut header = Vec::new();
    let mut batches = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                header = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical, c.native_type.clone()))
                    .collect();
            }
            ExecEvent::Batch(batch) => batches.push(batch),
            _ => {}
        }
    }
    (header, batches)
}

fn text(batch: &arrow::array::RecordBatch, column: usize, row: usize) -> String {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a text column")
        .value(row)
        .to_string()
}

fn position(header: &[(String, LogicalType, String)], name: &str) -> usize {
    header
        .iter()
        .position(|(n, _, _)| n == name)
        .unwrap_or_else(|| panic!("no column {name} in {header:?}"))
}

#[tokio::test]
async fn value_zoo() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "DROP CLASS Zoo IF EXISTS UNSAFE",
            "CREATE CLASS Zoo",
            "CREATE PROPERTY Zoo.d DECIMAL",
            "CREATE PROPERTY Zoo.l LONG",
            "CREATE PROPERTY Zoo.f DOUBLE",
            "CREATE PROPERTY Zoo.t DATETIME",
            "CREATE PROPERTY Zoo.a DATE",
            "INSERT INTO Zoo SET s = 'Ada', i = 36, l = 9007199254740993, f = 1.5, \
             d = '12345678901234567890.123456789'.asDecimal(), b = true, \
             t = date('2026-12-01 10:20:30', 'yyyy-MM-dd HH:mm:ss'), \
             a = date('1815-12-10', 'yyyy-MM-dd'), list = ['x', 'y'], map = {'k': 1}, \
             link = (SELECT FROM OUser WHERE name = 'admin')",
        ],
    )
    .await;
    let (header, batches) = result(conn, "SELECT FROM Zoo").await;
    let kinds: Vec<(&str, LogicalType, &str)> = header
        .iter()
        .map(|(n, l, t)| (n.as_str(), *l, t.as_str()))
        .collect();
    for expected in [
        ("@rid", LogicalType::Text, "LINK"),
        ("@class", LogicalType::Text, "STRING"),
        ("@version", LogicalType::Int, "INTEGER"),
        ("s", LogicalType::Text, "STRING"),
        ("i", LogicalType::Int, "INTEGER"),
        ("l", LogicalType::Int, "LONG"),
        ("f", LogicalType::Float, "DOUBLE"),
        ("d", LogicalType::Decimal, "DECIMAL"),
        ("b", LogicalType::Bool, "BOOLEAN"),
        ("t", LogicalType::Text, "DATETIME"),
        // The server's JSON says a DATE property's value is a datetime (`a=t`), midnight.
        ("a", LogicalType::Text, "DATETIME"),
        ("list", LogicalType::Json, "EMBEDDEDLIST"),
        ("map", LogicalType::Json, "EMBEDDED"),
        // `= (SELECT …)` stores the subquery's records: a list of links.
        ("link", LogicalType::Json, "LINKLIST"),
    ] {
        assert!(kinds.contains(&expected), "{expected:?} not in {kinds:?}");
    }
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(text(batch, position(&header, "s"), 0), "Ada");
    let l = batch
        .column(position(&header, "l"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    // Past 2^53: a float would have rounded it.
    assert_eq!(l.value(0), 9_007_199_254_740_993);
    let f = batch
        .column(position(&header, "f"))
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(f.value(0), 1.5);
    assert_eq!(
        text(batch, position(&header, "d"), 0),
        "12345678901234567890.123456789"
    );
    let b = batch
        .column(position(&header, "b"))
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(b.value(0));
    assert_eq!(
        text(batch, position(&header, "t"), 0),
        "2026-12-01 10:20:30"
    );
    assert!(text(batch, position(&header, "a"), 0).starts_with("1815-12-10"));
    assert_eq!(text(batch, position(&header, "list"), 0), "[\"x\",\"y\"]");
    assert!(text(batch, position(&header, "@rid"), 0).starts_with('#'));
    setup(conn, &["DROP CLASS Zoo UNSAFE"]).await;
}

/// The statement reaches the server exactly as SpelaionDB's core checked it: a body sent as a
/// form would have had its `+` read as a space and its `%41` as an `A`, and `%` alone refused.
#[tokio::test]
async fn a_statement_reaches_the_server_as_it_was_written() {
    let Some(conn) = connect().await else { return };
    let (header, batches) = result(
        conn.as_ref(),
        "SELECT 'a+b%41 é 日 🦀' AS x, 10 % 3 AS m, \"say \\\"hi\\\"\" AS q",
    )
    .await;
    assert_eq!(
        text(&batches[0], position(&header, "x"), 0),
        "a+b%41 é 日 🦀"
    );
    assert_eq!(text(&batches[0], position(&header, "q"), 0), "say \"hi\"");
    let m = batches[0]
        .column(position(&header, "m"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(m.value(0), 1);
}

/// The plugin sends what it is given as one request and never splits it: the server refuses a
/// second statement in a request, so nothing past the first one runs.
#[tokio::test]
async fn two_statements_in_one_request_are_refused_by_the_server() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    setup(
        conn,
        &["DROP CLASS Two IF EXISTS UNSAFE", "CREATE CLASS Two"],
    )
    .await;
    let Err(refused) = run(conn, "INSERT INTO Two SET n = 1; INSERT INTO Two SET n = 2").await
    else {
        panic!("two statements ran in one request");
    };
    match refused {
        DriverError::Database { code, message, .. } => {
            assert_eq!(code.as_deref(), Some("400"));
            assert!(message.contains("Error parsing query"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    let (_, batches) = result(conn, "SELECT count(*) AS c FROM Two").await;
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(c.value(0), 0);
    setup(conn, &["DROP CLASS Two UNSAFE"]).await;
}

/// A block is one statement, run in one request: its transaction is the request's.
#[tokio::test]
async fn a_block_runs_in_one_request() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "DROP CLASS Block IF EXISTS UNSAFE",
            "CREATE CLASS Block",
            "IF (1 = 1) { BEGIN; INSERT INTO Block SET n = 7; ROLLBACK; }",
            "IF (1 = 1) { INSERT INTO Block SET n = 8; INSERT INTO Block SET n = 9; }",
        ],
    )
    .await;
    let (_, batches) = result(conn, "SELECT n FROM Block ORDER BY n").await;
    let n = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((n.len(), n.value(0), n.value(1)), (2, 8, 9));
    setup(conn, &["DROP CLASS Block UNSAFE"]).await;
}

#[tokio::test]
async fn errors_are_the_servers_and_the_session_survives() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    match run(conn, "SELECT FROM NoSuchClass").await {
        Err(DriverError::Database { code, message, .. }) => {
            assert_eq!(code.as_deref(), Some("500"));
            assert!(message.contains("Class not found"), "{message}");
            assert!(!message.contains("DB name"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    let (_, batches) = result(conn, "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
    // A statement with no rows ends with no result.
    let events = run(conn, "SELECT FROM OUser WHERE name = 'nobody'")
        .await
        .unwrap();
    assert!(matches!(events.as_slice(), [ExecEvent::Done { .. }]));
}

#[tokio::test]
async fn batches_respect_the_batch_size() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "DROP CLASS Many IF EXISTS UNSAFE",
            "CREATE CLASS Many",
            "INSERT INTO Many (n) VALUES (1), (2), (3), (4), (5)",
        ],
    )
    .await;
    let options = ExecOptions {
        batch_size: 2,
        ..ExecOptions::default()
    };
    let events: Vec<ExecEvent> = conn
        .execute("SELECT n FROM Many ORDER BY n", &options)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let sizes: Vec<usize> = events
        .iter()
        .filter_map(|e| match e {
            ExecEvent::Batch(b) => Some(b.num_rows()),
            _ => None,
        })
        .collect();
    assert_eq!(sizes, [2, 2, 1]);
    setup(conn, &["DROP CLASS Many UNSAFE"]).await;
}

#[tokio::test]
async fn the_explorer_lists_the_databases_classes() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    setup(
        conn,
        &[
            "DROP CLASS Employee IF EXISTS UNSAFE",
            "DROP CLASS Person IF EXISTS UNSAFE",
            "DROP CLASS Knows IF EXISTS UNSAFE",
            "DROP CLASS Note IF EXISTS UNSAFE",
            "CREATE CLASS Person EXTENDS V",
            "CREATE PROPERTY Person.name STRING (NOTNULL TRUE)",
            "CREATE CLASS Employee EXTENDS Person",
            "CREATE PROPERTY Employee.salary DECIMAL (MANDATORY TRUE, DEFAULT 0)",
            "CREATE CLASS Knows EXTENDS E",
            "CREATE CLASS Note",
        ],
    )
    .await;
    let schemas = conn.list_schemas().await.unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0].name, "spelaion");
    assert_eq!(conn.list_databases().await.unwrap(), ["spelaion"]);
    assert_eq!(
        conn.current_database().await.unwrap().as_deref(),
        Some("spelaion")
    );
    let objects = conn.list_objects("spelaion").await.unwrap();
    let kind = |name: &str| {
        objects
            .iter()
            .find(|o| o.name == name)
            .map(|o| o.kind)
            .unwrap_or_else(|| panic!("{name} not listed"))
    };
    assert_eq!(kind("Person"), ObjectKind::NodeLabel);
    assert_eq!(kind("Employee"), ObjectKind::NodeLabel);
    assert_eq!(kind("V"), ObjectKind::NodeLabel);
    assert_eq!(kind("Knows"), ObjectKind::RelationshipType);
    assert_eq!(kind("E"), ObjectKind::RelationshipType);
    assert_eq!(kind("Note"), ObjectKind::Collection);
    for system in [
        "OUser",
        "ORole",
        "OFunction",
        "OSequence",
        "OShape",
        "OPoint",
    ] {
        assert!(objects.iter().all(|o| o.name != system), "{system}");
    }
    let table = conn.describe_table("spelaion", "Employee").await.unwrap();
    let columns: Vec<(&str, &str, bool)> = table
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.native_type.as_str(), c.nullable))
        .collect();
    assert_eq!(
        columns,
        [("salary", "DECIMAL", false), ("name", "STRING", false)]
    );
    // One database per connection.
    assert!(conn.list_objects("another").await.is_err());
    assert!(conn.select_database("another").await.is_err());
    conn.select_database("spelaion").await.unwrap();
    assert!(
        conn.server_version()
            .await
            .unwrap()
            .starts_with("OrientDB 3.2")
    );
    setup(
        conn,
        &[
            "DROP CLASS Employee UNSAFE",
            "DROP CLASS Person UNSAFE",
            "DROP CLASS Knows UNSAFE",
            "DROP CLASS Note UNSAFE",
        ],
    )
    .await;
}

#[tokio::test]
async fn a_wrong_password_or_database_is_refused_and_the_password_never_shown() {
    let Some((host, port)) = addr("SPELAION_TEST_ORIENTDB") else {
        return;
    };
    let wrong = ConnectParams {
        password: Some(Secret::new("not-the-password-42")),
        ..params(host.clone(), port)
    };
    let Err(refused) = OrientdbDriver.connect(&wrong).await else {
        panic!("a wrong password was accepted");
    };
    let message = refused.to_string();
    assert!(matches!(refused, DriverError::Connection(_)), "{message}");
    assert!(
        message.contains("refused the user or password"),
        "{message}"
    );
    assert!(!message.contains("not-the-password-42"), "{message}");
    for database in ["", "a/../b", "spelaion?x=1"] {
        let bad = ConnectParams {
            database: database.into(),
            ..params(host.clone(), port)
        };
        assert!(OrientdbDriver.connect(&bad).await.is_err(), "{database:?}");
    }
}

/// `prefer`, the connection form's default: OrientDB's plain listener does not answer a TLS
/// handshake for about 16 seconds, so the plugin gives up on it sooner and speaks plain HTTP;
/// against an HTTPS listener it speaks TLS.
#[tokio::test]
async fn prefer_speaks_plain_http_soon_to_a_plain_listener_and_tls_to_a_tls_one() {
    let Some((host, port)) = addr("SPELAION_TEST_ORIENTDB") else {
        return;
    };
    let prefer = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(host, port)
    };
    let started = std::time::Instant::now();
    let conn = OrientdbDriver.connect(&prefer).await.expect("connects");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
    // The next session of the same server does not wait again.
    let started = std::time::Instant::now();
    OrientdbDriver.connect(&prefer).await.expect("connects");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    let Some((tls_host, tls_port)) = addr("SPELAION_TEST_ORIENTDB_TLS") else {
        return;
    };
    let over_tls = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(tls_host, tls_port)
    };
    let conn = OrientdbDriver.connect(&over_tls).await.expect("connects");
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

fn keys() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys")
}

/// TLS to 127.0.0.1, the address a tunnel gives, with the certificate checked against the
/// connection's host name.
#[tokio::test]
async fn tls_is_verified_against_the_host_name_not_the_address() {
    let Some((host, port)) = addr("SPELAION_TEST_ORIENTDB_TLS") else {
        return;
    };
    let address = format!("{host}:{port}")
        .parse::<std::net::SocketAddr>()
        .expect("an address");
    let tls = |name: &str| ConnectParams {
        host: name.into(),
        port,
        connect_addr: Some(address),
        tls: TlsMode::VerifyFull,
        ca_certificate: Some(keys().join("ca.crt")),
        ..params(name.into(), port)
    };
    let conn = OrientdbDriver
        .connect(&tls("orientdb.spelaion.test"))
        .await
        .expect("connects over TLS");
    let (header, batches) = result(conn.as_ref(), "SELECT 'over tls' AS s").await;
    assert_eq!(text(&batches[0], position(&header, "s"), 0), "over tls");
    let Err(refused) = OrientdbDriver.connect(&tls("another.spelaion.test")).await else {
        panic!("a certificate for another name was accepted");
    };
    assert!(refused.to_string().contains("TLS"), "{refused}");
}
