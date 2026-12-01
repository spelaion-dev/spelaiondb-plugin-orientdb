//! OrientDB for SpelaionDB (ADR-056 there): OrientDB's SQL, read by SpelaionDB's core (its
//! `orientdb` dialect splits, quotes and guards it) and sent here one statement at a time, each
//! run as it is written through the server's HTTP API (`POST /command/<database>/sql`).
//!
//! - `http.rs` opens the plugin's own connections to `connect_addr` when it is given (the local
//!   end of SpelaionDB's tunnel or proxy), never through a system proxy, with TLS verified
//!   against `host` (`tls.rs`, libpq's modes). The user and password travel in HTTP Basic on
//!   every request; no server session is kept.
//! - `result.rs` turns the server's JSON records into rows.
//! - The explorer: one database per connection (the HTTP API names it in every request), shown
//!   as the one schema; its objects are its classes, read from `metadata:schema`: a vertex
//!   class (one that extends `V`) is a `node_label`, an edge class (one that extends `E`) a
//!   `relationship_type`, any other a `collection` (ADR-056's kinds). The classes OrientDB keeps
//!   for itself (users, roles, functions, sequences, the spatial shapes…) are left out.
//!
//! Each statement is a request of its own and so a transaction of its own: none spans two
//! statements, and none can be cancelled (the HTTP API has no way to). Requests of a session go
//! one at a time through an actor (a tokio task).

mod http;
mod result;
mod tls;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ColumnInfo, ConnectParams, Connection, Driver, DriverError,
    EventStream, ExecEvent, ExecOptions, ObjectInfo, ObjectKind, Result, SchemaInfo, TableInfo,
};
use tokio::sync::{mpsc, oneshot};

/// The OrientDB driver. `user` and `password` log in to `database`, which every request names.
#[derive(Debug, Default, Clone)]
pub struct OrientdbDriver;

#[async_trait]
impl Driver for OrientdbDriver {
    fn engine(&self) -> &str {
        "orientdb"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if let Some(key) = params.options.keys().next() {
            return Err(DriverError::Connection(format!(
                "{key} is not a setting of an OrientDB connection"
            )));
        }
        if params.client_certificate.is_some() || params.client_key.is_some() {
            return Err(DriverError::Connection(
                "OrientDB's HTTP API logs in with a user and a password: client certificates are not supported".into(),
            ));
        }
        let database = params.database.trim().to_string();
        let paths = Paths::new(&database)?;
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref())?;
        let endpoint = Arc::new(http::Endpoint::new(
            params.host.clone(),
            params.port,
            params.connect_addr,
            tls,
            params.connect_timeout(),
            params.user.clone(),
            params.password.clone(),
        ));
        let mut client = http::Client::new(endpoint.clone());
        // The first request checks the server, the TLS and the login to the database, within
        // the connect timeout. It runs nothing (`GET /connect/<database>`).
        match tokio::time::timeout(params.connect_timeout(), client.get(&paths.connect)).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(scrubbed(e, &endpoint)),
            Err(_) => {
                return Err(DriverError::Connection(format!(
                    "the server did not answer within {} s",
                    params.connect_timeout().as_secs()
                )));
            }
        }
        let (commands, inbox) = mpsc::unbounded_channel();
        tokio::spawn(actor(client, endpoint, paths, database.clone(), inbox));
        Ok(Box::new(OrientdbConnection {
            commands,
            database,
            cancel: Arc::new(NoCancel),
            capabilities: Capabilities {
                schemas: true,
                ..Capabilities::default()
            },
        }))
    }
}

/// The paths of a database's requests. Its name goes into them as it is: OrientDB's names are
/// letters, digits, `_`, `-` and `.`; anything else is refused rather than encoded, so a name
/// can never change which request is made.
struct Paths {
    connect: String,
    command: String,
}

impl Paths {
    fn new(database: &str) -> Result<Self> {
        if database.is_empty()
            || database.starts_with('.')
            || !database
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        {
            return Err(DriverError::Connection(format!(
                "{database:?} is not an OrientDB database name: an OrientDB connection names its database"
            )));
        }
        Ok(Self {
            connect: format!("/connect/{database}"),
            command: format!("/command/{database}/sql"),
        })
    }
}

/// One statement, sent as it was given, with no limit of the plugin's own.
async fn run(
    client: &mut http::Client,
    paths: &Paths,
    statement: &str,
    parameters: Option<Value>,
) -> Result<Vec<Map<String, Value>>> {
    let mut body = json!({ "command": statement });
    if let Some(parameters) = parameters {
        body["parameters"] = parameters;
    }
    let answer = client.post(&paths.command, body.to_string()).await?;
    result::records(&answer)
}

fn scrubbed(e: DriverError, endpoint: &http::Endpoint) -> DriverError {
    match e {
        DriverError::Connection(m) => DriverError::Connection(endpoint.scrub(&m)),
        DriverError::Other(m) => DriverError::Other(endpoint.scrub(&m)),
        DriverError::Database {
            code,
            message,
            detail,
            hint,
            position,
        } => DriverError::Database {
            code,
            message: endpoint.scrub(&message),
            detail,
            hint,
            position,
        },
        other => other,
    }
}

// ------------------------------------------------------------------------------ the schema

/// The classes OrientDB creates in every database for itself: users and roles, functions,
/// sequences, scheduled jobs, security policies and the behaviours a class may extend. With
/// every class that extends `OShape` (the spatial module's), they are not listed.
const SYSTEM_CLASSES: &[&str] = &[
    "OUser",
    "ORole",
    "OIdentity",
    "OFunction",
    "OSequence",
    "OSchedule",
    "OSecurityPolicy",
    "OTriggered",
    "ORestricted",
    "OShape",
];

/// Every class of the database, as `metadata:schema` describes it: a read of the schema, never
/// of a class's records (no count is asked for).
const SCHEMA: &str = "SELECT name, superClasses, abstract, properties FROM (SELECT expand(classes) FROM metadata:schema)";

/// One class.
struct Class {
    name: String,
    supers: Vec<String>,
    is_abstract: bool,
    properties: Vec<Map<String, Value>>,
}

fn classes(records: Vec<Map<String, Value>>) -> HashMap<String, Class> {
    records
        .into_iter()
        .filter_map(|record| {
            let name = record.get("name")?.as_str()?.to_string();
            let strings = |key: &str| -> Vec<String> {
                record
                    .get(key)
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default()
            };
            let supers = strings("superClasses");
            let properties = record
                .get("properties")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(|p| p.as_object().cloned()).collect())
                .unwrap_or_default();
            Some((
                name.clone(),
                Class {
                    name,
                    supers,
                    is_abstract: record.get("abstract").and_then(Value::as_bool) == Some(true),
                    properties,
                },
            ))
        })
        .collect()
}

/// `class` and every class it extends, nearest first, each once (a cycle the schema should not
/// have ends there).
fn lineage<'a>(all: &'a HashMap<String, Class>, class: &'a str) -> Vec<&'a Class> {
    let mut out: Vec<&Class> = Vec::new();
    let mut next = vec![class];
    while let Some(name) = next.pop() {
        if out.iter().any(|c| c.name == name) {
            continue;
        }
        if let Some(c) = all.get(name) {
            out.push(c);
            next.extend(c.supers.iter().rev().map(String::as_str));
        }
    }
    out
}

fn is_system(all: &HashMap<String, Class>, class: &str) -> bool {
    SYSTEM_CLASSES.contains(&class) || lineage(all, class).iter().any(|c| c.name == "OShape")
}

/// What the explorer lists: every class that is not OrientDB's own, by name.
fn objects(all: &HashMap<String, Class>, database: &str) -> Vec<ObjectInfo> {
    let mut names: Vec<&String> = all.keys().filter(|n| !is_system(all, n)).collect();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let lineage = lineage(all, name);
            let extends = |root: &str| lineage.iter().any(|c| c.name == root);
            let kind = if extends("V") {
                ObjectKind::NodeLabel
            } else if extends("E") {
                ObjectKind::RelationshipType
            } else {
                ObjectKind::Collection
            };
            let class = &all[name];
            let mut said = Vec::new();
            if class.is_abstract {
                said.push("abstract".to_string());
            }
            if !class.supers.is_empty() {
                said.push(format!("extends {}", class.supers.join(", ")));
            }
            ObjectInfo {
                schema: database.to_string(),
                name: name.clone(),
                kind,
                estimated_rows: None,
                comment: (!said.is_empty()).then(|| said.join(", ")),
            }
        })
        .collect()
}

/// OrientDB's type names, by the number `metadata:schema` gives a property's type.
fn type_name(id: i64) -> &'static str {
    match id {
        0 => "BOOLEAN",
        1 => "INTEGER",
        2 => "SHORT",
        3 => "LONG",
        4 => "FLOAT",
        5 => "DOUBLE",
        6 => "DATETIME",
        7 => "STRING",
        8 => "BINARY",
        9 => "EMBEDDED",
        10 => "EMBEDDEDLIST",
        11 => "EMBEDDEDSET",
        12 => "EMBEDDEDMAP",
        13 => "LINK",
        14 => "LINKLIST",
        15 => "LINKSET",
        16 => "LINKMAP",
        17 => "BYTE",
        18 => "TRANSIENT",
        19 => "DATE",
        20 => "CUSTOM",
        21 => "DECIMAL",
        22 => "LINKBAG",
        _ => "ANY",
    }
}

/// A class's properties, its own and those it inherits (nearest class first), as columns.
fn describe(all: &HashMap<String, Class>, database: &str, name: &str) -> Result<TableInfo> {
    let Some(object) = objects(all, database).into_iter().find(|o| o.name == name) else {
        return Err(DriverError::Other(format!(
            "{database} has no class {name} to describe"
        )));
    };
    let mut columns: Vec<ColumnInfo> = Vec::new();
    for class in lineage(all, name) {
        for property in &class.properties {
            let Some(property_name) = property.get("name").and_then(Value::as_str) else {
                continue;
            };
            if columns.iter().any(|c| c.name == property_name) {
                continue;
            }
            let mut native = property
                .get("type")
                .and_then(Value::as_i64)
                .map_or("ANY", type_name)
                .to_string();
            if let Some(linked) = property
                .get("linkedClass")
                .and_then(Value::as_str)
                .or_else(|| property.get("linkedType").and_then(Value::as_str))
            {
                native = format!("{native} {linked}");
            }
            let flag = |key: &str| property.get(key).and_then(Value::as_bool) == Some(true);
            columns.push(ColumnInfo {
                name: property_name.to_string(),
                native_type: native,
                nullable: !flag("notNull") && !flag("mandatory"),
                default: property
                    .get("defaultValue")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                comment: property
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            });
        }
    }
    Ok(TableInfo {
        object,
        columns,
        primary_key: Vec::new(),
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        constraints: Vec::new(),
    })
}

// ------------------------------------------------------------------------------ the session

type Reply<T> = oneshot::Sender<Result<T>>;

enum Command {
    Execute {
        statement: String,
        batch_size: usize,
        events: mpsc::Sender<Result<ExecEvent>>,
    },
    Version(Reply<String>),
    Objects(Reply<Vec<ObjectInfo>>),
    Describe(String, Reply<TableInfo>),
}

async fn actor(
    mut client: http::Client,
    endpoint: Arc<http::Endpoint>,
    paths: Paths,
    database: String,
    mut inbox: mpsc::UnboundedReceiver<Command>,
) {
    while let Some(command) = inbox.recv().await {
        match command {
            Command::Execute {
                statement,
                batch_size,
                events,
            } => {
                let result = async {
                    let records = run(&mut client, &paths, &statement, None).await?;
                    result::batches(&records, batch_size)
                }
                .await;
                match result {
                    Ok(Some((schema, batches))) => {
                        if events.send(Ok(ExecEvent::Columns(schema))).await.is_err() {
                            continue;
                        }
                        for batch in batches {
                            if events.send(Ok(ExecEvent::Batch(batch))).await.is_err() {
                                break;
                            }
                        }
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: None,
                            }))
                            .await;
                    }
                    Ok(None) => {
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: None,
                            }))
                            .await;
                    }
                    Err(e) => {
                        let _ = events.send(Err(scrubbed(e, &endpoint))).await;
                    }
                }
            }
            Command::Version(reply) => {
                let result = client
                    .get("/server/version")
                    .await
                    .map(|body| format!("OrientDB {}", String::from_utf8_lossy(&body).trim()));
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Objects(reply) => {
                let result = run(&mut client, &paths, SCHEMA, None)
                    .await
                    .map(|records| objects(&classes(records), &database));
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
            Command::Describe(name, reply) => {
                let result = async {
                    let all = classes(run(&mut client, &paths, SCHEMA, None).await?);
                    describe(&all, &database, &name)
                }
                .await;
                let _ = reply.send(result.map_err(|e| scrubbed(e, &endpoint)));
            }
        }
    }
}

struct OrientdbConnection {
    commands: mpsc::UnboundedSender<Command>,
    /// The one database every request names.
    database: String,
    cancel: Arc<NoCancel>,
    capabilities: Capabilities,
}

fn gone() -> DriverError {
    DriverError::Connection("the OrientDB connection is closed".into())
}

impl OrientdbConnection {
    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(make(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())?
    }

    fn same_database(&self, database: &str) -> Result<()> {
        if database == self.database {
            return Ok(());
        }
        Err(DriverError::Other(format!(
            "an OrientDB connection opens one database ({}): add a connection for {database}",
            self.database
        )))
    }
}

#[async_trait]
impl Connection for OrientdbConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    /// One statement, sent exactly as SpelaionDB's core gives it: the plugin never reads it.
    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        let (events, rx) = mpsc::channel(4);
        self.commands
            .send(Command::Execute {
                statement: sql.to_string(),
                batch_size: opts.batch_size.max(1),
                events,
            })
            .map_err(|_| gone())?;
        Ok(Box::pin(futures_util::stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|event| (event, rx)) },
        )))
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn server_version(&self) -> Result<String> {
        self.ask(Command::Version).await
    }

    async fn current_database(&self) -> Result<Option<String>> {
        Ok(Some(self.database.clone()))
    }

    async fn database_context(&self) -> Result<Option<String>> {
        self.current_database().await
    }

    async fn select_database(&self, database: &str) -> Result<()> {
        self.same_database(database)
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        Ok(vec![self.database.clone()])
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(vec![SchemaInfo {
            name: self.database.clone(),
            system: false,
        }])
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        self.same_database(schema)?;
        self.ask(Command::Objects).await
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        self.same_database(schema)?;
        let name = name.to_string();
        self.ask(|reply| Command::Describe(name, reply)).await
    }
}

/// An OrientDB statement cannot be cancelled here (`Capabilities::cancel` is false): the HTTP
/// API has no way to stop one.
struct NoCancel;

#[async_trait]
impl CancelHandle for NoCancel {
    async fn cancel(&self) -> Result<()> {
        Err(DriverError::Other(
            "an OrientDB statement cannot be cancelled".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_name_cannot_change_the_path() {
        let paths = Paths::new("social-v2.db_1").unwrap();
        assert_eq!(paths.connect, "/connect/social-v2.db_1");
        assert_eq!(paths.command, "/command/social-v2.db_1/sql");
        for bad in [
            "", "a/b", "../x", ".hidden", "a b", "a?x=1", "a%2F", "a#b", "é",
        ] {
            assert!(Paths::new(bad).is_err(), "{bad:?}");
        }
    }

    fn schema() -> HashMap<String, Class> {
        let records = serde_json::from_str::<Vec<Map<String, Value>>>(
            r#"[{"name":"V","superClasses":null,"abstract":false,"properties":[]},
                {"name":"E","superClasses":null,"abstract":false,"properties":[]},
                {"name":"Person","superClasses":["V"],"abstract":false,"properties":[{"name":"name","type":7,"mandatory":false,"notNull":true,"defaultValue":null}]},
                {"name":"Employee","superClasses":["Person"],"abstract":false,"properties":[{"name":"salary","type":21,"mandatory":true,"notNull":false,"defaultValue":"0"},{"name":"boss","type":13,"linkedClass":"Employee","mandatory":false,"notNull":false}]},
                {"name":"Knows","superClasses":["E"],"abstract":false,"properties":[]},
                {"name":"Named","superClasses":null,"abstract":true,"properties":[]},
                {"name":"Doc","superClasses":["ORestricted"],"abstract":false,"properties":[]},
                {"name":"ORestricted","superClasses":null,"abstract":true,"properties":[]},
                {"name":"OUser","superClasses":["OIdentity"],"abstract":false,"properties":[]},
                {"name":"OShape","superClasses":null,"abstract":true,"properties":[]},
                {"name":"OPoint","superClasses":["OShape"],"abstract":true,"properties":[]}]"#,
        )
        .unwrap();
        classes(records)
    }

    #[test]
    fn classes_are_listed_by_what_they_extend_without_orientdbs_own() {
        let listed: Vec<(String, ObjectKind, Option<String>)> = objects(&schema(), "social")
            .into_iter()
            .map(|o| (o.name, o.kind, o.comment))
            .collect();
        assert_eq!(
            listed,
            [
                (
                    "Doc".to_string(),
                    ObjectKind::Collection,
                    Some("extends ORestricted".into())
                ),
                ("E".into(), ObjectKind::RelationshipType, None),
                (
                    "Employee".into(),
                    ObjectKind::NodeLabel,
                    Some("extends Person".into())
                ),
                (
                    "Knows".into(),
                    ObjectKind::RelationshipType,
                    Some("extends E".into())
                ),
                (
                    "Named".into(),
                    ObjectKind::Collection,
                    Some("abstract".into())
                ),
                (
                    "Person".into(),
                    ObjectKind::NodeLabel,
                    Some("extends V".into())
                ),
                ("V".into(), ObjectKind::NodeLabel, None),
            ]
        );
    }

    #[test]
    fn a_class_is_described_with_what_it_inherits() {
        let table = describe(&schema(), "social", "Employee").unwrap();
        let columns: Vec<(&str, &str, bool, Option<&str>)> = table
            .columns
            .iter()
            .map(|c| {
                (
                    c.name.as_str(),
                    c.native_type.as_str(),
                    c.nullable,
                    c.default.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            columns,
            [
                ("salary", "DECIMAL", false, Some("0")),
                ("boss", "LINK Employee", true, None),
                ("name", "STRING", false, None),
            ]
        );
        assert!(describe(&schema(), "social", "OUser").is_err());
        assert!(describe(&schema(), "social", "Nope").is_err());
    }
}
