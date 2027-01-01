use ragnordb_common::protocol::read_frame;
use ragnordb_common::{
    durability::DurabilityGate,
    ids::{NodeId, RaftGroupId, ReplicaId},
};
use ragnordb_multiraft::host::{
    MultiRaftGroupStatus, MultiRaftHostState, MultiRaftHostStatus, SharedMultiRaftHostStatus,
};
use ragnordb_server::admin::AdminState;
use ragnordb_server::database::LocalDatabase;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

async fn write_sql_frame<W>(writer: &mut W, sql: &str) -> Result<(), Box<dyn std::error::Error>>
where
    W: AsyncWrite + Unpin,
{
    let bytes = sql.as_bytes();
    let len = bytes.len() as u32;

    writer.write_all(&len.to_le_bytes()).await?;
    writer.write_all(bytes).await?;
    writer.flush().await?;

    Ok(())
}

async fn read_http_body(
    addr: SocketAddr,
    path: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");

    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;

    let mut response = String::new();
    stream.read_to_string(&mut response).await?;

    let (_header, body) = response
        .split_once("\r\n\r\n")
        .ok_or("HTTP response missing header/body separator")?;

    Ok(body.to_string())
}

#[tokio::test]
async fn sql_connection_returns_framed_json_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let database = LocalDatabase::shared();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();

        ragnordb_server::handle_connection(stream, database)
            .await
            .unwrap();
    });
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();

    write_sql_frame(&mut writer, "CREATE VIEW missing AS SELECT 1")
        .await
        .unwrap();

    let response = read_frame(&mut reader).await.unwrap();
    let json: serde_json::Value = serde_json::from_str(&response).unwrap();

    assert_eq!(json["ok"], false);
    assert_eq!(json["error"]["code"], "UNSUPPORTED_SQL");
    assert_eq!(json["error"]["retryable"], false);

    drop(writer);
    server_task.await.unwrap();
}

#[tokio::test]
async fn admin_status_returns_json() {
    ragnordb_server::metrics::init_metrics();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();

    let multiraft_status: SharedMultiRaftHostStatus = Arc::new(RwLock::new(MultiRaftHostStatus {
        node_id: NodeId(7),
        state: MultiRaftHostState::Active,
        pending_message_count: 0,
        pending_message_bytes: 0,
        pending_persistence_groups: 0,
        pending_persistence_records: 0,
        pending_persistence_bytes: 0,
        groups: vec![
            MultiRaftGroupStatus {
                identity: ragnordb_multiraft::storage::codec::RaftReplicaIdentity::new(
                    RaftGroupId(2),
                    ReplicaId(1),
                )
                .unwrap(),
                role: None,
                leader_replica_id: None,
                term: 0,
                commit_index: 0,
                last_log_index: 0,
                applied_index: 0,
                snapshot_index: 0,
                uncommitted_bytes: 0,
                replication_inflight_bytes: 0,
                pending_work: false,
                pending_proposals: 2,
                apply_backlog_entries: 0,
                apply_backlog_bytes: 0,
                apply_backlog_age_ms: 0,
                apply_backlog_generations: 0,
                pending_messages: 0,
                pending_message_bytes: 0,
                quarantine_reason: None,
                conf_state_version: None,
                joining: false,
                voters: Vec::new(),
                learners: Vec::new(),
                outgoing_voters: Vec::new(),
                replica_match_indices: Vec::new(),
                replica_inflight_bytes: Vec::new(),
                tablet_state_diagnostics: None,
                state_diagnostics_sample_unix_nanos: None,
                pending_conf_change_index: None,
                last_conf_change: None,
                last_removed_replica: None,
            },
            MultiRaftGroupStatus {
                identity: ragnordb_multiraft::storage::codec::RaftReplicaIdentity::new(
                    RaftGroupId(20),
                    ReplicaId(101),
                )
                .unwrap(),
                role: None,
                leader_replica_id: None,
                term: 0,
                commit_index: 0,
                last_log_index: 0,
                applied_index: 0,
                snapshot_index: 0,
                uncommitted_bytes: 0,
                replication_inflight_bytes: 0,
                pending_work: false,
                pending_proposals: 0,
                apply_backlog_entries: 0,
                apply_backlog_bytes: 0,
                apply_backlog_age_ms: 0,
                apply_backlog_generations: 0,
                pending_messages: 0,
                pending_message_bytes: 0,
                quarantine_reason: None,
                conf_state_version: None,
                joining: false,
                voters: Vec::new(),
                learners: Vec::new(),
                outgoing_voters: Vec::new(),
                replica_match_indices: Vec::new(),
                replica_inflight_bytes: Vec::new(),
                tablet_state_diagnostics: None,
                state_diagnostics_sample_unix_nanos: None,
                pending_conf_change_index: None,
                last_conf_change: None,
                last_removed_replica: None,
            },
        ],
    }));

    let state = Arc::new(AdminState {
        durability_gate: DurabilityGate::new(),
        started_at: 123,
        connection_semaphore: Arc::new(Semaphore::new(10)),
        max_connections: 10,
        database: LocalDatabase::shared(),
        replicated_tablet: None,
        multiraft_status: Some(multiraft_status),
        node_lifecycle: None,
        transaction_runtime: None,
    });

    let server_task = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            ragnordb_server::admin::serve_admin(listener, state, shutdown)
                .await
                .unwrap();
        })
    };

    let body = read_http_body(addr, "/status").await.unwrap();
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();

    assert_eq!(json["server"]["started_at"], 123);
    assert_eq!(json["server"]["max_connections"], 10);
    assert_eq!(json["server"]["active_connections"], 0);
    assert!(json["build"]["version"].is_string());
    assert!(json["infra"]["raft"].is_string());
    assert_eq!(json["durability"]["state"], "healthy");
    assert_eq!(json["durability"]["recovery_required"], false);
    assert_eq!(json["multiraft"]["node_id"], 7);
    assert_eq!(json["multiraft"]["group_count"], 2);
    assert_eq!(json["multiraft"]["pending_proposal_count"], 2);
    assert_eq!(json["multiraft"]["top_groups"].as_array().unwrap().len(), 1);
    assert_eq!(json["multiraft"]["top_groups"][0]["pending_proposals"], 2);

    let groups_body = read_http_body(addr, "/status/groups").await.unwrap();
    let groups_json: serde_json::Value = serde_json::from_str(&groups_body).unwrap();
    assert_eq!(groups_json["multiraft"]["groups"][0]["applied_index"], 0);
    assert_eq!(
        groups_json["multiraft"]["groups"][0]["pending_proposals"],
        2
    );
    assert_eq!(
        groups_json["multiraft"]["groups"][0]["apply_backlog_entries"],
        0
    );
    assert_eq!(
        groups_json["multiraft"]["groups"][0]["apply_backlog_bytes"],
        0
    );
    assert_eq!(
        groups_json["multiraft"]["groups"][0]["apply_backlog_age_ms"],
        0
    );
    assert_eq!(
        groups_json["multiraft"]["groups"][0]["apply_backlog_generations"],
        0
    );

    shutdown.cancel();
    server_task.await.unwrap();
}

#[tokio::test]
async fn admin_metrics_returns_prometheus_text() {
    ragnordb_server::metrics::init_metrics();
    ragnordb_server::metrics::counter_inc("RagnorDB_requests_received_total");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();

    let state = Arc::new(AdminState {
        started_at: 123,
        connection_semaphore: Arc::new(Semaphore::new(10)),
        max_connections: 10,
        durability_gate: DurabilityGate::new(),
        database: LocalDatabase::shared(),
        replicated_tablet: None,
        multiraft_status: None,
        node_lifecycle: None,
        transaction_runtime: None,
    });

    let server_task = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            ragnordb_server::admin::serve_admin(listener, state, shutdown)
                .await
                .unwrap();
        })
    };

    let body = read_http_body(addr, "/metrics").await.unwrap();

    assert!(body.contains("RagnorDB_requests_received_total"));

    shutdown.cancel();
    server_task.await.unwrap();
}

#[tokio::test]
async fn empty_sql_frame_receives_a_framed_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let database = LocalDatabase::shared();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();

        ragnordb_server::handle_connection(stream, database)
            .await
            .unwrap();
    });

    let stream = TcpStream::connect(address).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();

    write_sql_frame(&mut writer, "   ").await.unwrap();

    let response = read_frame(&mut reader).await.unwrap();
    let response: serde_json::Value = serde_json::from_str(&response).unwrap();

    assert_eq!(response["ok"], false);
    assert_eq!(response["error"]["code"], "INVALID_ARGUMENT");
    assert_eq!(response["error"]["retryable"], false);

    drop(writer);
    server_task.await.unwrap();
}

async fn read_http_response(
    addr: SocketAddr,
    path: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;

    let request = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Connection: close\r\n\
         \r\n"
    );

    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;

    let mut response = String::new();
    stream.read_to_string(&mut response).await?;

    Ok(response)
}

#[tokio::test]
async fn admin_status_uses_json_content_type() {
    ragnordb_server::metrics::init_metrics();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();

    let state = Arc::new(AdminState {
        started_at: 123,
        connection_semaphore: Arc::new(Semaphore::new(10)),
        max_connections: 10,
        durability_gate: DurabilityGate::new(),
        database: LocalDatabase::shared(),
        replicated_tablet: None,
        multiraft_status: None,
        node_lifecycle: None,
        transaction_runtime: None,
    });

    let server_task = {
        let shutdown = shutdown.clone();

        tokio::spawn(async move {
            ragnordb_server::admin::serve_admin(listener, state, shutdown)
                .await
                .unwrap();
        })
    };

    let response = read_http_response(address, "/status").await.unwrap();

    let headers = response
        .split_once("\r\n\r\n")
        .unwrap()
        .0
        .to_ascii_lowercase();

    assert!(
        headers.contains("content-type: application/json"),
        "unexpected response headers: {headers}"
    );

    shutdown.cancel();
    server_task.await.unwrap();
}
