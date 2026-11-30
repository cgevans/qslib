// SPDX-FileCopyrightText: 2021-2025 Constantine Evans <qslib@mb.costi.net>
// SPDX-License-Identifier: EUPL-1.2

//! Integration tests that require a real machine (or forwarding to one).
//!
//! These tests are ignored by default. To run them, ensure the machine is reachable:
//! - TCP: localhost:7000
//! - SSL: localhost:7443
//!
//! Run with: `cargo test --test real_integration -- --ignored --test-threads=4`
//!
//! Note: The machine can't handle 30+ concurrent connections, so limit parallelism.
//! Use `just integration` which sets --test-threads=4 automatically.

use qslib::com::{ConnectionType, QSConnection};
use qslib::commands::*;
use std::time::Duration;
use tokio_stream::StreamExt;

fn test_host() -> String {
    std::env::var("QSLIB_TEST_MACHINE").unwrap_or_else(|_| "localhost".to_string())
}
fn tcp_port() -> u16 {
    std::env::var("QSLIB_TEST_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(7000)
}
fn ssl_port() -> u16 {
    std::env::var("QSLIB_TEST_SSL_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(7443)
}
fn test_password() -> String {
    std::env::var("QSLIB_TEST_PASSWORD").unwrap_or_else(|_| "correctpassword".to_string())
}

/// Helper to connect and authenticate with Observer access level.
async fn connect_authenticated(host: &str, port: u16, conn_type: ConnectionType) -> QSConnection {
    let conn = QSConnection::connect(host, port, conn_type)
        .await
        .expect("Failed to connect");
    conn.authenticate(&test_password())
        .await
        .expect("Failed to authenticate");
    conn.set_access_level(AccessLevel::Observer)
        .await
        .expect("Failed to set access level");
    conn
}

/// Test TCP connection to the real machine
#[tokio::test]
#[ignore]
async fn test_real_tcp_connection() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP).await;

    assert!(
        connection.is_ok(),
        "TCP connection failed: {:?}",
        connection.err()
    );
    let conn = connection.unwrap();

    assert!(conn.is_connected().await, "Connection should be active");
    assert_eq!(conn.connection_type, ConnectionType::TCP);

    // Verify ready message has expected fields
    assert!(
        conn.ready_message.args.get("product").is_some(),
        "Missing product in ready message"
    );
    assert!(
        conn.ready_message.args.get("version").is_some(),
        "Missing version in ready message"
    );
}

/// Test SSL connection to the real machine
#[tokio::test]
#[ignore]
async fn test_real_ssl_connection() {
    let connection = QSConnection::connect(&test_host(), ssl_port(), ConnectionType::SSL).await;

    assert!(
        connection.is_ok(),
        "SSL connection failed: {:?}",
        connection.err()
    );
    let conn = connection.unwrap();

    assert!(conn.is_connected().await, "Connection should be active");
    assert_eq!(conn.connection_type, ConnectionType::SSL);
}

/// Test auto connection type detection for TCP port
#[tokio::test]
#[ignore]
async fn test_real_auto_tcp() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::Auto).await;

    assert!(
        connection.is_ok(),
        "Auto TCP connection failed: {:?}",
        connection.err()
    );
    let conn = connection.unwrap();
    assert_eq!(conn.connection_type, ConnectionType::TCP);
}

/// Test auto connection type detection for SSL port
#[tokio::test]
#[ignore]
async fn test_real_auto_ssl() {
    let connection = QSConnection::connect(&test_host(), ssl_port(), ConnectionType::Auto).await;

    assert!(
        connection.is_ok(),
        "Auto SSL connection failed: {:?}",
        connection.err()
    );
    let conn = connection.unwrap();
    assert_eq!(conn.connection_type, ConnectionType::SSL);
}

/// Test connection with timeout
#[tokio::test]
#[ignore]
async fn test_real_connection_timeout() {
    let connection = QSConnection::connect_with_timeout(
        &test_host(),
        tcp_port(),
        ConnectionType::TCP,
        Duration::from_secs(10),
    )
    .await;

    assert!(
        connection.is_ok(),
        "Connection with timeout failed: {:?}",
        connection.err()
    );
}

/// Test HELP? command (available at all access levels)
#[tokio::test]
#[ignore]
async fn test_real_help_command() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    let mut response = connection
        .send_command_bytes(b"HELP?")
        .await
        .expect("Failed to send command");

    let result = response.get_response().await;
    assert!(result.is_ok(), "HELP? command failed: {:?}", result.err());
}

/// Test power status query
#[tokio::test]
#[ignore]
async fn test_real_power_query() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = PowerQuery
        .send(&connection)
        .await
        .expect("Failed to send power query")
        .receive_response()
        .await;

    assert!(response.is_ok(), "Power query failed: {:?}", response.err());
    let power_status = response.unwrap();
    // Should be either Ok(On) or Ok(Off)
    assert!(
        power_status.is_ok(),
        "Power query returned error: {:?}",
        power_status.err()
    );
}

/// Test access level query
#[tokio::test]
#[ignore]
async fn test_real_access_level_query() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    let response = AccessLevelQuery
        .send(&connection)
        .await
        .expect("Failed to send access level query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Access level query failed: {:?}",
        response.err()
    );
}

/// Test authentication
#[tokio::test]
#[ignore]
async fn test_real_authentication() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    // Authenticate
    let auth_result = connection.authenticate(&test_password()).await;
    assert!(
        auth_result.is_ok(),
        "Authentication failed: {:?}",
        auth_result.err()
    );

    // Verify we can now set higher access levels
    let set_result = connection.set_access_level(AccessLevel::Controller).await;
    assert!(
        set_result.is_ok(),
        "Failed to set Controller after auth: {:?}",
        set_result.err()
    );

    let level = connection
        .get_access_level()
        .await
        .expect("Failed to get access level");
    assert!(
        matches!(level, AccessLevel::Controller),
        "Expected Controller, got {:?}",
        level
    );
}

/// Test authentication with wrong password fails
#[tokio::test]
#[ignore]
async fn test_real_authentication_wrong_password() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    let auth_result = connection.authenticate("wrongpassword").await;
    assert!(
        auth_result.is_err(),
        "Authentication with wrong password should fail"
    );
}

/// Test setting access level (without password - basic level)
#[tokio::test]
#[ignore]
async fn test_real_set_access_level() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    // Try to set access level to Observer (doesn't require password)
    let response = AccessLevelSet::new(AccessLevel::Observer)
        .send(&connection)
        .await
        .expect("Failed to send access level set")
        .receive_response()
        .await;

    // Observer level should be settable without password
    println!("Access level set response: {:?}", response);

    // Verify current access level
    let verify = AccessLevelQuery
        .send(&connection)
        .await
        .expect("Failed to send verification query")
        .receive_response()
        .await;

    assert!(
        verify.is_ok(),
        "Verification query failed: {:?}",
        verify.err()
    );
}

/// Test setting Controller access level (requires authentication on real machine)
#[tokio::test]
#[ignore]
async fn test_real_controller_access() {
    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");

    // Authenticate first
    connection
        .authenticate(&test_password())
        .await
        .expect("Failed to authenticate");

    // Now set controller access level
    let result = connection.set_access_level(AccessLevel::Controller).await;
    assert!(
        result.is_ok(),
        "Failed to set Controller access: {:?}",
        result.err()
    );

    // Verify
    let level = connection
        .get_access_level()
        .await
        .expect("Failed to get access level");
    assert!(
        matches!(level, AccessLevel::Controller),
        "Expected Controller, got {:?}",
        level
    );
}

/// Test subscribing to log messages
#[tokio::test]
#[ignore]
async fn test_real_log_subscription() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    Subscribe::topic("Temperature")
        .send(&connection)
        .await
        .unwrap();

    // Subscribe to all messages
    let mut stream = connection.subscribe_log(&["Temperature"]).await.unwrap();

    // Wait for at least one message (with timeout)
    let timeout = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;

    assert!(timeout.is_ok(), "Timed out waiting for log messages");
    let message = timeout.unwrap();
    assert!(message.is_some(), "Should receive at least one log message");
}

/// Test run title query when no run is active
#[tokio::test]
#[ignore]
async fn test_real_run_title_no_run() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let result = connection.get_current_run_name().await;

    assert!(result.is_ok(), "Run title query failed: {:?}", result.err());
    // When no run is active, should return None or "-"
    let run_name = result.unwrap();
    // It's valid to return None when no run is active
    println!("Current run name: {:?}", run_name);
}

/// Test temperature setpoints query
#[tokio::test]
#[ignore]
async fn test_real_temperature_setpoints() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let result = connection.get_current_temperature_setpoints().await;

    assert!(
        result.is_ok(),
        "Temperature setpoints query failed: {:?}",
        result.err()
    );
    let (zones, fans, cover) = result.unwrap();

    // Should have 6 zone temperatures
    assert_eq!(zones.len(), 6, "Should have 6 zone temperatures");
    // Should have at least 1 fan temperature
    assert!(!fans.is_empty(), "Should have fan temperatures");
    // Cover temperature should be reasonable
    assert!(
        cover > 0.0 && cover < 200.0,
        "Cover temperature {} seems unreasonable",
        cover
    );
}

/// Test file listing
#[tokio::test]
#[ignore]
async fn test_real_file_list() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let result = connection.get_expfile_list("*").await;

    // This might succeed or fail depending on the machine state
    // We just want to make sure the command runs without panicking
    println!("File list result: {:?}", result);
    if let Ok(files) = result {
        assert!(files
            .iter()
            .all(|file| !file.is_empty() && file.trim() == file));
    }
}

/// Test multiple concurrent commands
#[tokio::test]
#[ignore]
async fn test_real_concurrent_commands() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    // Send multiple commands concurrently
    let power_fut = PowerQuery.send(&connection);
    let access_fut = AccessLevelQuery.send(&connection);

    let (power_resp, access_resp) = tokio::join!(power_fut, access_fut);

    let mut power = power_resp.expect("Power query send failed");
    let mut access = access_resp.expect("Access query send failed");

    let (power_result, access_result) =
        tokio::join!(power.receive_response(), access.receive_response());

    assert!(
        power_result.is_ok(),
        "Power query failed: {:?}",
        power_result.err()
    );
    assert!(
        access_result.is_ok(),
        "Access query failed: {:?}",
        access_result.err()
    );
}

/// Test raw command bytes
#[tokio::test]
#[ignore]
async fn test_real_raw_command() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    // Send a raw RUNTitle? command
    let mut response = connection
        .send_command_bytes(b"RUNTitle?")
        .await
        .expect("Failed to send command");

    let result = response.get_response().await;
    assert!(result.is_ok(), "Raw command failed: {:?}", result.err());
}

/// Test SSL-specific functionality
#[tokio::test]
#[ignore]
async fn test_real_ssl_commands() {
    let connection = connect_authenticated(&test_host(), ssl_port(), ConnectionType::SSL).await;

    // Test a simple command over SSL
    let response = PowerQuery
        .send(&connection)
        .await
        .expect("Failed to send command")
        .receive_response()
        .await;

    assert!(response.is_ok(), "SSL command failed: {:?}", response.err());
}

/// Test reconnection behavior
#[tokio::test]
#[ignore]
async fn test_real_reconnection() {
    // First connection
    let conn1 = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("First connection failed");

    assert!(conn1.is_connected().await);

    // Second connection while first is still active
    let conn2 = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Second connection failed");

    assert!(conn2.is_connected().await);

    // Both should work
    let r1 = conn1.send_command_bytes(b"HELP?").await;
    let r2 = conn2.send_command_bytes(b"HELP?").await;

    assert!(r1.is_ok(), "First connection command failed");
    assert!(r2.is_ok(), "Second connection command failed");
}

/// Test connection to wrong port fails gracefully
#[tokio::test]
#[ignore]
async fn test_real_wrong_port_type() {
    // Try SSL connection to TCP port - should fail
    let result = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::SSL).await;
    assert!(result.is_err(), "SSL connection to TCP port should fail");
}

/// Test drawer status query
#[tokio::test]
#[ignore]
async fn test_real_drawer_query() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = DrawerStatusQuery
        .send(&connection)
        .await
        .expect("Failed to send drawer status query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Drawer status query failed: {:?}",
        response.err()
    );
    let status = response.unwrap();
    assert!(
        status.is_ok(),
        "Drawer status returned error: {:?}",
        status.err()
    );
}

/// Test cover position query
#[tokio::test]
#[ignore]
async fn test_real_cover_query() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = CoverPositionQuery
        .send(&connection)
        .await
        .expect("Failed to send cover position query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Cover position query failed: {:?}",
        response.err()
    );
    let position = response.unwrap();
    assert!(
        position.is_ok(),
        "Cover position returned error: {:?}",
        position.err()
    );
}

/// Test cover heat status query - verify temperature is reasonable
#[tokio::test]
#[ignore]
async fn test_real_cover_heat_query() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = CoverHeatStatusQuery
        .send(&connection)
        .await
        .expect("Failed to send cover heat status query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Cover heat status query failed: {:?}",
        response.err()
    );
    let status = response.unwrap();
    assert!(
        status.is_ok(),
        "Cover heat status returned error: {:?}",
        status.err()
    );
    let heat_status = status.unwrap();
    assert!(
        heat_status.temperature > 0.0 && heat_status.temperature < 200.0,
        "Cover heat temperature {} is outside valid range (0, 200)",
        heat_status.temperature
    );
}

/// Test quick status query - verify sample and block temperatures are present
#[tokio::test]
#[ignore]
async fn test_real_quick_status() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = QuickStatusQuery
        .send(&connection)
        .await
        .expect("Failed to send quick status query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Quick status query failed: {:?}",
        response.err()
    );
    let status = response.unwrap();
    assert!(
        status.is_ok(),
        "Quick status returned error: {:?}",
        status.err()
    );
    let quick_status = status.unwrap();
    assert!(
        !quick_status.sample_temperatures.is_empty(),
        "Quick status should have sample temperatures"
    );
    assert!(
        !quick_status.block_temperatures.is_empty(),
        "Quick status should have block temperatures"
    );
}

/// Test control zones query - verify zone count is at least 1
#[tokio::test]
#[ignore]
async fn test_real_control_zones() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let mut response = connection
        .send_command_bytes(b"TBC:ControlZones?")
        .await
        .expect("Failed to send control zones query");

    let result = response.get_response().await;
    assert!(
        result.is_ok(),
        "Control zones query failed: {:?}",
        result.err()
    );
    let ok_result = result.unwrap();
    assert!(
        ok_result.is_ok(),
        "Control zones returned error: {:?}",
        ok_result.err()
    );
    let ok_response = ok_result.unwrap();
    // The response args should contain the zone count as a value
    assert!(
        !ok_response.args.is_empty(),
        "Control zones response should have args"
    );
    let zones_str = ok_response.to_string();
    let zone_count: usize = zones_str
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("Failed to parse zone count as number from '{}'", zones_str));
    assert!(
        zone_count >= 1,
        "Zone count should be >= 1, got {}",
        zone_count
    );
}

/// Test subscribing to temperature topic and receiving a message
#[tokio::test]
#[ignore]
async fn test_real_subscribe_temperature() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    Subscribe::topic("Temperature")
        .send(&connection)
        .await
        .unwrap();

    let mut stream = connection.subscribe_log(&["Temperature"]).await.unwrap();

    let timeout = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;

    assert!(timeout.is_ok(), "Timed out waiting for Temperature message");
    let message = timeout.unwrap();
    assert!(
        message.is_some(),
        "Should receive at least one Temperature message"
    );
    let (topic, msg_result) = message.unwrap();
    assert!(msg_result.is_ok(), "Stream message should be Ok");
    assert_eq!(topic, "Temperature", "Message topic should be Temperature");
}

/// Test subscribing to multiple topics (Temperature and Status)
#[tokio::test]
#[ignore]
async fn test_real_subscribe_multiple() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    Subscribe::topics(&["Temperature", "Status"])
        .send(&connection)
        .await
        .unwrap();

    let mut stream = connection
        .subscribe_log(&["Temperature", "Status"])
        .await
        .unwrap();

    let timeout = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;

    assert!(
        timeout.is_ok(),
        "Timed out waiting for messages on Temperature/Status"
    );
    let message = timeout.unwrap();
    assert!(
        message.is_some(),
        "Should receive at least one message from subscribed topics"
    );
}

/// Test sample temperatures query
#[tokio::test]
#[ignore]
async fn test_real_sample_temperatures() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = SampleTemperaturesQuery
        .send(&connection)
        .await
        .expect("Failed to send sample temperatures query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Sample temperatures query failed: {:?}",
        response.err()
    );
    let temps_result = response.unwrap();
    assert!(
        temps_result.is_ok(),
        "Sample temperatures returned error: {:?}",
        temps_result.err()
    );
    let temps = temps_result.unwrap();
    assert!(
        temps.len() >= 1,
        "Should have at least 1 sample temperature, got {}",
        temps.len()
    );
}

/// Test block temperatures query
#[tokio::test]
#[ignore]
async fn test_real_block_temperatures() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = BlockTemperaturesQuery
        .send(&connection)
        .await
        .expect("Failed to send block temperatures query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Block temperatures query failed: {:?}",
        response.err()
    );
    let temps_result = response.unwrap();
    assert!(
        temps_result.is_ok(),
        "Block temperatures returned error: {:?}",
        temps_result.err()
    );
    let temps = temps_result.unwrap();
    assert!(
        temps.len() >= 1,
        "Should have at least 1 block temperature, got {}",
        temps.len()
    );
}

/// Test temperature control status query - verify zones and fans are non-empty
#[tokio::test]
#[ignore]
async fn test_real_temperature_control_status() {
    let connection = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;

    let response = TemperatureControlStatusQuery
        .send(&connection)
        .await
        .expect("Failed to send temperature control status query")
        .receive_response()
        .await;

    assert!(
        response.is_ok(),
        "Temperature control status query failed: {:?}",
        response.err()
    );
    let status_result = response.unwrap();
    assert!(
        status_result.is_ok(),
        "Temperature control status returned error: {:?}",
        status_result.err()
    );
    let status = status_result.unwrap();
    assert!(
        !status.zones.is_empty(),
        "Temperature control status should have zones"
    );
    assert!(
        !status.fans.is_empty(),
        "Temperature control status should have fans"
    );
}

/// A qslib-server already deployed on the machine, given by
/// `QSLIB_TEST_SERVER_PORT` and `QSLIB_TEST_SERVER_TOKEN`.
fn deployed_server_client() -> Option<qslib::server_client::ServerClient> {
    let port = std::env::var("QSLIB_TEST_SERVER_PORT").ok()?.parse().ok()?;
    let token = std::env::var("QSLIB_TEST_SERVER_TOKEN").ok()?;
    Some(qslib::server_client::ServerClient::new(
        &test_host(),
        port,
        Some(token),
    ))
}

/// The HTTP client can ask the server to close the drawer before lowering
/// the cover, and a rejected request is reported as not having started. The
/// simulator does not report a drawer position, so nothing is verified here.
#[tokio::test]
#[ignore]
async fn test_real_server_set_cover_ensures_drawer() {
    use qslib::server_client::ServerError;
    let Some(client) = deployed_server_client() else {
        eprintln!("skipping: no deployed qslib-server configured");
        return;
    };

    client.set_cover("down", false, true).await.unwrap();

    let error = client.set_cover("up", false, false).await.unwrap_err();
    assert!(
        matches!(error, ServerError::Http { status: 400, .. }),
        "{error:?}"
    );
}

/// Absolute paths are normalised before being mapped to a file context.
#[tokio::test]
#[ignore]
async fn test_real_server_lists_unnormalised_paths() {
    let Some(client) = deployed_server_client() else {
        eprintln!("skipping: no deployed qslib-server configured");
        return;
    };
    let list = |path: &'static str| {
        let client = client.clone();
        async move {
            let (context, relative) = client.absolute_context(path).unwrap();
            client
                .list_context_dir::<qslib::server_api::ListEntryDto>(
                    &context, &relative, "*", false,
                )
                .await
                .unwrap()
        }
    };
    let plain = list("/data/vendor/IS/experiments").await;
    let unnormalised = list("//data/vendor/IS/./runs/../experiments/").await;
    let names = |entries: &[qslib::server_api::ListEntryDto]| {
        let mut names: Vec<_> = entries.iter().map(|entry| entry.path.clone()).collect();
        names.sort();
        names
    };
    assert_eq!(names(&plain), names(&unnormalised));
}

/// Install qslib-server as qs-monitor does, replace the running server twice
/// through the replacement path qs-monitor uses for updates, and check that a
/// running server that cannot be reached is not replaced.
///
/// Needs QSLIB_TEST_SERVER_BINARY (a qslib-server that runs on the machine)
/// and QSLIB_TEST_SERVER_PORT; QSLIB_TEST_SERVER_TOKEN is optional. A ready
/// server already on the port, for example one deployed by Python's
/// `Machine.ensure_server`, is replaced. The server is left running.
#[tokio::test]
#[ignore]
async fn test_real_server_deployment_replaces_a_running_server() {
    use qslib::server_client::ServerClient;
    use qslib::server_deployment::{
        exec_checked, probe_health, sha256_hex, DeployOutcome, ServerDeployment,
    };

    let (Some(binary), Some(port)) = (
        std::env::var_os("QSLIB_TEST_SERVER_BINARY"),
        std::env::var("QSLIB_TEST_SERVER_PORT")
            .ok()
            .and_then(|port| port.parse::<u16>().ok()),
    ) else {
        eprintln!("skipping: QSLIB_TEST_SERVER_BINARY and QSLIB_TEST_SERVER_PORT are not set");
        return;
    };
    let Ok(binary) = std::fs::read(&binary) else {
        eprintln!("skipping: QSLIB_TEST_SERVER_BINARY has not been built");
        return;
    };
    let token = std::env::var("QSLIB_TEST_SERVER_TOKEN")
        .ok()
        .filter(|token| !token.is_empty());
    // Trailing bytes leave the executable runnable but change its digest.
    let mut other_binary = binary.clone();
    other_binary.extend_from_slice(b"\nqslib deployment test\n");

    let connection = QSConnection::connect(&test_host(), tcp_port(), ConnectionType::TCP)
        .await
        .expect("Failed to connect");
    connection
        .authenticate_and_set_access_level(&test_password(), AccessLevel::Controller)
        .await
        .expect("Failed to elevate to Controller");
    let client = ServerClient::new(&test_host(), port, token.clone());
    let deployment = ServerDeployment {
        remote_path: "/data/qslib-server".into(),
        file_root: "/data/vendor/IS".into(),
        listen: format!("0.0.0.0:{port}").parse().unwrap(),
        token,
        token_name: "qs-monitor".into(),
        unauthenticated_observer: false,
        scpi_password: Some(test_password()),
        extra_args: vec!["--scpi-target".into(), "127.0.0.1:7000".into()],
        lock_owner: "qs-monitor integration-test".into(),
        reclaim_stale_lock: true,
        start_timeout: Duration::from_secs(20),
    };

    // A lock left by an earlier deployment under the same owner, with its
    // files, is reclaimed by the first deployment below and its files removed,
    // except the auth file backup, which may hold tokens it did not write.
    let stale = [
        "/data/qslib-server.qslib-upload-0deadbeef.gz",
        "/data/qslib-server.qslib-backup-0deadbeef",
        "/data/qslib-server.auth.toml.qslib-upload-0deadbeef",
        "/data/vendor/IS/.qslib-monitor-lockowner-0deadbeef",
    ];
    let kept = "/data/qslib-server.auth.toml.qslib-backup-0deadbeef";
    let mut plant = "mkdir -p /data/qslib-server.qslib-deploy.lock && \
         echo 'qs-monitor integration-test active 0deadbeef' > \
         /data/qslib-server.qslib-deploy.lock/owner"
        .to_string();
    for path in stale {
        plant.push_str(&format!(" && echo stale > {path}"));
    }
    plant.push_str(&format!(" && echo stale > {kept}"));
    exec_checked(&connection, &plant).await.unwrap();

    if probe_health(&client).await.unwrap().is_none() {
        let outcome = deployment
            .install_and_launch(&connection, &client, &binary, &sha256_hex(&binary), None)
            .await
            .expect("initial deployment failed");
        assert_eq!(outcome, DeployOutcome::Deployed);
    }

    for next in [&other_binary, &binary] {
        let prior = probe_health(&client)
            .await
            .unwrap()
            .expect("no server is running before replacement");
        assert!(prior.ready, "the running server is not ready");
        let sha256 = sha256_hex(next);
        assert_ne!(prior.executable_sha256, sha256);
        let outcome = deployment
            .install_and_launch(&connection, &client, next, &sha256, Some(&prior))
            .await
            .expect("replacement failed");
        assert_eq!(outcome, DeployOutcome::Deployed);
        let health = probe_health(&client).await.unwrap().unwrap();
        assert_eq!(health.executable_sha256, sha256);
    }

    let mut absent = ":".to_string();
    for path in stale {
        absent.push_str(&format!(" && [ ! -e {path} ]"));
    }
    exec_checked(&connection, &absent)
        .await
        .expect("files of the stale deployment were left behind");
    exec_checked(&connection, &format!("[ -e {kept} ] && rm -f {kept}"))
        .await
        .expect("the stale auth file backup was removed");

    // A server that runs but cannot be reached must not be replaced. Port 1
    // stands in for a server bound to an address the client cannot reach.
    let unreachable = ServerClient::new(&test_host(), 1, None);
    let error = deployment
        .install_and_launch(
            &connection,
            &unreachable,
            &other_binary,
            &sha256_hex(&other_binary),
            None,
        )
        .await
        .expect_err("an unreachable running server was replaced");
    assert!(error.to_string().contains("is unreachable"), "{error}");
    let health = probe_health(&client).await.unwrap().unwrap();
    assert_eq!(health.executable_sha256, sha256_hex(&binary));
    connection.close().await;
}

/// Held by the tests that start runs, since the instrument runs one at a time.
static RUN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Wait for the previous run's "experiment" log to close, as qslib does
/// before defining a protocol. The run title clears before the run's thread
/// deletes its protocol and its log, and a run started in between fails
/// with `LogExists`.
async fn wait_for_run_log_closed(conn: &QSConnection) {
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    loop {
        let logs = conn
            .send_command_bytes(b"LOGGer:LIST*".as_slice())
            .await
            .unwrap()
            .get_response()
            .await
            .unwrap()
            .unwrap()
            .to_string();
        if !logs.split_whitespace().any(|log| log == "experiment") {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the previous run's log stayed open"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Define a one-stage protocol of `cycles` cycles holding at 50 °C for
/// `hold_s` seconds, and start it as `run_name`, without collection.
async fn start_hold_run(conn: &QSConnection, run_name: &str, cycles: u32, hold_s: u32) {
    wait_for_run_log_closed(conn).await;
    let protocol = format!(
        "PROTOCOL -volume=50 -runmode=standard {run_name} <multiline.protocol>\n\
         \tSTAGE -repeat={cycles} 1 STAGE_1 <multiline.stage>\n\
         \t\tSTEP 1 <multiline.step>\n\
         \t\t\tRAMP 50 50 50 50 50 50\n\
         \t\t\tHOLD {hold_s}\n\
         \t\t</multiline.step>\n\
         \t</multiline.stage>\n\
         </multiline.protocol>"
    );
    conn.send_command_bytes(protocol.as_bytes())
        .await
        .unwrap()
        .get_response()
        .await
        .unwrap()
        .unwrap();
    let start = format!("RP -samplevolume=50 -runmode=standard {run_name} {run_name}");
    let mut reply = conn.send_command_bytes(start.as_bytes()).await.unwrap();
    assert!(matches!(
        reply.recv_initial().await.unwrap(),
        qslib::parser::MessageResponse::Next { .. }
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    loop {
        let status = RunStatusQuery
            .send(conn)
            .await
            .unwrap()
            .receive_response()
            .await
            .unwrap()
            .unwrap();
        if status.name == run_name && status.stage >= 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "run did not start: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn wait_for_no_run(conn: &QSConnection, timeout: Duration) {
    let deadline = std::time::Instant::now() + timeout;
    while conn.get_current_run_name().await.unwrap().is_some() {
        assert!(std::time::Instant::now() < deadline, "run did not end");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// `stop_current_run` returns once the stop is requested, while the run
/// finishes its current cycle.
#[tokio::test]
#[ignore]
async fn test_real_stop_returns_before_the_cycle_ends() {
    let _run = RUN_LOCK.lock().await;
    let conn = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;
    conn.set_access_level(AccessLevel::Controller)
        .await
        .unwrap();
    let run_name = format!("rsstop{}", std::process::id());
    start_hold_run(&conn, &run_name, 2, 300).await;

    let started = std::time::Instant::now();
    let stopped = conn.stop_current_run().await;
    let still_running = conn.get_current_run_name().await.unwrap();
    if !matches!(stopped, Ok(Ok(()))) || still_running.is_none() {
        let _ = conn.abort_current_run().await;
    }
    assert!(matches!(stopped, Ok(Ok(()))), "{stopped:?}");
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(still_running.as_deref(), Some(run_name.as_str()));
    wait_for_no_run(&conn, Duration::from_secs(700)).await;
}

/// `abort_current_run` ends a run and leaves no run flag behind.
#[tokio::test]
#[ignore]
async fn test_real_abort_current_run() {
    let _run = RUN_LOCK.lock().await;
    let conn = connect_authenticated(&test_host(), tcp_port(), ConnectionType::TCP).await;
    conn.set_access_level(AccessLevel::Controller)
        .await
        .unwrap();
    let run_name = format!("rsabort{}", std::process::id());
    start_hold_run(&conn, &run_name, 600, 1).await;

    let aborted = conn.abort_current_run().await;
    assert!(matches!(aborted, Ok(Ok(()))), "{aborted:?}");
    wait_for_no_run(&conn, Duration::from_secs(60)).await;
    let flags = conn
        .send_command_bytes(b"FLAG*".as_slice())
        .await
        .unwrap()
        .get_response()
        .await
        .unwrap()
        .unwrap()
        .to_string();
    assert!(!flags.to_lowercase().contains("runflag"), "{flags}");
}
