//! Contract tests for the unreleased v1 API and its single managed SCPI actor.

use std::io::{Cursor, Read};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Parser;
use futures::StreamExt;
use qslib_core::commands::AccessLevel;
use qslib_core::message_receiver::MsgRecv;
use qslib_server::{AppState, AuthPolicy, Config, InstrumentOperation, InstrumentResult, Role};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const TEST_BEARER: &str = "qslib-integration-token";

async fn spawn_http(state: AppState) -> SocketAddr {
    let app = qslib_server::build_router(state).layer(axum::middleware::from_fn(
        |mut request: axum::extract::Request, next: axum::middleware::Next| async move {
            request
                .headers_mut()
                .entry(axum::http::header::AUTHORIZATION)
                .or_insert(axum::http::HeaderValue::from_static(
                    "Bearer qslib-integration-token",
                ));
            next.run(request).await
        },
    ));
    spawn_router(app).await
}

async fn spawn_http_without_test_auth(state: AppState) -> SocketAddr {
    spawn_router(qslib_server::build_router(state)).await
}

async fn spawn_router(app: axum::Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    address
}

fn test_auth(role: Role) -> AuthPolicy {
    AuthPolicy::single_bearer_token("integration", TEST_BEARER, role).unwrap()
}

async fn spawn_fake_scpi(running: bool) -> (SocketAddr, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
    spawn_fake_scpi_with(FakeScpi {
        running,
        ..FakeScpi::default()
    })
    .await
}

#[derive(Default)]
struct ResponseGate {
    used: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl ResponseGate {
    async fn block_first_response(&self) {
        if !self.used.swap(true, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }

    async fn wait_until_entered(&self) {
        self.entered.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DisconnectAfter {
    ExperimentNew,
    ProtocolDefinition,
    RunStart,
    SystemRestart,
}

/// How the fake instrument behaves.
#[derive(Clone, Default)]
struct FakeScpi {
    /// Report a run named `active_run` as running.
    running: bool,
    /// Temperature messages sent after `POW ON`.
    temperature_burst_on_power: usize,
    power_gate: Option<Arc<ResponseGate>>,
    protocol_gate: Option<Arc<ResponseGate>>,
    compile_gate: Option<Arc<ResponseGate>>,
    /// Where `EXP:NEW` creates the working directory.
    experiments_root: Option<PathBuf>,
    break_protocol_install_in: Option<PathBuf>,
    disconnect_after: Option<DisconnectAfter>,
    /// Reply with an instrument error to commands starting with this text.
    reject_prefix: Option<&'static str>,
    /// Report the Error state once `AbortRun` has ended the run, as an
    /// instrument whose error count is above zero does.
    error_state_after_abort: bool,
}

async fn spawn_fake_scpi_with(
    options: FakeScpi,
) -> (SocketAddr, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
    let FakeScpi {
        running,
        temperature_burst_on_power,
        power_gate,
        protocol_gate,
        compile_gate,
        experiments_root,
        break_protocol_install_in,
        disconnect_after,
        reject_prefix,
        error_state_after_abort,
    } = options;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let commands = Arc::new(Mutex::new(Vec::new()));
    let recorded = commands.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let recorded = recorded.clone();
            let power_gate = power_gate.clone();
            let protocol_gate = protocol_gate.clone();
            let compile_gate = compile_gate.clone();
            let experiments_root = experiments_root.clone();
            let break_protocol_install_in = break_protocol_install_in.clone();
            tokio::spawn(async move {
                if socket
                    .write_all(b"READy -session=1 -product=Test -version=1.0 -build=1 -capabilities=Index\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let mut receiver = MsgRecv::new();
                let mut access_level = "Observer".to_string();
                let mut exclusive = false;
                let mut drawer_open = false;
                let mut paused = false;
                let mut stop_requested = false;
                let mut error_state = false;
                let mut current_run = running.then(|| "active_run".to_string());
                let mut buffer = [0_u8; 4096];
                loop {
                    let count = match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(count) => count,
                    };
                    receiver
                        .push_data(&buffer[..count])
                        .expect("fake SCPI frame exceeded the test limit");
                    loop {
                        let message = match receiver.try_get_msg() {
                            Ok(Some(message)) => message,
                            Ok(None) => break,
                            Err(error) => panic!("fake SCPI framing failed: {error}"),
                        };
                        let line = String::from_utf8_lossy(&message);
                        let line = line.trim_end_matches(['\r', '\n']);
                        let mut parts = line.splitn(2, ' ');
                        let first = parts.next().unwrap_or_default();
                        let (identifier, command) = if first.parse::<u32>().is_ok() {
                            (Some(first), parts.next().unwrap_or_default())
                        } else {
                            (None, line)
                        };
                        recorded.lock().unwrap().push(command.to_string());
                        if command.starts_with("StopRun ") {
                            // As on the instrument: NEXT now, OK only at the
                            // end of the cycle, which these tests never reach.
                            stop_requested = true;
                            let next = identifier
                                .map_or_else(|| "NEXT\n".to_string(), |id| format!("NEXT {id}\n"));
                            if socket.write_all(next.as_bytes()).await.is_err() {
                                return;
                            }
                            continue;
                        }
                        if command.starts_with("PROT ") || command.starts_with("PROTOCOL ") {
                            if let Some(gate) = &protocol_gate {
                                gate.block_first_response().await;
                            }
                            if let Some(root) = &break_protocol_install_in {
                                if let Ok(entries) = std::fs::read_dir(root) {
                                    for entry in entries.flatten() {
                                        if entry
                                            .file_name()
                                            .to_string_lossy()
                                            .starts_with(".qslib-protocol-")
                                        {
                                            let _ =
                                                std::fs::remove_file(entry.path().join("1.new"));
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        let body = if command == "ACC?" {
                            format!(
                                "-stealth=False -exclusive={} {}",
                                if exclusive { "True" } else { "False" },
                                access_level
                            )
                        } else if command.starts_with("TBC:ControlZones?") {
                            "6".to_string()
                        } else if command.starts_with("POW?") {
                            "ON".to_string()
                        } else if command.starts_with("BLOCK?") {
                            "ON 60".to_string()
                        } else if command.starts_with("LED:STATus?") {
                            "green on".to_string()
                        } else if command.eq_ignore_ascii_case("drawer?") {
                            if drawer_open {
                                "Open".to_string()
                            } else {
                                "Closed".to_string()
                            }
                        } else if command.eq_ignore_ascii_case("eng?") {
                            "Down".to_string()
                        } else if command.starts_with("RET ${RunTitle") {
                            if let Some(name) = &current_run {
                                let operation = if paused { "Pause" } else { "Hold" };
                                format!("{name} 1 1 1 1 1 1 Running {operation}")
                            } else if error_state {
                                "- -1 -1 -1 -1 -1 -1 Error".to_string()
                            } else {
                                "- -1 -1 -1 -1 -1 -1 Idle".to_string()
                            }
                        } else if command == "RET ${RunControl:--}" {
                            if stop_requested { "Stopped" } else { "-" }.to_string()
                        } else if command == "RET ${Protocol} ${SampleVolume} ${RunMode}" {
                            "exact_protocol 35 standard".to_string()
                        } else if command == "PROT? ${Protocol}" {
                            "<quote.reply>STAGE 1 STAGE_1 <multiline.stage>\n\tSTEP 1 <multiline.step>\n\t\tRAMP 25\n\t\tHOLD 60\n\t</multiline.step>\n</multiline.stage></quote.reply>".to_string()
                        } else if command == "REMainingTime?" {
                            "-".to_string()
                        } else if command == "ERRor?" {
                            "0".to_string()
                        } else if command == "LOGG:READ? Error" {
                            "<quote>\nError 1791905217.121 -severity=Warning -subsystem=TBC -id=0x8012 -text='Board1: test warning.' -data=0x00,0x00,0x00,0x01\n</quote>".to_string()
                        } else if command == "SYST:EXEC -verbose \"dmesg 2>&1\"" {
                            "<quote.reply>[    0.000000] test kernel line\n</quote.reply>"
                                .to_string()
                        } else if command.starts_with("RET $(DRAWER?)") {
                            "Closed Down off \"25 25 25 25 25 25\" \"25 25 25 25 25 25\" 30 \"-Zone1=25 -Zone2=25 -Zone3=25 -Zone4=25 -Zone5=25 -Zone6=25\" \"-Zone1=False -Zone2=False -Zone3=False -Zone4=False -Zone5=False -Zone6=False\" 31".to_string()
                        } else {
                            if command.starts_with("ACC ") {
                                access_level = command
                                    .split_whitespace()
                                    .last()
                                    .unwrap_or("Observer")
                                    .to_string();
                                exclusive =
                                    command.to_ascii_lowercase().contains("-exclusive=true");
                            } else if command == "OPEN" {
                                drawer_open = true;
                            } else if command == "CLOSE" {
                                drawer_open = false;
                            } else if command == "PAUSe" {
                                paused = true;
                            } else if command == "RESume" {
                                paused = false;
                            } else if command.starts_with("AbortRun ") {
                                current_run = None;
                                error_state = error_state_after_abort;
                            } else if command.starts_with("EXP:NEW ") {
                                if let (Some(root), Some(name)) =
                                    (experiments_root.as_ref(), command.split_whitespace().nth(1))
                                {
                                    let name = name.trim_matches('"');
                                    let _ = std::fs::create_dir_all(root.join(name));
                                }
                            } else if command.starts_with("RP ") {
                                current_run = command
                                    .split_whitespace()
                                    .next_back()
                                    .map(|name| name.trim_matches('"').to_string());
                            }
                            String::new()
                        };
                        let response = match identifier {
                            Some(id) if body.is_empty() => format!("OK {id}\n"),
                            Some(id) => format!("OK {id} {body}\n"),
                            None if body.is_empty() => "OK\n".to_string(),
                            None => format!("OK {body}\n"),
                        };
                        let disconnect = match disconnect_after {
                            Some(DisconnectAfter::ExperimentNew) => command.starts_with("EXP:NEW "),
                            Some(DisconnectAfter::ProtocolDefinition) => {
                                command.starts_with("PROT ") || command.starts_with("PROTOCOL ")
                            }
                            Some(DisconnectAfter::RunStart) => command.starts_with("RP "),
                            Some(DisconnectAfter::SystemRestart) => {
                                command.starts_with("SYST:EXEC \"setprop ctl.restart zygote")
                            }
                            None => false,
                        };
                        if disconnect {
                            return;
                        }
                        let response = match (identifier, reject_prefix) {
                            (Some(id), Some(prefix)) if command.starts_with(prefix) => {
                                format!("ERRor {id} [TestError] --> rejected by the test\n")
                            }
                            _ => response,
                        };
                        if command.starts_with("EXP:RUN") {
                            if let Some(gate) = &compile_gate {
                                let next = identifier.map_or_else(
                                    || "NEXT\n".to_string(),
                                    |id| format!("NEXT {id}\n"),
                                );
                                if socket.write_all(next.as_bytes()).await.is_err() {
                                    return;
                                }
                                gate.block_first_response().await;
                            }
                        }
                        if command == "POW ON" {
                            if temperature_burst_on_power > 0 {
                                // Seed event-time context for replay tests.
                                for message in [
                                    "MESSage Run 1700000000.0 Starting \"burst run\"\n",
                                    "MESSage Run 1700000000.1 Stage 2\n",
                                    "MESSage Run 1700000000.2 Cycle 7\n",
                                    "MESSage Run 1700000000.3 Step 3\n",
                                    "MESSage Run 1700000000.4 Ramping -zones=Zone1,Zone2,Zone3,Zone4,Zone5,Zone6 -targets=70,71,72,73,74,75 -rates=1.6,1.6,1.6,1.6,1.6,1.6\n",
                                    "MESSage Run 1700000000.5 Collected -run=\"burst run\" -stage=2 -cycle=7 -step=3 -point=1\n",
                                ] {
                                    if socket.write_all(message.as_bytes()).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            // Exceed the subscription buffer if the actor stops polling.
                            for index in 0..temperature_burst_on_power {
                                let message = format!(
                                    "MESSage Temperature {} -sample={}\n",
                                    1_700_000_000.0 + index as f64,
                                    20.0 + index as f64 / 100.0,
                                );
                                if socket.write_all(message.as_bytes()).await.is_err() {
                                    return;
                                }
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                        }
                        if command == "POW ON" {
                            if let Some(gate) = &power_gate {
                                gate.block_first_response().await;
                            }
                        }
                        if socket.write_all(response.as_bytes()).await.is_err() {
                            return;
                        }
                        if command.starts_with("QUIT") {
                            return;
                        }
                    }
                }
            });
        }
    });
    (address, connections, commands)
}

fn test_config(scpi_target: SocketAddr, file_root: PathBuf) -> Config {
    let mut config = Config::parse_from(["qslib-server"]);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.scpi_target = scpi_target;
    config.file_root = file_root;
    // Ignore the environment variables that clap reads.
    config.auth_config = None;
    config.scpi_password = None;
    config.max_access = AccessLevel::Administrator;
    config.allow_file_writes = true;
    config.allow_controls = true;
    config.max_tunnels = 4;
    config
}

fn experiment_package(protocol_name: &str, marker: &str) -> Vec<u8> {
    let protocol = format!(
        "<TCProtocol><ProtocolName>{protocol_name}</ProtocolName><SampleVolume>20</SampleVolume><RunMode>Standard</RunMode><TCStage><NumOfRepetitions>1</NumOfRepetitions><TCStep><CollectionFlag>0</CollectionFlag><Temperature>60</Temperature><HoldTime>10</HoldTime></TCStep></TCStage></TCProtocol>"
    );
    let qsl_protocol = format!(
        "<QSTCProtocol><QSLibProtocolCommand>PROTOCOL -volume=20 -runmode=standard {protocol_name} &lt;multiline.protocol&gt;\n\
         STAGE 1 STAGE_1 &lt;multiline.stage&gt;\n\
         STEP 1 &lt;multiline.step&gt;\n\
         RAMP 60\n\
         HOLD 10\n\
         &lt;/multiline.step&gt;\n\
         &lt;/multiline.stage&gt;\n\
         &lt;/multiline.protocol&gt;</QSLibProtocolCommand></QSTCProtocol>"
    );
    let cursor = std::io::Cursor::new(Vec::new());
    let mut archive = zip::ZipWriter::new(cursor);
    for (name, contents) in [
        ("apldbio/sds/experiment.xml", "<Experiment/>"),
        ("apldbio/sds/tcprotocol.xml", protocol.as_str()),
        ("apldbio/sds/qsl-tcprotocol.xml", qsl_protocol.as_str()),
        ("accepted-marker.txt", marker),
    ] {
        archive
            .start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        std::io::Write::write_all(&mut archive, contents.as_bytes()).unwrap();
    }
    archive.finish().unwrap().into_inner()
}

fn create_contexts(root: &std::path::Path) {
    for context in [
        "experiments",
        "runs",
        "logs",
        "templates",
        "calibrations",
        "public_run_complete",
        "private_run_complete",
    ] {
        std::fs::create_dir_all(root.join(context)).unwrap();
    }
}

fn qsl_protocol_xml(scpi: &str) -> String {
    let escaped = scpi
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    format!(
        "<QSTCProtocol><QSLibVerson>test</QSLibVerson>\
         <MachineConnection>host = &quot;instrument&quot;</MachineConnection>\
         <QSLibProtocolCommand>{escaped}</QSLibProtocolCommand></QSTCProtocol>"
    )
}

async fn setup(
    role: Role,
) -> (
    SocketAddr,
    tempfile::TempDir,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<String>>>,
) {
    setup_with_running(role, false).await
}

async fn setup_with_running(
    role: Role,
    running: bool,
) -> (
    SocketAddr,
    tempfile::TempDir,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<String>>>,
) {
    let server = setup_with(
        role,
        FakeScpi {
            running,
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    (
        server.address,
        server.root,
        server.connections,
        server.commands,
    )
}

struct TestServer {
    address: SocketAddr,
    root: tempfile::TempDir,
    state: AppState,
    connections: Arc<AtomicUsize>,
    commands: Arc<Mutex<Vec<String>>>,
}

/// Start a fake instrument and a server whose file contexts are in `root`,
/// with the test configuration changed by `configure`.
async fn setup_in(
    root: tempfile::TempDir,
    role: Role,
    fake: FakeScpi,
    configure: impl FnOnce(&mut Config),
) -> TestServer {
    create_contexts(root.path());
    let (scpi, connections, commands) = spawn_fake_scpi_with(fake).await;
    let mut config = test_config(scpi, root.path().to_path_buf());
    configure(&mut config);
    let state = AppState::new(&config, test_auth(role)).unwrap();
    let address = spawn_http(state.clone()).await;
    TestServer {
        address,
        root,
        state,
        connections,
        commands,
    }
}

async fn setup_with(role: Role, fake: FakeScpi, configure: impl FnOnce(&mut Config)) -> TestServer {
    setup_in(tempfile::tempdir().unwrap(), role, fake, configure).await
}

async fn wait_ready(address: SocketAddr) -> serde_json::Value {
    let client = reqwest::Client::new();
    for _ in 0..100 {
        let health: serde_json::Value = client
            .get(format!("http://{address}/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if health["ready"] == true {
            return health;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("managed actor did not become ready")
}

async fn wait_operation(
    client: &reqwest::Client,
    address: SocketAddr,
    initial: serde_json::Value,
) -> serde_json::Value {
    wait_operation_as(client, address, initial, TEST_BEARER).await
}

async fn wait_operation_as(
    client: &reqwest::Client,
    address: SocketAddr,
    initial: serde_json::Value,
    token: &str,
) -> serde_json::Value {
    let id = initial["id"].as_str().unwrap();
    for _ in 0..200 {
        let record: serde_json::Value = client
            .get(format!("http://{address}/api/v1/operations/{id}"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if matches!(
            record["state"].as_str(),
            Some("succeeded" | "failed" | "unknown")
        ) {
            return record;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("operation did not finish")
}

async fn setup_token_acl() -> (SocketAddr, tempfile::TempDir, AppState) {
    let (scpi, _connections, _commands) = spawn_fake_scpi(false).await;
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let auth_path = root.path().join("auth.toml");
    std::fs::write(
        &auth_path,
        format!(
            "unauthenticated_role = \"observer\"\n\n\
             [[tokens]]\nname = \"owner\"\nsha256 = \"{}\"\nrole = \"controller\"\n\n\
             [[tokens]]\nname = \"other\"\nsha256 = \"{}\"\nrole = \"observer\"\n\n\
             [[tokens]]\nname = \"admin\"\nsha256 = \"{}\"\nrole = \"administrator\"\n",
            qslib_server::sha256_hex(b"owner-token"),
            qslib_server::sha256_hex(b"other-token"),
            qslib_server::sha256_hex(b"admin-token"),
        ),
    )
    .unwrap();
    let auth = AuthPolicy::from_file(&auth_path).unwrap();
    let config = test_config(scpi, root.path().to_path_buf());
    let state = AppState::new(&config, auth).unwrap();
    let address = spawn_http_without_test_auth(state.clone()).await;
    (address, root, state)
}

#[tokio::test]
async fn health_uses_the_single_managed_connection() {
    let (address, _root, connections, commands) = setup(Role::Observer).await;
    let health = wait_ready(address).await;
    assert_eq!(health["name"], "qslib-server");
    assert_eq!(health["current_access"]["level"], "observer");
    for _ in 0..5 {
        reqwest::get(format!("http://{address}/health"))
            .await
            .unwrap();
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert!(commands.lock().unwrap().iter().any(|command| {
        command.starts_with("SUBS+")
            && command.contains("Temperature")
            && command.contains("Error")
            && command.contains("LEDStatus")
    }));
}

#[tokio::test]
async fn entry_document_advertises_links_and_policy_conditional_templates() {
    let (address, _root, _connections, _commands) = setup(Role::Controller).await;
    let client = reqwest::Client::new();
    let entry: serde_json::Value = client
        .get(format!("http://{address}/api/v1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(entry["api_version"], "v1");
    assert_eq!(entry["_links"].get("curies"), None);
    assert_eq!(entry["_links"]["self"]["href"], "/api/v1");
    assert_eq!(
        entry["_links"]["qs:capabilities"]["href"],
        "/api/v1/capabilities"
    );
    assert_eq!(entry["_links"]["qs:health"]["href"], "/health");
    assert_eq!(entry["_links"]["qs:run"]["href"], "/api/v1/runs/{name}");
    assert_eq!(entry["_links"]["qs:run"]["templated"], true);
    assert_eq!(
        entry["_links"]["qs:file"]["href"],
        "/api/v1/files/{context}/{+path}"
    );
    assert_eq!(entry["_links"].get("qs:scpi"), None);
    assert_eq!(entry["_links"].get("qs:scpi-tunnel"), None);

    let templates = entry["_templates"].as_object().unwrap();
    for key in [
        "set-power",
        "start-run",
        "run-action",
        "stage-package",
        "put-file",
        "delete-experiment",
        "delete-package",
    ] {
        assert_eq!(templates[key], serde_json::json!({}), "{key}");
    }
    assert_eq!(templates.get("raw-scpi"), None);
}

#[tokio::test]
async fn entry_document_advertises_raw_scpi_only_when_enabled() {
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(Role::Administrator, FakeScpi::default(), |config| {
        config.enable_raw_scpi = true;
        config.enable_scpi_tunnel = true;
    })
    .await;
    let entry: serde_json::Value = reqwest::get(format!("http://{address}/api/v1"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(entry["_links"]["qs:scpi"]["href"], "/api/v1/scpi");
    assert_eq!(
        entry["_links"]["qs:scpi-tunnel"]["href"],
        "/api/v1/scpi/tunnel"
    );
    assert_eq!(entry["_templates"]["raw-scpi"], serde_json::json!({}));
}

#[tokio::test]
async fn entry_document_templates_follow_role_and_policy() {
    let (observer_address, _root, _connections, _commands) = setup(Role::Observer).await;
    let client = reqwest::Client::new();
    let entry: serde_json::Value = client
        .get(format!("http://{observer_address}/api/v1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(entry.get("_templates"), None);
    assert_eq!(entry["_links"]["qs:runs"]["href"], "/api/v1/runs");

    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(Role::Controller, FakeScpi::default(), |config| {
        config.allow_controls = false;
    })
    .await;
    let entry: serde_json::Value = client
        .get(format!("http://{address}/api/v1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let templates = entry["_templates"].as_object().unwrap();
    assert_eq!(templates.get("start-run"), None);
    assert_eq!(templates.get("set-power"), None);
    assert_eq!(templates.get("restart"), None);
    assert_eq!(templates.get("replace-protocol"), None);
    assert!(templates.contains_key("put-file"));
    assert!(templates.contains_key("stage-package"));
    assert!(templates.contains_key("delete-package"));
    assert!(templates.contains_key("delete-experiment"));
}

async fn run_action(address: SocketAddr, action: &str) -> serde_json::Value {
    let client = reqwest::Client::new();
    let operation: serde_json::Value = client
        .post(format!(
            "http://{address}/api/v1/runs/active_run/actions/{action}"
        ))
        .header("Idempotency-Key", format!("test-{action}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_operation(&client, address, operation).await
}

#[tokio::test]
async fn stop_succeeds_once_the_instrument_shows_the_stop_requested() {
    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            running: true,
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;

    let stop = tokio::time::timeout(Duration::from_secs(10), run_action(address, "stop"))
        .await
        .expect("stop waited for the run to end");
    assert_eq!(stop["state"], "succeeded", "{stop:#}");
    let commands = commands.lock().unwrap();
    assert!(commands
        .iter()
        .any(|command| command == "StopRun active_run"));
    assert!(commands
        .iter()
        .any(|command| command == "RET ${RunControl:--}"));
}

#[tokio::test]
async fn abort_succeeds_when_the_instrument_is_left_in_the_error_state() {
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            running: true,
            error_state_after_abort: true,
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;

    let abort = run_action(address, "abort").await;
    assert_eq!(abort["state"], "succeeded", "{abort:#}");
}

#[tokio::test]
async fn capabilities_and_status_follow_the_v1_contract() {
    let (address, _root, _connections, _commands) = setup(Role::Observer).await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let capabilities: serde_json::Value = client
        .get(format!("http://{address}/api/v1/capabilities"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(capabilities["api_version"], "v1");
    assert_eq!(capabilities["sse"], true);
    assert_eq!(capabilities["sse_cursor_format"], "epoch-sequence");
    assert_eq!(capabilities["sse_event_context"], true);
    assert_eq!(capabilities["sse_initial_snapshot"], true);
    assert_eq!(capabilities["raw_scpi"], false);
    assert!(capabilities["resources"]
        .as_array()
        .unwrap()
        .iter()
        .any(|resource| resource == "archives"));
    assert_eq!(
        capabilities["_links"]["self"]["href"],
        "/api/v1/capabilities"
    );
    assert_eq!(capabilities["_links"]["index"]["href"], "/api/v1");
    let roots = capabilities["file_context_roots"].as_array().unwrap();
    assert!(roots.iter().any(|entry| entry["context"] == "experiments"));
    assert!(roots.windows(2).all(|pair| {
        pair[0]["root"].as_str().unwrap().len() >= pair[1]["root"].as_str().unwrap().len()
    }));

    let response = client
        .get(format!("http://{address}/api/v1/instrument/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(response.headers().contains_key("x-request-id"));
    let status: serde_json::Value = response.json().await.unwrap();
    assert_eq!(status["zone_count"], 6);
    assert_eq!(status["run"]["state"], "Idle");
    assert_eq!(status["error_count"], 0);
    assert_eq!(status["fatal_errors"], serde_json::json!([]));
    assert_eq!(
        status["_links"]["qs:instrument-errors"]["href"],
        "/api/v1/instrument/errors{?limit}"
    );

    let errors: serde_json::Value = client
        .get(format!("http://{address}/api/v1/instrument/errors"))
        .query(&[("limit", "1")])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(errors["errors"].as_array().unwrap().len(), 1);
    assert_eq!(errors["errors"][0]["severity"], "Warning");
    assert_eq!(errors["errors"][0]["id"], "0x8012");
    assert_eq!(errors["errors"][0]["text"], "Board1: test warning.");

    let kernel: serde_json::Value = client
        .get(format!(
            "http://{address}/api/v1/instrument/system-logs/kernel"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(kernel["name"], "kernel");
    assert_eq!(kernel["text"], "[    0.000000] test kernel line\n");
    let unknown = client
        .get(format!(
            "http://{address}/api/v1/instrument/system-logs/other"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(
        status["_links"]["self"]["href"],
        "/api/v1/instrument/status"
    );
    assert_eq!(status["_links"]["qs:events"]["href"], "/api/v1/events");
    assert_eq!(status["_links"].get("qs:current-run"), None);
    assert_eq!(status.get("_templates"), None);

    let health: serde_json::Value = client
        .get(format!("http://{address}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["_links"]["self"]["href"], "/health");
    assert_eq!(health["_links"]["index"]["href"], "/api/v1");

    let current: serde_json::Value = client
        .get(format!("http://{address}/api/v1/runs/current"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(current["state"], "Idle");
    assert_eq!(current["_links"]["self"]["href"], "/api/v1/runs/current");
    assert_eq!(
        current["_links"]["qs:current-protocol"]["href"],
        "/api/v1/runs/current/protocol"
    );
    assert_eq!(current["_links"].get("qs:run"), None);
    assert_eq!(current.get("_templates"), None);
}

#[tokio::test]
async fn experiment_and_run_representations_carry_conditional_affordances() {
    let (address, _root, _connections, _commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    let client = reqwest::Client::new();

    let staged = client
        .put(format!(
            "http://{address}/api/v1/experiments/hal%20demo/package"
        ))
        .header("Content-Type", "application/zip")
        .body(experiment_package("hal_protocol", "hal"))
        .send()
        .await
        .unwrap();
    assert_eq!(staged.status(), 201);
    assert_eq!(
        staged.headers()["location"].to_str().unwrap(),
        "/api/v1/experiments/hal%20demo/package"
    );
    let staged: serde_json::Value = staged.json().await.unwrap();
    assert_eq!(
        staged["_links"]["self"]["href"],
        "/api/v1/experiments/hal%20demo/package"
    );

    let experiment: serde_json::Value = client
        .get(format!("http://{address}/api/v1/experiments/hal%20demo"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(experiment["working"], false);
    assert_eq!(
        experiment["_links"]["self"]["href"],
        "/api/v1/experiments/hal%20demo"
    );
    assert_eq!(
        experiment["_links"]["qs:experiment-package"]["href"],
        "/api/v1/experiments/hal%20demo/package"
    );
    assert_eq!(experiment["_links"].get("qs:run"), None);
    assert_eq!(experiment.get("_templates"), None);

    let experiments: serde_json::Value = client
        .get(format!("http://{address}/api/v1/experiments"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(experiments["staged"]
        .as_array()
        .unwrap()
        .iter()
        .any(|name| name == "hal demo"));
    assert_eq!(
        experiments["_links"]["qs:experiment"]["href"],
        "/api/v1/experiments/{name}"
    );
    assert_eq!(experiments["_links"]["qs:experiment"]["templated"], true);

    let runs: serde_json::Value = client
        .get(format!("http://{address}/api/v1/runs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runs["location"], "working");
    assert_eq!(
        runs["_links"]["self"]["href"],
        "/api/v1/runs?location=working"
    );
    assert_eq!(
        runs["_links"]["alternate"]["href"],
        "/api/v1/runs?location=completed"
    );
    assert_eq!(runs.get("_templates"), None);
    assert_eq!(
        runs["_links"]["qs:run-preflight"]["href"],
        "/api/v1/runs/preflight{?experiment,overwrite}"
    );
}

#[tokio::test]
async fn run_and_experiment_routes_reject_encoded_unsafe_names() {
    let (address, _root, _connections, _commands) = setup(Role::Administrator).await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let unsafe_name = "bad%5Cname";

    let requests = [
        client.get(format!("http://{address}/api/v1/experiments/{unsafe_name}")),
        client.get(format!("http://{address}/api/v1/runs/{unsafe_name}")),
        client.post(format!(
            "http://{address}/api/v1/runs/{unsafe_name}/actions/compile"
        )),
        client.get(format!("http://{address}/api/v1/runs/{unsafe_name}/eds")),
        client
            .put(format!(
                "http://{address}/api/v1/runs/{unsafe_name}/protocol"
            ))
            .json(&serde_json::json!({
                "scpi": "STAGE 1 STAGE_1\n",
                "tcprotocol_xml": "<TCProtocol/>",
                "qsl_tcprotocol_xml": qsl_protocol_xml("STAGE 1 STAGE_1\n"),
            })),
    ];
    for request in requests {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], "invalid_input");
    }

    // Use raw HTTP so the client cannot normalize the encoded dot segment.
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            format!(
                "GET /api/v1/experiments/%2E%2E HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8(response).unwrap();
    assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
}

#[tokio::test]
async fn current_protocol_is_read_from_managed_scpi_not_tcprotocol_xml() {
    let (address, root, _connections, commands) = setup_with_running(Role::Observer, true).await;
    wait_ready(address).await;
    let display_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&display_dir).unwrap();
    std::fs::write(
        display_dir.join("tcprotocol.xml"),
        "<TCProtocol><ProtocolName>wrong_display_protocol</ProtocolName></TCProtocol>",
    )
    .unwrap();

    let response = reqwest::get(format!("http://{address}/api/v1/runs/current/protocol"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let protocol: serde_json::Value = response.json().await.unwrap();
    assert_eq!(protocol["name"], "exact_protocol");
    assert_eq!(protocol["sample_volume"], 35.0);
    assert_eq!(protocol["run_mode"], "standard");
    let definition = qslib_core::protocol_validation::ProtocolDefinition::new(
        protocol["scpi"].as_str().unwrap().to_owned(),
    )
    .unwrap();
    assert_eq!(definition.settings().name, "exact_protocol");
    assert!(protocol["scpi"]
        .as_str()
        .unwrap()
        .contains("STAGE 1 STAGE_1"));
    assert!(!protocol["scpi"]
        .as_str()
        .unwrap()
        .contains("wrong_display_protocol"));

    let commands = commands.lock().unwrap();
    assert!(commands
        .iter()
        .any(|command| command == "RET ${Protocol} ${SampleVolume} ${RunMode}"));
    assert!(commands
        .iter()
        .any(|command| command == "PROT? ${Protocol}"));
}

#[tokio::test]
async fn named_protocol_get_remains_compatible_with_older_monitors() {
    let (address, root, _connections, commands) = setup_with_running(Role::Observer, true).await;
    wait_ready(address).await;
    let display_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&display_dir).unwrap();
    let display = "<TCProtocol><ProtocolName>legacy_monitor_protocol</ProtocolName></TCProtocol>";
    std::fs::write(display_dir.join("tcprotocol.xml"), display).unwrap();
    commands.lock().unwrap().clear();

    let response = reqwest::get(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()[reqwest::header::CONTENT_TYPE],
        "application/xml"
    );
    assert_eq!(response.text().await.unwrap(), display);
    assert!(commands
        .lock()
        .unwrap()
        .iter()
        .all(|command| command != "PROT? ${Protocol}"
            && command != "RET ${Protocol} ${SampleVolume} ${RunMode}"));
}

#[tokio::test]
async fn protocol_update_sends_exact_scpi_and_stores_display_xml_separately() {
    let (address, root, _connections, commands) = setup_with_running(Role::Controller, true).await;
    wait_ready(address).await;
    let run_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&run_dir).unwrap();
    let scpi = "PROT -volume=12 -runmode=fast exact_update <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                HOLD 10\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>";
    let display = r#"<TCProtocol><ProtocolName>display_only</ProtocolName><CollectionProfile><CollectionCondition><FilterSet Emission="mm4" Excitation="xquant"/></CollectionCondition></CollectionProfile></TCProtocol>"#;
    let qsl = qsl_protocol_xml(scpi);

    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": scpi,
            "tcprotocol_xml": display,
            "qsl_tcprotocol_xml": qsl,
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(
        std::fs::read_to_string(run_dir.join("tcprotocol.xml")).unwrap(),
        display
    );
    assert_eq!(
        std::fs::read_to_string(run_dir.join("qsl-tcprotocol.xml")).unwrap(),
        qsl
    );
    assert!(commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command == scpi));

    let command_count = commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| command.as_str() == scpi)
        .count();
    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": scpi,
            "tcprotocol_xml": display,
            "qsl_tcprotocol_xml": qsl_protocol_xml(&format!("{scpi}\n")),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(
        commands
            .lock()
            .unwrap()
            .iter()
            .filter(|command| command.as_str() == scpi)
            .count(),
        command_count
    );

    let other_dir = root.path().join("experiments/other_run/apldbio/sds");
    std::fs::create_dir_all(&other_dir).unwrap();
    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/other_run/protocol"))
        .json(&serde_json::json!({
            "scpi": scpi,
            "tcprotocol_xml": display,
            "qsl_tcprotocol_xml": qsl,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let error: serde_json::Value = response.json().await.unwrap();
    assert_eq!(error["error"]["code"], "not_running");
    assert_eq!(error["error"]["details"]["requested"], "other_run");
    assert_eq!(error["error"]["details"]["current"]["name"], "active_run");
}

#[tokio::test]
async fn file_put_waits_for_a_live_protocol_transaction() {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let run_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&run_dir).unwrap();
    std::fs::write(run_dir.join("tcprotocol.xml"), "old display").unwrap();
    std::fs::write(run_dir.join("qsl-tcprotocol.xml"), "old exact").unwrap();
    let gate = Arc::new(ResponseGate::default());
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            running: true,
            protocol_gate: Some(gate.clone()),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;

    let scpi = "PROT replacement <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                HOLD 10\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>"
        .to_string();
    let qsl = qsl_protocol_xml(&scpi);
    let protocol_update = tokio::spawn({
        let scpi = scpi.clone();
        let qsl = qsl.clone();
        async move {
            reqwest::Client::new()
                .put(format!(
                    "http://{address}/api/v1/runs/active_run/protocol"
                ))
                .json(&serde_json::json!({
                    "scpi": scpi,
                    "tcprotocol_xml": "<TCProtocol><ProtocolName>transaction</ProtocolName></TCProtocol>",
                    "qsl_tcprotocol_xml": qsl,
                }))
                .send()
                .await
                .unwrap()
        }
    });
    tokio::time::timeout(Duration::from_secs(2), gate.wait_until_entered())
        .await
        .expect("protocol update did not reach InstrumentServer");

    let file_put = tokio::spawn(async move {
        reqwest::Client::new()
            .put(format!(
                "http://{address}/api/v1/files/experiments/active_run/apldbio/sds/tcprotocol.xml"
            ))
            .body("generic file update")
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !file_put.is_finished(),
        "generic PUT bypassed the protocol transaction"
    );

    gate.release();
    assert_eq!(protocol_update.await.unwrap().status(), 200);
    assert_eq!(file_put.await.unwrap().status(), 200);
    assert_eq!(
        std::fs::read_to_string(run_dir.join("tcprotocol.xml")).unwrap(),
        "generic file update"
    );
    assert_eq!(
        std::fs::read_to_string(run_dir.join("qsl-tcprotocol.xml")).unwrap(),
        qsl
    );
}

#[tokio::test]
async fn queued_filesystem_operations_do_not_invert_the_actor_mutex() {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let run_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&run_dir).unwrap();
    std::fs::write(run_dir.join("tcprotocol.xml"), "old display").unwrap();
    std::fs::write(run_dir.join("qsl-tcprotocol.xml"), "old exact").unwrap();

    let gate = Arc::new(ResponseGate::default());
    let TestServer {
        address,
        root,
        state,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            running: true,
            power_gate: Some(gate.clone()),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;

    let client = reqwest::Client::new();
    let power = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .put(format!("http://{address}/api/v1/instrument/power"))
                .json(&serde_json::json!({"enabled": true}))
                .send()
                .await
                .unwrap()
        }
    });
    gate.wait_until_entered().await;

    let compile = state
        .service
        .enqueue(InstrumentOperation::Compile {
            name: "missing".to_string(),
            experiments_root: root.path().join("experiments"),
            completed_root: root.path().join("public_run_complete"),
        })
        .unwrap();

    let scpi = "PROT replacement <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                HOLD 10\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>"
        .to_string();
    let qsl = qsl_protocol_xml(&scpi);
    let protocol_update = tokio::spawn({
        let client = client.clone();
        let scpi = scpi.clone();
        let qsl = qsl.clone();
        async move {
            client
                .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
                .json(&serde_json::json!({
                    "scpi": scpi,
                    "tcprotocol_xml": "<TCProtocol/>",
                    "qsl_tcprotocol_xml": qsl,
                }))
                .send()
                .await
                .unwrap()
        }
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        while state.service.queue_depth() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("filesystem operations were not queued in order");
    gate.release();

    let (power, compile, protocol_update) = tokio::time::timeout(Duration::from_secs(2), async {
        (
            power.await.unwrap(),
            compile.response.await.unwrap(),
            protocol_update.await.unwrap(),
        )
    })
    .await
    .expect("queued filesystem operations deadlocked");

    assert_eq!(power.status(), 204);
    assert_eq!(compile.unwrap_err().code, "run_not_found");
    assert_eq!(protocol_update.status(), 200);
    assert_eq!(
        std::fs::read_to_string(run_dir.join("qsl-tcprotocol.xml")).unwrap(),
        qsl
    );
}

#[tokio::test]
async fn protocol_update_restores_files_when_installation_fails_after_scpi() {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let run_dir = root.path().join("experiments/active_run/apldbio/sds");
    std::fs::create_dir_all(&run_dir).unwrap();
    std::fs::write(run_dir.join("tcprotocol.xml"), "old display").unwrap();
    std::fs::write(run_dir.join("qsl-tcprotocol.xml"), "old exact").unwrap();
    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            running: true,
            break_protocol_install_in: Some(run_dir.clone()),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let scpi = "PROT replacement <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                HOLD 10\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>";
    let qsl = qsl_protocol_xml(scpi);

    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": scpi,
            "tcprotocol_xml": "<TCProtocol/>",
            "qsl_tcprotocol_xml": qsl,
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 500);
    let error: serde_json::Value = response.json().await.unwrap();
    assert_eq!(error["error"]["outcome"], "unknown");
    assert_eq!(error["error"]["details"]["filesystem_restored"], true);
    assert_eq!(
        std::fs::read_to_string(run_dir.join("tcprotocol.xml")).unwrap(),
        "old display"
    );
    assert_eq!(
        std::fs::read_to_string(run_dir.join("qsl-tcprotocol.xml")).unwrap(),
        "old exact"
    );
    assert!(commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command == scpi));
}

#[tokio::test]
async fn protocol_update_rejects_commands_outside_the_standard_grammar() {
    let (address, root, _connections, commands) = setup_with_running(Role::Controller, true).await;
    wait_ready(address).await;
    std::fs::create_dir_all(root.path().join("experiments/active_run/apldbio/sds")).unwrap();
    commands.lock().unwrap().clear();

    let unsafe_scpi = "PROT unsafe <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                :SYST:EXEC \"touch /tmp/qslib-protocol-injection\"\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>";
    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": unsafe_scpi,
            "tcprotocol_xml": "<TCProtocol/>",
            "qsl_tcprotocol_xml": qsl_protocol_xml(unsafe_scpi),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 400);
    assert!(!commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command.contains("SYST:EXEC")));
}

#[tokio::test]
async fn protocol_names_the_instrument_cannot_run_are_rejected() {
    let (address, root, _connections, commands) = setup_with_running(Role::Controller, true).await;
    wait_ready(address).await;
    std::fs::create_dir_all(root.path().join("experiments/active_run/apldbio/sds")).unwrap();
    commands.lock().unwrap().clear();
    let client = reqwest::Client::new();

    let package = client
        .put(format!(
            "http://{address}/api/v1/experiments/spaced/package"
        ))
        .header("Content-Type", "application/zip")
        .body(experiment_package("\"my protocol\"", "spaced"))
        .send()
        .await
        .unwrap();
    assert_eq!(package.status(), 400);
    let body: serde_json::Value = package.json().await.unwrap();
    assert_eq!(body["error"]["code"], "invalid_input");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("letters, digits, '_' and '-'"));

    let scpi = "PROT \"my protocol\" <multiline.protocol>\n\
        STAGE 1 STAGE_1 <multiline.stage>\n\
            STEP 1 <multiline.step>\n\
                RAMP 60\n\
                HOLD 10\n\
            </multiline.step>\n\
        </multiline.stage>\n\
    </multiline.protocol>";
    let update = client
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": scpi,
            "tcprotocol_xml": "<TCProtocol/>",
            "qsl_tcprotocol_xml": qsl_protocol_xml(scpi),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(update.status(), 400);
    let body: serde_json::Value = update.json().await.unwrap();
    assert_eq!(body["error"]["code"], "invalid_input");

    assert!(!commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command.starts_with("PROT") || command.starts_with("RP ")));
}

#[tokio::test]
async fn protocol_update_requires_file_write_policy_as_well_as_controls() {
    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            running: true,
            ..FakeScpi::default()
        },
        |config| {
            config.allow_file_writes = false;
        },
    )
    .await;
    wait_ready(address).await;
    commands.lock().unwrap().clear();

    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/runs/active_run/protocol"))
        .json(&serde_json::json!({
            "scpi": "PROT exact <multiline.protocol></multiline.protocol>",
            "tcprotocol_xml": "<TCProtocol/>",
            "qsl_tcprotocol_xml": qsl_protocol_xml(
                "PROT exact <multiline.protocol></multiline.protocol>"
            ),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "forbidden");
    assert!(commands
        .lock()
        .unwrap()
        .iter()
        .all(|command| !command.starts_with("PROT ")));
}

#[tokio::test]
async fn controller_transaction_restores_observer_on_the_managed_connection() {
    let (address, _root, connections, commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    let response = reqwest::Client::new()
        .put(format!("http://{address}/api/v1/instrument/power"))
        .json(&serde_json::json!({"enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);

    let health: serde_json::Value = reqwest::get(format!("http://{address}/health"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["current_access"]["level"], "observer");
    assert_eq!(connections.load(Ordering::SeqCst), 1);

    let commands = commands.lock().unwrap();
    let controller = commands
        .iter()
        .position(|command| command.ends_with(" Controller"))
        .expect("Controller elevation was not submitted");
    let power = commands
        .iter()
        .position(|command| command == "POW ON")
        .expect("power command was not submitted");
    let observer = commands
        .iter()
        .enumerate()
        .skip(power + 1)
        .find(|(_, command)| command.ends_with(" Observer"))
        .map(|(index, _)| index)
        .expect("Observer restoration was not submitted");
    assert!(controller < power && power < observer);
}

#[tokio::test]
async fn shutdown_waits_for_an_active_controller_transaction() {
    let gate = Arc::new(ResponseGate::default());
    let TestServer {
        address,
        root: _root,
        state,
        commands,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            power_gate: Some(gate.clone()),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    commands.lock().unwrap().clear();

    let operation = state
        .service
        .enqueue(InstrumentOperation::SetPower(true))
        .unwrap();
    operation.started.await.unwrap();
    gate.wait_until_entered().await;

    let service = state.service.clone();
    let shutdown = tokio::spawn(async move {
        service.shutdown().await;
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!shutdown.is_finished());

    gate.release();
    assert!(matches!(
        operation.response.await.unwrap().unwrap(),
        InstrumentResult::Unit
    ));
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .expect("service did not finish shutdown")
        .unwrap();

    let commands = commands.lock().unwrap();
    let power = commands
        .iter()
        .position(|command| command == "POW ON")
        .unwrap();
    let observer = commands
        .iter()
        .enumerate()
        .skip(power + 1)
        .find(|(_, command)| command.ends_with(" Observer"))
        .map(|(index, _)| index)
        .expect("shutdown skipped Observer restoration");
    assert!(power < observer);
}

#[tokio::test]
async fn contextual_files_support_ranges_etags_head_and_atomic_put() {
    let (address, root, _connections, _commands) = setup(Role::Controller).await;
    let content = b"0123456789abcdef";
    std::fs::write(root.path().join("logs/data.bin"), content).unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://{address}/api/v1/files/logs/data.bin");

    let response = client
        .get(&url)
        .header("Range", "bytes=4-9")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert!(response.headers().contains_key("etag"));
    let current_etag = response.headers()["etag"].clone();
    assert_eq!(&response.bytes().await.unwrap()[..], b"456789");

    let response = client
        .get(&url)
        .header("Range", "bytes=10-")
        .header("If-Range", current_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(&response.bytes().await.unwrap()[..], b"abcdef");
    let response = client
        .get(&url)
        .header("Range", "bytes=10-")
        .header("If-Range", "\"16-0\"")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(&response.bytes().await.unwrap()[..], content);

    let response = client.head(&url).send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-length"].to_str().unwrap(),
        content.len().to_string()
    );

    let replacement = b"replacement";
    let response = client
        .put(&url)
        .body(replacement.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        std::fs::read(root.path().join("logs/data.bin")).unwrap(),
        replacement
    );

    let created = client
        .put(format!("http://{address}/api/v1/files/logs/new bin.dat"))
        .body("new")
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert_eq!(
        created.headers()["location"].to_str().unwrap(),
        "/api/v1/files/logs/new%20bin.dat"
    );
    assert_eq!(response.status(), 200);
    assert!(!response.headers().contains_key("location"));
}

#[tokio::test]
async fn directory_listings_carry_envelope_links_only() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    std::fs::create_dir_all(root.path().join("logs/sub dir")).unwrap();
    std::fs::write(root.path().join("logs/sub dir/data.bin"), b"x").unwrap();
    let client = reqwest::Client::new();

    let listing: serde_json::Value = client
        .get(format!(
            "http://{address}/api/v1/directories/logs/sub%20dir"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listing["_links"]["self"]["href"],
        "/api/v1/directories/logs/sub%20dir"
    );
    assert_eq!(
        listing["_links"]["qs:archive"]["href"],
        "/api/v1/archives/logs/sub%20dir"
    );
    assert_eq!(
        listing["_links"]["qs:file"]["href"],
        "/api/v1/files/logs/sub%20dir/{+path}"
    );
    assert_eq!(listing["_links"]["qs:file"]["templated"], true);
    let entries = listing["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["path"], "data.bin");
    assert_eq!(entries[0].get("_links"), None);

    let listing: serde_json::Value = client
        .get(format!("http://{address}/api/v1/directories/logs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listing["_links"]["self"]["href"],
        "/api/v1/directories/logs"
    );
    assert_eq!(
        listing["_links"]["qs:file"]["href"],
        "/api/v1/files/logs/{+path}"
    );
}

#[tokio::test]
async fn listing_a_file_gives_that_file_alone() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    let logs = root.path().join("logs");
    std::fs::create_dir_all(logs.join("data.bin.d")).unwrap();
    std::fs::write(logs.join("data.bin"), b"xyz").unwrap();
    std::fs::write(logs.join("data.bin.d/data.bin"), b"nested").unwrap();
    std::fs::write(logs.join(".attributes"), "[data.bin]\nstate = done\n").unwrap();
    std::fs::write(logs.join(".hidden"), b"x").unwrap();
    let client = reqwest::Client::new();

    for recursive in ["false", "true"] {
        let listing: serde_json::Value = client
            .get(format!(
                "http://{address}/api/v1/directories/logs/data.bin?recursive={recursive}"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let entries = listing["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1, "recursive={recursive}");
        assert_eq!(entries[0]["path"], "");
        assert_eq!(entries[0]["type"], "file");
        assert_eq!(entries[0]["size"], 3);
        assert_eq!(entries[0]["attributes"]["state"], "done");
    }

    let hidden: serde_json::Value = client
        .get(format!("http://{address}/api/v1/directories/logs/.hidden"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hidden["entries"], serde_json::json!([]));

    let archive = client
        .get(format!("http://{address}/api/v1/archives/logs/data.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 400);
}

#[cfg(unix)]
#[tokio::test]
async fn physical_archives_match_instrumentserver_file_walk_semantics() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    let archive_root = root.path().join("logs/snapshot");
    std::fs::create_dir_all(archive_root.join("nested")).unwrap();
    std::fs::create_dir_all(archive_root.join(".dotdir")).unwrap();

    let attributes = b"[hidden.txt]\nhidden=true\n";
    let shadows = b"logs:shadow-source\n";
    for (path, contents) in [
        ("plain.txt", b"plain".as_slice()),
        ("hidden.txt", b"hidden".as_slice()),
        (".dotfile", b"dot".as_slice()),
        (".attributes", attributes.as_slice()),
        (".shadows", shadows.as_slice()),
        ("nested/inside.bin", b"nested".as_slice()),
        (".dotdir/inside.txt", b"dotdir".as_slice()),
    ] {
        std::fs::write(archive_root.join(path), contents).unwrap();
    }
    std::fs::create_dir_all(root.path().join("logs/shadow-source")).unwrap();
    std::fs::write(
        root.path().join("logs/shadow-source/injected.txt"),
        b"not physical",
    )
    .unwrap();

    std::os::unix::fs::symlink("nested", archive_root.join("nested-link")).unwrap();
    std::os::unix::fs::symlink("plain.txt", archive_root.join("plain-link.txt")).unwrap();
    let outside_directory = tempfile::tempdir().unwrap();
    std::fs::write(outside_directory.path().join("outside.txt"), b"outside").unwrap();
    std::os::unix::fs::symlink(outside_directory.path(), archive_root.join("outside-link"))
        .unwrap();

    let response = reqwest::get(format!("http://{address}/api/v1/archives/logs/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-type"].to_str().unwrap(),
        "application/zip"
    );
    // The archive is sent while it is built, so its length is not known.
    assert!(!response.headers().contains_key("content-length"));
    let bytes = response.bytes().await.unwrap();

    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    let mut entries = std::collections::BTreeMap::new();
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).unwrap();
        assert!(!entry.is_dir());
        let name = entry.name().unwrap().to_string();
        let mut contents = Vec::new();
        entry.read_to_end(&mut contents).unwrap();
        entries.insert(name, contents);
    }
    assert_eq!(
        entries,
        std::collections::BTreeMap::from([
            (".attributes".to_string(), attributes.to_vec()),
            (".dotdir/inside.txt".to_string(), b"dotdir".to_vec()),
            (".dotfile".to_string(), b"dot".to_vec()),
            (".shadows".to_string(), shadows.to_vec()),
            ("hidden.txt".to_string(), b"hidden".to_vec()),
            ("nested/inside.bin".to_string(), b"nested".to_vec()),
            ("plain-link.txt".to_string(), b"plain".to_vec()),
            ("plain.txt".to_string(), b"plain".to_vec()),
        ])
    );

    let unsafe_root = root.path().join("logs/unsafe");
    std::fs::create_dir(&unsafe_root).unwrap();
    std::os::unix::fs::symlink(
        outside_directory.path().join("outside.txt"),
        unsafe_root.join("escape.txt"),
    )
    .unwrap();
    let response = reqwest::get(format!("http://{address}/api/v1/archives/logs/unsafe"))
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
}

#[tokio::test]
async fn archive_exclude_parameter_leaves_out_matching_paths() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    let archive_root = root.path().join("experiments/running");
    for path in [
        "apldbio/sds/messages.log",
        "apldbio/sds/images/S01_C001.tiff",
        "apldbio/sds/images/S01_C002.tiff",
    ] {
        let path = archive_root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"data").unwrap();
    }

    let response = reqwest::get(format!(
        "http://{address}/api/v1/archives/experiments/running?exclude=apldbio%2Fsds%2Fimages"
    ))
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    let bytes = response.bytes().await.unwrap();
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    let names: Vec<String> = (0..archive.len())
        .map(|index| archive.by_index(index).unwrap().name().unwrap().to_string())
        .collect();
    assert_eq!(names, ["apldbio/sds/messages.log"]);

    let response = reqwest::get(format!(
        "http://{address}/api/v1/archives/experiments/running?exclude=..%2Fother"
    ))
    .await
    .unwrap();
    assert_eq!(response.status(), 403);
}

fn archive_members(bytes: &[u8]) -> Vec<(String, zip::CompressionMethod, Vec<u8>)> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
    (0..archive.len())
        .map(|index| {
            let mut entry = archive.by_index(index).unwrap();
            let mut contents = Vec::new();
            entry.read_to_end(&mut contents).unwrap();
            (
                entry.name().unwrap().to_string(),
                entry.compression(),
                contents,
            )
        })
        .collect()
}

#[cfg(unix)]
#[tokio::test]
async fn file_archive_holds_the_listed_files_and_leaves_out_missing_ones() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    let run = root.path().join("experiments/run");
    for path in [
        "apldbio/sds/messages.log",
        "apldbio/sds/.hidden",
        "apldbio/sds/images/S01_C001.tiff",
        "other.txt",
    ] {
        let path = run.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, path.file_name().unwrap().as_encoded_bytes()).unwrap();
    }
    let entry: serde_json::Value = reqwest::get(format!("http://{address}/api/v1"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        entry["_links"]["qs:archive-files"]["href"],
        "/api/v1/archives/{context}"
    );

    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://{address}/api/v1/archives/experiments"))
        .json(&serde_json::json!({"paths": [
            "run/apldbio/sds/images/S01_C001.tiff",
            "run/./apldbio/sds/messages.log",
            "run/apldbio/sds/messages.log",
            "run/apldbio/sds/.hidden",
            "run/missing.txt",
            "run/other.txt/below",
            "run/apldbio",
        ]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-type"].to_str().unwrap(),
        "application/zip"
    );
    let members = archive_members(&response.bytes().await.unwrap());
    assert_eq!(
        members,
        [
            (
                "run/apldbio/sds/images/S01_C001.tiff".to_string(),
                zip::CompressionMethod::Stored,
                b"S01_C001.tiff".to_vec()
            ),
            (
                "run/apldbio/sds/messages.log".to_string(),
                zip::CompressionMethod::Deflated,
                b"messages.log".to_vec()
            ),
            (
                "run/apldbio/sds/.hidden".to_string(),
                zip::CompressionMethod::Deflated,
                b".hidden".to_vec()
            ),
        ]
    );

    let empty = client
        .post(format!("http://{address}/api/v1/archives/experiments"))
        .json(&serde_json::json!({"paths": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(empty.status(), 200);
    assert!(archive_members(&empty.bytes().await.unwrap()).is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn file_archive_checks_paths_and_contexts() {
    let (address, root, _connections, _commands) = setup(Role::Observer).await;
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("outside.txt"), b"outside").unwrap();
    std::fs::create_dir_all(root.path().join("logs")).unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("outside.txt"),
        root.path().join("logs/escape.txt"),
    )
    .unwrap();
    let client = reqwest::Client::new();
    let post = |context: &str, body: serde_json::Value| {
        client
            .post(format!("http://{address}/api/v1/archives/{context}"))
            .json(&body)
            .send()
    };

    for paths in [
        serde_json::json!(["../other"]),
        serde_json::json!(["/etc/passwd"]),
        serde_json::json!(["escape.txt"]),
    ] {
        let response = post("logs", serde_json::json!({ "paths": paths }))
            .await
            .unwrap();
        assert_eq!(response.status(), 403, "{paths}");
    }
    let response = post("logs", serde_json::json!({"paths": ["."]}))
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    let response = post("nowhere", serde_json::json!({"paths": ["a"]}))
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    let response = post("logs", serde_json::json!({"files": ["a"]}))
        .await
        .unwrap();
    assert_eq!(response.status(), 422);
    let long = "a".repeat(1024);
    let paths = vec![long; 17 * 1024];
    let response = post("logs", serde_json::json!({ "paths": paths }))
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
}

#[tokio::test]
async fn role_and_feature_boundaries_are_enforced() {
    let (address, _root, _connections, _commands) = setup(Role::Observer).await;
    let client = reqwest::Client::new();
    let put = client
        .put(format!("http://{address}/api/v1/files/logs/nope"))
        .body("data")
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 403);
    let header_request_id = put.headers()["x-request-id"].to_str().unwrap().to_string();
    let body: serde_json::Value = put.json().await.unwrap();
    assert_eq!(body["error"]["outcome"], "not_started");
    assert!(body["request_id"].is_string());
    assert_eq!(body["request_id"], header_request_id);

    let raw = client
        .post(format!("http://{address}/api/v1/scpi"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(raw.status(), 404);
}

#[tokio::test]
async fn raw_scpi_returns_replies_as_written_and_refuses_continued_lines() {
    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_with(Role::Observer, FakeScpi::default(), |config| {
        config.enable_raw_scpi = true;
    })
    .await;
    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://{address}/api/v1/scpi"))
        .body("BLOCK?")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "ON 60");

    commands.lock().unwrap().clear();
    for command in ["POW? \\", "FILE:WRITE x <quote>a"] {
        let response = client
            .post(format!("http://{address}/api/v1/scpi"))
            .body(command)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{command}");
    }
    let sent = commands.lock().unwrap().clone();
    assert!(
        !sent
            .iter()
            .any(|command| command.starts_with("POW? ") || command.starts_with("FILE:WRITE")),
        "{sent:?}"
    );
}

#[tokio::test]
async fn raw_scpi_is_limited_by_role_and_policy() {
    async fn post(address: SocketAddr, command: &str, access: Option<&str>) -> (u16, String) {
        let mut body = serde_json::json!({"command": command});
        if let Some(access) = access {
            body["access"] = access.into();
        }
        let response = reqwest::Client::new()
            .post(format!("http://{address}/api/v1/scpi"))
            .json(&body)
            .send()
            .await
            .unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    for (role, controls, file_writes, ceiling) in [
        (Role::Observer, true, true, "Observer"),
        (Role::Controller, true, true, "Administrator"),
        (Role::Controller, true, false, "Observer"),
        (Role::Controller, false, true, "Observer"),
        (Role::Administrator, true, true, "Administrator"),
        (Role::Administrator, true, false, "Observer"),
    ] {
        let TestServer {
            address,
            root: _root,
            commands,
            ..
        } = setup_with(role, FakeScpi::default(), |config| {
            config.enable_raw_scpi = true;
            config.allow_controls = controls;
            config.allow_file_writes = file_writes;
        })
        .await;
        let case = format!("{role:?}, controls {controls}, file writes {file_writes}");

        let entry: serde_json::Value = reqwest::get(format!("http://{address}/api/v1"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            entry["_templates"]["raw-scpi"],
            serde_json::json!({}),
            "{case}"
        );

        // The session is set to the requested level, and the instrument (here
        // a fake that accepts everything) decides what that level may run.
        assert_eq!(post(address, "POW?", None).await.0, 200, "{case}");
        commands.lock().unwrap().clear();
        assert_eq!(
            post(address, "POW ON", Some(ceiling)).await.0,
            200,
            "{case}"
        );
        let sent = commands.lock().unwrap().clone();
        let set = sent.iter().position(|command| {
            command.starts_with("ACC") && command.ends_with(&format!(" {ceiling}"))
        });
        let power = sent.iter().position(|command| command == "POW ON");
        assert!(set.is_some() && set < power, "{case}: {sent:?}");
        let above = match ceiling {
            "Observer" => "Controller",
            "Controller" => "Administrator",
            _ => "Full",
        };
        assert_eq!(post(address, "POW?", Some(above)).await.0, 403, "{case}");
    }
}

#[tokio::test]
async fn old_unversioned_routes_are_not_compatibility_aliases() {
    let (address, _root, _connections, _commands) = setup(Role::Administrator).await;
    for route in ["/file/test", "/list", "/scpi", "/upgrade"] {
        let response = reqwest::get(format!("http://{address}{route}"))
            .await
            .unwrap();
        assert_eq!(response.status(), 404, "route {route}");
    }
}

#[tokio::test]
async fn router_errors_use_the_structured_contract() {
    let (address, _root, _connections, _commands) = setup(Role::Observer).await;
    let client = reqwest::Client::new();

    for (method, route, status, code) in [
        (reqwest::Method::GET, "/missing", 404, "not_found"),
        (
            reqwest::Method::POST,
            "/api/v1/instrument/status",
            405,
            "method_not_allowed",
        ),
    ] {
        let response = client
            .request(method, format!("http://{address}{route}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        let request_id = response.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .to_string();
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["request_id"], request_id);
    }
}

#[tokio::test]
async fn explicit_status_requests_are_fresh_and_preserve_raw_casing() {
    let (address, _root, _connections, commands) = setup(Role::Observer).await;
    wait_ready(address).await;
    commands.lock().unwrap().clear();
    for _ in 0..2 {
        let status: serde_json::Value =
            reqwest::get(format!("http://{address}/api/v1/instrument/status"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(status["run"]["state"], "Idle");
        assert_eq!(status["drawer"], "Closed");
        assert_eq!(status["cover"], "Down");
    }
    let commands = commands.lock().unwrap();
    assert_eq!(
        commands
            .iter()
            .filter(|command| command.starts_with("RET $(DRAWER?)"))
            .count(),
        2
    );
}

#[tokio::test]
async fn led_off_and_conditional_cover_lower_emit_direct_scpi_macros() {
    let (address, _root, _connections, commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    commands.lock().unwrap().clear();
    let client = reqwest::Client::new();

    let response = client
        .post(format!(
            "http://{address}/api/v1/instrument/indicator/actions/off"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    let response = client
        .put(format!("http://{address}/api/v1/instrument/cover"))
        .json(&serde_json::json!({
            "position": "down",
            "verify": true,
            "ensure_drawer": true,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);

    let commands = commands.lock().unwrap();
    assert!(commands.iter().any(|command| command == "LED:LightOFF"));
    assert!(commands.iter().any(|command| command == "drawer?"));
    assert!(commands.iter().any(|command| command == "COVerDOWN"));
    assert!(!commands.iter().any(|command| command == "CLOSE"));
}

#[tokio::test]
async fn restart_is_controller_authorized_at_controller_access() {
    check_system_restart(None).await;
}

#[tokio::test]
async fn restart_accepts_disconnect_and_reconnects() {
    check_system_restart(Some(DisconnectAfter::SystemRestart)).await;
}

async fn check_system_restart(disconnect_after: Option<DisconnectAfter>) {
    let TestServer {
        address,
        root: _root,
        connections,
        commands,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            disconnect_after,
            ..FakeScpi::default()
        },
        |config| {
            config.max_access = AccessLevel::Controller;
        },
    )
    .await;
    wait_ready(address).await;
    commands.lock().unwrap().clear();
    let client = reqwest::Client::new();

    let response = client
        .post(format!(
            "http://{address}/api/v1/instrument/actions/restart"
        ))
        .header("Idempotency-Key", "restart-operation")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let location = response.headers()["location"].to_str().unwrap().to_string();
    let restart: serde_json::Value = response.json().await.unwrap();
    assert_eq!(
        location,
        format!("/api/v1/operations/{}", restart["id"].as_str().unwrap())
    );
    assert_eq!(restart["_links"]["self"]["href"], location);
    let restart = wait_operation(&client, address, restart).await;
    assert_eq!(restart["state"], "succeeded");
    tokio::time::timeout(Duration::from_secs(2), async {
        while connections.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let commands = commands.lock().unwrap();
    assert!(commands.iter().any(|command| command
        == "SYST:EXEC \"setprop ctl.restart zygote && setprop ctl.restart instrument\""));
    assert!(!commands
        .iter()
        .any(|command| command.ends_with(" Administrator")));
}

#[tokio::test]
async fn restart_is_refused_during_a_run_unless_forced() {
    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            running: true,
            ..FakeScpi::default()
        },
        |config| {
            config.max_access = AccessLevel::Controller;
        },
    )
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let restart_command =
        "SYST:EXEC \"setprop ctl.restart zygote && setprop ctl.restart instrument\"";

    for (key, body, expected) in [
        ("refused-restart", None, "failed"),
        (
            "forced-restart",
            Some(serde_json::json!({"force": true})),
            "succeeded",
        ),
    ] {
        let mut request = client
            .post(format!(
                "http://{address}/api/v1/instrument/actions/restart"
            ))
            .header("Idempotency-Key", key);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let operation: serde_json::Value = request.send().await.unwrap().json().await.unwrap();
        let operation = wait_operation(&client, address, operation).await;
        assert_eq!(operation["state"], expected, "{operation:#}");
        let restarted = commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command == restart_command);
        assert_eq!(restarted, expected == "succeeded");
        if expected == "failed" {
            assert_eq!(operation["error"]["code"], "machine_busy", "{operation:#}");
        }
    }
}

#[tokio::test]
async fn restart_obeys_control_policy() {
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(Role::Administrator, FakeScpi::default(), |config| {
        config.allow_controls = false;
    })
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let response = client
        .post(format!(
            "http://{address}/api/v1/instrument/actions/restart"
        ))
        .header("Idempotency-Key", "restart")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
}

#[tokio::test]
async fn preflight_and_compile_failures_use_stable_codes_and_details() {
    let (busy_address, _busy_root, _connections, _commands) =
        setup_with_running(Role::Controller, true).await;
    wait_ready(busy_address).await;
    let busy = reqwest::Client::new()
        .get(format!("http://{busy_address}/api/v1/runs/preflight"))
        .query(&[("experiment", "new_run"), ("overwrite", "false")])
        .send()
        .await
        .unwrap();
    assert_eq!(busy.status(), 409);
    let busy: serde_json::Value = busy.json().await.unwrap();
    assert_eq!(busy["error"]["code"], "machine_busy");
    assert_eq!(busy["error"]["details"]["current"]["state"], "Running");

    let (address, root, _connections, commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    let experiments = root.path().join("experiments");
    for (name, attributes) in [
        ("missing_attributes", None),
        (
            "active_run",
            Some("[.]\nrun = -\nstate = Running\ncollected = False\n"),
        ),
        (
            "collected_run",
            Some("[.]\nrun = -\nstate = Completed\ncollected = True\n"),
        ),
    ] {
        let directory = experiments.join(name);
        std::fs::create_dir_all(&directory).unwrap();
        if let Some(attributes) = attributes {
            std::fs::write(directory.join(".attributes"), attributes).unwrap();
        }
    }
    commands.lock().unwrap().clear();
    let client = reqwest::Client::new();
    for (name, code) in [
        ("missing_attributes", "run_not_found"),
        ("active_run", "run_not_finished"),
        ("collected_run", "already_collected"),
    ] {
        let initial: serde_json::Value = client
            .post(format!(
                "http://{address}/api/v1/runs/{name}/actions/compile"
            ))
            .header("Idempotency-Key", format!("compile-{name}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let operation = wait_operation(&client, address, initial).await;
        assert_eq!(operation["state"], "failed");
        assert_eq!(operation["error"]["code"], code);
        assert_eq!(operation["error"]["details"]["name"], name);
    }
    assert!(!commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command.starts_with("EXP:RUN")));
}

async fn assert_ambiguous_start_preserves_files(
    disconnect_after: DisconnectAfter,
    expected_phase: &str,
    expected_command: &str,
) {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let experiments = root.path().join("experiments");
    let completed = root.path().join("public_run_complete");
    let working = experiments.join("ambiguous");
    let completed_run = completed.join("ambiguous.eds");
    std::fs::create_dir(&working).unwrap();
    std::fs::write(working.join("old-marker.txt"), "old working").unwrap();
    std::fs::write(&completed_run, "old completed").unwrap();

    let TestServer {
        address,
        root: _root,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            experiments_root: Some(experiments.clone()),
            disconnect_after: Some(disconnect_after),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();

    let package = client
        .put(format!(
            "http://{address}/api/v1/experiments/ambiguous/package"
        ))
        .header("Content-Type", "application/zip")
        .body(experiment_package("ambiguous_protocol", "accepted"))
        .send()
        .await
        .unwrap();
    assert_eq!(package.status(), 201);
    let etag = package.headers()["etag"].to_str().unwrap().to_string();
    let initial: serde_json::Value = client
        .post(format!("http://{address}/api/v1/runs"))
        .header(
            "Idempotency-Key",
            format!("ambiguous-start-{expected_phase}"),
        )
        .json(&serde_json::json!({
            "experiment": "ambiguous",
            "package_etag": etag,
            "overwrite": "true",
            "require_drawer_check": true,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let operation = wait_operation(&client, address, initial).await;
    assert_eq!(operation["state"], "unknown", "{operation:#}");
    let details = &operation["error"]["details"];
    assert_eq!(details["phase"], expected_phase);
    assert_eq!(details["command"], expected_command);
    assert_eq!(details["filesystem_rollback_attempted"], false);
    assert_eq!(
        details["filesystem_paths"]["working"],
        working.display().to_string()
    );
    assert!(
        details["access_restoration_error"].is_string(),
        "Observer restoration replaced the operation details: {operation:#}"
    );

    let working_backup = PathBuf::from(
        details["filesystem_paths"]["working_backup"]
            .as_str()
            .unwrap(),
    );
    let completed_backup = PathBuf::from(
        details["filesystem_paths"]["completed_backup"]
            .as_str()
            .unwrap(),
    );
    let accepted_snapshot = PathBuf::from(
        details["filesystem_paths"]["accepted_package_snapshot"]
            .as_str()
            .unwrap(),
    );
    assert_eq!(
        std::fs::read_to_string(working_backup.join("old-marker.txt")).unwrap(),
        "old working"
    );
    assert_eq!(
        std::fs::read_to_string(&completed_backup).unwrap(),
        "old completed"
    );
    assert!(
        working.is_dir(),
        "the instrument-created working path was removed"
    );
    assert!(!completed_run.exists());
    assert_eq!(
        std::fs::read_to_string(
            accepted_snapshot.join(".qslib-staging/ambiguous/accepted-marker.txt")
        )
        .unwrap(),
        "accepted"
    );

    let preserved = details["preserved_paths"].as_array().unwrap();
    for path in [
        &working,
        &working_backup,
        &completed_backup,
        &accepted_snapshot,
    ] {
        assert!(
            preserved
                .iter()
                .any(|value| value.as_str() == Some(path.to_string_lossy().as_ref())),
            "{} was not reported for reconciliation",
            path.display()
        );
    }
    std::fs::remove_dir_all(accepted_snapshot).unwrap();
}

#[tokio::test]
async fn unknown_experiment_new_preserves_start_files_and_snapshot() {
    assert_ambiguous_start_preserves_files(
        DisconnectAfter::ExperimentNew,
        "experiment_new",
        "EXP:NEW",
    )
    .await;
}

#[tokio::test]
async fn unknown_protocol_definition_preserves_start_files_and_snapshot() {
    assert_ambiguous_start_preserves_files(
        DisconnectAfter::ProtocolDefinition,
        "protocol_definition",
        "PROTOCOL",
    )
    .await;
}

#[tokio::test]
async fn unknown_run_start_preserves_start_files_and_snapshot() {
    assert_ambiguous_start_preserves_files(DisconnectAfter::RunStart, "run_start", "RP").await;
}

async fn assert_rejected_start_rolls_back_files(reject_prefix: &'static str) {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let experiments = root.path().join("experiments");
    let completed = root.path().join("public_run_complete");
    let working = experiments.join("rejected");
    let completed_run = completed.join("rejected.eds");
    std::fs::create_dir(&working).unwrap();
    std::fs::write(working.join("old-marker.txt"), "old working").unwrap();
    std::fs::write(&completed_run, "old completed").unwrap();

    let TestServer {
        address,
        root: _root,
        commands,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            experiments_root: Some(experiments.clone()),
            reject_prefix: Some(reject_prefix),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();

    let package = client
        .put(format!(
            "http://{address}/api/v1/experiments/rejected/package"
        ))
        .header("Content-Type", "application/zip")
        .body(experiment_package("rejected_protocol", "accepted"))
        .send()
        .await
        .unwrap();
    assert_eq!(package.status(), 201);
    let etag = package.headers()["etag"].to_str().unwrap().to_string();
    let initial: serde_json::Value = client
        .post(format!("http://{address}/api/v1/runs"))
        .header("Idempotency-Key", format!("rejected-start-{reject_prefix}"))
        .json(&serde_json::json!({
            "experiment": "rejected",
            "package_etag": etag,
            "overwrite": "true",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let operation = wait_operation(&client, address, initial).await;
    assert_eq!(operation["state"], "failed", "{operation:#}");
    assert_eq!(operation["error"]["code"], "instrument_rejected");
    assert_eq!(
        std::fs::read_to_string(working.join("old-marker.txt")).unwrap(),
        "old working"
    );
    assert_eq!(
        std::fs::read_to_string(&completed_run).unwrap(),
        "old completed"
    );
    if reject_prefix != "RP " {
        assert!(!commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command.starts_with("RP ")));
    }
}

#[tokio::test]
async fn rejected_experiment_new_rolls_back_start_files() {
    assert_rejected_start_rolls_back_files("EXP:NEW ").await;
}

#[tokio::test]
async fn rejected_protocol_definition_rolls_back_start_files() {
    assert_rejected_start_rolls_back_files("PROTOCOL ").await;
}

#[tokio::test]
async fn rejected_run_start_rolls_back_start_files() {
    assert_rejected_start_rolls_back_files("RP ").await;
}

#[tokio::test]
async fn queued_start_uses_the_exact_package_version_accepted_by_etag() {
    let snapshot_parent = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir_in(snapshot_parent.path()).unwrap();
    create_contexts(root.path());
    let gate = Arc::new(ResponseGate::default());
    let experiments = root.path().join("experiments");
    let TestServer {
        address,
        root,
        commands,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            power_gate: Some(gate.clone()),
            experiments_root: Some(experiments),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let package_url = format!("http://{address}/api/v1/experiments/queued/package");

    let accepted = client
        .put(&package_url)
        .header("Content-Type", "application/zip")
        .body(experiment_package("accepted_protocol", "accepted"))
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 201);
    assert_eq!(
        accepted.headers()["location"].to_str().unwrap(),
        "/api/v1/experiments/queued/package"
    );
    let accepted_etag = accepted.headers()["etag"].to_str().unwrap().to_string();

    // Keep the start queued while its public staging slot is replaced.
    let power_client = client.clone();
    let power = tokio::spawn(async move {
        power_client
            .put(format!("http://{address}/api/v1/instrument/power"))
            .json(&serde_json::json!({"enabled": true}))
            .send()
            .await
            .unwrap()
    });
    gate.wait_until_entered().await;

    let start_request = serde_json::json!({
        "experiment": "queued",
        "package_etag": accepted_etag,
        "overwrite": "false",
        "require_drawer_check": true,
    });
    let initial: serde_json::Value = client
        .post(format!("http://{address}/api/v1/runs"))
        .header("Idempotency-Key", "queued-start-accepted-package")
        .json(&start_request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial["state"], "queued");

    let restaged = client
        .put(&package_url)
        .header("Content-Type", "application/zip")
        .body(experiment_package("restaged_protocol", "restaged"))
        .send()
        .await
        .unwrap();
    assert_eq!(restaged.status(), 201);
    let restaged_etag = restaged.headers()["etag"].to_str().unwrap().to_string();

    // A retry resolves the accepted operation before reading mutable staging.
    let retry_after_restage: serde_json::Value = client
        .post(format!("http://{address}/api/v1/runs"))
        .header("Idempotency-Key", "queued-start-accepted-package")
        .json(&start_request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_after_restage["id"], initial["id"]);

    let deleted = client
        .delete(&package_url)
        .header("If-Match", restaged_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 204);
    let retry_after_delete: serde_json::Value = client
        .post(format!("http://{address}/api/v1/runs"))
        .header("Idempotency-Key", "queued-start-accepted-package")
        .json(&start_request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_after_delete["id"], initial["id"]);

    assert!(std::fs::read_dir(root.path()).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".qslib-server-start-input-")));
    let snapshot = std::fs::read_dir(snapshot_parent.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name().is_some_and(|name| {
                name.to_string_lossy()
                    .starts_with(".qslib-server-start-input-")
            }) && path
                .join(".qslib-staging/queued/accepted-marker.txt")
                .is_file()
        })
        .expect("accepted snapshot was not created outside the default context");
    let snapshot_name = snapshot.file_name().unwrap().to_string_lossy();
    let mutation = client
        .put(format!(
            "http://{address}/api/v1/files/default/%2E%2E/{snapshot_name}/.qslib-staging/queued/accepted-marker.txt"
        ))
        .body("tampered")
        .send()
        .await
        .unwrap();
    assert!(matches!(mutation.status().as_u16(), 400 | 404));
    assert_eq!(
        std::fs::read_to_string(snapshot.join(".qslib-staging/queued/accepted-marker.txt"))
            .unwrap(),
        "accepted"
    );

    gate.release();
    assert_eq!(power.await.unwrap().status(), 204);
    let operation = wait_operation(&client, address, initial).await;
    assert_eq!(operation["state"], "succeeded", "{operation:#}");
    // Removing the snapshot runs on a blocking worker after its last owner drops it.
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::fs::try_exists(&snapshot).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("accepted package snapshot was not cleaned");
    assert_eq!(
        std::fs::read_to_string(root.path().join("experiments/queued/accepted-marker.txt"))
            .unwrap(),
        "accepted"
    );
    let commands = commands.lock().unwrap();
    assert!(commands
        .iter()
        .any(|command| command.contains("accepted_protocol")));
    assert!(!commands
        .iter()
        .any(|command| command.contains("restaged_protocol")));
}

#[tokio::test]
async fn compile_waits_for_terminal_response_before_installing_fresh_archive() {
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let gate = Arc::new(ResponseGate::default());
    let TestServer {
        address,
        root,
        state,
        commands,
        ..
    } = setup_in(
        root,
        Role::Controller,
        FakeScpi {
            compile_gate: Some(gate.clone()),
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let experiments = root.path().join("experiments");
    let working = experiments.join("finished");
    std::fs::create_dir_all(&working).unwrap();
    std::fs::write(
        working.join(".attributes"),
        "[.]\nrun = -\nstate = Completed\ncollected = False\n",
    )
    .unwrap();
    let generated = experiments.join("finished.eds");
    std::fs::write(&generated, b"stale artifact").unwrap();

    let client = reqwest::Client::new();
    let held = state.filesystem_transaction.lock().await;
    let initial: serde_json::Value = client
        .post(format!(
            "http://{address}/api/v1/runs/finished/actions/compile"
        ))
        .header("Idempotency-Key", "compile-requires-fresh-artifact")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(std::fs::read(&generated).unwrap(), b"stale artifact");
    assert!(!commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command.starts_with("EXP:RUN")));
    drop(held);

    gate.wait_until_entered().await;
    assert!(
        !generated.exists(),
        "stale output was accepted without quarantine"
    );
    assert!(!commands
        .lock()
        .unwrap()
        .iter()
        .any(|command| command.starts_with("FILE:MOVE")));
    let backup = std::fs::read_dir(&experiments)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".finished.")
                && path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .ends_with(".eds.qslib-compile-backup")
        })
        .expect("stale generated EDS was not preserved");
    assert_eq!(std::fs::read(&backup).unwrap(), b"stale artifact");

    std::fs::write(&generated, b"fresh artifact").unwrap();
    let operation_id = initial["id"].as_str().unwrap();
    let running: serde_json::Value = client
        .get(format!("http://{address}/api/v1/operations/{operation_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(running["state"], "running");
    assert!(
        !commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command.starts_with("FILE:MOVE")),
        "archive existence must not be treated as compilation completion"
    );
    gate.release();
    let operation = wait_operation(&client, address, initial).await;
    assert_eq!(operation["state"], "succeeded", "{operation:#}");
    assert_eq!(std::fs::read(&generated).unwrap(), b"fresh artifact");
    assert!(
        !backup.exists(),
        "stale-artifact quarantine was not cleaned"
    );
}

#[tokio::test]
async fn staged_package_delete_requires_matching_etag() {
    let (address, root, _connections, _commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    let staged = root.path().join("experiments/.qslib-staging/run");
    std::fs::create_dir_all(&staged).unwrap();
    std::fs::write(staged.join(".qslib-package.etag"), "\"etag\"").unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://{address}/api/v1/experiments/run/package");

    assert_eq!(client.delete(&url).send().await.unwrap().status(), 400);
    assert_eq!(
        client
            .delete(&url)
            .header("If-Match", "\"wrong\"")
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        client
            .delete(&url)
            .header("If-Match", "\"etag\"")
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(!staged.exists());
}

#[tokio::test]
async fn malformed_credentials_never_inherit_the_unauthenticated_role() {
    let (address, _root, _state) = setup_token_acl().await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let url = format!("http://{address}/api/v1/capabilities");

    // Header absence receives the configured Observer fallback.
    assert_eq!(client.get(&url).send().await.unwrap().status(), 200);
    // Authentication schemes are case-insensitive.
    assert_eq!(
        client
            .get(&url)
            .header("Authorization", "bearer owner-token")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    for credential in ["Basic owner-token", "Bearer", "Bearer wrong-token"] {
        let response = client
            .get(&url)
            .header("Authorization", credential)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401, "credential {credential:?}");
        assert_eq!(
            response.headers()["www-authenticate"],
            "Bearer realm=\"qslib-server\""
        );
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], "unauthorized");
    }
}

#[tokio::test]
async fn operation_results_are_visible_to_every_token() {
    let (address, _root, _state) = setup_token_acl().await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let initial: serde_json::Value = client
        .post(format!(
            "http://{address}/api/v1/instrument/actions/restart"
        ))
        .bearer_auth("owner-token")
        .header("Idempotency-Key", "shared-restart")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let completed = wait_operation_as(&client, address, initial, "owner-token").await;
    assert_eq!(completed["state"], "succeeded");
    let id = completed["id"].as_str().unwrap();
    let url = format!("http://{address}/api/v1/operations/{id}");

    for token in ["other-token", "admin-token"] {
        let seen = client.get(&url).bearer_auth(token).send().await.unwrap();
        assert_eq!(seen.status(), 200, "{token}");
        let seen: serde_json::Value = seen.json().await.unwrap();
        assert_eq!(seen["id"], id, "{token}");
    }
}

#[tokio::test]
async fn framework_rejections_use_the_structured_error_contract() {
    let (address, _root, _connections, _commands) = setup(Role::Controller).await;
    let client = reqwest::Client::new();
    let url = format!("http://{address}/api/v1/instrument/power");
    let requests = [
        (
            client
                .put(&url)
                .header("Content-Type", "application/json")
                .body("{"),
            400,
            "invalid_input",
        ),
        (client.put(&url).body("{}"), 415, "unsupported_media_type"),
        (
            client
                .put(&url)
                .header("Content-Type", "application/json")
                .body(vec![b' '; 3 * 1024 * 1024]),
            413,
            "payload_too_large",
        ),
    ];

    for (request, status, code) in requests {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["content-type"], "application/json");
        let request_id = response.headers()["x-request-id"]
            .to_str()
            .unwrap()
            .to_string();
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["error"]["outcome"], "not_started");
        assert_eq!(body["request_id"], request_id);
    }
}

#[tokio::test]
async fn fresh_sse_stream_starts_with_a_status_snapshot_at_an_opaque_cursor() {
    let (address, _root, _connections, _commands) = setup(Role::Observer).await;
    wait_ready(address).await;
    let response = reqwest::Client::new()
        .get(format!("http://{address}/api/v1/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut frame = String::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !frame.contains("\n\n") {
            let chunk = stream
                .next()
                .await
                .expect("fresh SSE stream ended before its initial snapshot")
                .unwrap();
            frame.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await
    .expect("fresh SSE stream did not emit its initial snapshot");

    assert!(frame.lines().any(|line| line == "event: reset"), "{frame}");
    let cursor = frame
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .expect("initial reset did not carry an SSE cursor");
    assert!(cursor.contains(':'));
    let data: serde_json::Value = frame
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .map(|line| serde_json::from_str(line).unwrap())
        .expect("initial reset did not carry JSON data");
    assert_eq!(data["data"]["reason"], "initial_snapshot");
    assert_eq!(data["data"]["status"]["run"]["state"], "Idle");
}

#[tokio::test]
async fn sse_stream_ends_when_server_shutdown_begins() {
    let TestServer {
        address,
        root: _root,
        state,
        ..
    } = setup_with(Role::Observer, FakeScpi::default(), |_| {}).await;
    wait_ready(address).await;

    let response = reqwest::Client::new()
        .get(format!("http://{address}/api/v1/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut initial = String::new();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !initial.contains("\n\n") {
            let chunk = stream
                .next()
                .await
                .expect("SSE stream ended before its initial reset")
                .expect("SSE initial reset body failed");
            initial.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await
    .expect("SSE initial reset was not delivered");
    assert!(initial.contains("event: reset"));
    state.service.begin_shutdown();
    tokio::time::timeout(Duration::from_secs(1), async {
        // Buffered bytes may arrive, but the body must promptly reach EOF.
        while let Some(chunk) = stream.next().await {
            chunk.expect("buffered SSE body failed during shutdown");
        }
    })
    .await
    .expect("SSE body did not react to shutdown");
}

#[tokio::test]
async fn subscriptions_are_drained_while_server_operations_run() {
    const BURST: usize = 120;
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(
        Role::Controller,
        FakeScpi {
            temperature_burst_on_power: BURST,
            ..FakeScpi::default()
        },
        |_| {},
    )
    .await;
    wait_ready(address).await;
    let client = reqwest::Client::new();
    let response = client
        .get(format!("http://{address}/api/v1/events"))
        .send()
        .await
        .unwrap();
    let mut stream = response.bytes_stream();

    let power = client
        .put(format!("http://{address}/api/v1/instrument/power"))
        .json(&serde_json::json!({"enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(power.status(), 204);

    let mut body = String::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        while body.matches("event: temperature").count() < BURST
            || !body.contains("Collected -run=")
        {
            let chunk = stream
                .next()
                .await
                .expect("SSE stream ended during subscription burst")
                .unwrap();
            body.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await
    .expect("subscription events were dropped while an operation was running");
    assert_eq!(body.matches("event: temperature").count(), BURST);

    let data: Vec<serde_json::Value> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let collected = data
        .iter()
        .find(|entry| {
            entry["data"]["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("Collected"))
        })
        .expect("Run Collected event missing from SSE stream");
    let collected_context = &collected["data"]["context"];
    assert_eq!(collected_context["run_name"], "burst run");
    assert_eq!(collected_context["zone_targets_c"][0], 70.0);
    assert_eq!(collected_context["zone_targets_c"][5], 75.0);
    assert_eq!(collected_context["stage"], 2);
    assert_eq!(collected_context["cycle"], 7);
    assert_eq!(collected_context["step"], 3);

    let temperature = data
        .iter()
        .find(|entry| {
            entry["data"]["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("-sample="))
        })
        .expect("Temperature event missing from SSE stream");
    assert_eq!(temperature["data"]["context"], *collected_context);
}

#[tokio::test]
async fn scpi_tunnel_needs_a_controller_token() {
    let TestServer {
        address,
        root: _root,
        ..
    } = setup_with(Role::Observer, FakeScpi::default(), |config| {
        config.enable_scpi_tunnel = true;
    })
    .await;
    let response = reqwest::Client::new()
        .get(format!("http://{address}/api/v1/scpi/tunnel"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "qslib-scpi")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
}

#[tokio::test]
async fn get_scpi_tunnel_upgrades_and_splices_bytes_bidirectionally() {
    let TestServer {
        address,
        root: _root,
        connections,
        ..
    } = setup_with(Role::Controller, FakeScpi::default(), |config| {
        config.enable_scpi_tunnel = true;
    })
    .await;
    wait_ready(address).await;

    let ordinary = reqwest::get(format!("http://{address}/api/v1/scpi/tunnel"))
        .await
        .unwrap();
    assert_eq!(ordinary.status(), 400);
    let incomplete_upgrade = reqwest::Client::new()
        .get(format!("http://{address}/api/v1/scpi/tunnel"))
        .header("Upgrade", "qslib-scpi")
        .send()
        .await
        .unwrap();
    assert_eq!(incomplete_upgrade.status(), 400);

    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!(
                "GET /api/v1/scpi/tunnel HTTP/1.1\r\nHost: {address}\r\nConnection: Upgrade\r\nUpgrade: qslib-scpi\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut buffer = [0_u8; 1024];
        while !String::from_utf8_lossy(&received).contains("READy -session=1") {
            let count = socket.read(&mut buffer).await.unwrap();
            assert!(count > 0, "tunnel closed before SCPI greeting");
            received.extend_from_slice(&buffer[..count]);
        }
    })
    .await
    .expect("tunnel did not return an HTTP upgrade and SCPI greeting");
    let greeting = String::from_utf8_lossy(&received);
    assert!(greeting.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    assert!(greeting
        .to_ascii_lowercase()
        .contains("upgrade: qslib-scpi"));

    socket.write_all(b"ACC?\n").await.unwrap();
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut buffer = [0_u8; 1024];
        while !response.contains("OK -stealth=False -exclusive=False Observer") {
            let count = socket.read(&mut buffer).await.unwrap();
            assert!(count > 0, "tunnel closed before SCPI response");
            response.push_str(&String::from_utf8_lossy(&buffer[..count]));
        }
    })
    .await
    .expect("SCPI response did not traverse upgraded tunnel");
    assert!(connections.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn health_ignores_credentials_on_a_token_only_server() {
    let (scpi, _connections, _commands) = spawn_fake_scpi(false).await;
    let root = tempfile::tempdir().unwrap();
    create_contexts(root.path());
    let auth_path = root.path().join("auth.toml");
    std::fs::write(
        &auth_path,
        format!(
            "[[tokens]]\nname = \"owner\"\nsha256 = \"{}\"\nrole = \"administrator\"\n",
            qslib_server::sha256_hex(b"owner-token"),
        ),
    )
    .unwrap();
    let auth = AuthPolicy::from_file(&auth_path).unwrap();
    let config = test_config(scpi, root.path().to_path_buf());
    let state = AppState::new(&config, auth).unwrap();
    let address = spawn_http_without_test_auth(state).await;
    let client = reqwest::Client::new();

    for credential in [None, Some("Bearer outdated-token"), Some("Bearer")] {
        let mut request = client.get(format!("http://{address}/health"));
        if let Some(credential) = credential {
            request = request.header("Authorization", credential);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 200, "credential {credential:?}");
        let health: serde_json::Value = response.json().await.unwrap();
        assert_eq!(health["name"], "qslib-server");
    }

    let capabilities = format!("http://{address}/api/v1/capabilities");
    for credential in [None, Some("Bearer outdated-token")] {
        let mut request = client.get(&capabilities);
        if let Some(credential) = credential {
            request = request.header("Authorization", credential);
        }
        assert_eq!(
            request.send().await.unwrap().status(),
            401,
            "credential {credential:?}"
        );
    }
}

#[tokio::test]
async fn uploads_beyond_two_wait_for_a_place() {
    let (address, root, _connections, _commands) = setup(Role::Controller).await;
    wait_ready(address).await;
    let client = reqwest::Client::new();

    let mut bodies = Vec::new();
    let mut slow = Vec::new();
    for index in 0..2 {
        let (sender, receiver) =
            tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(1);
        sender
            .send(Ok(bytes::Bytes::from_static(b"start")))
            .await
            .unwrap();
        let body =
            reqwest::Body::wrap_stream(tokio_stream::wrappers::ReceiverStream::new(receiver));
        slow.push(tokio::spawn(
            client
                .put(format!(
                    "http://{address}/api/v1/files/logs/slow{index}.bin"
                ))
                .body(body)
                .send(),
        ));
        bodies.push(sender);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let quick = tokio::spawn(
        client
            .put(format!("http://{address}/api/v1/files/logs/quick.bin"))
            .body("quick")
            .send(),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!quick.is_finished());
    assert!(!root.path().join("logs/quick.bin").exists());

    drop(bodies.remove(0));
    assert_eq!(slow.remove(0).await.unwrap().unwrap().status(), 201);
    let quick = tokio::time::timeout(Duration::from_secs(10), quick)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(quick.status(), 201);

    drop(bodies);
    assert_eq!(slow.remove(0).await.unwrap().unwrap().status(), 201);
}
