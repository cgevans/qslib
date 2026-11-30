use crate::config::connect_direct;
use crate::delivery::{MatrixOutput, Outbox};
use crate::{Connections, MachineConfig};

use futures::StreamExt;
use log::{debug, error, info, warn};
use matrix_sdk::{
    Client,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    encryption::verification::{
        Emoji, SasState, SasVerification, Verification, VerificationRequest,
        VerificationRequestState, format_emojis,
    },
    room::Room,
    ruma::{
        UserId,
        api::client::filter::FilterDefinition,
        events::{
            Mentions,
            key::verification::request::ToDeviceKeyVerificationRequestEvent,
            room::message::{OriginalSyncRoomMessageEvent, RoomMessageEventContent},
        },
    },
};
use qslib::com_ext::QSConnectionExt;
use qslib::server_api::{CapabilitiesDto, InstrumentStatusDto, RunStatusDto, RunningProtocolDto};
use qslib::server_client::ServerClient;
use qslib::{
    com::{CommandError, ConnectionError, QSConnection, SendCommandError},
    commands::{
        AccessLevel, CommandBuilder, PossibleRunProgress, PowerStatus, QuickStatus,
        QuickStatusQuery, ReceiveOkResponseError,
    },
    parser::{ErrorResponse, OkResponse},
};
use serde::{Deserialize, Serialize};
use std::{io::Write, path::PathBuf, sync::Arc, time::Duration};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

mod render;

use render::{
    command_help_bodies, format_duration_secs, get_commands_list, parse_server_protocol,
    quick_status_bodies, render_protocol, status_list_bodies, text_message_bodies,
};

#[derive(Debug, Serialize, Deserialize)]
struct ClientSession {
    homeserver: String,
    db_path: PathBuf,
    passphrase: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct FullSession {
    client_session: ClientSession,
    user_session: MatrixSession,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_token: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct MatrixSettings {
    pub password: String,
    pub user: String,
    pub rooms: Vec<String>,
    #[serde(default)]
    pub allowed_users: Vec<String>,
    pub host: String,
    pub session_file: PathBuf,
    pub allow_verification: bool,
    pub allow_commands: bool,
    pub allow_control: bool,
    #[serde(default)]
    pub allow_raw_commands: bool,
}

/// How a Matrix command reaches a machine: its open direct connection, or its
/// qslib-server.
enum Target {
    Direct {
        connection: Arc<QSConnection>,
        host: String,
    },
    Server(ServerClient),
}

fn find_machine(qs: &Connections, all_machines: &[MachineConfig], name: &str) -> Option<Target> {
    if let Some(entry) = qs.get(name) {
        let (connection, config) = entry.value();
        return Some(Target::Direct {
            connection: connection.clone(),
            host: config.host.clone(),
        });
    }
    all_machines
        .iter()
        .find(|machine| machine.name == name)?
        .server_client()
        .map(Target::Server)
}

async fn direct_controller(host: &str) -> Result<QSConnection, MatrixError> {
    let connection = connect_direct(host).await?;
    if let Err(error) = connection.set_access_level(AccessLevel::Controller).await {
        connection.close().await;
        return Err(error.into());
    }
    Ok(connection)
}

/// Sends one command over a new Controller connection.
async fn direct_command(host: &str, command: impl CommandBuilder) -> Result<OkResponse, String> {
    let connection = direct_controller(host)
        .await
        .map_err(|error| error.to_string())?;
    let result = async {
        let mut response = connection.send_command(command).await?;
        Ok::<_, MatrixError>(response.get_response().await?)
    }
    .await;
    connection.close().await;
    result
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
}

async fn direct_quick_status(conn: &QSConnection) -> Result<QuickStatus, String> {
    QuickStatusQuery
        .send(conn)
        .await
        .map_err(|error| error.to_string())?
        .receive_response()
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())
}

async fn direct_status_text(conn: &QSConnection) -> Result<String, String> {
    let status = direct_quick_status(conn).await?;
    let run = match status.runprogress {
        PossibleRunProgress::Running(p) => {
            let mut s = if p.reports_no_stage() {
                format!("running {} (no stage reported)", p.run_title)
            } else {
                format!(
                    "running {} (stage {}, cycle {}, step {})",
                    p.run_title, p.stage, p.cycle, p.step
                )
            };
            if let Ok(Some(secs)) = conn.get_run_remaining_time().await {
                s.push_str(&format!(", ~{} remaining", format_duration_secs(secs)));
            }
            s.push('.');
            s
        }
        PossibleRunProgress::NotRunning(_) => "idle.".to_string(),
    };
    let power = match status.power {
        PowerStatus::On => "on",
        PowerStatus::Off => "off",
    };
    let cover = if status.cover.on && status.power == PowerStatus::On {
        format!("cover heat on at {:.1}°C", status.cover.temperature)
    } else {
        "cover heat off".to_string()
    };
    Ok(format!("power {power}, {cover}, {run}"))
}

async fn server_status_text(server: &ServerClient) -> Result<String, String> {
    let status = server
        .instrument_status::<InstrumentStatusDto>()
        .await
        .map_err(|error| error.to_string())?;
    let run = if status.run.state.eq_ignore_ascii_case("idle") || status.run.name == "-" {
        "idle".to_string()
    } else {
        let mut run = format!(
            "running {} (stage {}, cycle {}, step {})",
            status.run.name, status.run.stage_name, status.run.cycle, status.run.step
        );
        if let Some(seconds) = status.run.remaining_time_s {
            run.push_str(&format!(", ~{} remaining", format_duration_secs(seconds)));
        }
        run
    };
    Ok(format!(
        "power {}, cover {} at {:.1}°C, {}.",
        if status.power_enabled { "on" } else { "off" },
        status.cover,
        status.cover_temperature_c,
        run
    ))
}

fn idempotency_key(action: &str, machine: &str) -> String {
    format!(
        "qs-monitor-{action}-{machine}-{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    )
}

#[derive(Clone, Copy)]
enum RunAction {
    Abort,
    Stop,
}

impl RunAction {
    fn name(self) -> &'static str {
        match self {
            Self::Abort => "abort",
            Self::Stop => "stop",
        }
    }
}

async fn run_action(target: &Target, machine: &str, action: RunAction) -> Result<String, String> {
    let (done, failed) = match action {
        RunAction::Abort => ("Run aborted", "Error aborting run"),
        RunAction::Stop => (
            "Run will stop at the end of the current cycle",
            "Error stopping run",
        ),
    };
    let result = match target {
        Target::Direct { host, .. } => {
            async {
                let connection = direct_controller(host)
                    .await
                    .map_err(|error| error.to_string())?;
                let response = match action {
                    RunAction::Abort => connection.abort_current_run().await,
                    RunAction::Stop => connection.stop_current_run().await,
                };
                connection.close().await;
                response
                    .map_err(|error| error.to_string())?
                    .map_err(|error| error.to_string())
            }
            .await
        }
        Target::Server(server) => server_run_action(server, machine, action.name()).await,
    };
    result
        .map(|()| done.to_string())
        .map_err(|error| format!("{failed}: {error}"))
}

async fn server_run_action(
    server: &ServerClient,
    machine: &str,
    action: &str,
) -> Result<(), String> {
    let run = server
        .current_run::<RunStatusDto>()
        .await
        .map_err(|error| error.to_string())?;
    if run.name == "-" || run.state.eq_ignore_ascii_case("idle") {
        return Err("there is no current run".to_string());
    }
    let operation = server
        .run_action(&run.name, action, &idempotency_key(action, machine))
        .await
        .map_err(|error| error.to_string())?;
    server
        .wait_operation_record(&operation, Duration::from_secs(35))
        .await
        .map(|_operation| ())
        .map_err(|error| error.to_string())
}

async fn close_drawer(target: &Target) -> Result<String, String> {
    match target {
        Target::Direct { host, .. } => {
            direct_command(host, "CLOSE")
                .await
                .map_err(|error| format!("Error closing drawer: {error}"))?;
            direct_command(host, "COVerDOWN")
                .await
                .map_err(|error| format!("Drawer closed, but error lowering cover: {error}"))?;
        }
        Target::Server(server) => server
            .set_drawer("closed", true, true)
            .await
            .map_err(|error| format!("Error closing drawer: {error}"))?,
    }
    Ok("Drawer closed and cover lowered".to_string())
}

async fn open_drawer(target: &Target) -> Result<String, String> {
    match target {
        Target::Direct { host, .. } => direct_command(host, "OPEN").await.map(|_| ()),
        Target::Server(server) => server
            .set_drawer("open", false, true)
            .await
            .map_err(|error| error.to_string()),
    }
    .map(|()| "Drawer opened".to_string())
    .map_err(|error| format!("Error opening drawer: {error}"))
}

async fn raw_command(
    target: &Target,
    command: qslib::parser::Command,
    text: &str,
) -> Result<String, String> {
    match target {
        Target::Direct { host, .. } => direct_command(host, command)
            .await
            .map(|response| response.to_string()),
        Target::Server(server) => match server.capabilities::<CapabilitiesDto>().await {
            Ok(capabilities) if capabilities.raw_scpi => server
                .raw_scpi(text, None, None)
                .await
                .map_err(|error| error.to_string()),
            Ok(_) => {
                return Err(
                    "Arbitrary commands require raw SCPI to be enabled on qslib-server".to_string(),
                );
            }
            Err(error) => Err(error.to_string()),
        },
    }
    .map_err(|error| format!("Error: {error}"))
}

async fn power(
    target: &Target,
    machine: &str,
    action: Option<&str>,
    allow_control: bool,
) -> Result<String, String> {
    match action {
        None => {
            let status = match target {
                Target::Direct { connection, .. } => {
                    async {
                        let response = connection
                            .send_command("POW?")
                            .await
                            .map_err(|error| error.to_string())?
                            .get_response()
                            .await
                            .map_err(|error| error.to_string())?
                            .map_err(|error| error.to_string())?;
                        Ok::<_, String>(response.to_string())
                    }
                    .await
                }
                Target::Server(server) => server
                    .instrument_status::<InstrumentStatusDto>()
                    .await
                    .map(|status| if status.power_enabled { "on" } else { "off" }.to_string())
                    .map_err(|error| error.to_string()),
            };
            status
                .map(|status| format!("Power status for {machine}: {status}"))
                .map_err(|error| format!("Error getting power status: {error}"))
        }
        Some(action @ ("on" | "off")) => {
            if !allow_control {
                return Err(CONTROL_DISABLED.to_string());
            }
            match target {
                Target::Direct { host, .. } => direct_command(host, format!("POW {action}"))
                    .await
                    .map(|_| ()),
                Target::Server(server) => server
                    .set_power(action == "on")
                    .await
                    .map_err(|error| error.to_string()),
            }
            .map(|()| format!("Power turned {action} for {machine}"))
            .map_err(|error| format!("Error changing power: {error}"))
        }
        Some(invalid) => Err(format!(
            "Invalid power action: {invalid}. Use 'on' or 'off'"
        )),
    }
}

async fn protocol(target: &Target) -> Result<(String, String), String> {
    let (protocol, stage, step, cycle) = match target {
        Target::Direct { connection, .. } => {
            let protocol = connection
                .get_running_protocol()
                .await
                .map_err(|error| error.to_string())?;
            let (stage, step, cycle) = current_run_position(connection).await;
            (protocol, stage, step, cycle)
        }
        Target::Server(server) => {
            let run = server
                .current_run::<RunStatusDto>()
                .await
                .map_err(|error| error.to_string())?;
            if run.name == "-" || run.state.eq_ignore_ascii_case("idle") {
                return Err("there is no current run".to_string());
            }
            let running_protocol = server
                .running_protocol::<RunningProtocolDto>()
                .await
                .map_err(|error| error.to_string())?;
            (
                parse_server_protocol(&running_protocol.scpi)?,
                (run.stage > 0).then_some(run.stage),
                (run.step > 0).then_some(run.step),
                (run.cycle > 0).then_some(run.cycle),
            )
        }
    };
    Ok(render_protocol(&protocol, stage, step, cycle))
}

const CONTROL_DISABLED: &str = "Control commands are not allowed";

async fn reply(room: &Room, result: Result<String, String>) -> Result<(), MatrixError> {
    match result {
        Ok(text) => send_matrix_message(room, &text, false).await?,
        Err(text) => send_matrix_message(room, &text, true).await?,
    }
    Ok(())
}

async fn handle_message(
    event: OriginalSyncRoomMessageEvent,
    room: Room,
    qs: &Connections,
    settings: &MatrixSettings,
    all_machines: &[MachineConfig],
) -> Result<(), MatrixError> {
    if !message_authorized(settings, room.room_id().as_str(), event.sender.as_str()) {
        warn!(
            "Ignoring Matrix command from {} in {}",
            event.sender,
            room.room_id()
        );
        return Ok(());
    }
    let message = event.content.body();
    debug!("Received message: {}", message);

    let mut parts = message.split_whitespace();
    let command = parts.next().unwrap_or("").to_ascii_lowercase();

    match command.as_str() {
        "!status" if parts.clone().next().is_none() => {
            let mut all_machine_names: Vec<_> =
                all_machines.iter().map(|m| m.name.clone()).collect();
            all_machine_names.sort();

            let mut statuses = Vec::with_capacity(all_machine_names.len());
            for machine_name in all_machine_names {
                let status = match find_machine(qs, all_machines, &machine_name) {
                    Some(Target::Direct { connection, .. }) => {
                        direct_status_text(&connection).await
                    }
                    Some(Target::Server(server)) => server_status_text(&server).await,
                    None => Ok("not connected.".to_string()),
                };
                let status = status.unwrap_or_else(|error| {
                    error!("error getting status: {error}");
                    format!("error getting status: {error}.")
                });
                statuses.push((machine_name, status));
            }
            let (plain, html) = status_list_bodies(&statuses);
            send_matrix_message_with_plain(&room, &plain, &html, false).await?;
            return Ok(());
        }
        "!help" => {
            match parts.next() {
                Some(cmd) => {
                    let cmd = cmd.strip_prefix('!').unwrap_or(cmd);
                    let (plain, html) = command_help_bodies(cmd);
                    send_matrix_message_with_plain(&room, &plain, &html, false).await?;
                }
                None => {
                    let help_text = get_commands_list();
                    send_matrix_message_with_plain(&room, &help_text, &help_text, false).await?;
                }
            }
            return Ok(());
        }
        "!status" | "!command" | "!close" | "!open" | "!abort" | "!stop" | "!power"
        | "!protocol" => {}
        m if m.starts_with('!') => {
            error!("Unknown command: {} from {}", m, event.sender);
            send_matrix_message(&room, &format!("Unknown command: {}", m), true).await?;
            return Ok(());
        }
        _ => return Ok(()),
    }

    let control = matches!(
        command.as_str(),
        "!command" | "!close" | "!open" | "!abort" | "!stop"
    );
    if control && !settings.allow_control {
        return reply(&room, Err(CONTROL_DISABLED.to_string())).await;
    }
    if command == "!command" && !settings.allow_raw_commands {
        return reply(
            &room,
            Err("Raw instrument commands are disabled".to_string()),
        )
        .await;
    }

    let Some(machine) = parts.next() else {
        return reply(&room, Err("No machine specified".to_string())).await;
    };
    let Some(target) = find_machine(qs, all_machines, machine) else {
        error!("Machine {} not found", machine);
        return reply(&room, Err(format!("Machine {machine} not found"))).await;
    };

    let result = match command.as_str() {
        "!status" => match &target {
            Target::Direct { connection, .. } => match direct_quick_status(connection).await {
                Ok(status) => {
                    let remaining =
                        if matches!(&status.runprogress, PossibleRunProgress::Running(_)) {
                            connection.get_run_remaining_time().await.ok().flatten()
                        } else {
                            None
                        };
                    let (plain, html) = quick_status_bodies(&status, remaining);
                    send_matrix_message_with_plain(&room, &plain, &html, false).await?;
                    return Ok(());
                }
                Err(error) => Err(format!("error getting status: {error}")),
            },
            Target::Server(server) => server_status_text(server)
                .await
                .map_err(|error| format!("error getting status: {error}")),
        },
        "!command" => {
            let text = parts.collect::<Vec<&str>>().join(" ");
            match qslib::parser::Command::parse(&mut text.as_bytes()) {
                Ok(parsed) => raw_command(&target, parsed, &text).await,
                Err(error) => Err(format!("Error parsing command: {error}")),
            }
        }
        "!close" => close_drawer(&target).await,
        "!open" => open_drawer(&target).await,
        "!abort" => run_action(&target, machine, RunAction::Abort).await,
        "!stop" => run_action(&target, machine, RunAction::Stop).await,
        "!power" => {
            let action = parts.next().map(str::to_ascii_lowercase);
            power(&target, machine, action.as_deref(), settings.allow_control).await
        }
        "!protocol" => match protocol(&target).await {
            Ok((plain, html)) => {
                send_matrix_message_with_plain(&room, &plain, &html, false).await?;
                return Ok(());
            }
            Err(error) => Err(format!("Error getting protocol: {error}")),
        },
        _ => unreachable!(),
    };
    if let Err(error) = &result {
        error!("{command} {machine}: {error}");
    }
    reply(&room, result).await
}

fn message_authorized(settings: &MatrixSettings, room: &str, sender: &str) -> bool {
    settings.rooms.iter().any(|allowed| allowed == room)
        && (settings.allowed_users.is_empty()
            || settings
                .allowed_users
                .iter()
                .any(|allowed| allowed == sender))
}

async fn wait_for_confirmation(sas: SasVerification, emoji: [Emoji; 7]) -> Result<(), MatrixError> {
    println!("\nDo the emojis match: \n{}", format_emojis(emoji));
    print!("Confirm with `yes` or cancel with `no`: ");
    std::io::stdout().flush()?;

    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;

    match input.trim().to_lowercase().as_ref() {
        "yes" | "true" | "ok" => sas.confirm().await?,
        _ => sas.cancel().await?,
    }
    Ok(())
}

async fn print_devices(user_id: &UserId, client: &Client) -> Result<(), MatrixError> {
    println!("Devices of user {user_id}");

    let devices = client.encryption().get_user_devices(user_id).await?;
    let Some(current_device_id) = client.device_id() else {
        warn!("Cannot list verification devices before the Matrix device ID is available");
        return Ok(());
    };
    for device in devices.devices() {
        if device.device_id() == current_device_id {
            continue;
        }

        println!(
            "   {:<10} {:<30} {:<}",
            device.device_id(),
            device.display_name().unwrap_or("-"),
            if device.is_verified() { "✅" } else { "❌" }
        );
    }
    Ok(())
}

async fn sas_verification_handler(client: Client, sas: SasVerification) -> Result<(), MatrixError> {
    println!(
        "Starting verification with {} {}",
        sas.other_device().user_id(),
        sas.other_device().device_id()
    );
    if let Err(error) = print_devices(sas.other_device().user_id(), &client).await {
        warn!("Cannot list devices before SAS verification: {error}");
    }
    sas.accept().await?;

    let mut stream = sas.changes();

    while let Some(state) = stream.next().await {
        match state {
            SasState::KeysExchanged {
                emojis,
                decimals: _,
            } => {
                let Some(emojis) = emojis else {
                    warn!("Cancelling SAS verification without emoji support");
                    sas.cancel().await?;
                    break;
                };
                let sas = sas.clone();
                tokio::spawn(async move {
                    if let Err(error) = wait_for_confirmation(sas, emojis.emojis).await {
                        error!("SAS confirmation failed: {error}");
                    }
                });
            }
            SasState::Done { .. } => {
                let device = sas.other_device();

                println!(
                    "Successfully verified device {} {} {:?}",
                    device.user_id(),
                    device.device_id(),
                    device.local_trust_state()
                );

                if let Err(error) = print_devices(sas.other_device().user_id(), &client).await {
                    warn!("Cannot list devices after SAS verification: {error}");
                }

                break;
            }
            SasState::Cancelled(cancel_info) => {
                println!(
                    "The verification has been cancelled, reason: {}",
                    cancel_info.reason()
                );

                break;
            }
            SasState::Created { .. }
            | SasState::Started { .. }
            | SasState::Accepted { .. }
            | SasState::Confirmed => (),
        }
    }
    Ok(())
}

async fn request_verification_handler(
    client: Client,
    request: VerificationRequest,
) -> Result<(), MatrixError> {
    println!(
        "Accepting verification request from {}",
        request.other_user_id(),
    );
    request.accept().await?;

    let mut stream = request.changes();

    while let Some(state) = stream.next().await {
        match state {
            VerificationRequestState::Created { .. }
            | VerificationRequestState::Requested { .. }
            | VerificationRequestState::Ready { .. } => (),
            VerificationRequestState::Transitioned { verification } => {
                if let Verification::SasV1(s) = verification {
                    tokio::spawn(async move {
                        if let Err(error) = sas_verification_handler(client, s).await {
                            error!("SAS verification failed: {error}");
                        }
                    });
                    break;
                }
            }
            VerificationRequestState::Done | VerificationRequestState::Cancelled(_) => break,
        }
    }
    Ok(())
}

async fn send_matrix_message(
    room: &Room,
    message: &str,
    important: bool,
) -> Result<(), matrix_sdk::Error> {
    let (plain, html) = text_message_bodies(message);
    let mut content = RoomMessageEventContent::text_html(plain, html);
    if important {
        content.mentions = Some(Mentions::with_room_mention());
    }
    room.send(content).await?;
    Ok(())
}

// Query failures render the protocol without a current-position marker.
async fn current_run_position(conn: &Arc<QSConnection>) -> (Option<i64>, Option<i64>, Option<i64>) {
    let mut query = match QuickStatusQuery.send(conn).await {
        Ok(q) => q,
        Err(_) => return (None, None, None),
    };
    match query.receive_response().await {
        Ok(Ok(status)) => match status.runprogress {
            PossibleRunProgress::Running(rp) => (
                rp.stage.parse().ok(),
                rp.step.parse().ok(),
                rp.cycle.parse().ok(),
            ),
            PossibleRunProgress::NotRunning(_) => (None, None, None),
        },
        _ => (None, None, None),
    }
}

async fn send_matrix_message_with_plain(
    room: &Room,
    plain: &str,
    html: &str,
    important: bool,
) -> Result<(), matrix_sdk::Error> {
    let mut content = RoomMessageEventContent::text_html(plain, html);
    if important {
        content.mentions = Some(Mentions::with_room_mention());
    }
    room.send(content).await?;
    Ok(())
}

#[derive(Debug, Error)]
pub enum MatrixError {
    #[error("Matrix error: {0}")]
    MatrixErr(#[from] matrix_sdk::Error),
    #[error("Matrix error: {0}")]
    EchoErr(#[source] Box<CommandError<ErrorResponse>>),
    #[error("Sending error: {0}")]
    SendErr(#[from] SendCommandError),
    #[error("Receiving error: {0}")]
    ReceiveErr(#[from] ReceiveOkResponseError),
    #[error("Instrument connection error: {0}")]
    ConnectionErr(#[from] ConnectionError),
    #[error("Client build error: {0}")]
    ClientBuildError(#[source] Box<matrix_sdk::ClientBuildError>),
    #[error("Room ID parse error: {0}")]
    RoomIdParseError(#[from] matrix_sdk::IdParseError),
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
}

impl From<CommandError<ErrorResponse>> for MatrixError {
    fn from(error: CommandError<ErrorResponse>) -> Self {
        Self::EchoErr(Box::new(error))
    }
}

impl From<matrix_sdk::ClientBuildError> for MatrixError {
    fn from(error: matrix_sdk::ClientBuildError) -> Self {
        Self::ClientBuildError(Box::new(error))
    }
}

async fn persist_sync_token(
    session_file: &PathBuf,
    sync_token: String,
) -> Result<(), matrix_sdk::Error> {
    let serialized_session = std::fs::read_to_string(session_file)?;
    let mut full_session: FullSession = serde_json::from_str(&serialized_session)?;

    full_session.sync_token = Some(sync_token);
    let serialized_session = serde_json::to_string(&full_session)?;
    std::fs::write(session_file, serialized_session)?;

    Ok(())
}

pub async fn setup_matrix(
    settings: &MatrixSettings,
    qs_connections: Connections,
    all_machines: Vec<MachineConfig>,
    outbox: Arc<Outbox<MatrixOutput>>,
    cancellation: CancellationToken,
) -> Result<(), MatrixError> {
    debug!(
        "Setting up Matrix client with homeserver: {}",
        settings.host
    );

    let (client, sync_token) = if settings.session_file.exists() {
        debug!("Found existing session file at {:?}", settings.session_file);
        let session_data = std::fs::read(settings.session_file.clone()).map_err(|e| {
            MatrixError::IoError(std::io::Error::other(format!(
                "Failed to read session file: {}",
                e
            )))
        })?;
        let session: FullSession = serde_json::from_slice(&session_data).map_err(|e| {
            MatrixError::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Failed to parse session file: {}", e),
            ))
        })?;
        debug!(
            "Restoring session for homeserver: {}",
            session.client_session.homeserver
        );
        let client = Client::builder()
            .homeserver_url(&session.client_session.homeserver)
            .sqlite_store(
                session.client_session.db_path.clone(),
                Some(&settings.password),
            )
            .build()
            .await?;
        debug!("Restoring user session");
        client.restore_session(session.user_session).await?;
        debug!("Successfully restored existing session");
        (client, session.sync_token)
    } else {
        debug!("No existing session found, creating new session");
        let db_path = PathBuf::from(format!("{}.db", settings.session_file.to_string_lossy()));
        debug!("Creating new database at {:?}", db_path);
        let client = Client::builder()
            .homeserver_url(&settings.host)
            .sqlite_store(&db_path, Some(&settings.password))
            .build()
            .await?;

        debug!("Logging in as user {}", settings.user);
        client
            .matrix_auth()
            .login_username(&settings.user, &settings.password)
            .initial_device_display_name("qpcrbot")
            .await?;

        debug!("Creating new session file");
        let client_session = ClientSession {
            homeserver: settings.host.clone(),
            db_path,
            passphrase: settings.password.clone(),
        };
        let user_session = client.matrix_auth().session().ok_or_else(|| {
            MatrixError::IoError(std::io::Error::other("No session available after login"))
        })?;
        let serialized_session = serde_json::to_string(&FullSession {
            client_session,
            user_session,
            sync_token: None,
        })
        .map_err(|e| {
            MatrixError::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Failed to serialize session: {}", e),
            ))
        })?;
        std::fs::write(&settings.session_file, serialized_session).map_err(|e| {
            MatrixError::IoError(std::io::Error::other(format!(
                "Failed to write session file: {}",
                e
            )))
        })?;
        debug!("Successfully created new session");
        (client, None)
    };

    debug!("Setting up sync filter with lazy loading");
    let filter = FilterDefinition::with_lazy_loading();

    let mut sync_settings = SyncSettings::default().filter(filter.into());
    if let Some(sync_token) = sync_token.as_ref() {
        debug!("Using existing sync token: {}", sync_token);
        sync_settings = sync_settings.token(sync_token);
    }

    debug!("Performing initial sync");
    let response = client.sync_once(sync_settings.clone()).await?;
    debug!("Persisting sync token");
    persist_sync_token(&settings.session_file, response.next_batch.clone()).await?;

    for room in settings.rooms.iter() {
        debug!("Joining room {}", room);
        let room_id = matrix_sdk::ruma::RoomId::parse(room)?;
        client.join_room_by_id(&room_id).await?;
    }

    client
        .get_room(&matrix_sdk::ruma::RoomId::parse(&settings.rooms[0])?)
        .ok_or_else(|| {
            MatrixError::IoError(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("Room {} not found after joining", settings.rooms[0]),
            ))
        })?;
    debug!("Successfully joined room");

    let _client_clone = client.clone();

    debug!("Setting up message event handler");

    let qs_connections_message_handler = qs_connections.clone();
    if settings.allow_commands {
        let settings_clone = settings.clone();
        let all_machines_clone = all_machines.clone();
        client.add_event_handler(
            move |event: OriginalSyncRoomMessageEvent, room: Room| async move {
                if let Err(e) = handle_message(
                    event,
                    room,
                    &qs_connections_message_handler,
                    &settings_clone,
                    &all_machines_clone,
                )
                .await
                {
                    error!("Error handling message: {:#}", e);
                }
            },
        );
    }

    if settings.allow_verification {
        let allowed_users = settings.allowed_users.clone();
        client.add_event_handler(
            move |ev: ToDeviceKeyVerificationRequestEvent, client: Client| {
                let allowed_users = allowed_users.clone();
                async move {
                    if !allowed_users.is_empty()
                        && !allowed_users
                            .iter()
                            .any(|allowed| allowed == ev.sender.as_str())
                    {
                        warn!("Ignoring verification request from {}", ev.sender);
                        return;
                    }
                    let request = match client
                        .encryption()
                        .get_verification_request(&ev.sender, &ev.content.transaction_id)
                        .await
                    {
                        Some(req) => req,
                        None => {
                            error!("Verification request object wasn't created");
                            return;
                        }
                    };

                    tokio::spawn(async move {
                        if let Err(error) = request_verification_handler(client, request).await {
                            error!("Matrix verification request failed: {error}");
                        }
                    });
                }
            },
        );
    }

    debug!("Starting sync loop");
    let matrix_client = client.clone();
    let (sync_error_tx, mut sync_error_rx) = tokio::sync::mpsc::unbounded_channel::<MatrixError>();

    let _sync_task = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        if let Err(e) = matrix_client
            .sync(SyncSettings::default().token(response.next_batch))
            .await
        {
            error!("Matrix sync loop error: {}", e);
            let _ = sync_error_tx.send(MatrixError::MatrixErr(e));
        }
    }));

    info!("Matrix connected; delivery worker started");
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            sync_error = sync_error_rx.recv() => {
                if let Some(e) = sync_error {
                    error!("Matrix sync error received, reconnecting: {}", e);
                    return Err(e);
                } else {
                    warn!("Sync error channel closed, reconnecting");
                    break;
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(250)) => {
                deliver_next(&client, &outbox).await?;
            }
        }
    }

    Ok(())
}

/// Sends the first queued message, if any. A message for a room that is not
/// joined can never be sent, so it is dropped rather than left to hold up the
/// queue; an error from sending it is returned and the message is kept.
async fn deliver_next(client: &Client, outbox: &Outbox<MatrixOutput>) -> Result<(), MatrixError> {
    let Some((through, mut deliveries)) = outbox.peek(1) else {
        return Ok(());
    };
    let delivery = deliveries.remove(0);
    let Ok(room_id) = matrix_sdk::ruma::RoomId::parse(&delivery.room) else {
        error!(
            "Dropping Matrix message for invalid room id {}: {}",
            delivery.room, delivery.body
        );
        outbox.remove_through(through);
        return Ok(());
    };
    // The client also knows rooms it has left or been removed from.
    let room = client
        .get_room(&room_id)
        .filter(|room| room.state() == matrix_sdk::RoomState::Joined);
    let Some(room) = room else {
        error!(
            "Dropping Matrix message for room {}, which is not joined: {}",
            delivery.room, delivery.body
        );
        outbox.remove_through(through);
        return Ok(());
    };
    let (plain, html) = text_message_bodies(&delivery.body);
    let mut content = RoomMessageEventContent::text_html(plain, html);
    content.mentions = Some(Mentions::with_room_mention());
    room.send(content)
        .with_transaction_id(delivery.transaction_id.into())
        .await?;
    outbox.remove_through(through);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A homeserver whose sync reports that the bot has left `!left:example.org`.
    /// Any other request gets an empty object.
    async fn fake_homeserver() -> String {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut stream = BufReader::new(stream);
                    loop {
                        let mut request = String::new();
                        if stream.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let mut length = 0;
                        loop {
                            let mut line = String::new();
                            stream.read_line(&mut line).await.unwrap();
                            let line = line.trim_end().to_ascii_lowercase();
                            if line.is_empty() {
                                break;
                            }
                            if let Some(value) = line.strip_prefix("content-length:") {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        stream.read_exact(&mut body).await.unwrap();
                        let path = request.split_whitespace().nth(1).unwrap_or("");
                        let reply = if path.starts_with("/_matrix/client/versions") {
                            r#"{"versions":["v1.11"]}"#
                        } else if path.contains("/sync") {
                            r#"{"next_batch":"s1","rooms":{"leave":{"!left:example.org":{}}}}"#
                        } else if path.contains("/keys/upload") {
                            r#"{"one_time_key_counts":{}}"#
                        } else {
                            "{}"
                        };
                        let response = format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
                            reply.len()
                        );
                        if stream.write_all(response.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        url
    }

    #[tokio::test]
    async fn a_message_for_a_room_that_is_not_joined_is_dropped() {
        let client = Client::builder()
            .homeserver_url(fake_homeserver().await)
            .build()
            .await
            .unwrap();
        let session: MatrixSession = serde_json::from_str(
            r#"{"user_id":"@bot:example.org","device_id":"DEVICE","access_token":"token"}"#,
        )
        .unwrap();
        client.restore_session(session).await.unwrap();
        client.sync_once(SyncSettings::default()).await.unwrap();
        let left = matrix_sdk::ruma::RoomId::parse("!left:example.org").unwrap();
        assert_eq!(
            client.get_room(&left).unwrap().state(),
            matrix_sdk::RoomState::Left
        );

        let outbox = Outbox::new(10);
        let message = |room: &str| MatrixOutput {
            room: room.into(),
            body: "qpcr1: Ended run".into(),
            transaction_id: "qs-monitor-test".into(),
        };
        outbox.extend([
            message("!left:example.org"),
            message("!absent:example.org"),
            message("not a room id"),
        ]);
        for pending in [2, 1, 0] {
            deliver_next(&client, &outbox).await.unwrap();
            assert_eq!(outbox.stats().pending, pending);
        }
    }

    #[test]
    fn matrix_commands_honor_room_and_optional_sender_allowlist() {
        let settings = MatrixSettings {
            password: String::new(),
            user: String::new(),
            rooms: vec!["!operators:example.org".into()],
            allowed_users: vec!["@alice:example.org".into()],
            host: String::new(),
            session_file: PathBuf::new(),
            allow_verification: false,
            allow_commands: true,
            allow_control: false,
            allow_raw_commands: false,
        };

        assert!(message_authorized(
            &settings,
            "!operators:example.org",
            "@alice:example.org"
        ));
        assert!(!message_authorized(
            &settings,
            "!other:example.org",
            "@alice:example.org"
        ));
        assert!(!message_authorized(
            &settings,
            "!operators:example.org",
            "@mallory:example.org"
        ));

        let room_only_settings = MatrixSettings {
            allowed_users: Vec::new(),
            ..settings
        };
        assert!(message_authorized(
            &room_only_settings,
            "!operators:example.org",
            "@mallory:example.org"
        ));
        assert!(!message_authorized(
            &room_only_settings,
            "!other:example.org",
            "@mallory:example.org"
        ));
    }
}
