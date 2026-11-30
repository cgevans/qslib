# qs-monitor

*LLM-written*

`qs-monitor` records status and run data from QuantStudio instruments. It can
export metrics to InfluxDB and send notifications or commands through Matrix.
Machine communication uses [qslib](https://docs.costi.net/qslib/).

## Features

- Multiple instruments with reconnect backoff
- Direct SCPI or qslib-server status and event input
- Optional installation, reboot recovery, and updates of qslib-server
- Temperature, run, timing, LED, and fluorescence data
- Optional interception of transient run TIFFs into an EDS-compatible layout
- In-memory InfluxDB and Matrix delivery queues with retries
- Optional Matrix commands with separate control and raw-SCPI permissions
- systemd readiness, watchdog, queue status, and bounded shutdown

## Building

```bash
cargo build --release
```

*LLM-written*

Published bundles target x86-64 GNU/Linux with systemd and require glibc 2.39
or newer. See [INSTALL.md](INSTALL.md) for bundle contents and deployment.

## Configuration

Configuration is provided via a TOML file (default: `config.toml`). See `example-conf.toml` for a complete example.

### Machine Configuration

```toml
[[machines]]
name = "qpcr-example"
host = "1.2.3.4"
# server_port = 7500  # opt in to qslib-server status/SSE mode
# server_token = "..."  # omit when the server permits unauthenticated monitoring
# tiff_capture_dir = "/var/lib/qs-monitor/tiff-captures/qpcr-example"
# tiff_capture_group = "users"
# [machines.server_management]
# binary = "/opt/qs-monitor/current/qslib-server-armv7"
```

*LLM-written*

Omit `server_port` to use direct SCPI subscriptions. Setting it selects
qslib-server status, SSE, and named-file resources without opening a
client-side SCPI session. `agent_port` remains accepted as an alias.

The server must grant Observer access through the configured token or an
anonymous role. File collection also needs its named read contexts. Server
mode replays retained events; an expired cursor or restart yields a fresh
status snapshot. Direct mode cannot replay events lost during a disconnect.

### Managed qslib-server installation

*LLM-written (GPT-5, Fable 5, Claude Opus 5.5)*

`qs-monitor` can keep qslib-server installed, running, and current without
changing an instrument's boot scripts. Management is opt-in per machine:

```toml
[[machines]]
name = "qpcr-example"
host = "qpcr-example"
server_port = 7500
server_token = "replace-with-a-long-random-token"

[machines.server_management]
binary = "/opt/qs-monitor/current/qslib-server-armv7"
# remote_path = "/data/qslib-server"
# file_root = "/data/vendor/IS"
# interface = "eth0"
# listen_address = "169.254.1.2" # optional; interface discovery is preferred
# check_interval_seconds = 60
# update_while_running = false
# scpi_password = "..."         # only when Controller access is password-gated;
#                                # also handed to the launched server (via its
#                                # environment) so it can elevate
```

The first reconciliation runs immediately. The monitor compares the configured
binary's SHA-256 with `/health`, and also requires the matching process to pass
an authenticated v1 capability probe. If the service is absent after an
instrument reboot, qs-monitor opens a separate Controller SCPI connection,
rediscovers the private interface address, and transactionally reinstalls and
launches the paired ARM binary. It then checks the running executable hash and
API before considering the deployment successful.

Uploads are gzip-compressed and chunked below InstrumentServer's command-size
limit. The remote copy is size-checked (and MD5-checked when the instrument has
`md5sum`), tested with `--version`, and atomically installed. Existing binary
and authentication files are snapshotted first. A failed launch is stopped by
PID, process start time, and exact executable path before the previous files
are restored and relaunched. The deployment code is shared with qslib's Python
`Machine.ensure_server`, and both take the instrument-side lock
`<remote_path>.qslib-deploy.lock`; a lock left behind by a crashed qs-monitor
is reclaimed automatically, and that deployment's binary upload and backup are
removed (backups of the auth and token files are kept and logged), while any
other lock is reported with its owner for manual recovery. An incomplete
rollback marks and retains the lock instead of repeatedly modifying an
uncertain installation. Repeated reconciliation failures back off up to an
hour between attempts so instrument flash is not rewritten every interval.

Routine updates are deferred while an experiment is active unless
`update_while_running = true`; recovery of a missing service is not deferred.
If an HTTP endpoint is unreachable while a process at `remote_path` still
exists, the monitor refuses to replace it and reports a likely bind or
forwarding problem. Health field names from development versions of the server
are also recognized, so that such an installation can be replaced.

With `server_token`, the token itself is never placed in the process command
line or remote auth file. qs-monitor installs only its SHA-256 in a root-only
role configuration, grants that identity the Controller role, and enables the
server's file-write and control capabilities. Matrix permissions in qs-monitor
still gate which users may invoke controls. Without a token the managed server
is explicitly read-only, using unauthenticated Observer access. Adding,
changing or removing the token replaces the managed server with one that uses
the new setting.

Management requires Controller-level `SYST:EXEC`, which runs as root on the
instrument. Bind only to the private instrument interface. This remains
external supervision: after a reboot, qslib-server is unavailable until the
host monitor, SCPI port 7443, and the HTTP forwarding path are available.

TIFF interception is independently opt-in for each machine. Setting
`tiff_capture_dir` starts a dedicated direct Observer connection that subscribes
only to `Image`; it does not request acquisitions or change the protocol. Use a
different capture root for each machine so identical run names cannot collide.
Machines without this key do not subscribe to `Image`.

TIFFs and manifests are published as group-readable `0640`; capture directories
are setgid `2750`. Set `tiff_capture_group` to document the intended group, and
provision each capture root with that group before starting the monitor; at
startup the monitor warns when the root's group or setgid bit does not match.
The service account must have that group as a supplementary group so it can
retain setgid permissions on newly created run directories. Omitting the
setting uses the service's existing group and still applies the group-readable
modes. Pre-existing directories keep their administrator-chosen modes; only
directories the monitor creates receive the capture modes. Each machine must
use its own capture root; the configuration rejects shared roots because
identical run names would collide.

Captured images use an EDS-compatible layout:

```text
<tiff_capture_dir>/<run>/apldbio/sds/images/<instrument-filename>
```

The monitor validates the event metadata, path, and TIFF signature, writes
through a temporary file, and publishes atomically without overwriting an
existing image. It appends one JSON object per attributable event to
`<tiff_capture_dir>/<run>/tiff-capture.jsonl`, including timestamps, paths,
parsed metadata, transfer source, byte count, SHA-256, and outcome.

When `server_port` is configured, qslib-server HTTP is the preferred transfer
path; the server must be reachable from the monitor and grant access to the
`experiments` file context. Any HTTP failure falls back immediately to Observer
`EXP:READ?`. Without `server_port`, capture uses SCPI directly. Images from
collections configured with `tiff=False` are transient and are deleted after
quantitation, so an unreachable server or slow fallback can still produce a
`download_failed` manifest entry.

### InfluxDB Configuration (Optional)

```toml
[influxdb]
url = "http://localhost:8086"
org = "my-org"
bucket = "qpcr-data"
token = "your-token-here"
batch_size = 100  # Optional, defaults to 100
flush_interval_ms = 10000  # Optional, defaults to 10000ms
```

### Matrix Bot Configuration (Optional)

```toml
[matrix]
host = "https://matrix.org"
user = "qsbot"
password = "your-secure-password"
rooms = ["!roomid:matrix.org"]
allowed_users = ["@operator:matrix.org"] # Optional for commands (room-only authorization); required for allow_verification
session_file = "/var/lib/qs-monitor/matrix_session.json"
allow_verification = false  # Enable temporarily for session verification
allow_commands = true       # Allow commands to be sent to the bot
allow_control = false       # Allow commands that can control the instruments
allow_raw_commands = false  # Permit !command; requires allow_control
```

### Global Settings

```toml
[global]
shutdown_drain_seconds = 20  # Capped at 20 so shutdown completes within systemd's 30s timeout
error_reminder_hours = 24       # Matrix reminder while an instrument stays in Error; 0 for none
disconnect_alert_minutes = 60   # Matrix message after this long disconnected; 0 for none
# system_log_dir = "/var/lib/qs-monitor/system-logs"  # Copy kernel log and logcat on Fatal errors
# system_log_copies = 20        # Copies kept per machine
```

*LLM-written (Claude Opus 5.5)*

The kernel log and logcat are ring buffers on the instrument that later
messages and restarts overwrite, so a copy taken when the error is reported
keeps what led up to it. The instrument gives them only through `SYST:EXEC`,
which needs Controller access: in direct mode the monitor opens a separate
Controller connection to read them, and in qslib-server mode it asks the
server, which needs to be allowed Controller access (its default). The size
of each copy is limited by the size of the instrument's ring buffers.

## Usage

```bash
qs-monitor [OPTIONS]

Options:
  -c, --config <PATH>    Configuration file path [default: config.toml]
  -l, --log-level <LEVEL>  Log level [default: info] [possible values: trace, debug, info, warn, error]
      --check-config       Validate configuration and exit
```

*LLM-written (Claude Opus 5.5)*

InfluxDB and Matrix each have a bounded in-memory queue and one worker that
retries with backoff. If a queue fills, its oldest entries are dropped and the
loss is logged. A batch that InfluxDB refuses with a 4xx status other than
408 or 429, and a Matrix message for a room the bot has not joined, are
logged and dropped rather than retried. Nothing is kept across a restart.
In qslib-server mode, the monitor remembers the last event it queued; after
a dropped connection it reconnects from there, and the server replays the
events it missed. A failure to fetch collected data is retried in the same
way; after five failures of the same event, it is delivered without its
filter data and an error is logged. Malformed events are logged and skipped. See [INSTALL.md](INSTALL.md) for deployment and rollback.

## Matrix Bot Commands

When Matrix integration is enabled, the bot supports the following commands:

- `!status [machine]` - Show status of machine(s)
- `!protocol <machine>` - Show the running protocol and current position
- `!command <machine> <command>` - Send raw SCPI when explicitly enabled
- `!close <machine>` - Close drawer and lower cover (requires control)
- `!open <machine>` - Open drawer (requires control)
- `!abort <machine>` - Abort current run (requires control)
- `!stop <machine>` - Stop current run (requires control)
- `!power <machine> [on|off]` - Show or set operational power
- `!help [command]` - Show help or detailed help for a command

*LLM-written*

In direct mode, `!command` uses a temporary Controller connection. In server
mode, it requires a server started with `--enable-raw-scpi`, and runs at
Observer access.

## Data Points

The monitor collects the following types of data points:

- **temperature**: Zone, cover, and heatsink temperatures
- **run_time**: Elapsed, remaining, and active time
- **run_action**: Run events (Stage, Cycle, Step, Holding, Ramping, Collected, Acquiring, Error, Ended, Aborted, Stopped, Starting)
- **run_status**: Current run status
- **run_state**: Run name and position, and the instrument state (`instrument_state`: Idle, Running, Error and so on), at connection, every five minutes, after run events in direct mode, and every 30 seconds after a Fatal error until it is Error (at most ten times)
- **connected**: Whether each configured machine is connected, every minute
- **instrument_error**: Messages from the instrument's Error topic, tagged with `severity` and `subsystem`, with `id`, `text`, `data`, the whole `line`, and the current `run_name`. Messages from the InstrumentServer's own code, such as Python exceptions, have only `line`, with newlines written as `\n`. Each is also sent to Matrix.
- **lamp**: LED status (temperature, current, voltage, junction temperature)
- **fluorescence**: Filter data collected during runs

## License

Licensed under the EUPL-1.2. See LICENSE.txt for details.

## Author

Constantine Evans
