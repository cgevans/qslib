# Changelog

## Version 0.16.0-alpha.1

*This section was edited by an LLM (Claude Opus 5.5) for Constantine Evans,
from entries partly written with LLM assistance.*

This is the first release of qs-monitor as a deployment bundle.

- Through qslib-server, the filter data files of a collection are read with
  one archive request where the server offers it.

- Messages on the instrument's Error topic are recorded as `instrument_error`
  points, with the severity and subsystem as tags and the identifier, text,
  data and whole line as fields, and are sent to Matrix in a shorter form.
  They no longer pass through the Run event conversion, which on the direct
  path dropped them if the run name could not be read, and they are no longer
  written as `run_action` points of type `error`. Run events named Error are
  unchanged.
- The `run_state` point has an `instrument_state` field (Idle, Running,
  Error and so on). The state is read every five minutes, and after a Fatal
  error every 30 seconds, up to ten times, until it is Error: the
  instrument counts the error, which is what puts it in the Error state,
  only after aborting any run.
- A Matrix message is sent when an instrument is found in the Error state,
  whether on connecting or later, and again every `error_reminder_hours`
  (default 24) while it stays there.
- A `connected` point is written for each machine every minute. A Matrix
  message is sent when a machine has been disconnected for
  `disconnect_alert_minutes` (default 60), and again when it reconnects.
- With `system_log_dir` set, the instrument's kernel log (`dmesg`) and
  logcat are copied to `<system_log_dir>/<machine>/<time>/` when it reports
  a Fatal error, with the error itself in `error.txt`. The newest
  `system_log_copies` (default 20) copies are kept for each machine. Reading
  them needs Controller access: in direct mode the monitor opens a separate
  Controller connection, and in qslib-server mode it uses the server's new
  system log resource.
- When qslib-server management reclaims a deployment lock left by an earlier
  qs-monitor that stopped mid-deployment, it also removes that deployment's
  leftover binary upload and backup and transfer check files on the
  instrument. Backups of the auth and legacy token files are kept, since they
  may hold tokens qs-monitor did not write, and their names are logged.
- In direct mode, status while the instrument reports no stage, cycle and
  step (at the start and end of a run and between stages) no longer fails.
  Matrix status says that no stage is reported.
- In direct mode, `!stop` returns once the instrument shows the stop as
  requested, rather than when the run stops at the end of its cycle, and
  `!abort` finishes an abort whose `AbortRun` failed after the run had been
  aborted, as qslib-server does.

- InfluxDB and Matrix delivery use bounded in-memory queues, each with one
  worker that retries with backoff. In qslib-server mode, a dropped connection
  resumes from the last queued event through the server's replay, and
  failures to fetch collected data are retried the same way. After five
  failures of the same event, it is delivered without its filter data.
  Malformed events are logged and skipped.
- Added qslib-server status and event input, alongside direct SCPI. Server
  features are checked individually, and the server's paths are found again
  after a reset or reconnection.
- Instrument timestamps and the run context at the time of each event are
  kept, including dynamic temperature zones, plate setup, fluorescence and run
  position.
- Added Matrix rendering of the current protocol, run position and estimated
  remaining time. Commands are accepted only in configured rooms. Control and
  raw SCPI commands must be enabled separately. `allowed_users` is optional for
  commands, in which case every member of a configured room may send them;
  verification still requires an explicit list of users.
- Added optional management of the instrument's qslib-server. qs-monitor can
  install the ARMv7 binary from its bundle, restart it after an instrument
  reboot, wait for a run to finish before updating it, and restore the
  previous binary if a replacement fails. It shares the instrument-side lock
  used by qslib, takes over a lock left by a crashed monitor, and waits between
  repeated failed attempts rather than writing to the instrument's flash
  memory every interval.
- Added optional capture of the TIFF images announced during a run, saved in
  the layout of an EDS file with a manifest for each run.
- Added systemd readiness and watchdog reporting, tied to the status worker.
  Shutdown is bounded, and the configuration is checked at startup.
- Release bundles are installed with `qs-monitor-deploy`, which checks the
  bundle's checksum and restores the previous release if the new one does not
  become ready. It can be interrupted while downloading and checking a
  release, but ignores HUP, INT and TERM once activation begins.
- qs-monitor now requires Rust 1.98 or later, and uses `matrix-sdk` from
  crates.io rather than the vendored copy added in 0.15.0. Rust 1.94 to 1.97
  cannot compile `matrix-sdk` 0.16 without the raised recursion limit
  ([rust-lang/rust#152942](https://github.com/rust-lang/rust/issues/152942)).
