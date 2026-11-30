<!--
SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>

SPDX-License-Identifier: EUPL-1.2
-->

# Changelog

## Version 0.16.0-alpha.1

*This section was written by an LLM (Claude Fable 5.2) for Constantine Evans,
condensing longer entries that were partly written with LLM assistance.
Changes are relative to 0.15.3.*

### Main changes

- Added qslib-server, an optional HTTP server that runs on the instrument,
  and support for it in `Machine` (`backend="qslib"`, or `backend="auto"` to
  probe for it). Direct SCPI remains the default. See "qslib-server" below.
- Copying a run from the machine is faster and tolerates interruption: files
  are read in groups, a later sync copies only new and changed files, and
  acquisition images can be left out.
- Several faults in reading the instrument's replies are fixed. They could
  make a command time out, or hold up every later reply on the connection.
- Stopping and aborting runs no longer fail or time out when the run has in
  fact stopped.
- Added protocol timing estimates (`qslib.timing`) and `Step.ramp_rate`.
- Experimental communication support for the QuantStudio 6 Pro (firmware
  1.4.0). Note that support is currently very rudimentary.

### Changes that may require changes to your code

- `Stage.label` is now `Stage.instrument_label`, with no alias. It is the
  stage's label in the instrument's protocol format, not a description.
- `Stage.stepped_ramp(points_per_step=n)` now emits `n` separate steps rather
  than one step repeated `n` times. The instrument holds for the full time
  before collecting at each point of a repeated step, so each point took
  about twice as long as asked for. Temperatures and requested times are
  unchanged. `Protocol.validate` warns about a collecting step with a repeat.
- `Protocol.dataframe` had the names of its cycle and step index levels the
  wrong way round. The index is now named `stage, cycle, step, point`, in the
  order the data always had.
- The `seconds` and `hours` columns of `Experiment.events` are now numbers in
  those units. They were durations.
- `RunStatus.point` is -1 when no run is in progress. It used to keep the
  last point of the previous run.
- A protocol read from `tcprotocol.xml` (`Protocol.from_xml`) now has `pcr`
  off for every step. The file does not record the option, and it was set on.
- `Machine.define_protocol` and `Experiment.run` raise `ValueError` for a
  protocol name the instrument cannot run. Names may contain only letters,
  digits, `_` and `-`, must not start with `-`, and must not look like a
  boolean or a number other than a plain whole number. `Protocol.validate`
  warns about such names.
- `Experiment.run` on an instrument in the `Error` state raises
  `MachineInErrorError`, which lists the instrument's recent fatal errors and
  is not a subclass of `MachineBusyError`.
- `Machine.authenticate` raises `AuthError` for a rejected password, rather
  than `CommandError`.
- `Machine.restart_system` refuses to restart during a run unless given
  `force=True`.
- `Machine.stop_current_run` returns once the instrument shows that the stop
  has been requested, rather than when the run stops at the end of its cycle.
- `Experiment.run(overwrite="incomplete")` refuses to replace a run that
  completed but has not been collected, raising
  `AlreadyExistsUncollectedError`. `overwrite=True` still replaces it.
- `Experiment.sync_from_machine` raises `SyncIncompleteError` when some files
  could not be copied. Such failures were only logged before.
- The `include_tiffs` argument of `Experiment.sync_from_machine` is replaced
  by `include_images`. The old name still works, with a `DeprecationWarning`.
- Removed `Machine.generate_random_key`. Its `RAND?` command does different
  things on different firmware versions.
- Removed the `monitor` extra and the `qs-monitor` console script, whose
  module was not part of the package. qs-monitor is a separate program.
- Linux wheels are built for manylinux 2.28 (glibc 2.28 or later) rather
  than manylinux 2014.

### Running and controlling the instrument

- `Machine.abort_current_run` succeeds when the instrument's `AbortRun` fails
  with an internal error or `NoSuchFlag` after the run has stopped, and then
  does the cleanup that `AbortRun` skipped. `AbortRun` is allowed two minutes
  to reply.
- `Machine.run_status` reports a paused run as `Paused`.
- `Machine.restart_system` now restarts the InstrumentServer along with the
  Android interface. Added `Machine.restart_machine`, which reboots the
  instrument's computer. The documentation of both describes what the
  instrument does with a run interrupted this way.
- Added `Machine.errors`, which returns entries of the instrument's error
  log. `qslib machine-status` lists recent fatal errors for an instrument in
  the `Error` state, and `qslib machine-power` no longer describes such an
  instrument as running a run.
- `Experiment.run(overwrite=True)` now succeeds in replacing a run folder
  that has not been collected, and no longer takes a folder whose name only
  ends with the run's name as an existing run.
- Added `Experiment.change_plate_setup`, which replaces the samples in the
  plate setup of a run on the machine, and `Machine.get_plate_setup` and
  `Machine.set_plate_setup`.
- `Machine.run_command` and `Machine.run_command_to_bytes` take a reply
  timeout for long-running commands.
- `QSConnection.set_access_level` accepts access level names in any case.

### Protocols

- Added `Step.ramp_rate`, a percentage of the run mode's ramp rate.
- Added `qslib.timing`, `Protocol.estimate_timeline` and
  `Machine.get_timing_profile`, which estimate how long a protocol will take
  from the instrument's ramp and optics settings. No empirical ramp
  calibration is included. `Protocol.dataframe` and `Stage.dataframe` remain
  a simple view with a fixed ramp rate.
- Fixed stage labels and protocol names that need quoting being written
  unquoted, so that the instrument rejected the protocol, and stage labels
  being dropped when a protocol was read back from the instrument.
- `Protocol` copies the list of stages it is given, and `Protocol.validate`
  no longer changes stages shared with another protocol.
- Fixed reading the protocol name from a run's message log, which took the
  run name instead.

### Copying run data

- `Experiment.sync_from_machine` compares file sizes as well as modification
  times, never leaves a partly copied file in place, and records what it has
  copied (in `.qslib-transfer.json`, which is not saved into EDS files) so
  that later syncs skip unchanged files. It takes a `progress` callback.
- `Experiment.sync_from_machine` works after the instrument has collected
  the run, updating from the stored EDS file. If the instrument is still
  writing that file, it raises `RunBeingCollectedError`, and the sync can be
  repeated later.
- `Experiment.from_running` copies the run folder file by file, as a sync
  does, rather than as one archive, which failed if the instrument deleted a
  file meanwhile. `method="zip"` or `method="files"` chooses for
  `from_running` and `from_uncollected`.
- `include_images` is accepted by `Experiment.from_running`,
  `from_uncollected`, `from_machine_storage`, `from_machine` and
  `latest_from_machine`, by `Machine.load_run_from_storage`, and by
  `qslib copy` as `--images/--no-images`. Images are left out by default
  for a run that has not been collected, and included from storage. Where possible they
  are not transferred at all when left out.
- Added `Machine.read_files` and `Machine.read_dir_files`, which read many
  files in groups and leave out files that no longer exist, and
  `Machine.download_file`, which replaces the local copy only when the
  download is complete.
- `Machine.read_dir_as_zip` takes a `timeout` (10 minutes by default) and a
  list of `files`, and raises `FileNotFoundError` for a missing directory.
- `Machine.list_runs_in_storage` and `qslib get-eds` find a run given by its
  exact name. Only patterns ending in `*` matched before.

### Data and plots

- Polars 2 is allowed. Polars 1.21 remains the oldest version allowed.
- `Experiment.plot_over_time` again plots only the stages selected with
  `stages`. Every stage had been plotted since plotting moved to Polars.
- Fixed `Experiment.plot_over_time` failing for a run still in progress, and
  when given a sequence of axes.
- Fixed event annotations shading the periods when the drawer was shut
  rather than open.
- Stage lines are drawn whenever the stage boundary is in view, and are
  placed correctly for time units other than hours.
- A slice of stages with a negative step selects what the same `range`
  would. `plot_over_time_altair` takes the same stage selections as
  `plot_over_time`.
- `Experiment.stages` always has the same columns, exists for an experiment
  with no message log, and has an end time for a run that ended during its
  first stage.

### Instrument communication

- Instrument messages of several lines are received whole. Only their first
  line was kept before.
- A reply is no longer cut off after 30 seconds while its data is still
  arriving.
- Fixed replies that never reached their command, which then timed out:
  replies containing other tags inside a quoted value (such as the traceback
  of an instrument internal error), replies with a closing tag and no opening
  one, and error replies to commands the instrument could not parse.
- Fixed text that only resembles a tag, such as `<string>` or a Python
  object description in an error message, holding up that reply and every
  later one on the connection.
- A run progress reply with no stage, cycle or step, as between stages, is
  read rather than rejected.
- Fixed authentication failing when the instrument's challenge was made only
  of digits.

### qslib-server

- qslib-server is a single ARMv7 binary that runs on the instrument. Over
  HTTP it provides instrument status and control, runs, an event stream that
  can be resumed, the error log and system logs, file and archive transfers
  that can be continued after interruption, and, if enabled, raw SCPI.
  Requests carry a bearer token with an Observer or Controller role, and
  changes to the instrument can be disabled by server options. See the
  server documentation for details.
- `Machine(..., backend="qslib")` uses the server, on port 7500 by default,
  and `Machine` and `Experiment` then use it for what it offers.
  `Machine.ensure_server` installs and starts a supplied binary from a
  direct SCPI connection.
- `qslib.server.ServerClient` is the Python client. It calls the Rust
  client, `qslib::server_client`, which qs-monitor also uses.

### Rust crates

- New crate qslib-core holds the SCPI connection and parser shared by qslib,
  qslib-server and qs-monitor. The `qslib` crate depends on it.
- Removed the `simd` feature. `memchr` and winnow's `simd` feature are
  always used.
- `QSConnection::authenticate` returns a rejected password as
  `CommandError::CommandError`, and a timeout or disconnection as
  `CommandError::ParseResponseError`, rather than
  `CommandError::InternalError`.
- `QSConnection::stop_current_run`, `stop_run`, `abort_current_run` and
  `abort_run` behave as the `Machine` methods above do.
- `QSConnection::get_running_protocol_string` fails unless the instrument
  returns exactly a name, sample volume and run mode.
- Removed `MsgReceiveError::MismatchedCloseTag` and
  `MsgReceiveError::UnexpectedCloseTag`, which no longer occur.
- Added `ErrorLogQuery`, `ErrorCountQuery`, `ErrorLogEntry` and
  `RunProgress::reports_no_stage`.

### qs-monitor and releases

- qs-monitor is released as a Linux x86-64 bundle with the matching
  qslib-server binary and an installer. See `qs-monitor/CHANGELOG.md` for
  its changes.
- Releases include a static ARMv7 `qslib-server` binary and the qs-monitor
  bundle, with SHA-256 checksums.

## Version 0.15.3

- Fixed `SmoothWindowMean` and `SmoothEMWMean` bugs. By default from 0.14.0 these used
  Polars processors, which smoothed by time without properly grouping. Pre-0.14.0, and
  using Pandas processors, filter_sets could be inadvertently merged together (though not
  different wells). `SmoothEMWMean` also now gives Polars its `min_periods`, `adjust` and
  `ignore_na` settings, which had been silently left at the Polars defaults.
- Polars 1.21 or later is now required, for `min_samples` and `check_sortedness`.
- `Experiment.latest_from_machine` now accepts a host name string, like the other
  methods that take a machine.
- `Experiment.plot_over_time` now plots lines in the order the samples (or wells) and
  filter sets were given, so that colors follow that order and match between plots. This was a
  0.14.0 regression.
- `Experiment.plot_over_time_altair` now accepts well names as well as sample names, as
  `Experiment.plot_over_time` does.
- Removed a stray `print` of the y-axis label from `Experiment.plot_over_time`.
- Fixed `Experiment.abort` when the experiment already has a machine.
- Loading an experiment no longer prints a Polars warning about column sortedness.
- Added commands for querying and setting the status led.
- Compress EDS archives written by `Experiment.save_file()` with ZIP deflate, including file and in-memory outputs.
- Moved the canonical documentation URL to `https://docs.costi.net/qslib/`
  and added a GitHub Pages deployment workflow.
- Made Forgejo runner labels configurable and namespaced persistent caches by
  forge, preventing the Codeberg and git.costi.net runners from sharing cache
  volumes.
- Restricted release publication to one explicitly selected forge, limited
  intermediate wheel artifacts to one-day retention, and stopped mirroring
  wheels into Forgejo Packages or attaching them permanently to Forgejo
  releases.

## Version 0.15.2


### Protocol fixes

- Correct collection-filter attributes in `tcprotocol.xml` for hacform filter strings.

### Communication fixes

- Treat zero-byte reads as disconnects.
- Resynchronize malformed messages at newline boundaries.
- Bound response waits and make Python waits interruptible.
- End log subscriptions when the connection closes.
- Prevent response-channel backpressure from blocking the receive loop or dropping terminal responses.
- Report response parse failures when their identifier is recoverable.

### Stage identity fixes

- Add raw stage names to `RunStatus` and distinguish `PRERUN` from `POSTRUN` positions.
- Use Polars APIs for Altair stage selection.
- Warn when collected-data stage values are nonnumeric.

## Version 0.15.1


### Data fixes

- Fix `welldata` / `filter_data` time columns on v1-spec EDS files. In 0.15.0 the v1 codepath was rewritten to go through `filter_data_polars` (which emits `Datetime[ms, UTC]`) and reformat back to the legacy pandas multi-index; the timestamp conversion assumed `astype("int64")` returned nanoseconds, so it divided by 1e9 and produced timestamps 1e6× too small (and huge negative `seconds`/`hours`). Now uses a time-unit-agnostic subtraction from the Unix epoch.
- Add `temperatures_polars_wide` for callers that need the 0.14-era wide schema (`timestamp` as `Datetime[ms, UTC]`, one column per `(kind, zone)` — `sample_1..N`, `heatsink`, `cover`, `block_1..N`). `temperatures_polars` itself remains long-format (the intentional 0.15 default), now also with a `time` column derived from `timestamp`.

## Version 0.15.0

Robustness improvements to communication, consolidation of parsing into Rust, and a new quant/calibration data pipeline:

### Communication fixes

- Fix READY message read to handle partial TCP reads (TCP does not guarantee message boundaries).
- Fix double newline on command send when content already has a trailing newline.
- Fix quoted string parser to handle backslash escape sequences (`\"`, `\\`, `\n`, `\t`).
- Fix ErrorResponse parser to handle errors without brackets.
- Fix Rust parser tag character set to include underscore (e.g. `<quote_reply>`).
- Fix DRAW? returning "false" instead of "Open" by not coercing open/closed to Bool in response parser.
- Add single-quote string support to Rust parser.
- Extend boolean parsing to cover all server-recognized forms (yes/no, on/off, open/close).
- Extend command name character set to include `+`, `-`, `~`, `<` (e.g. `SUBS+`, `FLAG-`).
- Add WARNing response type to Rust parser.
- Add tag stack timeout to message receiver, preventing unclosed tags from absorbing all subsequent messages.
- Send QUIT command on disconnect for clean server-side cleanup.
- Handle auth-required gracefully in `Machine.connect()` with a clear error message for remote connections.
- Handle `ExclusiveAccess` and `AccessGiven` errors as specific exception subclasses.

### Data and protocol fixes

- Fix IncrementCycle/IncrementStep defaults to match server (default=2, not 1).
- Fix SampleTemperatures separator mismatch in multicomponent data parsing.
- Remove overly strict temperature zone and plate type assertions.
- Parameterize plate type in `Experiment._new_xml_files` instead of hardcoding 96-well.

### New features

- Consolidate Python parsing to Rust: `AccessLevel`, `FilterSet`, `SCPICommand`, `PlateSetup` all now handled in Rust; `pyparsing` dependency removed.
- Add Rust quant/calibration file parsers and filterdata reconstruction from quant + calibrations (matches filterdata.xml to <0.1 error).
- Add ROI calibration parsing and TIFF-to-quant processing pipeline (exact match to instrument output).
- Migrate `FilterDataCollection` loading and timestamp-setting to Rust.
- Dynamic zone count querying via `Machine.get_zone_count()` instead of hardcoded 6.
- Expose server random key auth mechanism via `Machine.generate_random_key()`.
- Validate READY message capabilities on connection.
- Make `subscribe_log()` actually send SUBS+ command to the server.
- Parse MESSage timestamp structurally in `LogMessage`.
- Extend `Subscribe` command builder with timestamp and multi-topic support.
- Add exclusive and stealth flags to `AccessLevelSet` command.

### Testing

- ~226 new tests across Rust and Python, covering communication, parsing, plate setup, processors, and machine logic.

### Security

- Update `rustls-webpki` 0.102 → 0.103 to fix four advisories: CRL distribution-point matching (RUSTSEC-2026-0049), URI name-constraint bypass (RUSTSEC-2026-0098), wildcard name-constraint bypass (RUSTSEC-2026-0099), and reachable panic in CRL parsing (RUSTSEC-2026-0104).
- Bump `bytes` to 1.11.1 (integer overflow in `BytesMut::reserve`, RUSTSEC-2026-0007), `quinn-proto` to 0.11.14 (QUIC endpoint DoS, RUSTSEC-2026-0037), and `time` to 0.3.47 (stack-exhaustion DoS, RUSTSEC-2026-0009).
- Port `qs-monitor` from `matrix-sdk` 0.9 to 0.16, fixing three advisories: encrypted-event sender spoofing (RUSTSEC-2025-0041), panic in `RoomMember::normalized_power_level()` (RUSTSEC-2025-0065), and DoS via custom `m.room.join_rules` events (RUSTSEC-2025-0135).

### Build

- Vendor `matrix-sdk` 0.16 with `#![recursion_limit = "512"]` added to work around [rust-lang/rust#152942](https://github.com/rust-lang/rust/issues/152942) (query-depth overflow on rustc 1.94+ due to matrix-sdk's deeply nested `#[tracing::instrument]` async chain picking up an extra `ManuallyDrop` layer).
- `qs-monitor/src/main.rs` gets the same attribute to raise the trait-solver limit for `Send`-ness of `Client::sync()` when passed to `tokio::spawn`.

### CI

- Bump GitHub Actions past the Node.js 20 deprecation: `actions/checkout` v4→v6, `setup-python` v5→v6, `upload-artifact` v4→v7, `download-artifact` v4→v8, `extractions/setup-just` v2→v4, `astral-sh/setup-uv` v7→v8.1.0, `codecov/codecov-action` v5→v6.
- Fix wheel-test jobs on Linux: `RUSTC_WRAPPER=sccache` was leaking from `maturin-action` into subsequent `uv sync` invocations where sccache isn't on PATH, failing silently on macOS (sccache pre-installed) but breaking Linux. Now overridden per-step.
- Drop macOS x86_64 (Intel) from the wheel matrix (<8 Darwin downloads/month across all arches on PyPI).

## Version 0.14.0

A significant reorganization:

- Core communication and parsing code in Rust.
- Polars dataframe support, in addition to pandas.
- A new, rust-based qs-monitor with improved reliability and a matrix bot with commands.
- Altair plotting support.
- Numerous bug fixes and improvements.
- Python 3.10 is now the minimum supported Python.

## Version 0.13.0

- Add `PlateSetup.from_picklist` method to generate a PlateSetup from a Kithairon PickList, if Kithairon is installed.
- Improve ssl support for monitor.
- Have monitor complain to matrix if it exits unexpectedly.
- Fix compile_eds when there is no folder to compile (if, eg, something else has already compiled the EDS).

## Version 0.12.0

- `Machine.block` command to directly control block temperatures.
- Certificate support for SSL, and new connection recommendations.
- Stage lines and event spans now are now not plotted if they are outside of the selected time range / stages.
- `Step` now supports repeats.
- `Stage.stepped_ramp` can now take multiple data points per temperature.
- Fix hanging connection bug.

## Version 0.11.0

- Initial support for 384-well blocks, at least in data/file reading.
- Initial support for v2.0 EDS specification machines (eg, QS6Pro), at least in data/file reading.
- Parsing of multicomponent data for v1 and v2 machines, and partial analysis data for v1 machines.
- Available data is shown in experiment information.
- Change license to EUPL-1.2.
- Fixes for new matplotlib versions.
- Support for Python 3.12.

## Version 0.10.1

- SSL/non-SSL autoconnection speed improvements
- Drawer/cover annotation improvements

## Version 0.10.0

- Add annotations to plots for drawer and cover open and close events.
- Add support for SSL / firmware 1.3.4.

## Version 0.9.4

- Fix multi-temperature plotting bug.

## Version 0.9.3

- Update dependencies, convert to pyproject.toml.
- Fix cycle selection and direct pandas selection for normalization processes.

## Version 0.9.2

- Fix a communications bug where a packet that can cause commands to hang in certain rare situations.

## Version 0.9.1

- Minor bug fixes and dependency updates (to fix pandas errors).
- Fixes to support Pandas 2.0.
- Ensure that some invalid characters are not used in machine names.
- Check for files with and without spaces on machine when loading a new experiment (in case run was started outside of qslib).
- Parse IOError messages from the machine.

## Version 0.9.0

- Fix `Stage.stepped_ramp` when all temperature increments are the same, but temperatures are not.
- Add a `start_increment` option to `Stage.stepped_ramp` for cases where the user does not want the
  ramp to actually start at the starting temperature, but at the first increment away from it (eg,
  when continuing a previous ramp).
- Ensure that units are delta units when appropriate in protocols, regardless of whether the user
  entered them as delta units (eg, so "2°C" will work as a temperature step).

## Version 0.8.2

- Add check for existing, completed EDS files with same name, and option to `Experiment.run` to overwrite completed or working files.
- Fix XML protocol parsing bug for increment units with non-qslib EDS files.
- Fix stage lines in plots.
- Improve error messages.

## Version 0.8.1

- Fix bug with BytesIO not being recognized by `Experiment.save_file`.

## Version 0.8.0

- Ensure that protocols don't have incorrect stage index and label information when being sent to machine.
- MachineStatus now includes temperature information, as does the `qslib machine-status` CLI command.
- `Experiment.sync_from_machine` can exclude tiffs, and has better logging.
- Custom steps are now approximated in xml files, keeping them somewhat compatible with the machine's android interface.
- Several testing and documentation improvements.
- Python 3.11 fixes.

## Version 0.7.1

- QSLib-initiated experiments should now be partially compatible with the machine's android interface. Status, time, and the (possibly approximate) protocol should be displayed. Data and samples will likely not. Pause/resume/stop/open/close buttons on the interface should function properly.
- `Processor` and plotting improvements.

## Version 0.7.0

- `Protocol` now has `Protocol.stage`, and Stage now has `Stage.step`, to provide convenient, 1-indexed access,
  such that `protocol.stage[5]` of is stage 5 of `protocol`, not stage 6.
- `Protocol` now supports setting PRERUN and POSTRUN stages, as a series of SCPI commands. This allows
  the setting of things like idling temperatures and exposure times. It is not easily usable yet, however.
- `Experiment.change_protocol_from_now` allows convenient changes to a currently-running experiment.
- `Normalization` has been renamed to `Processor`. Plotting functions can take sequences of processors to
  process data. These now include:
  - Normalization as before: `NormByMeanPerWell`, `NormByMaxPerWell`
  - `SubtractMeanPerWell`: subtracts the mean of a particular region, applied to each well.
  - `SmoothEMWMean`: smooths data using Pandas' ExponentialMovingWindow.mean.
  - `SmoothWindowMean`: smooths data using Pandas' Rolling.mean or Window.mean.
- Some initial implementation changes to allow repeated steps (not stages).
- Fixes bug that prevented loading of some aborted runs.
- Fixes monitor's recording of temperatures.
- Experiment.all_filters uses data if it exists; Experiment.filter_strings as a convenience function alternative.
- SCPICommand parsing improvements.
- Protocol printing improvements.

## Version 0.6.3

- Fixes drawer check bug.

## Version 0.6.2

- Add checks for cover and drawer position after changing positions.

## Version 0.6.1

- Fix pyparsing 3.0.7 whitespace parsing problem (pyparsing/pyparsing#359).
- Use Hypothesis for some tests.

## Version 0.6.0

- Improved plots, including new `Experiment.plot_temperatures`.
- Comments in SCPI commands, allowing save/load of default filters in protocols
- Licensing switched to AGPL 3.0, CLA in docs.
- Command comment parsing, also used to store whether steps are using default filters.
- Example notebook
- Working parsing of Exposure commands
- Dependency version fixes

## Version 0.5.1

- `CustomStep.collect` (and subclasses, including `Step`) is now `CustomStep.collects`. The `collect` parameter for
  `Step` can now be `None`, which will collect data if the step has a filter setting (ie, if you want to collect the
  default `Protocol` filters, you need to use `collect=True`).
- `Stage.stepped_ramp` and `Stage.hold_for` are now safer in requiring some keyword arguments, are documented, and
  are more flexible.

## Version 0.5.0

- Units throughout protocols, thanks to Pint: you can now use strings like '1 hr' or '52 °C' when defining protocols.
- Automatic connections throughout Machine and Experiment, by default.
- Change safe titles from spaces-as-"-" to spaces-as-"_", consistent with machine.
- Deprecated paramiko tunnel.
- Documentation rewrite
- Implement EDS-file (in-progress and complete) synchronization for monitor.
- Reorganization of modules: common is no longer needed

## Version 0.4.1

- Allow setting of Experiment.sample_wells.
- Improve plotting code.

## Version 0.4.0

- Much faster `Experiment.sync_from_machine`, only transferring additional log
  entries rather than the entire log.
- Common plotting routines for fluorescence data.
- More reliable monitoring.
- More reliable connections, and testing.
- `Stage.stepped_ramp` convenience function.
- Fixes to bugs inhibiting exposure setting, and some basic
  implementations for this.
- Fixes to qs-monitor for cycle counts > 999 (and other large stage / step /
  cycle counts).

## Version 0.3.1

- CLI improvements.
- Fix qs-monitor and various functions when run titles have spaces in them.
- Improve tests and typing.

## Version 0.3.0

- Add qslib CLI, with some basic utility functions.
- Include calculation using 1.6°c/s ramp (standard mode default) in
  temperature protocols, initiating from 25°c. This makes experiment
  temperature data match reasonably well with protocol calculations.
  It needs to be expanded to handle different ramp rates and run
  modes, however.
- Added some tests.

## Version 0.2.0

- Add internal SSH tunnel support, so that this doesn't need to be set up
  separately, and can be configured with parameters to Machine.
- Fix mid-run syncing bugs related to directory creation.
- Handle some different inputs for Protocol creation.
- Try to handle spaces in names better; this is still a problem, howver.

## Version 0.1.1

Various small improvements and bug fixes.

## Version 0.1.0

Initial implementation of full communication (OK/NEXT/ERRor), Experiment
files, Machine connection interface. Adaptation of QSConnectionAsync to
use new communication. Move of monitor system into qslib.

## Version 0.0.0 / etc

Initial version of QSConnectionAsync and other low-level portions to
support rawquant and qpcr\_data\_updater.
