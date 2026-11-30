# Installing and upgrading qs-monitor

Published bundles target x86-64 GNU/Linux with systemd. They are built on
Ubuntu 24.04; the supported baseline is glibc 2.39 or newer, and musl is not
supported. Each bundle contains `qs-monitor`, the paired
`qslib-server-armv7`, `qs-monitor.service`, `qs-monitor-deploy`,
`example-conf.toml`, `INSTALL.md`, and `LICENSE.txt`.

Copy and edit `example-conf.toml` as `/etc/qs-monitor/config.toml` before the
first deployment. Keep Matrix's `session_file` (and its SQLite store) under
`/var/lib/qs-monitor/` so the systemd unit can write it. Deployment sets the
configuration to `root:qs-monitor` mode `0640`.

To let qs-monitor manage the instrument service, set the machine's
`server_port` (management requires it) and point each enabled machine at the
paired binary through the stable active-release path:

```toml
[[machines]]
name = "qpcr-example"
host = "qpcr-example"
server_port = 7500

[machines.server_management]
binary = "/opt/qs-monitor/current/qslib-server-armv7"
```

Rolling qs-monitor back then also selects the matching desired instrument
server. The monitor waits for an active run to finish before replacing a stale
server by default.

Install `qs-monitor-deploy` from a release bundle in
`/usr/local/sbin/qs-monitor-deploy`, then activate a release explicitly:

```console
sudo qs-monitor-deploy v0.16.0-alpha.1
```

The command verifies the bundle checksum, binary version, and configuration,
installs the release under `/opt/qs-monitor/releases/`, switches
`/opt/qs-monitor/current`, and waits for systemd readiness. If readiness fails
within 30 seconds, it restores the previous release. The installed deploy
helper is updated only after the new service is ready, and concurrent changes
are rejected using `/run/lock/qs-monitor-deploy.lock`.

Operational commands are:

```console
sudo qs-monitor-deploy status
sudo qs-monitor-deploy rollback
sudo qs-monitor-deploy rollback 0.16.0-alpha.1
```

The active release and the three preceding successful releases are retained.

When server management is not enabled, deploy qslib-server 0.16.0-alpha.1 or newer
first. qs-monitor requires epoch SSE IDs, an initial snapshot, and per-event
run context, advertised as `sse_initial_snapshot` and `sse_event_context`.
Older servers cannot safely classify replayed Temperature or Collected events.
