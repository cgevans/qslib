#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
DEPLOY=$ROOT/qs-monitor/packaging/qs-monitor-deploy
TEMPORARY=$(mktemp -d)
LOCK_PID=
cleanup() {
    if [ -n "$LOCK_PID" ]; then
        kill "$LOCK_PID" 2>/dev/null || true
        wait "$LOCK_PID" 2>/dev/null || true
    fi
    chmod -R u+w "$TEMPORARY" 2>/dev/null || true
    rm -rf "$TEMPORARY"
}
trap cleanup EXIT HUP INT TERM

DOWNLOADS=$TEMPORARY/downloads
BIN=$TEMPORARY/bin
INSTALL_ROOT=$TEMPORARY/opt/qs-monitor
STATE_ROOT=$TEMPORARY/var/lib/qs-monitor
CONFIG=$TEMPORARY/etc/qs-monitor/config.toml
UNIT=$TEMPORARY/etc/systemd/qs-monitor.service
DEPLOY_COMMAND=$TEMPORARY/sbin/qs-monitor-deploy
DEPLOY_LOCK=$TEMPORARY/run/lock/qs-monitor-deploy.lock
SERVICE_STATE=$TEMPORARY/service-state
CURL_LOG=$TEMPORARY/curl-log
DEPLOY_TMPDIR=$TEMPORARY/deploy-tmp
mkdir -p "$DEPLOY_TMPDIR" "$DOWNLOADS" "$BIN" "$(dirname "$CONFIG")" "$(dirname "$DEPLOY_LOCK")"
printf '%s\n' '[[machines]]' 'name = "test"' 'host = "127.0.0.1"' > "$CONFIG"
printf '%s\n' inactive > "$SERVICE_STATE"

cat > "$BIN/curl" <<'EOF'
#!/bin/sh
set -eu
output=
url=
while [ "$#" -gt 0 ]; do
    case "$1" in
        --output) output=$2; shift 2 ;;
        --*) shift ;;
        *) url=$1; shift ;;
    esac
done
printf '%s\n' "$url" >> "$FAKE_CURL_LOG"
cp "$FAKE_DOWNLOADS/$(basename "$url")" "$output"
if [ -n "${FAKE_CURL_SIGNAL:-}" ]; then
    kill -s "$FAKE_CURL_SIGNAL" "$PPID"
fi
EOF
chmod +x "$BIN/curl"

cat > "$BIN/systemctl" <<'EOF'
#!/bin/sh
set -eu
if [ -n "${FAIL_ACTION:-}" ] && [ "$1" = "$FAIL_ACTION" ]; then
    if [ -z "${FAIL_ACTION_MARKER:-}" ] || [ ! -f "$FAIL_ACTION_MARKER" ]; then
        [ -z "${FAIL_ACTION_MARKER:-}" ] || : > "$FAIL_ACTION_MARKER"
        exit 1
    fi
fi
case "$1" in
    stop)
        printf '%s\n' inactive > "$SERVICE_STATE"
        ;;
    daemon-reload|enable)
        ;;
    start)
        if [ -n "${FAKE_START_SIGNAL:-}" ]; then
            kill -s "$FAKE_START_SIGNAL" "$PPID"
        fi
        current=$(basename "$(readlink -f "$QS_MONITOR_INSTALL_ROOT/current")")
        case "$current" in
            "${FAIL_VERSION:-}"-*)
                if [ "${FAIL_MODE:-failed}" = timeout ]; then
                    printf '%s\n' activating > "$SERVICE_STATE"
                else
                    printf '%s\n' failed > "$SERVICE_STATE"
                    exit 1
                fi
                ;;
            *) printf '%s\n' active > "$SERVICE_STATE" ;;
        esac
        ;;
    is-active)
        [ "$(cat "$SERVICE_STATE")" = active ]
        ;;
    is-failed)
        [ "$(cat "$SERVICE_STATE")" = failed ]
        ;;
    --no-pager)
        printf 'fake service state: %s\n' "$(cat "$SERVICE_STATE")"
        ;;
    *) exit 2 ;;
esac
EOF
chmod +x "$BIN/systemctl"

make_bundle() {
    version=$1
    executable=${2:-yes}
    work=$TEMPORARY/bundle-$version
    rm -rf "$work"
    mkdir -p "$work"
    sed "s/@VERSION@/$version/" > "$work/qs-monitor" <<'EOF'
#!/bin/sh
case "${1:-}" in
    --version) printf '%s\n' 'qs-monitor @VERSION@' ;;
    --check-config)
        [ -f "$3" ] || exit 1
        ! grep -q invalid "$3"
        ;;
    *) exit 0 ;;
esac
EOF
    if [ "$executable" = yes ]; then
        chmod 0755 "$work/qs-monitor"
    else
        chmod 0644 "$work/qs-monitor"
    fi
    printf '\177ELFfake ARM qslib-server %s\n' "$version" > "$work/qslib-server-armv7"
    chmod 0755 "$work/qslib-server-armv7"
    cp "$DEPLOY" "$work/qs-monitor-deploy"
    printf '\n# deploy-version %s\n' "$version" >> "$work/qs-monitor-deploy"
    chmod 0755 "$work/qs-monitor-deploy"
    cp "$ROOT/qs-monitor/packaging/qs-monitor.service" "$work/qs-monitor.service"
    printf '# bundle-version %s\n' "$version" >> "$work/qs-monitor.service"
    cp "$ROOT/qs-monitor/INSTALL.md" "$work/INSTALL.md"
    cp "$ROOT/qs-monitor/LICENSE.txt" "$work/LICENSE.txt"
    cp "$ROOT/qs-monitor/example-conf.toml" "$work/example-conf.toml"
    tag=v$version
    asset=qs-monitor-$tag-x86_64-unknown-linux-gnu.tar.gz
    tar -czf "$DOWNLOADS/$asset" -C "$work" \
        qs-monitor qslib-server-armv7 qs-monitor.service qs-monitor-deploy \
        example-conf.toml INSTALL.md LICENSE.txt
    expected_members=$(printf '%s\n' \
        INSTALL.md \
        LICENSE.txt \
        example-conf.toml \
        qs-monitor \
        qs-monitor-deploy \
        qs-monitor.service \
        qslib-server-armv7)
    actual_members=$(tar -tzf "$DOWNLOADS/$asset" | LC_ALL=C sort)
    [ "$actual_members" = "$expected_members" ] || {
        printf '%s\n' 'test bundle has unexpected members' >&2
        exit 1
    }
    (cd "$DOWNLOADS" && sha256sum "$asset" > "$asset.sha256")
}

run_deploy() {
    deploy_status=0
    env \
        PATH="$BIN:$PATH" \
        TMPDIR="$DEPLOY_TMPDIR" \
        FAKE_DOWNLOADS="$DOWNLOADS" \
        FAKE_CURL_LOG="$CURL_LOG" \
        FAKE_CURL_SIGNAL="${FAKE_CURL_SIGNAL:-}" \
        FAKE_START_SIGNAL="${FAKE_START_SIGNAL:-}" \
        FAIL_VERSION="${FAIL_VERSION:-}" \
        FAIL_MODE="${FAIL_MODE:-}" \
        FAIL_ACTION="${FAIL_ACTION:-}" \
        FAIL_ACTION_MARKER="${FAIL_ACTION_MARKER:-}" \
        SERVICE_STATE="$SERVICE_STATE" \
        QS_MONITOR_TEST_MODE=1 \
        QS_MONITOR_INSTALL_ROOT="$INSTALL_ROOT" \
        QS_MONITOR_STATE_ROOT="$STATE_ROOT" \
        QS_MONITOR_CONFIG="$CONFIG" \
        QS_MONITOR_UNIT_FILE="$UNIT" \
        QS_MONITOR_DEPLOY_COMMAND="$DEPLOY_COMMAND" \
        QS_MONITOR_DEPLOY_LOCK="$DEPLOY_LOCK" \
        QS_MONITOR_SYSTEMCTL="$BIN/systemctl" \
        QS_MONITOR_READY_TIMEOUT=1 \
        QS_MONITOR_REPOSITORY_URL=https://release.invalid/qslib \
        "$DEPLOY" "$@" || deploy_status=$?
    if find "$DEPLOY_TMPDIR" -mindepth 1 | grep -q .; then
        printf 'deployment left its download directory behind: %s\n' "$*" >&2
        exit 1
    fi
    return "$deploy_status"
}

multiline_tag=$(printf 'v1.2.3\n/../../escape')
for invalid in v1 v1.2 v01.2.3 v1.2.3-01 v1.2.3/../../escape 'v1.2.3 bad' "$multiline_tag"; do
    if run_deploy "$invalid" 2>"$TEMPORARY/invalid-version-error"; then
        printf 'invalid tag unexpectedly succeeded: %s\n' "$invalid" >&2
        exit 1
    fi
    grep -q 'version must be valid SemVer' "$TEMPORARY/invalid-version-error"
done

if run_deploy rollback 0.15.2 2>"$TEMPORARY/no-releases-error"; then
    printf '%s\n' 'rollback without a releases directory unexpectedly succeeded' >&2
    exit 1
fi
grep -q 'rollback version must identify exactly one installed release' \
    "$TEMPORARY/no-releases-error"

make_bundle 0.15.2
: > "$CURL_LOG"
FAKE_CURL_SIGNAL=TERM
export FAKE_CURL_SIGNAL
signal_status=0
run_deploy v0.15.2 2>/dev/null || signal_status=$?
unset FAKE_CURL_SIGNAL
[ "$signal_status" -eq 143 ] || {
    printf 'deployment exited with status %s after SIGTERM, expected 143\n' "$signal_status" >&2
    exit 1
}
requests=$(awk 'END { print NR }' "$CURL_LOG")
[ "$requests" -eq 1 ] || {
    printf 'deployment made %s downloads after SIGTERM, expected to stop at 1\n' "$requests" >&2
    exit 1
}

run_deploy v0.15.2
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.15.2-*) ;;
    *) exit 1 ;;
esac
grep -q '# deploy-version 0.15.2' "$DEPLOY_COMMAND"

make_bundle 0.15.3
FAIL_ACTION=stop
FAIL_ACTION_MARKER=$TEMPORARY/fail-stop-once
export FAIL_ACTION FAIL_ACTION_MARKER
if run_deploy v0.15.3; then
    printf '%s\n' 'deployment continued after failing to stop the current service' >&2
    exit 1
fi
unset FAIL_ACTION
unset FAIL_ACTION_MARKER
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.15.2-*) ;;
    *) printf '%s\n' 'failed stop changed the active release' >&2; exit 1 ;;
esac

FAIL_ACTION=daemon-reload
FAIL_ACTION_MARKER=$TEMPORARY/fail-daemon-reload-once
export FAIL_ACTION FAIL_ACTION_MARKER
if run_deploy v0.15.3; then
    printf '%s\n' 'deployment with a failed daemon-reload unexpectedly succeeded' >&2
    exit 1
fi
unset FAIL_ACTION
unset FAIL_ACTION_MARKER
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.15.2-*) ;;
    *) printf '%s\n' 'early activation rollback did not restore 0.15.2' >&2; exit 1 ;;
esac
grep -q '# bundle-version 0.15.2' "$UNIT"

make_bundle 0.15.3
LOCK_READY=$TEMPORARY/lock-ready
LOCK_RELEASE=$TEMPORARY/lock-release
(
    exec 8>"$DEPLOY_LOCK"
    flock 8
    : > "$LOCK_READY"
    while [ ! -f "$LOCK_RELEASE" ]; do
        sleep 0.01
    done
) &
LOCK_PID=$!
while [ ! -f "$LOCK_READY" ]; do
    kill -0 "$LOCK_PID" 2>/dev/null || {
        printf '%s\n' 'lock holder exited before acquiring the lock' >&2
        exit 1
    }
    sleep 0.01
done
if run_deploy v0.15.3 2>"$TEMPORARY/lock-error"; then
    printf '%s\n' 'concurrent deployment unexpectedly succeeded' >&2
    exit 1
fi
grep -q 'another deployment is in progress' "$TEMPORARY/lock-error"
: > "$LOCK_RELEASE"
wait "$LOCK_PID"
LOCK_PID=

asset=qs-monitor-v0.15.3-x86_64-unknown-linux-gnu.tar.gz
tar -czf "$DOWNLOADS/$asset" -C "$TEMPORARY/bundle-0.15.3" \
    qs-monitor qs-monitor.service qs-monitor-deploy example-conf.toml INSTALL.md
(cd "$DOWNLOADS" && sha256sum "$asset" > "$asset.sha256")
if run_deploy v0.15.3; then
    printf '%s\n' 'incomplete bundle unexpectedly succeeded' >&2
    exit 1
fi

make_bundle 0.15.3
printf '%064d  %s\n' 0 qs-monitor-v0.15.3-x86_64-unknown-linux-gnu.tar.gz \
    > "$DOWNLOADS/qs-monitor-v0.15.3-x86_64-unknown-linux-gnu.tar.gz.sha256"
if run_deploy v0.15.3; then
    printf '%s\n' 'bad checksum unexpectedly succeeded' >&2
    exit 1
fi

make_bundle 0.15.3
FAIL_VERSION=0.15.3
FAIL_MODE=timeout
export FAIL_VERSION FAIL_MODE
if run_deploy v0.15.3; then
    printf '%s\n' 'readiness failure unexpectedly succeeded' >&2
    exit 1
fi
unset FAIL_VERSION
unset FAIL_MODE
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.15.2-*) ;;
    *) printf '%s\n' 'automatic rollback did not restore 0.15.2' >&2; exit 1 ;;
esac
grep -q '# bundle-version 0.15.2' "$UNIT" || {
    printf '%s\n' 'automatic rollback did not restore the previous unit' >&2
    exit 1
}
grep -q '# deploy-version 0.15.2' "$DEPLOY_COMMAND" || {
    printf '%s\n' 'failed activation replaced the deploy command' >&2
    exit 1
}

run_deploy v0.15.3
grep -q '# deploy-version 0.15.3' "$DEPLOY_COMMAND"
if run_deploy rollback '../0.15.2'; then
    printf '%s\n' 'unsafe rollback version unexpectedly succeeded' >&2
    exit 1
fi
run_deploy rollback 0.15.2
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.15.2-*) ;;
    *) printf '%s\n' 'explicit rollback did not select 0.15.2' >&2; exit 1 ;;
esac
grep -q '# deploy-version 0.15.2' "$DEPLOY_COMMAND"

make_bundle 0.15.4 no
if run_deploy v0.15.4; then
    printf '%s\n' 'non-executable artifact unexpectedly succeeded' >&2
    exit 1
fi

printf '%s\n' invalid >> "$CONFIG"
make_bundle 0.15.5
if run_deploy v0.15.5; then
    printf '%s\n' 'invalid configuration unexpectedly succeeded' >&2
    exit 1
fi
sed -i '/invalid/d' "$CONFIG"

for version in 0.15.4 0.15.5 0.15.6 0.15.7; do
    make_bundle "$version"
    run_deploy "v$version"
done
count=$(find "$INSTALL_ROOT/releases" -mindepth 1 -maxdepth 1 -type d | wc -l)
[ "$count" -eq 4 ] || {
    printf 'release retention kept %s directories, expected 4\n' "$count" >&2
    exit 1
}

make_bundle 0.16.0-pre1
run_deploy v0.16.0-pre1
make_bundle 0.16.0
run_deploy v0.16.0
run_deploy rollback 0.16.0-pre1
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.16.0-pre1-*) ;;
    *) printf '%s\n' 'explicit rollback did not select 0.16.0-pre1' >&2; exit 1 ;;
esac
run_deploy rollback 0.16.0
case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
    0.16.0-pre1-*) printf '%s\n' 'rollback to 0.16.0 selected the prerelease' >&2; exit 1 ;;
    0.16.0-*) ;;
    *) printf '%s\n' 'explicit rollback did not select 0.16.0' >&2; exit 1 ;;
esac

check_activated() {
    expected=$1
    case "$(basename "$(readlink -f "$INSTALL_ROOT/current")")" in
        "$expected"-*) ;;
        *) printf 'release %s was not active after SIGTERM during activation\n' "$expected" >&2; exit 1 ;;
    esac
    [ "$(cat "$SERVICE_STATE")" = active ] || {
        printf '%s\n' 'service was not active after SIGTERM during activation' >&2
        exit 1
    }
    [ -f "$STATE_ROOT/successful-releases/$(basename "$(readlink -f "$INSTALL_ROOT/current")")" ] || {
        printf '%s\n' 'success marker missing after SIGTERM during activation' >&2
        exit 1
    }
    if find "$STATE_ROOT" -maxdepth 1 -name '.unit-backup.*' | grep -q .; then
        printf '%s\n' 'unit backup left behind after SIGTERM during activation' >&2
        exit 1
    fi
    grep -q "^# deploy-version $expected\$" "$DEPLOY_COMMAND" || {
        printf '%s\n' 'deploy command not updated after SIGTERM during activation' >&2
        exit 1
    }
}

make_bundle 0.16.1
FAKE_START_SIGNAL=TERM
export FAKE_START_SIGNAL
run_deploy v0.16.1 || {
    printf '%s\n' 'deployment failed after SIGTERM during activation' >&2
    exit 1
}
check_activated 0.16.1
run_deploy rollback 0.16.0 || {
    printf '%s\n' 'rollback failed after SIGTERM during activation' >&2
    exit 1
}
check_activated 0.16.0
unset FAKE_START_SIGNAL

printf '%s\n' 'deployment integration tests passed'
