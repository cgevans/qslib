#!/usr/bin/env bash
set -euo pipefail

# Run from the verified public source checkout.
tag=$1
version=${tag#v}
output=$2
mkdir -p "$output/python" "$output/native"
uv tool run --from 'maturin==1.12.6' maturin sdist --out "$output/python"
sh qs-monitor/tests/deploy.sh
cargo package --locked -p qslib-core

server_target=armv7-unknown-linux-musleabihf
server_asset=qslib-server-$tag-$server_target
CARGO_TARGET_ARMV7_UNKNOWN_LINUX_MUSLEABIHF_LINKER=rust-lld \
    cargo build --locked -p qslib-server --target "$server_target" --profile min-size
binary=target/$server_target/min-size/qslib-server
case $(file -b "$binary") in
    *'ELF 32-bit'*'ARM'*'static-pie linked'*|*'ELF 32-bit'*'ARM'*'statically linked'*) ;;
    *) echo 'Expected a static ARMv7 binary' >&2; exit 1 ;;
esac
if readelf -lW "$binary" | grep INTERP || readelf -dW "$binary" | grep NEEDED; then
    echo 'Unexpected dynamic interpreter or dependencies' >&2
    exit 1
fi
install -m 0755 "$binary" "$output/native/$server_asset"

monitor_target=x86_64-unknown-linux-gnu
monitor_asset=qs-monitor-$tag-$monitor_target.tar.gz
cargo build --locked --release -p qs-monitor --target "$monitor_target"
monitor=target/$monitor_target/release/qs-monitor
test "$("$monitor" --version | awk '{print $2}')" = "$version"
bundle=$(mktemp -d)
trap 'rm -rf "$bundle"' EXIT
install -m 0755 "$monitor" "$bundle/qs-monitor"
install -m 0755 "$binary" "$bundle/qslib-server-armv7"
install -m 0755 qs-monitor/packaging/qs-monitor-deploy "$bundle/qs-monitor-deploy"
install -m 0644 qs-monitor/packaging/qs-monitor.service qs-monitor/example-conf.toml \
    qs-monitor/INSTALL.md qs-monitor/LICENSE.txt "$bundle/"
tar -czf "$output/native/$monitor_asset" -C "$bundle" \
    qs-monitor qslib-server-armv7 qs-monitor.service qs-monitor-deploy example-conf.toml INSTALL.md LICENSE.txt
expected_members=$(printf '%s\n' INSTALL.md LICENSE.txt example-conf.toml qs-monitor qs-monitor-deploy \
    qs-monitor.service qslib-server-armv7)
actual_members=$(tar -tzf "$output/native/$monitor_asset" | LC_ALL=C sort)
test "$actual_members" = "$expected_members"
(
    cd "$output/native"
    for asset in "$server_asset" "$monitor_asset"; do
        sha256sum "$asset" > "$asset.sha256"
        sha256sum -c "$asset.sha256"
    done
)
