#!/usr/bin/env bash
set -euo pipefail

# Install Rust with rustup from static.rust-lang.org and add it to the PATH of
# later steps.  Arguments are extra compilation targets.  Keep the version the
# same as the rust-ci image used in checks.yml.
toolchain=1.100.0
targets=()
for target in "$@"; do
    targets+=(--target "$target")
done
curl --proto '=https' --tlsv1.2 --fail --silent --show-error --retry 3 \
    https://static.rust-lang.org/rustup/rustup-init.sh |
    sh -s -- -y --profile minimal --default-toolchain "$toolchain" --no-modify-path ${targets[@]+"${targets[@]}"}
cargo_bin=${CARGO_HOME:-$HOME/.cargo}/bin
"$cargo_bin/rustc" --version
echo "$cargo_bin" >> "$GITHUB_PATH"
