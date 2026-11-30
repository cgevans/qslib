#!/usr/bin/env bash
set -euo pipefail

# Run inside the manylinux build container from the public source directory.

# Polars and pyarrow have no free-threaded wheels yet, so the free-threaded
# wheels are installed without dependencies and only the extension module is
# loaded, without the package __init__.
load_extension='
import importlib.machinery, importlib.util, pathlib, sysconfig
package = pathlib.Path(sysconfig.get_path("platlib")) / "qslib"
(path,) = [p for p in package.iterdir() if p.name.startswith("_qslib.")
           and p.name.endswith(tuple(importlib.machinery.EXTENSION_SUFFIXES))]
spec = importlib.util.spec_from_file_location("qslib._qslib", path)
spec.loader.exec_module(importlib.util.module_from_spec(spec))
'
curl --proto '=https' --tlsv1.2 --fail --silent --show-error https://static.rust-lang.org/rustup/rustup-init.sh |
    sh -s -- -y --profile minimal --default-toolchain stable
export PATH="$CARGO_HOME/bin:$PATH"
/opt/python/cp310-cp310/bin/python -m venv /tmp/release-tools
export PATH="/tmp/release-tools/bin:$PATH"
/tmp/release-tools/bin/python -m pip install 'maturin[patchelf]==1.12.6'

for abi in cp310-cp310 cp313-cp313t cp314-cp314t; do
    interpreter=/opt/python/$abi/bin/python
    features=()
    if [[ "$abi" != cp310-cp310 ]]; then
        features=(--no-default-features --features python)
    fi
    wheel_dir="/tmp/wheels-$abi"
    /tmp/release-tools/bin/maturin build --locked --release --compatibility manylinux_2_28 \
        --interpreter "$interpreter" --out "$wheel_dir" "${features[@]}"
    "$interpreter" -m venv "/tmp/smoke-$abi"
    python=/tmp/smoke-$abi/bin/python
    if [[ "$abi" == cp310-cp310 ]]; then
        "$python" -m pip install "$wheel_dir"/*.whl
        "$python" -c 'import qslib, qslib._qslib'
    else
        "$python" -m pip install --no-deps "$wheel_dir"/*.whl
        "$python" -c "$load_extension"
    fi
    cp "$wheel_dir"/*.whl /dist/
done
