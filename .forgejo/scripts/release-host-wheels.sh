#!/usr/bin/env bash
set -euo pipefail

# Build and smoke-test the Windows or macOS wheels, using uv-managed Python,
# from the public source directory.  Arguments: the output directory, then any
# extra maturin arguments (such as --target).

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

mkdir -p "$1"
dist=$(cd "$1" && pwd)
shift
temp=${RUNNER_TEMP:-$(mktemp -d)}
build=$(cd "$temp" && pwd)/qslib-wheels
rm -rf "$build"
mkdir -p "$build"
uv python install 3.10 3.13t 3.14t
for version in 3.10 3.13t 3.14t; do
    features=()
    if [[ "$version" != 3.10 ]]; then
        features=(--no-default-features --features python)
    fi
    wheel_dir="$build/wheels-$version"
    uv tool run --from 'maturin==1.12.6' maturin build --locked --release \
        --interpreter "$(uv python find "$version")" --out "$wheel_dir" \
        "$@" ${features[@]+"${features[@]}"}
    wheels=("$wheel_dir"/qslib-*.whl)
    if [[ ${#wheels[@]} != 1 || ! -f "${wheels[0]}" ]]; then
        echo "Expected one wheel for Python $version" >&2
        exit 1
    fi
    venv="$build/smoke-$version"
    uv venv --python "$version" "$venv"
    python=$venv/bin/python
    if [[ -f "$venv/Scripts/python.exe" ]]; then
        python=$venv/Scripts/python.exe
    fi
    if [[ "$version" == 3.10 ]]; then
        uv pip install --python "$python" "${wheels[0]}"
        "$python" -c 'import qslib, qslib._qslib'
    else
        uv pip install --no-deps --python "$python" "${wheels[0]}"
        "$python" -c "$load_extension"
    fi
    cp "${wheels[0]}" "$dist/"
done
