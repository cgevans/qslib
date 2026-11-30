# QSLib development justfile

# Build the Python extension in development mode
build:
    uv run maturin develop --uv

# Build the HTML documentation
docs:
    uv sync --locked --group dev --group docs --no-install-project
    uv run maturin develop --uv
    uv run sphinx-build -W --keep-going -b html docs docs/_build/html

# Run all tests (Rust + Python)
test: build test-rust test-python

# Run Rust tests only
test-rust:
    cargo test --locked --workspace

# Run Python tests only (assumes already built)
test-python:
    uv run pytest

# Run all coverage recipes
coverage: coverage-rust coverage-python-full

# Lint Rust code
clippy:
    cargo clippy --locked --workspace --all-targets

# Lint the root crate with the Python bindings enabled
clippy-python:
    cargo clippy --locked --all-targets --features python

# Lint Python code
ruff:
    uv run --no-sync ruff check python/qslib tests

# Lint all code
lint: clippy clippy-python ruff

# Format all code
fmt:
    cargo fmt --all
    uv run --no-sync ruff format

# Check formatting without modifying
fmt-check: fmt-rust-check fmt-python-check

# Check Rust formatting without requiring the Python toolchain
fmt-rust-check:
    cargo fmt --all --check

# Check Python formatting without building the local extension
fmt-python-check:
    uv run --no-sync ruff format --check python/qslib tests

# Run mypy type checking
typecheck:
    uv run --no-sync mypy --pretty --show-error-context --ignore-missing-imports python

# Type-check the HTTP client files used by CI
typecheck-http:
    uv run --no-sync mypy --pretty --show-error-context --ignore-missing-imports --follow-imports=skip \
        python/qslib/server.py python/qslib/machine.py

# Check that the Rust crates can be packaged and that qslib and qslib-core have matching versions
package-check:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo package --locked -p qslib-core
    cargo package --locked --list -p qslib >/dev/null
    cargo metadata --locked --no-deps --format-version 1 | uv run --no-project python -c '
    import json, sys
    packages = {package["name"]: package for package in json.load(sys.stdin)["packages"]}
    qslib = packages["qslib"]
    core = packages["qslib-core"]
    requirement = next(d["req"] for d in qslib["dependencies"] if d["name"] == "qslib-core")
    expected = "^" + core["version"]
    assert qslib["version"] == core["version"], "qslib and qslib-core versions differ"
    assert requirement == expected, f"qslib-core requirement {requirement!r} does not match {expected!r}"
    '

# Run lint, format check, and tests
check: lint fmt-check test

# Run Rust benchmarks
bench:
    cargo bench

# Rust coverage from Rust tests
coverage-rust:
    #!/usr/bin/env bash
    set -euo pipefail
    # rustc wrappers reject LLVM coverage's incremental builds.
    export RUSTC_WRAPPER=
    source <(cargo llvm-cov show-env --export-prefix --no-cfg-coverage)
    export CARGO_TARGET_DIR=$CARGO_LLVM_COV_TARGET_DIR
    export CARGO_INCREMENTAL=1
    cargo llvm-cov clean --workspace
    cargo test --locked --workspace
    cargo llvm-cov report --lcov --output-path coverage-rust.lcov

# Python coverage via pytest-cov (no Rust instrumentation)
coverage-python:
    uv run pytest --cov qslib --cov-report term-missing --cov-report xml:coverage-python.xml

# Python + Rust coverage from Python tests (instrumented build, both outputs)
coverage-python-full:
    #!/usr/bin/env bash
    set -euo pipefail
    source <(cargo llvm-cov show-env --export-prefix --no-cfg-coverage)
    export CARGO_TARGET_DIR=$CARGO_LLVM_COV_TARGET_DIR
    export CARGO_INCREMENTAL=1
    cargo llvm-cov clean --workspace
    if [ -f .venv/bin/activate ]; then
        source .venv/bin/activate
    else
        source .venv/Scripts/activate
    fi
    maturin develop --uv --profile dev
    cargo build -p qslib-server
    pytest --cov qslib --cov-report term-missing --cov-report xml:coverage-python.xml
    cargo llvm-cov report --lcov --output-path coverage-rust-from-python.lcov

# Rust integration tests with coverage (requires machine connection)
cov-rust-integration:
    #!/usr/bin/env bash
    set -euo pipefail
    source <(cargo llvm-cov show-env --export-prefix --no-cfg-coverage)
    export CARGO_TARGET_DIR=$CARGO_LLVM_COV_TARGET_DIR
    export CARGO_INCREMENTAL=1
    cargo llvm-cov clean --workspace
    cargo test --test real_integration -- --ignored
    cargo llvm-cov --no-run --lcov --output-path coverage-integration.lcov

# Merge Rust lcov reports and generate HTML for local browsing
coverage-html: coverage-rust coverage-python-full
    #!/usr/bin/env bash
    set -euo pipefail
    lcov -a coverage-rust.lcov -a coverage-rust-from-python.lcov -o coverage-rust-combined.lcov
    rm -rf htmlcov/rust
    genhtml coverage-rust-combined.lcov -o htmlcov/rust
    uv run pytest --cov qslib --cov-report html:htmlcov/python --cov-report term-missing --no-header

# Full coverage HTML including real machine integration tests (requires forwarding to machine)
coverage-html-integration:
    #!/usr/bin/env bash
    set -euo pipefail
    source <(cargo llvm-cov show-env --export-prefix --no-cfg-coverage)
    export CARGO_TARGET_DIR=$CARGO_LLVM_COV_TARGET_DIR
    export CARGO_INCREMENTAL=1
    export QSLIB_TEST_MACHINE=127.0.0.1
    export QSLIB_TEST_PORT=7000
    export QSLIB_TEST_SSL=false
    export QSLIB_TEST_PASSWORD=correctpassword
    cargo llvm-cov clean --workspace
    # Rust unit tests
    cargo test
    # Rust real integration tests
    cargo test --test real_integration -- --ignored --test-threads=4
    # Build instrumented Python extension
    .venv/bin/maturin develop --uv --profile dev
    # Python tests (all, including real-machine) — collects both Python and Rust coverage
    # Allow test failures so coverage reports are still generated
    .venv/bin/pytest --cov qslib --cov-report html:htmlcov/python --cov-report term-missing --no-header || PYTEST_FAILED=1
    # Rust coverage HTML from all collected profraw data
    rm -rf htmlcov/rust
    cargo llvm-cov report --html --output-dir htmlcov/rust
    if [ "${PYTEST_FAILED:-}" = "1" ]; then echo "Warning: some Python tests failed (see above)"; exit 1; fi

# Run real machine integration tests (Rust + Python)
# --test-threads=4: machine can't handle 30+ concurrent connections
integration:
    cargo test --test real_integration -- --ignored --test-threads=4
    uv run pytest tests/test_real.py

# Remove build artifacts and coverage files
clean:
    cargo clean
    rm -rf htmlcov/ .coverage coverage-*.lcov coverage-*.xml coverage-rust-combined.lcov
    find . -name '*.profraw' -delete
