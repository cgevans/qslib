# CI and releases

*LLM-written (Claude Opus 5.5, GPT-6, and an unknown model)*

GitHub Actions runs public CI and documentation checks, and builds and
publishes releases when a version tag is pushed; see `.forgejo/RELEASE.md`.
Codeberg is a mirror and does not run repository Actions.

External actions in the GitHub workflows are pinned to full commit SHAs, with
their release versions in trailing comments for Dependabot. CI checks the Rust
workspace, the monitor deployment script, and the publishable `qslib-core`
package. Forgejo checks also test the Rust workspace and build `qslib-server`
for the Python HTTP tests, which fail if the server binary is missing. On
Windows, Forgejo checks run the Python file transfer tests.

Each release includes these Python wheels for Linux x86-64 and arm64
(manylinux 2.28), Windows x86-64 and macOS arm64:

- CPython 3.10+ ABI3 wheels
- Free-threaded CPython 3.13 and 3.14 wheels

It also includes a source distribution, a Linux x86-64 `qs-monitor` bundle,
and a static ARMv7 musl `qslib-server` binary. Installers can continue to
download the native assets from GitHub Releases.

## Integration tests

The Forgejo instance also runs the real-machine integration tests in
`tests/test_real.py` and `tests/real_integration.rs` against a simulated instrument.
The details of that setup are kept in repository settings.
