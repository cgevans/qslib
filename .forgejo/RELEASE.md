# Release workflow

*LLM-written (Claude Opus 5.5, GPT-6, and an unknown model)*

Releases are built and published in public by GitHub Actions, in
`.github/workflows/release.yml`, when a version tag is pushed to the GitHub
repository. Forgejo does not run any release workflow. The public GitHub and
Codeberg repositories receive whole-branch pushes of `main`, including
`.forgejo/` and `.github/`, and the release tags. The release scripts are kept
in `.forgejo/scripts/`.

## Configure once

In the GitHub repository settings, create an environment named `release` with
two secrets:

- `PYPI_API_TOKEN`: a project-scoped PyPI token.
- `CARGO_REGISTRY_TOKEN`: a crates.io token authorized to publish `qslib` and
  `qslib-core`. Creating a crate for the first time requires a token with the
  `publish-new` scope. Once both crates exist, a crate-scoped `publish-update`
  token suffices.

Limit the environment to `v*` tags. Only the publishing job runs in it.
Trusted Publishing (OIDC) is not used, and the workflow requests no `id-token`
permission. The GitHub release is created with the workflow's own
`GITHUB_TOKEN`.

## Release

1. Review and test the commit to be released on `main`. Check that the Cargo
   workspace version, `qslib-core` workspace dependency and changelog heading
   match. Tag that commit and push the tag to GitHub (and to this repository,
   to keep the tags together).
2. The tag push starts **Release** on GitHub. It checks the tag as above, and
   that it is on `main`, then builds from the tagged commit:
   - CPython 3.10 ABI3 and free-threaded 3.13 and 3.14 wheels for Linux x86-64
     and arm64 (in pinned manylinux 2.28 containers), Windows x86-64 and macOS
     arm64, each installed in a new environment. The 3.10 wheels are installed
     with their dependencies and `qslib` is imported. Polars and pyarrow do not
     yet provide free-threaded wheels, so the free-threaded wheels are installed
     without dependencies and only the `qslib._qslib` extension is loaded;
   - the source distribution, the static ARMv7 `qslib-server` binary and the
     Linux x86-64 `qs-monitor` bundle, each native file with a `.sha256` file.

   It then checks the set of twelve wheels and the source archive, and writes
   `SHA256SUMS` for all files.
3. The workflow then checks that the tag has not moved and publishes
   `qslib-core` before `qslib` to crates.io (cargo builds them from the tagged
   commit), and the wheels and source archive to PyPI. Versions already on
   crates.io are skipped.
4. Finally it creates or updates the GitHub release for the tag, with notes
   from the changelog, and uploads the files and `SHA256SUMS`. Version tags
   with a prerelease suffix are marked as prereleases.

To rehearse, run **Release** by hand on GitHub with a `tag` and `publish` off.
It builds and checks the files and keeps them as the `verified-release`
workflow artifact for seven days, without publishing anything. With `publish`
on, a manual run publishes as a tag push does; since the environment accepts
only tags, such a run must use the workflow from the tag (under "Use workflow
from").

Install a release separately. On a monitor host, the existing
`qs-monitor-deploy vTAG` command downloads and verifies the matching bundle
before activating it. Publishing a release does not trigger installation.
