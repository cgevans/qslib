#!/usr/bin/env bash
set -euo pipefail

# Resolve an explicit release tag independently of the workflow checkout.
# RELEASE_SOURCE_URL names the repository; RELEASE_SOURCE_TOKEN, if set, is
# used to read it.
tag=$1
source_dir=$2
expected_sha=${3:-}
repository=${RELEASE_SOURCE_URL:?Set RELEASE_SOURCE_URL}

if [[ ! "$tag" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[A-Za-z0-9]+([.-][A-Za-z0-9]+)*)?$ ]]; then
    echo 'Expected a stable or prerelease v-prefixed version tag' >&2
    exit 1
fi

if [[ -n "${RELEASE_SOURCE_TOKEN:-}" ]]; then
    basic=$(printf 'x-access-token:%s' "$RELEASE_SOURCE_TOKEN" | base64 | tr -d '\n')
    export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.extraHeader
    export GIT_CONFIG_VALUE_0="Authorization: basic $basic"
fi

git init --quiet "$source_dir"
git -C "$source_dir" fetch --quiet --no-tags "$repository" \
    refs/heads/main:refs/remotes/origin/main "refs/tags/$tag:refs/tags/$tag"
sha=$(git -C "$source_dir" rev-parse --verify "refs/tags/$tag^{commit}")
git -C "$source_dir" merge-base --is-ancestor "$sha" refs/remotes/origin/main
if [[ -n "$expected_sha" && "$sha" != "$expected_sha" ]]; then
    echo "Release tag $tag moved after the release build" >&2
    exit 1
fi
GIT_LFS_SKIP_SMUDGE=1 git -C "$source_dir" switch --quiet --detach "$sha"
python3 - "$source_dir" "${tag#v}" <<'PY'
import sys
import tomllib
from pathlib import Path

source = Path(sys.argv[1])
version = sys.argv[2]
manifest = tomllib.loads((source / 'Cargo.toml').read_text())
if manifest['workspace']['package']['version'] != version:
    sys.exit(f'Tag version {version} does not match Cargo.toml')
if manifest['workspace']['dependencies']['qslib-core']['version'] != version:
    sys.exit('qslib-core workspace dependency must match the workspace version')
if f'## Version {version}' not in (source / 'CHANGELOG.md').read_text().splitlines():
    sys.exit(f'No changelog heading for {version}')
PY
printf '%s\n' "$sha"
