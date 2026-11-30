#!/usr/bin/env bash
set -euo pipefail

crate_status() {
    curl --proto '=https' --retry 3 --retry-all-errors --silent --show-error \
        --user-agent 'qslib-release-ci/1.0 (qslib@mb.costi.net)' \
        --output /dev/null --write-out '%{http_code}' \
        "https://crates.io/api/v1/crates/$1/$version"
}

publish_crate() {
    local crate=$1
    local status
    status=$(crate_status "$crate")
    case "$status" in
        200) echo "$crate $version is already available" ;;
        404) cargo publish --locked -p "$crate" ;;
        *) echo "Could not query $crate $version (HTTP $status)" >&2; return 1 ;;
    esac
}

tag=$2
version=${tag#v}
case "$1" in
    crates)
        : "${CARGO_REGISTRY_TOKEN:?Set CARGO_REGISTRY_TOKEN}"
        publish_crate qslib-core
        for attempt in $(seq 1 30); do
            status=$(crate_status qslib-core)
            if [[ "$status" == 200 ]]; then
                break
            fi
            if [[ "$status" != 404 || "$attempt" == 30 ]]; then
                echo "qslib-core $version did not become available (HTTP $status)" >&2
                exit 1
            fi
            sleep 10
        done
        publish_crate qslib
        ;;
    github)
        : "${GH_TOKEN:?Set GH_TOKEN}"
        source_dir=$3
        dist=$4
        repository=${GITHUB_REPOSITORY:?Set GITHUB_REPOSITORY}
        notes=$(mktemp)
        trap 'rm -f "$notes"' EXIT
        awk -v version="$version" '
            /^## Version / {
                if (found) exit
                header=$0
                sub(/^## Version /, "", header)
                if (header == version) found=1
                next
            }
            found { print }
        ' "$source_dir/CHANGELOG.md" > "$notes"
        test -s "$notes"
        prerelease=false
        if [[ "$version" == *-* ]]; then
            prerelease=true
        fi
        if gh release view "$tag" --repo "$repository" >/dev/null 2>&1; then
            gh release edit "$tag" --repo "$repository" --notes-file "$notes" --prerelease="$prerelease"
            gh release upload "$tag" --repo "$repository" --clobber "$dist/python/"* "$dist/native/"* "$dist/checksums/"*
        else
            gh release create "$tag" --repo "$repository" --verify-tag --title "$tag" \
                --notes-file "$notes" --prerelease="$prerelease" "$dist/python/"* "$dist/native/"* "$dist/checksums/"*
        fi
        ;;
    *) echo 'Expected crates or github' >&2; exit 1 ;;
esac
