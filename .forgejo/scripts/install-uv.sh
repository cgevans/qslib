#!/usr/bin/env bash
set -euo pipefail

# Install uv from its wheel on PyPI and add it to the PATH of later steps.
version=0.13.10
case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)
        url=https://files.pythonhosted.org/packages/8b/99/fad906311e48fce22e4db71ee4c3df29bdb17b29eb36878f52b8dcd79237/uv-0.13.10-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.whl
        sha256=7cc9c41b43d583e34c781fd3446405b06e9c5fa2db468ce2a534d353db6429e5
        ;;
    Darwin-arm64)
        url=https://files.pythonhosted.org/packages/5b/d6/78204b698ed27b425b9660105af4b388a379b0435ea2e77e783feca3f180/uv-0.13.10-py3-none-macosx_11_0_arm64.whl
        sha256=2a9ff188b442419c7aadebc445fcc1f287b25f99af50fa6d563b90cc0047b7cf
        ;;
    *)
        echo "No uv wheel listed for $(uname -s)-$(uname -m)" >&2
        exit 1
        ;;
esac

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl --proto '=https' --tlsv1.2 --fail --silent --show-error --retry 3 --output "$work/uv.whl" "$url"
if command -v sha256sum >/dev/null; then
    printf '%s  %s\n' "$sha256" "$work/uv.whl" | sha256sum --check --quiet
else
    printf '%s  %s\n' "$sha256" "$work/uv.whl" | shasum -a 256 --check --quiet
fi
if command -v unzip >/dev/null; then
    unzip -q "$work/uv.whl" -d "$work/wheel"
else
    python3 -m zipfile -e "$work/uv.whl" "$work/wheel"
fi
bin=$HOME/.local/uv-$version
mkdir -p "$bin"
install -m 0755 "$work/wheel/uv-$version.data/scripts/uv" "$work/wheel/uv-$version.data/scripts/uvx" "$bin/"
"$bin/uv" --version
echo "$bin" >> "$GITHUB_PATH"
