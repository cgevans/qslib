"""Check that the assembled Python distributions match the release matrix."""

import sys
from pathlib import Path

from packaging.utils import parse_wheel_filename
from packaging.version import Version

PLATFORMS = {
    "win_amd64": "windows-x86_64",
    "manylinux_2_28_x86_64": "linux-x86_64",
    "manylinux_2_28_aarch64": "linux-aarch64",
}


def platform_name(tag: str) -> str | None:
    if tag.startswith("macosx_") and tag.endswith("_arm64"):
        return "macos-arm64"
    return PLATFORMS.get(tag)


def check(version_text: str, dist: Path) -> None:
    version = Version(version_text)
    abis = {"cp310-abi3", "cp313-cp313t", "cp314-cp314t"}
    platforms = ("linux-x86_64", "linux-aarch64", "windows-x86_64", "macos-arm64")
    expected = {(platform, abi) for platform in platforms for abi in abis}
    wheels = set()
    for wheel in dist.rglob("*.whl"):
        name, wheel_version, _, tags = parse_wheel_filename(wheel.name)
        if name != "qslib" or wheel_version != version:
            sys.exit(f"Unexpected package or version in {wheel.name}")
        if wheel.parent != dist:
            sys.exit(f"Unexpected wheel location {wheel}")
        keys = set()
        for tag in tags:
            platform = platform_name(tag.platform)
            if platform is None:
                sys.exit(f"Unexpected platform tag {tag.platform} in {wheel.name}")
            keys.add((platform, f"{tag.interpreter}-{tag.abi}"))
        if len(keys) != 1 or keys & wheels:
            sys.exit(f"Unexpected tags or duplicate wheel {wheel.name}")
        wheels |= keys
    if wheels != expected:
        sys.exit(f"Unexpected wheel matrix. Missing {sorted(expected - wheels)}, extra {sorted(wheels - expected)}")
    archives = list(dist.glob("*.tar.gz"))
    if len(archives) != 1 or archives[0].name != f"qslib-{version}.tar.gz":
        sys.exit(f"Expected exactly one source distribution for {version}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("Expected VERSION DIST")
    check(sys.argv[1], Path(sys.argv[2]))
