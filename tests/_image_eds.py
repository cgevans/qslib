# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""An EDS file with acquisition images, built from tests/test.eds for transfer tests."""

from __future__ import annotations

import random
import struct
import tempfile
import zipfile
from pathlib import Path

BASE_EDS = Path(__file__).parent / "test.eds"

#: Run name stored in ``tests/test.eds``.
RUN = "2020-02-20_170706"

IMAGE_NAMES = [
    f"S0{stage}_C00{cycle}_T01_P0001_M4_X1_E{exposure}.tiff"
    for stage, cycle in ((1, 1), (2, 1), (2, 2))
    for exposure in (1, 2)
]

_SIZE = 512


def tiff_bytes(seed: int, width: int = _SIZE, height: int = _SIZE) -> bytes:
    """An uncompressed 16-bit greyscale TIFF with pseudo-random pixels."""
    pixels = random.Random(seed).randbytes(width * height * 2)
    entries = [
        (256, 4, width),  # ImageWidth
        (257, 4, height),  # ImageLength
        (258, 3, 16),  # BitsPerSample
        (259, 3, 1),  # Compression: none
        (262, 3, 1),  # PhotometricInterpretation: black is zero
        (273, 4, 0),  # StripOffsets, set below
        (277, 3, 1),  # SamplesPerPixel
        (278, 4, height),  # RowsPerStrip
        (279, 4, len(pixels)),  # StripByteCounts
    ]
    ifd_size = 2 + 12 * len(entries) + 4
    data_offset = 8 + ifd_size
    ifd = struct.pack("<H", len(entries))
    for tag, kind, value in entries:
        if tag == 273:
            value = data_offset
        packed = struct.pack("<HH", value, 0) if kind == 3 else struct.pack("<I", value)
        ifd += struct.pack("<HHI", tag, kind, 1) + packed
    ifd += struct.pack("<I", 0)
    return b"II*\x00" + struct.pack("<I", 8) + ifd + pixels


def _build(path: Path) -> None:
    with zipfile.ZipFile(BASE_EDS) as source, zipfile.ZipFile(path, "w") as output:
        infos = source.infolist()
        # Put the images among the other members, as the instrument does.
        middle = len(infos) // 2
        for index, info in enumerate(infos):
            if index == middle:
                for seed, name in enumerate(IMAGE_NAMES):
                    output.writestr(f"apldbio/sds/images/{name}", tiff_bytes(seed), zipfile.ZIP_STORED)
            output.writestr(info, source.read(info), info.compress_type)


_directory = tempfile.TemporaryDirectory(prefix="qslib-image-eds-")

#: The EDS file with images, built once per test session.
IMAGE_EDS = Path(_directory.name) / f"{RUN}.eds"
_build(IMAGE_EDS)

#: Total stored size of the images in :data:`IMAGE_EDS`.
IMAGE_BYTES = len(IMAGE_NAMES) * len(tiff_bytes(0))
