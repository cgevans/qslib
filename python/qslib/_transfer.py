# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Transfer receipts kept by :meth:`qslib.Experiment.sync_from_machine`.

*LLM-written.*

The receipt is a JSON file, :data:`RECEIPT_NAME`, in the experiment's local
folder::

    {
      "format": 1,
      "host": "<machine host>",
      "run": "<run name>",
      "files": {
        "apldbio/sds/messages.log": {
          "size": 1234,
          "remote_mtime": 1700000000.0
        }
      }
    }

The ``files`` keys are paths relative to the run folder, separated by ``/``.
``size`` is the number of bytes in the local copy when it was written.
``remote_mtime`` is the modification time listed by the machine, in seconds
since the Unix epoch. Saved EDS files omit the receipt and partial downloads.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

#: File name of the transfer receipt in an experiment's local folder.
RECEIPT_NAME = ".qslib-transfer.json"

RECEIPT_FORMAT = 1


def is_transfer_file(name: str) -> bool:
    """Whether a local file name is a receipt or a partial download.

    *LLM-written.*
    """
    return name == RECEIPT_NAME or (
        name.startswith(".") and (name.endswith(".part") or name.endswith(".part.json") or ".download." in name)
    )


def load_receipt(path: Path, *, host: str, run: str) -> dict[str, Any]:
    """Read the receipt, or return an empty one.

    *LLM-written.*

    Start with no recorded files if the receipt is missing, unreadable,
    in an unsupported format, or for a different machine or run.
    """
    empty: dict[str, Any] = {"format": RECEIPT_FORMAT, "host": host, "run": run, "files": {}}
    try:
        receipt = json.loads(path.read_text())
    except (OSError, ValueError):
        return empty
    if (
        not isinstance(receipt, dict)
        or receipt.get("format") != RECEIPT_FORMAT
        or receipt.get("host") != host
        or receipt.get("run") != run
        or not isinstance(receipt.get("files"), dict)
    ):
        return empty
    return receipt


def save_receipt(path: Path, receipt: dict[str, Any]) -> None:
    """Write the receipt as JSON and atomically replace the previous file.

    *LLM-written.*
    """
    write_file_atomically(path, json.dumps(receipt, indent=1, sort_keys=True).encode())


def write_file_atomically(path: Path, data: bytes) -> None:
    """Replace the destination only after the contents have been written.

    *LLM-written.*
    """
    temp: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb", dir=path.parent, prefix=f".{path.name}.download.", delete=False
        ) as output:
            temp = Path(output.name)
            output.write(data)
        os.replace(temp, path)
        temp = None
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def file_unchanged(entry: Any, remote_size: int, remote_mtime: float, local: Path) -> bool:
    """Check whether the local copy is still current.

    *LLM-written.*

    If there is a receipt entry, the local size, listed size, and listed
    modification time must match it. Otherwise, the local file must have the
    listed size and be at least as new as the remote file.
    """
    try:
        stat = local.stat()
    except OSError:
        return False
    if isinstance(entry, dict):
        return (
            entry.get("size") == remote_size
            and entry.get("remote_mtime") == remote_mtime
            and stat.st_size == remote_size
        )
    return stat.st_size == remote_size and stat.st_mtime >= remote_mtime
