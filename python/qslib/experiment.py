# SPDX-FileCopyrightText: 2021 - 2023 Constantine Evans <qslib@mb.costi.net>
#
# SPDX-License-Identifier: EUPL-1.2

"""Experiment class and related."""

from __future__ import annotations

import base64
import contextlib
import io
import json
import logging
import os
import re
import shlex
import shutil
import tempfile
import warnings
import polars as pl
import xml.etree.ElementTree as ET
import zipfile
from copy import deepcopy
from dataclasses import InitVar, dataclass, field
from datetime import datetime, timezone
from glob import glob
from pathlib import Path
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)
from warnings import warn

import numpy as np
import pandas as pd
import toml as toml

from qslib.plate_setup import PlateSetup, _SampleWellsView
from qslib.scpi_commands import AccessLevel, NoMatch, quote_string_if_needed, specialize_command_error

from ._util import ACQUISITION_IMAGE_DIR, _nowuuid, _pp_seqsliceint, _set_or_create, cached_method, in_folder
from ._qslib import RunLogInfo, EdsArchive
from .processors import PolarsProcessor, polars_process
from ._qslib import CommandError, CommandResponseError, ErrorLogEntry, RunStatus
from .data import (
    FilterSet,
    _filterdata_df_v2,
    _parse_analysis_result,
    _parse_multicomponent_data_v1,
    _parse_multicomponent_data_v2,
)
from . import _experiment_server, _machine_server
from .machine import ZIPREAD_MAX_NAMES, Machine, _files_in_listing, _missing_filename
from . import _transfer
from .machine import FileListInfo
from .server import ProgressCallback, ServerError
from .processors import NormRaw
from .protocol import Protocol, Stage, Step, check_runnable_protocol_name
from .version import __version__

if TYPE_CHECKING:  # pragma: no cover
    from matplotlib.axes import Axes
    from matplotlib.lines import Line2D
    import polars as pl

# InstrumentServer rejects these characters in experiment names.
INVALID_NAME_RE = re.compile(r"[\[\]{}!/:;@&=+$,?#|\\]")


def _safe_exp_name(name: str) -> str:
    m = INVALID_NAME_RE.search(name)

    if m:
        raise ValueError(f"Invalid characters ({m[0]}) in run name: {name}.")

    return name.replace(" ", "_")


def _completed_uncollected(info: Mapping[str, Any]) -> bool:
    """Whether an ``EXP:LIST? -verbose`` entry is a completed run folder not yet collected.

    *LLM-written.*
    """
    return str(info.get("state", "")).lower() == "completed" and str(info.get("collected", "")).lower() != "true"


def _parse_next_rp(msglog: bytes) -> tuple[str, dict[str, str]] | None:
    """Parse the first ``NEXT RP`` command in ``messages.log``.

    *LLM-written.*

    Return the protocol name and any preceding ``-key=value`` options, with
    lowercased keys, or ``None`` if the line or its protocol name cannot be read.
    """
    m = re.search(rb"NEXT RP (.*)$", msglog, re.IGNORECASE | re.MULTILINE)
    if not m:
        return None
    try:
        tokens = shlex.split(m[1].decode("utf-8", errors="replace"))
    except ValueError:
        return None
    opts: dict[str, str] = {}
    for token in tokens:
        if token.startswith("-") and "=" in token:
            key, value = token[1:].split("=", 1)
            opts[key.lower()] = value
        else:
            return token, opts
    return None


def _images_option(include_images: bool | None) -> dict[str, bool]:
    """Pass ``include_images`` through unless it is ``None``.

    *LLM-written.*
    """
    return {} if include_images is None else {"include_images": include_images}


def _safe_extractall(z: zipfile.ZipFile, path: str | os.PathLike[str], include_images: bool = True) -> None:
    """Extract members from a ZIP file, validating paths to prevent traversal attacks.

    *LLM-written.*

    With ``include_images=False``, acquisition images are left out.
    """
    target = Path(path).resolve()
    for member in z.namelist():
        if not (target / member).resolve().is_relative_to(target):
            raise ValueError(f"ZIP member {member!r} would extract outside target directory")
    if include_images:
        z.extractall(path)
        return
    z.extractall(path, [member for member in z.namelist() if not in_folder(member, ACQUISITION_IMAGE_DIR)])


def _download_run_folder(
    machine: Machine,
    name: str,
    exp: Experiment,
    *,
    method: Literal["files", "zip"],
    include_images: bool,
) -> None:
    """Copy a run folder from the machine and load it into ``exp``.

    *LLM-written.*

    Over qslib-server, request an archive without images, then download any
    requested images separately without compression. Over SCPI, ``"files"``
    copies files as :meth:`Experiment.sync_from_machine` does, and ``"zip"``
    uses ``ZIPREAD?``. If the folder contains images and they are excluded,
    pass only the other file names to ``ZIPREAD?``. Use ``"files"`` instead
    if that list exceeds ``ZIPREAD_MAX_NAMES``.

    A missing run folder raises :class:`FileNotFoundError`.
    """
    dest = exp._dir_base
    if machine.backend == "qslib":
        machine.download_dir(name, dest, leaf="EXP", include_images=False)
        if include_images:
            _download_images_by_file(machine, name, dest)
        exp._update_from_files()
        return
    if method == "zip":
        files: list[str] | None = None
        if not include_images and _has_images(machine, name):
            files = sorted(machine._dir_file_names(name, "EXP", include_images=False).values())
            if len(files) > ZIPREAD_MAX_NAMES:
                method = "files"
    if method == "zip":
        with machine.read_dir_as_zip(name, leaf="EXP", files=files) as archive:
            _safe_extractall(archive, dest, include_images=include_images)
        exp._update_from_files()
        return
    exp._copy_run_folder(machine, name, include_images=include_images)


def _has_images(machine: Machine, name: str) -> bool:
    try:
        return bool(machine._dir_file_names(f"{name}/{ACQUISITION_IMAGE_DIR}", "EXP", include_images=True))
    except FileNotFoundError:
        return False


def _download_images_by_file(machine: Machine, name: str, dest: str | os.PathLike[str]) -> None:
    """Download each acquisition image, skipping files deleted during the copy.

    *LLM-written.*
    """
    location = f"experiments:{name}/{ACQUISITION_IMAGE_DIR}"
    try:
        listing = machine.list_files(location, verbose=True, recursive=True)
    except FileNotFoundError:
        return
    target = Path(dest).resolve()
    prefix = f"experiments:{name}/"
    for entry in listing:
        if entry["type"] == "folder" or not entry["path"].startswith(prefix):
            continue
        relative = entry["path"][len(prefix) :]
        local = (target / relative).resolve()
        if not local.is_relative_to(target):
            raise ValueError(f"File {relative!r} would be written outside the target directory")
        local.parent.mkdir(parents=True, exist_ok=True)
        try:
            machine.download_file(entry["path"], local)
        except FileNotFoundError:
            log.info("%s was deleted before it could be copied", entry["path"])


TEMPLATE_NAME = "ruo"

_MANIFEST_CONTENTS = f"""Manifest-Version: 1.0
Content-Type: Std
Implementation-Title: QSLib
Implementation-Version: {__version__}
Specification-Vendor: Applied Biosystems
Specification-Title: Experiment Document Specification
Specification-Version: 1.3.2
"""

log = logging.getLogger(__name__)


MachineReference = Union[str, Machine]


_STAGES_SCHEMA: dict[str, Any] = {
    "stage": pl.String,
    "stage_name": pl.String,
    "start_time": pl.Datetime("us", "UTC"),
    "end_time": pl.Datetime("us", "UTC"),
}


def _empty_stages() -> pl.DataFrame:
    return (
        pl.DataFrame(schema=_STAGES_SCHEMA)
        .with_row_index("stage_index")
        .with_columns(
            start_seconds=pl.lit(None, dtype=pl.Float64),
            end_seconds=pl.lit(None, dtype=pl.Float64),
        )
    )


def _is_missing_location(error: CommandError, location: str) -> bool:
    """Check whether ``LIST?`` reports the requested location itself as missing.

    *LLM-written.*
    """
    if not isinstance(specialize_command_error(error), NoMatch):
        return False
    info = error.args[0] if error.args and isinstance(error.args[0], dict) else {}
    args = info.get("args")
    missing = str(args.get("location", "")) if isinstance(args, dict) else ""
    return missing.strip('"').rstrip("/") == location.rstrip("/")


def _list_run_folder(machine: Machine, run: str, context: str = "experiments") -> list[FileListInfo]:
    """List ``<context>:<run>/`` recursively.

    *LLM-written.*

    Raise :class:`FileNotFoundError` if the run folder itself is missing.
    """
    location = f"{context}:{run}/"
    try:
        return machine.list_files(location, verbose=True, recursive=True)
    except CommandError as error:
        if _is_missing_location(error, location):
            raise FileNotFoundError(location) from error
        raise


def _names_a_folder(error: CommandError) -> bool:
    """Check whether ``READ?`` failed because the requested path is a directory.

    *LLM-written.*
    """
    info = error.args[0] if error.args and isinstance(error.args[0], dict) else {}
    args = info.get("args")
    return info.get("error") == "IOError" and isinstance(args, dict) and args.get("message") == "Is a directory"


def _run_folder_exists(machine: Machine, run: str, context: str = "experiments") -> bool:
    try:
        _list_run_folder(machine, run, context)
    except FileNotFoundError:
        return False
    return True


@dataclass
class AlreadyStartedError(ValueError):
    """The experiment has already been started."""

    name: str
    state: str

    def __str__(self) -> str:
        return (
            f"Experiment {self.name} is recorded as already having started.Current state of the object is {self.state}."
        )


@dataclass
class MachineError(Exception):
    """Base class for an error from a machine."""

    host: str = field(init=False)
    port: int | str | None = field(init=False)
    machine: InitVar[Machine]

    def __post_init__(self, machine: Machine) -> None:
        self.host = machine.host
        self.port = machine.port


@dataclass
class NotRunningError(MachineError):
    """The named experiment is not currently running."""

    run: str
    current: RunStatus

    def __str__(self) -> str:
        return f"{self.run} is not running on {self.host}. Current status is {self.current}."


@dataclass
class MachineBusyError(MachineError):
    "The machine is busy."

    current: RunStatus

    def __str__(self) -> str:
        return f"Machine {self.host}:{self.port} is currently busy: {self.current}."


@dataclass
class MachineInErrorError(MachineError):
    """The machine is in the Error state, so QSLib refuses to start a run.

    *LLM-written.*

    The instrument reports a nonzero error count (``ERRor?``). The Error
    state is usually cleared by restarting InstrumentServer.

    Attributes
    ----------
    current : RunStatus
        The run status reported by the machine.
    errors : list of ErrorLogEntry
        Up to ten of the most recent fatal errors, or an empty list if the
        error log could not be read.
    """

    current: RunStatus
    errors: list[ErrorLogEntry]

    def __str__(self) -> str:
        message = (
            f"Machine {self.host}:{self.port} is in the Error state, and qslib will not start a run "
            "until the state is cleared, normally by restarting its InstrumentServer."
        )
        if self.errors:
            message += " Fatal errors since the InstrumentServer started:\n" + format_error_log(self.errors)
        return message


def format_error_log(errors: Sequence[ErrorLogEntry], indent: str = "  ") -> str:
    """Format error log entries one per line, with local times.

    *LLM-written.*
    """
    lines = []
    for entry in errors:
        if entry.timestamp is None:
            lines.append(f"{indent}{entry}")
        else:
            lines.append(f"{indent}{datetime.fromtimestamp(entry.timestamp):%Y-%m-%d %H:%M:%S} {entry}")
    return "\n".join(lines)


@dataclass
class AlreadyExistsError(MachineError):
    "A run already exists with the same name."

    name: str

    def __str__(self) -> str:
        return f"Run {self.name} exists."


@dataclass
class AlreadyExistsWorkingError(AlreadyExistsError):
    "A run already exists in uncollected (experiment:) with the same name."

    name: str

    def __str__(self) -> str:
        return (
            f"Run {self.name} exists in machine working directory. This may be caused by "
            'a failed previous run.  Start run with `overwrite="incomplete"` or `True` to overwrite.'
        )


@dataclass
class AlreadyExistsUncollectedError(AlreadyExistsWorkingError):
    """A completed run with this name is still in ``experiments:`` and has not been collected.

    *LLM-written.*
    """

    name: str

    def __str__(self) -> str:
        return (
            f"Run {self.name} completed, but is still in the machine working directory and has "
            "not been collected, so its folder may be the only copy of its data.  Collect it "
            "(for example with `Machine.compile_eds`), or start the run with `overwrite=True` "
            "to delete it."
        )


@dataclass
class AlreadyExistsCompleteError(AlreadyExistsError):
    "A run already exists in uncollected (experiment:) with the same name."

    name: str

    def __str__(self) -> str:
        return (
            f"Run {self.name} is in completed run storage. This may be caused by "
            "a failed previous run.  Start run with `overwrite=True` to overwrite."
        )


@dataclass
class SyncIncompleteError(Exception):
    """Some files could not be copied by :meth:`Experiment.sync_from_machine`.

    *LLM-written.*

    Files copied successfully are kept and recorded in the transfer receipt.
    The next sync can skip those that have not changed.
    """

    name: str
    failures: dict[str, Exception]
    """The errors, by path on the machine."""

    def __str__(self) -> str:
        listed = "; ".join(f"{path}: {error}" for path, error in self.failures.items())
        return f"{len(self.failures)} file(s) of {self.name} could not be copied: {listed}"


@dataclass
class RunBeingCollectedError(SyncIncompleteError):
    """The stored EDS file is not ready while the machine collects the run.

    *LLM-written.*

    This is a subclass of :class:`SyncIncompleteError`.
    Try :meth:`Experiment.sync_from_machine` again later.
    """

    def __str__(self) -> str:
        return f"The instrument is collecting {self.name} into its stored EDS file; sync again later."


@dataclass
class DataNotAvailableError(Exception):
    """The data is not available."""

    name: str
    message: str

    def __str__(self) -> str:
        return f"{self.name} is not available: {self.message}"


@dataclass
class DataLoadingError(Exception):
    """The data could not be loaded."""

    name: str
    message: str
    cause: Exception

    def __str__(self) -> str:
        return f"{self.name} could not be loaded: {self.message}. Cause: {self.cause}"


def _find_or_raise(e: ET.ElementTree | ET.Element, path: str) -> ET.Element:
    "Find an element at path and return it, or raise an error."
    x = e.find(path)
    if x is None:
        raise ValueError(f"{path} not found in {x}.")
    else:
        return x


_TABLE_FORMAT = {"markdown": "pipe", "org": "orgtbl"}


class Experiment:
    """A QuantStudio experiment / EDS file

    This class can create, modify, load and save experiments in several ways, run them,
    and control and modify them while running.

    Experiments can be loaded from a file:

    >>> exp: Experiment = Experiment.from_file("experiment.eds")

    They can also be loaded from a running experiment:

    >>> machine = Machine("localhost", password="password")
    >>> exp = Experiment.from_running(machine)

    Or from the machine's storage:

    >>> exp = Experiment.from_machine(machine, "experiment")

    They can also be created from scratch:

    >>> exp = Experiment("an-experiment-name")
    >>> exp.protocol = Protocol([Stage([Step(time=60, temperature=60)])])
    >>> exp.plate_setup = PlateSetup({"sample_name": "A5"})

    And they can be run on a machine:

    >>> exp.run(machine)

    Data can be accessed in a few ways:

    The (hopefully) easiest way is with :attr:`filter_data`, which has multi-indexes
    for both rows and columns.

    >>> trace = exp.filter_data.loc[("x1-m1", 2)]
    >>> ax = trace.plot(x=("time", "hours"), y=("A5", "fl"))

    Or for a temperature curve:

    >>> ax = trace.plot(x=("A5", "st"), y=("A5", "fl"))

    Notes
    -----

    There are a few differences in how QSLib and AB's software handles experiments.

    * AB's software considers the run as starting when the machine indicates "Run Starting".
      This is stored as :any:`runstarttime` in QSLib, but as it may include the lamp warmup
      (3 minutes) and other pre-actual-protocol time, QSLib instead prefers :any:`activestarttime`,
      which it sets from the beginning of the first real (not PRERUN) Stage, at which point
      the machine starts its own active clock and starts ramping to the first temperature.
      QSLib uses this as the start time reference in its data, and also includes the
      timestamp from the machine.
    * The machine has a specific language for run protocols. QSLib uses this language.
      AB's Design and Analysis software *does not*, instead using an XML format. Not
      everything in the machine's language is possible to express in the XML format (eg,
      disabling pcr analysis, saving images); the XML format has some concepts not present in
      the machine format, and is generally more complicated and harder to understand. QSLib uses
      and trusts the machine's protocol if at all possible, *even for files written by
      AB D&A* (it is stored in the log if the run has started).
    * QSLib will try to write a reasonable XML protocol for AB D&A to see, but it may
      be an approximation or simply wrong if the actual protocol can't be expressed there.
      It stores the lossless machine-language protocol separately in qsl-tcprotocol.xml.
    * By default, creating a step with a per-cycle increment in QSLib starts the change
      *on cycle 2*, not cycle 1, as is the default in the software.
    * Immediate pause/resume, mid-run stage addition, and other functions are not supported
      by AB D&A and experiments using them may confuse the software later.
    * QSLib writes notes to XML files, and tries to create reasonable XML files for
      AB D&A, but may still cause problems. At the moment, it makes clear that its files
      are its own (setting software versions in experiment.xml and Manifest.mf).
    """

    protocol: Protocol
    """
    Temperature and reading protocol for the experiment.
    """
    name: str
    """
    Experiment name, also used as file name on the machine.
    """
    runstarttime: datetime | None
    """
    The run start time as a datetime. This is taken *directly from the log*, ignoring the software-set
    value and replacing it on save if possibe.  It is defined as the moment the machine
    records "Run Starting" in its log, using its timestamp.  This may be 3 minutes before
    the start of the protocol if the lamp needs to warm up.  It should be the same value as defined by
    AB's software.

    Use :any:`activestarttime` for a more accurate value.

    None if the file has not been updated since the start of the run
    """
    runendtime: datetime | None
    """
    The run end time as a datetime, taken from the log.  This is the end of the run,
    """
    activestarttime: datetime | None
    """
    The actual beginning of the first stage of the run, defined as the first "Run Stage" message
    in the log after "Stage PRERUN". This is *not* what AB's software considers the start of a run.
    """
    activeendtime: datetime | None
    """
    The actual end of the main part of the run, indicated by "Stage POSTRun" or an abort.
    """
    createdtime: datetime
    """
    The run creation time.
    """
    modifiedtime: datetime
    """
    The last modification time. QSLib sets this on write. AB D&A may not.
    """
    runstate: Literal["INIT", "RUNNING", "COMPLETE", "ABORTED", "STOPPED", "UNKNOWN"]
    """
    Run state, possible values INIT, RUNNING, COMPLETE, ABORTED, STOPPED(?).
    """
    machine: Machine | None
    plate_setup: PlateSetup
    """
    Plate setup for the experiment.
    """
    writesoftware: str
    """
    A string describing the software and version used to write the file.
    """

    num_zones: int
    """The number of temperature zones (excluding cover), or -1 if not known."""
    spec_major_version: int = 1

    def _clear_cache(self: Any) -> None:
        "Clear all method caches on this instance."
        if hasattr(self, "_cached_methods"):
            for cache_name in self._cached_methods:
                if hasattr(self, cache_name):
                    delattr(self, cache_name)
            self._cached_methods.clear()

    @property
    def all_filters(self) -> Collection[FilterSet]:
        """All filters used at some point in the experiment.

        If the experiment has data, this is based on the existing data.  Otherwise, it is based
        on the experiment protocol.
        """
        if "filter_data" in self.available_data():
            return [FilterSet.fromstring(f) for f in self.filter_data_polars["filter_set"].unique()]
        else:
            return self.protocol.all_filters

    @property
    def filter_strings(self) -> list[str]:
        """All filters, as x?-m? strings, used at some point in the experiment."""
        return [str(f) for f in self.all_filters]

    @property
    def welldata(self) -> pd.DataFrame:
        """
        A DataFrame with fluorescence reading information.

        .. deprecated:: 0.14.0
            Use :attr:`filter_data` instead.

        Indices (multi-index) are (filter_set, stage, cycle, step, point), where filter_set
        is a string in familiar form (eg, "x1-m4") and the rest are int.

        Columns (as multi-index):

        ("time", ...) : float
            Time of the data collection, taken from the .quant file.  May differ for different
            filter sets.  Options are "timestamp" (unix timestamp in seconds), "seconds", and
            "hours" (the latter two from the *active* start of the run).

        (well, option) : float
            Data for a well, with well formatted like "A05".  Options are "rt" (read temperature
            from .quant file), "st" (more stable temperature), and "fl" (fluorescence).

        ("exposure", "exposure") : float
            Exposure time from filterdata.xml.  Misleading, because it only refers to the
            longest exposure of multiple exposures.
        """
        warnings.warn(
            "welldata is deprecated and will be removed in a future version. Use filter_data instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        try:
            return self.filter_data
        except Exception:
            if self.runstate == "INIT":
                raise DataNotAvailableError("welldata", "Run hasn't started yet: no data available.")
            else:
                raise DataNotAvailableError("welldata", "Experiment data is not available")

    def summary(self, format: str = "markdown", plate: str = "list") -> str:
        return self.info(format, plate)

    def info(self, format: str = "markdown", plate: str = "list") -> str:
        """Generate a summary of the experiment, with some formatting configuation. `str()`
        uses this with default parameters.

        Parameters
        ----------
        format : "markdown" or "org", optional
            Format of output, currently "markdown" or "org", and currently matters only
            when plate is "table". By default "markdown".  If an unknown value,
            passed as tablefmt to tabulate.
        plate : "list" or "table", optional
            Format of plate information. "list" gives a list of samples, "table" outputs a
            plate layout table (possibly quite wide). By default "list".

        Returns
        -------
        str
            Summary
        """
        s = f"# QS Experiment {self.name} ({self.runstate})\n\n"
        s += f"{self.protocol}\n\n"
        if plate == "list":
            s += f"{self.plate_setup}\n"
        elif plate == "table":
            s += f"{self.plate_setup.to_table(format=format)}\n\n"
        s += f"- Created: {self.createdtime}\n"
        if self.runstarttime:
            s += f"- Run Started: {self.runstarttime}\n"
        if self.runendtime:
            s += f"- Run Ended: {self.runendtime}\n"
        if self.runstate != "INIT":
            s += "- Available data types: " + ", ".join(self.available_data()) + "\n"
        s += f"- Written by: {self.writesoftware}\n"
        s += f"- Read by: QSLib {__version__}\n"
        return s

    def available_data(self) -> list[str]:
        d = []
        try:
            self.filter_data_polars
            d.append("filter_data")
        except DataNotAvailableError:
            pass
        try:
            self.multicomponent_data
            d.append("multicomponent_data")
        except DataNotAvailableError:
            pass
        try:
            self.amplification_data
            d.append("amplification_data")
        except DataNotAvailableError:
            pass
        try:
            self.analysis_result
            d.append("analysis_result")
        except DataNotAvailableError:
            pass
        try:
            self.temperatures
            d.append("temperatures")
        except DataNotAvailableError:
            pass
        try:
            self.quant_data_polars
            d.append("quant_data")
        except DataNotAvailableError:
            pass
        try:
            self.calibrations
            d.append("calibrations")
        except DataNotAvailableError:
            pass
        images_dir = Path(self._dir_eds) / "images"
        if images_dir.is_dir() and any(images_dir.glob("*.tiff")):
            d.append("tiff_images")
        return d

    def info_html(self) -> str:
        """Create a self-contained HTML summary (returned as a string, but very large) of the experiment."""
        summary = self.info(plate="table")

        import matplotlib.pyplot as plt

        fig, ax = plt.subplots(figsize=(21.0 / 2.54, 15.0 / 2.54))
        self.protocol.plot_protocol(ax)

        o = io.StringIO()
        fig.savefig(o, format="svg")
        inner = re.search("<svg.*</svg>", o.getvalue(), re.DOTALL)
        if inner is None:
            raise Exception
        innersvg = inner[0]

        import markdown

        ost = markdown.markdown(summary, output_format="xhtml", extensions=["tables"])

        import html as html_mod

        s = f"""
<!DOCTYPE html>
<html>
<head>
<title>{html_mod.escape(self.name)}</title>
<style>
table {{
    font-size: 10pt;
    border-collapse: collapse;
    margin-left: auto;
    margin-right: auto;
}}
svg {{
    margin-left: auto;
    margin-right: auto;
}}
td:first-of-type {{
    font-weight: bold;
}}
table, th, td {{
    border: 1px solid black;
}}
</style>
</head>
<body>
{ost}

{innersvg}
</body>
</html>
        """

        return s

    def __str__(self) -> str:
        return self.info()

    def _repr_markdown_(self) -> str:
        if len(self.plate_setup.sample_wells) <= 12:
            return self.info()
        else:
            return self.info(plate="table")

    @property
    def runtitle_safe(self) -> str:
        """Run name with " " replaced by "_"; raises ValueError if name has other problematic characters."""
        return _safe_exp_name(self.name)

    @property
    def raw_data(self) -> pd.DataFrame:
        return self.welldata

    def _ensure_machine(
        self,
        machine: MachineReference | None,
        password: str | None = None,
        needed_level: AccessLevel = AccessLevel.Observer,
    ) -> Machine:
        if isinstance(machine, Machine):
            self.machine = machine
            self.machine.max_access_level = max(self.machine.max_access_level, needed_level)
            return machine
        elif isinstance(machine, str):
            self.machine = Machine(
                machine,
                password=password,
                max_access_level=needed_level,
            )
            return self.machine
        elif hasattr(self, "machine") and (c := self.machine):
            c.max_access_level = max(c.max_access_level, needed_level)
            return c
        else:
            raise ValueError("No stored machine info for this experiment: please provide some.")

    def _ensure_running(self, machine: Machine) -> RunStatus:
        crt = machine.run_status()
        if crt.name != self.runtitle_safe:
            raise NotRunningError(machine, self.runtitle_safe, crt)
        return crt

    def _populate_folder(self, machine: Machine) -> None:
        tempzip = io.BytesIO()
        self.save_file(tempzip)

        exppath = self.runtitle_safe + "/"
        machine.run_command_bytes(
            b"EXP:ZIPWRITE "
            + exppath.encode()
            + b" <message>\n"
            + base64.encodebytes(tempzip.getvalue())
            + b"</message>\n"
        )

    def run(
        self,
        machine: MachineReference | None = None,
        overwrite: Literal[True, False, "incomplete"] = False,
        require_exclusive: bool = False,
        require_drawer_check: bool = True,
    ) -> None:
        """Load the run onto a machine, and start it.

        *Partly LLM-written.*

        Parameters
        ----------
        machine
            The machine to run on, by default None, in which case the machine
            associated with the run (if any) is used.
        overwrite: bool or "incomplete", optional
            Whether to overwrite files if a run with the same name already exists.

            * ``False`` (the default) refuses to overwrite anything.
            * ``"incomplete"`` allows replacing a folder in ``experiments:``
              unless it belongs to a completed run that has not been collected.
              It does not replace a stored EDS file.
            * ``True`` allows replacing both the working folder and any EDS
              file with this name in ``public_run_complete:``.

            Overwriting deletes the previous run data from the machine, even
            if there is no other copy. With direct SCPI, an eligible working
            folder can be deleted before a stored EDS file prevents the start.
        require_exclusive: bool, optional
            Whether to require exclusive access to the machine, by default False.
        require_drawer_check: bool, optional
            Whether to ensure the drawer is closed before starting.  Note that
            a close command will be sent regardless of this setting.  By default True.

        Raises
        ------
        MachineInErrorError
            The machine is in the Error state.
        MachineBusyError
            The machine isn't idle.
        AlreadyExistsError
            The machine already has a folder or eds file with this run name
            (:class:`AlreadyExistsWorkingError` or :class:`AlreadyExistsCompleteError`).
            With ``overwrite="incomplete"``, a completed run that has not
            been collected raises :class:`AlreadyExistsUncollectedError`,
            which is a subclass of :class:`AlreadyExistsWorkingError`.
        ValueError
            The instrument does not accept the protocol name. See
            :func:`qslib.protocol.check_runnable_protocol_name`.
        ServerOutcomeUnknown
            qslib-server could not confirm the outcome of a requested
            operation. If the start outcome is unknown, check the machine's
            run status before trying again.
        """
        check_runnable_protocol_name(self.protocol.name)
        machine = self._ensure_machine(machine, needed_level=AccessLevel.Controller)
        log.info("Attempting to start %s on %s.", self.runtitle_safe, machine.host)

        if machine.backend == "qslib":
            _experiment_server.start_run_via_server(
                self,
                machine,
                overwrite=overwrite,
                require_exclusive=require_exclusive,
                require_drawer_check=require_drawer_check,
            )
            return

        previous_start = self.runstarttime
        previous_state = self.runstate
        started = False
        try:
            with machine.ensured_connection():
                if (status := machine.run_status()).state.upper() == "ERROR":
                    raise MachineInErrorError(machine, status, machine._fatal_errors_if_readable())
                if status.state.upper() != "IDLE":
                    raise MachineBusyError(machine, status)
                if self.runstate != "INIT":
                    raise AlreadyStartedError(self.runtitle_safe, self.runstate)

                with machine.at_access(AccessLevel.Controller, exclusive=require_exclusive):
                    working = [
                        info
                        for info in machine.list_files("", leaf="EXP", verbose=True)
                        if info["path"] == self.runtitle_safe and info["type"] == "folder"
                    ]
                    if working:
                        if not overwrite:
                            raise AlreadyExistsWorkingError(machine, self.runtitle_safe)
                        if overwrite == "incomplete" and _completed_uncollected(working[0]):
                            raise AlreadyExistsUncollectedError(machine, self.runtitle_safe)
                        log.warning("Deleting incomplete run %s", self.runtitle_safe)
                        # REMove takes a glob pattern; "[*]" matches only a literal "*".
                        pattern = self.runtitle_safe.replace("*", "[*]")
                        machine.run_command(f"EXP:REMove -recursive -ignoreMissing <quote>{pattern}</quote>")

                    complete_path = f"public_run_complete:{self.runtitle_safe}.eds"
                    if complete_path in machine.list_files("public_run_complete:", verbose=False):
                        if not overwrite or overwrite == "incomplete":
                            raise AlreadyExistsCompleteError(machine, self.runtitle_safe)
                        log.warning("Deleting completed run %s", self.runtitle_safe)
                        machine.run_command(f"FILE:REMOVE {complete_path}")

                    machine.power = True
                    machine.drawer_close(lower_cover=True, check=require_drawer_check)
                    machine.run_command(f"EXP:NEW {self.runtitle_safe} {TEMPLATE_NAME}")

                    self.runstarttime = datetime.now()
                    self.runstate = "RUNNING"
                    self._update_files()
                    self._populate_folder(machine)
                    machine.define_protocol(self.protocol)
                    machine.run_command_to_ack(
                        f"RP -samplevolume={self.protocol.volume} -runmode={self.protocol.runmode}"
                        f" {self.protocol.name} {self.runtitle_safe}"
                    )
                    started = True
                    log.info("Run %s started on %s.", self.runtitle_safe, machine.host)
        except Exception:
            if started:
                log.warning("Run started, but connection cleanup failed", exc_info=True)
                return
            self.runstarttime = previous_start
            self.runstate = previous_state
            try:
                self._update_files()
            except Exception:
                log.warning("Could not rewrite local files while restoring run state", exc_info=True)
            raise

    def _control_run(self, machine: MachineReference | None, action: Callable[[Machine], None]) -> None:
        machine = self._ensure_machine(machine, needed_level=AccessLevel.Controller)
        with machine.ensured_connection(AccessLevel.Controller):
            self._ensure_running(machine)
            with _experiment_server.run_action_errors(machine, self.runtitle_safe):
                action(machine)

    def pause_now(self, machine: MachineReference | None = None) -> None:
        """
        If this experiment is running, pause it (immediately).

        Requires and takes exclusive Controller access on the machine.

        Raises
        ------
        NotRunningError
            the experiment is not currently running
        """
        self._control_run(machine, lambda m: m.pause_current_run())

    def resume(self, machine: MachineReference | None = None) -> None:
        """
        If this experiment is running, resume it.

        Requires and takes exclusive Controller access on the machine.

        Raises
        ------
        NotRunningError
            the experiment is not currently running
        """
        self._control_run(machine, lambda m: m.resume_current_run())

    def stop(self, machine: MachineReference | None = None) -> None:
        """
        If this experiment is running, stop it after the end of the current cycle.

        Requires and takes exclusive Controller access on the machine.

        Raises
        ------
        NotRunningError
            the experiment is not currently running
        """
        self._control_run(machine, lambda m: m.stop_current_run())

    def abort(self, machine: MachineReference | None = None) -> None:
        """
        If this experiment is running, abort it, stopping it immediately.

        Requires and takes exclusive Controller access on the machine.

        Raises
        ------
        NotRunningError
            the experiment is not currently running
        """
        self._control_run(machine, lambda m: m.abort_current_run())

    def get_status(self, machine: MachineReference | None = None) -> RunStatus:
        """
        Return the status of the experiment, if currently running.

        Requires Observer access on the machine.

        Raises
        ------
        NotRunningError
            the experiment is not currently running
        """
        machine = self._ensure_machine(machine)
        with machine.ensured_connection(AccessLevel.Observer):
            return self._ensure_running(machine)

    def sync_from_machine(
        self,
        machine: MachineReference | None = None,
        log_method: Literal["copy", "eval"] = "eval",
        include_images: bool = False,
        *,
        include_tiffs: bool | None = None,
        progress: ProgressCallback | None = None,
    ) -> None:
        """Update this experiment from its run on the machine.

        *LLM-written.*

        Copy new and changed files from the run folder. Once the run has been
        collected, update from its stored EDS file instead. Local files that
        are not in the download are kept.

        Over qslib-server, a later sync can resume an interrupted download
        if the file has not changed.

        Parameters
        ----------
        machine : Machine or str or None, optional
            The machine or its host name. If ``None``, use the machine
            associated with this experiment.
        log_method : {"eval", "copy"}, optional
            ``"eval"`` (the default) appends new log entries when possible.
            ``"copy"`` downloads the whole log when it changes.
        include_images : bool, optional
            Copy acquisition images. Defaults to ``False``.
        include_tiffs : bool or None, optional
            Deprecated alias for ``include_images``. A non-``None`` value
            overrides ``include_images``.
        progress : callable or None, optional
            Called as ``progress(path, done, total)`` while copying from the
            run folder. The byte counts cover all files selected for copying,
            not just the current file. Not called when reading a stored EDS file.

        Raises
        ------
        SyncIncompleteError
            Some files could not be copied. Successful copies are kept.
        RunBeingCollectedError
            The instrument is still preparing the stored EDS file. Try again
            later.
        FileNotFoundError
            No run folder or stored EDS file was found.
        ValueError
            No machine was supplied or associated with the experiment, or
            the stored run log does not match the local copy.
        """
        if include_tiffs is not None:
            warnings.warn(
                "include_tiffs is deprecated; use include_images",
                DeprecationWarning,
                stacklevel=2,
            )
            include_images = include_tiffs
        machine = self._ensure_machine(machine)
        self._clear_cache()

        # Keep one direct session only when HTTP is not handling file access.
        with machine.ensured_connection(AccessLevel.Observer):
            current = False
            try:
                if machine.current_run_name in (self.name, self.runtitle_safe):
                    current = True
                    self._protocol_from_machine = machine.get_running_protocol()
            except (CommandError, ConnectionError, OSError, ServerError, ValueError) as error:
                _experiment_server.raise_if_server_auth_error(error)
                log.warning(
                    "Could not refresh the live protocol; retaining stored protocol sources",
                    exc_info=True,
                )

            moved = False
            try:
                machine_files = _list_run_folder(machine, self.runtitle_safe)
            except FileNotFoundError:
                pass
            else:
                moved = not self._copy_listed_files(
                    machine,
                    self.runtitle_safe,
                    machine_files,
                    log_method=log_method,
                    include_images=include_images,
                    progress=progress,
                    stop_if_moved=not current,
                )
                if not moved:
                    return
            log.info(
                "experiments:%s/ is no longer on the machine; updating from the stored EDS file",
                self.runtitle_safe,
            )
            self._sync_from_storage(machine, include_images, moved=moved)

    def _copy_run_folder(self, machine: Machine, run: str, *, include_images: bool) -> None:
        """Copy ``experiments:<run>/`` and load the experiment from those files.

        *LLM-written.*

        Copy files as :meth:`sync_from_machine` does, but read the whole log.
        Raise :class:`FileNotFoundError` if the run folder is missing.
        """
        listing = _list_run_folder(machine, run)
        self._dir_base.mkdir(parents=True, exist_ok=True)
        self._copy_listed_files(machine, run, listing, log_method="copy", include_images=include_images)

    def _copy_listed_files(
        self,
        machine: Machine,
        run: str,
        machine_files: Sequence[FileListInfo],
        *,
        log_method: Literal["copy", "eval"],
        include_images: bool,
        progress: ProgressCallback | None = None,
        stop_if_moved: bool = False,
    ) -> bool:
        """Copy new and changed files from a listing of ``experiments:<run>/``.

        *LLM-written.*

        With ``stop_if_moved=True``, stop when a file is missing and the
        run folder itself is gone. Record the files already copied and
        return ``False`` without reloading the experiment. Otherwise,
        reload the experiment and return ``True`` if there were no copy
        failures.
        """
        receipt_path = self._dir_base / _transfer.RECEIPT_NAME
        receipt = _transfer.load_receipt(receipt_path, host=machine.host, run=run)
        recorded = receipt["files"]

        pending: list[tuple[FileListInfo, str, Path]] = []
        for f, relative in _files_in_listing(machine_files, f"experiments:{run}/", include_images=include_images):
            local = self._dir_base.joinpath(*relative.split("/"))
            if _transfer.file_unchanged(recorded.get(relative), int(f["size"]), f["mtime"].timestamp(), local):
                continue
            pending.append((f, relative, local))

        total = sum(int(f["size"]) for f, _, _ in pending)
        copied = 0
        append_log_path = "apldbio/sds/messages.log" if log_method == "eval" else None
        batch: dict[str, bytes] | None = None
        batch_failures: dict[str, Exception] = {}
        batched: set[str] = set()
        if pending and (machine.backend == "qslib" or (machine.backend == "scpi" and machine.connected)):
            # Over qslib-server, images are downloaded one by one, so that an
            # interrupted image can be continued by the next sync.
            paths = [
                f["path"]
                for f, relative, _ in pending
                if relative != append_log_path
                and not (machine.backend == "qslib" and in_folder(relative, ACQUISITION_IMAGE_DIR))
            ]
            batched = set(paths)
            try:
                batch = machine.read_files(paths, failures=batch_failures)
            except (CommandResponseError, OSError):
                log.warning("Could not read the batch of files; retrying them individually", exc_info=True)
            if batch_failures:
                log.warning("Could not read %d files in the batch; retrying them individually", len(batch_failures))
        failures: dict[str, Exception] = {}
        recorded_before = dict(recorded)
        stopped = False
        try:
            for f, relative, local in pending:
                log.info("Updating %s", local)
                remote = f["path"]
                size = int(f["size"])

                def file_progress(path: str, done: int, _total: int | None, base: int = copied) -> None:
                    if progress is not None:
                        progress(path, base + min(done, size), total)

                deleted = False
                try:
                    local.parent.mkdir(parents=True, exist_ok=True)
                    if batch is not None and remote in batched and remote not in batch_failures:
                        if remote in batch:
                            _transfer.write_file_atomically(local, batch.pop(remote))
                        else:
                            deleted = True
                    elif relative != append_log_path or not self._append_log_from_machine(machine, local):
                        machine.download_file(remote, local, progress=file_progress)
                except Exception as e:
                    _experiment_server.raise_if_server_auth_error(e)
                    if isinstance(e, FileNotFoundError) or (
                        isinstance(e, CommandError) and _missing_filename(e) is not None
                    ):
                        deleted = True
                    else:
                        log.warning("Error copying %s to %s: %s", remote, local, e)
                        failures[remote] = e
                        continue
                if deleted:
                    if stop_if_moved and not _run_folder_exists(machine, run):
                        stopped = True
                        return False
                    log.warning("%s was deleted before it could be copied", remote)
                    continue
                try:
                    mtime = f["mtime"].timestamp()
                    os.utime(local, (f["atime"].timestamp(), mtime))
                    recorded[relative] = {"size": local.stat().st_size, "remote_mtime": mtime}
                except OSError as e:
                    # Without a receipt entry, a copy with the listed size and
                    # a new mtime would be taken as current, so remove it.
                    recorded.pop(relative, None)
                    with contextlib.suppress(OSError):
                        local.unlink()
                    log.warning("Error recording %s after copying it: %s", local, e)
                    failures[remote] = e
                    continue
                copied += size
                if progress is not None:
                    progress(remote, copied, total)
        finally:
            if pending and not (stopped and recorded == recorded_before):
                _transfer.save_receipt(receipt_path, receipt)

        self._update_from_files()
        if failures:
            raise SyncIncompleteError(run, failures)
        return True

    def _sync_from_storage(self, machine: Machine, include_images: bool, *, moved: bool = False) -> None:
        """Update the local experiment from the run's stored EDS file.

        *LLM-written.*

        Keep local files that are not in the download. If the run folder
        moved during the sync (``moved``) or is in ``public_run_complete:``,
        raise :class:`RunBeingCollectedError` when the archive is missing,
        incomplete, or changes during the read.
        """
        try:
            stored = Experiment.from_machine_storage(machine, self.name, include_images=include_images)
        except (FileNotFoundError, zipfile.BadZipFile, ServerError) as error:
            if isinstance(error, ServerError) and error.code != "file_changed":
                raise
            if moved or _run_folder_exists(machine, self.runtitle_safe, "public_run_complete"):
                raise RunBeingCollectedError(
                    self.name, {f"public_run_complete:{self.runtitle_safe}.eds": error}
                ) from error
            raise
        # A run log only grows, so a local log that the stored one does not
        # start with belongs to another run of the same name.
        local_log = self._dir_base / "apldbio/sds/messages.log"
        stored_log = stored._dir_base / "apldbio/sds/messages.log"
        if local_log.exists() and stored_log.exists():
            start = local_log.read_bytes()[:1000]
            if not stored_log.read_bytes().startswith(start):
                raise ValueError(
                    f"The stored EDS file for {self.name} on {machine.host} does not match the local copy's run log; "
                    "it may be from another run with the same name."
                )
        shutil.copytree(stored._dir_base, self._dir_base, dirs_exist_ok=True)
        # The receipt describes files in experiments:, which are gone.
        (self._dir_base / _transfer.RECEIPT_NAME).unlink(missing_ok=True)
        self._update_from_files()

    def _append_log_from_machine(self, machine: Machine, local: Path) -> bool:
        """Append to ``messages.log``, or return ``False`` if a full copy is needed.

        *LLM-written.*
        """
        if not local.exists():
            return False
        with open(local, "rb+") as b:
            curpos = b.seek(0, os.SEEK_END)
            if curpos < 20:
                return False
            b.seek(-20, os.SEEK_END)
            checklocal = b.read(20)
            rdat = machine._get_log_from_byte(self.runtitle_safe, curpos - 20)
            if rdat[0:20] != checklocal:
                log.error(
                    "Log comparison failure in eval method,"
                    f" falling back to copy. ('{checklocal.decode(errors='replace')}'"
                    f" ≠ '{rdat[0:20].decode(errors='replace')}')"
                )
                return False
            b.write(rdat[20:])
        return True

    def change_protocol_from_now(self, new_stages: Sequence[Stage], machine: MachineReference | None = None) -> None:
        """End the current stage after this cycle, then run ``new_stages``.

        The active protocol's default filters are retained. Use
        :meth:`change_protocol` to change protocol-wide settings.
        """
        self._clear_cache()
        machine = self._ensure_machine(machine, needed_level=AccessLevel.Controller)
        with machine.ensured_connection(AccessLevel.Controller):
            self._ensure_running(machine)
            proto = machine.get_running_protocol().copy()
            runstatus = machine.run_status()
            proto.stages[-1].repeat = runstatus.cycle
            proto.stages += [deepcopy(stage) for stage in new_stages]
            self._put_running_protocol(machine, proto)

    def _put_running_protocol(self, machine: Machine, protocol: Protocol) -> None:
        if machine.backend == "qslib":
            server = _machine_server.server_for(machine, "runs", mutation=True)
            _experiment_server.put_protocol_via_server(self, machine, server, protocol)
            self.protocol = protocol
            self._update_tcprotocol_xml()
            return
        machine.define_protocol(protocol)
        self.protocol = protocol

        self._update_tcprotocol_xml()

        machine.write_file("${LogFolder}/tcprotocol.xml", self._sdspath("tcprotocol.xml").read_bytes())
        machine.write_file("${LogFolder}/qsl-tcprotocol.xml", self._sdspath("qsl-tcprotocol.xml").read_bytes())

    def change_protocol(
        self,
        new_protocol: Protocol,
        machine: MachineReference | None = None,
        force: bool = False,
    ) -> None:
        """Apply a compatible protocol update to the running experiment.

        Unless ``force`` is true, completed and active portions of the protocol
        must remain compatible with the current run position.
        """
        self._clear_cache()
        machine = self._ensure_machine(machine, needed_level=AccessLevel.Controller)
        with machine.ensured_connection(AccessLevel.Controller):
            if not force:
                self._ensure_running(machine)

            runstatus = machine.run_status()

            machine_proto = machine.get_running_protocol()

            if not force:
                machine_proto.check_compatible(new_protocol, runstatus)

            candidate = new_protocol.copy()
            candidate.name = machine_proto.name
            candidate.volume = machine_proto.volume
            candidate.runmode = machine_proto.runmode

            self._put_running_protocol(machine, candidate)

    def change_plate_setup(
        self,
        new_plate_setup: PlateSetup | Mapping[str, str | list[str]] | None = None,
        machine: MachineReference | None = None,
    ) -> None:
        """Replace all sample assignments on the machine and in this experiment.

        *LLM-written.*

        Write ``apldbio/sds/plate_setup.xml`` in the run's ``experiments:``
        folder. The run does not have to be active. Keep the rest of the
        existing XML file, if any. Update the local plate setup only after
        the write to the machine succeeds. Direct SCPI requires the destination
        directory to exist; qslib-server can create it if file writes are enabled.

        A stored EDS file is not changed. To edit a copy, load it with
        :meth:`from_file` or :meth:`from_machine_storage`, set
        :attr:`plate_setup`, and save it with :meth:`save_file`.

        Parameters
        ----------
        new_plate_setup : PlateSetup or mapping or None, optional
            The new plate setup, or a mapping from sample names to well
            names (one well or a list per sample). A mapping uses the plate
            type from the machine's existing file, or from this experiment
            if there is no file.
            If ``None``, write this experiment's current :attr:`plate_setup`.
        machine : Machine or str or None, optional
            The machine or its host name. If ``None``, use the machine
            associated with this experiment. Requires Controller access.

        Raises
        ------
        ValueError
            No machine was supplied or associated with the experiment, the
            new and existing plate types differ, or a well is not on the plate.
        CommandError
            A direct SCPI write fails, for example if the destination
            directory does not exist.
        """
        if new_plate_setup is None:
            new_plate_setup = self.plate_setup
        machine = self._ensure_machine(machine, needed_level=AccessLevel.Controller)
        xml = machine._write_plate_setup(
            new_plate_setup,
            self.runtitle_safe,
            default_plate_type=self.plate_type or self.plate_setup.plate_type,
        )
        self._sdspath("plate_setup.xml").write_text(xml)
        self.plate_setup = PlateSetup.from_xml_string(xml)
        self._clear_cache()

    def save_file(
        self,
        path_or_stream: str | os.PathLike[str] | io.BytesIO | IO[bytes] = ".",
        overwrite: bool = False,
        update_files: bool = True,
    ) -> None:
        """
        Save an EDS file of the experiment. This *should* be readable by AB's software,
        but makes no attempt to hide that it was written by QSLib, and contains some other
        information. By default, this will refuse to overwrite an existing file.

        Parameters
        ----------
        path_or_stream : str or os.PathLike or io.BytesIO, optional
            A filename, ``io.BytesIO`` stream, or directory. If a directory, the file will
            be saved with the name from :attr:`runtitle_safe` and the ``.eds`` extension.
        overwrite : bool, optional
            If True, overwrite any existing file without warning. Defaults to False.
        update_files: bool, optional
            If True (default), update files before saving. Use False if you don't want
            qslib to touch the files, for example, if you have just loaded a run from
            the machine and don't want qslib to change anything based on its interpretation.

        Raises
        ------
        FileExistsError
            If the file already exists and ``overwrite`` is False.
        """
        mode: Literal["w", "x"]
        if overwrite:
            mode = "w"
        else:
            mode = "x"

        if update_files:
            self._update_files()

        if isinstance(path_or_stream, (IO, io.BytesIO)):
            path: Union[Path, IO] = path_or_stream
        else:
            path = Path(path_or_stream)
            if path.is_dir():
                path = path / (self.runtitle_safe + ".eds")

        with zipfile.ZipFile(path, mode, compression=zipfile.ZIP_DEFLATED) as z:
            for root, _, files in os.walk(self._dir_base):
                for file in files:
                    if _transfer.is_transfer_file(file):
                        continue
                    fpath = os.path.join(root, file)
                    z.write(fpath, os.path.relpath(fpath, self._dir_base))

    @property
    def sample_wells(self) -> _SampleWellsView:
        """A mapping of sample names to sample wells (convenience read/write access to :class:`PlateSetup`).

        *Partly LLM-written.*

        Examples
        --------
        >>> exp.sample_wells["Sample 1"]
        ['A1', 'A2']
        >>> exp.sample_wells["Sample 2"] = ["B1", "B2"]
        """
        return self.plate_setup.sample_wells

    @sample_wells.setter
    def sample_wells(self, new_sample_wells: dict[str, list[str]]) -> None:
        raise NotImplementedError
        # self.plate_setup.sample_wells = new_sample_wells

    @property
    @cached_method
    def temperature_ramps_polars(self) -> pl.DataFrame:
        m = self._msglog_path().read_bytes()
        r = re.compile(
            rb"Info (?P<timestamp>[\d.]+)(?: TBC:SETTing)? [rR]amping \"Zone(?P<zone>\d+)\" from (?P<from>[\d.]+) to (?P<to>[\d.]+) \(rate=(?P<rate>[\d.]+), timeout=(?P<timeout>[\d.]+), msgid=0x(?P<msgid>\w+)\)"
        )

        tbc_events = pl.from_records(
            [
                (float(t), int(z), float(f), float(tt), float(r), float(to), int(mid, 16))
                for t, z, f, tt, r, to, mid in r.findall(m)
            ],
            schema=["timestamp", "zone", "from", "to", "rate", "timeout", "msgid"],
            orient="row",
        )
        tbc_events = tbc_events.with_columns(
            timestamp=(pl.col("timestamp") * 1000).cast(pl.Datetime(time_unit="ms", time_zone="UTC"))
        )
        return tbc_events

    @property
    @cached_method
    def temperature_setpoints_polars(self) -> pl.DataFrame:
        tbc_events = self.temperature_ramps_polars.lazy()
        sandeevent = tbc_events.select(
            pl.col("timestamp").alias("start_timestamp"),
            (pl.col("timestamp") + (pl.col("to") - pl.col("from")).abs() / pl.col("rate")).alias("end_timestamp"),
            pl.col("zone"),
            pl.col("from"),
            pl.col("to"),
        )

        sevent = sandeevent.select(timestamp=pl.col("start_timestamp"), zone=pl.col("zone"), temperature=pl.col("from"))
        eevent = sandeevent.select(timestamp=pl.col("end_timestamp"), zone=pl.col("zone"), temperature=pl.col("to"))

        sett = pl.concat([sevent, eevent], how="diagonal").sort("timestamp")

        sett = sett.with_columns((pl.col("timestamp") * 1000).cast(pl.Datetime(time_unit="ms", time_zone="UTC")))
        return sett.collect()

    @property
    def root_dir(self) -> Path:
        if self.spec_major_version == 1:
            return Path(self._dir_eds)
        else:
            return Path(self._dir_base)

    def __init__(
        self,
        name: str | None = None,
        protocol: Protocol | None = None,
        plate_setup: PlateSetup | None = None,
        _create_xml: bool = True,
    ):
        self._tmp_dir_obj = tempfile.TemporaryDirectory()
        self._dir_base = Path(self._tmp_dir_obj.name)
        self._dir_eds = self._dir_base / "apldbio" / "sds"

        self._protocol_from_qslib: Protocol | None = None
        self._protocol_from_log: Protocol | None = None
        self._protocol_from_xml: Protocol | None = None
        self._protocol_from_machine: Protocol | None = None
        self._tcprotocol_xml: str | None = None
        self.runstarttime: datetime | None = None
        self.runendtime: datetime | None = None
        self.prerunstart: datetime | None = None
        self.activestarttime: datetime | None = None
        self.activeendtime: datetime | None = None
        self.stages: pl.DataFrame = _empty_stages()

        self.machine: Machine | None = None

        if name is not None:
            # Check if name looks like a file path and warn if it's an existing file
            if isinstance(name, str) and ("/" in name or "\\" in name or name.endswith(".eds")):
                try:
                    if Path(name).is_file():
                        warn(
                            f"The name '{name}' appears to be a file path to an existing file. "
                            f"Did you mean to use Experiment.from_file('{name}') instead of Experiment('{name}')?",
                            UserWarning,
                            stacklevel=2,
                        )
                except (OSError, ValueError):
                    # Path validation failed, continue with normal behavior
                    pass
            self.name = name
        else:
            self.name = _nowuuid()

        # Ensure that name is safe for use as a filename:
        # this will raise a ValueError for us if it isn't.
        self.runtitle_safe

        if protocol is None:
            self.protocol = Protocol([Stage([Step(60, 25)])])
        else:
            self.protocol = protocol

        if plate_setup:
            self.plate_setup = plate_setup
        else:
            self.plate_setup = PlateSetup()

        if _create_xml:
            self.createdtime = datetime.now()
            self.modifiedtime = self.createdtime
            self.runstarttime = None
            self.runendtime = None
            self.runstate = "INIT"
            self.user: str | None = None
            self.writesoftware = f"QSLib {__version__}"
            self.plate_type = self.plate_setup.plate_type

            self._new_xml_files()
            self._update_files()

    def _new_xml_files(self) -> None:
        from ._qslib import EdsArchive

        self._eds_archive = EdsArchive.create_new(self.plate_type or 96, __version__)
        self._dir_base = Path(self._eds_archive.base_dir)
        self._dir_eds = self._dir_base / "apldbio" / "sds"

    def _sdspath(self, path: str | os.PathLike[str]) -> Path:
        return self._dir_eds / path

    def _update_files(self) -> None:
        self._update_experiment_xml()
        self._update_tcprotocol_xml()
        self._update_platesetup_xml()

    def _update_from_files(self) -> None:
        p = self.root_dir
        if self.spec_major_version == 1:
            if (p / "experiment.xml").is_file():
                self._update_from_experiment_xml()
            if (p / "tcprotocol.xml").is_file():
                self._update_from_tcprotocol_xml()
            if (p / "plate_setup.xml").is_file():
                self._update_from_platesetup_xml()
            if (p / "messages.log").is_file():
                self._update_from_log()
        elif self.spec_major_version == 2:
            manifest = _get_manifest_info(self.root_dir, checkinfo=False)
            self.spec_version = manifest["Specification-Version"]
            self.writesoftware = manifest["Implementation-Title"] + " " + manifest["Implementation-Version"]
            self._update_from_expdata_v2()
            if (p / "run" / "messages.log").is_file():
                self._update_from_log()

        # self._update_from_data()

        self._resolve_protocol()

    def _update_from_files_after_eds(self) -> None:
        """Update from files after EdsArchive has already parsed metadata."""
        p = self.root_dir
        if self.spec_major_version == 1:
            if (p / "tcprotocol.xml").is_file():
                self._update_from_tcprotocol_xml()
            if (p / "plate_setup.xml").is_file():
                self._update_from_platesetup_xml()
            if (p / "messages.log").is_file():
                self._update_from_log()
        elif self.spec_major_version == 2:
            if (p / "run" / "messages.log").is_file():
                self._update_from_log()

        self._resolve_protocol()

    def _resolve_protocol(self) -> None:
        """Choose the live, log, QSLib, or display protocol in that order."""
        protocol = self._protocol_from_machine or self._protocol_from_log or self._protocol_from_qslib
        if protocol is None and self._tcprotocol_xml is not None:
            if self._protocol_from_xml is None:
                try:
                    self._protocol_from_xml = Protocol.from_xml(ET.fromstring(self._tcprotocol_xml))
                except (ET.ParseError, ValueError):
                    log.warning("Could not parse fallback tcprotocol.xml", exc_info=True)
            protocol = self._protocol_from_xml
        if protocol is not None:
            self.protocol = protocol

    @classmethod
    def from_file(cls, file: str | os.PathLike[str] | IO[bytes]) -> Experiment:
        """Load an experiment from an EDS file.

        *Partly LLM-written.*

        Parameters
        ----------
        file : str or os.PathLike or :term:`file object`
            The filename or binary file handle to read.

        Returns
        -------
        Experiment

        Raises
        ------
        ValueError
            If the file does not appear to be an EDS file.

        Examples
        --------
        >>> from qslib import Experiment
        >>> exp = Experiment.from_file("my-experiment.eds")
        """
        exp = cls(_create_xml=False)

        if isinstance(file, (str, os.PathLike)):
            eds = EdsArchive.from_path(str(file))
        else:
            data = file.read()
            eds = EdsArchive.from_bytes(data)

        # Use EdsArchive's temp directory instead of creating our own
        exp._eds_archive = eds
        exp._dir_base = Path(eds.base_dir)
        exp._dir_eds = exp._dir_base / "apldbio" / "sds"
        exp.spec_major_version = eds.spec_major_version
        exp.spec_version = eds.spec_version

        # Apply parsed metadata from Rust
        exp.name = eds.name or _nowuuid()
        exp.user = eds.operator
        exp.runstate = eds.run_state or "UNKNOWN"
        exp.writesoftware = eds.write_software or "UNKNOWN"
        exp.plate_type = eds.plate_type
        exp._plate_type_id = eds.plate_type_id

        if eds.created_time_ms is not None:
            exp.createdtime = datetime.fromtimestamp(eds.created_time_ms / 1000.0, tz=timezone.utc)
        else:
            exp.createdtime = datetime.now(tz=timezone.utc)
        exp.modifiedtime = exp.createdtime

        if eds.run_start_time_ms is not None:
            exp.runstarttime = datetime.fromtimestamp(eds.run_start_time_ms / 1000.0, tz=timezone.utc)
        if eds.run_end_time_ms is not None:
            exp.runendtime = datetime.fromtimestamp(eds.run_end_time_ms / 1000.0, tz=timezone.utc)

        # Still need to parse protocol, plate_setup, and log from files
        exp._update_from_files_after_eds()

        return exp

    @classmethod
    def from_running(
        cls,
        machine: MachineReference,
        *,
        include_images: bool = False,
        method: Literal["files", "zip"] = "files",
    ) -> "Experiment":
        """Create an experiment from the one currently running on a machine.

        *Partly LLM-written.*

        Parameters
        ----------
        machine : Machine
            the machine to connect to
        include_images : bool, optional
            Copy acquisition images from ``apldbio/sds/images``. Defaults to
            ``False``. The instrument may delete images during the copy.
        method : {"files", "zip"}, optional
            Over SCPI, ``"files"`` (the default) copies files as
            :meth:`sync_from_machine` does, skipping any the machine deletes
            during the copy. ``"zip"`` uses ``ZIPREAD?``; it can fail if a
            file disappears while the archive is being built, and sends no
            data until the archive is ready. If the folder contains images
            and they are excluded, ``"zip"`` names only the other files and
            falls back to ``"files"`` if the list is too long.
            Over qslib-server, ``method`` is ignored and the files are
            copied as :meth:`sync_from_machine` does.

        Returns
        -------
        Experiment
            a copy of the running experiment

        Raises
        ------
        ValueError
            No experiment is currently running.
        FileNotFoundError
            The run folder could not be found.
        SyncIncompleteError
            Some files could not be copied, as in :meth:`sync_from_machine`.

        Notes
        -----
        When available, the live protocol takes precedence over any protocol
        read from the downloaded files.
        """
        exp = cls(_create_xml=False)

        machine = exp._ensure_machine(machine)

        with machine.ensured_connection():
            crt = machine.current_run_name

            if not crt:
                raise ValueError("Nothing is currently running.")

            try:
                exp._protocol_from_machine = machine.get_running_protocol()
            except (CommandError, ConnectionError, OSError, ServerError, ValueError) as error:
                _experiment_server.raise_if_server_auth_error(error)
                log.warning(
                    "Could not read the live protocol; falling back to stored run sources",
                    exc_info=True,
                )

            if machine.backend == "qslib":
                exp._copy_run_folder(machine, crt, include_images=include_images)
            else:
                _download_run_folder(machine, crt, exp, method=method, include_images=include_images)

        return exp

    @classmethod
    def from_uncollected(
        cls,
        machine: MachineReference,
        name: str,
        move: bool = False,
        *,
        include_images: bool = False,
        method: Literal["files", "zip"] = "zip",
    ) -> Experiment:
        """Create an experiment from the uncollected (not yet compressed)
        storage.

        *Partly LLM-written.*

        Parameters
        ----------
        machine : Machine
            the machine to connect to

        name: str
            the name of the run to collect.

        move : bool, optional
            Only ``False`` (the default) is supported. The run folder is
            left in place.
        include_images : bool, optional
            Copy acquisition images from ``apldbio/sds/images``. Defaults to
            ``False``.
        method : {"zip", "files"}, optional
            Over SCPI, ``"zip"`` (the default) uses ``ZIPREAD?``. If the
            folder contains images and they are excluded, it names only
            the other files and falls back to ``"files"`` if the list is too
            long. ``"files"`` copies files as :meth:`sync_from_machine` does.
            Over qslib-server, ``method`` is ignored. Request an archive
            without images and copy any requested images separately without
            compression. For a long transfer, use :meth:`sync_from_machine`
            on an existing experiment to report progress and resume HTTP
            downloads.

        Returns
        -------
        Experiment
            a copy of the experiment

        Raises
        ------
        ValueError
            The run name is invalid, or the run folder could not be read
            under the supplied name or its space-to-underscore form.
        NotImplementedError
            ``move`` was set to ``True``.
        SyncIncompleteError
            Some files could not be copied using ``"files"`` over SCPI.
        """
        exp = cls(_create_xml=False)

        machine = exp._ensure_machine(machine)

        context = machine.ensured_connection(AccessLevel.Observer)
        with context:
            if move:
                raise NotImplementedError

            # Try both stored names.
            for candidate in (_safe_exp_name(name), name):
                try:
                    _download_run_folder(machine, candidate, exp, method=method, include_images=include_images)
                except (IOError, FileNotFoundError):
                    continue
                break
            else:
                raise ValueError(f"Could not find experiment {name} in uncollect runs on {machine}.")

        return exp

    @classmethod
    def latest_from_machine(cls, machine: MachineReference, *, include_images: bool | None = None) -> Experiment:
        """Load the currently running experiment if there is one, or the most recently modified run in the machine's storage.

        *Partly LLM-written.*

        Parameters
        ----------
        machine : Machine or str
            the machine to connect to
        include_images : bool or None, optional
            Copy acquisition images. If ``None`` (the default), leave images
            out of a running experiment (:meth:`from_running`) and include
            them for a stored run (:meth:`from_machine_storage`).

        Returns
        -------
        Experiment
            a copy of the experiment
        """
        if isinstance(machine, str):
            machine = Machine(machine)
        images = _images_option(include_images)

        try:
            return Experiment.from_running(machine, **images)
        except ValueError:
            m = machine.list_runs_in_storage(verbose=True)
            m.sort(key=lambda k: k["mtime"])
            return Experiment.from_machine_storage(machine, m[-1]["path"], **images)

    @classmethod
    def from_machine_storage(cls, machine: MachineReference, name: str, *, include_images: bool = True) -> Experiment:
        """Create an experiment from the machine's storage.

        *Partly LLM-written.*

        Parameters
        ----------
        machine : Machine
            the machine to connect to.

        name: str
            the name of the run to collect.

        include_images : bool, optional
            Copy acquisition images from ``apldbio/sds/images``. Defaults to
            ``True``. With ``False``, qslib-server uses HTTP range requests
            to read non-image entries without asking for the whole archive.
            Direct SCPI still reads the entire EDS file into memory but
            skips extracting the images.

        Returns
        -------
        Experiment
            a copy of the experiment

        Raises
        ------
        FileNotFoundError
            The stored EDS file could not be found.
        zipfile.BadZipFile
            The stored EDS file is not a readable ZIP archive.
        ServerError
            Over qslib-server, the EDS file changed while it was being read
            with ``include_images=False``.
        """
        exp = cls(_create_xml=False)

        machine = exp._ensure_machine(machine)

        context = machine.ensured_connection(AccessLevel.Observer)
        with context:
            z = None
            for possible_name in [
                _safe_exp_name(name) + ".eds",
                _safe_exp_name(name),
                name + ".eds",
                name,
            ]:
                try:
                    z = (
                        None
                        if include_images
                        else _experiment_server.open_stored_eds_without_images(machine, possible_name)
                    )
                    if z is None:
                        z = zipfile.ZipFile(io.BytesIO(machine.read_file(possible_name, context="public_run_complete")))
                    break
                except IOError:
                    continue
                except CommandError as error:
                    if _missing_filename(error) is None and not _names_a_folder(error):
                        raise
            if z is None:
                raise FileNotFoundError(f"Could not find {name} on {machine.host}.")

            with z:
                _safe_extractall(z, exp._dir_base, include_images)

            exp._update_from_files()

        return exp

    @classmethod
    def from_machine(cls, machine: MachineReference, name: str, *, include_images: bool | None = None) -> Experiment:
        """Create an experiment from data on a machine, checking the running
        experiment if any, the machine's public_run_complete storage, and the
        machine's uncollected storage.

        *Partly LLM-written.*

        Parameters
        ----------
        machine : Machine or str
            the machine to connect to, either as a Machine or a host name

        name: str
            the name of the run

        include_images : bool or None, optional
            Copy acquisition images. If ``None`` (the default), use the
            default of the selected source: leave images out for
            :meth:`from_running` and :meth:`from_uncollected`, and include
            them for :meth:`from_machine_storage`.

        Returns
        -------
        Experiment
            a copy of the experiment
        """
        if isinstance(machine, str):
            machine = Machine(machine)

        safename = _safe_exp_name(name)
        images = _images_option(include_images)

        with machine.ensured_connection():
            if machine.current_run_name in [safename, name]:
                exp = cls.from_running(machine, **images)
                return exp

            storage_runs = machine.list_runs_in_storage()
            if (name in storage_runs) or (safename in storage_runs):
                exp = cls.from_machine_storage(machine, name, **images)
                return exp

            exp_runs = machine.list_files("", verbose=False, leaf="EXP")
            if ((name + "/") in exp_runs) or ((safename + "/") in exp_runs):
                exp = cls.from_uncollected(machine, name, **images)

            else:
                raise FileNotFoundError(f"Could not find run {name} on {machine.host}.")
        return exp

    def _update_experiment_xml(self) -> None:
        eds = getattr(self, "_eds_archive", None)
        if eds is not None:
            eds.update_experiment_xml(
                name=self.name,
                operator=self.user,
                created_time_ms=int(self.createdtime.timestamp() * 1000),
                modified_time_ms=int(datetime.now().timestamp() * 1000),
                run_start_time_ms=int(self.runstarttime.timestamp() * 1000) if self.runstarttime else None,
                run_end_time_ms=int(self.runendtime.timestamp() * 1000) if self.runendtime else None,
                run_state=self.runstate,
                software_version=f"QSLib {__version__}",
            )
            return

        # Python fallback for cases without _eds_archive (from_running etc.)
        exml = ET.parse(os.path.join(self._dir_eds, "experiment.xml"))

        _set_or_create(exml, "Name", text=self.name)
        if self.user:
            _set_or_create(exml, "Operator", text=self.user)
        else:
            if (e := exml.find("Operator")) is not None:
                exml.getroot().remove(e)
        _set_or_create(exml, "CreatedTime", str(int(self.createdtime.timestamp() * 1000)))
        _set_or_create(exml, "ModifiedTime", str(int(datetime.now().timestamp() * 1000)))
        if self.runstarttime:
            _set_or_create(exml, "RunStartTime", str(int(self.runstarttime.timestamp() * 1000)))
        if self.runendtime:
            _set_or_create(exml, "RunEndTime", str(int(self.runendtime.timestamp() * 1000)))

        _set_or_create(exml, "RunState", self.runstate)

        sinfo = exml.find("ExperimentProperty[@type='RunInfo']/PropertyValue[@key='softwareVersion']/String")
        if sinfo is None:
            if not (e := exml.find("ExperimentProperty[@type='RunInfo']")):
                e = ET.SubElement(exml.getroot(), "ExperimentProperty", type="RunInfo")
            e.append(sinfo := ET.Element("PropertyValue", key="softwareVersion"))
            sinfo = ET.SubElement(sinfo, "String")
        sinfo.text = f"QSLib {__version__}"

        ET.indent(exml)

        exml.write(os.path.join(self._dir_eds, "experiment.xml"))

    def _update_from_experiment_xml(self) -> None:
        exml = ET.parse(os.path.join(self._dir_eds, "experiment.xml"))

        self.name = exml.findtext("Name") or "unknown"
        self.user = exml.findtext("Operator") or None
        self.createdtime = datetime.fromtimestamp(
            float(_find_or_raise(exml, "CreatedTime").text) / 1000.0,  # type: ignore
            tz=timezone.utc,
        )
        self.runstate = exml.findtext("RunState") or "UNKNOWN"  # type: ignore

        self._plate_type_id = exml.findtext("PlateTypeID") or None
        if self._plate_type_id == "TYPE_8X12":
            self.plate_type: Literal[96, 384, None] = 96
        elif self._plate_type_id == "TYPE_16X24":
            self.plate_type = 384
        else:
            self.plate_type = None

        self.writesoftware = (
            exml.findtext("ExperimentProperty[@type='RunInfo']/PropertyValue[@key='softwareVersion']/String")
            or "UNKNOWN"
        )
        if x := exml.findtext("RunStartTime"):
            self.runstarttime = datetime.fromtimestamp(float(x) / 1000.0, tz=timezone.utc)
        if x := exml.findtext("RunEndTime"):
            self.runendtime = datetime.fromtimestamp(float(x) / 1000.0, tz=timezone.utc)

    def _update_from_expdata_v2(self) -> None:
        with open(os.path.join(self._dir_base, "summary.json")) as f:
            summary = json.load(f)
        # fixme: this should go elsewhere, we have it here now because we need it for filterdata

        self.name = summary.get("name", "unknown")

        self.runstate = summary.get("runStatus", "UNKNOWN")
        self.createdtime = datetime.fromtimestamp(summary.get("createdTime", 0) / 1000.0, tz=timezone.utc)

        self._plate_type_id = summary["blockType"]
        if self._plate_type_id == "BLOCK_384W":
            self.plate_type = 384
        elif self._plate_type_id == "BLOCK_96W":
            self.plate_type = 96
        else:
            raise ValueError(f"Unknown block type {self._plate_type_id}")

    def _protocol_xml_pair(self, protocol: Protocol) -> tuple[str, str]:
        machine_toml = None
        if self.machine:
            machine_toml = toml.dumps(self.machine.asdict(password=False))
        return protocol._to_rust_protocol().to_xml_pair(
            protocol.covertemperature,
            __version__,
            machine_toml,
        )

    def _update_tcprotocol_xml(self) -> None:
        if not self.protocol:
            return
        tc_xml, qsl_xml = self._protocol_xml_pair(self.protocol)
        (self.root_dir / "tcprotocol.xml").write_text(tc_xml)
        (self.root_dir / "qsl-tcprotocol.xml").write_text(qsl_xml)

    def _update_from_tcprotocol_xml(self) -> None:
        from ._qslib import Protocol as RustProtocol

        # Parse tcprotocol.xml
        tc_xml = (self.root_dir / "tcprotocol.xml").read_text()
        self._tcprotocol_xml = tc_xml
        self._protocol_from_xml = None
        self._protocol_from_qslib = None

        # Parse qsl-tcprotocol.xml if it exists
        if (self.root_dir / "qsl-tcprotocol.xml").is_file():
            qstc_xml = (self.root_dir / "qsl-tcprotocol.xml").read_text()

            cmd_text = RustProtocol.parse_qsl_tcprotocol_command(qstc_xml)
            if cmd_text:
                try:
                    self._protocol_from_qslib = Protocol.from_scpi_string(cmd_text)
                except ValueError:
                    self._protocol_from_qslib = None
            else:
                self._protocol_from_qslib = None

            mc_text = RustProtocol.parse_qsl_machine_connection(qstc_xml)
            if mc_text and not self.machine:
                try:
                    settings = toml.loads(mc_text)
                    # Older files recorded an HTTP port as the opt-in to qslib-server.
                    if "server_port" in settings:
                        settings.setdefault("backend", "qslib")
                    self.machine = Machine(**settings)
                except (ValueError, TypeError):
                    pass

        # tcprotocol.xml is parsed only if exact protocol sources are absent.

    def _update_platesetup_xml(self) -> None:
        path = os.path.join(self._dir_eds, "plate_setup.xml")
        try:
            with open(path, "r") as f:
                existing_xml = f.read()
        except FileNotFoundError:
            existing_xml = None
        xml_out = self.plate_setup.to_xml_string(existing_xml)
        with open(path, "w") as f:
            f.write(xml_out)

    def _update_from_platesetup_xml(self) -> None:
        path = os.path.join(self._dir_eds, "plate_setup.xml")
        with open(path, "r") as f:
            xml = f.read()
        self.plate_setup = PlateSetup.from_xml_string(xml)

    @cached_method
    def _get_filterdata_collection_v1(self):
        """Load filterdata as Rust FilterDataCollection with timestamps set.

        Falls back to reconstructing from quant files or TIFF images if
        no pre-computed filterdata is available.
        """
        from ._qslib import FilterDataCollection, QuantDataCollection

        fdp = os.path.join(self._dir_eds, "filterdata.xml")
        if os.path.isfile(fdp):
            fdc = FilterDataCollection.read_file(fdp)
            qdc = QuantDataCollection.from_directory(str(self._dir_eds))
            fdc.set_timestamps_from_quant(qdc)
            return fdc

        if fdfs := sorted(glob(os.path.join(self._dir_eds, "filter", "*_filterdata.xml"))):
            fdc = FilterDataCollection.from_individual_files(fdfs)
            qdc = QuantDataCollection.from_directory(str(self._dir_eds))
            fdc.set_timestamps_from_quant(qdc)
            return fdc

        # Fall back: reconstruct from quant files or TIFFs
        from ._qslib import (
            reconstruct_filterdata,
        )

        quant_dir = Path(self._dir_eds) / "quant"
        images_dir = Path(self._dir_eds) / "images"

        if quant_dir.is_dir() and any(quant_dir.glob("*.quant")):
            qdc = QuantDataCollection.from_directory(str(self._dir_eds))
        elif images_dir.is_dir() and any(images_dir.glob("*.tiff")):
            qdc = QuantDataCollection.from_tiffs_in_directory(str(self._dir_eds))
        else:
            raise DataNotAvailableError("filterdata", "No filterdata, quant, or TIFF data found")

        cals = self.calibrations
        uniformity = cals.get("uniformity")
        background = cals.get("background")
        puredye = cals.get("puredye")

        if uniformity is None or background is None:
            raise DataNotAvailableError("filterdata", "Missing uniformity or background calibration")

        return reconstruct_filterdata(qdc, uniformity, background, puredye)

    def filter_data_polars_lazy(self) -> "pl.LazyFrame":
        """Fluorescence data as a Polars LazyFrame.

        *LLM-written.*

        This has the same columns as :attr:`filter_data_polars`, but the data
        is read only when ``collect()`` is called, so that only the rows and
        columns you select are loaded.

        Examples
        --------
        >>> import polars as pl
        >>> a1 = exp.filter_data_polars_lazy().filter(pl.col("well") == "A1").collect()
        """
        if self.spec_major_version == 2:
            return self._filter_data_polars_lazy_v2()
        return self._filter_data_polars_lazy_v1()

    def _filter_data_polars_lazy_v2(self) -> "pl.LazyFrame":
        from ._qslib import parse_filterdata_v2_json

        fdp = os.path.join(self._dir_base, "run/filter_data.json")
        if not os.path.isfile(fdp):
            raise DataNotAvailableError("filter_data", "Filter data file not found")
        if self.plate_type is None:
            raise ValueError("Plate type must be set before loading filter data.")
        with open(fdp, "r") as f:
            json_str = f.read()
        d = parse_filterdata_v2_json(json_str, self.plate_type).lazy()

        d = d.with_columns(
            pl.col("zone").cast(pl.Int64),
        )

        if self.plate_setup:
            d = d.join(
                self.plate_setup.to_polars_by_well().lazy().select("well", pl.col("name").alias("sample")),
                on="well",
                how="left",
                maintain_order="left",
            )
        return d

    def _filter_data_polars_lazy_v1(self) -> "pl.LazyFrame":
        fdc = self._get_filterdata_collection_v1()
        d = fdc.to_polars().lazy()

        # Convert timestamp from float seconds to datetime; cast integer columns to i64 for join compat
        d = d.with_columns(
            (pl.col("timestamp") * 1000).cast(pl.Datetime(time_unit="ms", time_zone="UTC")),
            pl.col("zone").cast(pl.Int64),
            pl.col("stage").cast(pl.Int64),
            pl.col("cycle").cast(pl.Int64),
            pl.col("step").cast(pl.Int64),
            pl.col("point").cast(pl.Int64),
        )

        start_time = self.activestarttime.timestamp() if self.activestarttime else None
        if start_time is not None:
            start_time_dt = datetime.fromtimestamp(start_time, tz=timezone.utc)
            d = d.with_columns(
                (pl.col("timestamp") - pl.lit(start_time_dt)).alias("time_since_start"),
            )

        d = d.sort("timestamp")

        duration = (
            (1000 * (pl.col("from") - pl.col("to")).abs() / pl.col("rate"))
            .alias("duration")
            .cast(pl.Duration(time_unit="ms"))
        )
        time_since_ramp = (pl.col("timestamp") - pl.col("timestamp_ramp")).alias("time_since_ramp")

        d = (
            d.join_asof(
                self.temperature_ramps_polars.lazy()
                .select("timestamp", "zone", "from", "to", "rate")
                .sort("timestamp"),
                on="timestamp",
                by="zone",
                suffix="_ramp",
                # Both sides are sorted just above; Polars can't check that itself with `by`.
                check_sortedness=False,
                coalesce=False,
            )
            .with_columns(
                pl.when(time_since_ramp > duration)
                .then(pl.col("to"))
                .otherwise(pl.col("from") + (time_since_ramp / duration) * (pl.col("to") - pl.col("from")))
                .alias("set_temperature")
            )
            .drop("timestamp_ramp", "to", "from")
        )
        if self.plate_setup:
            d = d.join(
                self.plate_setup.to_polars_by_well().lazy().select("well", pl.col("name").alias("sample")),
                on="well",
                how="left",
                maintain_order="left",
            )
        return d

    @property
    @cached_method
    def quant_data_polars(self) -> pl.DataFrame:
        """Raw quant data as a Polars DataFrame.

        Uses pre-computed .quant files if available, otherwise falls back to
        computing from TIFF images + ROI calibration.
        """
        quant_dir = Path(self._dir_eds) / "quant"
        images_dir = Path(self._dir_eds) / "images"
        from ._qslib import QuantDataCollection

        if quant_dir.is_dir() and any(quant_dir.glob("*.quant")):
            return QuantDataCollection.from_directory(str(self._dir_eds)).to_polars()
        elif images_dir.is_dir() and any(images_dir.glob("*.tiff")):
            return QuantDataCollection.from_tiffs_in_directory(str(self._dir_eds)).to_polars()
        else:
            raise DataNotAvailableError("quant_data", "No quant or TIFF data found")

    @property
    @cached_method
    def quant_data_from_tiffs_polars(self) -> pl.DataFrame:
        """Quant data computed from TIFF images + ROI calibration.

        Produces the same DataFrame as quant_data_polars but always uses
        TIFF images rather than pre-computed .quant files.
        """
        images_dir = Path(self._dir_eds) / "images"
        if not images_dir.is_dir() or not any(images_dir.glob("*.tiff")):
            raise DataNotAvailableError("quant_data_from_tiffs", "No TIFF images found")
        from ._qslib import QuantDataCollection

        return QuantDataCollection.from_tiffs_in_directory(str(self._dir_eds)).to_polars()

    @property
    @cached_method
    def roi_calibration(self):
        """ROI calibration data parsed from roi.ini."""
        from ._qslib import RoiCalibration

        cal_dir = Path(self._dir_eds) / "calibrations"
        roi_path = cal_dir / "roi.ini"
        if not roi_path.is_file():
            raise DataNotAvailableError("roi_calibration", "No roi.ini found")
        return RoiCalibration.parse(roi_path.read_text())

    @property
    @cached_method
    def tiff_images(self) -> dict:
        """Raw TIFF images as numpy arrays, keyed by (stage, cycle, step, point, filter_set, exposure_index).

        Returns a dict mapping tuple keys to numpy uint16 arrays of shape (height, width).
        """
        images_dir = Path(self._dir_eds) / "images"
        if not images_dir.is_dir() or not any(images_dir.glob("*.tiff")):
            raise DataNotAvailableError("tiff_images", "No TIFF images found")
        from ._qslib import FilterSet, decode_tiff

        result = {}
        for tiff_path in sorted(images_dir.glob("*.tiff")):
            parts = tiff_path.stem.split("_")
            stage = int(parts[0][1:])
            cycle = int(parts[1][1:])
            step = int(parts[2][1:])
            point = int(parts[3][1:])
            emission = int(parts[4][1:])
            excitation = int(parts[5][1:])
            exposure_idx = int(parts[6][1:])
            fs = FilterSet(excitation, emission)
            img = decode_tiff(tiff_path.read_bytes())
            result[(stage, cycle, step, point, fs, exposure_idx)] = img
        return result

    @property
    @cached_method
    def calibrations(self) -> dict:
        """Calibration data parsed from the EDS calibrations directory.

        Returns a dict with keys 'uniformity', 'background', and optionally 'puredye'.
        """
        from ._qslib import UniformityCalibration, BackgroundCalibration, PureDyeCalibration

        cal_dir = Path(self._dir_eds) / "calibrations"
        if not cal_dir.is_dir():
            raise DataNotAvailableError("calibrations", "No calibration data found")
        result = {}
        uni_path = cal_dir / "uniformity.ini"
        if uni_path.is_file():
            result["uniformity"] = UniformityCalibration.parse(uni_path.read_text())
        bg_path = cal_dir / "background.ini"
        if bg_path.is_file():
            result["background"] = BackgroundCalibration.parse(bg_path.read_text())
        pd_path = cal_dir / "puredye.ini"
        if pd_path.is_file():
            result["puredye"] = PureDyeCalibration.parse(pd_path.read_text())
        if not result:
            raise DataNotAvailableError("calibrations", "No calibration files found")
        return result

    @property
    @cached_method
    def filter_data_polars(self) -> pl.DataFrame:
        """Fluorescence data as a Polars table, with one row per reading.

        *LLM-written.*

        Each row is the reading for one well and one filter set at one data
        collection. The columns include:

        ``well``, ``sample``
            The well, such as ``"A1"``, and the name of the sample assigned
            to it, if any.
        ``filter_set``
            The filter set, such as ``"x1-m4"``.
        ``stage``, ``cycle``, ``step``, ``point``
            Where in the protocol the reading was taken, numbered from 1.
        ``fluorescence``
            The reading, in arbitrary units.
        ``sample_temperature``, ``set_temperature``
            The measured and set temperatures (°C) of the well's zone when
            the reading was taken.
        ``timestamp``, ``time_since_start``
            When the reading was taken, and how long that was after
            :attr:`activestarttime`.

        Files from QuantStudio 6 Pro and 7 Pro machines currently have a
        single ``temperature`` column in place of the two temperature
        columns, and no time columns.

        See Also
        --------
        filter_data : The same data as a Pandas table with columns for each well.
        filter_data_polars_lazy : A lazy version, for selecting data before loading it.

        Examples
        --------
        Readings for well A1 in filter set x1-m4:

        >>> import polars as pl
        >>> a1 = exp.filter_data_polars.filter(pl.col("well") == "A1", pl.col("filter_set") == "x1-m4")
        """
        return self.filter_data_polars_lazy().collect()

    @property
    @cached_method
    def filter_data(self) -> pd.DataFrame:
        """Fluorescence data as a Pandas table, with one row per data collection.

        *LLM-written.*

        Rows are indexed by ``(filter_set, stage, cycle, step, point)``, with
        the last four numbered from 1. Columns have two levels. Each well,
        such as ``"A1"``, has:

        ``("A1", "fl")``
            Fluorescence, in arbitrary units.
        ``("A1", "rt")``, ``("A1", "st")``
            The measured and set temperatures (°C) of the well's zone.

        The time of each data collection is in ``("time", "seconds")`` and
        ``("time", "hours")``, both measured from :attr:`activestarttime`,
        and in ``("time", "timestamp")``, as a Unix timestamp in seconds.

        Files from QuantStudio 6 Pro and 7 Pro machines currently have only
        the ``"fl"``, ``"rt"`` and ``("time", "timestamp")`` columns.

        See Also
        --------
        filter_data_polars : The same data as a Polars table with one row per reading.

        Examples
        --------
        Fluorescence of well A1 in filter set x1-m4:

        >>> exp.filter_data.loc["x1-m4", ("A1", "fl")]

        Plot it against time for stage 2:

        >>> exp.filter_data.loc[("x1-m4", 2)].plot(x=("time", "hours"), y=("A1", "fl"))
        """
        if self.spec_major_version == 1:
            return self._filter_data_v1_pandas()
        else:
            fdp = os.path.join(self._dir_base, "run/filter_data.json")
            if self.plate_type is None:
                raise ValueError("Plate type must be set before loading analysis.")
            if os.path.isfile(fdp):
                with open(fdp, "r") as f:
                    return _filterdata_df_v2(
                        json.load(f),
                        self.plate_type,
                        quant_files_path=(Path(self.root_dir) / "run/quant"),
                        start_time=(self.activestarttime.timestamp() if self.activestarttime else None),
                    )
            raise DataNotAvailableError("filter_data", "Filter data file not found")

    def _filter_data_v1_pandas(self) -> pd.DataFrame:
        """Convert Polars filter_data to legacy Pandas wide MultiIndex format."""
        pdf = self.filter_data_polars.to_pandas()

        start_time = self.activestarttime.timestamp() if self.activestarttime else None

        # Extract timestamp as float Unix seconds. Time-unit-agnostic:
        # filter_data_polars emits Datetime[ms, UTC], which to_pandas() preserves
        # as datetime64[ms, UTC] — so .astype("int64") would yield milliseconds,
        # not nanoseconds.
        pdf["timestamp"] = (pdf["timestamp"] - pd.Timestamp(0, tz="UTC")).dt.total_seconds()

        group_cols = ["filter_set", "stage", "cycle", "step", "point"]
        groups = pdf.groupby(group_cols, sort=False)

        # Determine well order from plate type
        from .plate_setup import _WELLNAMES_96, _WELLNAMES_384

        pt = self.plate_type or 96
        wellnames = _WELLNAMES_96 if pt == 96 else _WELLNAMES_384

        rows = []
        index_tuples = []
        for key, grp in groups:
            # Sort wells to match expected order
            grp = grp.set_index("well").reindex(wellnames)
            ts = grp["timestamp"].iloc[0]
            exposure = grp["exposure"].iloc[0]

            row_data = {"timestamp": ts, "exposure": exposure}
            for w in wellnames:
                row_data[(w, "fl")] = grp.loc[w, "fluorescence"]
                row_data[(w, "rt")] = grp.loc[w, "sample_temperature"]
                row_data[(w, "st")] = (
                    grp.loc[w, "set_temperature"]
                    if "set_temperature" in grp.columns
                    else grp.loc[w, "sample_temperature"]
                )
            rows.append(row_data)
            index_tuples.append(key)

        index = pd.MultiIndex.from_tuples(index_tuples, names=group_cols)

        # Build MultiIndex columns
        col_tuples = (
            [("time", "timestamp")]
            + [(w, v) for w in wellnames for v in ["fl", "rt", "st"]]
            + [("exposure", "exposure")]
        )
        col_index = pd.MultiIndex.from_tuples(col_tuples)

        # Build the data array
        data = []
        for row_data in rows:
            r = [row_data["timestamp"]]
            for w in wellnames:
                r.extend([row_data[(w, "fl")], row_data[(w, "rt")], row_data[(w, "st")]])
            r.append(row_data["exposure"])
            data.append(r)

        a = pd.DataFrame(data, index=index, columns=col_index)

        if start_time is not None:
            a[("time", "seconds")] = a[("time", "timestamp")] - start_time
            a[("time", "hours")] = a[("time", "seconds")] / 3600.0

        a.sort_index(inplace=True)

        # Reorder columns to match legacy format
        final_cols = pd.MultiIndex.from_tuples(
            [("time", v) for v in ["seconds", "hours", "timestamp"]]
            + [(w, v) for w in wellnames for v in ["fl", "rt", "st"]]
            + [("exposure", "exposure")]
        )
        return a.reindex(labels=final_cols, axis="columns")

    @property
    def multicomponent_data(self) -> pd.DataFrame:
        if self.spec_major_version == 1:
            mdp = os.path.join(self._dir_eds, "multicomponentdata.xml")
            if not os.path.isfile(mdp):
                raise DataNotAvailableError("multicomponentdata", "No multicomponentdata found")
            fdx = ET.parse(mdp)
            return _parse_multicomponent_data_v1(fdx)
        else:
            mdp = os.path.join(self._dir_base, "primary/multicomponent_data.json")
            if not os.path.isfile(mdp):
                raise DataNotAvailableError("multicomponentdata", "No multicomponentdata found")
            with open(mdp, "r") as f:
                return _parse_multicomponent_data_v2(json.load(f), self.plate_type)

    @property
    @cached_method
    def analysis_result(self) -> pd.DataFrame:
        if self.spec_major_version == 1:
            adp = os.path.join(self._dir_eds, "analysis_result.txt")
            if not os.path.isfile(adp):
                if self.runstate == "INIT":
                    raise DataNotAvailableError("analysis_result", "Run hasn't started yet: no data available.")
                else:
                    raise DataNotAvailableError("analysis_result", "Analysis result is not available")
            else:
                with open(adp, "r") as f:
                    return _parse_analysis_result(f.read(), plate_type=self.plate_type)[0]
        else:
            raise DataNotAvailableError(
                "analysis_result",
                "Analysis result is not available for spec version 2. You might find data in _analysis_dict_v2",
            )

    @property
    @cached_method
    def amplification_data(self) -> pd.DataFrame:
        if self.spec_major_version == 1:
            adp = os.path.join(self._dir_eds, "analysis_result.txt")
            if not os.path.isfile(adp):
                if self.runstate == "INIT":
                    raise DataNotAvailableError("amplification_data", "Run hasn't started yet: no data available.")
                raise DataNotAvailableError("amplification_data", "Amplification data is not available")
            with open(adp, "r") as f:
                return _parse_analysis_result(f.read(), plate_type=self.plate_type)[1]
        else:
            raise DataNotAvailableError(
                "amplification_data",
                "Amplification data is not available for spec version 2. You might find data in _analysis_dict_v2",
            )

    @property
    @cached_method
    def _analysis_dict_v2(self) -> dict:
        adp = os.path.join(self.root_dir, "primary/analysis_result.json")
        if not os.path.isfile(adp):
            raise DataNotAvailableError("analysis_result", "Analysis result is not available")
        else:
            with open(adp, "r") as f:
                return json.load(f)

    # def _update_from_data(self) -> None:
    #     if self.spec_major_version == 1:

    #         adp = os.path.join(self._dir_eds, "analysis_result.txt")
    #         if self.plate_type is None:
    #             raise ValueError("Plate type must be set before loading analysis.")
    #         if os.path.isfile(adp):
    #             with open(adp, "r") as f:
    #                 (
    #                     self._analysis_result,
    #                     self._amplification_data,
    #                 ) = _parse_analysis_result(
    #                     f.read(), plate_type=self.plate_type
    #                 )  # FIXME: plate type
    #     else:  # spec version 2

    #         ap = Path(self.root_dir) / "primary" / "analysis_result.json"
    #         if ap.is_file():
    #             self._analysis_dict = json.load(ap.open())

    def data_for_sample(self, sample: str) -> pd.DataFrame:
        """Convenience function to return data for a specific sample.

        Finds wells using :code:`self.plate_setup.sample_wells[sample]`, then
        returns :code:`self.filter_data.loc[:, wells]`

        Parameters
        ----------
        sample : str
            sample name

        Returns
        -------
        pd.Dataframe
            Slice of :attr:`filter_data`.  Will have multiple wells if sample is in multiple wells.
        """
        wells = ["time"] + [f"{x[0]}{int(x[1:])}" for x in self.plate_setup.sample_wells[sample]]
        x = self.filter_data.loc[:, wells]
        return x

    def _msglog_path(self) -> Path:
        if self.spec_major_version == 1:
            return Path(self._dir_eds) / "messages.log"
        else:
            return Path(self._dir_base) / "run" / "messages.log"

    def _update_from_log(self) -> None:
        logpath = self._msglog_path()
        if not logpath.is_file():
            return
        self._protocol_from_log = None
        msglog = logpath.read_bytes()

        ms = RunLogInfo.parse(msglog)
        self.runstarttime = datetime.fromtimestamp(ms.runstarttime, tz=timezone.utc) if ms.runstarttime else None
        self.runendtime = datetime.fromtimestamp(ms.runendtime, tz=timezone.utc) if ms.runendtime else None
        self.prerunstart = datetime.fromtimestamp(ms.prerunstart, tz=timezone.utc) if ms.prerunstart else None
        self.activestarttime = (
            datetime.fromtimestamp(ms.activestarttime, tz=timezone.utc) if ms.activestarttime else None
        )
        self.activeendtime = datetime.fromtimestamp(ms.activeendtime, tz=timezone.utc) if ms.activeendtime else None
        self.runstate = ms.runstate

        self.stages = pl.DataFrame(
            {
                "stage": ms.stage_names,
                "stage_name": ms.stage_names,
                "start_time": [
                    datetime.fromtimestamp(x, tz=timezone.utc) if x is not None else None for x in ms.stage_start_times
                ],
                "end_time": [
                    datetime.fromtimestamp(x, tz=timezone.utc) if x is not None else None for x in ms.stage_end_times
                ],
            },
            schema=_STAGES_SCHEMA,
        ).with_row_index("stage_index")

        # A stage that has not finished has no end time, so these can be null.
        if self.activestarttime:
            self.stages = self.stages.with_columns(
                start_seconds=(pl.col("start_time") - self.activestarttime).dt.total_milliseconds().cast(pl.Float64)
                / 1000,
                end_seconds=(pl.col("end_time") - self.activestarttime).dt.total_milliseconds().cast(pl.Float64) / 1000,
            )
        else:
            self.stages = self.stages.with_columns(
                start_seconds=pl.lit(None, dtype=pl.Float64),
                end_seconds=pl.lit(None, dtype=pl.Float64),
            )

        try:
            # In normal runs, the protocol is there without the PROT command at the
            # beginning of the log as an info command, with quote.message.  Let's
            # try to grab it!
            if m := re.match(
                rb"^Info (?:[\d.]+) (<quote.message>.*?</quote.message>)",
                msglog,
                re.DOTALL | re.MULTILINE,
            ):
                prot_u = m[1].decode("utf-8")
                # Remove extraneous blank lines that can cause parsing failures
                prot_u = re.sub(r"\n\s*\n", "\n", prot_u)
                # The NEXT RP line gives the protocol name and sample volume.  Runs started by
                # qslib have none: their messages.log begins after the RP command.
                rp = _parse_next_rp(msglog)
                if rp:
                    pname_u, rp_opts = rp
                    prot = Protocol.from_scpi_string(f"PROT {quote_string_if_needed(pname_u)} {prot_u}")
                    if "samplevolume" in rp_opts:
                        prot.volume = float(rp_opts["samplevolume"])
                    if "covertemperature" in rp_opts:
                        prot.covertemperature = float(rp_opts["covertemperature"])
                else:
                    prot = Protocol.from_scpi_string(f"PROT unknown_name {prot_u}")
                self._protocol_from_log = prot

                # Now that we know the protocol name, we can search for whether the protocol was changed later:
                for mm in re.finditer(
                    rb"^Debug.*<quote.message>C:.* (PROT[ O].*\n(c:.*\n)+.*)</quote.message>",
                    msglog,
                    re.MULTILINE,
                ):
                    prot_text = mm[1].decode("utf-8").replace("\nc:", "\n")
                    # Remove extraneous blank lines that can cause parsing failures
                    prot_text = re.sub(r"\n\s*\n", "\n", prot_text)
                    newprot = Protocol.from_scpi_string(prot_text)
                    # if newprot.name == prot.name:
                    self._protocol_from_log = newprot

        except ValueError:
            self._protocol_from_log = None

    def _events_from_log(self) -> pl.DataFrame:
        try:
            msglog = self._msglog_path().read_bytes()
        except FileNotFoundError:
            raise ValueError("no events data")

        events = []
        for m in re.finditer(rb"^Debug ([\d.]+) (Drawer|Cover) (.+)$", msglog, re.MULTILINE):
            events.append((int(float(m[1]) * 1000), m[2].decode("utf-8"), m[3].decode("utf-8")))

        events = pl.DataFrame(
            events,
            schema={"time": pl.Datetime("ms", "UTC"), "type": pl.Categorical, "message": pl.Categorical},
            orient="row",
        )

        if self.activestarttime:
            events = events.with_columns(
                seconds=self._time_after_activestart_pl("time", "s"),
                hours=self._time_after_activestart_pl("time", "h"),
            )
        else:
            events = events.with_columns(
                seconds=pl.lit(None, dtype=pl.Float64),
                hours=pl.lit(None, dtype=pl.Float64),
            )

        return events

    @property
    @cached_method
    def events(self) -> pl.DataFrame:
        return self._events_from_log()

    @property
    @cached_method
    def temperatures(self) -> pd.DataFrame:
        """
        A DataFrame of temperature readings, at one second resolution, during the experiment
        (and potentially slightly before and after, if included in the message log).

        *Partly LLM-written.*

        Columns (as multi-index):

        ("time", ...) : float
            Time of temperature reading, for choices of "timestamp" (Unix timestamp in seconds),
            "seconds" (seconds since the *active* start of the run), or "hours". The latter two may
            be negative, and may not be set if the run never became active.

        ("sample", ...) : float
            Sample temperature for each zone (numbered from 1), and average in "avg".

        ("block", ...) : float
            Block temperature for each zone (numbered from 1), and average in "avg".

        ("other", "cover") : float
            Cover temperature

        ("other", "heatsink") : float
            Heatsink temperature

        Raises
        ------
        DataNotAvailableError
            If the experiment has no temperature data.

        Examples
        --------
        Average sample temperature across the zones, at each time:

        >>> exp.temperatures[("sample", "avg")]

        """

        temps, _ = self._temperatures_from_log()
        if temps is None:
            raise ValueError("Could not load temperatures")
        return temps

    @property
    @cached_method
    def num_zones(self) -> int:
        temps, num_zones = self._temperatures_polars
        if temps is None:
            raise ValueError("Could not load temperatures")
        return num_zones

    @property
    @cached_method
    def _temperatures_polars(self) -> tuple[pl.DataFrame, int]:
        from ._qslib import TemperatureLog, get_n_zones

        try:
            b = self._msglog_path().read_bytes()
        except FileNotFoundError:
            raise DataNotAvailableError("temperatures", "no temperature data")
        try:
            n_zones = get_n_zones(b)
        except Exception:
            raise DataNotAvailableError("temperatures", "no temperature data")
        tl = TemperatureLog.parse_to_polars(b)
        return tl, n_zones

    @property
    @cached_method
    def temperatures_polars(self) -> pl.DataFrame:
        """Long-format temperature log (one row per (timestamp, zone, kind))
        with columns ``timestamp`` (float seconds since epoch), ``temperature``,
        ``zone`` (1-indexed, null for heatsink/cover), ``kind`` (one of
        "sample", "block", "heatsink", "cover"), and ``time``
        (``Datetime[ms, UTC]``).

        For the 0.14-era wide schema with one column per zone, use
        :attr:`temperatures_polars_wide`.
        """
        tl, n_zones = self._temperatures_polars
        return tl.with_columns(
            (pl.col("timestamp") * 1000).cast(pl.Datetime(time_unit="ms", time_zone="UTC")).alias("time")
        )

    @property
    @cached_method
    def temperatures_polars_wide(self) -> pl.DataFrame:
        """Wide-format temperature log matching the 0.14 schema, with a single row
        per timestamp with one column per (kind, zone) — ``sample_1..N``,
        ``heatsink``, ``cover``, ``block_1..N`` — and ``timestamp`` as
        ``Datetime[ms, UTC]``.

        The default :attr:`temperatures_polars` is long-format (one row per
        zone × kind); use this accessor if you need the legacy wide shape.
        """
        tl, n_zones = self._temperatures_polars
        colname = (
            pl.when(pl.col("kind").is_in(["sample", "block"]))
            .then(pl.col("kind") + pl.lit("_") + pl.col("zone").cast(pl.Utf8))
            .otherwise(pl.col("kind"))
            .alias("colname")
        )
        wide = (
            tl.with_columns(colname)
            .pivot(on="colname", index="timestamp", values="temperature")
            .with_columns((pl.col("timestamp") * 1000).cast(pl.Datetime(time_unit="ms", time_zone="UTC")))
        )
        ordered = (
            ["timestamp"]
            + [f"sample_{i}" for i in range(1, n_zones + 1)]
            + ["heatsink", "cover"]
            + [f"block_{i}" for i in range(1, n_zones + 1)]
        )
        return wide.select(ordered)

    def _temperatures_from_log(self) -> tuple[pd.DataFrame, int]:
        temperatures_polars, num_zones = self._temperatures_polars

        # Convert from long to wide format:
        temperatures_polars = temperatures_polars.with_columns(
            pl.col("zone").fill_null("null")
        ).pivot(  # see https://github.com/pola-rs/polars/issues/14445
            index="timestamp", values="temperature", on=["kind", "zone"]
        )

        temperatures = pd.DataFrame(
            columns=pd.MultiIndex.from_tuples(
                [(cast(str, "time"), cast(Union[str, int], "timestamp"))]
                + [("sample", n) for n in range(1, num_zones + 1)]
                + [("other", "heatsink"), ("other", "cover")]
                + [("block", n) for n in range(1, num_zones + 1)]
            )
        )
        temperatures[("time", "timestamp")] = temperatures_polars["timestamp"]
        for zone in range(1, num_zones + 1):
            temperatures[("sample", zone)] = temperatures_polars[f'{{"sample","{zone}"}}']
            temperatures[("block", zone)] = temperatures_polars[f'{{"block","{zone}"}}']
        temperatures[("other", "heatsink")] = temperatures_polars['{"heatsink","null"}']
        temperatures[("other", "cover")] = temperatures_polars['{"cover","null"}']

        if self.activestarttime:
            temperatures[("time", "seconds")] = temperatures[("time", "timestamp")] - self.activestarttime.timestamp()
            temperatures[("time", "hours")] = temperatures[("time", "seconds")] / 3600.0
        temperatures[("sample", "avg")] = temperatures["sample"].mean(axis=1)
        temperatures[("block", "avg")] = temperatures["block"].mean(axis=1)

        return temperatures, num_zones

    def _find_anneal_stages(self) -> list[int]:
        anneal_stages = []
        for i, stage in enumerate(self.protocol.stages):
            if any(
                getattr(step, "collect", False) and (getattr(step, "temp_increment", 0.0) < 0.0) for step in stage.steps
            ):
                anneal_stages.append(i + 1)
        return anneal_stages

    def _find_melt_stages(self, anneal_stages: Sequence[int] | None) -> tuple[list[int], list[int]]:
        melt_stages = []
        for i, stage in enumerate(self.protocol.stages):
            if any(
                getattr(step, "collect", False) and (getattr(step, "temp_increment", 0.0) > 0.0) for step in stage.steps
            ):
                melt_stages.append(i + 1)

        if (
            (anneal_stages is not None)
            and (len(anneal_stages) > 0)
            and (len(melt_stages) > 0)
            and (max(anneal_stages) + 1 < min(melt_stages))
        ):
            between_stages = [x for x in range(max(anneal_stages) + 1, min(melt_stages))]
        else:
            between_stages = []

        return melt_stages, between_stages

    def plot_anneal_melt(
        self,
        samples: str | Sequence[str] | None = None,
        filters: str | FilterSet | Collection[str | FilterSet] | None = None,
        anneal_stages: int | Sequence[int] | None = None,
        melt_stages: int | Sequence[int] | None = None,
        between_stages: int | Sequence[int] | None = None,
        process: Sequence[PolarsProcessor] | PolarsProcessor | None = None,
        normalization: PolarsProcessor | None = None,
        ax: "Axes | None" = None,
        marker: str | None = None,
        legend: bool | Literal["inset", "right"] = True,
        figure_kw: dict[str, Any] | None = None,
        line_kw: dict[str, Any] | None = None,
    ) -> "Axes":
        """
        Plots anneal/melt curves.

        *Partly LLM-written.*

        This uses solid lines for the anneal, dashed lines for the melt, and
        dotted lines for anything "between" the anneal and melt (for example, a temperature
        hold).

        Line labels are intended to provide full information when read in combination with
        the axes title.  They will only include information that does not apply to all
        lines.  For example, if every line is from the same filter set, but different
        samples, then only the sample will be shown.  If every line is from the same sample,
        but different filter sets, then only the filter set will be shown. Wells are shown
        if a sample has multiple wells.

        Parameters
        ----------

        samples
            A reference to a single sample (a string), a list of sample names, or a Python
            regular expression as a string, matching sample names (full start-to-end matches
            only). Well names may also be included, in which case each well will be treated
            without regard to the sample name that may refer to it.  Note this means you cannot
            give your samples names that correspond with well references.  If not provided,
            all (named) samples will be included.

        filters
            Optional. A filterset (string or `FilterSet`) or list of filtersets to include in the
            plot.  Multiple filtersets will be plotted *on the same axes*.  Optional;
            if None, then all filtersets with data in the experiment will be included.

        anneal_stages, melt_stages, between_stages : int or sequence of int or None
            Optional. A stage or list of stages (integers, starting from 1), corresponding to the
            anneal, melt, and stages between the anneal and melt (if any).  Any of these
            may be None, in which case the function will try to determine the correct values
            automatically.  ``between_stages`` is determined automatically only when
            ``melt_stages`` is.

        process : Processor or sequence of Processor, optional
            One or more processors from :mod:`qslib.processors` to apply to the
            fluorescence, in order, such as ``NormToMeanPerWell(stage=2)``. A
            processor may refer to stages that are not plotted.

        normalization
            Optional. A single Processor to apply to the data; an older alternative to
            ``process``. By default, this is NormRaw, which
            passes through raw fluorescence values.  NormToMeanPerWell also works well.

        ax
            Optional.  An axes to put the plot on.  If not provided, the function will
            create a new figure, by default with constrained_layout=True, though this
            can be modified with figure_kw.

        marker
            The marker format for data points, or None for no markers (default).

        legend
            Whether to add a legend.  True (default) decides whether to have the legend
            as an inset or to the right of the axes based on the number of lines.  "inset"
            and "right" specify the positioning.  Note that for "right", you must use
            some method to adjust the axes positioning: constrained_layout, tight_layout,
            or manually reducing the axes width are all options.

        figure_kw
            Optional.  A dictionary of options passed through as keyword options to
            the figure creation.  Only applies if ax is None.

        line_kw
            Optional.  A dictionary of keywords passed to all three plotting commands.

        Returns
        -------

        matplotlib.axes.Axes
            The axes object of the plot.

        Examples
        --------
        Plot two samples, normalized to their mean fluorescence in stage 2:

        >>> from qslib.processors import NormToMeanPerWell
        >>> ax = exp.plot_anneal_melt(
        ...     ["sample 1", "sample 2"], filters="x1-m4", process=NormToMeanPerWell(stage=2)
        ... )

        """

        import matplotlib.pyplot as plt
        from .processors import NormRaw

        if process is None:
            process = [normalization or NormRaw()]
        elif normalization:
            raise ValueError("Can't specify both process and normalization (include normalization in process list).")
        if isinstance(process, PolarsProcessor):
            process = [process]

        if filters is None:
            filters = self.all_filters

        samples = self._get_samples(samples)

        filters = _normalize_filters(filters)

        if anneal_stages is None:
            anneal_stages = self._find_anneal_stages()
        elif isinstance(anneal_stages, int):
            anneal_stages = [anneal_stages]
        else:
            anneal_stages = list(anneal_stages)

        if melt_stages is None:
            melt_stages, between_stages = self._find_melt_stages(anneal_stages)
        elif isinstance(melt_stages, int):
            melt_stages = [melt_stages]
        else:
            melt_stages = list(melt_stages)

        if between_stages is None:
            between_stages = []
        elif isinstance(between_stages, int):
            between_stages = [between_stages]
        else:
            between_stages = list(between_stages)

        if ax is None:
            ax = plt.figure(**({"constrained_layout": True} | ({} if figure_kw is None else figure_kw))).add_subplot()

        data = self.filter_data_polars.lazy()

        all_wells = self.plate_setup.get_wells(samples)

        reduceddata = data.filter(
            pl.col("filter_set").is_in([f.lowerform for f in filters]) & pl.col("well").is_in(all_wells)
        )

        reduceddata, ylabel = polars_process(reduceddata, process, ylabel="fluorescence")

        anneallines: "list[list[Line2D]]" = []
        meltlines: "list[list[Line2D]]" = []
        betweenlines: "list[list[Line2D]]" = []

        reduceddata = reduceddata.collect()

        for filter in filters:
            for sample in samples:
                wells = self.plate_setup.get_wells(sample)

                for well in wells:
                    # Filter data for this specific filter, sample, and well
                    well_data = reduceddata.filter(
                        (pl.col("filter_set") == filter.lowerform) & (pl.col("well") == well)
                    )

                    # Separate data by stage type
                    annealdat = well_data.filter(pl.col("stage").is_in(anneal_stages))
                    meltdat = well_data.filter(pl.col("stage").is_in(melt_stages))

                    if len(between_stages) > 0:
                        betweendat = well_data.filter(pl.col("stage").is_in(between_stages))
                    else:
                        betweendat = None

                    label = _gen_label(
                        self.plate_setup.get_descriptive_string(sample),
                        well,
                        filter,
                        samples,
                        wells,
                        filters,
                    )

                    anneallines.append(
                        ax.plot(
                            annealdat["sample_temperature"],
                            annealdat["processed_fluorescence"],
                            label=label,
                            marker=marker,
                            **(line_kw if line_kw is not None else {}),
                        )
                    )

                    color = anneallines[-1][-1].get_color()

                    meltlines.append(
                        ax.plot(
                            meltdat["sample_temperature"],
                            meltdat["processed_fluorescence"],
                            color=color,
                            linestyle="dashed",
                            marker=marker,
                            **(line_kw if line_kw is not None else {}),
                        )
                    )

                    if betweendat is not None:
                        betweenlines.append(
                            ax.plot(
                                betweendat["sample_temperature"],
                                betweendat["processed_fluorescence"],
                                color=color,
                                linestyle="dotted",
                                marker=marker,
                                **(line_kw if line_kw is not None else {}),
                            )
                        )

        ax.set_xlabel("temperature (°C)")

        ax.set_ylabel(ylabel)

        if legend is True:
            if len(anneallines) < 6:
                legend = "inset"
            else:
                legend = "right"

        if legend == "inset":
            ax.legend()
        elif legend == "right":
            ax.legend(bbox_to_anchor=(1.04, 1), loc="upper left")

        ax.set_title(
            _gen_axtitle(
                self.name,
                anneal_stages + between_stages + melt_stages,
                samples,
                all_wells,
                filters,
            )
        )

        return ax

    def _get_samples(self, samples: str | Sequence[str] | None) -> Sequence[str]:
        if isinstance(samples, str):
            if samples in self.plate_setup.sample_wells:
                samples = [samples]
            else:
                samples = [k for k in self.plate_setup.sample_wells if re.match(samples + "$", k)]
                if not samples:
                    raise ValueError("Samples not found")
        elif samples is None:
            samples = list(self.plate_setup.sample_wells.keys())
        return samples

    def plot_over_time(
        self,
        samples: str | Sequence[str] | None = None,
        filters: str | FilterSet | Collection[str | FilterSet] | None = None,
        stages: slice | int | Sequence[int] = slice(None),
        process: Sequence[PolarsProcessor] | PolarsProcessor | None = None,
        normalization: PolarsProcessor | None = None,
        ax: "Axes" | "Sequence[Axes]" | None = None,
        legend: bool | Literal["inset", "right"] = True,
        temperatures: Literal[False, "axes", "inset", "twin"] = "axes",
        marker: str | None = None,
        stage_lines: bool | Literal["fluorescence", "temperature"] = True,
        annotate_stage_lines: (
            bool | float | Literal["fluorescence", "temperature"] | Tuple[Literal["fluorescence", "temperature"], float]
        ) = True,
        annotate_events: bool = True,
        figure_kw: dict[str, Any] | None = None,
        line_kw: dict[str, Any] | None = None,
        time_units: Literal["h", "m", "s"] = "h",
    ) -> "Sequence[Axes]":
        """
        Plots fluorescence over time, optionally with temperatures over time.

        *Partly LLM-written.*

        Line labels are intended to provide full information when read in combination with
        the axes title.  They will only include information that does not apply to all
        lines.  For example, if every line is from the same filter set, but different
        samples, then only the sample will be shown.  If every line is from the same sample,
        but different filter sets, then only the filter set will be shown. Wells are shown
        if a sample has multiple wells.

        Parameters
        ----------

        samples
            A reference to a single sample (a string), a list of sample names, or a Python
            regular expression as a string, matching sample names (full start-to-end matches
            only). Well names may also be included, in which case each well will be treated
            without regard to the sample name that may refer to it.  Note this means you cannot
            give your samples names that correspond with well references.  If not provided,
            all (named) samples will be included.

        filters
            Optional. A filterset (string or `FilterSet`) or list of filtersets to include in the
            plot.  Multiple filtersets will be plotted *on the same axes*.  Optional;
            if None, then all filtersets with data in the experiment will be included.

        stages
            Optional.  A stage, list of stages, or slice (all using integers starting
            from 1), to include in the plot.  By default, all stages are plotted.
            For example, to plot stage 2, use `stages=2`; to plot stages 2 and 4, use
            `stages=[2, 4]`, to plot stages 3 through 15, use `stages=slice(3, 16)`
            (Python ranges are exclusive on the end). Note that in a slice, you
            can use `None` instead of a number to denote the beginning/end.

        process : Processor or sequence of Processor, optional
            One or more processors from :mod:`qslib.processors` to apply to the
            fluorescence, in order, such as ``NormToMeanPerWell(stage=2)``. A
            processor may refer to stages that are not plotted.

        normalization
            Optional. A single Processor to apply to the data; an older alternative to
            ``process``. By default, this is NormRaw, which
            passes through raw fluorescence values.  NormToMeanPerWell also works well.

        temperatures
            Optional (default "axes").  Several alternatives for displaying temperatures.
            "axes" uses a separate axes (created if ax is not provided, otherwise ax must
            be a list of two axes).

            ``False`` leaves out the temperature plot.

            Temperatures are from :attr:`temperatures_polars`, and are thus the temperatures
            as recorded during the run, not the set temperatures.  Note that this has a
            *very* large number of data points, something that should be dealt with at
            some point.

        ax
            Optional.  An axes to put the plot on.  If not provided, the function will
            create a new figure, by default with constrained_layout=True, though this
            can be modified with figure_kw.  If `temperatures="axes"`, you must provide
            a list or tuple of *two* axes, the first for fluorescence, the second
            for temperature.

        marker
            The marker format for data points, or None for no markers (default).

        legend
            Whether to add a legend.  True (default) decides whether to have the legend
            as an inset or to the right of the axes based on the number of lines.  "inset"
            and "right" specify the positioning.  Note that for "right", you must use
            some method to adjust the axes positioning: constrained_layout, tight_layout,
            or manually reducing the axes width are all options.

        stage_lines
            Whether to include dotted vertical lines on transitions between stages.  If
            "fluorescence" or "temperature", include only on one of the two axes.

        annotate_stage_lines
            Whether to include text annotations for stage lines.  Float parameter allows
            setting the minimum duration of stage, as a fraction of total plotted time, to
            annotate, in order to avoid overlapping annotations (default threshold is 0.05).

        annotate_events
            Whether to include annotations for events (drawer open/close, cover open/close).

        figure_kw
            Optional.  A dictionary of options passed through as keyword options to
            the figure creation.  Only applies if ax is None.

        line_kw
            Optional.  A dictionary of keywords passed to fluorescence plot commands.

        time_units : {"h", "m", "s"}, optional
            Units for the time axis: hours (default), minutes or seconds.

        Returns
        -------
        sequence of matplotlib.axes.Axes
            The fluorescence axes, followed by the temperature axes if there is one.

        Examples
        --------
        Plot two samples in one filter set, with time in minutes:

        >>> axes = exp.plot_over_time(["sample 1", "sample 2"], filters="x1-m4", time_units="m")

        Plot wells A1 and A2 for stages 2 to 4, without temperatures:

        >>> axes = exp.plot_over_time(["A1", "A2"], stages=[2, 3, 4], temperatures=False)

        """

        import matplotlib.pyplot as plt
        from matplotlib.axes import Axes

        if process is None:
            process = [normalization or NormRaw()]
        elif normalization:
            raise ValueError("Can't specify both process and normalization (include normalization in process list).")
        if filters is None:
            filters = self.all_filters

        filters = _normalize_filters(filters)

        samples = self._get_samples(samples)

        if isinstance(stages, int):
            stages = [stages]

        fig = None

        if ax is None:
            if temperatures == "axes":
                fig, ax_arr = plt.subplots(
                    2,
                    1,
                    sharex="all",
                    gridspec_kw={"height_ratios": [3, 1]},
                    **(cast(dict[str, Any], {"constrained_layout": True}) | ({} if figure_kw is None else figure_kw)),
                )
                ax = list(ax_arr)
            else:
                fig, ax = plt.subplots(1, 1, **({} if figure_kw is None else figure_kw))
                ax = [cast("Axes", ax)]

        elif (not isinstance(ax, (Sequence, np.ndarray))) or isinstance(ax, Axes):
            ax = [ax]

        ax = cast("Sequence[Axes]", ax)

        data = self.filter_data_polars.lazy()

        data = data.with_columns(time=self._time_after_activestart_pl("timestamp", time_units))

        all_wells = data.filter(pl.col("sample").is_in(samples) | pl.col("well").is_in(samples))

        reduceddata = all_wells.filter(pl.col("filter_set").is_in([f.lowerform for f in filters]))

        reduceddata, ylabel = polars_process(reduceddata, process, ylabel="fluorescence")

        # A processor may refer to a stage outside the selection, such as a baseline stage.
        selected = _stage_selection(pl.col("stage"), stages)
        if selected is not None:
            reduceddata = reduceddata.filter(selected)

        lines = []
        reduceddata = reduceddata.collect()

        # Polars does not order its groups, so put them in the order asked for.  Samples
        # may be given as well names, in which case that is what a group is placed by.
        from .plate_setup import _WELLNAMES_96, _WELLNAMES_384

        wellnames = _WELLNAMES_96 if (self.plate_type or 96) == 96 else _WELLNAMES_384
        filter_strings = [f.lowerform for f in filters]

        def plot_order(group: tuple[tuple[Any, ...], pl.DataFrame]) -> tuple[int, int, int]:
            filter, sample, well = group[0]
            # A line is placed by whichever of its sample and well name came first in the
            # list, so that a well asked for by name keeps its place even when its sample
            # was also asked for.
            asked_for = [samples.index(name) for name in (sample, well) if name in samples]
            return (filter_strings.index(filter), min(asked_for), wellnames.index(well))

        for (filter, sample, well), group in sorted(
            reduceddata.group_by(["filter_set", "sample", "well"]), key=plot_order
        ):
            label = _gen_label(
                sample,  # self.plate_setup.get_descriptive_string(sample), # FIXME
                well,
                filter,
                samples,
                [],  # self.plate_setup.get_wells(sample), # FIXME
                filters,
            )

            lines.append(
                ax[0].plot(
                    group["time"],
                    group["processed_fluorescence"],
                    label=label,
                    marker=marker,
                    **(line_kw if line_kw is not None else {}),
                )
            )

        ax[-1].set_xlabel(f"time ({time_units})")

        ax[0].set_ylabel(ylabel)

        if legend is True:
            if len(lines) < 6:
                legend = "inset"
            else:
                legend = "right"

        if legend == "inset":
            ax[0].legend()
        elif legend == "right":
            ax[0].legend(bbox_to_anchor=(1.04, 1), loc="upper left")

        xlims = ax[0].get_xlim()

        if isinstance(annotate_stage_lines, (tuple, list)):
            if annotate_stage_lines[0] == "fluorescence":
                fl_asl: bool | float = annotate_stage_lines[1]
                t_asl: bool | float = False
            elif annotate_stage_lines[0] == "temperature":
                fl_asl = False
                t_asl = annotate_stage_lines[1]
            else:
                raise ValueError
        elif annotate_stage_lines == "temperature":
            t_asl = True
            fl_asl = False
        elif annotate_stage_lines == "fluorescence":
            t_asl = False
            fl_asl = True
        else:
            t_asl = annotate_stage_lines
            fl_asl = annotate_stage_lines

        if stage_lines == "temperature":
            t_sl = True
            fl_sl = False
        elif stage_lines == "fluorescence":
            t_sl = False
            fl_sl = True
        else:
            t_sl = stage_lines
            fl_sl = stage_lines

        self._annotate_stages(ax[0], fl_sl, fl_asl, xlims[1] - xlims[0], stages=stages, x_units=time_units)

        if annotate_events:
            self._annotate_events(ax[0], x_units=time_units)

        if temperatures == "axes":
            if len(ax) < 2:
                raise ValueError("Temperature axes requires at least two axes in ax")

            xlims = ax[0].get_xlim()

            tmin = reduceddata.select(pl.col("time")).min()["time"][0]
            tmax = reduceddata.select(pl.col("time")).max()["time"][0]

            self.plot_temperatures(
                # No selected data means no range to restrict the temperatures to.
                times=None if (tmin is None or tmax is None) else (tmin, tmax),
                ax=ax[1],
                stage_lines=t_sl,
                annotate_stage_lines=t_asl,
                annotate_events=annotate_events,
                time_units=time_units,
            )

            ax[0].set_xlim(xlims)
            ax[1].set_xlim(xlims)
        elif temperatures is False:
            pass
        else:
            raise NotImplementedError

        ax[0].set_title(_gen_axtitle(self.name, stages, samples, all_wells, filters))

        return ax

    def plot_protocol(self, ax: Optional[Axes] = None) -> "Tuple[Axes, Tuple[List[Line2D], List[Line2D]]]":
        """A plot of the temperature and data collection points in the experiment's protocol."""

        return self.protocol.plot_protocol(ax)

    def plot_temperatures(
        self,
        *,
        sel: pl.Expr | None = None,
        times: tuple[float, float] | None = None,
        ax: "Axes | None" = None,
        stage_lines: bool = True,
        annotate_stage_lines: bool | float = True,
        annotate_events: bool = True,
        legend: bool = False,
        figure_kw: Mapping[str, Any] | None = None,
        line_kw: Mapping[str, Any] | None = None,
        time_units: Literal["h", "m", "s"] = "h",
        method: Literal["matplotlib", "altair"] = "matplotlib",
    ) -> "Axes":
        """Plot sample temperature readings.

        *Partly LLM-written.*

        Parameters
        ----------

        sel
            A selector for the temperature DataFrame.  This is not necessarily
            easy to use; `times` is an easier alternative.
            It is a Polars expression on the columns of :attr:`temperatures_polars`.

        times
            Constructs a selector to show temperatures for a time range (after activestarttime).
            ``sel`` should not be set. Time is measured in ``time_units``.

        time_units
            The units of the time range, and units to plot.  "h" for hours, "m" for minutes, "s" for seconds.

        ax
            Optional.  An axes to put the plot on.  If not provided, the function will
            create a new figure, which can be modified with figure_kw.

        stage_lines
            Whether to include dotted vertical lines on transitions between stages.

        annotate_stage_lines
            Whether to include text annotations for stage lines.  Float parameter allows
            setting the minimum duration of stage, as a fraction of total plotted time, to
            annotate, in order to avoid overlapping annotations (default threshold is 0.05).

        annotate_events
            Whether to include annotations for events (cover opening/closing, drawer opening/closing).

        legend
            Whether to add a legend.

        figure_kw
            Optional.  A dictionary of options passed through as keyword options to
            the figure creation.  Only applies if ax is None.

        line_kw
            Optional.  A dictionary of keywords passed to plot commands.

        method : {"matplotlib", "altair"}, optional
            Plot with Matplotlib (default) or Altair. The options for axes,
            lines and annotations apply only to Matplotlib.

        Returns
        -------
        matplotlib.axes.Axes or altair.Chart

        Raises
        ------
        DataNotAvailableError
            If the experiment has no temperature data.

        Examples
        --------
        Plot the first ten minutes of the run:

        >>> ax = exp.plot_temperatures(times=(0, 10), time_units="m")
        """

        import matplotlib.pyplot as plt
        from matplotlib.axes import Axes

        temps = self.temperatures_polars.with_columns(
            time=self._time_after_activestart_pl("time", time_units),
        )

        if sel is None:
            sel = True
        if times is None:
            times = True
        else:
            times = pl.col("time").is_between(times[0], times[1])

        if (sel is not True) or (times is not True):
            temps = temps.filter(sel, times)

        if method == "matplotlib":
            import matplotlib.pyplot as plt

            if ax is None:
                _, ax = plt.subplots(**(figure_kw or {}))

            ax = cast(Axes, ax)

            for x in range(1, self.num_zones + 1):
                t = temps.filter(pl.col("kind") == "sample", pl.col("zone") == x)
                ax.plot(
                    t["time"],
                    t["temperature"],
                    label=f"zone {x}",
                    **(line_kw or {}),
                )

            tmax, tmin = temps["time"].max(), temps["time"].min()
            tot_time = (tmax - tmin) if (tmax is not None and tmin is not None) else 0.0

            self._annotate_stages(ax, stage_lines, annotate_stage_lines, tot_time, stages=False, x_units=time_units)

            if annotate_events:
                self._annotate_events(ax, x_units=time_units)

            ax.set_ylabel("temperature (°C)")
            ax.set_xlabel(f"time ({time_units})")

            if legend:
                ax.legend()

            return ax
        elif method == "altair":
            import altair as alt

            alt.data_transformers.enable("vegafusion")

            temps = temps.filter(pl.col("kind") == "sample")

            c = alt.Chart(temps).encode(
                x="time",
            )

            line = c.mark_line().encode(
                x="time",
                y="temperature",
                color="zone:N",
                tooltip=["time", "zone", "temperature"],
            )

            # # Create a selection that chooses the nearest point & selects based on x-value
            # nearest = alt.selection_point(nearest=True, on="pointerover",
            #                             fields=["x"], empty=False)

            # when_near = alt.when(nearest)

            # # Draw points on the line, and highlight based on selection
            # points = line.mark_point().encode(
            #     opacity=when_near.then(alt.value(1)).otherwise(alt.value(0))
            # )

            # source = temps.to_pandas()
            # # Draw a rule at the location of the selection
            # rules = alt.Chart(source).transform_pivot(
            #     "category",
            #     value="y",
            #     groupby=["x"]
            # ).mark_rule(color="gray").encode(
            #     x="x:Q",
            #     opacity=when_near.then(alt.value(0.3)).otherwise(alt.value(0)),
            #     tooltip=[alt.Tooltip(c, type="quantitative") for c in columns],
            # ).add_params(nearest)

            return line

    def _annotate_stages(
        self,
        ax: "Axes",
        stage_lines: bool,
        annotate_stage_lines: bool | float,
        tot_time,
        stages: slice | int | Sequence[int] | bool | None = slice(None),
        x_units: Literal["h", "m", "s"] = "h",
    ):
        if stage_lines:
            if isinstance(annotate_stage_lines, float):
                annotate_frac = annotate_stage_lines
                annotate_stage_lines = True
            else:
                annotate_frac = 0.05

            xlim = ax.get_xlim()

            stagetimes = self.stages.with_columns(
                start_time=self._time_after_activestart_pl("start_time", x_units),
                end_time=self._time_after_activestart_pl("end_time", x_units),
            )
            selected = _stage_selection(pl.col("stage").cast(pl.Int64, strict=False), stages)
            if selected is not None:
                stagetimes = stagetimes.filter(selected)

            for s in stagetimes.iter_rows(named=True):
                start = s["start_time"]
                if (start is None) or not (xlim[0] <= start <= xlim[1]):
                    continue
                # A stage that has not finished, in a run still in progress, has no end
                # time.  Take it as running to the right edge of the plot.
                end = s["end_time"] if s["end_time"] is not None else xlim[1]
                vline = ax.axvline(
                    start,
                    linestyle="dotted",
                    color="black",
                    linewidth=0.5,
                )
                durfrac = (end - start) / tot_time if tot_time else 0.0
                if annotate_stage_lines and (durfrac > annotate_frac):
                    ax.annotate(
                        f"stage {s['stage']}",
                        xy=(1, 0.9),
                        xycoords=vline,
                        xytext=(5, 0),
                        textcoords="offset points",
                        rotation=90,
                        verticalalignment="top",
                        horizontalalignment="left",
                    )

    def _open_ranges(self) -> pl.DataFrame:
        x = self.events.filter(pl.col("type") == "Cover")

        a = (
            x.filter(pl.col("message") == "Lowered")
            .join_asof(x.filter(pl.col("message") == "Raising"), on="time", coalesce=False)
            .select(
                pl.col("time_right").alias("open_time"),
                pl.col("time").alias("close_time"),
            )
        )

        b = (
            x.filter(pl.col("message") == "Raising")
            .join_asof(x.filter(pl.col("message") == "Lowered"), on="time", strategy="forward", coalesce=False)
            .select(
                pl.col("time").alias("open_time"),
                pl.col("time_right").alias("close_time"),
            )
        )

        q = pl.concat([a, b], how="diagonal").unique().with_columns(type=pl.lit("Cover"))

        x = self.events.filter(pl.col("type") == "Drawer")

        # The drawer opens at "Opening" and is shut at "Closed", as the cover opens at
        # "Raising" and is shut at "Lowered".
        a = (
            x.filter(pl.col("message") == "Closed")
            .join_asof(x.filter(pl.col("message") == "Opening"), on="time", coalesce=False)
            .select(
                pl.col("time_right").alias("open_time"),
                pl.col("time").alias("close_time"),
            )
        )

        b = (
            x.filter(pl.col("message") == "Opening")
            .join_asof(x.filter(pl.col("message") == "Closed"), on="time", strategy="forward", coalesce=False)
            .select(
                pl.col("time").alias("open_time"),
                pl.col("time_right").alias("close_time"),
            )
        )

        return q.extend(pl.concat([a, b], how="diagonal").unique().with_columns(type=pl.lit("Drawer"))).sort(
            "open_time"
        )

    def _time_after_activestart_pl(self, col: str = "time", units: Literal["h", "m", "s", "ms"] = "h") -> pl.Expr:
        if self.activestarttime is None:
            raise DataNotAvailableError(
                "time since the start of the run",
                "the run has no active start time",
            )
        match units:
            case "h":
                return (pl.col(col) - pl.lit(self.activestarttime)).dt.total_microseconds() / 3600000000.0
            case "m":
                return (pl.col(col) - pl.lit(self.activestarttime)).dt.total_microseconds() / 60000000.0
            case "s":
                return (pl.col(col) - pl.lit(self.activestarttime)).dt.total_microseconds() / 1000000.0
            case "ms":
                return (pl.col(col) - pl.lit(self.activestarttime)).dt.total_microseconds() / 1000.0
            case _:
                raise ValueError(f"Invalid units: {units}")

    def _annotate_events(self, ax, x_units: Literal["h", "m", "s"] = "h"):
        open_ranges = self._open_ranges().with_columns(
            open_time=self._time_after_activestart_pl("open_time", x_units),
            close_time=self._time_after_activestart_pl("close_time", x_units),
        )

        xlim = ax.get_xlim()

        for kind, color in (("Cover", "yellow"), ("Drawer", "red")):
            for ev in open_ranges.filter(pl.col("type") == kind).iter_rows(named=True):
                # A range that was already open at the start of the log, or is still
                # open at its end, has no time on that side: take it to the plot edge.
                start = ev["open_time"] if ev["open_time"] is not None else xlim[0]
                end = ev["close_time"] if ev["close_time"] is not None else xlim[1]
                if end <= start:
                    continue
                ax.axvspan(start, end, alpha=0.5, color=color)

        ax.set_xlim(xlim)

    def plot_over_time_altair(
        self,
        samples: str | Sequence[str] | None = None,
        filters: str | FilterSet | Collection[str | FilterSet] | None = None,
        stages: slice | int | Sequence[int] | None = None,
        process=(),
        start_time: Literal["experiment", "stage"] = "experiment",
        duration_units: Literal["hours", "minutes", "seconds"] = "hours",
        show_legend: bool = True,
    ):
        """Plot fluorescence over time as an interactive Altair chart.

        *LLM-written.*

        Parameters
        ----------
        samples : str or sequence of str, optional
            A list of sample names or wells, or a regular expression matching
            sample names. By default, all are plotted.
        filters : str or sequence of str, optional
            A list of filter sets, such as ``["x1-m4"]``, or a regular
            expression matching them. By default, all are plotted.
        stages : int, sequence of int, or slice, optional
            The stages to plot, numbered from 1, as in :meth:`plot_over_time`.
            By default, all are plotted.
        process : Processor or sequence of Processor, optional
            One or more processors from :mod:`qslib.processors` to apply to the
            fluorescence, in order, such as ``NormToMeanPerWell(stage=2)``. A
            processor may refer to stages that are not plotted.
        start_time : {"experiment", "stage"}, optional
            Measure time from the start of the experiment (default), or from
            the start of the first stage plotted.
        duration_units : {"hours", "minutes", "seconds"}, optional
            Units for the time axis. The default is hours.
        show_legend : bool, optional
            Whether to show the legend of samples. The default is True.

        Returns
        -------
        altair.Chart
            A chart with lines colored by sample, and details of each reading
            shown when the pointer is over it.

        Examples
        --------
        >>> exp.plot_over_time_altair(["sample 1", "sample 2"], filters=["x1-m4"])
        """
        import altair as alt

        alt.data_transformers.enable("vegafusion")

        d = self.filter_data_polars.lazy()

        ylabel = "fluorescence"

        d, ylabel = polars_process(d, process, ylabel)

        asked_for: list[str] | None = None
        match samples:
            case None:
                pass
            case str():
                d = d.filter(pl.col("sample").str.count_matches(samples) > 0)
            case x if isinstance(x, Sequence):
                asked_for = list(x)
                d = d.filter(pl.col("sample").is_in(x) | pl.col("well").is_in(x))
            case _:
                raise ValueError(f"Invalid samples: {samples}")

        match filters:
            case None:
                pass
            case str():
                d = d.filter(pl.col("filter_set").str.count_matches(filters) > 0)
            case x if isinstance(x, FilterSet):
                d = d.filter(pl.col("filter_set").is_in(x))
            case x if isinstance(x, Sequence):
                d = d.filter(pl.col("filter_set").is_in(x))
            case _:
                raise ValueError(f"Invalid filters: {filters}")

        selected = _stage_selection(pl.col("stage"), stages)
        if selected is not None:
            d = d.filter(selected)

        match start_time:
            case "experiment":
                d = d.with_columns((pl.col("timestamp") - pl.lit(self.activestarttime)).alias("time_since_mark"))
                start_time_descr = "experiment start"
            case "stage":
                first_stage = None
                if selected is not None:
                    numbered = self.stages.select(pl.col("stage").cast(pl.Int64, strict=False))
                    first_stage = numbered.filter(selected)["stage"].min()
                if first_stage is None:
                    first_stage = d.select(pl.col("stage").min()).collect().item()
                if first_stage is None:
                    raise ValueError("No stage data matches the selection")
                stage_row = self.stages.filter(pl.col("stage_index") == first_stage)
                if stage_row.is_empty():
                    raise ValueError(f"Stage {first_stage} has no start time")
                first_stage_start = stage_row["start_time"][0]
                d = d.with_columns((pl.col("timestamp") - pl.lit(first_stage_start)).alias("time_since_mark"))
                start_time_descr = f"stage {first_stage} start"
            case _:
                raise ValueError(f"Invalid start_time: {start_time}")

        d = d.with_columns(time_since_mark_float=pl.col("time_since_mark").cast(pl.Float64))

        match duration_units:
            case "hours":
                d = d.with_columns(time_since_mark_float=pl.col("time_since_mark_float") / 3600000)
            case "minutes":
                d = d.with_columns(time_since_mark_float=pl.col("time_since_mark_float") / 60000)
            case "seconds":
                d = d.with_columns(time_since_mark_float=pl.col("time_since_mark_float") / 1000)
            case _:
                raise ValueError(f"Invalid duration_units: {duration_units}")

        d = d.collect()

        color = alt.Color("sample:N", legend=alt.Legend(title="Sample") if show_legend else None)
        if asked_for is not None:
            # Vega-Lite sorts the sample names itself, so give it the order asked for.  Lines
            # are colored by sample, so a well asked for by name stands for its sample, and a
            # name matching nothing is left out.
            domain: dict[Any, None] = {}
            for name in asked_for:
                for sample in d.filter((pl.col("sample") == name) | (pl.col("well") == name))["sample"].unique():
                    domain.setdefault(sample)
            color = color.scale(domain=list(domain))

        return (
            alt.Chart(d)
            .mark_line(point=True)
            .encode(
                alt.X(
                    "time_since_mark_float:Q", axis=alt.Axis(title=f"Time since {start_time_descr} ({duration_units})")
                ),
                alt.Y("processed_fluorescence:Q", axis=alt.Axis(title="Fluorescence")).scale(zero=False),
                color=color,
                tooltip=[
                    "time_since_mark_float",
                    "fluorescence",
                    "processed_fluorescence",
                    "sample",
                    "filter_set",
                    "sample_temperature",
                    "set_temperature",
                    "stage",
                    "step",
                    "cycle",
                ],
            )
        )


def _normalize_filters(
    filters: str | FilterSet | Collection[str | FilterSet],
) -> list[FilterSet]:
    if isinstance(filters, str) or isinstance(filters, FilterSet):
        filters = [filters]
    return [FilterSet.fromstring(filter) for filter in filters]


def _stage_selection(stage: pl.Expr, stages: slice | int | Sequence[int] | bool | None) -> pl.Expr | None:
    """Return a filter for stage numbers (starting at 1), or None to keep all stages.

    *LLM-written.*
    """
    match stages:
        case None | False | True:
            return None
        case slice():
            if stages == slice(None):
                return None
            step = 1 if stages.step is None else stages.step
            if step == 0:
                raise ValueError("slice step cannot be zero")
            if step > 0:
                start = 1 if stages.start is None else stages.start
                expr = stage >= start
                if stages.stop is not None:
                    expr = expr & (stage < stages.stop)
                if step != 1:
                    expr = expr & ((stage - start) % step == 0)
                return expr
            # Counting down from the last stage would need the number of stages.
            if stages.start is None and step != -1:
                raise ValueError("A stage slice with a step below -1 needs a start")
            expr = stage > (0 if stages.stop is None else stages.stop)
            if stages.start is not None:
                expr = expr & (stage <= stages.start) & ((stages.start - stage) % -step == 0)
            return expr
        case int():
            return stage == stages
        case _:
            return stage.is_in(list(stages))


def _gen_label(
    sample: str,
    well: str,
    filter: FilterSet,
    samples: Sequence[str],
    wells: Sequence[str],
    filters: Sequence[FilterSet],
) -> str:
    label = ""
    if len(samples) > 1:
        label = sample
    if len(wells) > 1:
        if len(label) > 0:
            label += f" ({well})"
        else:
            label = str(well)
    if len(filters) > 1:
        if len(label) > 0:
            label += f", {filter}"
        else:
            label = str(filter)

    return label


def _gen_axtitle(
    expname: str,
    stages: Sequence[int] | slice | int,
    samples: Sequence[str],
    wells: Sequence[str],
    filters: Sequence[FilterSet],
) -> str:
    elems: list[str] = []
    if len(samples) == 1:
        elems += samples
    if len(filters) == 1:
        elems += [str(f) for f in filters]

    val = expname
    if stages != slice(None):
        val += f", stage {_pp_seqsliceint(stages)}"

    if len(elems) > 0:
        val += ": " + ", ".join(elems)

    return val


def _get_manifest_info(f: zipfile.ZipFile | os.PathLike[str] | str, checkinfo=True):
    try:
        if isinstance(f, zipfile.ZipFile):
            m = f.open("apldbio/sds/Manifest.mf")
        else:
            m = (Path(f) / "apldbio/sds/Manifest.mf").open("rb")
    except (KeyError, FileNotFoundError):
        try:
            if isinstance(f, zipfile.ZipFile):
                m = f.open("Manifest.mf")
            else:
                m = (Path(f) / "Manifest.mf").open("rb")
        except (KeyError, FileNotFoundError):
            raise ValueError("No EDS manifest file found. Is this a valid EDS?")

    # Manifest files for EDS archives should just be splittable by : into key/value pairs
    manifest_properties = dict(line.decode("utf-8").rstrip().split(": ", 1) for line in m.readlines() if len(line) > 2)
    m.close()

    if not checkinfo:
        return manifest_properties

    if (v := manifest_properties.get("Specification-Title")) != "Experiment Document Specification":
        raise ValueError(f"Manifest file does not appear to be for an EDS (Specification-Title is {v})")

    sv = manifest_properties["Specification-Version"]
    if sv[0] not in ("1", "2"):
        raise ValueError(f"QSLib does not support EDS files of specification version {sv}")
    elif sv[0] == "2":
        warn(f"QSLib support for EDS specification version 2 is preliminary.  This file is version {sv}")
    elif sv not in ("1.3.0", "1.3.1", "1.3.2"):
        warn(f"{sv} is an EDS specification version QSLib hasn't been specifically tested with.")

    return manifest_properties
