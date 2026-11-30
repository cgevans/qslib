# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
#
# SPDX-License-Identifier: EUPL-1.2

"""Calibrate ramp times from instrument run logs.

*LLM-written.*

qslib does not include a calibration. To use one, pass an
:class:`EmpiricalCalibration` as the ``calibration`` of a
:class:`~qslib.timing.TimingProfile` and request
``ramp_model="calibrated"``.
"""

from __future__ import annotations

import math
import re
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import IO, TYPE_CHECKING, Iterable, Iterator, Sequence

import numpy as np
import pandas as pd

from .timing import (
    CalibrationExtrapolationError,
    CalibrationUnavailableError,
    TimingError,
    _normalise_run_mode,
    _vendor_ramp_duration,
)

if TYPE_CHECKING:  # pragma: no cover
    from .timing import TimingProfile


@dataclass(frozen=True)
class CalibrationPoint:
    """An empirical correction at one uniform-temperature transition."""

    start_temperature: float
    target_temperature: float
    median_correction: float
    mad: float = 0.0
    observations: int = 1
    independent_runs: int = 1

    @property
    def direction(self) -> int:
        return 1 if self.target_temperature > self.start_temperature else -1


def _cross(origin: tuple[float, float], a: tuple[float, float], b: tuple[float, float]) -> float:
    return (a[0] - origin[0]) * (b[1] - origin[1]) - (a[1] - origin[1]) * (b[0] - origin[0])


def _convex_hull(points: Sequence[tuple[float, float]]) -> list[tuple[float, float]]:
    unique = sorted(set(points))
    if len(unique) <= 1:
        return unique
    lower: list[tuple[float, float]] = []
    for point in unique:
        while len(lower) >= 2 and _cross(lower[-2], lower[-1], point) <= 0:
            lower.pop()
        lower.append(point)
    upper: list[tuple[float, float]] = []
    for point in reversed(unique):
        while len(upper) >= 2 and _cross(upper[-2], upper[-1], point) <= 0:
            upper.pop()
        upper.append(point)
    return lower[:-1] + upper[:-1]


def _inside_convex_hull(point: tuple[float, float], points: Sequence[tuple[float, float]]) -> bool:
    hull = _convex_hull(points)
    if len(hull) < 3:
        return False
    signs = [_cross(hull[index], hull[(index + 1) % len(hull)], point) for index in range(len(hull))]
    tolerance = 1e-10
    return all(value >= -tolerance for value in signs) or all(value <= tolerance for value in signs)


_OBSERVATION_COLUMNS = (
    "start_temperature",
    "target_temperature",
    "duration",
    "vendor_duration",
    "run_id",
)


def _check_observation_columns(observations: pd.DataFrame) -> None:
    missing = set(_OBSERVATION_COLUMNS).difference(observations.columns)
    if missing:
        raise TimingError(f"Calibration observations are missing columns: {', '.join(sorted(missing))}.")


@dataclass(frozen=True)
class EmpiricalCalibration:
    """Ramp corrections valid for one exact instrument/run configuration."""

    block_id: int
    block_serial: str
    volume: float
    run_mode: str
    zone_count: int
    points: Sequence[CalibrationPoint]
    uniform_zones: bool = True
    ramp_rate: float = 100.0
    provenance: str = "empirical"

    def __post_init__(self) -> None:
        object.__setattr__(self, "block_serial", str(self.block_serial))
        object.__setattr__(self, "run_mode", _normalise_run_mode(self.run_mode))
        object.__setattr__(self, "points", tuple(self.points))
        if not self.points:
            raise TimingError("An empirical calibration must contain at least one transition.")

    @classmethod
    def from_observations(
        cls,
        observations: pd.DataFrame,
        *,
        block_id: int,
        block_serial: str,
        volume: float,
        run_mode: str,
        zone_count: int,
        provenance: str = "empirical",
    ) -> "EmpiricalCalibration":
        """Aggregate transition observations by median, MAD, and run count.

        Required columns are ``start_temperature``, ``target_temperature``,
        ``duration``, ``vendor_duration``, and ``run_id``.
        """

        _check_observation_columns(observations)
        data = observations.loc[:, list(_OBSERVATION_COLUMNS)].copy()
        data["correction"] = data["duration"] - data["vendor_duration"]
        points: list[CalibrationPoint] = []
        for (start, target), group in data.groupby(["start_temperature", "target_temperature"], sort=True):
            correction = group["correction"].astype(float)
            median = float(correction.median())
            points.append(
                CalibrationPoint(
                    float(start),
                    float(target),
                    median,
                    float((correction - median).abs().median()),
                    int(len(group)),
                    int(group["run_id"].nunique()),
                )
            )
        return cls(
            block_id,
            str(block_serial),
            float(volume),
            run_mode,
            zone_count,
            points,
            provenance=provenance,
        )

    @classmethod
    def from_logs(
        cls,
        sources: Iterable[str | Path | IO[str] | Iterable[str]],
        *,
        profile: "TimingProfile",
        run_ids: Iterable[str] | None = None,
        provenance: str = "empirical logs",
    ) -> "EmpiricalCalibration":
        """Stream EDS/plain logs and aggregate their thermal transitions."""

        if profile.block_serial is None:
            raise TimingError("A block serial is required to build an empirical calibration.")
        source_list = list(sources)
        identifiers = list(run_ids) if run_ids is not None else [str(source) for source in source_list]
        if len(identifiers) != len(source_list):
            raise TimingError("run_ids must contain one identifier per log source.")
        records = (
            record
            for source, run_id in zip(source_list, identifiers, strict=True)
            for record in iter_transition_observations(source, profile=profile, run_id=run_id)
        )
        observations = pd.DataFrame.from_records(records)
        if observations.empty:
            raise TimingError("No complete thermal transitions were found in the supplied logs.")
        observations = observations.loc[
            observations["uniform_zones"] & np.isclose(observations["ramp_rate"], 100.0, atol=0.1)
        ]
        if observations.empty:
            raise TimingError("The supplied logs contain no uniform-zone, 100% ramp-rate transitions.")
        return cls.from_observations(
            observations,
            block_id=profile.block_id,
            block_serial=profile.block_serial,
            volume=profile.volume,
            run_mode=profile.run_mode,
            zone_count=profile.zone_count,
            provenance=provenance,
        )

    def validate_profile(self, profile: "TimingProfile") -> None:
        checks = (
            self.block_id == profile.block_id,
            self.block_serial == profile.block_serial,
            self.volume == profile.volume,
            self.run_mode == profile.run_mode,
            self.zone_count == profile.zone_count,
            self.uniform_zones,
            self.ramp_rate == 100.0,
        )
        if not all(checks):
            raise CalibrationUnavailableError("The empirical calibration identity does not match the timing profile.")

    def correction(self, start_temperature: float, target_temperature: float) -> tuple[float, str]:
        """Return an exact or interpolated duration correction in seconds."""

        if math.isclose(start_temperature, target_temperature, abs_tol=1e-12):
            return 0.0, "calibrated:no-ramp"
        direction = 1 if target_temperature > start_temperature else -1
        candidates = [point for point in self.points if point.direction == direction]
        for point in candidates:
            if math.isclose(point.start_temperature, start_temperature, abs_tol=1e-9) and math.isclose(
                point.target_temperature, target_temperature, abs_tol=1e-9
            ):
                return point.median_correction, "calibrated:exact"

        query = (float(start_temperature), float(target_temperature))
        nearest = sorted(
            candidates,
            key=lambda point: (point.start_temperature - query[0]) ** 2 + (point.target_temperature - query[1]) ** 2,
        )[:4]
        nodes = [(point.start_temperature, point.target_temperature) for point in nearest]
        if len(nearest) < 4 or not _inside_convex_hull(query, nodes):
            raise CalibrationExtrapolationError(
                f"Transition {start_temperature:g}→{target_temperature:g} °C is outside the calibrated domain."
            )
        inverse_square = np.array(
            [
                1.0 / ((point.start_temperature - query[0]) ** 2 + (point.target_temperature - query[1]) ** 2)
                for point in nearest
            ],
            dtype=float,
        )
        corrections = np.array([point.median_correction for point in nearest], dtype=float)
        return float(np.dot(inverse_square, corrections) / inverse_square.sum()), "calibrated:interpolated"


@dataclass(frozen=True)
class CalibrationValidation:
    """Leave-one-run-out comparison of calibrated and vendor timing."""

    vendor_median_absolute_error: float
    calibrated_median_absolute_error: float
    improvement: float
    predictions: int
    retained_transitions: int
    qualifies_for_bundling: bool


_SETTING_RAMP_RE = re.compile(
    r'^Info (?P<time>\d+(?:\.\d+)?) TBC:SETTing ramping "Zone(?P<zone>\d+)" '
    r"from (?P<start>-?\d+(?:\.\d+)?) to (?P<target>-?\d+(?:\.\d+)?) "
    r"\(rate=(?P<rate>\d+(?:\.\d+)?)"
)
_RUN_RAMP_RE = re.compile(
    r"^Run (?P<time>\d+(?:\.\d+)?) Ramping -zones=(?P<zones>\S+) "
    r"-targets=(?P<targets>\S+) -rates=(?P<rates>\S+)"
)
_HOLD_START_RE = re.compile(r"^Info (?P<time>\d+(?:\.\d+)?) TBC:HOLD starting ")


def _iter_log_lines(source: str | Path | IO[str] | Iterable[str]) -> Iterator[str]:
    if hasattr(source, "read"):
        yield from source  # type: ignore[misc]
        return
    if not isinstance(source, (str, Path)):
        yield from source
        return
    path = Path(source)
    if path.suffix.lower() == ".eds":
        with zipfile.ZipFile(path) as archive:
            members = [name for name in archive.namelist() if name.lower().endswith("/messages.log")]
            if len(members) != 1:
                raise TimingError(f"Expected one messages.log in {path}, found {len(members)}.")
            with archive.open(members[0]) as log_file:
                for raw_line in log_file:
                    yield raw_line.decode("utf-8", errors="replace")
    else:
        with path.open(encoding="utf-8", errors="replace") as log_file:
            yield from log_file


def iter_transition_observations(
    source: str | Path | IO[str] | Iterable[str],
    *,
    profile: TimingProfile,
    run_id: str,
) -> Iterator[dict[str, float | int | bool | str]]:
    """Yield complete zone-ramp observations while streaming a message log."""

    settings: dict[int, tuple[float, float, float, float]] = {}
    pending: tuple[float, list[float], list[float], list[float]] | None = None
    previous_targets: list[float] | None = None
    for line in _iter_log_lines(source):
        setting_match = _SETTING_RAMP_RE.match(line)
        if setting_match:
            zone = int(setting_match.group("zone"))
            settings[zone] = (
                float(setting_match.group("time")),
                float(setting_match.group("start")),
                float(setting_match.group("target")),
                float(setting_match.group("rate")),
            )
            continue

        run_match = _RUN_RAMP_RE.match(line)
        if run_match and "Cover" not in run_match.group("zones"):
            zones = [int(value.removeprefix("Zone")) for value in run_match.group("zones").split(",")]
            targets = [float(value) for value in run_match.group("targets").split(",")]
            rates = [float(value) for value in run_match.group("rates").split(",")]
            matching_settings = [settings.get(zone) for zone in zones]
            if all(value is not None for value in matching_settings):
                complete_settings = [value for value in matching_settings if value is not None]
                start_time = min(value[0] for value in complete_settings)
                starts = [value[1] for value in complete_settings]
            elif previous_targets is not None and len(previous_targets) == len(targets):
                start_time = float(run_match.group("time"))
                starts = previous_targets
            else:
                settings.clear()
                continue
            pending = (start_time, starts, targets, rates)
            previous_targets = targets
            settings.clear()
            continue

        hold_match = _HOLD_START_RE.match(line)
        if hold_match and pending is not None:
            start_time, starts, targets, rates = pending
            end_time = float(hold_match.group("time"))
            start_temperature = float(np.mean(starts))
            target_temperature = float(np.mean(targets))
            direction_rate = profile.up_rate if target_temperature > start_temperature else profile.down_rate
            ramp_rate = float(np.mean(rates)) / direction_rate * 100.0
            previous_array = np.asarray(starts, dtype=float)
            target_array = np.asarray(targets, dtype=float)
            yield {
                "start_temperature": start_temperature,
                "target_temperature": target_temperature,
                "duration": end_time - start_time,
                "vendor_duration": _vendor_ramp_duration(previous_array, target_array, profile, ramp_rate),
                "run_id": run_id,
                "ramp_rate": ramp_rate,
                "uniform_zones": bool(
                    np.allclose(previous_array, previous_array[0], rtol=0.0, atol=1e-3)
                    and np.allclose(target_array, target_array[0], rtol=0.0, atol=1e-3)
                ),
                "observed_start": start_time,
                "observed_end": end_time,
            }
            pending = None


def validate_calibration_leave_one_run_out(
    observations: pd.DataFrame,
    *,
    profile: TimingProfile,
    minimum_independent_runs: int = 3,
    required_improvement: float = 0.25,
) -> CalibrationValidation:
    """Apply the bundling gate using leave-one-run-out predictions."""

    _check_observation_columns(observations)
    if profile.block_serial is None:
        raise TimingError("A block serial is required to validate empirical calibration.")

    run_counts = observations.groupby(["start_temperature", "target_temperature"])["run_id"].nunique()
    retained_nodes = set(run_counts[run_counts >= minimum_independent_runs].index)
    retained = observations.loc[
        [
            (row.start_temperature, row.target_temperature) in retained_nodes
            for row in observations.itertuples(index=False)
        ]
    ]
    vendor_errors: list[float] = []
    calibrated_errors: list[float] = []
    for held_out_run in retained["run_id"].unique():
        training = retained.loc[retained["run_id"] != held_out_run]
        testing = retained.loc[retained["run_id"] == held_out_run]
        if training.empty:
            continue
        calibration = EmpiricalCalibration.from_observations(
            training,
            block_id=profile.block_id,
            block_serial=profile.block_serial,
            volume=profile.volume,
            run_mode=profile.run_mode,
            zone_count=profile.zone_count,
            provenance="leave-one-run-out",
        )
        for row in testing.itertuples(index=False):
            try:
                correction, _ = calibration.correction(row.start_temperature, row.target_temperature)
            except CalibrationExtrapolationError:
                continue
            vendor_errors.append(abs(float(row.duration) - float(row.vendor_duration)))
            calibrated_errors.append(abs(float(row.duration) - (float(row.vendor_duration) + correction)))

    if not vendor_errors:
        return CalibrationValidation(math.nan, math.nan, math.nan, 0, len(retained_nodes), False)
    vendor_error = float(np.median(vendor_errors))
    calibrated_error = float(np.median(calibrated_errors))
    improvement = 1.0 - calibrated_error / vendor_error if vendor_error > 0 else -math.inf
    return CalibrationValidation(
        vendor_error,
        calibrated_error,
        improvement,
        len(vendor_errors),
        len(retained_nodes),
        bool(retained_nodes) and improvement >= required_improvement,
    )
