# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
#
# SPDX-License-Identifier: EUPL-1.2

"""InstrumentServer-compatible protocol runtime estimation.

*Partly LLM-written.*

The legacy :attr:`qslib.protocol.Protocol.dataframe` intentionally remains a
simple nominal representation.  This module models the verified vendor ramp
formula, optical collection time, and optional instrument-specific empirical
ramp corrections.  No empirical calibration is bundled.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable, Literal, Mapping, Sequence

import numpy as np
import pandas as pd

from .data import FilterSet

if TYPE_CHECKING:  # pragma: no cover
    from ._timing_calibration import EmpiricalCalibration
    from .protocol import Protocol, Step


class TimingError(ValueError):
    """Base class for timing-profile and timeline errors."""


class ProfileMismatchError(TimingError):
    """The timing profile does not describe the protocol run settings."""


class MissingExposureError(TimingError):
    """Optical timing information is absent for a collected filter."""


class UnsupportedTimingCommandError(TimingError):
    """A custom command can affect timing but cannot be modelled safely."""


class CalibrationUnavailableError(TimingError):
    """Calibrated timing was requested without an exactly matching profile."""


class CalibrationExtrapolationError(TimingError):
    """A transition lies outside the calibrated interpolation domain."""


def _normalise_run_mode(run_mode: str) -> str:
    value = str(run_mode).strip().lower()
    if value not in {"direct", "fast", "standard"}:
        raise TimingError(f"Unsupported run mode {run_mode!r}.")
    return value


def _filter_key(filter_set: FilterSet | str) -> str:
    return FilterSet.fromstring(filter_set).hacform.lower()


def _filter_label(filter_set: FilterSet | str) -> str:
    return FilterSet.fromstring(filter_set).lowerform


def _checked_exposure_sequence(
    filter_set: FilterSet | str,
    sequence: Iterable[int | float],
    error: type[TimingError] = TimingError,
) -> tuple[float, ...]:
    values = tuple(float(value) for value in sequence)
    if not values or any(not math.isfinite(value) or value < 0 for value in values):
        raise error(f"Invalid exposure sequence for {_filter_label(filter_set)}.")
    return values


@dataclass(frozen=True)
class OpticsTiming:
    """Optical indexing, file-access, and exposure timings.

    Exposure sequences are expressed in milliseconds and keyed by any filter
    representation accepted by :meth:`qslib.data.FilterSet.fromstring`.
    """

    indexing_time: float | None = 0.6
    file_access_time: float | None = 0.85
    exposures: Mapping[FilterSet | str, Sequence[int | float]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.indexing_time is not None and (not math.isfinite(self.indexing_time) or self.indexing_time < 0):
            raise TimingError("Optics indexing time must be finite and non-negative.")
        if self.file_access_time is not None and (
            not math.isfinite(self.file_access_time) or self.file_access_time < 0
        ):
            raise TimingError("Optics file-access time must be finite and non-negative.")

        normalised: dict[str, tuple[float, ...]] = {}
        for filter_set, exposure_sequence in self.exposures.items():
            normalised[_filter_key(filter_set)] = _checked_exposure_sequence(filter_set, exposure_sequence)
        object.__setattr__(self, "exposures", normalised)

    def exposure_sequence(self, filter_set: FilterSet | str) -> tuple[float, ...]:
        """Return the configured exposure sequence in milliseconds."""

        key = _filter_key(filter_set)
        try:
            return tuple(self.exposures[key])
        except KeyError as error:
            raise MissingExposureError(f"No exposure timing is available for {_filter_label(filter_set)}.") from error

    def collection_duration(
        self,
        filters: Iterable[FilterSet | str],
        *,
        exposures: Mapping[str, Sequence[int | float]] | None = None,
    ) -> float:
        """Calculate a HoldAndCollect duration in seconds."""

        if self.indexing_time is None:
            raise MissingExposureError("Optics indexing time is unavailable.")
        if self.file_access_time is None:
            raise MissingExposureError("Optics file-access time is unavailable.")
        exposure_map = self.exposures if exposures is None else exposures
        total = 0.0
        for filter_set in filters:
            key = _filter_key(filter_set)
            if key not in exposure_map or not exposure_map[key]:
                raise MissingExposureError(f"No exposure timing is available for {_filter_label(filter_set)}.")
            total += self.indexing_time
            total += sum(float(value) / 1000.0 + self.file_access_time for value in exposure_map[key])
        return total


_BLOCK_18_ZONE_COUNT = 6

_BLOCK_18_RATES: Mapping[str, tuple[tuple[float, ...], tuple[float, ...]]] = {
    "direct": ((100.0,), (100.0,)),
    "fast": ((3.6811, -0.0204, 0.00003, 0.0), (2.8894, -0.0199, 0.00009, 0.0)),
    "standard": ((1.6,), (1.6,)),
}

_BLOCK_18_EXPOSURES_BY_EMISSION: Mapping[int, tuple[float, ...]] = {
    1: (30.0, 100.0, 500.0),
    2: (30.0, 300.0),
    3: (40.0, 350.0),
    4: (40.0, 550.0),
    5: (40.0, 660.0),
    6: (15.0, 660.0),
}


def _polynomial(coefficients: Sequence[float], value: float) -> float:
    return sum(coefficient * value**power for power, coefficient in enumerate(coefficients))


@dataclass(frozen=True)
class TimingProfile:
    """Timing inputs for one exact block, volume, and run mode."""

    block_id: int
    volume: float
    run_mode: str
    zone_count: int
    up_rate: float
    down_rate: float
    optics: OpticsTiming
    block_serial: str | None = None
    provenance: str | Mapping[str, str] = "vendor"
    calibration: EmpiricalCalibration | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "run_mode", _normalise_run_mode(self.run_mode))
        object.__setattr__(self, "block_serial", None if self.block_serial is None else str(self.block_serial))
        if not math.isfinite(self.volume) or self.volume <= 0:
            raise TimingError("Timing-profile volume must be positive and finite.")
        if self.zone_count <= 0:
            raise TimingError("Timing-profile zone count must be positive.")
        if any(not math.isfinite(rate) or rate <= 0 for rate in (self.up_rate, self.down_rate)):
            raise TimingError("Directional ramp rates must be positive and finite.")
        if self.calibration is not None:
            self.calibration.validate_profile(self)

    @classmethod
    def for_block(cls, block_id: int, volume: float, run_mode: str) -> "TimingProfile":
        """Create a timing profile without connecting to a machine.

        *Partly LLM-written.*

        This uses the manufacturer's settings for a type of block. At present
        only the 96-well block with six temperature zones (block ID 18) is
        included. When connected to a machine, use
        :meth:`Machine.get_timing_profile <qslib.machine.Machine.get_timing_profile>`,
        which reads the machine's own settings.

        Parameters
        ----------
        block_id : int
            The block type, as reported by the machine. Must be 18.
        volume : float
            The sample volume in µL, as in the protocol's ``volume``.
        run_mode : {'standard', 'fast', 'direct'}
            The run mode, as in the protocol's ``runmode``.

        Returns
        -------
        TimingProfile

        Raises
        ------
        TimingError
            If there are no settings for the block, volume or run mode.

        Examples
        --------
        >>> profile = TimingProfile.for_block(18, protocol.volume, protocol.runmode)
        """

        if block_id != 18:
            raise TimingError(f"No bundled vendor timing is available for block ID {block_id}.")
        if not 1.0 <= float(volume) <= 100.0:
            raise TimingError("Block 18 supports sample volumes from 1 to 100 µL.")
        mode = _normalise_run_mode(run_mode)
        up_coefficients, down_coefficients = _BLOCK_18_RATES[mode]
        exposures: Mapping[FilterSet | str, Sequence[int | float]] = {
            FilterSet(excitation, emission): sequence
            for emission, sequence in _BLOCK_18_EXPOSURES_BY_EMISSION.items()
            for excitation in range(1, 7)
        }
        return cls(
            block_id=18,
            block_serial=None,
            volume=float(volume),
            run_mode=mode,
            zone_count=_BLOCK_18_ZONE_COUNT,
            up_rate=_polynomial(up_coefficients, float(volume)),
            down_rate=_polynomial(down_coefficients, float(volume)),
            optics=OpticsTiming(exposures=exposures),
            provenance="InstrumentServer 132/151 verified block-18 settings",
        )


@dataclass(frozen=True)
class ProtocolTimeline:
    """Estimated thermal steps, optical acquisitions, and total duration.

    *Partly LLM-written.*

    Times are in seconds from the start of the protocol.

    Attributes
    ----------
    steps : pandas.DataFrame
        One row for each time a step is run, indexed by ``stage``, ``cycle``,
        ``step`` and ``point``, numbered from 1. ``start_time`` and
        ``end_time`` are the start and end of the hold at the step's
        temperature; other columns give the ramp before it, any data
        collection, and the set temperatures (°C) of each zone.
    acquisitions : pandas.DataFrame
        One row for each exposure, indexed as ``steps`` is, and also by
        ``filter`` (such as ``"x1-m4"``) and ``exposure``. Exposure times
        are in ``exposure_ms``, in milliseconds.
    total_duration : float
        The time to the end of the last step, in seconds.
    """

    steps: pd.DataFrame
    acquisitions: pd.DataFrame
    total_duration: float


def _profile_exposures_with_prerun(protocol: "Protocol", profile: TimingProfile) -> dict[str, tuple[float, ...]]:
    from .protocol import Exposure
    from .scpi_commands import SCPICommand

    exposures: dict[str, tuple[float, ...]] = {
        _filter_key(key): tuple(float(value) for value in values) for key, values in profile.optics.exposures.items()
    }
    for command_like in protocol.prerun:
        command: object = command_like
        if isinstance(command, SCPICommand):
            command = command.specialize()
        elif not isinstance(command, Exposure) and hasattr(command, "to_scpicommand"):
            command = command.to_scpicommand().specialize()  # type: ignore[union-attr]
        if not isinstance(command, Exposure):
            raise UnsupportedTimingCommandError(f"Unsupported pre-run timing command {type(command_like).__name__}.")
        if command.state.lower() != "holdandcollect":
            raise UnsupportedTimingCommandError(
                f"Exposure state {command.state!r} is not supported by the timeline model."
            )
        for filter_set, sequence in command.settings:
            exposures[_filter_key(filter_set)] = _checked_exposure_sequence(filter_set, sequence, MissingExposureError)
    if protocol.postrun:
        raise UnsupportedTimingCommandError("Post-run custom commands are not supported by the timeline model.")
    return exposures


def _step_filters(protocol: "Protocol", step: "Step") -> list[FilterSet]:
    selected = step.filters if step.filters else protocol.filters
    filters = [FilterSet.fromstring(filter_set) for filter_set in selected]
    if step.collects and not filters:
        raise MissingExposureError("A collecting step has no step-level or protocol-level filters.")
    return filters


def _vendor_ramp_duration(
    previous: np.ndarray,
    target: np.ndarray,
    profile: TimingProfile,
    ramp_rate_percent: float,
) -> float:
    """Estimate when the slowest zone comes within 1 °C of its target.

    *LLM-written.*

    InstrumentServer's ``TBC:SETTing`` sets the ramp time from the zone that
    would take the longest at its own rate. It slows the other zones so that
    they reach their targets together.
    """
    difference = np.asarray(target, dtype=float) - np.asarray(previous, dtype=float)
    if np.allclose(difference, 0.0, rtol=0.0, atol=1e-12):
        return 0.0
    rates = np.where(difference > 0, profile.up_rate, profile.down_rate) * ramp_rate_percent / 100.0
    if not np.all(np.isfinite(rates)) or np.any(rates <= 0):
        raise TimingError("The effective ramp rate must be positive and finite.")
    times = np.abs(difference) / rates
    slowest = int(np.argmax(times))
    distance = abs(float(difference[slowest]))
    return float(times[slowest]) * max(distance - 1.0, 0.0) / distance


def _acquisition_rows(
    *,
    index: tuple[int, int, int, int],
    filters: Sequence[FilterSet],
    optics: OpticsTiming,
    exposures: Mapping[str, Sequence[float]],
    collection_start: float,
    collection_end: float,
) -> list[dict[str, float | int | str]]:
    assert optics.indexing_time is not None
    assert optics.file_access_time is not None
    rows: list[dict[str, float | int | str]] = []
    cursor = collection_start
    for filter_set in filters:
        key = _filter_key(filter_set)
        sequence = exposures[key]
        indexing_start = cursor
        indexing_end = cursor + optics.indexing_time
        cursor = indexing_end
        for exposure_number, exposure_ms in enumerate(sequence, 1):
            exposure_start = cursor
            exposure_end = exposure_start + float(exposure_ms) / 1000.0
            file_access_start = exposure_end
            file_access_end = file_access_start + optics.file_access_time
            rows.append(
                {
                    "stage": index[0],
                    "cycle": index[1],
                    "step": index[2],
                    "point": index[3],
                    "filter": _filter_label(filter_set),
                    "exposure": exposure_number,
                    "exposure_ms": float(exposure_ms),
                    "indexing_start": indexing_start,
                    "indexing_end": indexing_end,
                    "exposure_start": exposure_start,
                    "exposure_end": exposure_end,
                    "file_access_start": file_access_start,
                    "file_access_end": file_access_end,
                    "collection_start": collection_start,
                    "collection_end": collection_end,
                }
            )
            cursor = file_access_end
    if not math.isclose(cursor, collection_end, rel_tol=1e-9, abs_tol=1e-9):  # pragma: no cover - invariant
        raise AssertionError("Acquisition schedule does not match its collection duration.")
    return rows


def estimate_protocol_timeline(
    protocol: "Protocol",
    profile: TimingProfile,
    *,
    ramp_model: Literal["vendor", "calibrated"] = "vendor",
    initial_temperature: float = 25.0,
) -> ProtocolTimeline:
    """Implementation for :meth:`qslib.protocol.Protocol.estimate_timeline`."""

    from .protocol import Step

    if profile.volume != float(protocol.volume):
        raise ProfileMismatchError(
            f"Profile volume {profile.volume:g} µL does not match protocol volume {protocol.volume:g} µL."
        )
    if profile.run_mode != _normalise_run_mode(protocol.runmode):
        raise ProfileMismatchError(
            f"Profile run mode {profile.run_mode!r} does not match protocol run mode {protocol.runmode!r}."
        )
    if ramp_model not in {"vendor", "calibrated"}:
        raise TimingError("ramp_model must be 'vendor' or 'calibrated'.")
    if ramp_model == "calibrated":
        if profile.calibration is None:
            raise CalibrationUnavailableError("No empirical calibration is available for this timing profile.")
        profile.calibration.validate_profile(profile)
    if not math.isfinite(initial_temperature):
        raise TimingError("Initial temperature must be finite.")

    exposures = _profile_exposures_with_prerun(protocol, profile)
    previous: np.ndarray = np.full(profile.zone_count, float(initial_temperature), dtype=float)
    now = 0.0
    step_rows: list[dict[str, float | int | bool | str]] = []
    acquisition_rows: list[dict[str, float | int | str]] = []

    for stage_number, stage in enumerate(protocol.stages, 1):
        for cycle in range(1, stage.repeat + 1):
            for step_number, step in enumerate(stage.steps, 1):
                if not isinstance(step, Step):
                    raise UnsupportedTimingCommandError(
                        f"Custom step at stage {stage_number}, cycle {cycle}, step {step_number} is unsupported."
                    )
                for point in range(1, step.repeat + 1):
                    index = (stage_number, cycle, step_number, point)
                    target = np.asarray(
                        step.temperatures_at_cycle_point(cycle, point).to("degC").magnitude,
                        dtype=float,
                    )
                    if target.size != profile.zone_count:
                        raise ProfileMismatchError(
                            f"Step has {target.size} zone temperatures but profile has {profile.zone_count} zones."
                        )
                    ramp_start = now
                    vendor_duration = _vendor_ramp_duration(previous, target, profile, step.ramp_rate)
                    ramp_duration = vendor_duration
                    model_source = "vendor"
                    if ramp_model == "calibrated" and not np.allclose(target, previous, rtol=0.0, atol=1e-12):
                        if step.ramp_rate != 100.0:
                            raise CalibrationUnavailableError("Calibrated timing only supports a 100% ramp rate.")
                        if not np.allclose(previous, previous[0], rtol=0.0, atol=1e-9) or not np.allclose(
                            target, target[0], rtol=0.0, atol=1e-9
                        ):
                            raise CalibrationUnavailableError(
                                "Calibrated timing only supports uniform-zone transitions."
                            )
                        assert profile.calibration is not None
                        correction, model_source = profile.calibration.correction(float(previous[0]), float(target[0]))
                        ramp_duration = vendor_duration + correction
                        if ramp_duration < 0:
                            raise TimingError("An empirical correction produced a negative ramp duration.")
                    ramp_end = ramp_start + ramp_duration

                    programmed_hold = float(step.duration_at_cycle_point(cycle, point).to("seconds").magnitude)
                    filters = _step_filters(protocol, step) if step.collects else []
                    collection_duration = (
                        profile.optics.collection_duration(filters, exposures=exposures) if step.collects else 0.0
                    )
                    if step.collects and step.repeat > 1:
                        # Inside the REPeat wrapper of a repeated step, HoldAndCollect's
                        # TBC:HOLD waits for the whole hold.  ScanAndCollect then still
                        # waits max(0, hold - 4 - collection) before collecting, as it
                        # would to end collection near the end of an overlapping hold.
                        effective_hold = programmed_hold + max(collection_duration, programmed_hold - 4.0)
                    else:
                        effective_hold = max(programmed_hold, collection_duration)
                    hold_start = ramp_end
                    hold_end = hold_start + effective_hold
                    collection_start = hold_end - collection_duration if step.collects else math.nan
                    collection_end = hold_end if step.collects else math.nan

                    row: dict[str, float | int | bool | str] = {
                        "stage": stage_number,
                        "cycle": cycle,
                        "step": step_number,
                        "point": point,
                        "ramp_start": ramp_start,
                        "ramp_end": ramp_end,
                        "ramp_duration": ramp_duration,
                        "vendor_ramp_duration": vendor_duration,
                        "hold_start": hold_start,
                        "hold_end": hold_end,
                        "start_time": hold_start,
                        "end_time": hold_end,
                        "programmed_hold_duration": programmed_hold,
                        "effective_hold_duration": effective_hold,
                        "collect_data": step.collects,
                        "collection_start": collection_start,
                        "collection_end": collection_end,
                        "collection_duration": collection_duration,
                        "ramp_rate_percent": step.ramp_rate,
                        "model_source": model_source,
                        "temperature_avg": float(target.mean()),
                    }
                    for zone, temperature in enumerate(target, 1):
                        row[f"temperature_{zone}"] = float(temperature)
                    step_rows.append(row)

                    if step.collects:
                        acquisition_rows.extend(
                            _acquisition_rows(
                                index=index,
                                filters=filters,
                                optics=profile.optics,
                                exposures=exposures,
                                collection_start=collection_start,
                                collection_end=collection_end,
                            )
                        )
                    previous = target
                    now = hold_end

    step_frame = pd.DataFrame(step_rows)
    if step_frame.empty:
        step_frame.index = pd.MultiIndex.from_arrays([[], [], [], []], names=["stage", "cycle", "step", "point"])
    else:
        step_frame.set_index(["stage", "cycle", "step", "point"], inplace=True)

    acquisition_frame = pd.DataFrame(acquisition_rows)
    acquisition_index = ["stage", "cycle", "step", "point", "filter", "exposure"]
    if acquisition_frame.empty:
        acquisition_frame.index = pd.MultiIndex.from_arrays([[] for _ in acquisition_index], names=acquisition_index)
    else:
        acquisition_frame.set_index(acquisition_index, inplace=True)
    return ProtocolTimeline(step_frame, acquisition_frame, now)


__all__ = (
    "CalibrationExtrapolationError",
    "CalibrationUnavailableError",
    "MissingExposureError",
    "OpticsTiming",
    "ProfileMismatchError",
    "ProtocolTimeline",
    "TimingError",
    "TimingProfile",
    "UnsupportedTimingCommandError",
)
