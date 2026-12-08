"""RF accidental subtraction for flattened GlueX Analysis Trees."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from math import isfinite
from typing import TYPE_CHECKING, Literal, overload

import laddu
import numpy as np

from . import DISABLED, GlueX
from ._combo import LOCAL_EXECUTION, source_columns

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import datetime

    from numpy.typing import NDArray

    from . import CalibrationEntry

__all__ = [
    "AccidentalMethod",
    "AccidentalProvenance",
    "RFConfig",
    "RFRunCalibration",
    "subtract_accidentals",
]

_PERIOD_TABLE = "/PHOTON_BEAM/RF/beam_period"
_SCALE_TABLE = "/ANALYSIS/accidental_scaling_factor"
_C_CM_PER_NS = 29.9792458
_TIMING_SCALARS = ("beam_time_measured", "rf_time_measured", "beam_z_measured")
_ENERGY = "beam_energy_measured"


class AccidentalMethod(Enum):
    """Whether to keep the best combination or all eligible combinations."""

    HYBRID = "hybrid"
    SIDEBAND = "sideband"


@dataclass(frozen=True, slots=True, kw_only=True)
class RFConfig:
    """RF bucket coverage and calibration options for accidental subtraction."""

    max_side_bucket: int = 4
    skip_buckets: tuple[int, ...] = (-1, 1)
    calibrated: bool = True
    period_ns: float | None = None
    target_center_z: float | None = None
    variation: str | None = None
    as_of: datetime | None = None

    def __post_init__(self) -> None:
        if type(self.max_side_bucket) is not int or self.max_side_bucket < 1:
            message = "max_side_bucket must be a positive integer"
            raise ValueError(message)
        skipped = tuple(self.skip_buckets)
        if any(type(bucket) is not int or bucket == 0 for bucket in skipped):
            message = "skip_buckets must contain nonzero signed integer bucket indices"
            raise ValueError(message)
        object.__setattr__(self, "skip_buckets", skipped)
        if not self.side_buckets:
            message = "at least one sideband bucket must be included"
            raise ValueError(message)
        if self.period_ns is not None and (not isfinite(self.period_ns) or self.period_ns <= 0):
            message = "period_ns must be finite and positive"
            raise ValueError(message)
        if self.target_center_z is not None and not isfinite(self.target_center_z):
            message = "target_center_z must be finite"
            raise ValueError(message)

    @property
    def side_buckets(self) -> tuple[int, ...]:
        """Signed sideband bucket indices used in the weight denominator."""
        excluded = {0, *self.skip_buckets}
        return tuple(
            bucket for bucket in range(-self.max_side_bucket, self.max_side_bucket + 1)
            if bucket not in excluded
        )


@dataclass(frozen=True, slots=True)
class RFRunCalibration:
    """Bunch period and optional CCDB assignments resolved for a run."""

    run_number: int
    period_ns: float
    period_assignment: CalibrationEntry | None
    scale_assignment: CalibrationEntry | None

    @property
    def uses_unity_scale(self) -> bool:
        """Whether sidebands for this run use an uncalibrated scale of one."""
        return self.scale_assignment is None


@dataclass(frozen=True, slots=True)
class AccidentalProvenance:
    """RF configuration, resolved run assignments and their source."""

    method: AccidentalMethod
    rf: RFConfig
    runs: tuple[RFRunCalibration, ...]
    ccdb_source: str | None

    @property
    def side_buckets(self) -> tuple[int, ...]:
        return self.rf.side_buckets


def _constant(entry: CalibrationEntry, name: str, run: int) -> float:
    fields = entry.payload
    values = fields[name] if name in fields.columns else ()
    if len(values) == 1 and type(values[0]) in (float, int):
        value = float(values[0])
        if isfinite(value):
            return value
    message = f"run {run} CCDB assignment {entry.assignment_id} needs one finite {name} value"
    raise ValueError(message)


def _scale_constants(
    entry: CalibrationEntry | None, run: int
) -> tuple[float, float, float, float, float] | None:
    if entry is None:
        return None
    high = _constant(entry, "HODOSCOPE_HI_FACTOR", run)
    middle = _constant(entry, "MICROSCOPE_FACTOR", run)
    low = _constant(entry, "HODOSCOPE_LO_FACTOR", run)
    edge_high = _constant(entry, "MICROSCOPE_ENERGY_HI", run)
    edge_low = _constant(entry, "MICROSCOPE_ENERGY_LO", run)
    if min(high, middle, low) < 0 or not 0 < edge_low < edge_high:
        message = f"invalid accidental scale factors or microscope energy boundaries for run {run}"
        raise ValueError(message)
    return high, middle, low, edge_high, edge_low


class _CalibrationLookup:
    def __init__(self, session: GlueX | None, rf: RFConfig) -> None:
        self.session = session
        self.rf = rf
        self.runs: dict[int, RFRunCalibration] = {}
        self.scales: dict[int, tuple[float, float, float, float, float] | None] = {}
        self.source: str | None = None
        self._catalog_checked = False
        self._paths: list[str] = []

    def resolve(self, runs: list[int]) -> None:
        unseen = [run for run in runs if run not in self.runs]
        if not unseen:
            return
        if not self._catalog_checked:
            if self.session is None and (self.rf.calibrated or self.rf.period_ns is None):
                self.session = GlueX(rcdb=DISABLED)
            if self.session is not None and self.session.capabilities.ccdb:
                catalog = self.session.calibrations
                if self.rf.period_ns is None and _PERIOD_TABLE in catalog:
                    self._paths.append(_PERIOD_TABLE)
                if self.rf.calibrated and _SCALE_TABLE in catalog:
                    self._paths.append(_SCALE_TABLE)
            self._catalog_checked = True

        entries: dict[str, dict[int, CalibrationEntry]] = {}
        if self.session is not None and self._paths:
            results = self.session.calibrations.select(
                unseen, variation=self.rf.variation, as_of=self.rf.as_of
            ).tables(*self._paths).collect()
            for path in self._paths:
                table = results[path]
                entries[path] = dict(table.items())
                self.source = table.provenance.source

        for run in unseen:
            period_assignment = entries.get(_PERIOD_TABLE, {}).get(run)
            scale_assignment = entries.get(_SCALE_TABLE, {}).get(run)
            period = self.rf.period_ns
            if period is None and period_assignment is not None:
                period = _constant(period_assignment, "beam_period", run)
            if period is None:
                message = f"no CCDB RF bunch period for run {run}; supply RFConfig(period_ns=...)"
                raise ValueError(message)
            if period <= 0:
                message = f"the CCDB RF bunch period for run {run} must be positive"
                raise ValueError(message)
            self.runs[run] = RFRunCalibration(run, period, period_assignment, scale_assignment)
            self.scales[run] = _scale_constants(scale_assignment, run)


def _check_schema(dataset: laddu.Dataset, rf: RFConfig, method: AccidentalMethod) -> tuple[str, ...]:
    keys = source_columns(dataset)
    columns = dataset.schema.columns
    scalars = set(dataset.scalar_names())
    required_columns = {"run_number"}
    required_scalars = set(_TIMING_SCALARS)
    if rf.target_center_z is None:
        required_scalars.add("target_center_z")
    if method is AccidentalMethod.HYBRID:
        required_columns.update(("beam_index", "combo_index", "kinfit_ndf"))
        required_scalars.add("kinfit_chi2")
    missing = sorted((required_columns - columns.keys()) | (required_scalars - scalars))
    if missing:
        message = f"accidental subtraction requires Analysis Tree fields: {', '.join(missing)}"
        raise ValueError(message)
    return keys


def _rf_factors(
    batch: laddu.io.EventBatch,
    rf: RFConfig,
    side_buckets: tuple[int, ...],
    lookup: _CalibrationLookup,
) -> tuple[NDArray[np.float64], NDArray[np.float64], NDArray[np.bool_]]:
    columns = batch.columns
    scalars = batch.scalars
    time, rf_time, beam_z = (scalars[name] for name in _TIMING_SCALARS)
    target_z = scalars["target_center_z"] if rf.target_center_z is None else rf.target_center_z
    run_numbers = columns["run_number"]
    runs = np.unique(run_numbers).tolist()
    lookup.resolve(runs)
    buckets = np.empty(len(batch), dtype=np.float64)
    factors = np.ones(len(batch), dtype=np.float64)
    eligible = np.zeros(len(batch), dtype=np.bool_)
    with np.errstate(over="ignore", invalid="ignore"):
        delay = time - (rf_time + (beam_z - target_z) / _C_CM_PER_NS)
    for run in runs:
        rows = np.flatnonzero(run_numbers == run)
        with np.errstate(over="ignore", invalid="ignore"):
            bucket = np.floor(delay[rows] / lookup.runs[run].period_ns + 0.5)
        buckets[rows] = bucket
        is_side = np.isin(bucket, side_buckets)
        eligible[rows] = (bucket == 0) | is_side
        side_rows = rows[is_side]
        if side_rows.size == 0:
            continue
        scale = lookup.scales[run]
        if scale is None:
            factors[side_rows] = -1.0 / len(side_buckets)
            continue
        energy = scalars.get(_ENERGY)
        if energy is None:
            message = f"calibrated accidental weights require the Analysis Tree field {_ENERGY}"
            raise ValueError(message)
        energy = energy[side_rows]
        if not np.all(np.isfinite(energy) & (energy > 0)):
            message = f"run {run} has invalid measured beam energy in an eligible sideband"
            raise ValueError(message)
        high, middle, low, edge_high, edge_low = scale
        scales = np.where(energy > edge_high, high, np.where(energy > edge_low, middle, low))
        factors[side_rows] = -scales / len(side_buckets)
    return buckets, factors, eligible


def _winning_rows(
    dataset: laddu.Dataset,
    rf: RFConfig,
    lookup: _CalibrationLookup,
    method: AccidentalMethod,
    keys: tuple[str, ...],
) -> tuple[NDArray[np.int64], NDArray[np.float64]]:
    side_buckets = rf.side_buckets
    offset = 0
    side_rows = []
    side_factors = []
    winners: dict[tuple[int, ...], tuple[float, int, int, float]] = {}
    with dataset.batches(execution=LOCAL_EXECUTION) as batches:
        for batch in batches:
            buckets, factors, eligible = _rf_factors(batch, rf, side_buckets, lookup)
            if method is AccidentalMethod.SIDEBAND:
                rows = np.flatnonzero(eligible)
                side_rows.append(rows.astype(np.int64, copy=False) + offset)
                side_factors.append(factors[rows])
            else:
                columns = batch.columns
                chi2 = batch.scalars["kinfit_chi2"]
                ndf = columns["kinfit_ndf"]
                with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                    quality = chi2 / ndf
                eligible &= (chi2 >= 0) & (ndf > 0) & np.isfinite(quality)
                key_columns = [columns[name] for name in (*keys, "beam_index")]
                combos = columns["combo_index"]
                for row in np.flatnonzero(eligible):
                    key = (*[int(column[row]) for column in key_columns], int(buckets[row]))
                    score = (float(quality[row]), int(combos[row]))
                    incumbent = winners.get(key)
                    if incumbent is None or score < incumbent[:2]:
                        winners[key] = (*score, offset + int(row), float(factors[row]))
            offset += len(batch)
    if side_rows:
        return np.concatenate(side_rows), np.concatenate(side_factors)
    chosen = sorted((row, factor) for _, _, row, factor in winners.values())
    rows = np.fromiter((row for row, _ in chosen), dtype=np.int64, count=len(chosen))
    factors = np.fromiter((factor for _, factor in chosen), dtype=np.float64, count=len(chosen))
    return rows, factors


def _weighted_dataset(
    dataset: laddu.Dataset,
    rows: NDArray[np.int64],
    factors: NDArray[np.float64],
    keys: tuple[str, ...],
) -> laddu.Dataset:
    def read(*, chunk_size: int | None, rank: int, nranks: int) -> Iterator[laddu.io.EventBatch]:
        if rank != 0 or nranks != 1:
            message = "accidental subtraction uses laddu's generic partitioning"
            raise ValueError(message)
        if rows.size == 0:
            return
        offset = start = 0
        with dataset.batches(chunk_size=chunk_size, execution=LOCAL_EXECUTION) as batches:
            for batch in batches:
                stop = int(rows.searchsorted(offset + len(batch)))
                if stop > start:
                    selected = rows[start:stop] - offset
                    with np.errstate(over="ignore", invalid="ignore"):
                        weights = np.asarray(batch.weights, dtype=np.float64)[selected] * factors[start:stop]
                    if not np.all(np.isfinite(weights)):
                        message = "accidental subtraction produced nonfinite weights in the selected rows"
                        raise ValueError(message)
                    yield laddu.io.EventBatch(
                        p4s={name: array[selected] for name, array in batch.p4s.items()},
                        scalars={name: array[selected] for name, array in batch.scalars.items()},
                        columns={name: array[selected] for name, array in batch.columns.items()},
                        weights=weights,
                    )
                offset += len(batch)
                start = stop
                if start == len(rows):
                    return
        if start != len(rows):
            message = "the input dataset changed since accidental subtraction was planned"
            raise ValueError(message)

    schema = dataset.schema
    return laddu.Dataset.from_batches(
        read,
        schema=laddu.io.Schema(p4s=schema.p4s, scalars=schema.scalars, columns=schema.columns, weights=True),
        length=len(rows),
        cache="streaming",
        bootstrap_groups=keys,
    )


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    rf: RFConfig | None = None,
    session: GlueX | None = None,
    return_provenance: Literal[False] = False,
) -> laddu.Dataset: ...


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    rf: RFConfig | None = None,
    session: GlueX | None = None,
    return_provenance: Literal[True],
) -> tuple[laddu.Dataset, AccidentalProvenance]: ...


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    rf: RFConfig | None = None,
    session: GlueX | None = None,
    return_provenance: bool,
) -> laddu.Dataset | tuple[laddu.Dataset, AccidentalProvenance]: ...


def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    rf: RFConfig | None = None,
    session: GlueX | None = None,
    return_provenance: bool = False,
) -> laddu.Dataset | tuple[laddu.Dataset, AccidentalProvenance]:
    """
    Return a weighted laddu dataset with the chosen RF buckets.

    Hybrid mode keeps the best valid fit per source entry, beam index and
    bucket. Sideband mode keeps every combo in those buckets. Both retain
    prompt weights and multiply existing sideband weights by minus the scale
    divided by the number of configured sideband buckets.

    By default, use CCDB through the supplied session or CCDB_CONNECTION.
    Set return_provenance=True to also get the RF configuration and resolved
    assignments, including runs that used a unity scale.
    """
    if not isinstance(method, AccidentalMethod):
        message = "method must be an AccidentalMethod"
        raise TypeError(message)
    if rf is None:
        rf = RFConfig()
    keys = _check_schema(dataset, rf, method)
    lookup = _CalibrationLookup(session, rf)
    rows, factors = _winning_rows(dataset, rf, lookup, method, keys)
    weighted = _weighted_dataset(dataset, rows, factors, keys)
    if return_provenance:
        runs = tuple(lookup.runs[run] for run in sorted(lookup.runs))
        return weighted, AccidentalProvenance(method, rf, runs, lookup.source)
    return weighted
