"""RF accidental subtraction for flattened GlueX Analysis Trees."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from functools import partial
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
    "AccidentalVariations",
    "RFConfig",
    "RFRunCalibration",
    "RFScaleRegion",
    "RFScaleSource",
    "rf_delay_ns",
    "subtract_accidentals",
]

_PERIOD_TABLE = "/PHOTON_BEAM/RF/beam_period"
_SCALE_TABLE = "/ANALYSIS/accidental_scaling_factor"
_C_CM_PER_NS = 29.9792458
_TIMING_SCALARS = ("beam_time_measured", "rf_time_measured", "beam_z_measured")
_ENERGY = "beam_energy_measured"
_Cache = Literal["fastest", "resident", "streaming"]

# The first two entries of the weight table are independent of CCDB.
_PROMPT = 0
_UNITY_SIDEBAND = 1


class AccidentalMethod(Enum):
    """Whether to keep the best combination or all eligible combinations."""

    HYBRID = "hybrid"
    SIDEBAND = "sideband"


class RFScaleRegion(Enum):
    """Measured beam energy region and its CCDB factor column."""

    TAGH_HIGH = "HODOSCOPE_HI_FACTOR"
    TAGM = "MICROSCOPE_FACTOR"
    TAGH_LOW = "HODOSCOPE_LO_FACTOR"


@dataclass(frozen=True, slots=True)
class RFScaleSource:
    """One accidental scale and its absolute one-sigma error, shared across runs."""

    assignment_id: int
    region: RFScaleRegion
    factor: float
    error: float


@dataclass(frozen=True, slots=True, kw_only=True)
class RFConfig:
    """
    RF bucket coverage and calibration options for accidental subtraction.

    Set `max_side_bucket` to the outermost bucket to use on each side of
    the prompt peak, within the production window. For a B3 production,
    `RFConfig(max_side_bucket=3)` keeps buckets -3, -2, +2 and +3.
    """

    max_side_bucket: int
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
            bucket for bucket in range(-self.max_side_bucket, self.max_side_bucket + 1) if bucket not in excluded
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


@dataclass(frozen=True, slots=True)
class _ScaleIndices:
    """Map a calibrated sideband to its entry in the weight table."""

    high: float
    low: float
    tagh_high: int
    tagm: int
    tagh_low: int

    def indices(self, energy: NDArray[np.float64]) -> NDArray[np.int64]:
        return np.where(energy > self.high, self.tagh_high, np.where(energy > self.low, self.tagm, self.tagh_low))


class _CalibrationLookup:
    def __init__(self, session: GlueX | None, rf: RFConfig, *, variations: bool) -> None:
        self.session = session
        self.rf = rf
        self.variations = variations
        self.runs: dict[int, RFRunCalibration] = {}
        self.scales: dict[int, _ScaleIndices] = {}
        self.side_buckets = rf.side_buckets
        self.factors = [1.0, -1.0 / len(self.side_buckets)]
        self.sources: dict[RFScaleSource, int] = {}
        self.source: str | None = None
        self._catalog_checked = False
        self._paths: list[str] = []

    def _register_scale(self, entry: CalibrationEntry | None, run: int) -> None:
        if entry is None:
            if self.variations and self.rf.calibrated:
                message = f"Missing RF scale for run {run}"
                raise ValueError(message)
            return
        assignment = entry.assignment_id
        if assignment in self.scales:
            return
        high = _constant(entry, "MICROSCOPE_ENERGY_HI", run)
        low = _constant(entry, "MICROSCOPE_ENERGY_LO", run)
        if not 0 < low < high:
            message = f"invalid microscope energy boundaries for run {run}"
            raise ValueError(message)

        def register(region: RFScaleRegion) -> int:
            index = len(self.factors)
            factor = _constant(entry, region.value, run)
            if factor < 0:
                message = f"negative {region.value} for run {run}"
                raise ValueError(message)
            if self.variations:
                error = _constant(entry, region.value + "_ERR", run)
                if error < 0:
                    message = f"negative {region.value}_ERR for run {run}"
                    raise ValueError(message)
                self.sources[RFScaleSource(assignment, region, factor, error)] = index
            self.factors.append(-factor / len(self.side_buckets))
            return index

        self.scales[assignment] = _ScaleIndices(
            high=high,
            low=low,
            tagh_high=register(RFScaleRegion.TAGH_HIGH),
            tagm=register(RFScaleRegion.TAGM),
            tagh_low=register(RFScaleRegion.TAGH_LOW),
        )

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
            results = (
                self.session.calibrations.select(unseen, variation=self.rf.variation, as_of=self.rf.as_of)
                .tables(*self._paths)
                .collect()
            )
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
                message = f"no CCDB RF bunch period for run {run}; set period_ns on your RFConfig"
                raise ValueError(message)
            if period <= 0:
                message = f"the CCDB RF bunch period for run {run} must be positive"
                raise ValueError(message)
            self.runs[run] = RFRunCalibration(run, period, period_assignment, scale_assignment)
            self._register_scale(scale_assignment, run)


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


def rf_delay_ns(
    beam_time: NDArray[np.float64],
    rf_time: NDArray[np.float64],
    beam_z: NDArray[np.float64],
    target_center_z: NDArray[np.float64] | float,
) -> NDArray[np.float64]:
    """Compute the RF delay from measured times in ns and positions in cm."""
    with np.errstate(over="ignore", invalid="ignore"):
        return beam_time - (rf_time + (beam_z - target_center_z) / _C_CM_PER_NS)


def _rf_buckets(
    batch: laddu.io.EventBatch,
    lookup: _CalibrationLookup,
) -> tuple[NDArray[np.float64], NDArray[np.int64], NDArray[np.bool_]]:
    rf = lookup.rf
    columns = batch.columns
    scalars = batch.scalars
    time, rf_time, beam_z = (scalars[name] for name in _TIMING_SCALARS)
    target_z = scalars["target_center_z"] if rf.target_center_z is None else rf.target_center_z
    run_numbers = columns["run_number"]
    runs = np.unique(run_numbers).tolist()
    lookup.resolve(runs)
    buckets = np.empty(len(batch), dtype=np.float64)
    indices = np.full(len(batch), _PROMPT, dtype=np.int64)
    eligible = np.zeros(len(batch), dtype=np.bool_)
    delay = rf_delay_ns(time, rf_time, beam_z, target_z)
    for run in runs:
        rows = np.flatnonzero(run_numbers == run)
        with np.errstate(over="ignore", invalid="ignore"):
            bucket = np.floor(delay[rows] / lookup.runs[run].period_ns + 0.5)
        buckets[rows] = bucket
        is_side = np.isin(bucket, lookup.side_buckets)
        eligible[rows] = (bucket == 0) | is_side
        side_rows = rows[is_side]
        if side_rows.size == 0:
            continue
        assignment = lookup.runs[run].scale_assignment
        if assignment is None:
            indices[side_rows] = _UNITY_SIDEBAND
            continue
        energy = scalars.get(_ENERGY)
        if energy is None:
            message = f"calibrated accidental weights require the Analysis Tree field {_ENERGY}"
            raise ValueError(message)
        energy = energy[side_rows]
        if not np.all(np.isfinite(energy) & (energy > 0)):
            message = f"run {run} has invalid measured beam energy in an eligible sideband"
            raise ValueError(message)
        indices[side_rows] = lookup.scales[assignment.assignment_id].indices(energy)
    return buckets, indices, eligible


def _winning_rows(
    dataset: laddu.Dataset,
    lookup: _CalibrationLookup,
    method: AccidentalMethod,
    keys: tuple[str, ...],
) -> tuple[NDArray[np.int64], NDArray[np.int64]]:
    offset = 0
    side_rows = []
    side_indices = []
    winners: dict[tuple[int, ...], tuple[float, int, int, int]] = {}
    with dataset.batches(execution=LOCAL_EXECUTION) as batches:
        for batch in batches:
            buckets, indices, eligible = _rf_buckets(batch, lookup)
            if method is AccidentalMethod.SIDEBAND:
                rows = np.flatnonzero(eligible)
                side_rows.append(rows.astype(np.int64, copy=False) + offset)
                side_indices.append(indices[rows])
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
                        winners[key] = (*score, offset + int(row), int(indices[row]))
            offset += len(batch)
    if side_rows:
        return np.concatenate(side_rows), np.concatenate(side_indices)
    chosen = sorted((row, index) for _, _, row, index in winners.values())
    rows = np.fromiter((row for row, _ in chosen), dtype=np.int64, count=len(chosen))
    indices = np.fromiter((index for _, index in chosen), dtype=np.int64, count=len(chosen))
    return rows, indices


class _Selection:
    """One set of winning rows and weight indices shared by all views."""

    def __init__(
        self,
        dataset: laddu.Dataset,
        method: AccidentalMethod,
        rf: RFConfig,
        session: GlueX | None,
        cache: _Cache,
        *,
        variations: bool,
    ) -> None:
        if not isinstance(method, AccidentalMethod):
            message = "method must be an AccidentalMethod"
            raise TypeError(message)
        if not isinstance(rf, RFConfig):
            message = "rf must be an RFConfig with an explicit max_side_bucket"
            raise TypeError(message)
        self.dataset = dataset
        self.cache = cache
        self.keys = _check_schema(dataset, rf, method)
        lookup = _CalibrationLookup(session, rf, variations=variations)
        self.rows, self.indices = _winning_rows(dataset, lookup, method, self.keys)
        self.factors = np.asarray(lookup.factors, dtype=np.float64)
        self.sources: dict[RFScaleSource, int] = {}
        if lookup.sources:
            used = np.bincount(self.indices, minlength=len(self.factors))
            self.sources = {source: i for source, i in lookup.sources.items() if used[i]}
        runs = tuple(lookup.runs[run] for run in sorted(lookup.runs))
        self.provenance = AccidentalProvenance(method, rf, runs, lookup.source)

    def weighted(self, sigma: float = 0.0, source: RFScaleSource | None = None) -> laddu.Dataset:
        factors = self.factors
        if sigma:
            factors = factors.copy()
            count = len(self.provenance.side_buckets)
            for calibration, index in self.sources.items():
                if source is None or source == calibration:
                    factors[index] = -(calibration.factor + sigma * calibration.error) / count
        schema = self.dataset.schema
        return laddu.Dataset.from_batches(
            partial(self._read, factors),
            schema=laddu.io.Schema(p4s=schema.p4s, scalars=schema.scalars, columns=schema.columns, weights=True),
            length=len(self.rows),
            cache=self.cache,
            bootstrap_groups=self.keys,
        )

    def _read(
        self, factors: NDArray[np.float64], *, chunk_size: int | None, rank: int, nranks: int
    ) -> Iterator[laddu.io.EventBatch]:
        if rank != 0 or nranks != 1:
            message = "accidental subtraction uses laddu's generic partitioning"
            raise ValueError(message)
        if self.rows.size == 0:
            return
        offset = start = 0
        with self.dataset.batches(chunk_size=chunk_size, execution=LOCAL_EXECUTION) as batches:
            for batch in batches:
                stop = int(self.rows.searchsorted(offset + len(batch)))
                if stop > start:
                    selected = self.rows[start:stop] - offset
                    with np.errstate(over="ignore", invalid="ignore"):
                        original = np.asarray(batch.weights, dtype=np.float64)[selected]
                        weights = original * factors[self.indices[start:stop]]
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
                if start == len(self.rows):
                    return
        if start != len(self.rows):
            message = "the input dataset changed since accidental subtraction was planned"
            raise ValueError(message)


class AccidentalVariations:
    """
    Select combinations once and vary their accidental scales as lazy laddu datasets.

    Pass `rf=RFConfig(max_side_bucket=...)` to specify the RF window.
    `nominal` uses the central scales. `scale_up` and `scale_down` shift every
    scale together by one standard deviation. Use `shift` with an entry from
    `sources` to vary one assignment and detector region across all its runs.
    `provenance` records the RF configuration and the resolved run calibrations.

    Calibrated runs require scale assignments and finite, nonnegative errors.
    Explicitly uncalibrated samples have no sources and unchanged weights
    across the three views. The cache policy passes through to laddu.
    """

    nominal: laddu.Dataset
    scale_up: laddu.Dataset
    scale_down: laddu.Dataset
    sources: tuple[RFScaleSource, ...]
    provenance: AccidentalProvenance

    def __init__(
        self,
        dataset: laddu.Dataset,
        *,
        rf: RFConfig,
        method: AccidentalMethod = AccidentalMethod.HYBRID,
        session: GlueX | None = None,
        cache: _Cache = "fastest",
    ) -> None:
        self._selection = _Selection(dataset, method, rf, session, cache, variations=True)
        self.provenance = self._selection.provenance
        self.sources = tuple(sorted(self._selection.sources, key=lambda s: (s.assignment_id, s.region.value)))
        self.nominal = self._selection.weighted()
        self.scale_up = self._selection.weighted(1.0)
        self.scale_down = self._selection.weighted(-1.0)

    def shift(self, source: RFScaleSource, *, sigma: float = 1.0) -> laddu.Dataset:
        """Shift one of the selected scale sources by a signed number of standard deviations."""
        if not isinstance(source, RFScaleSource):
            message = "source must be an RFScaleSource from variations.sources"
            raise TypeError(message)
        if source not in self._selection.sources:
            message = "the requested scale source is absent from variations.sources"
            raise ValueError(message)
        if not isfinite(sigma):
            message = "sigma must be finite"
            raise ValueError(message)
        return self._selection.weighted(sigma, source)


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    rf: RFConfig,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    session: GlueX | None = None,
    cache: _Cache = "fastest",
    return_provenance: Literal[False] = False,
) -> laddu.Dataset: ...


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    rf: RFConfig,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    session: GlueX | None = None,
    cache: _Cache = "fastest",
    return_provenance: Literal[True],
) -> tuple[laddu.Dataset, AccidentalProvenance]: ...


@overload
def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    rf: RFConfig,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    session: GlueX | None = None,
    cache: _Cache = "fastest",
    return_provenance: bool,
) -> laddu.Dataset | tuple[laddu.Dataset, AccidentalProvenance]: ...


def subtract_accidentals(
    dataset: laddu.Dataset,
    *,
    rf: RFConfig,
    method: AccidentalMethod = AccidentalMethod.HYBRID,
    session: GlueX | None = None,
    cache: _Cache = "fastest",
    return_provenance: bool = False,
) -> laddu.Dataset | tuple[laddu.Dataset, AccidentalProvenance]:
    """
    Return a weighted laddu dataset with the chosen RF buckets.

    Pass `rf=RFConfig(max_side_bucket=...)` to specify the RF window.
    Hybrid mode keeps the best valid fit per source entry, beam index and
    bucket. Sideband mode keeps every combo in those buckets. Both retain
    prompt weights and multiply existing sideband weights by minus the scale
    divided by the number of configured sideband buckets.

    By default, use CCDB through the supplied session or CCDB_CONNECTION.
    Set return_provenance=True to also get the RF configuration and resolved
    assignments, including runs that used a unity scale.

    Pass cache through to laddu, which defaults to "fastest". For datasets
    with shifted calibration scales, use AccidentalVariations instead.
    """
    selection = _Selection(dataset, method, rf, session, cache, variations=False)
    weighted = selection.weighted()
    if return_provenance:
        return weighted, selection.provenance
    return weighted
