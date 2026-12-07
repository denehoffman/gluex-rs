"""Matplotlib implementation for the GlueX diagnostic plots."""

from itertools import combinations
from math import ceil, isfinite, sqrt

import numpy as np
from gluex import Particle

try:
    import matplotlib.pyplot as plt
except ModuleNotFoundError as error:
    if error.name != "matplotlib":
        raise
    message = "GlueX plotting requires Matplotlib. Install 'gluex-rs[plots]'."
    raise ImportError(message) from error


_MIN_COMBINATION_SIZE = 2


def _validate_binning(bins, limits):
    if bins < 1:
        message = "bins must be positive"
        raise ValueError(message)
    if limits is not None:
        lower, upper = limits
        if not (isfinite(lower) and isfinite(upper) and 0 <= lower < upper):
            message = "range must contain finite limits with 0 <= lower < upper"
            raise ValueError(message)


def _samples(data, mc):
    samples = [("Data", data)]
    if mc is not None:
        samples.append(("Accepted MC", mc))
    return samples


def _histograms(ax, samples, edges, *, weighted, normalize):
    for label, sample_values, sample_weights in samples:
        valid = np.isfinite(sample_values)
        if sample_weights is not None:
            valid &= np.isfinite(sample_weights)
        weights = sample_weights[valid] if sample_weights is not None else None
        values = sample_values[valid]
        under = np.count_nonzero(values < edges[0])
        over = np.count_nonzero(values > edges[-1])
        counts, _ = np.histogram(values, bins=edges, weights=weights)
        if normalize and values.size > under + over:
            integral = np.sum(counts)
            if not isfinite(integral) or integral <= 0:
                message = f"{label} needs a positive finite in-range weight sum to normalize"
                raise ValueError(message)
            counts = counts / integral / np.diff(edges)
        invalid = valid.size - np.count_nonzero(valid)
        ax.stairs(
            counts, edges, linewidth=1.5,
            label=f"{label}\nUnderflow {under:,} · Overflow {over:,} · Invalid {invalid:,}",
        )
    ax.set_xlim(edges[0], edges[-1])
    ax.set_ylabel("Unit-area density" if normalize else ("Weighted combos" if weighted else "Combos"))


def _kinfit_sample(dataset, *, weighted):
    required = {"kinfit_chi2", "kinfit_ndf"}
    if required.difference(dataset.column_names()):
        message = "kinematic-fit quality requires " + " and ".join(sorted(required))
        raise ValueError(message)
    ratios = []
    weights = []
    with dataset.batches() as batches:
        for batch in batches:
            fields = {**batch.scalars, **batch.columns}
            chi2 = fields["kinfit_chi2"]
            ndf = fields["kinfit_ndf"]
            valid = np.isfinite(chi2) & np.isfinite(ndf) & (chi2 >= 0) & (ndf > 0)
            with np.errstate(over="ignore"):
                ratios.append(np.divide(chi2, ndf, out=np.full(chi2.shape, np.nan), where=valid))
            if weighted:
                weights.append(batch.weights)
    values = np.concatenate(ratios) if ratios else np.empty(0)
    if not weighted:
        return values, None
    return values, np.concatenate(weights) if weights else np.empty(0)


def _finite_max(values, default):
    return np.max(values, where=np.isfinite(values), initial=default)


def plot_kinfit_quality(data, mc, *, cut, bins, limits, weighted, normalize, ax):
    _validate_binning(bins, limits)
    if cut is not None and (not isfinite(cut) or cut < 0):
        message = "cut must be finite and nonnegative"
        raise ValueError(message)
    samples = [
        (label, *_kinfit_sample(dataset, weighted=weighted))
        for label, dataset in _samples(data, mc)
    ]
    if limits is None:
        high = max(_finite_max(values, cut or 0.0) for _, values, _ in samples)
        limits = (0, high if high > 0 else 1.0)
    if ax is None:
        _, ax = plt.subplots(layout="constrained")
    _histograms(ax, samples, np.linspace(*limits, bins + 1), weighted=weighted, normalize=normalize)
    if cut is not None:
        ax.axvline(cut, color="0.35", linestyle="--", label=f"Reference cut = {cut:g}")
    ax.set_title("Kinematic fit quality")
    ax.set_xlabel(r"$\chi^2 / \mathrm{NDF}$")
    ax.legend()
    return ax


def _coverage(name, children):
    if name not in children:
        return {name}
    return set().union(*(_coverage(child, children) for child in children[name]))


def _mass_combinations(slots, children, particles, sizes):
    leaves = tuple(name for name in slots if name not in children)
    pool = leaves if particles is None else tuple(particles)
    if len(pool) < _MIN_COMBINATION_SIZE or len(set(pool)) != len(pool):
        message = "particles must name at least two distinct final-state slots"
        raise ValueError(message)
    missing = set(pool).difference(slots)
    if missing:
        message = "unknown final-state slots: " + ", ".join(sorted(missing))
        raise ValueError(message)
    coverage = {name: _coverage(name, children) for name in pool}
    for first, second in combinations(pool, 2):
        if coverage[first] & coverage[second]:
            message = f"particles cannot include both a parent and a descendant: {first}, {second}"
            raise ValueError(message)
    sizes = tuple(range(_MIN_COMBINATION_SIZE, len(pool) + 1)) if sizes is None else tuple(sorted(set(sizes)))
    if not sizes or sizes[0] < _MIN_COMBINATION_SIZE or sizes[-1] > len(pool):
        message = f"sizes must select at least one combination size between 2 and {len(pool)}"
        raise ValueError(message)
    return leaves, pool, coverage, [combo for size in sizes for combo in combinations(pool, size)]


def _load_vectors(dataset, reaction, names, available):
    vectors = resolve_vectors(reaction, names, available)  # noqa: F821 - installed by the Rust binding.
    components = ("e", "px", "py", "pz")
    expressions = {
        f"{name}.{axis}": getattr(vector, axis)
        for name, vector in vectors.items()
        for axis in components
    }
    evaluated = dataset.evaluate(expressions, real=True)
    return {
        name: np.column_stack([evaluated[f"{name}.{axis}"] for axis in components])
        for name in names
    }


def _mass_sample(dataset, reaction, pool, *, weighted, check_beam):
    available = dataset.p4_names()
    names = [*pool, *(name for name in ("beam", "target") if check_beam and name in available)]
    vectors = _load_vectors(dataset, reaction, names, available)
    return vectors, np.asarray(dataset.weights()) if weighted else None


def _masses(vectors, combo):
    total = sum(vectors[name] for name in combo)
    energy = total[:, 0]
    momentum = total[:, 1:]
    with np.errstate(invalid="ignore", over="ignore"):
        energy_sq = energy * energy
        momentum_sq = np.einsum("ij,ij->i", momentum, momentum)
        mass_sq = energy_sq - momentum_sq
        tolerance = 8 * np.finfo(np.float64).eps * np.maximum(energy_sq, momentum_sq)
    valid = np.isfinite(mass_sq) & (energy >= 0) & (mass_sq >= -tolerance)
    return np.sqrt(np.maximum(mass_sq, 0), out=np.full(energy.shape, np.nan), where=valid)


def _threshold(name, slots, children):
    particle = slots[name]
    if particle is not None and particle.is_fixed_mass():
        return particle.particle_mass()
    return _sum_thresholds(children[name], slots, children) if name in children else None


def _sum_thresholds(names, slots, children):
    masses = [_threshold(name, slots, children) for name in names]
    return None if None in masses else sum(masses)


def _center_of_mass_energy(slots, vectors, beam_energy_max):
    beam, target = slots["beam"], slots["target"]
    if beam != Particle.Gamma or target != Particle.Proton:
        return None
    mass = target.particle_mass()
    for sample in vectors:
        if "target" in sample and not np.allclose(sample["target"], (mass, 0, 0, 0), rtol=1e-6, atol=1e-6):
            return None
    if beam_energy_max is None:
        beam_energy_max = max(
            (_finite_max(sample["beam"][:, 0], 0.0) for sample in vectors if "beam" in sample),
            default=0.0,
        )
    return sqrt(mass * mass + 2 * mass * beam_energy_max) if beam_energy_max > 0 else None


def _observed_range(samples):
    lower = min(np.min(values, where=np.isfinite(values), initial=np.inf) for _, values, _ in samples)
    upper = max(_finite_max(values, 0.0) for _, values, _ in samples)
    if not isfinite(lower):
        return (0.0, 1.0), "no valid masses"
    if lower == upper:
        padding = max(0.05, 0.02 * upper)
        lower, upper = max(0, lower - padding), upper + padding
    return (lower, upper), "observed range"


def _mass_range(combo, complement, slots, children, *, available_energy, limits, samples):
    if limits is not None:
        return limits, "manual range"
    if available_energy is not None:
        lower = _sum_thresholds(combo, slots, children)
        outside = _sum_thresholds(complement, slots, children)
        if lower is not None and outside is not None and lower < available_energy - outside:
            return (lower, available_energy - outside), "kinematic range"
    return _observed_range(samples)


def plot_mass_combinations(
    data, reaction, mc, *, particles, sizes, bins, limits, beam_energy_max, weighted, normalize,
):
    _validate_binning(bins, limits)
    if beam_energy_max is not None and (not isfinite(beam_energy_max) or beam_energy_max <= 0):
        message = "beam_energy_max must be finite and positive"
        raise ValueError(message)
    slots = {slot.name: slot.particle for slot in reaction.slots}
    final_state = {name: particle for name, particle in slots.items() if name not in ("beam", "target")}
    children = {step.parent: step.products for step in reaction.steps if step.parent is not None}
    leaves, pool, coverage, combos = _mass_combinations(final_state, children, particles, sizes)
    samples = [
        (label, *_mass_sample(dataset, reaction, pool, weighted=weighted, check_beam=limits is None))
        for label, dataset in _samples(data, mc)
    ]
    available_energy = _center_of_mass_energy(slots, [vectors for _, vectors, _ in samples], beam_energy_max)
    columns = min(3, len(combos))
    rows = ceil(len(combos) / columns)
    figure, axes = plt.subplots(
        rows, columns, squeeze=False, figsize=(5.2 * columns, 3.5 * rows), layout="constrained",
    )
    for combo, ax in zip(combos, axes.flat, strict=False):
        covered = set().union(*(coverage[name] for name in combo))
        complement = [name for name in leaves if name not in covered]
        masses = [(label, _masses(vectors, combo), weights) for label, vectors, weights in samples]
        mass_limits, origin = _mass_range(
            combo, complement, slots, children, available_energy=available_energy, limits=limits, samples=masses,
        )
        _histograms(ax, masses, np.linspace(*mass_limits, bins + 1), weighted=weighted, normalize=normalize)
        ax.set_title(" + ".join(combo))
        ax.set_xlabel(f"Invariant mass [GeV] · {origin}")
        ax.legend()
    for ax in axes.flat[len(combos):]:
        ax.set_visible(False)
    return figure
