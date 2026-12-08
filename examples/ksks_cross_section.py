"""Check cross-section normalization in two toy kaon-pair mass bins."""

from __future__ import annotations

import argparse
from pathlib import Path

import gluex
import laddu as ld
import numpy as np

PDG_ID = "S012.1/2026"


def run(pdg: Path | None) -> None:
    source = gluex.pdg.open(pdg)
    branching = source.quantity(PDG_ID).to_laddu()
    if branching.standard_error is None:
        msg = f"{PDG_ID} has no standard uncertainty"
        raise ValueError(msg)

    # Each row represents an integrated yield at the center of a mass bin.
    edges = np.array([1.00, 1.04, 1.10])
    mass = {"mass": (edges[:-1] + edges[1:]) / 2}
    generated_yields = np.array([60_000.0, 40_000.0])
    accepted = ld.Dataset.from_arrays(p4s={}, scalars=mass, weights=0.02 * generated_yields)
    generated = ld.Dataset.from_arrays(p4s={}, scalars=mass, weights=generated_yields)
    exposure = ld.Luminosity(100.0, ld.AreaUnit.PICOBARN)

    # For pseudo-data equal to the accepted sample, the fitted scale is one.
    term = ld.ExtendedNLL(ld.Model(ld.Expr(1.0)), data=accepted, accepted_mc=accepted, name="ksks")
    likelihood = ld.Likelihood([term], execution=ld.Execution("cpu", threads=1, mpi=False))
    visible = likelihood.cross_section("ksks", generated, exposure, [])
    parent = ld.CrossSection.combine([(visible, branching * branching)])
    spectrum = parent.project(ld.Axis(ld.scalar("mass"), edges=edges)).total

    # Isolate the branching uncertainty. The rows stand in for whole bins.
    histogram = spectrum.histogram(
        data_fill=False, accepted_mc_fill=False, generated_mc_fill=False, branching_exposure=True,
    )
    density = np.asarray(spectrum.central) / 1_000
    shifts = np.asarray(histogram.errors) / 1_000
    expected = generated_yields / (exposure.value * branching.central**2 * np.diff(edges) * 1_000)
    np.testing.assert_allclose(density, expected)
    np.testing.assert_allclose(shifts, density * 2 * branching.standard_error / branching.central)
    if [component for component, _ in histogram.error_component_sources] != ["branching_exposure"]:
        msg = "Expected one shared branching uncertainty for both mass bins"
        raise ValueError(msg)

    print(f"{PDG_ID}: B = {branching.central:.9f} +/- {branching.standard_error:.9f}")
    print("Mass window (GeV/c^2)    dsigma/dm +/- branching uncertainty (nb/(GeV/c^2))")
    for low, high, value, shift in zip(edges[:-1], edges[1:], density, shifts, strict=True):
        print(f"[{low:.2f}, {high:.2f}]             {value:.6f} +/- {shift:.6f}")
    print(f"Branching covariance between the bins: {shifts[0] * shifts[1]:.9f} (nb/(GeV/c^2))^2")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdg", type=Path, help=f"PDG SQLite snapshot containing {PDG_ID}")
    run(parser.parse_args().pdg)
