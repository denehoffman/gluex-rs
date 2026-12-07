"""Exercise GlueX diagnostic plots with a headless Matplotlib backend."""

from __future__ import annotations

from math import sqrt
from typing import TYPE_CHECKING, cast

import laddu as ld
import numpy as np
import pytest
from gluex import Particle
from gluex.channels import Reaction
from gluex.plotting import plot_kinfit_quality, plot_mass_combinations

if TYPE_CHECKING:
    from matplotlib.axes import Axes
    from matplotlib.patches import StepPatch

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
plt = pytest.importorskip("matplotlib.pyplot")


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close("all")


def histograms(ax: Axes):
    return [cast("StepPatch", patch).get_data() for patch in ax.patches]


def legend_labels(ax: Axes) -> list[str]:
    legend = ax.get_legend()
    assert legend is not None
    return [text.get_text() for text in legend.get_texts()]


def kinfit(chi2, ndf, *, weights=None):
    return ld.Dataset.from_arrays(
        p4s={}, scalars={"kinfit_chi2": np.array(chi2, dtype=float)},
        columns={"kinfit_ndf": np.array(ndf, dtype=np.uint32)}, weights=weights,
    )


def test_quality_compares_raw_combos_and_marks_cut_without_filtering():
    data = kinfit([1, 8, 10, 2, -1, np.nan], [1, 2, 0, 2, 2, 1], weights=[4] * 6)
    mc = kinfit([2, 6], [1, 1])
    _, ax = plt.subplots()
    assert plot_kinfit_quality(data, mc=mc, cut=3, bins=3, ax=ax) is ax
    observed, simulated = histograms(ax)
    np.testing.assert_array_equal(observed.edges, simulated.edges)
    np.testing.assert_array_equal(observed.values, [2, 0, 1])
    np.testing.assert_array_equal(simulated.values, [0, 1, 1])
    np.testing.assert_array_equal(ax.lines[0].get_xdata(), [3, 3])
    assert ax.get_xlabel() == r"$\chi^2 / \mathrm{NDF}$"
    assert legend_labels(ax) == [
        "Data\nUnderflow 0 · Overflow 0 · Invalid 3",
        "Accepted MC\nUnderflow 0 · Overflow 0 · Invalid 0",
        "Reference cut = 3",
    ]


def test_quality_manual_range_reports_flow_rows_and_normalizes_signed_weights():
    data = kinfit([0.5, 2, 3, 5, 6], [1] * 5, weights=[8, 2, 1, -2, 4])
    ax = plot_kinfit_quality(data, bins=2, range=(1, 5), weighted=True, normalize=True)
    np.testing.assert_allclose(histograms(ax)[0].values, [1, -0.5])
    assert legend_labels(ax) == ["Data\nUnderflow 1 · Overflow 1 · Invalid 0"]
    assert ax.get_ylabel() == "Unit-area density"


def test_quality_reports_missing_standard_fields():
    with pytest.raises(ValueError, match="kinfit_chi2 and kinfit_ndf"):
        plot_kinfit_quality(ld.Dataset.from_arrays(p4s={}, scalars={}, weights=[1]))


def _rest(energy):
    return np.array([[energy, 0.0, 0.0, 0.0]])


def _pion_pair_and_recoil(beam_energy):
    return ld.Dataset.from_arrays(
        p4s={
            "beam": np.array([[beam_energy, 0.0, 0.0, beam_energy]]),
            "pi_plus": _rest(0.3),
            "pi_minus": _rest(0.3),
            "proton": _rest(0.94),
        },
        scalars={},
    )


def test_mass_enumerates_default_subsets_and_uses_shared_beam_maximum():
    reaction = Reaction("1_14__14_8_9")
    data = _pion_pair_and_recoil(8.0)
    mc = _pion_pair_and_recoil(9.0)
    figure = plot_mass_combinations(data, reaction, mc=mc, bins=5)
    visible = [ax for ax in figure.axes if ax.get_visible()]
    assert len(visible) == 4
    leaves = [slot.name for slot in reaction.slots if slot.name not in {"beam", "target"}]
    first, second, third = leaves
    assert [ax.get_title() for ax in visible] == [
        f"{first} + {second}", f"{first} + {third}", f"{second} + {third}", " + ".join(leaves),
    ]
    pion_pair = next(ax for ax in visible if set(ax.get_title().split(" + ")) == {"pi_plus", "pi_minus"})
    proton_mass = Particle.Proton.particle_mass()
    maximum = sqrt(proton_mass**2 + 2 * proton_mass * 9.0) - proton_mass
    observed, simulated = histograms(pion_pair)
    np.testing.assert_array_equal(observed.edges, simulated.edges)
    assert all(len(legend_labels(ax)) == 2 for ax in visible)
    assert pion_pair.get_xlim() == pytest.approx((2 * Particle.PiPlus.particle_mass(), maximum))
    assert "kinematic range" in pion_pair.get_xlabel()
    override = plot_mass_combinations(data, reaction, particles=["pi_plus", "pi_minus"], beam_energy_max=10)
    assert override.axes[0].get_xlim()[1] > maximum


def test_mass_reconstructs_parents_and_rejects_overlapping_slots():
    reaction = Reaction("1_14__16_16_14")
    data = ld.Dataset.from_arrays(
        p4s={
            "beam": np.array([[8.0, 0.0, 0.0, 8.0]]),
            "proton": _rest(0.94),
            **{
                f"pi_{charge}_{index}": _rest(0.27)
                for index in (1, 2) for charge in ("plus", "minus")
            },
        },
        scalars={},
    )
    figure = plot_mass_combinations(
        data, reaction, particles=["k_short_1", "k_short_2"], bins=3, range=(0.9, 1.2),
    )
    ax = figure.axes[0]
    np.testing.assert_array_equal(histograms(ax)[0].values, [0, 1, 0])
    assert ax.get_xlabel() == "Invariant mass [GeV] · manual range"
    assert legend_labels(ax) == ["Data\nUnderflow 0 · Overflow 0 · Invalid 0"]
    with pytest.raises(ValueError, match="both a parent and a descendant"):
        plot_mass_combinations(data, reaction, particles=["k_short_1", "pi_plus_1"])


def test_mass_observed_range_is_shared_for_an_inclusive_final_state():
    reaction = Reaction("1_14__14_m0")
    data = ld.Dataset.from_arrays(p4s={"proton": _rest(1), "missing": _rest(0.3)}, scalars={})
    mc = ld.Dataset.from_arrays(p4s={"proton": _rest(1), "missing": _rest(0.8)}, scalars={})
    figure = plot_mass_combinations(data, reaction, mc=mc)
    ax = figure.axes[0]
    assert ax.get_xlim() == pytest.approx((1.3, 1.8))
    assert "observed range" in ax.get_xlabel()
