"""Exercise GlueX diagnostic plots with a headless Matplotlib backend."""

from __future__ import annotations

from math import sqrt
from typing import TYPE_CHECKING, cast

import laddu as ld
import numpy as np
import pytest
from gluex import Particle
from gluex.channels import Reaction
from gluex.plotting import add_preliminary_logo, plot_cut_flow, plot_kinfit_quality, plot_mass_combinations

if TYPE_CHECKING:
    from matplotlib.axes import Axes
    from matplotlib.patches import Rectangle, StepPatch

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
plt = pytest.importorskip("matplotlib.pyplot")


@pytest.fixture(autouse=True)
def close_figures():
    yield
    plt.close("all")


def test_style_is_available_as_a_scoped_matplotlib_style():
    original_size = tuple(plt.rcParams["figure.figsize"])
    with plt.style.context(["dark_background", "gluex.plotting.gluex"]):
        fig, ax = plt.subplots()
        np.testing.assert_allclose(fig.get_size_inches(), [8, 6])
        np.testing.assert_allclose(ax.get_position().bounds, [0.15, 0.15, 0.77, 0.8])
        assert plt.rcParams["image.cmap"] == "viridis"
        assert ax.xaxis.label.get_color() == "black"
        assert ax.get_facecolor() == (1.0, 1.0, 1.0, 1.0)
        assert ax.child_axes == []
    assert tuple(plt.rcParams["figure.figsize"]) == original_size


def _cut_stage(source_entries, weights, **extra_columns) -> ld.Dataset:
    return ld.Dataset.from_arrays(
        p4s={}, scalars={}, weights=weights,
        columns={
            "source_entry": np.asarray(source_entries, dtype=np.uint64),
            **{name: np.asarray(values, dtype=np.uint32) for name, values in extra_columns.items()},
        },
    )


def test_cut_flow_log_axes_keep_positive_values_and_label_nonpositive_values():
    data = _cut_stage(
        [0] * 10, [1.0] * 10, run_number=[10] * 8 + [11] * 2, source_file=[1] * 4 + [2] * 4 + [1] * 2,
    )
    sidebands = _cut_stage([0] * 5, [-0.5] * 5, run_number=[10] * 5, source_file=[1, 1, 1, 2, 2])
    stages = [("Input", data), ("Sidebands", sidebands), ("Empty", _cut_stage([], []))]
    with plt.style.context("gluex.plotting.gluex"):
        figure = plot_cut_flow(stages, log_y=True)
        figure.canvas.draw()
    counts, weights = figure.axes
    assert counts.get_yscale() == weights.get_yscale() == "log"
    np.testing.assert_allclose(weights.yaxis.get_transform().transform([1, 10, 100]), [0, 1, 2])
    for ax, expected in [(counts, [3, 2, 10, 5]), (weights, [10, 10, 1.25])]:
        bars = [cast("Rectangle", patch) for patch in ax.patches]
        np.testing.assert_allclose([bar.get_y() + bar.get_height() for bar in bars], expected)
    assert [text.get_text() for text in weights.texts] == ["-2.5", "0", "0"]
    assert [label.get_text() for label in counts.get_xticklabels()] == ["Input", "Sidebands", "Empty"]

    linear = plot_cut_flow(stages).axes[1]
    assert linear.get_yscale() == "linear"
    assert any(cast("Rectangle", patch).get_height() == -2.5 for patch in linear.patches)


def test_cut_flow_can_plot_a_stage_with_only_zero_values_on_log_axes():
    figure = plot_cut_flow([("Empty", _cut_stage([], []))], log_y=True)
    figure.canvas.draw()
    assert all(ax.get_ylim() == (1.0, 10.0) for ax in figure.axes)
    assert [[text.get_text() for text in ax.texts] for ax in figure.axes] == [["0", "0"], ["0", "0"]]


def test_logo_uses_transparency_and_avoids_an_existing_legend():
    fig, ax = plt.subplots()
    ax.plot([0, 1], label="Data")
    ax.legend(loc="upper right")
    logo = add_preliminary_logo(ax)
    fig.canvas.draw()

    assert logo in ax.child_axes
    assert not logo.get_in_layout()
    assert logo.get_window_extent().x1 < ax.get_window_extent().x0 + ax.get_window_extent().width / 2
    artwork = np.asarray(logo.images[0].get_array())
    assert artwork.shape[-1] == 4
    assert artwork[..., 3].min() == 0
    assert artwork[..., 3].max() == 1


def test_logo_can_use_a_white_backing_and_an_explicit_corner():
    fig, ax = plt.subplots()
    logo = add_preliminary_logo(ax, loc="lower right", width=0.25, white_background=True)
    fig.canvas.draw()
    parent = ax.get_window_extent()
    bounds = logo.get_window_extent()

    assert bounds.x0 > parent.x0 + parent.width / 2
    assert bounds.y1 < parent.y0 + parent.height / 2
    assert bounds.width / parent.width == pytest.approx(0.25)
    artwork = np.asarray(logo.images[0].get_array())
    np.testing.assert_array_equal(artwork[0, 0], [1, 1, 1])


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
