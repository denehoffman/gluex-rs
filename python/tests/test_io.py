"""Integration checks for experiment file readers and writers."""

from pathlib import Path

import gluex
import laddu
import numpy as np
import pytest
import uproot

# ROOT 6.30 fixture with NumFinalState-indexed Float_t leaves, verified with AmpTools ROOTDataReader.
AMPTOOLS_NATIVE = Path(__file__).resolve().parents[2] / "tests/fixtures/amptools_native_float_arrays.root"


def sample_dataset():
    proton_mass = 0.93827208816
    return laddu.Dataset.from_arrays(
        p4s={
            "beam": np.array([[5.0, 0.0, 0.0, 5.0]]),
            "target": np.array([[proton_mass, 0.0, 0.0, 0.0]]),
            "proton": np.array([[2.5, 0.0, 0.0, 2.0]]),
            "meson": np.array([[3.43827208816, 0.0, 0.0, 3.0]]),
        },
        scalars={
            "polarization_fraction": np.array([0.4]),
            "polarization_angle": np.array([0.25]),
        },
        weights=np.array([1.5]),
    )


def test_pawian_dataset_round_trip(tmp_path):
    path = tmp_path / "events.dat"
    names = ["proton", "meson"]
    result = gluex.io.write_pawian(
        sample_dataset(), path, particles=2, final_state_names=names,
        weights=True, polarization=True, order="e_px_py_pz", unit="MeV",
    )
    assert isinstance(result, laddu.io.WriteResult)
    assert result.events == 1
    assert result.paths == [path]
    data = gluex.io.read_pawian(
        path, particles=2, final_state_names=names,
        weights=True, polarization=True, order="e_px_py_pz", unit="MeV",
    )
    assert data.p4_names() == ["beam", "target", *names]
    assert data.scalar_names() == ["polarization_fraction", "polarization_angle"]
    np.testing.assert_allclose(data.weights(), [1.5])
    assert len(data) == 1


@pytest.mark.parametrize("existing", [False, True])
def test_pawian_late_failure_leaves_destination_untouched(tmp_path, existing):
    path = tmp_path / "events.dat"
    if existing:
        path.write_bytes(b"existing output")
    data = laddu.Dataset.from_arrays(
        p4s={"final_1": np.array([[2.0, 0.0, 0.0, 1.0]] * 2)},
        scalars={
            "polarization_fraction": np.array([0.4, 1.5]),
            "polarization_angle": np.array([0.25, 0.25]),
        },
    )

    with pytest.raises(RuntimeError, match="invalid polarization value"):
        gluex.io.write_pawian(data, path, particles=1, polarization=True, chunk_size=1)

    assert list(tmp_path.iterdir()) == ([path] if existing else [])
    if existing:
        assert path.read_bytes() == b"existing output"


@pytest.mark.parametrize("particles", [1, 2])
def test_fsroot_dataset_round_trip(tmp_path, particles):
    path = tmp_path / "events.root"
    names = ["proton", "meson"][:particles]
    result = gluex.io.write_fsroot(
        sample_dataset(), path, particles=particles, final_state_names=names,
        prefix="kin_", weight_branch="evt_weight",
    )
    assert isinstance(result, laddu.io.WriteResult)
    assert result.events == 1
    with uproot.open(path, handler=uproot.MemmapSource) as file:
        tree = file["nt"]
        suffixes = ["PB", *(f"P{index}" for index in range(1, particles + 1))]
        expected_branches = {
            f"kin_{component}{suffix}" for component in ("En", "Px", "Py", "Pz") for suffix in suffixes
        }
        expected_branches.add("evt_weight")
        assert set(tree.keys()) == expected_branches
    data = gluex.io.read_fsroot(
        path, particles=particles, final_state_names=names,
        prefix="kin_", weight_branch="evt_weight",
    )
    assert data.p4_names() == ["beam", "target", *names]
    np.testing.assert_allclose(data.weights(), [1.5])


def test_amptools_native_float_arrays():
    data = gluex.io.read_amptools(AMPTOOLS_NATIVE, particles=3)
    assert isinstance(data, laddu.Dataset)
    assert data.p4_names() == ["beam", "target", "final_1", "final_2", "final_3"]
    np.testing.assert_allclose(data.weights(), [1.25, 0.5])
    with data.batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_allclose(batch.p4s["beam"][0], [9.0, 0.3, 0.4, 9.0], rtol=1e-6)
        np.testing.assert_allclose(batch.p4s["final_3"][:, 0], [3.0, 4.0])

    polarized = gluex.io.read_amptools(AMPTOOLS_NATIVE, particles=3, pol_in_beam=True)
    with polarized.batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_allclose(batch.p4s["beam"][0], [9.0, 0.0, 0.0, 9.0])
        np.testing.assert_allclose(batch.scalars["polarization_fraction"], [0.5, 0.5], rtol=1e-6)
        np.testing.assert_allclose(batch.scalars["polarization_angle"], np.arctan2(0.4, 0.3), rtol=1e-6)


def test_laddu_sinks_preserve_transformed_dataset(tmp_path):
    data = sample_dataset().bootstrap(seed=9)
    pawian_path = tmp_path / "transformed.dat"
    result = data.write_to(
        gluex.io.pawian_sink(
            pawian_path, particles=2, final_state_names=["proton", "meson"],
            weights=True, chunk_size=1,
        )
    )
    assert result.events == 1
    restored = gluex.io.read_pawian(
        pawian_path, particles=2, final_state_names=["proton", "meson"],
        weights=True, cache="streaming", execution=laddu.Execution("cpu", mpi=False),
    )
    np.testing.assert_allclose(restored.weights(), data.weights())
    with restored.batches(chunk_size=1) as batches:
        assert sum(len(batch) for batch in batches) == 1

    fsroot_path = tmp_path / "transformed.root"
    result = data.write_to(gluex.io.fsroot_sink(fsroot_path, particles=2, final_state_names=["proton", "meson"]))
    assert result.events == 1
    assert result.paths == [fsroot_path]


def test_reusable_laddu_format_specs(tmp_path):
    names = ["proton", "meson"]
    pawian = gluex.io.pawian_format(particles=2, final_state_names=names, weights=True)
    source = tmp_path / "source.dat"
    copy = tmp_path / "copy.dat"
    assert pawian.write(sample_dataset(), source, chunk_size=1).events == 1
    assert laddu.io.convert(source, copy, reader=pawian, writer=pawian).events == 1
    np.testing.assert_allclose(pawian.read(copy, cache="streaming").weights(), [1.5])

    fsroot = gluex.io.fsroot_format(particles=2, final_state_names=names)
    root = tmp_path / "source.root"
    assert fsroot.write(sample_dataset(), root).events == 1
    assert isinstance(fsroot.read(root), laddu.Dataset)


def test_pawian_rejects_inconsistent_initial_state(tmp_path):
    path = tmp_path / "bad.dat"
    path.write_text("1 0 0 1\n")
    data = gluex.io.read_pawian(path, particles=1)
    with pytest.raises(Exception, match="inconsistent with a z-axis photon"):
        len(data)


def test_pawian_streams_split_records_and_defers_errors(tmp_path):
    source = tmp_path / "events.dat"
    valid = "-1.5 0\n0 1 1.93827208816 2.5 0 0 2\t2.93827208816"
    source.write_text(f"{valid}\n1.0 0")
    data = gluex.io.read_pawian(source, particles=1, weights=True, cache="streaming")

    with data.batches(chunk_size=1) as stream:
        batches = iter(stream)
        np.testing.assert_array_equal(next(batches).weights, [-1.5])
        np.testing.assert_array_equal(next(batches).weights, [2.5])
        with pytest.raises(
            laddu.LadduError,
            match=r"events\.dat: event 2: Pawian file has an incomplete event, expected 5 fields, found 2",
        ):
            next(batches)

    source.write_text(valid)
    output = tmp_path / "copy.dat"
    pawian = gluex.io.pawian_format(particles=1, weights=True)
    result = laddu.io.convert(source, output, reader=pawian, writer=pawian, chunk_size=1)
    assert result.events == 2
    restored = pawian.read(output, cache="streaming")
    np.testing.assert_array_equal(restored.weights(), [-1.5, 2.5])
