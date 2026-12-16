"""Integration checks for experiment file readers and writers."""

import subprocess
import sys
from pathlib import Path

import awkward as ak
import gluex
import laddu
import numpy as np
import pytest
import uproot

# ROOT 6.30 fixture with NumFinalState-indexed Float_t leaves, verified with AmpTools ROOTDataReader.
AMPTOOLS_NATIVE = Path(__file__).resolve().parents[2] / "tests/fixtures/amptools_native_float_arrays.root"
ROOT_640 = AMPTOOLS_NATIVE.parent / "root640/events.root"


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
        sample_dataset(), path, final_state_names=names,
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


def test_pawian_infers_numeric_order_and_checks_format_width(tmp_path):
    path = tmp_path / "events.dat"
    proton = np.array([[2.5, 0.0, 0.0, 2.0]])
    meson = np.array([[3.43827208816, 0.0, 0.0, 3.0]])
    data = laddu.Dataset.from_arrays(
        p4s={
            "final_2": meson,
            "target": np.array([[0.93827208816, 0.0, 0.0, 0.0]]),
            "beam": np.array([[5.0, 0.0, 0.0, 5.0]]),
            "final_1": proton,
        },
        scalars={},
    )
    assert gluex.io.write_pawian(data, path).events == 1
    fmt = gluex.io.pawian_format(particles=2)
    with fmt.read(path).batches() as batches:
        batch = next(iter(batches))
        np.testing.assert_array_equal(batch.p4s["final_1"], proton)
        np.testing.assert_array_equal(batch.p4s["final_2"], meson)
        np.testing.assert_array_equal(batch.weights, [1.0])
    original = path.read_bytes()
    assert fmt.write(data, path).events == 1
    assert path.read_bytes() == original
    with pytest.raises(RuntimeError, match="expected 1, found 2"):
        gluex.io.pawian_format(particles=1).write(data, path)
    assert path.read_bytes() == original

    for p4s in [
        {"final_2": meson},
        {"proton": proton, "meson": meson},
        {"final_1": proton, "final_2": meson, "parent": proton + meson},
    ]:
        ambiguous = laddu.Dataset.from_arrays(p4s=p4s, scalars={})
        with pytest.raises(RuntimeError, match="final_state_names"):
            gluex.io.write_pawian(ambiguous, path)
        assert path.read_bytes() == original
    gluex.io.write_pawian(sample_dataset(), path, final_state_names=["meson", "proton"], weights=False)
    np.testing.assert_array_equal(np.loadtxt(path)[:, 3], [meson[0, 0], proton[0, 0]])


@pytest.mark.parametrize("weight", [-0.5, 0.0, np.nextafter(1.0, 2.0)])
def test_pawian_guard_rejects_implicit_weight_loss_in_later_batches(tmp_path, weight):
    path = tmp_path / "events.dat"
    path.write_bytes(b"previous")
    data = laddu.Dataset.from_arrays(
        p4s={"recoil": np.array([[1.93827208816, 0.0, 0.0, 1.0]] * 2)},
        scalars={},
        weights=np.array([1.0, weight]),
    )
    message = r"events\.dat: event 1: non-unit weight.*weights=True.*weights=False"
    with pytest.raises(RuntimeError, match=message):
        gluex.io.write_pawian(data, path, chunk_size=1)
    with pytest.raises(RuntimeError, match=message):
        gluex.io.pawian_format(particles=1, weights=None).write(data, path, chunk_size=1)
    with pytest.raises(RuntimeError, match=message):
        data.write_to(gluex.io.pawian_sink(path, chunk_size=1))
    assert list(tmp_path.iterdir()) == [path]
    assert path.read_bytes() == b"previous"

    weighted = gluex.io.pawian_format(particles=1, weights=True)
    assert weighted.write(data, path).events == 2
    np.testing.assert_array_equal(weighted.read(path).weights(), [1.0, weight])
    data.write_to(gluex.io.pawian_sink(path, weights=False))
    assert len(path.read_text().split()) == 8
    np.testing.assert_array_equal(gluex.io.read_pawian(path, particles=1).weights(), [1.0, 1.0])


@pytest.mark.parametrize("weights", [None, True, False])
def test_pawian_writer_rejects_nonfinite_weights(tmp_path, weights):
    path = tmp_path / "events.dat"
    data = laddu.Dataset.from_arrays(
        p4s={"final_1": np.array([[1.93827208816, 0.0, 0.0, 1.0]] * 2)},
        scalars={},
        weights=np.array([1.0, np.nan]),
    )
    with pytest.raises(RuntimeError, match=r"events\.dat: event 1: nonfinite weight"):
        gluex.io.write_pawian(data, path, weights=weights, chunk_size=1)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("order", ["px_py_pz_e", "e_px_py_pz"])
@pytest.mark.parametrize(("index", "field", "value"), [
    (0, "E", np.inf), (1, "Px", -np.inf), (2, "Py", np.nan), (3, "Pz", 1e306),
])
def test_pawian_writer_checks_each_exported_component_after_unit_conversion(tmp_path, order, index, field, value):
    path = tmp_path / "events.dat"
    path.write_bytes(b"previous")
    p4 = np.array([[1.93827208816, 0.0, 0.0, 1.0]] * 2)
    p4[1, index] = value
    data = laddu.Dataset.from_arrays(p4s={"recoil": p4}, scalars={})
    message = rf'events\.dat: event 1: nonfinite particle "recoil" component {field}'
    with pytest.raises(RuntimeError, match=message):
        gluex.io.write_pawian(data, path, order=order, unit="MeV", chunk_size=1)
    assert list(tmp_path.iterdir()) == [path]
    assert path.read_bytes() == b"previous"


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
        gluex.io.write_pawian(data, path, polarization=True, chunk_size=1)

    assert list(tmp_path.iterdir()) == ([path] if existing else [])
    if existing:
        assert path.read_bytes() == b"existing output"


@pytest.mark.parametrize("particles", [1, 2])
def test_fsroot_dataset_round_trip(tmp_path, particles):
    path = tmp_path / "events.root"
    names = ["proton", "meson"][:particles]
    result = gluex.io.write_fsroot(
        sample_dataset(), path, final_state_names=names,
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
        path, final_state_names=names,
        prefix="kin_", weight_branch="evt_weight",
    )
    assert data.p4_names() == ["beam", "target", *names]
    np.testing.assert_allclose(data.weights(), [1.5])


def _fsroot_tree(path, columns):
    with uproot.recreate(path) as file:
        tree = file.mktree("nt", {key: values.dtype for key, values in columns.items()})
        if len(next(iter(columns.values()))):
            tree.extend(columns)


def _fsroot_vectors(*slots, prefix="", dtype=np.float64):
    return {
        f"{prefix}{component}P{slot}": np.array([index, index + 0.25], dtype=dtype)
        for index, slot in enumerate(("B", *slots))
        for component in ("En", "Px", "Py", "Pz")
    }


@pytest.mark.parametrize("momentum", [np.float32, np.float64])
@pytest.mark.parametrize("weight", [np.float32, np.float64])
def test_fsroot_float_and_double_branches(tmp_path, momentum, weight):
    path = tmp_path / "mixed.root"
    output = tmp_path / "output.root"
    values = _fsroot_vectors("1", "2", dtype=momentum)
    values["PxP1"] = np.array([1.0 + 2**-37, 0.25], dtype=np.float64)
    values["sWeight"] = np.array([1.25, -0.5], dtype=weight)
    _fsroot_tree(path, values)

    fmt = gluex.io.fsroot_format(weight_branch="sWeight")
    data = fmt.read(path)
    assert data.p4_names() == ["beam", "target", "final_1", "final_2"]
    np.testing.assert_array_equal(data.weights(), values["sWeight"])
    with data.batches() as batches:
        batch = next(iter(batches))
        np.testing.assert_array_equal(batch.p4s["final_1"][:, 1], values["PxP1"])
        np.testing.assert_array_equal(batch.p4s["final_2"][:, 0], values["EnP2"])
    assert laddu.io.convert(path, output, reader=fmt, writer=fmt, chunk_size=1).events == 2
    with uproot.open(output, handler=uproot.MemmapSource) as file:
        assert set(file["nt"].typenames().values()) == {"double"}
        np.testing.assert_array_equal(file["nt"]["sWeight"].array(library="np"), values["sWeight"])


def test_fsroot_inference_uses_only_numbered_slots_with_selected_prefix(tmp_path):
    path = tmp_path / "prefixed.root"
    columns = _fsroot_vectors("2", "2a", "2b", "1", prefix="K")
    columns.update(_fsroot_vectors("1", "2", "3", prefix="R"))
    _fsroot_tree(path, columns)
    fmt = gluex.io.fsroot_format(prefix="K")
    data = fmt.read(path)
    assert data.p4_names() == ["beam", "target", "final_1", "final_2"]
    with data.batches() as batches:
        batch = next(iter(batches))
        np.testing.assert_array_equal(batch.p4s["final_1"][:, 0], columns["KEnP1"])
        np.testing.assert_array_equal(batch.p4s["final_2"][:, 0], columns["KEnP2"])
    with pytest.raises(laddu.LadduError, match=r"final_state_names.*1.*found 2"):
        gluex.io.read_fsroot(path, prefix="K", final_state_names=["one"])

    empty = tmp_path / "empty.root"
    _fsroot_tree(empty, {key: col[:0] for key, col in _fsroot_vectors("1", prefix="K").items()})
    restored = fmt.read(empty)
    assert restored.p4_names() == ["beam", "target", "final_1"]
    assert len(restored) == 0


def test_fsroot_checks_complete_slots_and_scalar_types(tmp_path):
    path = tmp_path / "invalid.root"
    for slots, message in [((), "no numbered"), (("1", "3"), "missing FSRoot particle P2")]:
        _fsroot_tree(path, _fsroot_vectors(*slots))
        with pytest.raises(laddu.LadduError, match=message):
            gluex.io.read_fsroot(path)
    for missing in ["EnP2", "PxP1", "PzPB"]:
        columns = _fsroot_vectors("1", "2")
        del columns[missing]
        _fsroot_tree(path, columns)
        with pytest.raises(laddu.LadduError, match=rf"{missing}.*missing branch"):
            gluex.io.read_fsroot(path)
    for name in ["weight", "PyP1"]:
        columns = _fsroot_vectors("1")
        columns[name] = np.array([1, 2], dtype=np.int32)
        _fsroot_tree(path, columns)
        with pytest.raises(laddu.LadduError, match=rf"{name}.*Float_t or Double_t"):
            gluex.io.read_fsroot(path)


def test_fsroot_explicit_weight_must_exist_and_cannot_alias_momentum(tmp_path):
    path = tmp_path / "input.root"
    columns = _fsroot_vectors("1", prefix="K")
    _fsroot_tree(path, columns)
    np.testing.assert_array_equal(gluex.io.read_fsroot(path, prefix="K").weights(), [1.0, 1.0])
    for name in ["weight", "sWeight"]:
        with pytest.raises(laddu.LadduError, match=rf"{name}.*missing branch"):
            gluex.io.read_fsroot(path, prefix="K", weight_branch=name)
    columns["weight"] = np.array([-0.5, 1.25])
    _fsroot_tree(path, columns)
    np.testing.assert_array_equal(gluex.io.read_fsroot(path, prefix="K").weights(), columns["weight"])
    with pytest.raises(laddu.LadduError, match=r"weigth.*missing branch"):
        gluex.io.fsroot_format(prefix="K", weight_branch="weigth").read(path)
    before = path.read_bytes()
    for name in ["", "  ", "KEnP1", "KPxPB"]:
        with pytest.raises(ValueError, match="separate nonempty FSRoot weight branch"):
            gluex.io.write_fsroot(sample_dataset(), path, prefix="K", weight_branch=name)
        with pytest.raises(ValueError, match="separate nonempty FSRoot weight branch"):
            gluex.io.read_fsroot(path, prefix="K", weight_branch=name)
    assert path.read_bytes() == before


def test_fsroot_infers_output_order_and_rejects_ambiguous_columns(tmp_path):
    path = tmp_path / "out.root"
    p4s = {name: np.array([[float(i), 0.0, 0.0, 0.0]]) for i, name in enumerate(
        ("beam", "final_2", "target", "final_1"),
    )}
    data = laddu.Dataset.from_arrays(p4s=p4s, scalars={})
    data.write_to(gluex.io.fsroot_sink(path))
    with uproot.open(path, handler=uproot.MemmapSource) as file:
        assert file["nt"]["EnP1"].array(library="np").tolist() == [3.0]
        assert file["nt"]["EnP2"].array(library="np").tolist() == [1.0]
        assert file["nt"]["weight"].array(library="np").tolist() == [1.0]
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="final_state_names"):
        gluex.io.write_fsroot(sample_dataset(), path)
    assert path.read_bytes() == before
    single = laddu.Dataset.from_arrays(p4s={"beam": p4s["beam"], "meson": p4s["final_1"]}, scalars={})
    gluex.io.write_fsroot(single, path)
    assert gluex.io.read_fsroot(path).p4_names() == ["beam", "target", "final_1"]


def test_fsroot_native_640_mixed_precision_and_signed_weights(tmp_path):
    data = gluex.io.read_fsroot(ROOT_640, cache="streaming")
    assert data.p4_names() == ["beam", "target", "final_1", "final_2"]
    assert len(data) == 2
    with data.batches(chunk_size=1) as batches:
        first, second = batches
        np.testing.assert_array_equal(first.p4s["beam"], [[9.0, 0.0, 0.0, 9.0]])
        np.testing.assert_array_equal(first.p4s["final_1"], [[1.0 + 2**-37, 0.0, 0.0, 0.0]])
        np.testing.assert_array_equal(second.p4s["final_2"], [[3.0, 0.0, 0.0, 0.0]])
    fmt = gluex.io.fsroot_format(final_state_names=["a", "b"])
    output = tmp_path / "copy.root"
    assert laddu.io.convert(ROOT_640, output, reader=fmt, writer=fmt, chunk_size=1).events == 2
    np.testing.assert_array_equal(fmt.read(output).weights(), [1.25, -0.5])


def test_fsroot_checks_only_selected_branch_lengths():
    np.testing.assert_array_equal(gluex.io.read_fsroot(ROOT_640).weights(), [1.25, -0.5])
    with pytest.raises(laddu.LadduError, match=r'events.root.*nt.*shortWeight.*expected 2 entries.*found 1'):
        gluex.io.read_fsroot(ROOT_640, weight_branch="shortWeight")


def test_root_readers_without_optional_dependencies(tmp_path):
    # The extension caches its optional imports, so exercise a fresh Python interpreter.
    code = """
import sys
sys.modules["uproot"] = None
sys.modules["awkward"] = None
import gluex

amp = gluex.io.read_amptools(sys.argv[1], cache="streaming")
assert amp.p4_names() == ["beam", "target", "final_1", "final_2", "final_3"]
assert amp.weights().tolist() == [1.25, 0.5]
fs = gluex.io.fsroot_format(prefix="K", weight_branch="sWeight")
assert fs.write(amp, sys.argv[2], chunk_size=1).events == 2
restored = fs.read(sys.argv[2], cache="streaming")
assert restored.p4_names() == amp.p4_names()
assert restored.weights().tolist() == [1.25, 0.5]
"""
    subprocess.run(  # noqa: S603 - fixed test code in an isolated interpreter
        [sys.executable, "-c", code, AMPTOOLS_NATIVE, tmp_path / "events.root"],
        check=True,
    )


@pytest.mark.parametrize("path", [AMPTOOLS_NATIVE, ROOT_640])
def test_amptools_native_float_arrays(path):
    data = gluex.io.read_amptools(path)
    assert isinstance(data, laddu.Dataset)
    assert data.p4_names() == ["beam", "target", "final_1", "final_2", "final_3"]
    np.testing.assert_allclose(data.weights(), [1.25, 0.5])
    with data.batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_allclose(batch.p4s["beam"][0], [9.0, 0.3, 0.4, 9.0], rtol=1e-6)
        np.testing.assert_allclose(batch.p4s["final_3"][:, 0], [3.0, 4.0])

    polarized = gluex.io.amptools_format(pol_in_beam=True).read(path, cache="streaming")
    with polarized.batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_allclose(batch.p4s["beam"][0], [9.0, 0.0, 0.0, 9.0])
        np.testing.assert_allclose(batch.scalars["polarization_fraction"], [0.5, 0.5], rtol=1e-6)
        np.testing.assert_allclose(batch.scalars["polarization_angle"], np.arctan2(0.4, 0.3), rtol=1e-6)


def _amp_tree(path, counts=(2, 2), **weights):
    """Write a native counted array with configurable input weight branches."""
    beam = [f"{name}_Beam" for name in ("E", "Px", "Py", "Pz")]
    final = [f"{name}_FinalState" for name in ("E", "Px", "Py", "Pz")]
    types = {
        **dict.fromkeys(beam, "float32"),
        **{name: values.dtype for name, values in weights.items()},
        "final_state": "var * {" + ", ".join(f"{name}: float32" for name in final) + "}",
    }
    values = ak.Array([list(range(1, count + 1)) for count in counts])
    with uproot.recreate(path) as f:
        tree = f.mktree(
            "kin", types, counter_name=lambda _: "NumFinalState", field_name=lambda _, field: field,
        )
        tree.extend({
            **dict.fromkeys(beam, np.ones(len(counts), dtype=np.float32)),
            **weights,
            "final_state": ak.zip(dict.fromkeys(final, values)),
        })


def test_amptools_inference_is_per_file_and_checks_later_batches(tmp_path):
    fmt = gluex.io.amptools_format()
    one = tmp_path / "one.root"
    mixed = tmp_path / "mixed.root"
    _amp_tree(one, counts=(1, 1))
    _amp_tree(mixed, counts=(2, 3))
    assert fmt.read(AMPTOOLS_NATIVE).p4_names() == ["beam", "target", "final_1", "final_2", "final_3"]
    assert fmt.read(one).p4_names() == ["beam", "target", "final_1"]
    with fmt.read(mixed, cache="streaming").batches(chunk_size=1) as stream:
        batches = iter(stream)
        assert len(next(batches)) == 1
        with pytest.raises(laddu.LadduError, match=r'NumFinalState.*entry 1.*expected 2.*found 3'):
            next(batches)


def test_amptools_inference_rejects_zero_before_building_the_schema(tmp_path):
    path = tmp_path / "empty_state.root"
    _amp_tree(path, counts=(0, 2))
    with pytest.raises(laddu.LadduError, match=r'NumFinalState.*entry 0.*positive count.*found 0'):
        gluex.io.read_amptools(path, cache="streaming")


@pytest.mark.parametrize("standard", [False, True])
def test_amptools_custom_input_weights_are_written_as_weight(tmp_path, standard):
    path = tmp_path / "input.root"
    output = tmp_path / "standard.root"
    signed = np.array([1.25, -0.5], dtype=np.float32)
    branches = {"sWeight": signed}
    if standard:
        branches["Weight"] = np.array([0.25, 0.75], dtype=np.float32)
    _amp_tree(path, **branches)
    default = gluex.io.read_amptools(path)
    np.testing.assert_array_equal(default.weights(), branches.get("Weight", [1.0, 1.0]))
    selected = gluex.io.read_amptools(path, weight_branch="sWeight")
    np.testing.assert_array_equal(selected.weights(), signed)
    fmt = gluex.io.amptools_format(input_weight_branch="sWeight")
    assert laddu.io.convert(path, output, reader=fmt, writer=fmt, chunk_size=1).events == 2
    with uproot.open(output, handler=uproot.MemmapSource) as file:
        tree = file["kin"]
        assert "sWeight" not in tree
        assert tree["Weight"].typename == "float"
        np.testing.assert_array_equal(tree["Weight"].array(library="np"), signed)
    np.testing.assert_array_equal(gluex.io.read_amptools(output).weights(), signed)


def test_reaction_format_checks_declared_count_and_reads_custom_weights(tmp_path):
    config = tmp_path / "model.cfg"
    config.write_text("reaction pair beam proton pi0\n", encoding="utf-8")
    reaction = gluex.amptools.AmpToolsConfig(config).reaction()
    fmt = reaction.event_format(input_weight_branch="sWeight")
    path = tmp_path / "pair.root"
    weights = np.array([1.5, -0.25], dtype=np.float32)
    _amp_tree(path, sWeight=weights)
    np.testing.assert_array_equal(fmt.read(path).weights(), weights)
    _amp_tree(path, counts=(1, 1), sWeight=weights)
    with pytest.raises(laddu.LadduError, match=r"NumFinalState.*entry 0.*expected 2.*found 1"):
        fmt.read(path).weights()


def test_amptools_weight_requests_are_strict(tmp_path):
    path = tmp_path / "weights.root"
    _amp_tree(path, sWeight=np.array([0.25, 0.75], dtype=np.float64))
    for name in ["missing", "Weight"]:
        with pytest.raises(laddu.LadduError, match=rf'{name}.*missing branch'):
            gluex.io.read_amptools(path, weight_branch=name).weights()
    with pytest.raises(laddu.LadduError, match=r'sWeight.*expected Float_t.*double'):
        gluex.io.read_amptools(path, weight_branch="sWeight").weights()
    for name in ["E_Beam", "NumFinalState", "Px_FinalState", ""]:
        with pytest.raises(laddu.LadduError, match="separate weight branch"):
            gluex.io.read_amptools(path, weight_branch=name).weights()


def test_amptools_writer_requires_a_clear_order_and_uses_numeric_slots(tmp_path):
    path = tmp_path / "ordered.root"
    p4s = {name: np.array([[float(i), 0.0, 0.0, 0.0]]) for i, name in enumerate(
        ("beam", "final_2", "target", "final_1"),
    )}
    data = laddu.Dataset.from_arrays(p4s=p4s, scalars={})
    gluex.io.write_amptools(data, path)
    with uproot.open(path, handler=uproot.MemmapSource) as file:
        assert file["kin"]["E_FinalState"].array(library="ak").to_list() == [[3.0, 1.0]]
    p4s["parent"] = p4s["final_1"] + p4s["final_2"]
    ambiguous = laddu.Dataset.from_arrays(p4s=p4s, scalars={})
    previous = path.read_bytes()
    with pytest.raises(RuntimeError, match="final_state_names"):
        gluex.io.write_amptools(ambiguous, path)
    assert path.read_bytes() == previous
    gluex.io.write_amptools(ambiguous, path, final_state_names=["final_1", "final_2"])
    gap = laddu.Dataset.from_arrays(p4s={"beam": p4s["beam"], "final_2": p4s["final_2"]}, scalars={})
    with pytest.raises(RuntimeError, match="final_state_names"):
        gluex.io.write_amptools(gap, path)


@pytest.mark.parametrize("name", ["meson", "final_meson"])
def test_amptools_writer_infers_a_single_named_particle(tmp_path, name):
    path = tmp_path / "single.root"
    data = laddu.Dataset.from_arrays(
        p4s={"beam": np.array([[9.0, 0.0, 0.0, 9.0]]), name: np.array([[3.0, 0.0, 0.0, 2.0]])},
        scalars={},
    )
    gluex.io.write_amptools(data, path)
    assert gluex.io.read_amptools(path).p4_names() == ["beam", "target", "final_1"]


def test_amptools_writer_native_layout_and_order(tmp_path):
    path = tmp_path / "events.root"
    beam = np.array([[9.0, 0.125, -0.25, 8.75], [8.0, -0.25, 0.5, 7.75]])
    proton = np.array([[2.0, 0.25, 0.5, 1.5], [2.5, 0.75, 1.0, 2.0]])
    meson = np.array([[3.0, -0.25, -0.5, 2.0], [4.0, -0.75, -1.0, 3.0]])
    data = laddu.Dataset.from_arrays(
        p4s={"beam": beam, "proton": proton, "meson": meson},
        scalars={},
        weights=np.array([1.25, -0.5]),
    )
    result = gluex.io.write_amptools(
        data, path, final_state_names=["meson", "proton"], chunk_size=1,
    )
    assert result.paths == [path]
    assert result.events == 2

    with uproot.open(path, handler=uproot.MemmapSource) as root_file:
        tree = root_file["kin"]
        components = ("E", "Px", "Py", "Pz")
        assert tree.classname == "TTree"
        assert set(tree.keys()) == {
            "NumFinalState", "Weight",
            *(f"{component}_{part}" for component in components for part in ("Beam", "FinalState")),
        }
        for name in ["Weight", *(f"{component}_Beam" for component in components)]:
            assert tree[name].member("fLeaves")[0].classname == "TLeafF"
        count = tree["NumFinalState"]
        assert count.member("fLeaves")[0].classname == "TLeafI"
        assert count.num_baskets == 2
        np.testing.assert_array_equal(count.array(library="np"), [2, 2])
        for index, component in enumerate(components):
            leaf = tree[f"{component}_FinalState"].member("fLeaves")[0]
            assert leaf.classname == "TLeafF"
            assert leaf.member("fLeafCount") is count.member("fLeaves")[0]
            np.testing.assert_array_equal(
                tree[f"{component}_FinalState"].array(library="ak").to_list(),
                np.column_stack((meson[:, index], proton[:, index])),
            )

    restored = gluex.io.read_amptools(path, cache="streaming")
    with restored.batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_array_equal(batch.p4s["beam"], beam)
        np.testing.assert_array_equal(batch.p4s["final_1"], meson)
        np.testing.assert_array_equal(batch.p4s["final_2"], proton)
        np.testing.assert_array_equal(batch.weights, [1.25, -0.5])


def test_io_rejects_ambiguous_final_state() -> None:
    with pytest.raises(ValueError, match="supply particles or final_state_names"):
        gluex.io.pawian_format()
    with pytest.raises(ValueError, match="distinct nonempty names"):
        gluex.io.amptools_format(final_state_names=["proton", "proton"])
    with pytest.raises(ValueError, match="match the length"):
        gluex.io.pawian_format(particles=3, final_state_names=["proton"])


def test_amptools_conversion_preserves_polarization(tmp_path):
    path = tmp_path / "events.root"
    beam = [[9.0, 0.0, 0.0, 9.0], [8.0, 0.0, 0.0, 8.0]]
    data = laddu.Dataset.from_arrays(
        p4s={"beam": np.array(beam), "final_1": np.array([[2.0, 0.0, 0.0, 1.0]] * 2)},
        scalars={
            "polarization_fraction": np.array([1.0, 0.4]),
            "polarization_angle": np.array([0.1, np.pi / 4]),
        },
    )
    amp = gluex.io.amptools_format(tree="custom_kin", pol_in_beam=True)
    source = tmp_path / "source.root"
    assert amp.write(data, source, chunk_size=1).events == 2
    result = laddu.io.convert(source, path, reader=amp, writer=amp, chunk_size=1)
    assert result.events == 2
    with uproot.open(path, handler=uproot.MemmapSource) as root_file:
        tree = root_file["custom_kin"]
        np.testing.assert_allclose(tree["Px_Beam"].array(library="np"), [np.cos(0.1), 0.4 / np.sqrt(2)], rtol=5e-7)
        np.testing.assert_allclose(tree["Py_Beam"].array(library="np"), [np.sin(0.1), 0.4 / np.sqrt(2)], rtol=5e-7)

    with amp.read(path, cache="streaming").batches(chunk_size=2) as batches:
        batch = next(iter(batches))
        np.testing.assert_array_equal(batch.p4s["beam"], beam)
        np.testing.assert_array_equal(batch.weights, [1.0, 1.0])
        np.testing.assert_allclose(batch.scalars["polarization_fraction"], [1.0, 0.4])
        np.testing.assert_allclose(batch.scalars["polarization_angle"], [0.1, np.pi / 4])


def test_amptools_writer_creates_empty_tree(tmp_path):
    path = tmp_path / "empty.root"
    empty = np.empty((0, 4))
    data = laddu.Dataset.from_arrays(p4s={"beam": empty, "final_1": empty}, scalars={})
    amp = gluex.io.amptools_format()
    assert amp.write(data, path).events == 0
    with uproot.open(path, handler=uproot.MemmapSource) as root_file:
        assert root_file["kin"].num_entries == 0
    with pytest.raises(laddu.LadduError, match=r"empty tree.*final_state_names"):
        amp.read(path)
    assert len(gluex.io.read_amptools(path, final_state_names=["recoil"])) == 0


def test_amptools_reader_rejects_array_length_that_disagrees_with_count(tmp_path):
    path = tmp_path / "mismatched.root"
    beam = ("E_Beam", "Px_Beam", "Py_Beam", "Pz_Beam")
    final_state = ("E_FinalState", "Px_FinalState", "Py_FinalState", "Pz_FinalState")
    types = {
        **dict.fromkeys(beam, "float32"),
        **dict.fromkeys(final_state, "var * float32"),
        "NumFinalState": "int32",
    }
    with uproot.recreate(path) as root_file:
        tree = root_file.mktree("kin", types)
        tree.extend({
            **dict.fromkeys(beam, np.array([1.0, 2.0], dtype=np.float32)),
            **dict.fromkeys(final_state, ak.Array([[1.0], [2.0, 3.0]])),
            "NumFinalState": np.array([1, 1], dtype=np.int32),
        })
    data = gluex.io.read_amptools(path, cache="streaming")
    with data.batches(chunk_size=1) as batches:
        assert len(next(iter(batches))) == 1
        with pytest.raises(laddu.LadduError, match=r'branch "E_FinalState": entry 1: expected 1 .*found 2'):
            next(batches)


@pytest.mark.parametrize("existing", [False, True])
def test_amptools_late_failure_leaves_destination_untouched(tmp_path, existing):
    path = tmp_path / "events.root"
    if existing:
        path.write_bytes(b"existing output")
    data = laddu.Dataset.from_arrays(
        p4s={
            "beam": np.array([[9.0, 0.0, 0.0, 9.0]] * 2),
            "final_1": np.array([[2.0, 0.0, 0.0, 1.0]] * 2),
        },
        scalars={},
        weights=np.array([1.25, 1e100]),
    )
    with pytest.raises(RuntimeError, match="Weight contains a nonfinite value or a value outside Float_t range"):
        gluex.io.write_amptools(data, path, chunk_size=1)
    assert list(tmp_path.iterdir()) == ([path] if existing else [])
    if existing:
        assert path.read_bytes() == b"existing output"


def test_laddu_sinks_preserve_transformed_dataset(tmp_path):
    data = sample_dataset().bootstrap(seed=9)
    pawian_path = tmp_path / "transformed.dat"
    result = data.write_to(
        gluex.io.pawian_sink(
            pawian_path, final_state_names=["proton", "meson"],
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
    result = data.write_to(gluex.io.fsroot_sink(fsroot_path, final_state_names=["proton", "meson"]))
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

    fsroot = gluex.io.fsroot_format(final_state_names=names)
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
