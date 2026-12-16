"""Read AmpTools and FSRoot TTrees and write AmpTools files with uproot."""

from collections import Counter
from contextlib import contextmanager

import numpy as np
from laddu.io import EventBatch, Schema, SourceInfo

_missing_backend = None
try:
    import awkward as ak
    import uproot
except ModuleNotFoundError as error:
    if error.name not in {"awkward", "uproot"}:
        raise
    _missing_backend = error

available = _missing_backend is None


_COMPONENTS = ("E", "Px", "Py", "Pz")
_BEAM = tuple(f"{component}_Beam" for component in _COMPONENTS)
_FINAL_STATE = tuple(f"{component}_FinalState" for component in _COMPONENTS)
_POLARIZATION = ("polarization_fraction", "polarization_angle")
_AMP_SCALAR = ("Float_t", ("float",))
_FS_SCALAR = ("Float_t or Double_t", ("float", "double"))


def _branch_error(source, name, detail):
    return ValueError(f'{source}: branch "{name}": {detail}')


def _validate(tree, source, keys, branches):
    counts = Counter(keys)
    for name, (expected, accepted) in branches.items():
        if not counts[name]:
            raise _branch_error(source, name, "missing branch")
        if counts[name] > 1:
            raise _branch_error(source, name, "duplicate branch name")
        branch = tree[name]
        if branch.typename not in accepted:
            raise _branch_error(source, name, f"expected {expected}, found {branch.typename}")
        entries = branch.num_entries
        baskets = branch.entry_offsets[-1]
        if entries != tree.num_entries or baskets != tree.num_entries:
            first = min(entries, baskets, tree.num_entries)
            raise _branch_error(
                source, name,
                f"expected {tree.num_entries} entries, found {entries} declared and {baskets} in baskets "
                f"(first affected entry {first})",
            )


class _Reader:
    """Keep only format settings on the reader. Resolve the schema for each input file."""

    scalars = ()

    def __init__(self, tree_name, weight_branch, proton_mass, max_rows):
        self.tree_name = tree_name
        self.weight_branch = weight_branch
        self.target = (proton_mass, 0.0, 0.0, 0.0)
        self.max_rows = max_rows

    @contextmanager
    def _open(self, path):
        source = f'{path}: tree "{self.tree_name}"'
        with uproot.open(path, handler=uproot.MemmapSource) as root_file:
            tree = root_file[self.tree_name]
            if not isinstance(tree, uproot.TTree):
                message = f"{source}: expected a TTree"
                raise TypeError(message)
            keys = tree.keys(recursive=False)
            names, branches = self._layout(keys, source)
            weight = self.weight_branch
            if weight is None and self.default_weight in keys:
                weight = self.default_weight
            if weight is not None:
                if not weight.strip() or weight in branches:
                    raise _branch_error(source, weight, "expected a separate weight branch")
                branches[weight] = self.scalar_type
            _validate(tree, source, keys, branches)
            yield tree, source, names, list(branches), weight

    def describe(self, source, *, options):
        del options
        with self._open(source) as (tree, label, configured, _, weight):
            names = configured
            if names is None:
                if not tree.num_entries:
                    raise _branch_error(
                        label, "NumFinalState",
                        "cannot infer particles from an empty tree. Supply final_state_names or a reaction format",
                    )
                first = tree.arrays(["NumFinalState", "E_FinalState"], entry_stop=1, library="ak", how=dict)
                names = _amp_names(first, label)
            schema = Schema(p4s=["beam", "target", *names], scalars=self.scalars, weights=weight is not None)
            return SourceInfo(schema, length=tree.num_entries)

    def read_batches(self, source, *, options, plan):
        del options
        chunk_size = self.max_rows if plan.chunk_size is None else min(self.max_rows, max(1, plan.chunk_size))
        with self._open(source) as (tree, label, configured, branches, weight):
            names = configured
            for arrays, report in tree.iterate(
                branches, step_size=chunk_size, library=self.library, how=dict, report=True,
            ):
                start = report.tree_entry_start
                length = report.tree_entry_stop - start
                for name in branches:
                    if len(arrays[name]) != length:
                        raise _branch_error(
                            label, name, f"entry {start}: expected {length} batch entries, decoded {len(arrays[name])}",
                        )
                if not length:
                    continue
                if names is None:
                    names = _amp_names(arrays, label)
                p4s, scalars = self._columns(arrays, names, label, start)
                p4s["target"] = np.broadcast_to(self.target, (length, 4))
                weights = np.asarray(arrays[weight]) if weight is not None else None
                yield EventBatch(p4s=p4s, scalars=scalars, weights=weights, length=length)


class FsRootReader(_Reader):
    library = "np"
    default_weight = "weight"
    scalar_type = _FS_SCALAR

    def __init__(self, tree_name, weight_branch, proton_mass, max_rows, input_names, *, prefix):
        super().__init__(tree_name, weight_branch, proton_mass, max_rows)
        self.input_names = input_names
        self.prefix = prefix

    def _components(self, slot):
        return [f"{self.prefix}{component}P{slot}" for component in ("En", "Px", "Py", "Pz")]

    def _layout(self, keys, source):
        try:
            names = self.input_names(keys)
        except ValueError as error:
            message = f"{source}: {error}"
            raise ValueError(message) from error
        branches = dict.fromkeys(self._components("B"), self.scalar_type)
        for slot in range(1, len(names) + 1):
            branches.update(dict.fromkeys(self._components(slot), self.scalar_type))
        return names, branches

    def _columns(self, arrays, names, _source, _start):
        def vector(slot):
            return np.column_stack([arrays[key] for key in self._components(slot)])

        p4s = {"beam": vector("B")}
        p4s.update((name, vector(i)) for i, name in enumerate(names, 1))
        return p4s, {}


def _amp_names(arrays, source):
    count = int(arrays["NumFinalState"][0])
    if count <= 0:
        raise _branch_error(source, "NumFinalState", f"entry 0: expected a positive count, found {count}")
    # Check the array before allocating labels based on a file-supplied count.
    actual = len(arrays["E_FinalState"][0])
    if actual != count:
        raise _branch_error(source, "E_FinalState", f"entry 0: expected {count} values from NumFinalState, found {actual}")
    return [f"final_{i}" for i in range(1, count + 1)]


class AmpToolsReader(_Reader):
    library = "ak"
    default_weight = "Weight"
    scalar_type = _AMP_SCALAR

    def __init__(self, tree_name, weight_branch, proton_mass, max_rows, names, *, pol_in_beam):
        super().__init__(tree_name, weight_branch, proton_mass, max_rows)
        self.names = names
        self.scalars = _POLARIZATION if pol_in_beam else ()

    def _layout(self, _keys, _source):
        branches = dict.fromkeys(_BEAM, self.scalar_type)
        branches["NumFinalState"] = ("Int_t", ("int32_t",))
        branches.update(dict.fromkeys(_FINAL_STATE, ("a Float_t array", ("float[]", "std::vector<float>"))))
        return self.names, branches

    def _columns(self, arrays, names, source, start):
        particles = len(names)
        for name in ("NumFinalState", *_FINAL_STATE):
            counts = arrays[name] if name == "NumFinalState" else ak.num(arrays[name], axis=1)
            wrong = np.flatnonzero(ak.to_numpy(counts) != particles)
            if wrong.size:
                event = wrong[0]
                raise _branch_error(
                    source, name, f"entry {start + event}: expected {particles} final-state particles, found {counts[event]}",
                )

        beam = np.column_stack([ak.to_numpy(arrays[name]) for name in _BEAM]).astype(np.float64)
        scalars = {}
        if self.scalars:
            fraction = np.hypot(beam[:, 1], beam[:, 2])
            invalid = np.flatnonzero(~np.isfinite(fraction) | (fraction > 1.0))
            if invalid.size:
                message = f"{source}: entry {start + invalid[0]}: invalid Zlm polarization fraction"
                raise ValueError(message)
            scalars = dict(zip(_POLARIZATION, (fraction, np.arctan2(beam[:, 2], beam[:, 1])), strict=True))
            beam[:, 1:3] = 0
            beam[:, 3] = beam[:, 0]
        p4s = {"beam": beam}
        final_state = np.stack([ak.to_numpy(arrays[name]) for name in _FINAL_STATE], axis=2)
        p4s.update((name, final_state[:, index, :]) for index, name in enumerate(names))
        return p4s, scalars


def _float32(values, field):
    with np.errstate(over="ignore"):
        result = np.asarray(values, dtype=np.float32)
    if not np.isfinite(result).all():
        message = f"{field} contains a nonfinite value or a value outside Float_t range"
        raise ValueError(message)
    return result


def _polarization(batch):
    scalars = batch.scalars
    fraction = scalars[_POLARIZATION[0]]
    angle = scalars[_POLARIZATION[1]]
    if not np.all((fraction >= 0) & (fraction <= 1)):
        message = "polarization_fraction must be finite and between 0 and 1"
        raise ValueError(message)
    if not np.isfinite(angle).all():
        message = "polarization_angle must be finite"
        raise ValueError(message)

    px = (fraction * np.cos(angle)).astype(np.float32)
    py = (fraction * np.sin(angle)).astype(np.float32)
    # Float_t rounding can put a fully polarized event outside the unit disk.
    outside = np.hypot(px.astype(np.float64), py.astype(np.float64)) > 1.0
    for component in (px, py):
        component[outside] = np.nextafter(component[outside], np.float32(0))
    return px, py


def _output_names(schema):
    candidates = [name for name in schema.p4s if name not in {"beam", "target"}]
    numbered = [f"final_{i}" for i in range(1, len(candidates) + 1)]
    if candidates and set(candidates) == set(numbered):
        return numbered
    if len(candidates) == 1:
        name = candidates[0]
        if not (name.startswith("final_") and name.removeprefix("final_").isdigit()):
            return candidates
    message = "Cannot infer the ordered AmpTools final state. Supply final_state_names or a reaction format."
    raise ValueError(message)


def write_tree(path, batches, schema, final_state_names, tree_name, *, pol_in_beam):
    if not available:
        message = "Writing AmpTools files requires uproot and Awkward. Install 'gluex-rs[root-io]'."
        raise ImportError(message) from _missing_backend
    if final_state_names is None:
        final_state_names = _output_names(schema)
    missing = {"beam", *final_state_names}.difference(schema.p4s)
    if missing:
        message = f"AmpTools output requires four-vector columns: {', '.join(sorted(missing))}"
        raise ValueError(message)
    if pol_in_beam and set(_POLARIZATION).difference(schema.scalars):
        message = "pol_in_beam=True requires polarization_fraction and polarization_angle"
        raise ValueError(message)

    branch_types = dict.fromkeys((*_BEAM, "Weight"), "float32")
    final_state_fields = ", ".join(f"{name}: float32" for name in _FINAL_STATE)
    branch_types["final_state"] = "var * {" + final_state_fields + "}"

    with uproot.recreate(path) as root_file:
        # Group the four jagged components so every leaf shares NumFinalState.
        tree = root_file.mktree(
            tree_name,
            branch_types,
            counter_name=lambda _: "NumFinalState",
            field_name=lambda _, field: field,
        )
        for batch in batches:
            if len(batch) == 0:
                continue
            p4s = batch.p4s
            beam = p4s["beam"]
            beam_components = dict(zip(_BEAM, beam.T, strict=True))
            if pol_in_beam:
                beam_components["Px_Beam"], beam_components["Py_Beam"] = _polarization(batch)
            branches = {name: _float32(values, name) for name, values in beam_components.items()}
            branches["Weight"] = _float32(batch.weights, "Weight")
            final_state = (
                np.stack([p4s[name] for name in final_state_names], axis=1)
                if final_state_names
                else np.empty((len(batch), 0, 4))
            )
            branches["final_state"] = ak.zip({
                name: ak.from_regular(_float32(final_state[:, :, index], name), axis=1)
                for index, name in enumerate(_FINAL_STATE)
            })
            tree.extend(branches)
