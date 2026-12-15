"""Read and write the AmpTools TTree layout with uproot."""

import numpy as np
from laddu.io import EventBatch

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


def _read_branches(tree, source, weight_branch):
    branch_types = dict.fromkeys(_BEAM, ("float",))
    branch_types["NumFinalState"] = ("int32_t",)
    branch_types.update(dict.fromkeys(_FINAL_STATE, ("float[]", "std::vector<float>")))
    if weight_branch is not None:
        branch_types[weight_branch] = ("float",)
    for name, accepted in branch_types.items():
        if name not in tree:
            message = f'{source}: branch "{name}": missing branch'
            raise ValueError(message)
        branch = tree[name]
        if branch.typename not in accepted:
            message = f'{source}: branch "{name}": expected {" or ".join(accepted)}, found {branch.typename}'
            raise ValueError(message)
        basket_entries = branch.entry_offsets[-1]
        if branch.num_entries != tree.num_entries or basket_entries != tree.num_entries:
            message = (
                f'{source}: branch "{name}": expected {tree.num_entries} entries, '
                f"found {branch.num_entries} declared and {basket_entries} in baskets"
            )
            raise ValueError(message)
    return list(branch_types)


def read_batches(path, final_state_names, tree_name, chunk_size, proton_mass, *, pol_in_beam, weight_branch):
    source = f'{path}: tree "{tree_name}"'
    with uproot.open(path, handler=uproot.MemmapSource) as root_file:
        tree = root_file[tree_name]
        if weight_branch is None and "Weight" in tree:
            weight_branch = "Weight"
        branches = _read_branches(tree, source, weight_branch)
        particles = None if final_state_names is None else len(final_state_names)
        for arrays, report in tree.iterate(
            branches, step_size=chunk_size, library="ak", how=dict, report=True,
        ):
            start = report.tree_entry_start
            length = report.tree_entry_stop - start
            for name, values in arrays.items():
                if len(values) != length:
                    message = f'{source}: branch "{name}": entry {start}: expected {length} batch entries, decoded {len(values)}'
                    raise ValueError(message)
            if not length:
                continue
            if particles is None:
                particles = int(arrays["NumFinalState"][0])
            for name in ("NumFinalState", *_FINAL_STATE):
                counts = arrays[name] if name == "NumFinalState" else ak.num(arrays[name], axis=1)
                wrong = np.flatnonzero(ak.to_numpy(counts) != particles)
                if wrong.size:
                    event = wrong[0]
                    message = f'{source}: branch "{name}": entry {start + event}: expected {particles} final-state particles, found {counts[event]}'
                    raise ValueError(message)

            beam = np.column_stack([ak.to_numpy(arrays[name]) for name in _BEAM]).astype(np.float64)
            scalars = {}
            if pol_in_beam:
                fraction = np.hypot(beam[:, 1], beam[:, 2])
                invalid = np.flatnonzero(~np.isfinite(fraction) | (fraction > 1.0))
                if invalid.size:
                    message = f"{source}: entry {start + invalid[0]}: invalid Zlm polarization fraction"
                    raise ValueError(message)
                scalars = dict(zip(_POLARIZATION, (fraction, np.arctan2(beam[:, 2], beam[:, 1])), strict=True))
                beam[:, 1:3] = 0
                beam[:, 3] = beam[:, 0]
            p4s = {"beam": beam, "target": np.broadcast_to((proton_mass, 0.0, 0.0, 0.0), beam.shape)}
            if final_state_names is None:
                final_state_names = [f"final_{i}" for i in range(1, particles + 1)]
            if particles:
                final_state = np.stack([ak.to_numpy(arrays[name]) for name in _FINAL_STATE], axis=2)
                p4s.update((name, final_state[:, index, :]) for index, name in enumerate(final_state_names))
            weights = ak.to_numpy(arrays[weight_branch]) if weight_branch is not None else None
            yield EventBatch(p4s=p4s, scalars=scalars, weights=weights, length=length)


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
