"""Private uproot support for GlueX Analysis Tree metadata and selective reading."""

from bisect import bisect_right
from pathlib import Path
from struct import Struct
from typing import TYPE_CHECKING, Any

import numpy as np

try:
    import uproot
    from uproot.interpretation.objects import ObjectArray
except ModuleNotFoundError as error:
    if error.name != 'uproot':
        raise
    message = "Analysis Tree I/O requires uproot. Install 'gluex-rs[root-io]'."
    raise ImportError(message) from error


_MAP_SIZE = Struct('>i')
_MAP_VERSION_WITH_TOBJECT = 3
_MIN_KEY_VALUE_BYTES = 8


class Model_TMap(uproot.model.Model):  # noqa: N801 - uproot derives the class name from this name.
    """Read ROOT's custom TMap streamer for TTree user info."""

    if TYPE_CHECKING:
        # Model.read initializes these before calling the custom streamer.
        _bases: list[uproot.model.Model]
        _file: uproot.reading.ReadOnlyFile | uproot.reading.DetachedFile
        _parent: Any
        _members: dict[str, Any]

    def read_members(self, chunk, cursor, context, file):
        version = self.instance_version
        if self.is_memberwise or version not in (1, 2, 3):
            message = f'Unsupported TMap layout (version {version})'
            raise ValueError(message)
        if version >= _MAP_VERSION_WITH_TOBJECT:
            self._bases.append(
                uproot.models.TObject.Model_TObject.read(
                    chunk,
                    cursor,
                    context,
                    file,
                    self._file,
                    self._parent,
                    concrete=self.concrete,
                )
            )
        self._members['fName'] = cursor.string(chunk, context) if version > 1 else ''
        size = cursor.field(chunk, _MAP_SIZE, context)
        if size < 0 or (self.num_bytes is not None and size > self.num_bytes // _MIN_KEY_VALUE_BYTES):
            message = f'Invalid TMap size {size}'
            raise ValueError(message)
        self.pairs = []
        for _ in range(size):
            key = uproot.deserialization.read_object_any(chunk, cursor, context, file, self._file, self._parent)
            value = uproot.deserialization.read_object_any(chunk, cursor, context, file, self._file, self._parent)
            self.pairs.append((key, value))


def open_file(path, read_user_info):
    return uproot.open(
        Path(path),
        handler=uproot.MemmapSource,
        array_cache=None,
        minimal_ttree_metadata=not read_user_info,
        custom_classes={**uproot.classes, 'TMap': Model_TMap} if read_user_info else None,
    )


def user_info(tree, name):
    for item in tree.member('fUserInfo', none_if_missing=True) or ():
        if item is not None and item.member('fName', none_if_missing=True) == name:
            return item
    return None


def user_info_string_map(tree, name):
    item = user_info(tree, name)
    if item is None:
        return None
    pairs = {}
    for key, value in item.pairs:
        if key is None or value is None or str(key) in pairs:
            message = f'Invalid or duplicate entry in {name}'
            raise ValueError(message)
        pairs[str(key)] = str(value)
    return pairs


def target_center_z(tree):
    misc = user_info(tree, 'MiscInfoMap')
    if misc is not None:
        for key, value in misc.pairs:
            if key is not None and str(key) == 'Target__CenterZ' and value is not None:
                return str(value)
    return None


def _selected_objects(branch: Any, start: int, selected: list[int]) -> dict[int, Any]:
    """Use uproot's object decoder at the original offsets of selected entries."""
    result = {}
    offsets = branch.entry_offsets
    end = 0
    begin = 0
    objects = None
    for local in selected:
        entry = start + local
        if objects is None or entry >= end:
            index = bisect_right(offsets, entry) - 1
            begin, end = offsets[index : index + 2]
            basket = branch.basket(index)
            objects = ObjectArray(
                branch.interpretation.model,
                branch,
                dict(branch.context),
                basket.byte_offsets,
                basket.data,
                basket.member('fKeylen'),
            )
        result[local] = objects[entry - begin]
    return result


def _fit_combos(data: dict[str, Any], start: int, limit: float | None) -> list[list[int]]:
    counts = data['NumCombos']
    if limit is None:
        return [list(range(n)) for n in counts]

    selected: list[list[int]] = []
    with np.errstate(divide='ignore', invalid='ignore'):
        for i, (n, chi, ndf) in enumerate(zip(counts, data['ChiSq_KinFit'], data['NDF_KinFit'], strict=True)):
            if len(chi) != n or len(ndf) != n:
                message = f'Inconsistent fit counts at entry {start + i}'
                raise ValueError(message)
            ratio = np.divide(chi, ndf, dtype=np.float64)
            good = (ndf > 0) & (chi >= 0) & (ratio < limit)
            selected.append(np.flatnonzero(good).tolist())
    return selected


def read_with_cuts(
    tree: Any,
    branches: list[str],
    entry_range: tuple[int, int],
    max_chi2_ndf: float | None,
    fitted_beam_energy: tuple[float, float] | None,
) -> tuple[dict[str, Any], list[list[int]]]:
    """Return the original branch arrays and the passing combo indices per entry."""
    start, stop = entry_range
    beam = 'ComboBeam__P4_KinFit'
    vectors = [name for name in branches if tree[name].typename == 'TClonesArray']
    if fitted_beam_energy is not None and beam not in vectors:
        message = f'Expected a TClonesArray for {beam}'
        raise ValueError(message)
    data = tree.arrays(
        [name for name in branches if name not in vectors],
        entry_start=start,
        entry_stop=stop,
        library='np',
        how=dict,
    )
    # Leave NumCombos and the original branch arrays intact for indexed lookups.
    selected = _fit_combos(data, start, max_chi2_ndf)
    keep = [i for i, combos in enumerate(selected) if combos]
    if fitted_beam_energy is not None:
        low, high = fitted_beam_energy
        vectors.remove(beam)
        beams = _selected_objects(tree[beam], start, keep)
        data[beam] = beams
        for i, values in beams.items():
            if len(values) != data['NumCombos'][i]:
                message = f'Inconsistent fitted beam count at entry {start + i}'
                raise ValueError(message)
            selected[i] = [j for j in selected[i] if low <= values[j].member('fE') <= high]
        keep = [i for i in keep if selected[i]]

    for name in vectors:
        data[name] = _selected_objects(tree[name], start, keep)
    return data, selected
