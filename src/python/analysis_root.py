"""Private uproot support for GlueX Analysis Tree metadata."""

from pathlib import Path
from struct import Struct

try:
    import uproot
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
