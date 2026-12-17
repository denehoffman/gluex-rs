"""Build scalar and counted TTree fixtures with the same froot crate as gluex-rs."""

import json
import subprocess
from functools import cache
from pathlib import Path

import numpy as np


@cache
def _fixture_writer() -> Path:
    """Find the Cargo target once, respecting custom target directories."""
    result = subprocess.run(
        ['cargo', 'build', '--locked', '--example', 'write_root_fixture', '--message-format=json'],  # noqa: S607
        cwd=Path(__file__).resolve().parents[2],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    for line in result.stdout.splitlines():
        message = json.loads(line)
        if message.get('executable') and message['target']['name'] == 'write_root_fixture':
            return Path(message['executable'])
    message = 'Cargo did not report the ROOT fixture writer executable'
    raise RuntimeError(message)


def write_tree(path: Path, tree: str, scalars: dict, groups: dict | None = None) -> None:
    """Write each group's arrays with one shared counter."""
    columns = []

    def add(name, values, counter=None, offsets=None):
        data = np.asarray(values)
        values = data.astype(str).tolist() if data.dtype == np.float64 else data.tolist()
        columns.append(
            {
                'name': name,
                'dtype': data.dtype.name,
                'values': values,
                'counter': counter,
                'offsets': offsets or [],
            }
        )

    for name, values in scalars.items():
        add(name, values)
    for name, arrays in (groups or {}).items():
        counts = np.array([len(row) for row in next(iter(arrays.values()))], dtype=np.int32)
        counter = len(columns)
        add(name, counts)
        for field, rows in arrays.items():
            add(field, np.concatenate(rows), counter, np.cumsum([0, *map(len, rows)]).tolist())
    path.unlink(missing_ok=True)
    subprocess.run(  # noqa: S603 - fixed fixture generator, no shell
        [_fixture_writer(), path, tree],
        input=json.dumps(columns, allow_nan=False),
        text=True,
        check=True,
    )
