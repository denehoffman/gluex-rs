"""Shared source-entry identity for flattened GlueX datasets."""

from __future__ import annotations

from typing import TYPE_CHECKING

import laddu

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence


# Ranking and event counting must see complete source entries.
LOCAL_EXECUTION = laddu.Execution(mpi=False)


def source_columns(dataset: laddu.Dataset) -> tuple[str, ...]:
    columns = dataset.schema.columns
    if "source_entry" not in columns:
        message = "the dataset requires an exact integer source_entry column"
        raise ValueError(message)
    return tuple(name for name in ("source_file", "run_number", "source_entry") if name in columns)


def source_keys(batch: laddu.io.EventBatch, names: Sequence[str]) -> Iterator[tuple[int, ...]]:
    columns = batch.columns
    return zip(*(columns[name].tolist() for name in names), strict=True)
