"""Read-only inventory of GlueX analysis datasets in Rucio."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple, Protocol

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from . import RunPeriod

__all__ = ['DID', 'AnalysisDataset', 'DIDClient']


class DID(NamedTuple):
    """A Rucio data identifier."""

    scope: str
    name: str

    def __str__(self) -> str:
        return f'{self.scope}:{self.name}'


class DIDClient(Protocol):
    """The read method needed from a configured Rucio client."""

    def list_files(self, scope: str, name: str) -> Iterable[Mapping[str, object]]:
        """Yield file records containing a scope and name."""
        ...


@dataclass(frozen=True, kw_only=True)
class AnalysisDataset:
    """A published analysis reaction directory in the GlueX Rucio namespace."""

    period: RunPeriod
    version: int
    reaction: str

    def __post_init__(self) -> None:
        if self.version < 0:
            msg = 'version must be nonnegative'
            raise ValueError(msg)
        if (
            not self.reaction or self.reaction in {'.', '..'}
            or any(character in self.reaction for character in '/\\:\0')
        ):
            msg = 'reaction must be the published Rucio reaction directory name'
            raise ValueError(msg)

    @property
    def did(self) -> DID:
        """Return the dataset DID without contacting Rucio."""
        return DID('ana', f'/{self.period.data_name}/analysis/ver{self.version:02d}/{self.reaction}/merged')

    def files(self, client: DIDClient) -> list[DID]:
        """List file DIDs in deterministic order using an authenticated client."""
        files = set()
        for record in client.list_files(*self.did):
            scope, name = record.get('scope'), record.get('name')
            if not isinstance(scope, str) or not isinstance(name, str):
                msg = 'Rucio returned a file record without a string scope and name'
                raise TypeError(msg)
            files.add(DID(scope, name))
        return sorted(files)
