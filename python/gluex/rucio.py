"""Discover and download published GlueX analysis datasets with Rucio."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple, Protocol

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from types import ModuleType

    from . import RunPeriod

__all__ = ['DID', 'AnalysisDataset', 'DIDClient']


class DID(NamedTuple):
    """A Rucio data identifier."""

    scope: str
    name: str

    def __str__(self) -> str:
        return f'{self.scope}:{self.name}'


class DIDClient(Protocol):
    """The catalog method needed by AnalysisDataset.files()."""

    def list_files(self, scope: str, name: str) -> Iterable[Mapping[str, object]]:
        """Yield file records containing a scope and name."""
        ...


def _rucio_module(name: str) -> ModuleType:
    try:
        return import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name in {'rucio', 'rucio.client', 'rucio.client.downloadclient'}:
            msg = 'Install gluex-rs[rucio] or use an environment with the JLab Rucio client installed.'
        elif exc.name == 'jwt':
            msg = 'Install PyJWT for the JLab Rucio download client.'
        else:
            raise
        raise ModuleNotFoundError(msg, name=exc.name) from exc


def _client(client: DIDClient | None) -> DIDClient:
    if client is None:
        return _rucio_module('rucio.client').Client()
    return client


def _file_did(record: Mapping[str, object]) -> DID:
    scope, name = record.get('scope'), record.get('name')
    if not isinstance(scope, str) or not isinstance(name, str):
        msg = 'Rucio returned a file record without a string scope and name'
        raise TypeError(msg)
    return DID(scope, name)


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
            or any(character in self.reaction for character in '/\\:\0*?%')
        ):
            msg = 'reaction must be the published Rucio reaction directory name'
            raise ValueError(msg)

    @property
    def did(self) -> DID:
        """Return the dataset DID without contacting Rucio."""
        return DID('ana', f'/{self.period.data_name}/analysis/ver{self.version:02d}/{self.reaction}/merged')

    def files(self, client: DIDClient | None = None) -> list[DID]:
        """List distinct file DIDs in order, using your Rucio configuration by default."""
        records = _client(client).list_files(*self.did)
        return sorted({_file_did(record) for record in records})

    def download(self, directory: str | Path, *, client: DIDClient | None = None) -> list[Path]:
        """
        Download this dataset and return local paths in the same order as files().

        Uses your Rucio configuration unless you supply an authenticated Rucio
        Client. Rucio checks existing files and can reuse them. An incomplete
        transfer raises an error and may leave completed files in the directory.
        Tape-only files require a separate recall.
        """
        client = _client(client)
        expected = self.files(client)
        if not expected:
            return []

        destination = Path(directory).expanduser().resolve()
        destination.mkdir(parents=True, exist_ok=True)
        downloader = _rucio_module('rucio.client.downloadclient').DownloadClient(client=client)
        results = downloader.download_dids([
            {'did': str(self.did), 'base_dir': str(destination), 'no_subdir': True},
        ])

        # A replica lookup can omit a catalog member. Never return a partial dataset.
        paths: dict[DID, Path] = {}
        for record in results:
            did = _file_did(record)
            locations = record.get('dest_file_paths')
            if not isinstance(locations, list) or len(locations) != 1:
                msg = f'Expected one local download path for {did}'
                raise RuntimeError(msg)
            path = Path(locations[0])
            if not path.resolve().is_relative_to(destination):
                msg = f'Rucio reported a path outside {destination} for {did}'
                raise RuntimeError(msg)
            if not path.is_file():
                msg = f'Rucio reported a missing local file for {did} at {path}'
                raise FileNotFoundError(msg)
            paths[did] = path
        expected_dids = set(expected)
        if paths.keys() != expected_dids:
            missing = sorted(str(did) for did in expected_dids - paths.keys())
            extra = sorted(str(did) for did in paths.keys() - expected_dids)
            msg = f'Rucio download differs from {self.did}. Missing {missing}, unexpected {extra}'
            raise RuntimeError(msg)
        return [paths[did] for did in expected]
