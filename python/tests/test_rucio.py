"""GlueX Rucio discovery and transfers without site credentials."""

import sys
from pathlib import Path
from shutil import copyfile
from unittest.mock import Mock

import gluex
import pytest
from gluex.rucio import DID, AnalysisDataset

DATASET = AnalysisDataset(period=gluex.RunPeriod('2019-11'), version=1, reaction='omegapi_prime')
DIRECTORY = '/RunPeriod-2019-11/analysis/ver01/omegapi_prime/merged'
TREE = DID('ana', f'{DIRECTORY}/tree_omegapi_prime.root')
OTHER = DID('ana', f'{DIRECTORY}/other.root')
FIXTURE = Path(__file__).resolve().parents[2] / 'tests/fixtures/analysis_tree/analysis.root'


@pytest.fixture
def rucio(monkeypatch: pytest.MonkeyPatch) -> Mock:
    modules = Mock()
    monkeypatch.setitem(sys.modules, 'rucio.client', modules.catalog)
    monkeypatch.setitem(sys.modules, 'rucio.client.downloadclient', modules.transfer)
    modules.catalog.Client.return_value.list_files.return_value = [
        TREE._asdict(), OTHER._asdict(), TREE._asdict(),
    ]
    return modules


def test_offline_did_and_explicit_client_need_no_rucio(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, 'rucio', None)
    monkeypatch.delitem(sys.modules, 'rucio.client', raising=False)
    assert str(DATASET.did) == f'ana:{DIRECTORY}'
    client = Mock()
    client.list_files.return_value = [TREE._asdict()]
    assert DATASET.files(client) == [TREE]
    client.list_files.assert_called_once_with('ana', DIRECTORY)
    with pytest.raises(ModuleNotFoundError, match=r'gluex-rs\[rucio\]'):
        DATASET.files()
    with pytest.raises(ModuleNotFoundError, match=r'gluex-rs\[rucio\]'):
        DATASET.download('data')


def test_default_client_lists_unique_files_without_downloading(rucio: Mock) -> None:
    assert DATASET.files() == [OTHER, TREE]
    rucio.catalog.Client.assert_called_once_with()
    rucio.catalog.Client.return_value.list_files.assert_called_once_with('ana', DIRECTORY)
    rucio.transfer.DownloadClient.assert_not_called()


def test_download_uses_reported_paths_in_catalog_order(rucio: Mock, tmp_path: Path) -> None:
    destination = tmp_path / 'data'
    destination.mkdir()
    existing = destination / 'existing.root'
    existing.touch()
    tree = destination / 'downloaded.root'

    def transfer(items):
        assert items == [{'did': str(DATASET.did), 'base_dir': str(destination), 'no_subdir': True}]
        copyfile(FIXTURE, tree)
        return [
            {**TREE._asdict(), 'clientState': 'DONE', 'dest_file_paths': [str(tree)]},
            {**OTHER._asdict(), 'clientState': 'ALREADY_DONE', 'dest_file_paths': [str(existing)]},
        ]

    rucio.transfer.DownloadClient.return_value.download_dids.side_effect = transfer
    paths = DATASET.download(str(destination))
    assert paths == [existing, tree]
    rucio.catalog.Client.assert_called_once_with()
    rucio.transfer.DownloadClient.assert_called_once_with(client=rucio.catalog.Client.return_value)

    info = gluex.io.inspect_tree(paths[1])
    schema = gluex.io.AnalysisTreeSchema(p4s={'beam': info.beam.measured})
    data = gluex.io.read_analysis_tree(paths[1], schema=schema)
    assert sum(len(batch.p4s['beam']) for batch in data.batches(chunk_size=2)) == 3


def test_download_reuses_client_and_propagates_failure(rucio: Mock, tmp_path: Path) -> None:
    client = Mock()
    client.list_files.return_value = [TREE._asdict()]
    transfer = rucio.transfer.DownloadClient.return_value.download_dids
    transfer.side_effect = OSError('no online replica')
    with pytest.raises(OSError, match='no online replica'):
        DATASET.download(tmp_path / 'new', client=client)
    rucio.catalog.Client.assert_not_called()
    rucio.transfer.DownloadClient.assert_called_once_with(client=client)


def test_download_rejects_partial_or_missing_files(rucio: Mock, tmp_path: Path) -> None:
    transfer = rucio.transfer.DownloadClient.return_value.download_dids
    path = tmp_path / 'tree.root'
    transfer.return_value = [{**TREE._asdict(), 'dest_file_paths': [str(path)]}]
    with pytest.raises(FileNotFoundError, match=r'tree\.root'):
        DATASET.download(tmp_path)
    path.touch()
    with pytest.raises(RuntimeError, match=r'other\.root'):
        DATASET.download(tmp_path)
    with pytest.raises(RuntimeError, match='outside'):
        DATASET.download(tmp_path / 'elsewhere')
    transfer.return_value = [TREE._asdict()]
    with pytest.raises(RuntimeError, match='one local download path'):
        DATASET.download(tmp_path)


def test_empty_dataset_and_bad_catalog_records(rucio: Mock, tmp_path: Path) -> None:
    client = rucio.catalog.Client.return_value
    client.list_files.return_value = []
    assert DATASET.download(tmp_path) == []
    rucio.transfer.DownloadClient.assert_not_called()
    client.list_files.return_value = [{'name': 'missing-scope.root'}]
    with pytest.raises(TypeError, match='scope and name'):
        DATASET.download(tmp_path)
    with pytest.raises(ValueError, match='reaction'):
        AnalysisDataset(period=DATASET.period, version=1, reaction='*')
