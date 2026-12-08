"""Check pinned quantities and measurement references with a small local snapshot."""

import json
import shutil
import sqlite3

import gluex
import laddu as ld
import pytest


@pytest.fixture
def snapshot_path(tmp_path):
    path = tmp_path / "pdg.sqlite"
    with sqlite3.connect(path) as connection:
        connection.executescript("""
            CREATE TABLE pdginfo(name TEXT, value TEXT);
            INSERT INTO pdginfo VALUES ('edition', '2025'), ('data_release', 'example.1');

            CREATE TABLE pdgid(
                id INTEGER PRIMARY KEY, pdgid TEXT, parent_pdgid TEXT, description TEXT,
                mode_number INTEGER, data_type TEXT, flags TEXT, year_added INTEGER, sort INTEGER
            );
            INSERT INTO pdgid VALUES
                (1, 'S012.1', 'S012', 'K short to charged pions', 1, 'BFX', '', 2000, 1),
                (2, 'S012R1', 'S012', 'Charged pion fraction', NULL, 'BR', '', 2000, 2),
                (3, 'S012.2', 'S012', 'Limit example', 2, 'BFX', '', 2000, 3),
                (4, 'S012.3', 'S012', 'Ambiguous example', 3, 'BFX', '', 2000, 4),
                (5, 'S010F+E', 'S010', 'Signed summary identifier', NULL, 'BR', '', 2000, 5),
                (6, 'B043D-+', 'B043', 'Signed Listings identifier', NULL, 'BR', '', 2000, 6);
            CREATE TABLE pdgparticle(
                pdgid TEXT, name TEXT, cc_type TEXT, mcid INTEGER, charge INTEGER,
                quantum_i TEXT, quantum_g TEXT, quantum_j TEXT, quantum_p TEXT, quantum_c TEXT
            );
            CREATE TABLE pdgtext(pdgid TEXT, type TEXT, text TEXT, sort INTEGER);
            CREATE TABLE pdgfootnote(pdgid TEXT, text TEXT, footnote_index INTEGER);
            CREATE TABLE pdgdata(
                pdgid_id INTEGER, pdgid TEXT, edition TEXT, value_type TEXT,
                in_summary_table INTEGER, confidence_level REAL, limit_type TEXT,
                comment TEXT, value REAL, value_text TEXT, error_positive REAL,
                error_negative REAL, scale_factor REAL, unit_text TEXT,
                display_value_text TEXT, display_power_of_ten INTEGER, display_in_percent INTEGER,
                sort INTEGER
            );
            INSERT INTO pdgdata VALUES
                (1,'S012.1','2025','FC',1,NULL,NULL,NULL,0.692,NULL,0.0005,0.0004,NULL,'','69.2',-2,1,1),
                (1,'S012.1','2025','AC',0,NULL,NULL,NULL,0.690,NULL,0.001,0.001,NULL,'','69.0',-2,1,2),
                (1,'S012.1','2024','AC',1,NULL,NULL,NULL,0.691,NULL,0.001,0.001,NULL,'','69.1',-2,1,1),
                (2,'S012R1','2025','FC',0,NULL,NULL,NULL,0.692,NULL,0.0005,0.0004,NULL,'','69.2',-2,1,1),
                (3,'S012.2','2025','L',1,0.9,'U',NULL,0.002,NULL,NULL,NULL,NULL,'','0.2',-2,1,1),
                (4,'S012.3','2025','FC',1,NULL,NULL,NULL,0.001,NULL,NULL,NULL,NULL,'','0.1',-2,1,1),
                (4,'S012.3','2025','FC',1,NULL,NULL,NULL,0.003,NULL,NULL,NULL,NULL,'','0.3',-2,1,2),
                (5,'S010F+E','2025','FC',1,NULL,NULL,NULL,0.133,NULL,NULL,NULL,NULL,'','13.3',-2,1,1);

            CREATE TABLE pdgreference(
                id INTEGER PRIMARY KEY, document_id TEXT, publication_name TEXT,
                publication_year INTEGER, doi TEXT, inspire_id TEXT, title TEXT
            );
            INSERT INTO pdgreference VALUES
                (10, 'DEMO 2024', 'Demo journal', 2024, '10.0000/example', '1234', 'Example investigation');
            CREATE TABLE pdgmeasurement(
                id INTEGER PRIMARY KEY, pdgid TEXT, pdgreference_id INTEGER,
                comment TEXT, confidence_level REAL, sort INTEGER
            );
            INSERT INTO pdgmeasurement VALUES
                (20, 'S012R1', 10, 'first sample', NULL, 1),
                (21, 'B043D-+', 10, NULL, NULL, 1);
            CREATE TABLE pdgmeasurement_values(
                id INTEGER PRIMARY KEY, pdgmeasurement_id INTEGER, column_name TEXT, value_text TEXT,
                unit_text TEXT, display_value_text TEXT, display_power_of_ten INTEGER,
                display_in_percent INTEGER, limit_type TEXT, used_in_average INTEGER, used_in_fit INTEGER,
                value REAL, error_positive REAL, error_negative REAL, stat_error_positive REAL,
                stat_error_negative REAL, syst_error_positive REAL, syst_error_negative REAL, sort INTEGER
            );
            INSERT INTO pdgmeasurement_values VALUES
                (30,20,'FIRST','0.67','','67',-2,1,NULL,0,1,0.67,0.01,0.01,NULL,NULL,NULL,NULL,1),
                (31,20,'SECOND','0.68','','68',-2,1,NULL,0,1,0.68,0.02,0.02,NULL,NULL,NULL,NULL,1),
                (32,21,NULL,'0.23','','23',-2,1,NULL,0,1,0.23,0.01,0.01,NULL,NULL,NULL,NULL,1);
        """)
    return path


def test_pdg_quantity_uses_requested_edition_and_summary(snapshot_path):
    source = gluex.pdg.open(snapshot_path)
    assert source.path == snapshot_path
    current = source.quantity("s012.1/2025")
    assert current.pdgid == "S012.1/2025"
    assert current.value == 0.692
    assert current.error_negative == 0.0004
    assert current.value_type == "Fitted data"
    assert current.snapshot.data_release == "example.1"
    older = source.quantity("S012.1/2024")
    assert older.edition == "2024"
    assert older.snapshot.edition == "2025"
    assert older.value == 0.691
    limit = source.quantity("S012.2/2025")
    assert limit.limit_type == "Upper limit"
    assert limit.confidence_level == 0.9
    with pytest.raises(ValueError, match="PDGID/YYYY"):
        source.quantity("S012.1")
    with pytest.raises(KeyError, match="unavailable"):
        source.quantity("S012.1/2027")
    with pytest.raises(ValueError, match="several values"):
        source.quantity("S012.3/2025")


def test_pdg_identifiers_can_contain_charge_signs(snapshot_path):
    source = gluex.pdg.open(snapshot_path)
    quantity = source.quantity("s010f+e/2025")
    assert quantity.pdgid == "S010F+E/2025"
    assert quantity.value == 0.133
    (measurement,) = source.measurements("b043d-+/2025")
    assert measurement.pdgid == "B043D-+/2025"
    assert measurement.value == 0.23
    assert gluex.pdg.PdgMeasurement.from_json(measurement.to_json(), source=source).value_id == 32
    with pytest.raises(ValueError, match="PDGID/YYYY"):
        source.quantity("S010F+E/25")


def test_laddu_estimates_use_the_pinned_uncertainty_source(snapshot_path, tmp_path):
    source = gluex.pdg.open(snapshot_path)
    quantity = source.quantity("S012.1/2024")
    fraction = quantity.to_laddu()
    assert isinstance(fraction, ld.Estimate)
    assert fraction.central == 0.691
    assert fraction.standard_error == 0.001

    copy = tmp_path / "copy.sqlite"
    shutil.copyfile(snapshot_path, copy)
    again = gluex.pdg.open(copy).quantity("S012.1/2024").to_laddu()
    assert fraction.source_id == again.source_id
    assert (fraction * again).standard_error == pytest.approx(2 * 0.691 * 0.001)

    first, second = source.measurements("S012R1/2025")
    first_estimate = first.to_laddu()
    assert first_estimate.source_id is not None
    assert first_estimate.source_id != second.to_laddu().source_id
    restored = gluex.pdg.PdgMeasurement.from_json(first.to_json()).to_laddu()
    assert restored.source_id == first_estimate.source_id
    assert restored.standard_error == 0.01

    point = source.quantity("S010F+E/2025").to_laddu()
    assert point.central == 0.133
    assert point.standard_error is None
    with pytest.raises(ValueError, match="asymmetric or one-sided"):
        source.quantity("S012.1/2025").to_laddu()
    with pytest.raises(ValueError, match="numerical point estimate"):
        source.quantity("S012.2/2025").to_laddu()


def test_pdg_measurement_pin_uses_both_row_ids_and_snapshot(snapshot_path, tmp_path):
    source = gluex.pdg.open(snapshot_path)
    first, second = source.measurements(pdgid="S012R1/2025")
    assert first.measurement_id == second.measurement_id == 20
    assert [first.value_id, second.value_id] == [30, 31]
    assert second.column_name == "SECOND"
    assert second.title == "Example investigation"
    assert second.comment == "first sample"
    saved = second.to_json()
    assert gluex.pdg.PdgMeasurement.from_json(saved).to_json() == saved
    assert gluex.pdg.PdgMeasurement.from_json(saved, source=source).value == 0.68
    payload = json.loads(saved)
    payload["value"] = 999
    edited = json.dumps(payload)
    assert gluex.pdg.PdgMeasurement.from_json(edited).value == 999
    assert gluex.pdg.PdgMeasurement.from_json(edited, source=source).value == 0.68
    payload["value_id"] = 30
    with pytest.raises(KeyError, match="no measurement"):
        gluex.pdg.PdgMeasurement.from_json(json.dumps(payload), source=source)
    with pytest.raises(ValueError, match="snapshot edition"):
        source.measurements("S012R1/2024")
    assert source.measurements("S012.1/2025") == []

    copy = tmp_path / "copy.sqlite"
    shutil.copyfile(snapshot_path, copy)
    assert gluex.pdg.PdgMeasurement.from_json(saved, source=gluex.pdg.open(copy)).value == 0.68
    with sqlite3.connect(copy) as connection:
        connection.execute("UPDATE pdginfo SET value = 'example.2' WHERE name = 'data_release'")
    with pytest.raises(ValueError, match="different PDG snapshot"):
        gluex.pdg.PdgMeasurement.from_json(saved, source=gluex.pdg.open(copy))


def test_open_downloads_only_when_requested(monkeypatch, tmp_path, snapshot_path):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.delenv("PDG_RS_DB_PATH", raising=False)
    monkeypatch.delenv("PDG_RS_OFFLINE", raising=False)
    monkeypatch.setenv("PDG_RS_CACHE_DIR", str(cache))
    with pytest.raises(FileNotFoundError, match="download=True"):
        gluex.pdg.open()
    assert list(cache.iterdir()) == []

    cached = cache / "pdgall-2026.0.sqlite"
    cached.write_bytes(b"existing invalid snapshot")
    with pytest.raises(RuntimeError, match="size mismatch"):
        gluex.pdg.open(download=True)
    assert cached.read_bytes() == b"existing invalid snapshot"

    explicit = tmp_path / "explicit.sqlite"
    with pytest.raises(FileNotFoundError, match=r"explicit\.sqlite.*download=True"):
        gluex.pdg.open(explicit)
    monkeypatch.setenv("PDG_RS_DB_PATH", str(explicit))
    with pytest.raises(FileNotFoundError, match=r"explicit\.sqlite"):
        gluex.pdg.open()
    assert gluex.pdg.open(snapshot_path, download=True).path == snapshot_path
    monkeypatch.setenv("PDG_RS_DB_PATH", str(snapshot_path))
    assert gluex.pdg.open(download=True).path == snapshot_path

    monkeypatch.setenv("PDG_RS_OFFLINE", "1")
    with pytest.raises(FileNotFoundError, match=r"explicit\.sqlite.*PDG_RS_OFFLINE"):
        gluex.pdg.open(explicit, download=True)
