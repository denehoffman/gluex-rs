# Pinned PDG quantities and measurements

Open a PDG SQLite file once and reuse the handle. An explicit file path takes precedence over `PDG_RS_DB_PATH`. With neither set, GlueX uses the default cache, optionally relocated by `PDG_RS_CACHE_DIR`. Keep the file unchanged while the handle is open. [PDG database downloads](https://pdg.lbl.gov/2026/api/index.html), [pdg-rs](https://github.com/denehoffman/pdg-rs)

```python
import gluex

source = gluex.pdg.open("cache/pdg.sqlite", download=True)
```

Downloads are opt-in. Use `gluex.pdg.open()` to read the default location offline, or `gluex.pdg.open(download=True)` to fill it if missing. A download always fetches the package's default release, verifies it, and puts it at the chosen path. Existing files are opened in place. Set `PDG_RS_OFFLINE=1` to disable downloads for the process.

## Use a PDG-evaluated quantity

```python
import gluex

source = gluex.pdg.open("pdgall-2025-v0.2.2.sqlite")
br = source.quantity("S012.1/2025")
print(br.value, br.error_positive, br.error_negative, br.value_type)
print(br.snapshot.data_release, br.snapshot.sha256)
```

Use `quantity()` for the value PDG recommends or reports for a property in a given edition. For example, use `S012.1/2025` as the branching fraction in a Kₛ → π⁺π⁻ normalization. The 2025 snapshot gives a fitted fraction of about 0.69195127 with uncertainty 0.00050885. Results include units, value kind, and any limit information. The unique Summary Tables row takes precedence, and a sole Listings value can also be retrieved. Use pdg-rs to find the identifier for a property or decay. [PDG identifier syntax](https://pdgapi.lbl.gov/doc/pdgidentifiers.html), [PDG database schema](https://pdgapi.lbl.gov/doc/schema.html)

Use `quantity.to_laddu()` or `measurement.to_laddu()` to make a `laddu.Estimate` from a numerical point value. The adapter carries a symmetric uncertainty when present and shares its source ID across conversions of the same pin. The original PDG object retains units and provenance. Limits and asymmetric or one-sided errors raise `ValueError`. For asymmetric results, choose an uncertainty model explicitly before constructing a laddu estimate. [Cross-section example](cross-sections.md)

## Pin a specific measurement

Use `measurements()` to inspect an individual publication or pin one of its reported values. For the 2025 Kₛ example, `S012R1/2025` is the related Listings identifier with the Doyle 1969 measurement. A publication can contribute multiple values.

```python
from pathlib import Path

measurement, = source.measurements(pdgid="S012R1/2025")
pin_path = Path("pdg-measurement.json")
pin_path.write_text(measurement.to_json(), encoding="utf-8")

text = pin_path.read_text(encoding="utf-8")
saved = gluex.pdg.PdgMeasurement.from_json(text)
verified = gluex.pdg.PdgMeasurement.from_json(text, source=source)
print(verified.document_id, verified.column_name, verified.value)
```

The JSON includes the value, citation, and the identifiers needed to retrieve the same value. `PdgMeasurement.from_json(text)` reads the saved record on its own. Pass `source=` when you want to verify the identifiers and read the value from SQLite. [PDG measurement records](https://pdgapi.lbl.gov/doc/pdg.measurement.html)

## Check which database supplied a value

`source.snapshot` records the edition, release, and SHA-256 of the exact SQLite file. Use it to record provenance. Individual measurement row IDs belong to that file. Verification requires matching bytes even if the file has moved. A newer snapshot can contain historical numeric quantities, while its measurement rows belong to its own edition.
