# ROOT fixtures

The checked-in ROOT files are independent reference inputs. The native
AmpTools file uses ROOT 6.30. The ROOT 6.40 file exercises counted arrays,
mixed precision, signed weights and a branch shorter than its tree. The
Analysis Tree, Thrown Tree and linked MC files exercise object branches,
metadata and event identifiers. The original generation macros are in
the history before the froot migration.

Python tests build additional scalar and counted-array trees with
`write_root_fixture.rs`. This helper uses the same froot dependency as
gluex-rs. Run the tests from a checkout with Cargo available.
