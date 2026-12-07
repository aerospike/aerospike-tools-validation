## New Features
* [TOOLS-4711] - (ASVALIDATION) Find and fix data that server 8.2.1 refuses as a vector: a malformed bin of particle type 16, or bytes with subtype 16 in a list or map. Adds `--vector-fix`, `--vector-check-only` and `--fail-on-vector`. See [UPGRADING.md](https://github.com/aerospike/aerospike-tools-validation/blob/2.4.0/UPGRADING.md).

## Improvements
* [TOOLS-3672] - (ASVALIDATION) Build with C client 7.6.2.
* [TOOLS-3877] - (ASVALIDATION) Build and release with GitHub Actions and JFrog. The packages are now named `aerospike-asvalidation` and replace `asvalidation`: `dnf upgrade` swaps them, and with apt run `apt install aerospike-asvalidation` once.

## Bug Fixes
* [TOOLS-4711] - (ASVALIDATION) Write HLL and boolean bins to the output file. A flagged record holding one stopped the scan.
* [TOOLS-4711] - (ASVALIDATION) Exit with an error when a node scan fails or stops early. The run exited 0, with counts from part of the data.
* [TOOLS-4711] - (ASVALIDATION) Free the packed list once after an order fix by `--cdt-fix-ordered-list-unique`. It was freed twice.
