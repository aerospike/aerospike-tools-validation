## New Features
* [TOOLS-4711] - (ASVALIDATION) Find and fix data that server 8.2.1 refuses as a vector: a malformed bin of particle type 16, or bytes with subtype 16 in a list or map. Adds `--vector-fix`, `--vector-check-only` and `--fail-on-vector`. See [UPGRADING.md](https://github.com/aerospike/aerospike-tools-validation/blob/2.4.0/UPGRADING.md).

## Improvements
* [TOOLS-3672] - (ASVALIDATION) Build with C client 7.6.2.
* [TOOLS-3877] - (ASVALIDATION) The packages are now named `aerospike-asvalidation` and replace `asvalidation`: `dnf upgrade` swaps them, and with apt run `apt install aerospike-asvalidation` once. They are built and released with GitHub Actions and JFrog.

## Bug Fixes
* [TOOLS-4711] - (ASVALIDATION) Write HLL bins (label `Y`) and boolean bins (label `Z`, then `T` or `F`) to the output file, as asbackup does. A flagged record holding one stopped the scan.
* [TOOLS-4711] - (ASVALIDATION) Exit with code 1 when a node scan fails or stops early. The run exited 0, with counts from part of the data.
* [TOOLS-4711] - (ASVALIDATION) Fix a double free after each order fix by `--cdt-fix-ordered-list-unique`.
