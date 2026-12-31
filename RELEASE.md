## Breaking Changes
asvalidation 3.0.0 changes its output. Scripts that read the 2.x output file,
the summary log lines or the `--machine` file need changes, and a few options
were removed. Besides:

* `--parallel` and the `parallel` config key now set how many scans each node
  serves at once (default 1), not how many nodes are scanned at once (default
  10); with `--node-list` they still count nodes.
* Exit codes 0, 3 and 4 keep their meaning. Exit code 1 now also covers errors
  after which 2.4.0 went on, or exited 0 without scanning: a config-file error
  or a named config file that can't be read, an error in a file in an include
  directory, a value out of range, a set name over 63 characters, more than one
  set before Aerospike Database 5.2, an `-o` path that isn't a regular file,
  `--services-alternate` when the node has no `alternate-access-address`, and
  the removed options and config keys.
* `--cdt-fix-ordered-list-unique` writes only the list bin and keeps the TTL. A
  record that changed since it was read is left as it is and counts under "Fix
  failed". It also fixes lists that 2.4.0 skipped beside vector findings or a
  bin nested too deep.
* A password that starts with `env:`, `env-b64:`, `b64:`, `file:` or `secrets:`
  must be given as `b64:`. A TLS key password typed at the prompt is used as
  typed.
* TLS connections use TLS 1.3 by default, and a 2.x `--tls-cipher-suite` list
  doesn't limit it.
* Only the owner can read the report file. The Docker image runs as user
  65532, so writing to a mounted directory needs `docker run --user`.
* The checks add language blob findings, and count as Corrupted a list or map
  header that's cut short or claims more elements than its bytes can hold.

See [UPGRADING.md](https://github.com/aerospike/aerospike-tools-validation/blob/3.0.0/UPGRADING.md#upgrading-asvalidation-from-2x-to-30).

## New Features
* [TOOLS-4716] - (ASVALIDATION) The output file is now a findings report: one JSON line for each record with a finding, naming the record, each affected bin, its findings, and in a fix run each fix's result. It replaces the record dump, which held whole records and couldn't be restored. `--include-bin-data` adds each affected bin's stored bytes.
* [TOOLS-4727] - (ASVALIDATION) On a terminal, a progress bar shows the records checked, the rate and the time left, and the summary is a set of tables. When standard error is redirected, asvalidation writes a JSON status line about once a second and one JSON summary line at the end. Standard output carries only the report, with `-o -`.
* [TOOLS-3117] - (ASVALIDATION) Add `--max-records` and the `max-records` config key, to check about N records, in a validation or a fix run, with or without `--partition-list` or `--node-list`.
* [TOOLS-4736] - (ASVALIDATION) Find language-specific blobs: bins of particle types 7 to 12, which old Java, C#, Python, Ruby, PHP and Erlang clients serialized, and lists and maps that hold them. Add `--language-blob-fix`, which rewrites them as blobs with the same bytes.
* [TOOLS-4737] - (ASVALIDATION) Add `--fail-on-invalid-keys`, which exits with code 5 when a map key is one that Aerospike Database 7.1 and later refuse: anything but an integer, a string, or a blob of the generic blob type.
* [TOOLS-4747] - (ASVALIDATION) Add `--recheck FILE`, which reads the records a findings report names, by digest with batch reads, and checks and fixes them without a full scan. The summary adds `records_requested`, `records_not_found` and `records_changed`.
* [TOOLS-4743] - (ASVALIDATION) Add `--fail-on-skipped` and the `fail-on-skipped` config key, which stop the run, before a password is read or the cluster is reached, when a config file was skipped: a default file or a file in an include directory that can't be read, a file there that isn't a regular file, or a directory in one that can't be opened.

## Improvements
* [TOOLS-3117] - (ASVALIDATION) Scan by partition, in `--parallel` ranges, so `--max-records` caps the whole run and `--prefer-racks` applies. `--node-list` still scans node by node. `--records-per-second` is divided among the scans running at once.
* [TOOLS-4740] - (ASVALIDATION) Find duplicate map keys by sorting the keys. Scans of unordered maps of 50 to 500 keys are 5 to 50 times faster.
* [TOOLS-4728] - (ASVALIDATION) Accept `--prefer-racks`, `--tls-name` and `--tls-log-session-info`, and their config keys, which the documentation listed but 2.4.0 rejected.
* [TOOLS-4739] - (ASVALIDATION) Remove the options left over from asbackup: `-d`/`--directory`, `-F`/`--file-limit` and `-N`/`--nice`, and the `directory`, `file-limit`, `bandwidth` and `no-bins` config keys. `no-bins` made a run check nothing. Each now exits with code 1 and names its replacement.
* [TOOLS-4716] - (ASVALIDATION) Remove `-C`/`--compact` and the `compact` config key: the report holds bin values only with `--include-bin-data`, which base64-encodes them.
* [TOOLS-4727] - (ASVALIDATION) Remove `-m`/`--machine` and the `machine` config key. Redirect standard error to read the JSON status and summary lines.
* [TOOLS-4746] - (ASVALIDATION) Build with the Aerospike C client 8.0.0. TLS connections can use TLS 1.3, and do by default when the server allows it. A TLS name that matches only the certificate's common name logs a deprecation warning. `--services-alternate` now exits with code 1 when the node it connects to has no `alternate-access-address`; 2.4.0 used the node's standard address.
* [TOOLS-4749] - (ASVALIDATION) The packages use the operating system's OpenSSL and declare it as a dependency, instead of carrying a copy. OpenSSL security updates come from the OS vendor. With the host's OpenSSL in FIPS mode, TLS connections use its FIPS provider; log in with PKI there.
* [TOOLS-4825] - (ASVALIDATION) The rpm sets SHA-256 file digests itself, rather than relying on the build system's default, so it installs on a host in FIPS mode.
* [TOOLS-4805] - (ASVALIDATION) Each of asvalidation's own source files starts with a copyright line and an SPDX license identifier. Files from other projects keep their notices. The Apache 2.0 license is in `LICENSE`, which was `LICENSE-APACHE`.
* [TOOLS-4750] - (ASVALIDATION) `--password` and `--tls-keyfile-password`, and their config keys, take the password from an environment variable (`env:`, `env-b64:`), base64 (`b64:`), a file (`file:`) or the Aerospike Secret Agent (`secrets:`), as the other Aerospike tools do. Add `--sa-address`, `--sa-port`, `--sa-timeout` and `--sa-ca-file`, and a `[secret-agent]` config section. A password that starts with one of these prefixes must be given as `b64:`.
* [TOOLS-4799] - (ASVALIDATION) A password fetched from the Secret Agent is wiped from memory before it's freed: the agent's reply, the JSON library's copies, and asvalidation's own, including the copies of the password and the TLS key password it hands the Aerospike C client. Over TLS, OpenSSL wipes its decrypted copy too, which needs OpenSSL 3.0 or later; on RHEL 8, with OpenSSL 1.1.1, that copy isn't wiped. The C client's own copies, the hash of the password it logs in with and, with `--auth` EXTERNAL or EXTERNAL_INSECURE, the password itself, aren't wiped: asvalidation can't reach them.
* [TOOLS-4743] - (ASVALIDATION) Only the owner can read the report file. The Docker image runs as a user other than root. The Linux packages' binary is position independent, with full RELRO, stack protection and FORTIFY_SOURCE checks, on every distro, in asvalidation's own code and in the Aerospike C client's.
* [TOOLS-4826] - (ASVALIDATION) The Lua and mod-lua libraries inside the Aerospike C client have stack protection and FORTIFY_SOURCE checks too. The package build stops, and names the library, when any library that it compiles lacks them.
* [TOOLS-4743] - (ASVALIDATION) The license file in the packages names each Aerospike library built into the binary, and has the licenses of Lua and libyaml too. The deb packages declare every library they load, with the oldest version that works. They required only glibc 2.7, so a package could be installed on an older release than it was built for, where asvalidation can't start.
* [TOOLS-4743] - (ASVALIDATION) The packages have libyaml 0.2.7 built in, which includes the fix for CVE-2026-44842. The Aerospike C client uses libyaml to read the configuration file that `AEROSPIKE_CLIENT_CONFIG_URL` names, and already refused files nested deeply enough to be a problem.
* [TOOLS-4886] - (ASVALIDATION) asvalidation sends its own user agent to Aerospike Database 8.1 and later, `asvalidation-<version>` with the user it logs in as, so `show user-agents` in asadm can tell it from other C client applications. 2.4.0 sent the C client's name and version, and with a long user name logged a `user-agent-set failed` error over and over, since the server refuses a user agent of more than 63 bytes.
* [TOOLS-4738] - (ASVALIDATION) Test against Aerospike Database 4.9.0, 5.7.0, 6.4.0, 7.2.0, 8.0.0, 8.1.2 and 8.2.1, including over TLS 1.3 on 8.2.1, and add `make bench`, which compares the scan speed with a release.

## Bug Fixes
* [TOOLS-4743] - (ASVALIDATION) `-s` and the `set` config key take a comma-separated list of sets, as the documentation says. 2.4.0 looked for one set named by the whole list. A set name longer than 63 characters is now refused; it was cut short. More than one set needs Aerospike Database 5.2 or later.
* [TOOLS-4743] - (ASVALIDATION) `--cdt-fix-ordered-list-unique` could undo an update an application made since the record was read, and bring back a record deleted since. It now checks the record's generation, writes only the list bin, and keeps the TTL. A record that changed counts under "Fix failed".
* [TOOLS-4743] - (ASVALIDATION) `--cdt-fix-ordered-list-unique` now fixes a list that holds no vector bytes while other bins of the record hold vector findings, and a list beside a bin nested too deep. 2.4.0 skipped those fixes. Each fix writes the list bin alone, which the server checks without the record's other bins.
* [TOOLS-4743] - (ASVALIDATION) A string or blob in a list or map that claims a length near 4 GiB could be read past its end and crash the run. It's now reported as Corrupted.
* [TOOLS-4743] - (ASVALIDATION) A map with many double, list or map keys could hold up the run for minutes. Those keys are now sorted too, and the keys with a NaN inside, which can't be sorted, are compared for a bounded time.
* [TOOLS-4743] - (ASVALIDATION) Don't crash on a long TLS name in `--node-list`, or on a config file nested very deep, or hang on one with an unclosed array. Refuse numbers out of range in `-L` and the config file.
* [TOOLS-4743] - (ASVALIDATION) A config file named with `--config-file` or `[include]` that can't be read stops the run; it was passed over. A link to a file or a directory in an `[include]` directory is now followed, as aql does, and each is read once. A file there with an error now stops the run, as in aql 9.4.0; 2.4.0 skipped it, and kept the keys read before the error. The files there are read sorted by path, as asadm and aql read them, so the last to set a key wins on every machine; 2.4.0 read them in the file system's order. Files an editor or a package manager leaves there, such as `tls.conf~`, `tls.conf.rpmsave` and vim's swap files, aren't read.
* [TOOLS-4743] - (ASVALIDATION) `-r` no longer removes an output path that isn't a regular file, such as `/dev/null` when run as root.
* [TOOLS-4744] - (ASVALIDATION) A list or map bin holding a corrupt extension-type element or key could crash the scan. A list or map bin whose header is cut short is now reported as Corrupted; it was skipped.
* [TOOLS-4741] - (ASVALIDATION) A list or map whose header claims more elements than its bytes can hold is now reported as Corrupted. A map count of 2^31 or more wrapped, and the map was checked against the wrong number of elements.
* [TOOLS-4742] - (ASVALIDATION) Don't read one byte past the end of a list or map bin that ends in an empty string or blob.
* [TOOLS-4745] - (ASVALIDATION) A `--partition-list` that mixes partitions and digests is now checked for overlap with each digest's own partition. A valid list could be refused as overlapping, and an overlapping one accepted. The error now quotes the whole list, not only its first filter.
