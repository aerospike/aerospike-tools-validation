# Aerospike Validation Tool

This tool scans all records in a namespace and validates bins with Collection Data
Type (CDT) values (List and Map bins), optionally attempting to repair any damage detected.
Each record with a finding gets a line in the findings report (`-o`, required):
which bins have findings, what each finding is, and in a fix run, what the fix
did. Records without findings are left out.

It also finds map keys that Aerospike Database 7.1 and later refuse, list and
map bins nested deeper than 8.2 accepts (64 levels), and data that 8.2.1
refuses as a vector, so they can be dealt with before an upgrade, and blobs
that old clients serialized from language objects.

It supports Aerospike Database 5.7 and later. Version 3.0.0 is tested against
5.7.0, 6.4.0, 7.2.0, 8.0.0, 8.1.2 and 8.2.1. It also works with 4.9, which is
tested but not supported; there, `-s` takes a single set.

By default, no fixes are applied and the fix counts should report zero in
the summary printout.  Aerospike recommends first running the validation tool without the fix
option to assess the state of the namespace.

## Usage Criteria

The validation tool should be run on all namespaces that created or
modified record bins with **Ordered List** CDTs under a pre-4.6 server
release.  There exist edge cases in this scenario that could result in
some CDTs becoming corrupted: the validation tool is designed to
detect &mdash;and if possible correct&mdash; those bins.

### Before upgrading to Aerospike Database 7.1

Server 7.1 and later refuse a map key that isn't an integer, a string, or a blob
of the generic blob type. Earlier servers stored such keys. To find them, and
exit with code 5 if there are any:

    asvalidation -n NAMESPACE -o keys.ndjson --cdt-check-depth-only --fail-on-invalid-keys

No fix option changes a map key, so these need a change in the application.
[UPGRADING.md](UPGRADING.md#aerospike-database-71) lists the keys refused.

### Before upgrading to Aerospike Database 8.2 or 8.2.1

Server 8.2 rejects lists and maps nested deeper than 64 levels. Server 8.2.1
adds a vector type: a bin of particle type 16 must hold a valid vector, and a
list or map can't hold bytes with subtype 16. Earlier servers stored such data.
It survives the upgrade, but rewriting a record that holds it, or restoring the
record from a backup, fails afterwards.

Run asvalidation on every namespace before the upgrade, and again after it. A
depth-only pass is the fastest check before 8.2:

    asvalidation -n NAMESPACE -o deep.ndjson --cdt-check-depth-only --fail-on-cdt-depth

A vector-only pass is the fastest check before 8.2.1; add `--fail-on-cdt-depth`
to fail on lists and maps nested too deep as well:

    asvalidation -n NAMESPACE -o vectors.ndjson --vector-check-only --fail-on-vector

`--vector-fix` rewrites most vector findings as blobs with the same bytes, and a
record updated during the fix run is fixed by running it again. Vector bytes in
a map key or an ordered list, and lists and maps nested too deep, need a change
in the application.
[UPGRADING.md](UPGRADING.md) details what each release refuses, what fails
afterwards, the clients and UDFs affected, and the recommended procedure.

### Language-specific blobs

Old clients serialized language objects into blobs, and stored them with a
particle type for the language: Java 7, C# 8, Python 9, Ruby 10, PHP 11 and
Erlang 12. Deserializing such data is unsafe
([CVE-2023-36480](https://nvd.nist.gov/vuln/detail/cve-2023-36480)), and current
clients read it back as raw bytes: Java from 7.1.0, C# from 6.1.0 and Python
from 13.0.0. Aerospike Database 8.1.0 and later still store and return these
types, and count each request that touches one in the `deprecated_requests`
statistic.

The full check finds these bins, and lists and maps that hold such bytes.
`--language-blob-fix` rewrites them as blobs (type 4) with the same bytes. The
bytes are still the serialized object, so an application that reads them with a
client that still deserializes them gets bytes instead of an object. Run the fix
after those applications move to a current client, or convert the data first.

## Common options

A minimal set of options to run this tool. [Options](#options) lists them all.

|config|definition|
|------|---|
|--cdt-fix-ordered-list-unique|Fix ordered lists that were not stored in order, remove their duplicate elements, and remove padding from lists. Only the list bin is written, with a generation check, and the record's TTL is kept. Like any generation check, it can't tell a record that was deleted, expired or evicted, and written again since it was read, at the same generation. In an AP namespace, durable deletes rule that out for deletes only.|
|--no-cdt-check-map-keys | Skip the check for map keys that Aerospike Database 7.1 and later refuse.|
|--cdt-check-depth-only | Only check list/map nesting depth (and map keys, unless `--no-cdt-check-map-keys`), plus the vector checks. Records with vector findings go in the report, and the mode works with `--vector-fix` and `--fail-on-vector`. Faster; cannot be combined with `--cdt-fix-ordered-list-unique` or `--language-blob-fix`.|
|--fail-on-cdt-depth | Exit with code 3 if any list or map is nested deeper than 64 levels.|
|--vector-fix | Rewrite what server 8.2.1 refuses as a vector: a malformed type-16 bin as a blob with the same bytes, and bytes with subtype 16 in a list or map as subtype 4 (blob). Only those bins are written, with a generation check. Valid vector bins are left alone. Vector bytes in a map key or an ordered list are not changed and count as fix failed.|
|--vector-check-only | Only run the vector checks, and the depth check that shares their walk. Faster; cannot be combined with `--cdt-check-depth-only`, `--cdt-fix-ordered-list-unique` or `--language-blob-fix`.|
|--language-blob-fix | Rewrite language-specific blobs (particle types 7 to 12) as blobs with the same bytes: a bin as a blob, and bytes with type byte 7 to 12 in a list or map with type byte 4. Only those bins are written, with a generation check, in the same write as `--vector-fix`. Language blobs in a map key or an ordered list are not changed and count as fix failed. Cannot be combined with `--cdt-check-depth-only` or `--vector-check-only`, which skip the language blob check.|
|--fail-on-vector | Exit with code 4 if any bin is a malformed vector or a list or map holds vector bytes. With `--vector-fix`, only those left unfixed count. Exit code 3 from `--fail-on-cdt-depth` takes precedence.|
|--fail-on-invalid-keys | Exit with code 5 if any map key is one Aerospike Database 7.1 and later refuse: anything but an integer, a string, or a blob of the generic blob type. Run it before an upgrade to 7.1. Exit codes 3 and 4 take precedence. Cannot be combined with `--no-cdt-check-map-keys` or `--vector-check-only`, which skip the map key check.|
| -n | Namespace |
| -o | The findings report file, or `-` for stdout |
| `-Z` or `--usage` | Get a comprehensive list of options for tool |

## Descriptions of possible corruption reasons
|Reason|Description|Disposition|
|------|---|---|
|Has non-storage|The bin contains an infinite or wildcard element which is not allowed as storage.|This type of error is unfixable without your manual intervention.|
|Has duplicate keys|A map bin has duplicate key entries. A map whose list or map keys that hold a NaN are too many, or too long, to compare them all in a fraction of a second isn't checked in full, and a warning says so.|This type of error is unfixable without your manual intervention.|
|Corrupted|The bytes can't be read as a list or map, for example because the header is cut short or claims more elements than the bytes can hold.|This type of error is unfixable without your manual intervention.|
|Invalid Keys|A map in the bin, at any depth, has a key that Aerospike Database 7.1 and later refuse: anything but an integer, a string, or a blob of the generic blob type. Empty strings and empty generic blobs are accepted.|This type of error is unfixable without your manual intervention.|
|Order|The bin has elements out of order.|In a list, can be fixed by reordering it with the --cdt-fix-ordered-list-unique option. Not fixable in a map.|
|Padding|The bin has garbage bytes after the valid list or map.|In a list, can be fixed by truncating the extra bytes with the --cdt-fix-ordered-list-unique option. Not fixable in a map.|
|Rejected by server 8.2+|A list or map that holds elements or flags is nested deeper than 64 levels. An empty ordered list or map holds its order flags, so it counts here.|Not fixable by this tool. Reduce the nesting in the application before upgrading. The list fix skips such a bin, but the record's other bins are still fixed.|
|Only via empty lists/maps|Only empty lists or maps without flags are nested deeper than 64 levels. Server 8.2.0 accepts the record, but server 8.2.1+ rejects it and C client 7.6+ and UDFs cannot read it.|Not fixable by this tool. Reduce the nesting in the application.|
|Malformed vector|A bin of particle type 16 fails one of server 8.2.1's vector rules, counted under the first it fails: Short, Version, Element type, No dimensions, Too many dimensions, Size or Non-finite.|Can be fixed with `--vector-fix`, which rewrites the bin as a blob with the same bytes.|
|List/Map bins with vector bytes|A list element, map value or map key is bytes with subtype 16, found before the walk reaches a part nested deeper than 64 levels. Such a bin also counts under the depth lines. Server 8.2.1 refuses the bin even when the bytes form a valid vector.|Can be fixed with `--vector-fix`, which changes the subtype to 4 (blob), except in a map key or inside an ordered list.|
|Language blob|A bin of particle type 7 to 12, which an old client wrote from a serialized Java, C#, Python, Ruby, PHP or Erlang object. Counted per language. The full check only.|Can be fixed with `--language-blob-fix`, which rewrites the bin as a blob with the same bytes.|
|List/Map bins with language blobs|A list element, map value or map key is bytes with type byte 7 to 12, found before the walk reaches a part nested deeper than 64 levels. A language blob map key is also an Invalid Keys finding. The full check only.|Can be fixed with `--language-blob-fix`, which changes the type byte to 4 (blob), except in a map key or inside an ordered list.|

## asvalidation Modes
asvalidation can be run in the following modes. Records without findings are left out of the report. By default, no fixes are applied.

* "Validation" mode discovers problems and produces a report.
* "Fix" mode, triggered by the --cdt-fix-ordered-list-unique option, attempts to correct discovered problems where possible.
* Vector fix mode, triggered by the --vector-fix option, rewrites what server 8.2.1 refuses as a vector. It can be combined with either mode above. In fix mode, the list fixes of a record that holds vector findings wait for the vector fix, then run on the fixed values. While vector findings are left, with or without --vector-fix, a list that holds vector bytes itself isn't fixed. The fixes of the record's other lists still run, since each writes its bin alone. After a vector fix write fails for another reason, such as the record changing since it was read, every list fix of the record is skipped.
* Language blob fix mode, triggered by the --language-blob-fix option, rewrites language-specific blobs as blobs. It can be combined with the modes above, and with --vector-fix it writes both kinds of fix to a record at once. Language blobs left in a record don't hold back its list fixes.

You should probably run asvalidation first in validation mode to see the kinds of errors it discovers before running it in fix mode to fix them.

## Options

### Namespace data selection options

| Option | Default | Description|
|--------|---------|------------|
| `-n NAMESPACE` or `--namespace NAMESPACE` | - | Namespace to validate. **Mandatory.** |
| `-s SETS` or `--set SETS` | All sets | The sets to validate, as a comma-separated list. More than one set needs Aerospike Database 5.2 or later; on an earlier server the run exits with code 1. A set name longer than 63 characters exits with code 1. |
| `-B  BIN1,BIN2,...` or `--bin-list BIN1,BIN2,...` | All bins | The bins to validate. |
| `--recheck FILE` | - | Read the records a findings report names, by digest, instead of scanning; `-` reads the report from standard input. See [Rechecking a report](#rechecking-a-report). Cannot be combined with `-s`, `-X`, `-l`, `-B`, `--max-records` or `--prefer-racks`. From a config file, `set`, `max-records` and `prefer-racks` are passed over, and `node-list` or `bin_list` stops the run with exit code 1. |
| `--max-records N` | All records | Check at most about `N` records in all, to sample the data before a full run. The cap is divided among the scans, then among the nodes, so a run can check fewer. Works with `-X`, `-l` and the fix options; a fix run fixes only the records it checks. |

### Partition scanning validation options

#### Partition list

| Option | Default |
|--------|---------|
|`-X, --partition-list LIST`| Not used. |

Scan a list of partition filters. Partition filters can be ranges, individual partitions, or records after a specific digest within a single partition.

This option is mutually exclusive with `--node-list`.

Default number of partitions to scan: 0 to 4095: all partitions.

- `LIST` format: `FILTER1,FILTER2,...`
- `FILTER` format: `BEGIN-PARTITION[-PARTITION-COUNT]|DIGEST`
  - `BEGIN-PARTITION`: 0 to 4095.
  - Either the optional `PARTITION-COUNT`: 1 to 4096. Default: 1
  - Or the optional `DIGEST`: Base64-encoded string of desired digest to start at in specified partition.

> [!NOTE]
> A single range is split into up to `--parallel` ranges, as the whole
> namespace is. A single digest filter is one scan. With several filters, each
> is one scan, so `--parallel` runs at most that many at once.

**Examples**

`-X 361`
- Validate only partition 361

`-X 361,529,841`
- Validate partitions 361, 529, and 841

`-X 361-10`
- Validate 10 partitions, starting with 361 and including 370.

`-X VSmeSvxNRqr46NbOqiy9gy5LTIc=`
- Validate all records after the digest `VSmeSvxNRqr46NbOqiy9gy5LTIc=` in its partition (which in this case is partition 2389)

`-X 0-1000,2222,EjRWeJq83vEjRRI0VniavN7xI0U=`

- Validate partitions 0 to 999 (1000 partitions starting from 0)
- Then validate partition 2222
- Then validate all records after the digest `EjRWeJq83vEjRRI0VniavN7xI0U=` in its partition

### Connection options

| Option                                                             | Default          | Description                                                                                                                                                                                                                                                                                                                                                                                                                          |
|--------------------------------------------------------------------|------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `-h HOST1:TLSNAME1:PORT1,...` or `--host HOST1:TLSNAME1:PORT1,...` | 127.0.0.1        | The host that acts as the entry point to the cluster. Any nodes in the cluster can be specified. The remaining nodes are discovered automatically.                                                                                                                                                                                                                                                                       |
| `-p PORT` or `--port PORT`                                         | 3000             | Port to connect to.                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `-U USER` or `--user USER`                                         | -                | User name with read permission, and write permission for a fix run. **Mandatory if the server has security enabled.**                                                                                                                                                                                                                                                                                                                                                    |
| `-P PASSWORD` or `--password`                                      | -                | Password to authenticate the given user. The first form gives the password, or [where to get it from](#passwords). The second form prompts for it.                                                                                                                                                                                                                                                                                           |
| `-A` or `--auth`                                                   | INTERNAL         | The authentication mode: INTERNAL, EXTERNAL (for LDAP), EXTERNAL_INSECURE or PKI. PKI logs in with the client certificate from `--tls-certfile` and `--tls-keyfile`, without `-U` and `-P`.                                                                                                                                                                                                                                      |
| `-w N` or `--parallel N`                                           | 1, or 10 with `-l` | How many scans run at once, up to 100. Without `-l`, the namespace's partitions, or a single `-X` range, are split into `N` ranges, and each range is scanned from every node at once, so each node serves `N` scans. With several `-X` filters, each filter is one scan. With `-l`, the number of listed nodes scanned at once. `--records-per-second` is divided among the scans, so no server returns more than it. The client's thread pool has 32 threads per scan, up to 256, and each scan takes a thread per node, so at most 256 divided by the number of nodes run at once: every scan up to 8 on 32 nodes, and fewer past that, with a warning. With `--recheck`, the number of batches read at once. |
| `-l HOST1:[TLSNAME1:]PORT1,...` or `--node-list HOST1:[TLSNAME1:]PORT1,...` | -       | Validate the given cluster nodes only, instead of `-h` and `-p`, which it can't be combined with. Mutually exclusive with [`--partition-list`](#partition-list). |
| `--tls-enable`                                                     | disabled         | Indicates a TLS connection should be used. |
| `-S` or `--services-alternate`                                     | false            | Connect to each node's [`alternate-access-address`](https://aerospike.com/docs/server/reference/configuration?context=all&version=7#network__alternate-access-address). Every node must have one, or asvalidation exits with code 1. |
| `--prefer-racks RACKID1,...`                                       | disabled         | A comma-separated list of rack IDs to read from, in order of preference: each partition is read from a node on the first listed rack that holds it, and from another node if none does. This limits cross-datacenter traffic. Cannot be combined with `-l`, which scans the nodes it names. |

asvalidation tells each server which client it is, from Aerospike Database 8.1
on: `asvalidation-3.0.0` with the user name from `-U`, or `unknown` when there is
none, as with PKI. `show user-agents` in asadm lists it while asvalidation is
connected. A long user name is cut there, so that the server accepts it; the
login isn't affected.

### Output options

| Option | Default | Description|
|--------|---------|------------|
| `-o PATH` or `--output-file PATH` | - | The file the findings report goes to. Only its owner can read it. `-` means `stdout`. A path that's there must be a regular file, not a link or a device. **Mandatory.** See [Findings report](#findings-report). |
| `--include-bin-data` | disabled | Add each reported bin's stored bytes, as read before any fix, to the report, base64-encoded. |
| `-r` or `--remove-files` | - | Remove an existing output file. By default, `asvalidation` refuses to overwrite one. |

`-d`/`--directory`, `-F`/`--file-limit` and `-N`/`--nice` were removed in
asvalidation 3.0, and so were the `directory`, `file-limit`, `bandwidth` and
`no-bins` keys of the `asvalidation` config section. Passing one of these
options, or reading a config file that sets one of these keys, exits with
code 1. Write the output to one file with `-o`. To limit the load, use
`--records-per-second`, which caps the records each server returns, or a lower
`--parallel`. `-C`/`--compact` and the `compact` key were removed too: the
report holds bin values only with `--include-bin-data`, which base64-encodes
them. So were `-m`/`--machine` and the `machine` key: redirect standard error
to read the status and summary as JSON lines.

### TLS options

`--tls-enable` needs `--tls-cafile` or `--tls-capath`: without either, no server
certificate is trusted and the connection fails.

TLS uses the operating system's OpenSSL, so its security updates, its settings
in `openssl.cnf` and its FIPS mode apply. With the host's OpenSSL in FIPS mode,
log in with `--auth PKI`: the password modes hash the password outside OpenSSL.

| Option | Default | Description|
|--------|---------|------------|
| `--tls-cafile=TLS_CAFILE` | | Path to a trusted CA certificate file. |
| `--tls-capath=TLS_CAPATH` | | Path to a directory of trusted CA certificates. |
| `--tls-name=TLS_NAME` | | The TLS name of each host in `--host` that doesn't give one (`HOST:TLS_NAME:PORT`), which the server's certificate must match in a subject alternative name (SAN). A match on only the certificate's common name (CN) is deprecated, and logs a warning. With the recommended cluster name match setup, it's the cluster name.|
| `--tls-protocols=TLS_PROTOCOLS` | `-all +TLSv1.2 +TLSv1.3` | The TLS versions to use: `TLSv1`, `TLSv1.1`, `TLSv1.2`, `TLSv1.3` or `all`, each with an optional `+` or `-`, separated by spaces or commas. `TLSv1` and `TLSv1.1` are deprecated. |
| `--tls-cipher-suite=TLS_CIPHER_SUITE` | | The ciphers to use, separated by colons: TLS 1.2 ciphers in OpenSSL's [cipher list format](https://docs.openssl.org/3.0/man1/openssl-ciphers/#cipher-list-format), and TLS 1.3 suites by name, such as `TLS_AES_256_GCM_SHA384`. If it names no TLS 1.3 suite, TLS 1.3 connections use OpenSSL's default suites, and a warning says so; `--tls-protocols=TLSv1.2` turns TLS 1.3 off. If it names only TLS 1.3 suites, set `--tls-protocols=TLSv1.3` too. |
| `--tls-keyfile=TLS_KEYFILE` | | Path to the key for mutual authentication (if Aerospike cluster supports it). |
| `--tls-keyfile-password=TLS_KEYFILE_PASSWORD` | | Password to load protected TLS-keyfile, or [where to get it from](#passwords). User will be prompted on command line if `--tls-keyfile-password` specified and no password is given. If nothing is typed, or there's no terminal, a key that isn't encrypted is loaded without a password, as in 2.4, and an encrypted one stops the run with exit code 1. So does a key file that can't be read, or that isn't a regular file. |
| `--tls-certfile=TLS_CERTFILE` | | Path to the chain file for mutual authentication (if Aerospike Cluster supports it). |
| `--tls-cert-blacklist <path>` | | Path to a certificate blocklist file. The file should contain one line for each blocklisted certificate. Each line starts with the certificate serial number expressed in hex. Each entry may optionally specify the issuer name of the certificate (serial numbers are only required to be unique per issuer). Example: `867EC87482B2 /C=US/ST=CA/O=Acme/OU=Engineering/CN=TestChainCA` |
| `--tls-crl-check` | | Enable CRL checking for leaf certificate. An error occurs if a valid CRL files cannot be found in `TLS_CAPATH`. |
| `--tls-crl-checkall` | | Enable CRL checking for entire certificate chain. An error occurs if a valid CRL files cannot be found in `TLS_CAPATH`. |
| `--tls-log-session-info` | | Enable logging session information for each TLS connection. |

`TLS_NAME` is only used when connecting with a secure TLS enabled server.

### Passwords

`--password` and `--tls-keyfile-password`, and their keys in a config file, take
a password in any of these forms:

| Form | The password is |
|------|-----------------|
| `env:VAR` | The value of the environment variable `VAR`. |
| `env-b64:VAR` | The same, decoded from base64. |
| `b64:BASE64` | `BASE64`, decoded. |
| `file:PATH` | The contents of the file, without the line end at its end. For `--tls-keyfile-password`, its first line. |
| `secrets:RESOURCE:KEY` or `secrets:KEY` | Fetched from the [Aerospike Secret Agent](https://aerospike.com/docs/tools/secret-agent). |
| Anything else | As given. |

Other users of the host can see what's on the command line, so there, use
`env:`, `env-b64:`, `file:` or `secrets:`. A password that itself starts with one
of these prefixes must be given as `b64:`, or typed at the prompt.

`--password` takes at most 63 bytes, and `--tls-keyfile-password` at most 1024.
A longer one stops the run with exit code 1.

What's found is used as it is: a secret whose value is `env:VAR` is that text. If
a password can't be found, or is empty or holds a NUL byte, `asvalidation` exits
with code 1 and names where it looked, never the password.

These options say how to reach the Secret Agent:

| Option | Default | Description|
|--------|---------|------------|
| `--sa-address=HOST[:PORT]` | 127.0.0.1 | Its host name or IP address. An IPv6 address with a port goes in brackets: `[::1]:3005`. |
| `--sa-port=PORT` | 3005 | Its port, over one in `--sa-address`. |
| `--sa-timeout=MS` | 1000 | How long to wait for it to connect, and then for each step, in milliseconds. |
| `--sa-ca-file=PATH` | | The file with the CA certificate to check its certificate with, which must name the host in `--sa-address`. Connects with TLS; without it, the password crosses the network unencrypted. |

### Other options

| Option | Default | Description|
|--------|---------|------------|
| `-v` or `--verbose` | disabled | Write diagnostic log lines to standard error, such as each scan's start and end and each refused fix. |
| `-L RPS` or `--records-per-second RPS` | 0 | Limit the records per second (RPS) that each server returns, divided among the scans running at once. With `--recheck`, the records read from the whole cluster, divided among the jobs running at once. If `RPS` is zero (the default), a records-per-second limit is not applied. |
| `-V` or `--version` | - | Print the version information. |
| `-Z` or `--usage` | - | Print the options. |

### Configuration File Options
| Option | Default | Description|
|--------|---------|------------|
| --no-config-file | disabled | Do not read any config file. |
| --instance NAME | - | Read the sections of this instance. With instance `a`, `[cluster_a]` is read in place of `[cluster]`, which isn't read even in a file without `[cluster_a]`, and `[asvalidation_a]` and `[secret-agent_a]` in place of `[asvalidation]` and `[secret-agent]` when the file has them. |
| --config-file PATH | - | Read this file after default configuration file. |
| --only-config-file PATH | - | Read only this configuration file. |
| --fail-on-skipped | disabled | Stop, before a password is read or asvalidation connects, when a config file was skipped: a default file, or one in an include directory, that couldn't be read, one in an include directory that isn't a regular file, or a directory in one that can't be opened. |

Default configuration files are read from the following files in the given order:
* /etc/aerospike/astools.conf
* ~/.aerospike/astools.conf

Options on the command line override them. These keys are read; except where
noted, each is named for its option and does the same:

| Section | Keys |
|---------|------|
| `[cluster]` | `host`, `port`, `user`, `password`, `auth`, `services-alternate`, `tls-enable`, `tls-name`, `tls-cafile`, `tls-capath`, `tls-protocols`, `tls-cipher-suite`, `tls-keyfile`, `tls-keyfile-password`, `tls-certfile`, `tls-cert-blacklist`, `tls-crl-check`, `tls-crl-check-all` (for `--tls-crl-checkall`), `tls-log-session-info` |
| `[asvalidation]` | `namespace`, `set`, `bin_list` (for `--bin-list`), `output-file`, `include-bin-data`, `max-records`, `fail-on-skipped`, `records-per-second`, `parallel`, `node-list`, `prefer-racks` |
| `[secret-agent]` | `sa-address`, `sa-port`, `sa-timeout`, `sa-ca-file` (also spelled `sa-cafile`, as asbackup does; `sa-ca-file` wins) |
| `[include]` | `file`, `directory` |

The other options, among them `--recheck`, `--partition-list`, `--remove-files`
and the check, fix and other `--fail-on` options, are for the command line
only. A key that isn't listed stops the run with exit code 1, and so does any
other error in a config file that is read, and a file named with
`--config-file`, `--only-config-file` or `[include]`'s `file` that can't be
read. A default file that's there but can't be read gets a warning, and is
skipped. That includes a file in a directory the user can't search, as with
`su`, which keeps `HOME`.

Files in an `[include]` `directory`, and in the directories in it, are read in
the order of their paths, sorted byte by byte as asadm and aql read them: where
two set the same key, the one whose path sorts last wins. A link is followed,
to a file or to a directory, as in aql, and each file and directory is read
once, so a loop of links ends. A link to a directory sorts as the directory
does. A run reads at most 1,000 files and 1,000 directories this way, and a
directory there may hold at most 1,000 entries: past any of these, it stops. A
file there with an error stops the run, as aql 9.4.0 does. A file there that
can't be read, a FIFO, socket or device, and a directory in it that can't be
opened are skipped; a link to `/dev/null` is passed over. Files an editor or a package manager leaves there
aren't read: vim's swap files (`.NAME.swp`), emacs' `.#NAME` and `#NAME#`, and
names that end with `~`, `.rpmsave`, `.rpmnew`, `.rpmorig`, `.dpkg-old`,
`.dpkg-new` or `.dpkg-dist`.

`[include]`s nest at most three deep: a file reached through a fourth stops the
run with exit code 1 (`include max recursion level 4`).

After a file was skipped, a `secrets:` password isn't fetched, because the
agent's settings could have been in it, and asvalidation goes on without the
file's other settings: without TLS, if they were in it. `--fail-on-skipped`, or
`fail-on-skipped = true` in `[asvalidation]`, stops the run then instead, before
a password is read or the cluster is reached. A file that must load can also be
named with `[include]`'s `file`.

An instance section, such as `[secret-agent_dc2]` with `--instance dc2`,
replaces its default section in the same file. So repeat `sa-ca-file` in it to
keep TLS to the agent.

## Output

Moving scripts from asvalidation 2.x? [UPGRADING.md](UPGRADING.md#upgrading-asvalidation-from-2x-to-30)
maps the 2.x output and options to these.

Standard output carries only the findings report, and only with `-o -`.
Progress and the summary go to standard error, which starts with a banner line
naming what the run checks and where the report goes. On a terminal, a
progress bar follows, then the summary tables:

```
> asvalidation -n test -o report.ndjson

validation of 127.0.0.1 (namespace: test, set: [all], bins: [all]) to report.ndjson
Scanning [████████████████████████████████████████] 1000/1000 (100%) 842 rec/s

Found 7 records with findings on 3 nodes, 2692 bytes written

CDT mode: validate
CDT    Total  Unfixable  Need fix  Fixed  Fix failed  Fix skipped  Order  Padding  Has duplicate keys  Has non-storage  Invalid Keys  Corrupted
Lists     40          1         3      0           0            0      2        1                   -                0             1          0
Maps      15          2         0      0           0            0      0        0                   1                0             1          0

Nested deeper than 64 levels: 1 rejected by server 8.2+, 0 only via empty lists/maps. Deepest: more than 64 levels.

Vector mode: validate
Vector bins  Valid  Malformed  Fixed  Fix failed  List/Map bins with vector bytes  Fixed  Fix failed
          3      2          1      0           0                                1      0           0
Malformed: Short 0, Version 0, Element type 0, No dimensions 0, Too many dimensions 0, Size 1, Non-finite 0

Language blob mode: validate
Language blob bins  Fixed  Fix failed  List/Map bins with language blobs  Fixed  Fix failed
                 1      0           0                                  0      0           0
Language blob bins: Java 1, C# 0, Python 0, Ruby 0, PHP 0, Erlang 0
```

* While the scan runs, the bar shows the records checked, the percent of the
  records expected, the rate, and the time left. The records expected come from
  the servers' object counts: the namespace's, or the listed sets' with `-s`, the
  listed nodes' with `-l`, the share of the partitions with `-X`, and at most
  `--max-records`. With `--recheck`, they are the records the report names.
* Records with findings are the report's lines. The CDT counts are per bin,
  and the counts under a heading needn't add up: a list can be both out of
  order and padded. "Fix skipped" counts the bins whose list fix was skipped,
  for any reason.
* The depth counts are per bin. A run with `--cdt-fix-ordered-list-unique` adds
  the list/map fixes skipped because the bin is nested too deep, and "List fixes skipped for vector
  findings": list fixes not applied because the list still holds something
  server 8.2.1 refuses as a vector, or the record's vector fix failed.
* A malformed vector bin counts under the first rule it fails.
* Without the map key check (`--no-cdt-check-map-keys`, `--vector-check-only`)
  there is no Invalid Keys column, and `--cdt-check-depth-only` and
  `--vector-check-only` leave out the language blob section.
* When a `--fail-on` option sets the exit code, a last line says why.

When standard error isn't a terminal, the banner is followed by a JSON status
line about once a second, and one JSON summary line at the end:

```
validation of 127.0.0.1 (namespace: test, set: [all], bins: [all]) to report.ndjson
{"version":1,"type":"status","ts":"2026-12-08T22:12:30Z","percent_complete":42,"records_scanned":420,"records_total":1000,"records_per_second":842,"records_with_findings":2,"output_bytes":713,"eta_seconds":1}
{"version":1,"type":"summary","ts":"2026-12-08T22:12:40Z","mode":"validate","records_scanned":1000,"records_with_findings":7,"node_count":3,"output_bytes":2692,"lists":{"total":40,"unfixable":1,"need_fix":3,"fixed":0,"fix_failed":0,"fix_skipped":0,"reasons":{"Order":2,"Padding":1,"Has non-storage":0,"Invalid Keys":1,"Corrupted":0}},"maps":{"total":15,"unfixable":2,"need_fix":0,"fixed":0,"fix_failed":0,"fix_skipped":0,"reasons":{"Order":0,"Padding":0,"Has duplicate keys":1,"Has non-storage":0,"Invalid Keys":1,"Corrupted":0}},"depth":{"rejected_by_server":1,"only_via_empty":0,"deepest":65,"fix_skipped":0},"vectors":{"mode":"validate","bins":3,"valid":2,"malformed":1,"reasons":{"Short":0,"Version":0,"Element type":0,"No dimensions":0,"Too many dimensions":0,"Size":1,"Non-finite":0},"fixed":0,"fix_failed":0,"cdt_bins":1,"cdt_fixed":0,"cdt_fix_failed":0,"list_fixes_skipped":0},"language_blobs":{"mode":"validate","bins":1,"reasons":{"Java":1,"C#":0,"Python":0,"Ruby":0,"PHP":0,"Erlang":0},"fixed":0,"fix_failed":0,"cdt_bins":0,"cdt_fixed":0,"cdt_fix_failed":0}}
```

The status line's fields:

| Field | Content |
|-------|---------|
| `version`, `type`, `ts` | 1, `status`, and the UTC time, ISO 8601. |
| `percent_complete` | 0 to 100, of the records expected. It stays at 99 until the scan ends, since the count is an estimate. |
| `records_scanned` | Records checked so far. |
| `records_total` | Records expected. Left out when unknown. |
| `records_per_second` | The rate over the last second. |
| `records_with_findings`, `output_bytes` | Report lines and bytes written so far. |
| `eta_seconds` | Time left. Left out when unknown. |

The summary line has the counts the tables show, and `node_count`, the nodes
scanned. `mode` is `fix` if any fix option is set, and `vectors` and
`language_blobs` each have their fix option's mode. Each `reasons` object has
a count for each label of the [findings report](#findings-report), so the
report's findings add up to them. `lists` has no "Has duplicate keys", the
map key check leaves out "Invalid Keys" when it doesn't run, and so do
`--cdt-check-depth-only` and `--vector-check-only` with `language_blobs`.
`deepest` is in levels, and a value of 65 means deeper than 64.

To read the summary in a script:

    asvalidation -n test -o report.ndjson 2> status.ndjson
    grep '^{' status.ndjson | jq 'select(.type == "summary") | .vectors.malformed + .vectors.cdt_bins'

Error lines, and with `-v` the diagnostic log lines, go to standard error as
timestamped text in both forms. Messages about config files, which come before
the banner, have no timestamp. A script that reads standard error skips the
lines that aren't JSON objects.

Exit codes: 0 when the run completed, 1 on errors (including a scan that
stopped before checking every record), 3 with `--fail-on-cdt-depth` when any
list or map is nested too deep, and 4 with `--fail-on-vector` when any bin is a
malformed vector or a list or map holds vector bytes. With `--vector-fix`, code
4 counts only those the fix left behind, so it also catches a fix run whose
writes fail, such as one by a user without write permission; without
`--fail-on-vector`, that run exits with code 0. With `--fail-on-invalid-keys`,
code 5 when any map key is one Aerospike Database 7.1 and later refuse. Code 3
takes precedence over 4, and 4 over 5.

[Descriptions of possible corruption reasons](#descriptions-of-possible-corruption-reasons)
says what each reason means and whether it can be fixed.

## Findings report

`-o` writes the findings report: one JSON object per line (NDJSON) for each
record with at least one finding, and nothing else. A run without findings
writes an empty report. A line names the record and each of its bins with
findings:

```json
{"version":1,"detected_at":"2026-12-08T22:12:28Z","namespace":"test","set":"users","partition":653,"digest":"8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81","user_key":{"type":"string","value":"user-42"},"generation":7,"bins":[{"name":"tags","type":"list","particle_type":20,"size":7,"findings":[{"label":"Order","fixable":true}]}]}
```

| Field | Content |
|-------|---------|
| `version` | The format version, 1. |
| `detected_at` | The UTC time the record was checked. |
| `namespace`, `set` | `set` is there only when the record has one. |
| `set_b64` | There only when the set name isn't UTF-8, which the server allows: the name's bytes, in base64. `set` then has U+FFFD for each byte that isn't UTF-8, and `--recheck` reads the set from `set_b64`. |
| `partition` | The partition ID, 0 to 4095. |
| `digest` | 40 lowercase hex characters, the form `debug-record-meta` takes as `keyd=`. |
| `user_key` | There only when the record stores its key: `type` (`integer`, `float`, `string` or `bytes`) and `value`. Bytes are base64. A float JSON can't hold, an infinity or a NaN, has `"value":null`. |
| `generation` | The generation as read, before any fix. |
| `bins` | An object for each bin with findings: `name`, `type` (`list`, `map`, `vector` or `language_blob`), `particle_type`, `size` (of the stored bytes) and `findings`. |

Each finding has a `label`, the summary line it counts under, and `fixable`,
whether a fix option covers it in that bin, whether or not the run uses that
option. In a fix run, a finding also has `fix`, `fixed`, `failed` or `skipped`,
whenever the summary counts a fix result for it, so the report's results add up
to the summary's Fixed, Fix failed and Fix skipped. That includes some findings
with `fixable` false: vector bytes or a language blob in an ordered list or a
map key, which the fix counts as failed, and a map's Order or Padding, when the
vector fix rewrote the map or the list fix skipped it.

A failed or skipped fix has a `reason`:

| `fix` | `reason` |
|-------|----------|
| `failed` | `record changed since it was read` |
| `failed` | `error <code>: <message>`, from the server or the client |
| `failed` | `the bytes are a map key or in an ordered list, or the bin is nested too deep or corrupted` |
| `failed` | `the bytes could not be retyped` |
| `skipped` | `bin is nested too deep` |
| `skipped` | `bin has an invalid map key` |
| `skipped` | `bin is corrupted` |
| `skipped` | `vector findings left in the record` |
| `skipped` | `the record's vector or language blob fix failed` |

| Label | Fixed by |
|-------|----------|
| `Order`, `Padding` | `--cdt-fix-ordered-list-unique`, lists only |
| `Has duplicate keys`, `Has non-storage`, `Invalid Keys`, `Corrupted` | none |
| `Rejected by server 8.2+`, `Only via empty lists/maps` | none |
| `Malformed vector: <rule>`, for the first rule the vector fails | `--vector-fix` |
| `List/Map bins with vector bytes` | `--vector-fix`, unless a vector is a map key or in an ordered list, or the bin is nested too deep or corrupted |
| `Language blob: <language>`: Java, C#, Python, Ruby, PHP or Erlang | `--language-blob-fix` |
| `List/Map bins with language blobs` | `--language-blob-fix`, unless a language blob is a map key or in an ordered list, or the bin is nested too deep or corrupted |

`--include-bin-data` adds `data` to each bin: its stored bytes as read, before
any fix, base64-encoded. Bins without findings aren't written, and without the
option the report holds no bin values. A bin can hold up to 8 MiB, so a line
can exceed 11 MiB.

To count the findings by label, and to list the records with a finding no fix
covers:

    jq -r '.bins[].findings[].label' report.ndjson | sort | uniq -c
    jq -r 'select(any(.bins[].findings[]; .fixable == false)) | .digest' report.ndjson

### Rechecking a report

A full validation reads every record. Once it has found the flagged records,
`--recheck FILE` reads just those again, by the digests in a findings report,
with batch reads instead of a scan. It checks them, and with fix options fixes
them, as a scan would, and writes a report and summary in the same formats. So
you can fix the flagged records, confirm that the fixes held, and retry what
didn't fix, each in about the time it takes to read those records:

    asvalidation -n test -o report.ndjson
    asvalidation -n test --recheck report.ndjson --vector-fix -o fix.ndjson
    asvalidation -n test --recheck fix.ndjson -o verify.ndjson

The last report holds the records that still have findings, so an empty one
means every fix held. To pick which records to recheck, filter the report with
`jq` and pass it on standard input:

    jq -c 'select(any(.bins[].findings[]; .fix == "failed" or .fix == "skipped"))' fix.ndjson |
        asvalidation -n test --recheck - --vector-fix -o retry.ndjson

* Each line must be a report line of the namespace given with `-n`; it needs
  only `version`, `namespace` and `digest`, and blank lines are skipped. A line
  that isn't one stops the run with exit code 1 before anything is read. A record
  named twice is read once, and its first line's set, generation and user key
  are the ones used.
* Each job reads 1,000 records, 100 at a time, so a job holds at most 100
  records at once. `--parallel` sets how many jobs run at once, and
  `--records-per-second` limits the records read from the whole cluster, not
  from each server as in a scan.
* A record that can't be read, as when a node times out or the server refuses
  the read, doesn't hold back the others. Once they're checked, the run exits
  with code 1, and the log names the first such record's digest. The server
  refuses to read a record named with another set than its own. Servers before
  6.0 then refuse the whole batch it's in, from that node.
* A report of more than 17,895,697 lines stops the run with exit code 1. Split
  it, for example with `split -l 10000000`, and recheck each part.
* The report repeats each record's set and user key from the line it was named
  on, since a batch read doesn't return the user key. A user key that isn't the
  one the record's digest was made from, as on an edited line, is dropped, and
  so is an integer key whose number isn't a 64-bit integer: `jq` before 1.7
  prints an integer key past 2^53 as a double, such as `9.223372036854776e18`.
  The digest picks the record either way. Use `jq` 1.7 or later to keep integer
  keys exact. An integer key that isn't a number is a bad line.
* A report with no lines, such as the input of a pipeline that failed before it
  wrote anything, reads no records: the run logs a warning and exits with
  code 0.
* The summary adds `records_requested`, the report's records, each digest
  once; `records_not_found`, those deleted or expired since; and
  `records_changed`, those read at a generation other than the report's, such
  as the records a fix run wrote. The terminal shows them on the first line.
* A recheck finds only the records in the report. Records written since, or
  flagged by a check the earlier run skipped, need a full validation, so run
  one periodically, and recheck in between.

Fixes are applied to the server and fix failed can be due to (but not limited to) the server version not supporting the operations used in the fix algorithm or network error.

Fixes can run while applications write. Each write checks the generation the
record was read at, so a record updated or deleted since then is left as it is.
Its finding counts under "Fix failed", with the reason "record changed since it
was read" in the report. Run the fix again to fix it.

## Docker image

The `aerospike-asvalidation` image names the tool on the command line, and
with no arguments prints how to run it:

    docker run --rm <image> asvalidation --usage
    docker run --rm <image> asvalidation -h <host> -n <namespace> -o -

The image runs as user 65532, not root. To write a report to a mounted
directory, or read a key file only you can read, run it as yourself:

    docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/out" <image> \
        asvalidation -h <host> -n <namespace> -o /out/report.ndjson

The same goes for config files: `/root/.aerospike/astools.conf` isn't read, and
an `/etc/aerospike/astools.conf` only root can read is skipped with a warning.
Mount config files readable by the user the container runs as, and name one
outside `/etc/aerospike` with `--config-file`.

## Building

Building the validation tools requires the source code of the Aerospike C client. Please clone it from GitHub.

    git clone https://github.com/aerospike/aerospike-client-c

The client and the validation tools link the system's OpenSSL, so install its
development package first, with those of libyaml and zlib: `libssl-dev`,
`libyaml-dev` and `zlib1g-dev` on Debian and Ubuntu; `openssl-devel`,
`libyaml-devel` and `zlib-devel` on RHEL and Amazon Linux.

Then build the client.

    cd aerospike-client-c
    git checkout 8.0.0
    git submodule update --init --recursive
    make
    cd ..

Then set the `CLIENTREPO` environment variable to point to the `aerospike-client-c` directory. The validation tools build process uses that variable to find the client code.

    export CLIENTREPO=$(pwd)/aerospike-client-c

Now clone the source code of the Aerospike validation tools from GitHub.

    git clone https://github.com/aerospike/aerospike-tools-validation

Then build the validation tools and generate the Doxygen documentation, which
needs `doxygen`.

    cd aerospike-tools-validation
    git submodule update --init
    make
    make docs

This provides `asvalidation` binary in the `bin` subdirectory -- as well as the Doxygen HTML documentation in `docs`. Open `docs/index.html` to access the generated documentation.

To run the unit tests (no server needed):

    make test

To run the end-to-end tests (needs Docker, python3, openssl and xxd), which start
Aerospike 4.9.0, 5.7.0, 6.4.0, 7.2.0, 8.0.0, 8.1.2 and 8.2.1 containers for the
depth and vector checks, and check TLS 1.2 and 1.3 connections, and each source
of passwords with a Secret Agent container, on 8.2.1. 8.2.1 runs from the
Enterprise image, since no CE image of 8.2.1 is published yet, as a single node
on its bundled evaluation feature key. The other servers run from the CE images;
the 4.9 and 5.7 images are amd64 only, so an arm64 host runs them emulated.

    make e2e

Test against the newest patch release of each of those lines, and the newest
minor release of 8.1 and 8.2. To see which pinned images in test/e2e/lib.sh
have a newer release on Docker Hub, run:

    make e2e-images

To move those pins to the newer releases, run
`python3 test/e2e/check_images.py --update`, then `make e2e`. The e2e server
images workflow runs the check on the 1st of each month and opens a GitHub
issue when a pin is behind. 4.9, 5.7 and 6.4 get no new releases, so they
aren't checked.

To check that an el9 rpm installs and works on a RHEL 9 container's OpenSSL in
FIPS mode, with PKI logins over TLS to 8.2.1 (needs Docker, python3 and openssl):

    make e2e-fips RPM=aerospike-asvalidation-3.0.0-1.el9.x86_64.rpm

It forces FIPS mode with `OPENSSL_FORCE_FIPS_MODE=1`, not with a kernel in FIPS
mode. The rpm must be for Docker's architecture.

To compare this tree's scan speed with a release's (needs Docker and python3):

    make bench BENCH_ARGS="-b 2.4.0"

It builds the release from that git tag, starts Aerospike CE 8.1, and loads
valid records of six shapes: scalar bins, lists, unordered maps of 50 and 500
string keys, key-ordered maps of 500, and lists beside maps. It then validates
each set with the release, with this tree, and with this tree's
`--cdt-check-depth-only`, five times each, alternating which runs first. It
prints the median records per second and CPU time per record of each, as a
Markdown table. `test/bench/run.sh` describes the options.

Records per second are given two ways. One uses the server's run time for each
scan job, which leaves out each tool's startup and exit. The other uses the
wall clock. A full run loads about 6.8 million records, about 1.4 GB, and takes
about 15 minutes.

### Building on macOS

macOS is supported for development only: releases ship Linux packages and a
Docker image, and no macOS package. To build on a Mac, install the dependencies
with Homebrew, then build the C client and asvalidation as above, pointing both
at Homebrew's OpenSSL:

    brew install libyaml openssl
    export CPATH=$(brew --prefix openssl)/include
    export OPENSSL_STATIC_PATH=$(brew --prefix openssl)/lib
    make -C aerospike-client-c
    make -C aerospike-tools-validation

`bin/asvalidation` runs from the tree. To install it, build an unsigned package
and install it from the command line, which puts the binary in
`/usr/local/aerospike/bin` with a link in `/usr/local/bin`:

    make osx-pkg
    sudo installer -pkg target/packages/aerospike-asvalidation-*-macos-$(uname -m).pkg -target /

No CI job builds or installs the macOS package; it's checked by hand. The
package isn't signed or notarized: it's meant for the Mac that built it, and
runs on that macOS release and later. To remove it:

    sudo rm -rf /usr/local/aerospike/bin/asvalidation /usr/local/bin/asvalidation
    sudo pkgutil --forget com.aerospike.asvalidation

### Version

The `VERSION` file at the top of the repository holds the release version, as
one line `x.y.z`, or `x.y.z-rcN` for a release candidate. `make` stamps it into
the binary, and `make rpm` / `make deb` name the packages from it, both through
`build/version`. Builds from other branches report `<version>-<n>-g<sha>`.
`asvalidation --version` prints the part before the first `-` on a `Version`
line and the last field, if any, on a `Build` line: `3.0.0-rc1` prints
`Version 3.0.0` and `Build rc1`, and `3.0.0` prints no `Build` line.

Packages never carry `rcN` in their version; it becomes the package iteration,
so `3.0.0-rc2` builds `aerospike-asvalidation_3.0.0-2ubuntu24.04_amd64.deb` and
`aerospike-asvalidation-3.0.0-2.el9.x86_64.rpm`. From 2.4.0 the packages are
named `aerospike-asvalidation` and replace the older `asvalidation` package:
`dnf upgrade` swaps it automatically, and with apt run
`apt install aerospike-asvalidation` once (`apt upgrade` alone keeps the old
package).

### Release

1. Run the Bump Version workflow from the Actions tab with the new version
   (`3.0.0-rc1`, then the next `-rcN` for each respin). It opens a PR that
   changes `VERSION`; merge it.
2. Run the Build and Release workflow on master with `release=true`. It builds
   and tests the Linux packages and the Docker image, signs the packages,
   publishes them to JFrog and creates the release
   bundle. Then it tags the commit with `VERSION` and, alongside the tag,
   promotes the bundle to TEST. With `release=false` it is a dry run that only
   builds and tests.
3. At GA the release candidate that passed is promoted with no rebuild. Push
   the bare `x.y.z` tag on its commit by hand, which drafts the GitHub release.
