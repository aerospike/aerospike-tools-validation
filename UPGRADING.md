# Before upgrading Aerospike Database

Some Aerospike Database releases refuse data that earlier releases stored. Such
data survives the upgrade, but rewriting a record that holds it, or restoring
the record from a backup, fails afterwards. asvalidation finds such data, and
fixes what it can, so it can be dealt with before the upgrade. Each section
covers one release; for an upgrade across several, follow each of them.

## Aerospike Database 7.1

Server 7.1 and later accept a map key only if it's an integer, a string, or a
blob of the generic blob type (particle type 4). Empty strings and empty generic
blobs are accepted. They refuse every other key: nil, booleans, floats and
doubles, lists, maps, GeoJSON, HLL, vector bytes, and blobs that a Java, C#,
Python, Ruby, PHP or Erlang client serialized. Earlier servers stored such keys.

Run asvalidation on every namespace before the upgrade. It checks the maps at
any depth, reports each bin that has such a key as Invalid Keys, and with
`--fail-on-invalid-keys` exits with code 5 if there are any. A depth-only pass
checks map keys too, and is the fastest:

    asvalidation -n NAMESPACE -o keys.ndjson --cdt-check-depth-only --fail-on-invalid-keys

No fix option changes a map key, so the application has to rewrite those maps.
Aerospike's [upgrade page for 7.1](https://aerospike.com/docs/database/advanced/special-upgrades/710-upgrade/)
covers the rest of the upgrade.

## Aerospike Database 8.2

Server 8.2 rejects list and map values nested deeper than 64 levels. Earlier
servers accepted any depth, so existing data can be deeper, and some writes on
8.2 can still store a deeper bin: a UDF write, or on 8.2.0 a list or map
operation that nests a 64-level value inside another. The upgrade itself
succeeds and such records can still be read as raw bytes, but afterwards:

* rewriting the record, including a client read-modify-write, fails with
  error 1 ("list/map nested too deeply");
* `asrestore` of a backup that contains such a record stops at that record;
* XDR does not ship such a record to an 8.2 cluster.

The msgpack deserializer shared by C client 7.6.0 and later, and by server UDFs
(server 8.2 and the 7.2.0.22, 8.0.0.20 and 8.1.2.5 releases), also refuses values
nested deeper than 64 levels, even when the deepest lists or maps are empty.
Reads of such records with the default deserialization fail, and a UDF sees the
bin as nil; a UDF that writes the bin back deletes it. Server 8.2.0 still accepts
a record that is too deep only through empty lists or maps; server 8.2.1 and
later reject it too.

Run asvalidation on every namespace before upgrading servers to 8.2, before an
XDR source ships to an 8.2 cluster, and before moving applications to C client
7.6 or later or relying on UDFs on the releases above. Run it again after the
upgrade, since the writes above can still store bins that are too deep. A
depth-only pass is the fastest:

    asvalidation -n NAMESPACE -o deep.ndjson --cdt-check-depth-only --fail-on-cdt-depth

asvalidation versions before 2.3.0 can crash on deeply nested data while
checking map keys; with those, add `--no-cdt-check-map-keys`. Version 2.3.0 and
later do not.

## Aerospike Database 8.2.1

Server 8.2.1 adds a vector type, stored as particle type 16, and checks every
client, UDF and expression write:

* A bin of particle type 16 must hold a valid version 1 vector: a 6-byte
  header (version `0x01`, an element type of `0x01` float16, `0x02` int32,
  `0x03` float or `0x04` double, and a little-endian 32-bit dimension count of
  at least 1), followed by exactly that many little-endian elements. The
  elements take at most 256 KiB, and every element is finite.
* A list or map can't hold bytes with subtype 16 at any depth, valid vector or
  not.

Servers 7.0 through 8.2.0 stored particle type 16 as an opaque blob without
checking it. No client offered a vector type before 8.2.1, so such data exists
only where an application set the bytes type to 16 itself. It survives the
upgrade, but on 8.2.1 rewriting the record fails with error 4, `asrestore` of a
backup holding it fails for that record, and vector distance on a malformed
vector evaluates to unknown. Reads still return the stored bytes.

asvalidation checks for this in every mode, map keys included. The fix,
`--vector-fix`, keeps valid vector bins and turns everything else 8.2.1 refuses
into a plain blob (particle type 4) with the same bytes: a malformed type-16 bin
becomes a blob bin, and in a list or map the subtype byte changes from 16 to 4.
No data is lost; a client reads the value back as a blob. Only the affected
bins are written, in one write per record with a generation check, so a record
updated during the run is not overwritten; it counts under "Fix failed". The
check can't tell a record that was deleted and written again: one deleted
without a durable delete, expired or truncated starts again at generation 1,
and if it reaches the generation it was read at before the fix writes, it is
overwritten. The record's TTL is kept, and garbage bytes after a list or map
are dropped. If the server refuses a list or map for another reason, the write
is retried without the lists and maps that hold other findings, then with only
the type-16 bins, and each list or map left is then written on its own. With
`-v`, each refusal is logged with the record's digest. Vector bytes in a map
key, or inside an ordered list, are not changed, since that could reorder the
map or the list; nor are vector bytes in a list or map nested too deep or
corrupted. They count under "Fix failed".

Recommended procedure:

1. Run asvalidation on every namespace before the upgrade to 8.2.1. A
   vector-only pass is the fastest:

       asvalidation -n NAMESPACE -o vectors.ndjson --vector-check-only --fail-on-vector

   It also reports lists and maps nested too deep, since checking them stops
   at the depth limit; add `--fail-on-cdt-depth` to fail on those too.

2. Back up the affected namespaces or sets.
3. Run again with `--vector-fix`, then run validation once more and confirm it
   reports zero. A record updated during the fix run is fixed by running it
   again. Vector bytes in a map key or an ordered list, or in a list or map
   nested too deep or corrupt, need a change in the application.
4. Take a new backup. Backups from before the fix still hold the old values,
   and those records fail to restore into 8.2.1.
5. Run validation again once the upgrade completes. During a rolling upgrade,
   nodes still on 8.2.0 accept writes without the check and replicate them,
   and XDR from a source older than 8.2.1 stores them as given.

# Upgrading asvalidation from 2.x to 3.0

asvalidation 3.0 runs the same kinds of fixes as 2.4, and exit codes 0, 3 and
4 keep their meaning. Its output changes, and so do a few options and how it
scans. Besides, each described below:

* More errors exit with code 1, where 2.4 went on or exited 0 without
  scanning: config-file errors and named config files that can't be read,
  values out of range, set names over 63 characters, more than one set before
  Aerospike Database 5.2, an `-o` path that isn't a regular file,
  `--services-alternate` without an `alternate-access-address`, and the
  removed options and keys.
* The list fix writes only the list bin, keeps the TTL, leaves a record that
  changed since it was read, and fixes lists that 2.4 skipped.
* A password that starts with a source prefix, and a TLS key password typed at
  the prompt, are read differently. TLS 1.3 is the default.
* The report file is the owner's only, and the Docker image runs as user 65532.
* The checks add language blob findings, and count more damaged list and map
  headers as Corrupted.

Scripts that read the output of 2.x need the changes below. Upgrading the
`aerospike-asvalidation` package replaces 2.4.x, and installing 2.4.x again
rolls it back; nothing else depends on the version you ran.

## The findings report replaces the record dump

In 2.x, `-o` wrote every flagged record, with all its bins, in a text format
modeled on asbackup's ("Version 1.1"). `asrestore` couldn't read it, and it
didn't say which bin was flagged or why. In 3.0, `-o` writes one JSON line for
each record with a finding: its namespace, set, partition, digest, user key
and generation, and for each affected bin its name, type, size and findings.
In a fix run, each finding also has its fix's result. The
[README](README.md#findings-report) describes the fields.

* The report's lines are the records 2.x counted as invalid, and their
  digests are in hex: `jq -r .digest report.ndjson`.
* The report holds no bin values. `--include-bin-data` adds each affected
  bin's stored bytes, base64-encoded, as read before any fix. 2.x wrote the
  bins a vector fix changed as written.
* `-o -` writes the report to standard output, which carries nothing else.
  `-r` still lets `-o` overwrite a file.
* Only its owner can read the report file (mode 0600), whatever the umask. 2.x
  left that to the umask. `chmod` it to share it.

## The summary and `--machine`

In 2.x, progress and the summary were timestamped log lines on standard
error, with the summary as an indented tree, and `--machine` wrote
colon-separated lines to a file. In 3.0, standard error starts with a banner
line. On a terminal, a progress bar and summary tables follow. When standard
error is redirected, a JSON status line follows about once a second, and one
JSON summary line ends the run. The [README](README.md#output) describes the
fields. To read the summary in a script:

    asvalidation -n test -o report.ndjson 2> status.ndjson
    grep '^{' status.ndjson | jq 'select(.type == "summary")'

Where each 2.x value is in 3.0:

| 2.x | 3.0 |
|-----|-----|
| `N% complete`, and `--machine`'s `PROGRESS:` | status line `percent_complete` |
| `~T remaining`, and `REMAINING:` | status line `eta_seconds` |
| `Found N invalid record(s) from M node(s), B byte(s) in total`, and `SUMMARY:N:B:<average>` | `records_with_findings`, `node_count`, `output_bytes` |
| `Lists` and `Maps`, with `Unfixable`, `Need Fix`, `Fixed` and `Fix failed` | `lists` and `maps`: `total`, `unfixable`, `need_fix`, `fixed`, `fix_failed` |
| The reasons under them, such as `Order` and `Has duplicate keys` | `lists.reasons` and `maps.reasons`, by the same labels |
| `Rejected by server 8.2+`, `Only via empty lists/maps`, `Fix skipped`, `Deepest list/map nesting`, and `CDT_DEPTH:<limit>:<deepest>:<rejected>:<only via empty>` | `depth`: `rejected_by_server`, `only_via_empty`, `fix_skipped`, `deepest` (65 means deeper than 64) |
| `Vector bins`, `Valid`, `Malformed` and its rules, and `VECTOR:<bins>:<valid>:<malformed>:...` | `vectors`: `bins`, `valid`, `malformed`, `reasons` |
| `Fixed` and `Fix failed` under `Malformed`, and under `List/Map bins with vector bytes` | `vectors.fixed`, `vectors.fix_failed`, `vectors.cdt_fixed`, `vectors.cdt_fix_failed`. `VECTOR:`'s last two fields were the sums. |
| `List/Map bins with vector bytes` | `vectors.cdt_bins` |
| `List fixes skipped for vector findings` | `vectors.list_fixes_skipped` |

The per-node progress lines and the node object counts are written only with
`-v`. Error lines are timestamped text in both forms, so a script that reads
standard error skips the lines that aren't JSON objects.

## Removed options

Each of these exits with code 1 and names its replacement, and so does a
config file that sets one of the keys.

| 2.x | Use instead |
|-----|-------------|
| `-d`/`--directory` and `-F`/`--file-limit`, and the `directory` and `file-limit` keys | `-o FILE`, or `-o -` and a pipe to `split` |
| `-N`/`--nice`, and the `bandwidth` key | `-L`/`--records-per-second` |
| `-C`/`--compact`, and the `compact` key | nothing: the report holds bin values only with `--include-bin-data`, which base64-encodes them |
| `-m`/`--machine`, and the `machine` key | the JSON lines on standard error |
| the `no-bins` key | nothing: it made the scan return no bins, so the run checked nothing and reported the data as clean |

`-q`/`--output-file-prefix` and `--remove-artifacts` were documented for 2.x,
but 2.x rejected them; they're gone from the documentation.

## `--parallel` and the scan

2.x scanned node by node, and `--parallel` and the `parallel` config key set
how many nodes it scanned at once (10 by default), one scan each. 3.0 scans by
partition, unless `-l` names nodes: the namespace splits into `--parallel`
ranges (1 by default), and each range is scanned from every node at once. So `--parallel N` now means N scans
on every node. Leave it out to put the load of 2.x on each node. With `-l`,
`--parallel` still sets the nodes scanned at once, 10 by default.
`--records-per-second` is divided among the scans that run at once, so no
server returns more than it, as in 2.x. The client runs each scan's node
commands on a pool of 32 threads per `--parallel` scan, up to 256, and each
scan takes a thread per node, so at most 256 divided by the number of nodes
run at once: every scan up to 8 on 32 nodes. Past that, asvalidation runs
fewer at once and says so.

## Config files

A key asvalidation doesn't know, or a value it can't read, now stops the run
with exit code 1; 2.4 printed the error and exited 0 without scanning. So check
that a script's config file is read: the [README](README.md#configuration-file-options)
lists the keys. Two aren't named like their option: `bin_list`, for
`--bin-list`, and `tls-crl-check-all`, for `--tls-crl-checkall`.

A file named with `--config-file` or `[include]`'s `file` that can't be read
also stops the run; 2.4 went on without it. So a file that the shared
`/etc/aerospike/astools.conf` includes must be readable by everyone who runs
asvalidation: otherwise their runs stop. A link to a file or a directory in an
`[include]` directory is now followed; 2.4 passed over it.

A file in an `[include]` directory with an error now stops the run too, as in
aql 9.4.0; 2.4 skipped it, and kept the keys it read before the error. Files
there are read sorted by path, so where two set the same key, the one whose
path sorts last wins; 2.4 read them in the file system's order. Editor and
package leftovers there, such as `tls.conf~`, `tls.conf.rpmsave` and vim's
`.tls.conf.swp`, aren't read. A file there that can't be read, and a directory
in it that can't be opened, are still skipped. A FIFO, socket or device there
is now skipped too; 2.4 passed over it without a word. After a skip, a
`secrets:` password isn't fetched, and `--fail-on-skipped` stops the run.

2.4 passed over a `[secret-agent]` section. 3.0 reads it in every config file,
and a value it refuses there stops the run, even when no password uses
`secrets:`: for example `sa-timeout = -1`, which asbackup 4.5.9 and older
accepted.

`-o` refuses a path that's there and isn't a regular file, such as
`/dev/stdout`: use `-o -` for standard output. With `-r`, 2.4 removed it, which
as root could delete a device such as `/dev/null`.

## New findings, and new options

* The full check also finds language-specific blobs: bins of particle types 7
  to 12, which old Java, C#, Python, Ruby, PHP and Erlang clients serialized,
  and lists and maps that hold them. A namespace that 2.x reported clean can
  have report lines for them. They don't change the exit code, and
  `--cdt-check-depth-only` and `--vector-check-only` skip them.
  `--language-blob-fix` rewrites them as blobs with the same bytes; run it only
  after the applications that read them move to a client that reads them as
  bytes (Java 7.1.0, C# 6.1.0 or Python 13.0.0 and later).
* A list or map bin whose header is cut short, or claims more elements than its
  bytes can hold, now counts as Corrupted. 2.x skipped the first, and could
  miscount the second.
* `--fail-on-invalid-keys` exits with code 5 when a map key is one that
  Aerospike Database 7.1 and later refuse. Codes 3 and 4 take precedence.
  Without the option, exit codes 0, 3 and 4 mean what they did in 2.x, and
  exit code 1 covers the errors listed at the top.
* `--max-records` checks about N records, to sample the data before a full
  run. `--prefer-racks`, `--tls-name` and `--tls-log-session-info`, which the
  2.x documentation listed but 2.x rejected, now work.
* `-s` and the `set` key take a comma-separated list of sets, as the 2.x
  documentation said. 2.x looked for one set named by the whole list, so
  `-s a,b` found no records. A set name longer than 63 characters now exits with
  code 1; 2.x cut it short. More than one set needs Aerospike Database 5.2 or
  later, which added the filter expressions the scan uses; on an older server
  it exits with code 1.
* The packages use the operating system's OpenSSL (1.1.1 on RHEL 8, 3.x on the
  others) and declare it as a dependency; 2.x packages carried their own copy.
  The OS vendor's OpenSSL updates, its settings in `openssl.cnf` and its FIPS
  mode now apply to asvalidation. A host that allows only newer TLS versions or
  stronger keys applies that to asvalidation too.
* TLS connections use TLS 1.3 when the server allows it, and TLS 1.2 otherwise;
  2.x used only TLS 1.2. `--tls-protocols=TLSv1.2` keeps to TLS 1.2. A
  `--tls-cipher-suite` list written for 2.x doesn't limit TLS 1.3, which uses
  OpenSSL's default suites unless the list names TLS 1.3 suites.
* A TLS name that matches only the certificate's common name (CN), not a subject
  alternative name (SAN), still connects but logs a deprecation warning. A
  later C client will refuse it, so reissue such certificates with a SAN.
* `--services-alternate` needs an `alternate-access-address` on every node. When
  the node it connects to has none, asvalidation exits with code 1 and names the
  node; 2.x used the node's standard address. When another node has none, the
  scan fails with exit code 1, as in 2.x, and the log now names that node.
* `--cdt-fix-ordered-list-unique` checks that a record hasn't changed since it
  was read. 2.x didn't: a padding fix wrote back every bin as read, an order fix
  the whole list, so both could undo an application's update, and bring back a
  record deleted meanwhile. In 3.0 such a record is left as it is and counts
  under "Fix failed"; run the fix again for it. The fix now writes only the list
  bin and keeps the record's TTL. It also fixes a list that holds no vector
  bytes while other bins hold vector findings, and a list beside a bin nested
  too deep, which 2.4 skipped.
* `--password` and the `password` key take the password from an environment
  variable, base64, a file or the Aerospike Secret Agent, so it needn't be on the
  command line, and `--tls-keyfile-password` takes base64 and the Secret Agent
  too. See [Passwords](README.md#passwords). A password that itself starts with
  `env:`, `env-b64:`, `b64:`, `file:` or `secrets:` must now be given as `b64:`.
* A TLS key password typed at the prompt is used as typed. 2.x read one that
  started with `env:` or `file:` as a variable or a file.
* `-L` and the `port`, `parallel` and `records-per-second` keys refuse values out
  of range. 2.x cut them to 32 bits, so `-L 4294967296` meant no limit.
* The Docker image runs as user 65532, not root. To write a report to a mounted
  directory, or read a key file only you can read, add
  `--user "$(id -u):$(id -g)"` to `docker run`. The same goes for config
  files: `/root/.aerospike/astools.conf` isn't read, and an
  `/etc/aerospike/astools.conf` only root can read is passed over with a
  warning. Mount config files readable by the user the container runs as, and
  name one outside `/etc/aerospike` with `--config-file`.
* `--recheck FILE` reads only the records a findings report names, by digest,
  and checks and fixes them, so a fix run, a check that the fixes held and a
  retry don't each scan the whole namespace. See the
  [README](README.md#rechecking-a-report).
