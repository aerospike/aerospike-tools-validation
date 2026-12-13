# Before upgrading Aerospike Database

Some Aerospike Database releases refuse data that earlier releases stored. Such
data survives the upgrade, but rewriting a record that holds it, or restoring
the record from a backup, fails afterwards. asvalidation finds such data, and
fixes what it can, so it can be dealt with before the upgrade. Each section
covers one release; for an upgrade across several, follow each of them.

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
