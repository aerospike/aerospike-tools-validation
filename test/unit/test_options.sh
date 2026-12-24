#!/usr/bin/env bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Checks the options and config keys asvalidation 3.0 removed, the required
# -o, and the exit code of a config file error. Every case stops before the
# scan, and port 1 refuses the connection, so no server is needed.
#
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
bin=$repo/bin/asvalidation
work=$(mktemp -d)
checks=0
failures=0

trap 'rm -rf "$work"' EXIT

# Keeps ~/.aerospike/astools.conf out of it. Every case also passes
# --no-config-file or --only-config-file, which skip /etc/aerospike.
export HOME=$work

# expect rc pattern args...: runs asvalidation and wants exit code rc and a
# line on stderr that matches pattern (a grep basic regex).
expect() {
	local want=$1 pattern=$2 rc=0
	shift 2
	checks=$((checks + 1))
	"$bin" "$@" >"$work/stdout" 2>"$work/stderr" </dev/null || rc=$?

	if [ "$rc" != "$want" ]; then
		echo "  FAIL: asvalidation $*: exit $rc, want $want"
		sed 's/^/    /' "$work/stderr" | head -5
		failures=$((failures + 1))
	elif ! grep -q -- "$pattern" "$work/stderr"; then
		echo "  FAIL: asvalidation $*: no \"$pattern\" on stderr:"
		sed 's/^/    /' "$work/stderr" | head -5
		failures=$((failures + 1))
	fi
}

# not_started: the last run stopped before it connected, which the banner
# precedes.
not_started() {
	checks=$((checks + 1))

	if grep -q '^validation of ' "$work/stderr"; then
		echo "  FAIL: the run went on to connect:"
		sed 's/^/    /' "$work/stderr" | head -5
		failures=$((failures + 1))
	fi
}

conf=$work/astools.conf

# write_conf file text: text is printf %b input.
write_conf() {
	printf '%b' "$2" >"$1"
}

base=(-h 127.0.0.1 -p 1 -n test)
out=$work/report.ndjson
cli=(--no-config-file "${base[@]}" -o "$out")
removed='was removed in asvalidation 3\.0'

# Removed options, short and long, with and without an argument.
for opt in -d --directory -F --file-limit; do
	expect 1 "$removed.* -o" "${cli[@]}" "$opt" 10
	expect 1 "$removed.* -o" "${cli[@]}" "$opt"
done

expect 1 "$removed.* -o" "${cli[@]}" --directory=/tmp/x
expect 1 "$removed.* -o" "${cli[@]}" -d/tmp/x

for opt in -N --nice; do
	expect 1 "$removed.*--records-per-second" "${cli[@]}" "$opt" 8
	expect 1 "$removed.*--records-per-second" "${cli[@]}" "$opt"
done

# --compact says why it's gone, as does its config key.
for opt in -C --compact; do
	expect 1 "$removed\. The report holds bin values only with --include-bin-data" \
		"${cli[@]}" "$opt"
done

write_conf "$conf" '[asvalidation]\ncompact = true\n'
expect 1 "Error in config file \[0:$conf\]: \`compact\` .*$removed\. The report holds bin values only with --include-bin-data" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

# --machine says to redirect standard error instead, as does its config key.
for opt in -m --machine; do
	expect 1 "$removed\. Redirect standard error" "${cli[@]}" "$opt" "$work/fifo"
	expect 1 "$removed\. Redirect standard error" "${cli[@]}" "$opt"
done

expect 1 "$removed\. Redirect standard error" "${cli[@]}" --machine=/tmp/x

write_conf "$conf" '[asvalidation]\nmachine = "/tmp/x"\n'
expect 1 "Error in config file \[0:$conf\]: \`machine\` .*$removed\. Redirect standard error" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

# A run writes nothing to standard output but the report with -o -, and its
# standard error starts with the banner.
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}"
checks=$((checks + 1))

if [ -s "$work/stdout" ] || [ "$(head -1 "$work/stderr")" != \
		"validation of 127.0.0.1 (namespace: test, set: [all], bins: [all]) to $out" ]; then
	echo "  FAIL: standard output isn't empty, or no banner:"
	head -3 "$work/stdout" "$work/stderr" | sed 's/^/    /'
	failures=$((failures + 1))
fi

# banner_set want: the last run's banner names the sets want.
banner_set() {
	checks=$((checks + 1))

	if ! head -1 "$work/stderr" | grep -q "^validation of .*, set: $1, bins: "; then
		echo "  FAIL: the banner doesn't name the sets $1:"
		head -1 "$work/stderr" | sed 's/^/    /'
		failures=$((failures + 1))
	fi
}

# -s takes a comma-separated list of sets, from the command line or a config
# file, and refuses an empty or too long name before it connects.
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}" -s ' a , b,a'
banner_set 'a,b'

write_conf "$conf" '[asvalidation]\nset = "c, d"\n'
expect 1 'Error while connecting to 127.0.0.1:1' --only-config-file "$conf" \
	"${base[@]}" -o "$out"
banner_set 'c,d'
expect 1 'Error while connecting to 127.0.0.1:1' --only-config-file "$conf" \
	"${base[@]}" -o "$out" -s e
banner_set 'e'

expect 1 "Empty set name in set list 'a,,b'" "${cli[@]}" -s a,,b
not_started

long=$(printf 'x%.0s' $(seq 1 64))
expect 1 "Set name $long is longer than 63 characters" "${cli[@]}" -s "a,$long"
not_started

# --fail-on-invalid-keys needs the map key check.
for opt in --no-cdt-check-map-keys --vector-check-only; do
	expect 1 "fail-on-invalid-keys needs the map key check" "${cli[@]}" \
		--fail-on-invalid-keys "$opt"
done

# --language-blob-fix needs the language blob check, which these modes skip.
for opt in --cdt-check-depth-only --vector-check-only; do
	expect 1 "language-blob-fix needs the language blob check" "${cli[@]}" \
		--language-blob-fix "$opt"
done

# --prefer-racks takes rack IDs, and reads by partition, so not with -l.
expect 1 "Invalid rack ID x in prefer-racks 1,x" "${cli[@]}" --prefer-racks 1,x
expect 1 "prefer-racks is mutually exclusive with node-list" --no-config-file \
	-n test -o "$out" --prefer-racks 1 -l 127.0.0.1:1

write_conf "$conf" '[asvalidation]\nprefer-racks = "a"\n'
expect 1 "Invalid rack ID a in prefer-racks a" --only-config-file "$conf" \
	"${base[@]}" -o "$out"

# -X checks a digest against the ranges by the digest's own partition, 1042.
digest=EjRWeJq83vEjRRI0VniavN7xI0U=
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}" -X "0-1000,2222,$digest"
expect 1 "Range overlap in partition list '1042,$digest'" "${cli[@]}" -X "1042,$digest"
not_started
expect 1 "Range overlap in partition list '$digest,1000-43'" "${cli[@]}" -X "$digest,1000-43"
not_started
expect 1 "Error while parsing partition-list '$digest,1000-43'" "${cli[@]}" -X "$digest,1000-43"

# A partition count is 1 to 4096 less the begin: 0 would scan nothing and exit
# 0, and with -L divide by 0. A huge count mustn't wrap past the check.
for x in 5-0 1-18446744073709551615 4095-2 0-4097; do
	expect 1 "Invalid partition filter '$x'" "${cli[@]}" -X "$x"
	not_started
done

expect 1 "Invalid partition filter '5-0'" "${cli[@]}" -X 5-0 -L 10
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}" -X 4095-1
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}" -X 0-4096

# The errors quote a long partition list only in part.
long=$(seq 0 4095 | paste -sd, -)
expect 1 "Range overlap in partition list '0,1,2,.*\.\.\.'" "${cli[@]}" -X "$long,0"
not_started

# --recheck reads a findings report's records, so the options that choose what
# a scan reads are refused, and so is a report it can't read, before
# connecting. A good report gets to the connect, from a file or stdin.
rep=$work/recheck.ndjson
d=8df238affec6f8e3a2c22d6c54c91c5bc4f3ff81
printf '{"version":1,"namespace":"test","set":"s","digest":"%s","generation":2}\n' "$d" >"$rep"
expect 1 'Error while connecting to 127.0.0.1:1' "${cli[@]}" --recheck "$rep"
checks=$((checks + 1))

if ! head -1 "$work/stderr" | grep -q ", set: \[from $rep\], bins: "; then
	echo "  FAIL: --recheck: the banner doesn't name the report"
	failures=$((failures + 1))
fi

checks=$((checks + 1))
rc=0
"$bin" "${cli[@]}" --recheck - <"$rep" >"$work/stdout" 2>"$work/stderr" || rc=$?

if [ "$rc" != 1 ] || ! grep -q 'Error while connecting' "$work/stderr"; then
	echo "  FAIL: --recheck -: exit $rc, or it didn't read stdin"
	failures=$((failures + 1))
fi

# Only a read of standard input can find this line.
checks=$((checks + 1))
rc=0
printf 'not json\n' | "$bin" "${cli[@]}" --recheck - >"$work/stdout" \
	2>"$work/stderr" || rc=$?

if [ "$rc" != 1 ] || ! grep -q 'standard input line 1: not a JSON object' "$work/stderr"; then
	echo "  FAIL: --recheck -: exit $rc, or it didn't read the line from stdin"
	failures=$((failures + 1))
fi

for opt in "--set s" "--partition-list 1" "--max-records 5" "--prefer-racks 1" \
		"--bin-list b"; do
	# shellcheck disable=SC2086
	expect 1 "can't be used with ${opt%% *}" "${cli[@]}" --recheck "$rep" $opt
	not_started
done

expect 1 "can't be used with --node-list" --no-config-file -n test -o "$out" \
	--recheck "$rep" -l 127.0.0.1:1

# A config file other runs share can choose what a scan reads too. Its set,
# max-records and prefer-racks are passed over; its node-list and bin_list are
# refused, naming the key.
for key in 'set = "s"' 'max-records = 5' 'prefer-racks = "1"'; do
	write_conf "$conf" "[asvalidation]\n$key\n"
	expect 1 'Error while connecting to 127.0.0.1:1' --only-config-file "$conf" \
		"${base[@]}" -o "$out" --recheck "$rep"
	checks=$((checks + 1))

	if grep -q "can't be used with" "$work/stderr"; then
		echo "  FAIL: --recheck refused $key from a config file"
		failures=$((failures + 1))
	fi
done

for key in 'bin_list = "b"' 'node-list = "127.0.0.1:1"'; do
	write_conf "$conf" "[asvalidation]\n$key\n"
	expect 1 "can't be used with ${key%% *} from a config file" \
		--only-config-file "$conf" "${base[@]}" -o "$out" --recheck "$rep"
	not_started
done
expect 1 "Error while opening $work/none" "${cli[@]}" --recheck "$work/none"
not_started

printf '{"version":1,"namespace":"test","digest":"%s"}\nnot json\n' "$d" >"$rep"
expect 1 "$rep line 2: not a JSON object" "${cli[@]}" --recheck "$rep"
not_started

printf '{"version":1,"namespace":"bar","digest":"%s"}\n' "$d" >"$rep"
expect 1 "$rep line 1: namespace bar, not test" "${cli[@]}" --recheck "$rep"
not_started

# --max-records takes a count of at least 1, on the command line and in a
# config file.
for n in 0 -1 abc; do
	expect 1 "Invalid max-records value $n" "${cli[@]}" --max-records "$n"
done

write_conf "$conf" '[asvalidation]\nmax-records = 0\n'
expect 1 "Error in config file \[0:$conf\]: Invalid parameter value for \`max-records\`" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

# -o is required, and takes a file, not a directory.
expect 1 'Please specify an output file (-o)' --no-config-file "${base[@]}"

mkdir "$work/outdir"
expect 1 'outdir is a directory' --no-config-file "${base[@]}" -o "$work/outdir" -r
checks=$((checks + 1))

if [ ! -d "$work/outdir" ]; then
	echo "  FAIL: -o DIR -r removed the directory"
	failures=$((failures + 1))
fi

# Removed config keys, with the key, the replacement and the file named.
for key in 'directory = "/tmp/x"' 'file-limit = 10'; do
	write_conf "$conf" "[asvalidation]\n$key\n"
	expect 1 "Error in config file \[0:$conf\]: \`${key%% *}\` .*$removed.*output-file" \
		--only-config-file "$conf" "${base[@]}" -o "$out"
done

write_conf "$conf" '[asvalidation]\nbandwidth = 8\n'
expect 1 "Error in config file \[0:$conf\]: \`bandwidth\` .*$removed.*records-per-second" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

write_conf "$conf" '[asvalidation]\nno-bins = true\n'
expect 1 "Error in config file \[0:$conf\]: \`no-bins\` .*$removed" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

# The same through --config-file and the default ~/.aerospike/astools.conf,
# which read the default files first.
write_conf "$conf" '[asvalidation]\nbandwidth = 8\n'
expect 1 "Error in config file \[0:$conf\]: \`bandwidth\` .*$removed" \
	--config-file "$conf" "${base[@]}" -o "$out"

mkdir "$work/.aerospike"
write_conf "$work/.aerospike/astools.conf" '[asvalidation]\nno-bins = true\n'
expect 1 "Error in config file \[0:$work/.aerospike/astools.conf\]: \`no-bins\` .*$removed" \
	"${base[@]}" -o "$out"
rm -r "$work/.aerospike"

# A removed key stops the run from an included file and from a file or
# subdirectory of an included directory.
inc=$work/inc.conf
write_conf "$inc" '[asvalidation]\nbandwidth = 8\n'
write_conf "$conf" "[include]\nfile = \"$inc\"\n"
expect 1 "Error in config file \[1:$inc\]: \`bandwidth\` .*$removed" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

mkdir -p "$work/conf.d/sub"
write_conf "$work/conf.d/val.conf" '[asvalidation]\nbandwidth = 8\nrecords-per-second = 100\n'
write_conf "$conf" "[include]\ndirectory = \"$work/conf.d\"\n"
expect 1 "Error in config file \[1:$work/conf.d/val.conf\]: \`bandwidth\` .*$removed" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

mv "$work/conf.d/val.conf" "$work/conf.d/sub/"
write_conf "$work/conf.d/sub/val.conf" '[asvalidation]\nno-bins = true\n'
expect 1 "Error in config file \[1:$work/conf.d/sub/val.conf\]: \`no-bins\` .*$removed" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

# Any other config file error exits 1 (2.4.0 exited 0).
write_conf "$conf" '[asvalidation]\nnamespace =\n'
expect 1 "Error in config file \[0:$conf\]" --only-config-file "$conf" "${base[@]}" -o "$out"
not_started

expect 1 "Error in config file \[0:$conf\]" --config-file "$conf" "${base[@]}" -o "$out"
not_started

write_conf "$conf" '[asvalidation]\nno-such-key = 1\n'
expect 1 "Error in config file \[0:$conf\]: Unknown parameter \`no-such-key\`" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

expect 1 'mutually exclusive' --no-config-file --only-config-file "$conf" \
	"${base[@]}" -o "$out"

# A config file that was named must be read. 2.4.0 went on without it.
none=$work/none.conf
expect 1 "Error in config file \[0:$none\]: Cannot read the file: No such file" \
	--config-file "$none" "${base[@]}" -o "$out"
not_started
expect 1 "Error in config file \[0:$none\]: Cannot read the file" \
	--only-config-file "$none" "${base[@]}" -o "$out"
not_started
write_conf "$conf" "[include]\nfile = \"$none\"\n"
expect 1 "Error in config file \[1:$none\]: Cannot read the file" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

# A default file that's there but can't be read is passed over, as in aql.
if [ "$(id -u)" != 0 ]; then
	mkdir "$work/.aerospike"
	write_conf "$work/.aerospike/astools.conf" '[asvalidation]\nnamespace = "x"\n'
	chmod 000 "$work/.aerospike/astools.conf"
	expect 1 "Warning: cannot read config file $work/.aerospike/astools.conf" \
		"${base[@]}" -o "$out"
	expect 1 "^validation of .* to $out" "${base[@]}" -o "$out"
	expect 1 "Config file $work/.aerospike/astools.conf was skipped, and fail-on-skipped is set" \
		"${base[@]}" -o "$out" --fail-on-skipped
	not_started
	rm -rf "$work/.aerospike"
fi

# A file in an include directory with an error stops the run, as aql 9.4.0
# does. 3.0.0 betas skipped it, and 2.4.0 kept the keys read before the error.
rm -r "$work/conf.d/sub"
write_conf "$work/conf.d/bad.conf" '[cluster]\nport = 2\n[asvalidation]\nno-such-key = 1\n'
write_conf "$conf" "[include]\ndirectory = \"$work/conf.d\"\n"
expect 1 "Error in config file \[1:$work/conf.d/bad.conf\]: Unknown parameter \`no-such-key\`" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started

mkdir "$work/conf.d/sub"
mv "$work/conf.d/bad.conf" "$work/conf.d/sub/"
expect 1 "Error in config file \[1:$work/conf.d/sub/bad.conf\]: Unknown parameter \`no-such-key\`" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started
rm -r "$work/conf.d/sub"

# banner_set name: the last run's banner names this set.
banner_set() {
	checks=$((checks + 1))

	if ! grep -q "^validation of .*, set: $1, bins: " "$work/stderr"; then
		echo "  FAIL: the banner doesn't name the set $1:"
		grep '^validation of' "$work/stderr" | sed 's/^/    /'
		failures=$((failures + 1))
	fi
}

# An include directory's files are read sorted by path, byte by byte, so the
# last one to set a key wins on every machine. readdir() gives the file
# system's order. A directory sorts as its name and a "/": a.conf, then a/.
for i in 19 07 12 03 15 00 11 05 18 09 14 01 16 08 13 02 17 06 10 04; do
	write_conf "$work/conf.d/$i.conf" "[asvalidation]\nset = \"s$i\"\n"
done
write_conf "$conf" "[cluster]\nport = 1\n[include]\ndirectory = \"$work/conf.d\"\n"
expect 1 "^validation of .* to $out" --only-config-file "$conf" -h 127.0.0.1 \
	-n test -o "$out"
banner_set s19
rm "$work/conf.d/"*.conf
mkdir "$work/conf.d/m"
write_conf "$work/conf.d/m/x.conf" '[asvalidation]\nset = "in-m"\n'
write_conf "$work/conf.d/m.conf" '[asvalidation]\nset = "m-conf"\n'
expect 1 "^validation of .* to $out" --only-config-file "$conf" -h 127.0.0.1 \
	-n test -o "$out"
banner_set in-m
rm -r "$work/conf.d/m" "$work/conf.d/m.conf"

# Files an editor or a package manager leaves there are passed over, and not
# counted as skips: a backup sorts after its file, so its old settings won,
# and a swap file stopped the run.
write_conf "$work/conf.d/tls.conf" '[asvalidation]\nset = "kept"\n'
for leftover in 'tls.conf~' tls.conf.rpmsave tls.conf.rpmnew tls.conf.rpmorig \
	tls.conf.dpkg-old tls.conf.dpkg-new tls.conf.dpkg-dist; do
	write_conf "$work/conf.d/$leftover" '[asvalidation]\nset = "backup"\n'
done
for leftover in .tls.conf.swp .tls.conf.swo '.#tls.conf' '#tls.conf#'; do
	write_conf "$work/conf.d/$leftover" 'not toml\n'
done
expect 1 "^validation of .* to $out" --only-config-file "$conf" -h 127.0.0.1 \
	-n test -o "$out" --fail-on-skipped
banner_set kept
checks=$((checks + 1))

if grep -q 'Skipped config file' "$work/stderr"; then
	echo "  FAIL: a leftover was counted as a skip:"
	grep 'Skipped' "$work/stderr" | sed 's/^/    /'
	failures=$((failures + 1))
fi

rm -f "$work/conf.d/"* "$work/conf.d/".tls* "$work/conf.d/.#tls.conf"

# Any other hidden file is read.
write_conf "$work/conf.d/.hidden.conf" '[asvalidation]\nset = "hidden"\n'
expect 1 "^validation of .* to $out" --only-config-file "$conf" -h 127.0.0.1 \
	-n test -o "$out"
banner_set hidden
rm "$work/conf.d/.hidden.conf"

# A FIFO in an include directory isn't read, and is skipped: it may have been
# meant to hold settings. A link to /dev/null, which a Kubernetes mount uses to
# turn a file off, is passed over.
mkfifo "$work/conf.d/fifo.conf"
ln -s /dev/null "$work/conf.d/off.conf"
expect 1 "Skipped config file $work/conf.d/fifo.conf: not a regular file" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
expect 1 "^validation of .* to $out" --only-config-file "$conf" "${base[@]}" \
	-o "$out"
checks=$((checks + 1))

if grep -q "off.conf" "$work/stderr"; then
	echo "  FAIL: a link to /dev/null was skipped:"
	grep 'off.conf' "$work/stderr" | sed 's/^/    /'
	failures=$((failures + 1))
fi

# --fail-on-skipped, or fail-on-skipped in [asvalidation], stops the run when a
# file was skipped, before a password is read or the cluster is reached.
fail_skipped="was skipped, and fail-on-skipped is set"
expect 1 "Config file $work/conf.d/fifo.conf $fail_skipped" --only-config-file \
	"$conf" "${base[@]}" -o "$out" --fail-on-skipped
not_started

# Before a password is read: the Secret Agent isn't asked.
expect 1 "$fail_skipped" --only-config-file "$conf" "${base[@]}" -o "$out" \
	--fail-on-skipped -U u -P secrets:x:y --sa-port 1
not_started
checks=$((checks + 1))

if grep -q 'Secret Agent' "$work/stderr"; then
	echo "  FAIL: --fail-on-skipped asked the Secret Agent first:"
	grep 'Secret Agent' "$work/stderr" | sed 's/^/    /'
	failures=$((failures + 1))
fi
write_conf "$work/conf.d/on.conf" '[asvalidation]\nfail-on-skipped = true\n'
expect 1 "$fail_skipped" --only-config-file "$conf" "${base[@]}" -o "$out"
not_started
write_conf "$work/conf.d/on.conf" '[asvalidation]\nfail-on-skipped = "yes"\n'
expect 1 "Invalid parameter value for \`fail-on-skipped\`" --only-config-file \
	"$conf" "${base[@]}" -o "$out"
not_started
rm "$work/conf.d/on.conf" "$work/conf.d/fifo.conf" "$work/conf.d/off.conf"

# A directory in an include directory that can't be opened is a skip too.
if [ "$(id -u)" != 0 ]; then
	mkdir "$work/conf.d/locked"
	chmod 000 "$work/conf.d/locked"
	expect 1 "$fail_skipped" --only-config-file "$conf" "${base[@]}" -o "$out" \
		--fail-on-skipped
	not_started
	chmod 755 "$work/conf.d/locked"
	rmdir "$work/conf.d/locked"
fi

# A directory an include reaches again, as from a file in it that names it, is
# read once in the run, as in aql: the run goes on.
mkdir "$work/self"
write_conf "$work/self/astools.conf" "[asvalidation]\nset = \"self\"\n[include]\ndirectory = \"$work/self\"\n"
expect 1 "^validation of .*, set: self, " --only-config-file "$work/self/astools.conf" \
	"${base[@]}" -o "$out"
rm -r "$work/self"

# Includes nest four deep at most. The error has a line of its own.
for i in 1 2 3 4 5; do
	write_conf "$work/nest$i.conf" "[include]\nfile = \"$work/nest$((i + 1)).conf\"\n"
done
write_conf "$work/nest6.conf" '[asvalidation]\nset = "deep"\n'
expect 1 '^include max recursion level 4$' --only-config-file "$work/nest1.conf" \
	"${base[@]}" -o "$out"
not_started

# With nothing skipped, it changes nothing.
expect 1 "^validation of .* to $out" --only-config-file "$conf" "${base[@]}" \
	-o "$out" --fail-on-skipped

# What stays is still accepted: the run gets as far as connecting.
expect 1 "^validation of .* to $out" "${cli[@]}" -r -L 100
expect 1 '^validation of .* to \[stdout\]' --no-config-file "${base[@]}" -o -

expect 1 "^validation of .* to $out" "${cli[@]}" --include-bin-data
expect 1 "^validation of .* to $out" "${cli[@]}" --max-records 10 --parallel 4
expect 1 "^validation of .* to $out" "${cli[@]}" --fail-on-invalid-keys

# The options the documentation lists, in its spellings.
expect 1 "^validation of .* to $out" "${cli[@]}" --prefer-racks 2,1 \
	--tls-name dflt --tls-log-session-info --tls-crl-checkall \
	--tls-cert-blacklist /dev/null

write_conf "$conf" "[cluster]\ntls-name = \"dflt\"\ntls-log-session-info = true\n[asvalidation]\nprefer-racks = \"2,1\"\n"
expect 1 "^validation of .* to $out" --only-config-file "$conf" \
	"${base[@]}" -o "$out"

# They reach the client config: -v logs the TLS settings the run will use.
expect 1 "TLS: disabled, session info not logged, CRL check off" "${cli[@]}" -v
expect 1 "TLS: enabled, session info logged, CRL check all" "${cli[@]}" -v \
	--tls-enable --tls-log-session-info --tls-crl-checkall
expect 1 "TLS: enabled, session info not logged, CRL check leaf" "${cli[@]}" -v \
	--tls-enable --tls-crl-check

write_conf "$conf" "[cluster]\ntls-enable = true\ntls-log-session-info = true\n"
expect 1 "TLS: enabled, session info logged, CRL check off" --only-config-file \
	"$conf" "${base[@]}" -o "$out" -v

write_conf "$conf" "[asvalidation]\noutput-file = \"$out\"\nrecords-per-second = 100\ninclude-bin-data = true\nmax-records = 3000000000\nparallel = 8\n"
expect 1 "^validation of .* to $out" --only-config-file "$conf" "${base[@]}"

# A long TLS name in a node list fits, for an IPv4 and an IPv6 address.
long=$(printf 'n%.0s' {1..300})
expect 1 "^validation of 127.0.0.1:$long " --no-config-file -n test -o "$out" \
	-l "127.0.0.1:$long:1"
expect 1 "^validation of \[::1\]:$long " --no-config-file -n test -o "$out" \
	-l "[::1]:$long:1"
expect 1 "^validation of \[::1\] " --no-config-file -n test -o "$out" -l "[::1]:1"
write_conf "$conf" "[asvalidation]\nnode-list = \"127.0.0.1:$long:1\"\n"
expect 1 "^validation of 127.0.0.1:$long " --only-config-file "$conf" -n test -o "$out"

# Numbers out of range are refused, not cut to 32 bits.
for n in 4294967296 18446744073709551616; do
	expect 1 "Invalid records-per-second value $n" "${cli[@]}" -L $n
	not_started
done

for setting in "cluster:port = 65537" "cluster:port = 0" "cluster:port = 4294967297" \
	"asvalidation:records-per-second = 4294967296" \
	"asvalidation:records-per-second = -1" "asvalidation:max-records = 0" \
	"asvalidation:parallel = 4294967297"; do
	key=${setting#*:}
	write_conf "$conf" "[${setting%%:*}]\n$key\n"
	expect 1 "Invalid parameter value for \`${key%% *}\`" --only-config-file "$conf" \
		-n test -o "$out"
	not_started
done

# A password from the environment or a file, on the command line or in a config
# file.
expect 1 "missing password environment variable ASVAL_NO_SUCH" "${cli[@]}" -U u \
	-P env:ASVAL_NO_SUCH
expect 1 "error while opening password file $work/none" "${cli[@]}" -U u \
	-Pfile:"$work/none"
: >"$work/empty"
expect 1 "the password from file $work/empty is empty" "${cli[@]}" -U u \
	-Pfile:"$work/empty"
echo secret >"$work/pw"
expect 1 "Error while connecting" "${cli[@]}" -U u -P file:"$work/pw"
export ASVAL_PW=secret
expect 1 "Error while connecting" "${cli[@]}" -U u -P env:ASVAL_PW
write_conf "$conf" "[cluster]\nuser = \"u\"\npassword = \"env:ASVAL_NO_SUCH\"\n"
expect 1 "missing password environment variable ASVAL_NO_SUCH" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

# A config file's passwords are looked up after the command line has its say:
# -P replaces one before its variable is read, and the agent's address can
# come from the same file.
expect 1 "Error while connecting" --only-config-file "$conf" "${base[@]}" -o "$out" \
	-P env:ASVAL_PW
write_conf "$conf" "[cluster]\nuser = \"u\"\npassword = \"secrets:r:k\"\n[secret-agent]\nsa-port = 1\n"
expect 1 "could not get the password secrets:r:k from the Secret Agent at 127.0.0.1 port 1$" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
write_conf "$conf" "[cluster]\ntls-enable = true\ntls-keyfile = \"$work/pw\"\ntls-keyfile-password = \"env:ASVAL_NO_SUCH\"\n"
expect 1 "missing TLS key password environment variable ASVAL_NO_SUCH" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

# A bare -P with nothing typed, or with no terminal, where glibc's getpass()
# reads standard input, is refused rather than sent as an empty password.
checks=$((checks + 1))
rc=0
python3 "$repo/test/e2e/type_at_prompt.py" "" "$bin" "${cli[@]}" -U u -P \
	>"$work/stderr" 2>&1 </dev/null || rc=$?

if [ "$rc" != 1 ] || ! grep -q 'No password was typed' "$work/stderr"; then
	echo "  FAIL: an empty typed password: exit $rc"
	sed 's/^/    /' "$work/stderr" | head -5
	failures=$((failures + 1))
fi

# The same for a bare --tls-keyfile-password with an encrypted key, which
# would otherwise reach the key's decryption as an empty password. A key that
# isn't encrypted needs none, so the run goes on, as 2.4's did. Only the
# header is read, so the keys needn't be real.
printf -- '-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n' \
	>"$work/enc.pem"
printf -- '-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n' >"$work/plain.pem"

# typed_tls key pattern: types nothing at the TLS key password prompt, and
# wants exit 1 and the pattern.
typed_tls() {
	checks=$((checks + 1))
	local rc=0
	python3 "$repo/test/e2e/type_at_prompt.py" "" "$bin" "${cli[@]}" --tls-enable \
		--tls-keyfile "$1" --tls-keyfile-password \
		>"$work/stderr" 2>&1 </dev/null || rc=$?

	if [ "$rc" != 1 ] || ! grep -q "$2" "$work/stderr"; then
		echo "  FAIL: an empty typed TLS key password for $1: exit $rc, no \"$2\""
		sed 's/^/    /' "$work/stderr" | head -5
		failures=$((failures + 1))
	fi
}
typed_tls "$work/enc.pem" 'No TLS key password was typed'
typed_tls "$work/plain.pem" 'Error while connecting'
typed_tls "$work/none.pem" "Can't open the TLS key file $work/none.pem: No such file"

# With no terminal at all, as when --recheck - has read standard input.
# getpass() opens /dev/tty first, so the run has no controlling terminal:
# setsid -w, or a skip when the test itself runs on one without setsid.
if command -v setsid >/dev/null; then
	no_tty=(setsid -w "$bin")
elif ! (: </dev/tty) 2>/dev/null; then
	no_tty=("$bin")
else
	no_tty=()
fi

# no_tty_tls key pattern: the same with no terminal.
no_tty_tls() {
	[ ${#no_tty[@]} -ne 0 ] || return 0
	checks=$((checks + 1))
	"${no_tty[@]}" "${cli[@]}" --tls-enable --tls-keyfile "$1" \
		--tls-keyfile-password >"$work/stdout" 2>"$work/stderr" </dev/null || true

	if ! grep -q "$2" "$work/stderr"; then
		echo "  FAIL: no terminal, TLS key password for $1: no \"$2\""
		sed 's/^/    /' "$work/stderr" | head -5
		failures=$((failures + 1))
	fi
}
no_tty_tls "$work/enc.pem" 'No TLS key password was typed'
no_tty_tls "$work/plain.pem" 'Error while connecting'
no_tty_tls "$work/none.pem" "Can't open the TLS key file $work/none.pem: No such file"
expect 1 "missing TLS key password environment variable ASVAL_NO_SUCH" \
	"${cli[@]}" --tls-enable --tls-keyfile "$work/pw" \
	--tls-keyfile-password=env:ASVAL_NO_SUCH

expect 1 "from the b64: value isn't valid base64" "${cli[@]}" -U u -P b64:xyzzy
expect 1 "Error while connecting" "${cli[@]}" -U u -P b64:c2VjcmV0
write_conf "$conf" "[cluster]\nuser = \"u\"\npassword = \"b64:xyzzy\"\n"
expect 1 "from the b64: value isn't valid base64" \
	--only-config-file "$conf" "${base[@]}" -o "$out"

# The Secret Agent's settings. Nothing listens on port 1, so the error names
# the agent that was asked.
agent="from the Secret Agent at"
expect 1 "could not get the password secrets:r:k $agent ::1 port 1$" "${cli[@]}" \
	-U u -P secrets:r:k --sa-address "[::1]:1"
expect 1 "$agent 127.0.0.1 port 1$" "${cli[@]}" --sa-port 1 -U u -P secrets:r:k
expect 1 "could not get the TLS key password secrets:k $agent 127.0.0.1 port 1$" \
	"${cli[@]}" --tls-enable --tls-keyfile "$work/pw" --tls-keyfile-password=secrets:k \
	--sa-port 1
expect 1 "Invalid --sa-address value a:b:c; it must be <host>" "${cli[@]}" --sa-address a:b:c
not_started
expect 1 "Invalid --sa-port value 0; it must be an integer" "${cli[@]}" --sa-port 0
not_started
expect 1 "Invalid --sa-timeout value 1s; it must be an integer" "${cli[@]}" --sa-timeout 1s
not_started
expect 1 "Invalid --sa-ca-file value" "${cli[@]}" --sa-ca-file ""
not_started

# The old spelling works, with a warning, and the new one beats it.
sa=("${cli[@]}" -U u -P secrets:r:k --sa-port 1)
expect 1 "Warning: --sa-cafile is deprecated" "${sa[@]}" --sa-cafile "$work/old"
expect 1 "opening Secret Agent CA file $work/old" "${sa[@]}" --sa-cafile "$work/old"
expect 1 "CA file $work/new" "${sa[@]}" --sa-cafile "$work/old" --sa-ca-file "$work/new"
expect 1 "CA file $work/new" "${sa[@]}" --sa-ca-file "$work/new" --sa-cafile "$work/old"
expect 1 "Invalid --sa-cafile value" "${sa[@]}" --sa-cafile ""
not_started
expect 1 "CA file $work/new" "${sa[@]}" --sa-cafile "" --sa-ca-file "$work/new"
expect 1 "CA file $work/new" "${sa[@]}" --sa-ca-file "$work/new" --sa-cafile ""

# The same in a config file, which the command line beats.
sa=(--only-config-file "$conf" "${base[@]}" -o "$out" -U u -P secrets:r:k)
write_conf "$conf" "[secret-agent]\nsa-address = \"localhost:2\"\nsa-port = 1\nsa-timeout = 900\n"
expect 1 "$agent localhost port 1$" "${sa[@]}"
expect 1 "$agent 127.0.0.1 port 1$" "${sa[@]}" --sa-address 127.0.0.1
expect 1 "$agent localhost port 1$" "${sa[@]}" --instance none
write_conf "$conf" "[secret-agent]\nsa-port = 2\n[secret-agent_a]\nsa-port = \"1\"\n"
expect 1 "$agent 127.0.0.1 port 1$" "${sa[@]}" --instance a
write_conf "$conf" "[secret-agent]\nsa-ca-file = \"$work/new\"\nsa-cafile = \"$work/old\"\n"
expect 1 "CA file $work/new" "${sa[@]}"
write_conf "$conf" "[secret-agent]\nsa-ca-file = \"$work/new\"\nsa-cafile = \"\"\n"
expect 1 "CA file $work/new" "${sa[@]}"
write_conf "$conf" "[secret-agent]\nsa-cafile = \"$work/old\"\n"
expect 1 "CA file $work/old" "${sa[@]}"

# A bad section stops the run, in an include directory too: without it, another
# agent could be asked, or without TLS.
mkdir "$work/include"
write_conf "$conf" "[include]\ndirectory = \"$work/include\"\n"

for setting in 'sa-port = 0' 'sa-port = "x"' 'sa-timeout = -1' 'sa-address = 5' \
	'sa-address = "a:b:c"' 'sa-ca-file = ""'; do
	printf '[secret-agent]\n%s\n' "$setting" >"$work/include/a.conf"
	expect 1 "Invalid parameter value for \`${setting%% *}\` in \`secret-agent\`" "${sa[@]}"
	not_started
done

printf '[secret-agent]\nsa-host = "x"\n' >"$work/include/a.conf"
expect 1 "Unknown parameter \`sa-host\`" "${sa[@]}"
not_started

# A file in an include directory that doesn't parse stops the run.
printf '[secret-agent]\nsa-ca-file = "%s\n' "$work/ca.pem" >"$work/include/a.conf"
expect 1 "Error in config file \[1:$work/include/a.conf\]" "${sa[@]}"
not_started
rm "$work/include/a.conf"

# One that's skipped, because it can't be read, may hold the agent's settings,
# so a secrets: password isn't fetched without them. Other passwords still are.
skipped="not asking the Secret Agent for the password secrets:r:k, because config file"
ln -s "$work/none.conf" "$work/include/broken.conf"
expect 1 "$skipped $work/include/broken.conf was skipped" "${sa[@]}"
expect 1 "Skipped config file $work/include/broken.conf" "${sa[@]}"
expect 1 "Error while connecting" --only-config-file "$conf" "${base[@]}" -o "$out" \
	-U u -P b64:c2VjcmV0
rm "$work/include/broken.conf"

# So may a default file that's there but can't be read. A link to itself can't
# be opened, even as root. Without the file, the agent is asked.
mkdir -p "$HOME/.aerospike"
ln -s "$HOME/.aerospike/astools.conf" "$HOME/.aerospike/astools.conf"
expect 1 "$skipped $HOME/.aerospike/astools.conf was skipped" "${base[@]}" \
	-o "$out" -U u -P secrets:r:k --sa-port 1
rm "$HOME/.aerospike/astools.conf"
expect 1 "$agent 127.0.0.1 port 1$" "${base[@]}" -o "$out" -U u \
	-P secrets:r:k --sa-port 1

if [ "$(id -u)" != 0 ]; then
	printf '[secret-agent]\nsa-port = 1\n' >"$work/include/a.conf"
	chmod 000 "$work/include/a.conf"
	expect 1 "$skipped $work/include/a.conf was skipped" "${sa[@]}"
	rm -f "$work/include/a.conf"
fi

# A link is followed, to a file, as a Kubernetes ConfigMap mounts its files, or
# to a directory, as aql does. The directory sorts after a.conf, so its port
# wins. A loop of links is read once, and counts as no skip.
mkdir -p "$work/linked/sub"
printf '[secret-agent]\nsa-port = 2\n' >"$work/linked/a.conf"
printf '[secret-agent]\nsa-port = 3\n' >"$work/linked/sub/b.conf"
ln -s "$work/linked/a.conf" "$work/include/a.conf"
ln -s "$work/linked/sub" "$work/include/sub"
ln -s .. "$work/linked/sub/up"
ln -s . "$work/include/loop"
expect 1 "$agent 127.0.0.1 port 3$" "${sa[@]}" --fail-on-skipped
rm -r "$work/include/a.conf" "$work/include/sub" "$work/include/loop" \
	"$work/linked"

# A link to a directory sorts as the directory does, as its name and a "/":
# after tls.conf, so the directory's port wins, as a real tls/ would.
mkdir -p "$work/linked"
printf '[secret-agent]\nsa-port = 2\n' >"$work/include/tls.conf"
printf '[secret-agent]\nsa-port = 3\n' >"$work/linked/x.conf"
ln -s "$work/linked" "$work/include/tls"
expect 1 "$agent 127.0.0.1 port 3$" "${sa[@]}"
rm -r "$work/include/tls.conf" "$work/include/tls" "$work/linked"

# A run reads at most 1000 files and 1000 directories through include
# directories, and a directory there holds at most 1000 entries: a link to "/"
# would walk the file system. The directories don't count as files, so exactly
# 1000 files are read; the last sets the port.
mkdir -p "$work/many/a"
for i in $(seq 1001 2000); do : >"$work/many/a/$i.conf"; done
printf '[secret-agent]\nsa-port = 4\n' >"$work/many/a/2000.conf"
ln -s "$work/many" "$work/include/many"
expect 1 "$agent 127.0.0.1 port 4$" "${sa[@]}"
mkdir "$work/many/b"
: >"$work/many/b/1.conf"
expect 1 'Error: more than 1000 config files, through an include directory' \
	"${sa[@]}"
not_started
: >"$work/many/a/2001.conf"
expect 1 "Error: more than 1000 entries in config directory $work/include/many/a" \
	"${sa[@]}"
not_started
rm -r "$work/many/a" "$work/many/b"
# With $work/include and many itself, 998 more directories make 1000.
mkdir "$work/many/a" "$work/many/b"
for i in $(seq 1 996); do mkdir "$work/many/a/$i"; done
printf '[secret-agent]\nsa-port = 4\n' >"$work/many/b/1.conf"
expect 1 "$agent 127.0.0.1 port 4$" "${sa[@]}"
mkdir "$work/many/b/1"
expect 1 'Error: more than 1000 config directories, through an include directory' \
	"${sa[@]}"
not_started
rm -r "$work/include/many" "$work/many"

# A Kubernetes ConfigMap or Secret volume holds each file in a dated directory
# and as a link to it: the file is loaded once. Its include directory holds a
# FIFO, which is skipped once for each load.
write_conf "$conf" "[include]\ndirectory = \"$work/include\"\n"
mkdir "$work/include/..2026_12_18" "$work/fifos"
mkfifo "$work/fifos/f.conf"
printf '[include]\ndirectory = "%s"\n' "$work/fifos" >"$work/include/..2026_12_18/c.conf"
ln -s ..2026_12_18 "$work/include/..data"
ln -s ..data/c.conf "$work/include/c.conf"
expect 1 "Error while connecting" --only-config-file "$conf" "${base[@]}" -o "$out"
checks=$((checks + 1))

if [ "$(grep -c '^Skipped config file' "$work/stderr")" != 1 ]; then
	echo "  FAIL: a ConfigMap's file wasn't loaded once:"
	grep '^Skipped' "$work/stderr" | sed 's/^/    /'
	failures=$((failures + 1))
fi

rm -r "$work/include/..2026_12_18" "$work/include/..data" "$work/include/c.conf" \
	"$work/fifos"

# Deep nesting overflowed the parser's stack.
deep=$(printf '%*s' 100000 '' | tr ' ' '[')
printf '[asvalidation]\nnamespace = %s\n' "$deep" >"$conf"
expect 1 "Error in config file \[0:$conf\]: line 2: nested too deep" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started
deep=$(printf '%*s' 100000 '' | sed 's/ /{a=/g')
printf '[asvalidation]\nnamespace = %s\n' "$deep" >"$conf"
expect 1 "Error in config file \[0:$conf\]: line 2: nested too deep" \
	--only-config-file "$conf" "${base[@]}" -o "$out"
not_started
printf '[cluster]\nx = %s1%s\n' "$(printf '%*s' 100 '' | tr ' ' '[')" \
	"$(printf '%*s' 100 '' | tr ' ' ']')" >"$conf"
expect 1 "Unknown parameter \`x\`" --only-config-file "$conf" "${base[@]}" -o "$out"

# A TLS name of megabytes in --node-list, from a config file, overflowed the
# stack.
long=$(printf '%*s' 9000000 '' | tr ' ' 'a')
printf '[asvalidation]\nnode-list = "127.0.0.1:%s:1"\n' "$long" >"$conf"
expect 1 "^validation of 127.0.0.1:aaaa" --only-config-file "$conf" -n test -o "$out"

# -r removed whatever the output path was, such as a device when run as root.
expect 1 "Output file /dev/null isn't a regular file" --no-config-file "${base[@]}" \
	-r -o /dev/null
not_started
ln -s "$work/report.target" "$work/link.ndjson"
expect 1 "Output file $work/link.ndjson isn't a regular file" \
	--no-config-file "${base[@]}" -r -o "$work/link.ndjson"
rm "$work/link.ndjson"

# These config files hung the run.
for text in "[cluster]\nhost = [\"a\",\n" "[cluster]\nhost = [" "[cluster]\nhost = {"; do
	write_conf "$conf" "$text"
	expect 1 "Error in config file" --only-config-file "$conf" "${base[@]}" -o "$out"
	not_started
done

{
	echo "[cluster]"
	printf '%s = true\n' {s,S}{e,E}{r,R}{v,V}{i,I}{c,C}{e,E}{s,S}-{a,A}lternate
} >"$conf"
expect 1 "^validation of .* to $out" --only-config-file "$conf" "${base[@]}" -o "$out"

# Without HOME there's no user config file, not one under "(null)".
mkdir -p "$work/cwd/(null)/.aerospike"
echo "[no" >"$work/cwd/(null)/.aerospike/astools.conf"
checks=$((checks + 1))
(cd "$work/cwd" && env -u HOME "$bin" "${base[@]}" -o "$out") \
	>"$work/stdout" 2>"$work/stderr" </dev/null || true

if grep -q 'null' "$work/stderr"; then
	echo "  FAIL: without HOME, read a file in the current directory:"
	sed 's/^/    /' "$work/stderr" | head -5
	failures=$((failures + 1))
fi

# A name or a list too long for a log line is cut in the error, which names
# the limit; the run doesn't stop at the log line.
# A name is cut at the start of a UTF-8 character.
expect 1 '^.*Set name a' "${cli[@]}" -s "$(python3 -c 'print("a" + "\u00e9" * 10000)')"
checks=$((checks + 1))

if ! grep -a 'Set name' "$work/stderr" | python3 -c 'import sys; sys.stdin.buffer.read().decode()' \
		2>/dev/null; then
	echo "  FAIL: a cut set name ends in the middle of a UTF-8 character"
	failures=$((failures + 1))
fi

huge=$(printf '%*s' 20000 '' | tr ' ' s)
expect 1 "Set name s\{200\}\.\.\. is longer than 63 characters" "${cli[@]}" -s "$huge"
not_started
expect 1 "Invalid rack ID x\{200\}\.\.\. in prefer-racks x\{200\}\.\.\." "${cli[@]}" \
	--prefer-racks "$(printf '%*s' 12000 '' | tr ' ' x)"
not_started
checks=$((checks + 1))

if grep -q 'Buffer overflow' "$work/stderr"; then
	echo "  FAIL: a long rack list overflowed the log line"
	failures=$((failures + 1))
fi

# The password limits --usage gives.
expect 1 'longer than 63 bytes' "${cli[@]}" -U u \
	-P "b64:$(printf '%*s' 64 '' | tr ' ' p | base64 | tr -d '\n')"
expect 1 'longer than 1024 bytes' "${cli[@]}" --tls-keyfile "$work/none.pem" \
	--tls-keyfile-password "b64:$(printf '%*s' 1025 '' | tr ' ' p | base64 | tr -d '\n')"

# An empty report reads no records, with a warning: a pipeline that failed
# before it wrote anything gives one.
expect 1 'Warning: standard input names no records' "${cli[@]}" --recheck -

# --usage lists each option under the config file section that reads its key:
# the Secret Agent's under [secret-agent], since [cluster] refuses them.
"$bin" --usage >/dev/null 2>"$work/usage" </dev/null || true

for opt in --sa-address --sa-port --sa-timeout --sa-ca-file; do
	checks=$((checks + 1))
	section=$(awk -v opt="$opt" '/^\[[a-z-]+\]$/ { s = $0 }
		index($0, " " opt) == 1 { print s; exit }' "$work/usage")

	if [ "$section" != "[secret-agent]" ]; then
		echo "  FAIL: --usage lists $opt under ${section:-no section}, not [secret-agent]"
		failures=$((failures + 1))
	fi
done

# --recheck and -X have no config file key, which their entries say.
for opt in --recheck '-X,'; do
	checks=$((checks + 1))
	note=$(awk -v opt="$opt" 'found && /^ +-/ { exit }
		found && /NOT allowed in configuration file/ { print "yes"; exit }
		$1 == opt { found = 1 }' "$work/usage")

	if [ "$note" != yes ]; then
		echo "  FAIL: --usage doesn't say $opt isn't allowed in a config file"
		failures=$((failures + 1))
	fi
done

for pattern in 'sections are read: (cluster asvalidation secret-agent include)' \
		'secret-agent_a in place of asvalidation and' \
		'Exits with code 1 when the node it connects to has no' \
		"be given as 'b64:'. At most 63 bytes." \
		"be given as 'b64:'. At most 1024 bytes." \
		"'file:<PATH>', its contents without the line" \
		'or a directory in one that' "can't be opened"; do
	checks=$((checks + 1))

	if ! grep -qF -- "$pattern" "$work/usage"; then
		echo "  FAIL: --usage has no \"$pattern\""
		failures=$((failures + 1))
	fi
done

# Passwords are wiped before they're freed: the client's copy of the TLS key
# password, which aerospike_destroy() frees, and an unresolved one when the run
# stops before the client takes it. free_scan.so reports a freed block that
# still holds FREE_SCAN_MARKER. glibc only.
scan=$repo/bin/test/free_scan.so

# freed_wiped args...: runs asvalidation with free_scan.so, and wants no freed
# block to hold the marker.
freed_wiped() {
	checks=$((checks + 1))
	LD_PRELOAD=$scan FREE_SCAN_MARKER=$marker "$bin" "$@" >"$work/stdout" \
		2>"$work/stderr" </dev/null || true

	if grep -q '^free_scan:' "$work/stderr"; then
		echo "  FAIL: asvalidation $*: a password was freed unwiped"
		failures=$((failures + 1))
	fi
}

# freed_unwiped args...: the same, and wants a block that holds the marker: a
# check that free_scan.so was preloaded and sees the client's own copy.
freed_unwiped() {
	checks=$((checks + 1))
	LD_PRELOAD=$scan FREE_SCAN_MARKER=$marker "$bin" "$@" >"$work/stdout" \
		2>"$work/stderr" </dev/null || true

	if ! grep -q '^free_scan:' "$work/stderr"; then
		echo "  FAIL: asvalidation $*: free_scan.so saw no unwiped password"
		failures=$((failures + 1))
	fi
}

if [ "$(uname)" = Linux ] && [ ! -f "$scan" ]; then
	checks=$((checks + 1))
	echo "  FAIL: no $scan, which the wipe checks need: run make test"
	failures=$((failures + 1))
elif [ "$(uname)" = Linux ]; then
	marker=Wipe-Me-7f3a91c2
	export ASVAL_PW=$marker ASVAL_TLSPW=$marker
	# The client keeps its own copy of the password with EXTERNAL auth, which
	# asvalidation can't reach, so free_scan.so must report it.
	freed_unwiped --no-config-file "${base[@]}" -o "$out" -A EXTERNAL_INSECURE \
		-U u -P env:ASVAL_PW
	# The connect fails at port 1, after the client took the passwords.
	freed_wiped --no-config-file "${base[@]}" -o "$out" -U u -P env:ASVAL_PW \
		--tls-enable --tls-keyfile "$work/none.pem" \
		--tls-keyfile-password env:ASVAL_TLSPW
	expect 1 'Error while connecting\|TLS\|tls' --no-config-file "${base[@]}" \
		-o "$out" -U u -P env:ASVAL_PW --tls-enable --tls-keyfile "$work/none.pem" \
		--tls-keyfile-password env:ASVAL_TLSPW
	# With a client config file named, the client keeps a copy of its config,
	# the password included, until aerospike_destroy().
	AEROSPIKE_CLIENT_CONFIG_URL=$work/none.yml freed_wiped --no-config-file \
		"${base[@]}" -o "$out" -U u -P env:ASVAL_PW
	# The run stops before the client takes the TLS key password, given as it is.
	freed_wiped --no-config-file "${base[@]}" -o "$out" -A NO-SUCH-MODE \
		--tls-keyfile "$work/none.pem" --tls-keyfile-password "$marker"
	unset ASVAL_PW ASVAL_TLSPW
fi

echo "test_options: $checks checks, $failures failures"
[ "$failures" -eq 0 ]
