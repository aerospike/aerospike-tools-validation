# shellcheck shell=bash
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Shared by the e2e scripts: the server container and how the binaries run.
# Source it after setting repo and changing to it.
#
# E2E_EXEC     command prefix to run the binaries with (default: none)
# E2E_NETWORK  docker network to attach the server to instead of publishing
#              port 3000 (default: none)

# shellcheck disable=SC2034 # the scripts that source this use them
name=asval-e2e
volume=asval-e2e-data
exec_prefix=${E2E_EXEC:-}
network=${E2E_NETWORK:-}
host=127.0.0.1
failures=0
server_args=()  # more docker run options for the server
asinfo_args=()  # the login start_server's check uses, with access control on

if [ -n "$network" ]; then
	# shellcheck disable=SC2034
	host=$name
fi

# The server images, pinned by digest. 4.9 and 5.7 are amd64 only. 8.2.1 is the
# Enterprise image, since no CE image of 8.2.1 is published yet: it runs a
# single node with its bundled evaluation feature key. Switch it to the CE image
# once it's out. image_ee stays Enterprise, for test/e2e/tls.sh, password.sh
# and fips.sh: CE has no TLS or access control. ee:needed keeps
# check_images.py from suggesting CE for it.
#
# Each comment is the pinned tag. test/e2e/check_images.py lists the pins with
# a newer release in their line, and --update moves them: a line is the tag's
# first three parts, or track:PREFIX, such as the newest 8.2 minor release.
# eol says when a line stops getting releases.
# shellcheck disable=SC2034
{
	image_49=aerospike/aerospike-server@sha256:3e5fd0b9ccc364c6ee79917a7ffe919b0ebc25cdbda00fd3a6a93271ca4d6e6a   # 4.9.0.37 eol:ended
	image_57=aerospike/aerospike-server@sha256:8029585b8125f5806f184cc1ab17d421f54976d48c7c66d0250e96a8a346e12c   # 5.7.0.32 eol:ended
	image_64=aerospike/aerospike-server@sha256:228039191189a4a314b3d74f8a786d2662d1e87ab8364f878dfae27da6b24b4b   # 6.4.0.34_1 eol:ended
	image_72=aerospike/aerospike-server@sha256:9791a87e85d3d165d938e7961994bf3d28d9dea576eebbc4c60aaf6cac8192af   # 7.2.0.23 eol:2027-04
	image_80=aerospike/aerospike-server@sha256:bc0639b623ea750335e7e7740488715ef4216592b0b6c017e13720192e27accd   # 8.0.0.21 eol:2027-01
	image_81=aerospike/aerospike-server@sha256:951f971b520a8e5ea1604c84b0282e93c99efe349cd3cd16dd7d6d24c9af51e2   # 8.1.2.6 track:8.1
	image_821=aerospike/aerospike-server-enterprise@sha256:62ff78b0d89f1a479ddec88361d053c4947ca735566ec98fbd9b682aa4c5eb9d # 8.2.1.0 track:8.2
	image_ee=aerospike/aerospike-server-enterprise@sha256:62ff78b0d89f1a479ddec88361d053c4947ca735566ec98fbd9b682aa4c5eb9d  # 8.2.1.0 track:8.2 ee:needed
}

cleanup() {
	docker rm -f "$name" >/dev/null 2>&1 || true
	docker volume rm -f "$volume" >/dev/null 2>&1 || true
}

trap cleanup EXIT

run() {
	$exec_prefix "$@"
}

fail() {
	echo "  FAIL: $*"
	failures=$((failures + 1))
}

# Pulls an image: pull_image image [platform]. The images are pinned by
# digest, so one already here is the same image, and isn't pulled again: each
# pull counts against Docker Hub's limit for anonymous pulls.
pull_image() {
	docker image inspect "$1" >/dev/null 2>&1 ||
		docker pull -q ${2:+--platform "$2"} "$1" >/dev/null
}

# Removes the server and its data, and creates an empty data volume.
new_volume() {
	docker rm -f "$name" >/dev/null 2>&1 || true
	docker volume rm -f "$volume" >/dev/null 2>&1 || true
	docker volume create "$volume" >/dev/null
}

# Starts the server from a pulled image on the data volume, with the given
# config file, and waits until the cluster is stable. A server already running
# is replaced, and its data kept: start_server image conf [platform]
start_server() {
	local image=$1 conf=$2 platform=${3:-}
	local args=(-d --name "$name" -v "$volume:/opt/aerospike/data"
		-v "$conf:/opt/asval/aerospike.conf:ro")

	if [ -n "$network" ]; then
		args+=(--network "$network")
	else
		args+=(-p 3000:3000)
	fi

	if [ -n "$platform" ]; then
		args+=(--platform "$platform")
	fi

	args+=(${server_args[@]+"${server_args[@]}"})

	# Stop a running server cleanly, so it flushes its write buffer to the data
	# volume. Killed right after a load, it loses the records not yet flushed.
	docker stop -t 60 "$name" >/dev/null 2>&1 || true
	docker rm -f "$name" >/dev/null 2>&1 || true
	docker run "${args[@]}" "$image" --config-file /opt/asval/aerospike.conf >/dev/null

	# Servers emulated on another platform take longest.
	for _ in $(seq 1 90); do
		if docker exec "$name" asinfo ${asinfo_args[@]+"${asinfo_args[@]}"} -v 'cluster-stable:ignore-migrations=true' \
				2>/dev/null | grep -qE '^[0-9A-F]+$'; then
			return 0
		fi

		sleep 1
	done

	docker logs --tail 20 "$name"
	echo "server did not start"
	exit 1
}
