# shellcheck shell=bash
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

if [ -n "$network" ]; then
	# shellcheck disable=SC2034
	host=$name
fi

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

# Pulls an image: pull_image image [platform]
pull_image() {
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

	# Stop a running server cleanly, so it flushes its write buffer to the data
	# volume. Killed right after a load, it loses the records not yet flushed.
	docker stop -t 60 "$name" >/dev/null 2>&1 || true
	docker rm -f "$name" >/dev/null 2>&1 || true
	docker run "${args[@]}" "$image" --config-file /opt/asval/aerospike.conf >/dev/null

	# Servers emulated on another platform take longest.
	for _ in $(seq 1 90); do
		if docker exec "$name" asinfo -v 'cluster-stable:ignore-migrations=true' \
				2>/dev/null | grep -qE '^[0-9A-F]+$'; then
			return 0
		fi

		sleep 1
	done

	docker logs --tail 20 "$name"
	echo "server did not start"
	exit 1
}
