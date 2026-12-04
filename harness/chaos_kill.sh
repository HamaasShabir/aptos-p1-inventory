#!/usr/bin/env bash
# chaos_kill.sh <service> <down_seconds>
# kill -9 the container of a compose service, wait, then start it again. nginx is not touched.
# Lines start with "chaos:" and carry both a readable time and the epoch (to the millisecond).
set -euo pipefail

if [ "$#" -ne 2 ]; then
    echo "usage: $0 <service> <down_seconds>" >&2
    exit 2
fi
SERVICE="$1"
DOWN_S="$2"
# The folder name contains spaces and "&": every path stays quoted.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

stamp() {
    # The epoch is read from the database's clock, not the host's: the harness compares it
    # with times taken inside Docker, and Docker Desktop's VM clock can drift from the host's.
    local epoch
    epoch="$(docker compose exec -T postgres psql -U aptos -d aptos -tAc \
        "SELECT round(extract(epoch FROM clock_timestamp()), 3)" </dev/null)"
    echo "chaos: $(date -u '+%Y-%m-%dT%H:%M:%SZ') epoch=$epoch $*"
}

container="$(docker compose ps -q "$SERVICE")"
if [ -z "$container" ]; then
    echo "chaos: no running container for service '$SERVICE'" >&2
    exit 1
fi

stamp "killing $SERVICE with SIGKILL"
docker kill -s KILL "$container" >/dev/null
stamp "$SERVICE is $(docker inspect -f '{{.State.Status}}, exit code {{.State.ExitCode}}' "$container")"

sleep "$DOWN_S"

stamp "starting $SERVICE again after ${DOWN_S} s"
docker compose start "$SERVICE" >/dev/null 2>&1

for _ in $(seq 60); do
    if [ "$(docker inspect -f '{{.State.Health.Status}}' "$container")" = "healthy" ]; then
        stamp "$SERVICE is healthy"
        exit 0
    fi
    sleep 1
done
stamp "$SERVICE did not become healthy within 60 s" >&2
exit 1
