#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 ]]; then
    echo "Usage: bash rebuild-demo.sh ELOG_ADMIN WORKFLOW_JAR SOURCE_DATABASE" >&2
    exit 2
fi
admin=$1
jar=$2
source_db=$3
: "${EVENTFLOW_CONTROLLERS:?Set the controller seed addresses}"
: "${PGUSER:?Set the PostgreSQL role for both projections}"
: "${PGPASSWORD:?Set the PostgreSQL password}"
export PGHOST=${PGHOST:-127.0.0.1} PGPORT=${PGPORT:-5432}
port=${REPLAY_HTTP_PORT:-8081}
timeout=${REPLAY_TIMEOUT_SECONDS:-120}
topic=eventflow-expenses-v1
replay_db="eventflow_rebuild_$(date +%s)_$$"
work=$(mktemp -d)
app_pid=

cleanup() {
    if [[ -n "$app_pid" ]]; then
        kill "$app_pid" 2>/dev/null || true
        wait "$app_pid" 2>/dev/null || true
    fi
    if [[ -f "$work/replay.log" && "${1:-0}" != 0 ]]; then
        tail -n 40 "$work/replay.log" >&2
    fi
    rm -f -- "$work/target" "$work/source" "$work/replay" "$work/replay.log"
    rmdir -- "$work"
}
trap 'cleanup "$?"' EXIT

if [[ ! "$timeout" =~ ^[1-9][0-9]*$ || ! "$port" =~ ^[1-9][0-9]*$ ]]; then
    echo "Replay timeout and port must be positive integers" >&2
    exit 2
fi

checkpoints() {
    psql -X -v ON_ERROR_STOP=1 -At -F ' ' --dbname="$1" \
        -c "SELECT partition_id, next_offset FROM projection_checkpoints WHERE topic = '$topic' ORDER BY partition_id"
}

snapshot() {
    psql -X -v ON_ERROR_STOP=1 -q --dbname="$1" <<'SQL'
COPY (
    SELECT jsonb_build_array('case', to_jsonb(item)) FROM workflow_cases item
    UNION ALL SELECT jsonb_build_array('history', to_jsonb(item)) FROM workflow_history item
    UNION ALL SELECT jsonb_build_array('receipt', to_jsonb(item)) FROM command_receipts item
    UNION ALL SELECT jsonb_build_array('conflict', to_jsonb(item)) FROM command_conflicts item
    ORDER BY 1
) TO STDOUT;
SQL
}

# Freeze command traffic and let the original projection catch up before starting this script.
"$admin" "--controllers=$EVENTFLOW_CONTROLLERS" broker-logs |
    awk -v topic="$topic" '$1 ~ ("^" topic "-[0-2]$") && $2 == "leader" { print substr($1, length(topic) + 2), substr($5, 4) }' |
    sort -n > "$work/target"
awk 'NF != 2 || $1 != NR - 1 || $2 !~ /^[0-9]+$/ { exit 1 } END { if (NR != 3) exit 1 }' "$work/target"
if ! cmp -s "$work/target" <(checkpoints "$source_db"); then
    echo "Source checkpoints differ from the committed high watermarks. Freeze writes and wait for catch-up." >&2
    exit 1
fi
snapshot "$source_db" > "$work/source"
echo "Replay target partition and next offset"
cat "$work/target"

createdb -- "$replay_db"
echo "Replay database $replay_db"
EVENTFLOW_DB_URL="jdbc:postgresql://$PGHOST:$PGPORT/$replay_db" EVENTFLOW_DB_USER="$PGUSER" EVENTFLOW_DB_PASSWORD="$PGPASSWORD" \
    java -jar "$jar" "--server.port=$port" > "$work/replay.log" 2>&1 &
app_pid=$!

deadline=$((SECONDS + timeout))
while (( SECONDS < deadline )); do
    if ! kill -0 "$app_pid" 2>/dev/null; then
        echo "Replay process exited early" >&2
        exit 1
    fi
    if curl -fsS --max-time 3 "http://127.0.0.1:$port/actuator/health/readiness" >/dev/null 2>&1 &&
        cmp -s "$work/target" <(checkpoints "$replay_db"); then
        snapshot "$replay_db" > "$work/replay"
        if ! cmp -s "$work/target" <(checkpoints "$source_db"); then
            echo "Source checkpoints moved during replay" >&2
            exit 1
        fi
        if ! cmp -s "$work/source" "$work/replay"; then
            echo "Rebuilt state, history, receipts, or conflicts differ from the source" >&2
            exit 1
        fi
        echo "Replay matched case state, history, receipts, conflicts, and checkpoints"
        exit 0
    fi
    sleep 1
done

echo "Replay did not reach the captured committed offsets in time" >&2
exit 1
