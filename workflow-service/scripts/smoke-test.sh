#!/usr/bin/env bash
set -euo pipefail

base="${1:-http://127.0.0.1:8080}/api/v1/cases"
work=$(mktemp -d)
trap 'rm -f -- "$work/body" "$work/headers"; rmdir -- "$work"' EXIT
uuid() { python3 -c 'from uuid import uuid4; print(uuid4())'; }

post() {
    local path=$1 event=$2 payload=$3 expected=$4 status
    status=$(curl -sS --max-time 15 -o "$work/body" -D "$work/headers" -w '%{http_code}' \
        -H 'Content-Type: application/json' -H "Idempotency-Key: $event" --data "$payload" "$path")
    if [[ "$status" != "$expected" ]]; then
        cat "$work/body" >&2
        echo "Expected HTTP $expected, received $status" >&2
        return 1
    fi
}

receipt() {
    local case_id=$1 event=$2 outcome=$3 reason=$4 version=$5 status
    local deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
        status=$(curl -sS --max-time 4 -o "$work/body" -w '%{http_code}' "$base/$case_id/commands/$event")
        if [[ "$status" == 200 ]]; then
            python3 - "$work/body" "$case_id" "$event" "$outcome" "$reason" "$version" <<'PY'
import json
import sys
body, case_id, event_id, outcome, reason, version = sys.argv[1:]
with open(body) as stream:
    result = json.load(stream)
assert result["caseId"] == case_id and result["eventId"] == event_id, result
assert result["outcome"] == outcome and result["reason"] == (reason or None), result
assert result["resultingVersion"] == (int(version) if version else None), result
assert result["offset"] >= 0 and 0 <= result["partition"] < 3, result
assert "semanticHash" not in result
PY
            return
        fi
        if [[ "$status" != 404 ]]; then
            cat "$work/body" >&2
            return 1
        fi
        sleep 1
    done
    echo "Receipt timed out for $event" >&2
    return 1
}

state() {
    local path=$1 status=$2 version=$3 amount=$4
    curl -fsS --max-time 5 "$path" > "$work/body"
    python3 - "$work/body" "$status" "$version" "$amount" <<'PY'
import json
import sys
with open(sys.argv[1]) as stream:
    result = json.load(stream)
assert result["status"] == sys.argv[2] and result["version"] == int(sys.argv[3]), result
assert result["amountMinor"] == int(sys.argv[4]) and result["policyVersion"] == "expense-v1", result
PY
}

auto_case=$(uuid)
auto_event=$(uuid)
auto_payload() {
    printf '{"caseId":"%s","actorId":"employee-17","amountMinor":%s,"currency":"INR","description":"Travel"}' "$auto_case" "$1"
}
auto=$(auto_payload 200000)
post "$base" "$auto_event" "$auto" 202
grep -Fi "Location: /api/v1/cases/$auto_case/commands/$auto_event" "$work/headers" >/dev/null
receipt "$auto_case" "$auto_event" APPLIED "" 2
state "$base/$auto_case" APPROVED 2 200000
state "$base/$auto_case/state?version=1" SUBMITTED 1 200000
post "$base" "$auto_event" "$auto" 200
post "$base" "$auto_event" "$(auto_payload 200001)" 409

manual_case=$(uuid)
manual_event=$(uuid)
approved=$(uuid)
stale=$(uuid)
post "$base" "$manual_event" \
    "{\"caseId\":\"$manual_case\",\"actorId\":\"employee-17\",\"amountMinor\":1200000,\"currency\":\"INR\",\"description\":\"Conference\"}" 202
receipt "$manual_case" "$manual_event" APPLIED "" 2
state "$base/$manual_case" PENDING_APPROVAL 2 1200000
post "$base/$manual_case/decisions" "$approved" '{"decision":"APPROVE","actorId":"manager-2","expectedVersion":2}' 202
receipt "$manual_case" "$approved" APPLIED "" 3
post "$base/$manual_case/decisions" "$stale" '{"decision":"REJECT","actorId":"manager-2","expectedVersion":2}' 202
receipt "$manual_case" "$stale" REJECTED STALE_VERSION ""
state "$base/$manual_case" APPROVED 3 1200000
state "$base/$manual_case/state?version=2" PENDING_APPROVAL 2 1200000

curl -fsS --max-time 5 "$base/$manual_case/history" > "$work/body"
python3 - "$work/body" <<'PY'
import json
import sys
with open(sys.argv[1]) as stream:
    records = json.load(stream)
assert [record["version"] for record in records] == [1, 2, 3], records
assert [record["stateAfter"]["status"] for record in records] == ["SUBMITTED", "PENDING_APPROVAL", "APPROVED"], records
assert records[0]["offset"] == records[1]["offset"], records
assert records[0]["partition"] == records[2]["partition"], records
PY

rejected_case=$(uuid)
rejected_submit=$(uuid)
rejected_decision=$(uuid)
post "$base" "$rejected_submit" \
    "{\"caseId\":\"$rejected_case\",\"actorId\":\"employee-17\",\"amountMinor\":900000,\"currency\":\"INR\",\"description\":\"Equipment\"}" 202
receipt "$rejected_case" "$rejected_submit" APPLIED "" 2
post "$base/$rejected_case/decisions" "$rejected_decision" '{"decision":"REJECT","actorId":"manager-2","expectedVersion":2}' 202
receipt "$rejected_case" "$rejected_decision" APPLIED "" 3
state "$base/$rejected_case" REJECTED 3 900000
state "$base/$rejected_case/state?version=2" PENDING_APPROVAL 2 900000

echo "Smoke passed for auto case $auto_case, approved case $manual_case, and rejected case $rejected_case"
echo "MANUAL_CASE=$manual_case"
