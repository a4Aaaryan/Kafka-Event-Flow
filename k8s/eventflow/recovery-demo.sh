#!/usr/bin/env bash
set -euo pipefail

kubectl_cmd=(kubectl --context kind-eventflow --namespace eventflow)
base=http://127.0.0.1:8080
seeds=controller-0.controllers:7001,controller-1.controllers:7001,controller-2.controllers:7001
topic=eventflow-expenses-v1
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
forward_pid=
approval_pid=

stop_forward() {
    if [[ -n "$forward_pid" ]]; then
        kill "$forward_pid" 2>/dev/null || true
        wait "$forward_pid" 2>/dev/null || true
        forward_pid=
    fi
}
cleanup() {
    if [[ -n "$approval_pid" ]]; then
        kill "$approval_pid" 2>/dev/null || true
        wait "$approval_pid" 2>/dev/null || true
    fi
    stop_forward
    rm -f -- "$work/forward" "$work/smoke" "$work/before" "$work/after" "$work/receipt" "$work/approval"
    rmdir -- "$work"
}
trap cleanup EXIT

start_forward() {
    "${kubectl_cmd[@]}" port-forward --address=127.0.0.1 service/workflow 8080:8080 > "$work/forward" 2>&1 &
    forward_pid=$!
    local deadline=$((SECONDS + 25))
    until grep -qF 'Forwarding from 127.0.0.1:8080' "$work/forward" &&
        curl -fsS --max-time 3 "$base/actuator/health/readiness" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )) || ! kill -0 "$forward_pid" 2>/dev/null; then
            cat "$work/forward" >&2
            return 1
        fi
        sleep 1
    done
}

admin() {
    "${kubectl_cmd[@]}" --request-timeout=35s exec controller-0 -- elog-admin "--controllers=$seeds" "$@"
}

await_receipt() {
    local path=$1 deadline=$((SECONDS + 40)) status
    while (( SECONDS < deadline )); do
        status=$(curl -sS --max-time 5 -w '%{http_code}' -o "$work/receipt" "$path")
        case "$status" in
            200) return ;;
            404|503) sleep 1 ;;
            *) cat "$work/receipt" >&2; return 1 ;;
        esac
    done
    echo "Receipt timed out at $path" >&2
    return 1
}

start_forward
bash "$repo/workflow-service/scripts/smoke-test.sh" "$base" | tee "$work/smoke"
case_id=$(awk -F= '/^MANUAL_CASE=/{ print $2 }' "$work/smoke")
history="$base/api/v1/cases/$case_id/history"
curl -fsS --max-time 5 "$history" > "$work/before"

workflow_before=$("${kubectl_cmd[@]}" get pods -l app=eventflow-workflow -o 'jsonpath={.items[0].metadata.uid}')
stop_forward
"${kubectl_cmd[@]}" rollout restart deployment/workflow
"${kubectl_cmd[@]}" rollout status deployment/workflow --timeout=180s
workflow_after=$("${kubectl_cmd[@]}" get pods -l app=eventflow-workflow -o 'jsonpath={.items[0].metadata.uid}')
[[ "$workflow_before" != "$workflow_after" ]]
start_forward
curl -fsS --max-time 5 "$history" > "$work/after"
cmp "$work/before" "$work/after"
echo "Workflow pod replacement preserved case history"

uuid() { python3 -c 'from uuid import uuid4; print(uuid4())'; }
case_id=$(uuid)
submitted=$(uuid)
approval=$(uuid)
case_api="$base/api/v1/cases/$case_id"
curl -fsS --max-time 15 -H 'Content-Type: application/json' -H "Idempotency-Key: $submitted" \
    --data "{\"caseId\":\"$case_id\",\"actorId\":\"employee-17\",\"amountMinor\":1200000,\"currency\":\"INR\",\"description\":\"Leader recovery\"}" \
    "$base/api/v1/cases"
echo
await_receipt "$case_api/commands/$submitted"
partition=$(python3 -c 'import json, sys; x=json.load(open(sys.argv[1])); assert x["resultingVersion"] == 2; print(x["partition"])' "$work/receipt")
read -r leader _ epoch < <(admin leader "$topic" "$partition")
[[ "$leader" =~ ^[1-3]$ && "$epoch" =~ ^[0-9]+$ ]]
ordinal=$((leader - 1))
pod="broker-$ordinal"
pvc="data-broker-$ordinal"
claim_uid=$("${kubectl_cmd[@]}" get pvc "$pvc" -o 'jsonpath={.metadata.uid}')
pod_uid=$("${kubectl_cmd[@]}" get pod "$pod" -o 'jsonpath={.metadata.uid}')
"${kubectl_cmd[@]}" delete pod "$pod" --wait=false

append_approval() {
    local status
    for attempt in 1 2 3; do
        status=$(curl -sS --max-time 15 -w '%{http_code}' -o "$work/approval" -H 'Content-Type: application/json' \
            -H "Idempotency-Key: $approval" --data '{"decision":"APPROVE","actorId":"manager-2","expectedVersion":2}' \
            "$case_api/decisions")
        case "$status" in
            200|202) return ;;
            503) sleep 1 ;;
            *) cat "$work/approval" >&2; return 1 ;;
        esac
    done
    echo "Approval confirmation was uncertain. Checking the receipt."
}
append_approval &
approval_pid=$!

new_leader=
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
    if read -r candidate _ candidate_epoch < <(admin leader "$topic" "$partition"); then
        if [[ "$candidate" =~ ^[1-3]$ && "$candidate" != "$leader" &&
              "$candidate_epoch" =~ ^[0-9]+$ && "$candidate_epoch" -gt "$epoch" ]]; then
            new_leader=$candidate
            break
        fi
    fi
    sleep 0.2
done
[[ -n "$new_leader" ]]
wait "$approval_pid"
approval_pid=
await_receipt "$case_api/commands/$approval"
python3 -c 'import json, sys; x=json.load(open(sys.argv[1])); assert x["outcome"] == "APPLIED" and x["resultingVersion"] == 3, x' "$work/receipt"
curl -fsS --max-time 5 "$case_api/history" > "$work/after"
python3 -c 'import json, sys; x=json.load(open(sys.argv[1])); assert [e["version"] for e in x] == [1, 2, 3] and x[-1]["stateAfter"]["status"] == "APPROVED", x' "$work/after"
admin wait-ready --brokers=3 "--topic=$topic" --full-isr --timeout-ms=30000
"${kubectl_cmd[@]}" wait --for=condition=Ready "pod/$pod" --timeout=45s
[[ $("${kubectl_cmd[@]}" get pvc "$pvc" -o 'jsonpath={.metadata.uid}') == "$claim_uid" ]]
replacement_uid=$("${kubectl_cmd[@]}" get pod "$pod" -o 'jsonpath={.metadata.uid}')
[[ -n "$replacement_uid" && "$replacement_uid" != "$pod_uid" ]]
echo "Partition $partition moved from broker $leader to $new_leader. PVC $pvc survived pod replacement."
