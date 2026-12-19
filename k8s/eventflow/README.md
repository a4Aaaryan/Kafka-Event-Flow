# EventFlow on local Kind

Use Docker, Kind 0.31.0 and kubectl 1.35.0. Run these commands from the repository root in a POSIX shell. The pinned node image is listed in the [Kind 0.31.0 release](https://github.com/kubernetes-sigs/kind/releases/tag/v0.31.0).

```sh
docker build -f docker/Dockerfile -t eventflow-elog:0.1.0 .
docker build -f workflow-service/Dockerfile -t eventflow-workflow:0.1.0 .
docker pull postgres:17.12-bookworm
kind create cluster --name eventflow --wait 180s \
  --image kindest/node:v1.35.0@sha256:452d707d4862f52530247495d180205e029056831160e22870e37e3f6c1ac31f
kind load docker-image --name eventflow eventflow-elog:0.1.0 eventflow-workflow:0.1.0 postgres:17.12-bookworm
```

Choose a local PostgreSQL password and enter it at the hidden prompt. Keep the password paired with the PostgreSQL PVC.

```sh
kubectl --context kind-eventflow apply -f k8s/eventflow/namespace.yaml
read -rs EVENTFLOW_DB_PASSWORD
printf 'password=%s\n' "$EVENTFLOW_DB_PASSWORD" | \
  kubectl --context kind-eventflow -n eventflow create secret generic eventflow-postgres --from-env-file=/dev/stdin
unset EVENTFLOW_DB_PASSWORD
kubectl --context kind-eventflow apply -k k8s/eventflow
kubectl --context kind-eventflow -n eventflow rollout status statefulset/controller --timeout=180s
kubectl --context kind-eventflow -n eventflow rollout status statefulset/broker --timeout=180s
kubectl --context kind-eventflow -n eventflow rollout status statefulset/postgres --timeout=180s
kubectl --context kind-eventflow -n eventflow wait --for=condition=complete job/eventflow-topic-init --timeout=130s
kubectl --context kind-eventflow -n eventflow rollout status deployment/workflow --timeout=180s
kubectl --context kind-eventflow -n eventflow get pods,pvc
```

The topic Job checks live broker count and full ISR. Recreate the completed Job before applying a changed Job definition. The app validates the topic settings and initializes its SQL projection before readiness succeeds.

The two native StatefulSets use the default Kind domain `cluster.local`. Controller and broker ordinals 0–2 map to native IDs 1–3. Parallel pod creation and headless Services publish pod DNS before readiness so the controller quorum can start. Each native pod advertises its own stable DNS name and keeps its data in its own PVC. The probes on native processes only check their TCP listeners. Compose and Kind use the upstream interval fsync setting. The fault tests exercise process or pod loss on one host.

## Smoke test and recovery

Run the automated recovery demo after the Job and deployment are ready. It opens its own loopback port-forward. Leave port 8080 free while it runs.

```sh
bash k8s/eventflow/recovery-demo.sh
```

The demo runs the REST smoke flow, restarts the Java pod and compares the case history, then creates a pending case and uses its receipt to identify the partition. It deletes the active leader pod for that partition, retries the same manager command identity on HTTP 503, and verifies the accepted version 3 and the retained broker PVC. The last step waits for full ISR.

For manual requests, forward the service to loopback and use the [workflow API examples](../../workflow-service/README.md#run-the-workflow-service).

```sh
kubectl --context kind-eventflow -n eventflow port-forward svc/workflow 8080:8080
```

To inspect the cluster and the topic metadata, run the native admin tool from a controller pod.

```sh
seeds=controller-0.controllers:7001,controller-1.controllers:7001,controller-2.controllers:7001
kubectl --context kind-eventflow -n eventflow exec controller-0 -- \
  elog-admin --controllers="$seeds" describe eventflow-expenses-v1
```

Use `kubectl get events -n eventflow` and `kubectl logs -n eventflow job/eventflow-topic-init` for dependency failures. Check the workflow logs and PostgreSQL readiness if the deployment stays unready. Resource requests and limits are sized for this local demo.

Deleting the Kind cluster destroys its local PVC data, including the event log and the SQL projection. Use `kind delete cluster --name eventflow` only when those data can be discarded.
