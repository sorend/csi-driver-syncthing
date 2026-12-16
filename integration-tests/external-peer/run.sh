#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-syncthing-peer-e2e}"
PEER_CONTAINER="${CLUSTER_NAME}-external"
IMAGE="csi-driver-syncthing:external-peer-e2e"
SYNCTHING_IMAGE="${SYNCTHING_IMAGE:-syncthing/syncthing:2.2.0}"
ARTIFACTS="${ROOT_DIR}/artifacts/external-peer"
NAMESPACE="external-peer-e2e"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/syncthing-peer-e2e.XXXXXX")"

cleanup() {
  local result=$?
  if (( result != 0 )); then
    mkdir -p "$ARTIFACTS"
    kubectl --context "kind-${CLUSTER_NAME}" get pods,pvc -A -o wide >"$ARTIFACTS/resources.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" get syncthingvolumes,syncthingpeers -o yaml >"$ARTIFACTS/replicas.yaml" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" get events -A --sort-by=.metadata.creationTimestamp >"$ARTIFACTS/events.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" logs -n csi-syncthing -l app.kubernetes.io/name=csi-driver-syncthing-node --all-containers --prefix >"$ARTIFACTS/node-logs.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" logs -n csi-syncthing -l app.kubernetes.io/name=csi-driver-syncthing-csi-controller --all-containers --prefix >"$ARTIFACTS/controller-logs.txt" 2>&1 || true
    docker logs "$PEER_CONTAINER" >"$ARTIFACTS/external-logs.txt" 2>&1 || true
  fi
  docker rm -f "$PEER_CONTAINER" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
  return "$result"
}
trap cleanup EXIT

for tool in docker kind kubectl helm curl jq openssl; do
  command -v "$tool" >/dev/null || { echo "Missing required tool: $tool" >&2; exit 1; }
done

# Build before starting the cluster to avoid compiler/etcd resource contention.
docker build --target manager -t "$IMAGE" "$ROOT_DIR"
if ! kind get clusters | grep -Fxq "$CLUSTER_NAME"; then
  kind create cluster --name "$CLUSTER_NAME" --image kindest/node:v1.34.0 --config "$ROOT_DIR/integration-tests/external-peer/kind.yaml" --wait 5m
fi
k() { kubectl --context "kind-${CLUSTER_NAME}" "$@"; }
wait_until() {
  local description="$1"
  shift
  local deadline=$((SECONDS + 300))
  until "$@"; do
    if (( SECONDS >= deadline )); then echo "Timed out: $description" >&2; return 1; fi
    sleep 2
  done
}

kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"
k apply -f "$ROOT_DIR/config/crds/"
helm upgrade --install csi-driver-syncthing "$ROOT_DIR/config" --kube-context "kind-${CLUSTER_NAME}" \
  --namespace csi-syncthing --create-namespace --set image.repository=csi-driver-syncthing \
  --set image.tag=external-peer-e2e --set image.pullPolicy=IfNotPresent
k rollout restart daemonset/csi-driver-syncthing-node deployment/csi-driver-syncthing-csi-controller -n csi-syncthing
k rollout status daemonset/csi-driver-syncthing-node -n csi-syncthing --timeout=5m
k rollout status deployment/csi-driver-syncthing-csi-controller -n csi-syncthing --timeout=5m
k create namespace "$NAMESPACE" --dry-run=client -o yaml | k apply -f -

API_KEY="$(openssl rand -hex 24)"
docker run -d --rm --name "$PEER_CONTAINER" --network kind \
  -e STGUIADDRESS=http://0.0.0.0:8384 -e STGUIAPIKEY="$API_KEY" "$SYNCTHING_IMAGE" >/dev/null
PEER_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$PEER_CONTAINER")"
api() { curl --fail --silent --show-error --connect-timeout 3 --max-time 30 -H "X-API-Key: ${API_KEY}" "http://${PEER_IP}:8384/rest/$1" "${@:2}"; }
wait_until "external daemon startup" api system/status >"$TMP_DIR/identity.json"
DEVICE_ID="$(jq -r .myID "$TMP_DIR/identity.json")"
docker exec -u 1000:1000 "$PEER_CONTAINER" sh -c 'mkdir -p /var/syncthing/documents /var/syncthing/empty /var/syncthing/managed; echo existing-data > /var/syncthing/documents/hello.txt; echo removable > /var/syncthing/documents/remove-me.txt'
docker exec -u 1000:1000 "$PEER_CONTAINER" syncthing generate --home=/var/syncthing/foreign >/dev/null
foreign_device_id() {
  docker exec -u 1000:1000 "$PEER_CONTAINER" sh -c 'syncthing device-id --home=/var/syncthing/foreign 2>/dev/null || syncthing serve --device-id --home=/var/syncthing/foreign'
}
FOREIGN_ID="$(foreign_device_id)"
api config/devices -X POST -H 'Content-Type: application/json' -d "{\"deviceID\":\"$FOREIGN_ID\",\"name\":\"unrelated-device\",\"addresses\":[\"tcp://127.0.0.1:65500\"]}"
api config/defaults/folder >"$TMP_DIR/default-folder.json"
for folder in documents empty-share; do
  folder_path="/var/syncthing/documents"
  [[ "$folder" == empty-share ]] && folder_path="/var/syncthing/empty"
  jq --arg id "$folder" --arg path "$folder_path" --arg foreign "$FOREIGN_ID" \
    '.id=$id | .label="existing external share" | .path=$path | .type="sendreceive" | .devices=[{deviceID:$foreign}] | .versioning.type="simple" | .versioning.params={keep:"3"}' \
    "$TMP_DIR/default-folder.json" >"$TMP_DIR/folder.json"
  api config/folders -X POST -H 'Content-Type: application/json' --data-binary "@$TMP_DIR/folder.json"
done
k create secret generic external-api -n csi-syncthing --from-literal=apiKey="$API_KEY" --dry-run=client -o yaml | k apply -f -
cat <<EOF | k apply -f -
apiVersion: syncthing-storage.sorend.github.com/v1alpha1
kind: SyncthingPeer
metadata:
  name: external-fixture
spec:
  deviceID: $DEVICE_ID
  addresses: ["tcp://${PEER_IP}:22000"]
  folderRoot: /var/syncthing/managed
  allowedNamespaces: [$NAMESPACE]
  api:
    url: http://${PEER_IP}:8384
    allowHTTP: true
    credentials:
      secretRef: {name: external-api, key: apiKey}
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: external-import
provisioner: csi.syncthing.io
parameters:
  externalPeer: external-fixture
  externalMode: existing
  syncMode: bidirectional
  externalReclaimPolicy: Delete
  initialSync: wait
  replicaRetention: 5s
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: external-managed
provisioner: csi.syncthing.io
parameters:
  externalPeer: external-fixture
  externalMode: managed
  syncMode: bidirectional
  externalReclaimPolicy: Delete
  initialSync: wait
  replicaRetention: 5s
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: external-retain
provisioner: csi.syncthing.io
parameters:
  externalPeer: external-fixture
  externalMode: existing
  syncMode: bidirectional
  externalReclaimPolicy: Retain
  initialSync: wait
  replicaRetention: 5s
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
EOF
k wait syncthingpeer/external-fixture --for=jsonpath='{.status.ready}'=true --timeout=2m
if [[ "$(k auth can-i get secrets -n csi-syncthing --as=system:serviceaccount:csi-syncthing:csi-driver-syncthing-node-agent)" != no ]]; then echo "Node agent can read peer credentials" >&2; exit 1; fi
if [[ "$(k auth can-i get secrets -n default --as=system:serviceaccount:csi-syncthing:csi-driver-syncthing-controller)" != no ]]; then echo "Controller has cluster-wide Secret access" >&2; exit 1; fi

create_claim() {
  local name="$1" class="$2" folder="$3"
  cat <<EOF | k apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: $name
  namespace: $NAMESPACE
  annotations:
    syncthing-storage.sorend.github.com/external-folder-id: "$folder"
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: $class
  resources:
    requests: {storage: 1Gi}
EOF
}
create_pod() {
  local name="$1" claim="$2" worker="$3"
  cat <<EOF | k apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: $NAMESPACE
spec:
  nodeSelector:
    kubernetes.io/hostname: $worker
  containers:
    - name: app
      image: busybox:1.36
      command: [sh, -c, "sleep 3600"]
      volumeMounts: [{name: data, mountPath: /data}]
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: $claim}
EOF
}
ready_pod() { k wait -n "$NAMESPACE" "pod/$1" --for=condition=Ready --timeout=5m; }
claim_handle() { local pv; pv="$(k get pvc "$1" -n "$NAMESPACE" -o jsonpath='{.spec.volumeName}')"; k get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}'; }
remote_file() { docker exec "$PEER_CONTAINER" sh -c "$1"; }
folder_missing() { [[ "$(curl --silent -o /dev/null -w '%{http_code}' -H "X-API-Key: ${API_KEY}" "http://${PEER_IP}:8384/rest/config/folders/$1")" == 404 ]]; }

create_claim documents external-import documents
create_pod first documents "${CLUSTER_NAME}-worker"
ready_pod first
[[ "$(k exec -n "$NAMESPACE" first -- cat /data/hello.txt)" == existing-data ]]
k exec -n "$NAMESPACE" first -- sh -c 'echo from-pod > /data/from-pod.txt; rm /data/remove-me.txt'
wait_until "bidirectional writes and file deletion" remote_file 'test -f /var/syncthing/documents/from-pod.txt && ! test -e /var/syncthing/documents/remove-me.txt'
docker exec -u 1000:1000 "$PEER_CONTAINER" sh -c 'echo from-external > /var/syncthing/documents/from-external.txt'
api db/scan?folder=documents -X POST
wait_until "incoming external edits" k exec -n "$NAMESPACE" first -- test -f /data/from-external.txt
HANDLE="$(claim_handle documents)"
k delete pod first -n "$NAMESPACE" --wait=true
create_pod second documents "${CLUSTER_NAME}-worker2"
ready_pod second
[[ "$(k exec -n "$NAMESPACE" second -- cat /data/from-pod.txt)" == from-pod ]]
[[ "$(k exec -n "$NAMESPACE" second -- cat /data/from-external.txt)" == from-external ]]
k delete pod second -n "$NAMESPACE" --wait=true
k delete pvc documents -n "$NAMESPACE" --wait=true
k wait "syncthingvolume/$HANDLE" --for=delete --timeout=5m
wait_until "external content deletion" remote_file '! test -e /var/syncthing/documents/hello.txt && ! test -e /var/syncthing/documents/from-pod.txt && ! test -e /var/syncthing/documents/from-external.txt'
api config/folders/documents | jq -e --arg foreign "$FOREIGN_ID" '.path=="/var/syncthing/documents" and .label=="existing external share" and .type=="sendreceive" and .versioning.type=="simple" and ([.devices[].deviceID] | index($foreign) != null)' >/dev/null

create_claim empty external-retain empty-share
create_pod empty empty "${CLUSTER_NAME}-worker"
ready_pod empty
k exec -n "$NAMESPACE" empty -- sh -c 'echo retained-data > /data/retained.txt'
wait_until "external retained data" remote_file 'test -f /var/syncthing/empty/retained.txt'
HANDLE="$(claim_handle empty)"
k delete pod empty -n "$NAMESPACE" --wait=true
k delete pvc empty -n "$NAMESPACE" --wait=true
k wait "syncthingvolume/$HANDLE" --for=delete --timeout=5m
[[ "$(docker exec "$PEER_CONTAINER" cat /var/syncthing/empty/retained.txt)" == retained-data ]]
api config/folders/empty-share >/dev/null

create_claim managed external-managed ""
create_pod managed managed "${CLUSTER_NAME}-worker2"
ready_pod managed
HANDLE="$(claim_handle managed)"
k exec -n "$NAMESPACE" managed -- sh -c 'echo managed-data > /data/managed.txt'
wait_until "managed external replication" remote_file "test -f /var/syncthing/managed/$HANDLE/managed.txt"
k delete pod managed -n "$NAMESPACE" --wait=true
k delete pvc managed -n "$NAMESPACE" --wait=true
k wait "syncthingvolume/$HANDLE" --for=delete --timeout=5m
folder_missing "$HANDLE"

k delete syncthingpeer external-fixture --wait=true
echo "External peer e2e passed: import, empty source, bidirectional edits/deletions, rescheduling, retention, managed provisioning, and credential RBAC."
