#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-syncthing-upgrade}"
IMAGE="csi-driver-syncthing:syncthing-upgrade"
OLD_VERSION="${SYNCTHING_UPGRADE_FROM:-1.29.2}"
NEW_VERSION="${SYNCTHING_UPGRADE_TO:-2.2.0}"
NEW_MAJOR="${NEW_VERSION%%.*}"
ARTIFACTS="${ROOT_DIR}/artifacts/syncthing-upgrade"
TEST_NAMESPACE="syncthing-upgrade-e2e"
NODE="${CLUSTER_NAME}-worker"

collect_diagnostics() {
  local result=$?
  if (( result != 0 )); then
    mkdir -p "$ARTIFACTS"
    kubectl --context "kind-${CLUSTER_NAME}" get pods -A -o wide >"$ARTIFACTS/resources.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" get syncthingnodes,syncthingvolumes,pvc -A -o yaml >"$ARTIFACTS/resources.yaml" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" get events -A --sort-by=.metadata.creationTimestamp >"$ARTIFACTS/events.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" logs -n csi-syncthing -l app.kubernetes.io/name=csi-driver-syncthing-node --all-containers --prefix >"$ARTIFACTS/node-logs.txt" 2>&1 || true
    kubectl --context "kind-${CLUSTER_NAME}" logs -n csi-syncthing -l app.kubernetes.io/name=csi-driver-syncthing-csi-controller --all-containers --prefix >"$ARTIFACTS/controller-logs.txt" 2>&1 || true
  fi
  return "$result"
}
trap collect_diagnostics EXIT

for tool in docker kind kubectl helm; do
  command -v "$tool" >/dev/null || { echo "Missing required tool: $tool" >&2; exit 1; }
done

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
node_ready() {
  local version="$1"
  local ready current
  ready="$(k get syncthingnode "$NODE" -o jsonpath='{.status.ready}' 2>/dev/null || true)"
  current="$(k get syncthingnode "$NODE" -o jsonpath='{.status.syncthingVersion}' 2>/dev/null || true)"
  [[ "$ready" == true && "$current" == *"$version"* ]]
}
node_pod() {
  k get pods -n csi-syncthing -l app.kubernetes.io/name=csi-driver-syncthing-node --field-selector "spec.nodeName=${NODE}" -o jsonpath='{.items[0].metadata.name}'
}
syncthing_exec() {
  local pod
  pod="$(node_pod)"
  k exec -n csi-syncthing "$pod" -c syncthing -- "$@"
}
syncthing_healthy() {
  syncthing_exec curl --fail --silent --show-error http://127.0.0.1:8384/rest/noauth/health >/dev/null 2>&1
}
install_driver() {
  local version="$1"
  helm upgrade --install csi-driver-syncthing "$ROOT_DIR/config" --kube-context "kind-${CLUSTER_NAME}" \
    --namespace csi-syncthing --create-namespace \
    --set image.repository=csi-driver-syncthing --set image.tag=syncthing-upgrade --set image.pullPolicy=IfNotPresent \
    --set storageClass.initialSync=wait --set "images.syncthing.tag=${version}"
}

docker build --target manager -t "$IMAGE" "$ROOT_DIR"
if ! kind get clusters | grep -Fxq "$CLUSTER_NAME"; then
  kind create cluster --name "$CLUSTER_NAME" --image kindest/node:v1.34.0 --config "$ROOT_DIR/integration-tests/syncthing-upgrade/kind.yaml" --wait 5m
fi
kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"

k apply -f "$ROOT_DIR/config/crds/"
install_driver "$OLD_VERSION"
k rollout status daemonset/csi-driver-syncthing-node -n csi-syncthing --timeout=5m
k rollout status deployment/csi-driver-syncthing-csi-controller -n csi-syncthing --timeout=5m
wait_until "Syncthing ${OLD_VERSION} node readiness" node_ready "$OLD_VERSION"
OLD_DEVICE_ID="$(k get syncthingnode "$NODE" -o jsonpath='{.status.observedDeviceID}')"
[[ -n "$OLD_DEVICE_ID" ]] || { echo "SyncthingNode has no device ID" >&2; exit 1; }
syncthing_exec test -f /var/syncthing/config/cert.pem
syncthing_exec test -f /var/syncthing/config/config.xml
syncthing_exec sh -c 'test -n "$(ls -A /var/syncthing/data)"'
syncthing_exec touch /var/syncthing/data/upgrade-wipe-sentinel

k create namespace "$TEST_NAMESPACE" --dry-run=client -o yaml | k apply -f -
cat <<EOF | k apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: upgrade-data
  namespace: $TEST_NAMESPACE
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: syncthing
  resources:
    requests: {storage: 1Gi}
---
apiVersion: v1
kind: Pod
metadata:
  name: upgrade-writer
  namespace: $TEST_NAMESPACE
spec:
  nodeSelector:
    kubernetes.io/hostname: $NODE
  containers:
    - name: app
      image: busybox:1.36
      command: [sh, -c, "sleep 3600"]
      volumeMounts: [{name: data, mountPath: /data}]
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: upgrade-data}
EOF
k wait -n "$TEST_NAMESPACE" pod/upgrade-writer --for=condition=Ready --timeout=5m
k exec -n "$TEST_NAMESPACE" upgrade-writer -- sh -c 'echo before-upgrade > /data/upgrade.txt'
PV_NAME="$(k get pvc upgrade-data -n "$TEST_NAMESPACE" -o jsonpath='{.spec.volumeName}')"
FOLDER_ID="$(k get pv "$PV_NAME" -o jsonpath='{.spec.csi.volumeHandle}')"
[[ -n "$FOLDER_ID" ]] || { echo "Provisioned volume has no folder ID" >&2; exit 1; }

install_driver "$NEW_VERSION"
k rollout status daemonset/csi-driver-syncthing-node -n csi-syncthing --timeout=5m
wait_until "Syncthing ${NEW_VERSION} node readiness" node_ready "$NEW_VERSION"

# The old index is wiped once; identity, configuration, and synchronized data survive.
[[ "$(syncthing_exec cat /var/syncthing/syncthing-db-major)" == "$NEW_MAJOR" ]]
[[ "$(syncthing_exec sh -c 'if [ -e /var/syncthing/data/upgrade-wipe-sentinel ]; then echo present; else echo absent; fi')" == absent ]] || {
  echo "Old Syncthing index data was not wiped on major upgrade" >&2
  exit 1
}
syncthing_exec test -f /var/syncthing/config/cert.pem
syncthing_exec test -f /var/syncthing/config/config.xml
[[ "$(k get syncthingnode "$NODE" -o jsonpath='{.status.observedDeviceID}')" == "$OLD_DEVICE_ID" ]]
[[ "$(k exec -n "$TEST_NAMESPACE" upgrade-writer -- cat /data/upgrade.txt)" == before-upgrade ]]

API_KEY="$(syncthing_exec sh -c "sed -n 's:.*<apikey>\(.*\)</apikey>.*:\1:p' /var/syncthing/config/config.xml")"
[[ -n "$API_KEY" ]] || { echo "Could not read Syncthing API key" >&2; exit 1; }
syncthing_exec curl --fail --silent --show-error -H "X-API-Key: ${API_KEY}" \
  "http://127.0.0.1:8384/rest/config/folders/${FOLDER_ID}" | grep -F "/var/lib/csi-syncthing/volumes/${FOLDER_ID}" >/dev/null
syncthing_exec curl --fail --silent --show-error -X POST -H "X-API-Key: ${API_KEY}" \
  "http://127.0.0.1:8384/rest/db/scan?folder=${FOLDER_ID}" >/dev/null
folder_scanned() {
  local status
  status="$(syncthing_exec curl --fail --silent --show-error -H "X-API-Key: ${API_KEY}" \
    "http://127.0.0.1:8384/rest/db/status?folder=${FOLDER_ID}")"
  grep -Eq '"state"[[:space:]]*:[[:space:]]*"idle"' <<<"$status" &&
    grep -Eq '"localFiles"[[:space:]]*:[[:space:]]*[1-9][0-9]*' <<<"$status"
}
wait_until "post-upgrade Syncthing rescan" folder_scanned

# Restarting Syncthing 2.x must keep the rebuilt index when the marker matches.
syncthing_exec touch /var/syncthing/data/restart-sentinel
OLD_POD="$(node_pod)"
pod_replaced() { [[ "$(node_pod)" != "$OLD_POD" ]]; }
k delete pod -n csi-syncthing "$OLD_POD" --wait=true
wait_until "Syncthing pod replacement" pod_replaced
k rollout status daemonset/csi-driver-syncthing-node -n csi-syncthing --timeout=5m
wait_until "Syncthing API after restart" syncthing_healthy
wait_until "Syncthing ${NEW_VERSION} node readiness after restart" node_ready "$NEW_VERSION"
[[ "$(syncthing_exec cat /var/syncthing/syncthing-db-major)" == "$NEW_MAJOR" ]]
syncthing_exec test -e /var/syncthing/data/restart-sentinel
[[ "$(k exec -n "$TEST_NAMESPACE" upgrade-writer -- cat /data/upgrade.txt)" == before-upgrade ]]
[[ "$(k get syncthingnode "$NODE" -o jsonpath='{.status.observedDeviceID}')" == "$OLD_DEVICE_ID" ]]

echo "Syncthing upgrade e2e passed: ${OLD_VERSION} -> ${NEW_VERSION} wiped the old index once, preserved identity and volume data, and kept the rebuilt index across restart."
