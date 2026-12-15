# External Syncthing volumes

An external instance can maintain a persistent copy of a PVC or supply an existing folder to import. Syncthing 1.x and 2.x daemons are both supported; their REST configuration endpoints are compatible with the driver. Pods still mount synchronized **node-local copies**, not a remote filesystem. Replication remains asynchronous; RWO does not prevent someone editing the external folder concurrently.

## Register and authenticate a peer

An administrator creates one cluster-scoped `SyncthingPeer` per external daemon. Obtain its device ID from **Actions → Show ID**, and its REST API key from **Actions → Settings → GUI**. Store the key in the driver's installation namespace (the Helm chart supplies `POD_NAMESPACE`; standalone managers can use `--peer-namespace`).

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: nas-api
  namespace: csi-syncthing
type: Opaque
stringData:
  apiKey: "<external-api-key>"
---
apiVersion: syncthing-storage.sorend.github.com/v1alpha1
kind: SyncthingPeer
metadata:
  name: nas
spec:
  deviceID: "<external-device-id>"
  addresses: ["tcp://nas.example.net:22000"]
  folderRoot: /srv/csi-volumes
  allowedNamespaces: [app]
  # Optional: restrict existing-folder imports to these IDs.
  allowedFolderIDs: [documents]
  api:
    url: https://nas-management.example.net:8384
    credentials:
      secretRef: {name: nas-api, key: apiKey}
```

Keep actual credential values out of Git. The controller sends `X-API-Key` and verifies `/rest/system/status` against the immutable expected device ID before changing configuration. Only the controller service account can read peer Secrets, and only in its installation namespace. Node agents and applications do not receive API keys. Credentials are reloaded on reconciliation, so updating the Secret supports rotation.

The API key controls the whole external daemon, not just the selected folder. Only administrators should be allowed to create peers, Secrets, StorageClasses, and volume resources. `allowedNamespaces` explicitly authorizes PVC namespaces; `allowedFolderIDs`, when present, restricts imports further. Omitting the folder allowlist grants authorized namespaces access to all existing folders on that peer.

Prefer a private HTTPS management endpoint reachable by the controller. For private/self-signed certificate trust, store the issuing CA or trusted server certificate in a Secret and add:

```yaml
spec:
  api:
    caSecretRef: {name: nas-ca, key: ca.crt}
```

TLS certificate verification cannot be disabled. HTTP requires an explicit `api.allowHTTP: true`, intended only for an independently protected network such as a VPN or isolated test network. Management redirects are not followed. The URL must identify an origin, with no embedded credentials, query, or path.

Workers need TCP connectivity to the peer transport address. Syncthing authenticates data connections using device identities, not the REST key. The controller configures the external side's sharing membership; worker agents configure their local side. No remote Kubernetes credentials or manual acceptance of each worker are required. Existing external device definitions are preserved and are not deleted during cleanup, because other shares may use them.

## Import an existing folder

The folder must already exist, be unpaused, and have type `sendreceive`. Use its **folder ID**, not its label or physical path. The driver will not change its type or recreate a missing folder.

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: syncthing-import
provisioner: csi.syncthing.io
parameters:
  externalPeer: nas
  externalMode: existing
  syncMode: bidirectional
  initialSync: wait
  replicaRetention: 24h
  externalReclaimPolicy: Retain
reclaimPolicy: Retain
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: documents
  namespace: app
  annotations:
    syncthing-storage.sorend.github.com/external-folder-id: documents
spec:
  storageClassName: syncthing-import
  accessModes: [ReadWriteOnce]
  resources:
    requests: {storage: 10Gi}
```

Mount this PVC normally. The first Pod waits until the worker has synchronized and the external daemon has acknowledged the worker's folder index. A completion percentage for an empty, disconnected worker is not sufficient. An actually empty external folder is supported.

The Helm chart enables the provisioner's `--extra-create-metadata`. The controller uses that metadata to read the PVC and validate its immutable UID. Changing the annotation after provisioning does not retarget the volume. Existing imports reserve a deterministic volume handle derived from the folder ID; another independent PVC cannot import the same folder ID in the cluster, even through a different peer. Arbitrary folder IDs are never used as local filesystem paths.

## Create a new externally replicated volume

Use a separate StorageClass with `externalMode: managed`; no folder annotation is needed:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: syncthing-nas
provisioner: csi.syncthing.io
parameters:
  externalPeer: nas
  externalMode: managed
  syncMode: bidirectional
  initialSync: wait
  replicaRetention: 24h
  externalReclaimPolicy: Delete
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
```

The peer needs a writable `folderRoot`. Syncthing creates the new folder at `<folderRoot>/<volumeHandle>` on the external host. Capacity requests remain advisory on both the worker and external filesystems. The driver does not adopt or overwrite a conflicting existing folder.

## Detach, retention, and deletion

Persistent external membership is recorded in `SyncthingVolume.spec.external`; `desiredReplicas` continues to describe worker attachments/caches. External membership is not subject to worker cache expiration.

- Application writes and **file deletions synchronize both ways**.
- Detach does not wait for an offline external daemon. A cached worker is not removed until a fresh scan's sequence has been acknowledged externally. An outage can therefore extend cache retention rather than discard unsynchronized changes.
- Existing mounted workloads continue local I/O during an outage. New attachments require fresh external confirmation; they do not silently initialize empty or unverified copies.
- Local replica removal first unregisters its local Syncthing folder, then removes local files. This does **not** broadcast a content deletion.
- A PV with Kubernetes reclaim policy `Retain` is not automatically passed to CSI `DeleteVolume`; its PV and driver metadata remain available for recovery.
- When CSI volume deletion is requested, `externalReclaimPolicy` decides what happens to external **contents**. Its default is `Retain`, independently of the PV reclaim policy. Set `Delete` explicitly to reclaim external contents too.
- With external `Retain`, sharing is kept until local copies have flushed their last changes, then only driver-added folder memberships are removed.
- With external `Delete`, an available worker synchronizes first, waits for participating local mounts to drain, deletes synchronized contents, and scans the resulting deletions. Cleanup waits for the external daemon to acknowledge that deletion sequence and report no remaining synchronized files/directories/symlinks. It can synchronize a fresh cleanup worker if no cached copy remains.
- **Imported external folder registrations are never deleted**, under either policy. The original folder ID, path, label, type, versioning, and unrelated sharing members remain.
- A driver-created managed folder registration may be removed after confirmed content deletion. Syncthing bookkeeping/versioned files are not purged by this workflow; versioning and snapshot retention remain administrator policies.

Cleanup is asynchronous and retained in the volume protection finalizer. An offline peer or unavailable worker leaves cleanup pending, rather than falsely confirming deletion. Peer deletion is blocked while volumes reference it, but existing volume cleanup continues. Do not remove finalizers to work around an outage unless you accept responsibility for manual recovery/cleanup.

## Static import and recovery

Recovery needs the external peer identity, folder ID, and a mapping to a volume handle. Re-register the same daemon and credentials. To recover an existing retained PV, rebind that PV rather than allocate a second independent PVC for its folder.

After losing the original cluster's metadata, an administrator can create a `SyncthingVolume` and a static CSI PV before binding a PVC. Imported handles must use the same reservation as dynamic imports:

```sh
FOLDER_ID=documents
HANDLE="st-import-$(printf '%s' "$FOLDER_ID" | sha256sum | cut -c1-40)"
```

Create the volume with `metadata.name` and `spec.volumeHandle` set to `$HANDLE`, `spec.folderID` set to the original ID, `spec.initialSync.policy: wait`, and:

```yaml
spec:
  external:
    peerName: nas
    deviceID: "<external-device-id>"
    mode: existing
    reclaimPolicy: Retain
```

Create a filesystem PV with `csi.driver: csi.syncthing.io`, `csi.volumeHandle: <HANDLE>`, `accessModes: [ReadWriteOnce]`, advisory capacity, and `persistentVolumeReclaimPolicy: Retain`. Bind a PVC using `spec.volumeName` and matching `storageClassName` (use `""` on both for a classless static import). The usual attachment flow then synchronizes from the retained external folder. Source identities and reclaim policies cannot be changed after volume creation.

## Observe and test

```sh
kubectl get syncthingpeers
kubectl get syncthingvolumes -o yaml
make test-race
make external-peer-e2e
```

Peer status reports management identity/availability. `SyncthingVolume.status.external` records ownership, configuration generation, fresh per-worker completion acknowledgements, and pending cleanup. Local replica status reports synchronization progress. Secret contents and remote API error bodies are not included in status or logs.

The external e2e target requires Docker, Kind, kubectl, Helm, curl, jq, and OpenSSL. It uses a dedicated three-node cluster and an off-cluster Syncthing container with authenticated HTTP on the private Docker test network. Tests cover existing and empty-folder imports, bidirectional file edits/deletions, rescheduling, retained data, destructive content reclaim without deleting the imported registration, managed provisioning, and credential RBAC. Run `make external-peer-e2e-clean` to remove the test cluster.
