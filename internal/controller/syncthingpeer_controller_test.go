package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"github.com/sorend/csi-driver-syncthing/internal/agent"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type remoteFixture struct {
	mu         sync.Mutex
	folder     map[string]any
	status     agent.FolderStatus
	completion agent.Completion
	deletions  int
}

func peerFixture(t *testing.T) (*SyncthingPeerReconciler, *agent.Syncthing, *storage.SyncthingPeer, *storage.SyncthingVolume, []storage.SyncthingNode, *remoteFixture) {
	t.Helper()
	remote := &remoteFixture{folder: map[string]any{"id": "documents", "path": "/existing/documents", "label": "personal documents", "type": "sendreceive", "versioning": map[string]any{"type": "staggered"}, "futureSetting": true, "devices": []any{map[string]any{"deviceID": "foreign-device", "encryptionPassword": "preserve"}}}, status: agent.FolderStatus{State: "idle", LocalFiles: 1}, completion: agent.Completion{RemoteState: "valid", Completion: 100, Sequence: 7}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		remote.mu.Lock()
		defer remote.mu.Unlock()
		switch {
		case strings.HasPrefix(req.URL.Path, "/rest/config/devices/"):
			fmt.Fprint(w, `{"name":"manually-configured-device","addresses":["dynamic"]}`)
		case req.URL.Path == "/rest/db/status":
			_ = json.NewEncoder(w).Encode(remote.status)
		case req.URL.Path == "/rest/db/completion":
			_ = json.NewEncoder(w).Encode(remote.completion)
		case strings.HasPrefix(req.URL.Path, "/rest/config/folders/"):
			switch req.Method {
			case "GET":
				if remote.folder == nil {
					http.NotFound(w, req)
					return
				}
				_ = json.NewEncoder(w).Encode(remote.folder)
			case "PUT":
				_ = json.NewDecoder(req.Body).Decode(&remote.folder)
			case "DELETE":
				remote.deletions++
				remote.folder = nil
			default:
				t.Errorf("unexpected folder method: %s", req.Method)
			}
		case req.URL.Path == "/rest/config/folders" && req.Method == "POST":
			_ = json.NewDecoder(req.Body).Decode(&remote.folder)
		default:
			t.Errorf("unexpected API request: %s %s", req.Method, req.URL)
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	scheme := runtime.NewScheme()
	_ = storage.AddToScheme(scheme)
	p := &storage.SyncthingPeer{ObjectMeta: metav1.ObjectMeta{Name: "nas"}, Spec: storage.SyncthingPeerSpec{DeviceID: "remote-device", FolderRoot: "/managed/volumes"}}
	handle := storage.ImportedVolumeHandle("documents")
	v := &storage.SyncthingVolume{ObjectMeta: metav1.ObjectMeta{Name: handle, Generation: 1, Finalizers: []string{storage.VolumeProtectionFinalizer}}, Spec: storage.SyncthingVolumeSpec{VolumeHandle: handle, FolderID: "documents", InitialSync: storage.InitialSyncPolicy{Policy: "wait"}, External: &storage.ExternalVolume{PeerName: "nas", DeviceID: "remote-device", Mode: "existing", ReclaimPolicy: "Retain"}, DesiredReplicas: []storage.DesiredReplica{{NodeName: "worker", Mode: "active"}}}, Status: storage.SyncthingVolumeStatus{Replicas: []storage.ReplicaStatus{{NodeName: "worker", State: "Ready"}}}}
	now := metav1.Now()
	nodes := []storage.SyncthingNode{{ObjectMeta: metav1.ObjectMeta{Name: "worker"}, Spec: storage.SyncthingNodeSpec{DeviceID: "worker-device", Addresses: []string{"tcp://worker:22000"}}, Status: storage.SyncthingNodeStatus{Ready: true, ObservedDeviceID: "worker-device", LastSeen: &now}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(v, p).WithObjects(v, p).Build()
	return &SyncthingPeerReconciler{Client: c, Reader: c, Namespace: "driver"}, &agent.Syncthing{BaseURL: server.URL}, p, v, nodes, remote
}

func refreshVolume(t *testing.T, c client.Client, volume *storage.SyncthingVolume) {
	t.Helper()
	if err := c.Get(context.Background(), types.NamespacedName{Name: volume.Name}, volume); err != nil {
		t.Fatal(err)
	}
}

func TestImportedFolderPreservesConfigurationAndForeignMembership(t *testing.T) {
	r, s, p, v, nodes, remote := peerFixture(t)
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	if !v.Status.External.Configured || len(v.Status.External.OwnedDeviceIDs) != 1 || !v.Status.External.NodeCompletions[0].Ready || len(v.Status.Replicas) != 1 {
		t.Fatalf("unexpected observation: %+v", v.Status)
	}
	remote.mu.Lock()
	if remote.folder["path"] != "/existing/documents" || remote.folder["label"] != "personal documents" || remote.folder["futureSetting"] != true || !reflect.DeepEqual(remote.folder["versioning"], map[string]any{"type": "staggered"}) {
		t.Fatal("external folder settings were replaced")
	}
	remote.mu.Unlock()
	v.Spec.DesiredReplicas[0].Mode = "cache"
	if err := r.Client.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	v.Spec.DesiredReplicas = nil
	if err := r.Client.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	members := remote.folder["devices"].([]any)
	if len(members) != 1 || members[0].(map[string]any)["deviceID"] != "foreign-device" || members[0].(map[string]any)["encryptionPassword"] != "preserve" || remote.deletions != 0 {
		t.Fatalf("foreign membership was modified: %v", members)
	}
}

func TestImportedContentDeletionWaitsForAcknowledgementAndKeepsFolder(t *testing.T) {
	r, s, p, v, nodes, remote := peerFixture(t)
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	v.Spec.External.ReclaimPolicy = "Delete"
	v.Spec.DesiredReplicas = nil
	if err := r.Client.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.Client.Delete(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	v.Status.External.CleanupNode = "worker"
	v.Status.Replicas[0].Purged = true
	v.Status.Replicas[0].PurgeSequence = 10
	if err := r.Status().Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	remote.status.LocalFiles = 0
	remote.completion.Sequence = 9
	remote.mu.Unlock()
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	if v.Status.External.ContentsDeleted {
		t.Fatal("deletion was confirmed before the peer acknowledged the deletion sequence")
	}
	remote.mu.Lock()
	remote.completion.Sequence = 10
	remote.mu.Unlock()
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	if !v.Status.External.ContentsDeleted {
		t.Fatal("acknowledged deletion was not recorded")
	}
	v.Status.Replicas = nil
	if err := r.Status().Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	if !v.Status.External.CleanupComplete {
		t.Fatal("cleanup was not completed")
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	if remote.deletions != 0 || remote.folder == nil || remote.folder["path"] != "/existing/documents" {
		t.Fatal("imported sync registration was deleted")
	}
}

func TestManagedFolderCreationUsesConfiguredRoot(t *testing.T) {
	r, s, p, v, nodes, remote := peerFixture(t)
	v.Spec.External.Mode = "managed"
	if err := r.Client.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	remote.folder = nil
	remote.mu.Unlock()
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	if remote.folder["path"] != "/managed/volumes/"+v.Name || remote.folder["label"] != "syncthing-volume:"+v.Name {
		t.Fatalf("unexpected managed folder: %v", remote.folder)
	}
}

func TestMissingImportedFolderIsNotRecreated(t *testing.T) {
	r, s, p, v, nodes, remote := peerFixture(t)
	remote.mu.Lock()
	remote.folder = nil
	remote.mu.Unlock()
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err == nil {
		t.Fatal("missing import was silently initialized")
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	if remote.folder != nil {
		t.Fatal("missing imported folder was recreated")
	}
}

func TestManagedCleanupIsIdempotentAfterFolderRemoval(t *testing.T) {
	r, s, p, v, nodes, remote := peerFixture(t)
	v.Spec.External.Mode = "managed"
	v.Spec.External.ReclaimPolicy = "Delete"
	v.Spec.DesiredReplicas = nil
	if err := r.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	v.Status.External = &storage.ExternalReplicaStatus{ContentsDeleted: true}
	v.Status.Replicas = nil
	if err := r.Status().Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	remote.folder = nil
	remote.mu.Unlock()
	if err := r.reconcileExternal(context.Background(), s, p, v, nodes); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	if !v.Status.External.CleanupComplete {
		t.Fatal("cleanup could not recover after a successful folder DELETE and interrupted status update")
	}
}

func TestVolumeProtectionWaitsForExternalCleanup(t *testing.T) {
	r, _, _, v, _, _ := peerFixture(t)
	v.Spec.DesiredReplicas = nil
	if err := r.Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	refreshVolume(t, r.Client, v)
	v.Status.Phase = "Deleting"
	v.Status.Replicas = nil
	v.Status.External = &storage.ExternalReplicaStatus{}
	if err := r.Status().Update(context.Background(), v); err != nil {
		t.Fatal(err)
	}
	volumeController := &SyncthingVolumeReconciler{Client: r.Client}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: v.Name}}
	result, err := volumeController.Reconcile(context.Background(), req)
	if err != nil || result.RequeueAfter == 0 {
		t.Fatalf("external cleanup was not awaited: %v, %v", result, err)
	}
	refreshVolume(t, r.Client, v)
	if !contains(v.Finalizers, storage.VolumeProtectionFinalizer) {
		t.Fatal("volume protection was removed before external cleanup")
	}
}

func TestPeerDeletionIsBlockedWhileReferenced(t *testing.T) {
	r, _, p, _, _, _ := peerFixture(t)
	p.Finalizers = []string{storage.PeerProtectionFinalizer}
	if err := r.Update(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: p.Name}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(context.Background(), types.NamespacedName{Name: p.Name}, p); err != nil {
		t.Fatal(err)
	}
	if len(p.Finalizers) == 0 || p.Status.Conditions[0].Reason != "InUse" {
		t.Fatalf("referenced peer deletion was not protected: %+v", p)
	}
}
