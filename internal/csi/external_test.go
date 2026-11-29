package csi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func externalFixture(t *testing.T, folderExists bool) (*Controller, *csi.CreateVolumeRequest, client.Client) {
	t.Helper()
	id := strings.Repeat("AAAAAAA-", 7) + "AAAAAAA"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "key" {
			http.Error(w, "unauthorized", 401)
			return
		}
		if r.URL.Path == "/rest/system/status" {
			fmt.Fprintf(w, `{"myID":%q}`, id)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/rest/config/folders/") && folderExists {
			fmt.Fprint(w, `{"id":"documents","type":"sendreceive","paused":false}`)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = storage.AddToScheme(scheme)
	remote := &storage.SyncthingPeer{ObjectMeta: metav1.ObjectMeta{Name: "nas"}, Spec: storage.SyncthingPeerSpec{DeviceID: id, Addresses: []string{"tcp://nas:22000"}, FolderRoot: "/srv/volumes", AllowedNamespaces: []string{"app"}, API: storage.PeerAPI{URL: server.URL, AllowHTTP: true, Credentials: storage.PeerCredentials{SecretRef: storage.SecretKeyReference{Name: "credentials", Key: "apiKey"}}}}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "documents", Namespace: "app", UID: "claim-uid", Annotations: map[string]string{storage.ExternalFolderAnnotation: "documents"}}}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: "driver"}, Data: map[string][]byte{"apiKey": []byte("key")}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&storage.SyncthingVolume{}, remote).WithObjects(remote, claim, secret).Build()
	req := &csi.CreateVolumeRequest{Name: "pvc-claim-uid", CapacityRange: &csi.CapacityRange{RequiredBytes: 1024}, VolumeCapabilities: []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}}, Parameters: map[string]string{"externalPeer": "nas", "externalMode": "existing", "syncMode": "bidirectional", "csi.storage.k8s.io/pvc/namespace": "app", "csi.storage.k8s.io/pvc/name": "documents"}}
	return &Controller{Client: c, Reader: c, PeerNamespace: "driver"}, req, c
}

func TestImportIsIdempotentAndReservesFolderID(t *testing.T) {
	s, req, c := externalFixture(t, true)
	first, err := s.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.CreateVolume(context.Background(), req)
	if err != nil || first.Volume.VolumeId != second.GetVolume().GetVolumeId() {
		t.Fatalf("retry: %v, %v", second, err)
	}
	volume := &storage.SyncthingVolume{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: first.Volume.VolumeId}, volume); err != nil {
		t.Fatal(err)
	}
	if volume.Spec.FolderID != "documents" || volume.Spec.VolumeHandle == "documents" || volume.Spec.External.ReclaimPolicy != "Retain" || len(volume.Finalizers) == 0 {
		t.Fatalf("unexpected imported volume: %+v", volume)
	}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "second", Namespace: "app", UID: "second-uid", Annotations: map[string]string{storage.ExternalFolderAnnotation: "documents"}}}
	if err := c.Create(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	req.Name = "pvc-second-uid"
	req.Parameters["csi.storage.k8s.io/pvc/name"] = "second"
	if _, err := s.CreateVolume(context.Background(), req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate import: %v", err)
	}
}

func TestExternalProvisioningValidatesSourceAndPolicy(t *testing.T) {
	for _, tt := range []struct {
		name   string
		exists bool
		change func(*csi.CreateVolumeRequest, client.Client)
		code   codes.Code
	}{
		{"missing source", false, nil, codes.FailedPrecondition},
		{"missing metadata", true, func(r *csi.CreateVolumeRequest, _ client.Client) { delete(r.Parameters, "csi.storage.k8s.io/pvc/name") }, codes.InvalidArgument},
		{"identity mismatch", true, func(r *csi.CreateVolumeRequest, _ client.Client) { r.Name = "pvc-wrong-uid" }, codes.InvalidArgument},
		{"skip initial sync", true, func(r *csi.CreateVolumeRequest, _ client.Client) { r.Parameters["initialSync"] = "none" }, codes.InvalidArgument},
		{"implicit write policy", true, func(r *csi.CreateVolumeRequest, _ client.Client) { delete(r.Parameters, "syncMode") }, codes.InvalidArgument},
		{"invalid reclaim", true, func(r *csi.CreateVolumeRequest, _ client.Client) {
			r.Parameters["externalReclaimPolicy"] = "erase-folder"
		}, codes.InvalidArgument},
		{"unauthorized namespace", true, func(_ *csi.CreateVolumeRequest, c client.Client) {
			p := &storage.SyncthingPeer{}
			_ = c.Get(context.Background(), types.NamespacedName{Name: "nas"}, p)
			p.Spec.AllowedNamespaces = []string{"other"}
			_ = c.Update(context.Background(), p)
		}, codes.PermissionDenied},
		{"unauthorized folder", true, func(_ *csi.CreateVolumeRequest, c client.Client) {
			p := &storage.SyncthingPeer{}
			_ = c.Get(context.Background(), types.NamespacedName{Name: "nas"}, p)
			p.Spec.AllowedFolderIDs = []string{"other"}
			_ = c.Update(context.Background(), p)
		}, codes.PermissionDenied},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, req, c := externalFixture(t, tt.exists)
			if tt.change != nil {
				tt.change(req, c)
			}
			if _, err := s.CreateVolume(context.Background(), req); status.Code(err) != tt.code {
				t.Fatalf("error = %v, want %v", err, tt.code)
			}
			volumes := &storage.SyncthingVolumeList{}
			if err := c.List(context.Background(), volumes); err != nil {
				t.Fatal(err)
			}
			if len(volumes.Items) != 0 {
				t.Fatal("failed import allocated a volume")
			}
		})
	}
}

func TestImportRetryCannotRetargetPVC(t *testing.T) {
	s, req, c := externalFixture(t, true)
	if _, err := s.CreateVolume(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "app", Name: "documents"}, claim); err != nil {
		t.Fatal(err)
	}
	claim.Annotations[storage.ExternalFolderAnnotation] = "another-folder"
	if err := c.Update(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateVolume(context.Background(), req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("PVC was retargeted: %v", err)
	}
	delete(claim.Annotations, selectedFolderAnnotation)
	if err := c.Update(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateVolume(context.Background(), req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("removing the reservation retargeted the volume: %v", err)
	}
	volumes := &storage.SyncthingVolumeList{}
	if err := c.List(context.Background(), volumes); err != nil {
		t.Fatal(err)
	}
	if len(volumes.Items) != 1 {
		t.Fatal("retry allocated another volume")
	}
}

func TestManagedExternalVolumeAndImmutableRetry(t *testing.T) {
	s, req, _ := externalFixture(t, false)
	req.Parameters["externalMode"] = "managed"
	req.Parameters["externalReclaimPolicy"] = "Delete"
	response, err := s.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if response.Volume.VolumeContext["folderID"] != response.Volume.VolumeId {
		t.Fatal("managed volume did not allocate a new folder ID")
	}
	req.Parameters["externalReclaimPolicy"] = "Retain"
	if _, err := s.CreateVolume(context.Background(), req); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("changed policy accepted: %v", err)
	}
}

func TestExternalControllerReadinessRequiresCurrentNodeAcknowledgement(t *testing.T) {
	now := metav1.Now()
	v := &storage.SyncthingVolume{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Status: storage.SyncthingVolumeStatus{External: &storage.ExternalReplicaStatus{Configured: true, ObservedGeneration: 2, LastSeen: &now}}}
	if externalConfigured(v, "worker") {
		t.Fatal("configured folder without a synchronized worker was accepted")
	}
	v.Status.External.NodeCompletions = []storage.ExternalNodeCompletion{{NodeName: "worker", Ready: true}}
	if !externalConfigured(v, "worker") {
		t.Fatal("acknowledged worker was rejected")
	}
	v.Status.External.LastSeen = &metav1.Time{Time: time.Now().Add(-time.Minute)}
	if externalConfigured(v, "worker") {
		t.Fatal("stale source acknowledgement was accepted")
	}
}
