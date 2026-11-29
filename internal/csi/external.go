package csi

import (
	"context"
	"fmt"
	"reflect"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"github.com/sorend/csi-driver-syncthing/internal/peer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const requestNameAnnotation = "syncthing-storage.sorend.github.com/request-name"
const selectedFolderAnnotation = "syncthing-storage.sorend.github.com/selected-external-folder-id"

func (s *Controller) reader() client.Reader {
	if s.Reader != nil {
		return s.Reader
	}
	return s.Client
}

func (s *Controller) createExternalVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	p := req.GetParameters()
	if p["externalPeer"] == "" {
		return nil, status.Error(codes.InvalidArgument, "externalPeer is required")
	}
	if p["externalMode"] != "managed" && p["externalMode"] != "existing" {
		return nil, status.Error(codes.InvalidArgument, "externalMode must be managed or existing")
	}
	if p["syncMode"] != "bidirectional" {
		return nil, status.Error(codes.InvalidArgument, "external volumes require explicit syncMode: bidirectional")
	}
	if p["initialSync"] != "" && p["initialSync"] != "wait" {
		return nil, status.Error(codes.InvalidArgument, "external volumes require initialSync: wait")
	}
	reclaim := p["externalReclaimPolicy"]
	if reclaim == "" {
		reclaim = "Retain"
	}
	if reclaim != "Retain" && reclaim != "Delete" {
		return nil, status.Error(codes.InvalidArgument, "externalReclaimPolicy must be Retain or Delete")
	}
	capacity := req.GetCapacityRange().GetRequiredBytes()
	limit := req.GetCapacityRange().GetLimitBytes()
	if capacity < 0 || limit < 0 || (limit > 0 && capacity > limit) || (capacity == 0 && limit == 0) {
		return nil, status.Error(codes.InvalidArgument, "invalid volume capacity")
	}
	if capacity == 0 {
		capacity = limit
	}
	var retention *storage.ReplicaRetention
	if p["replicaRetention"] != "" {
		retention = &storage.ReplicaRetention{AfterDetach: p["replicaRetention"]}
	}
	if err := validateRetention(retention); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	claim := &corev1.PersistentVolumeClaim{}
	if p["csi.storage.k8s.io/pvc/namespace"] == "" || p["csi.storage.k8s.io/pvc/name"] == "" {
		return nil, status.Error(codes.InvalidArgument, "external provisioning requires provisioner --extra-create-metadata")
	}
	if err := s.reader().Get(ctx, types.NamespacedName{Namespace: p["csi.storage.k8s.io/pvc/namespace"], Name: p["csi.storage.k8s.io/pvc/name"]}, claim); err != nil {
		return nil, status.Error(codes.NotFound, "PVC not found")
	}
	if claim.UID == "" || req.GetName() != "pvc-"+string(claim.UID) {
		return nil, status.Error(codes.InvalidArgument, "provisioning request does not match the PVC identity")
	}
	if !claim.DeletionTimestamp.IsZero() {
		return nil, status.Error(codes.Aborted, "PVC is being deleted")
	}
	remote := &storage.SyncthingPeer{}
	if err := s.reader().Get(ctx, types.NamespacedName{Name: p["externalPeer"]}, remote); err != nil {
		return nil, status.Error(codes.NotFound, "SyncthingPeer not found")
	}
	if !remote.DeletionTimestamp.IsZero() {
		return nil, status.Error(codes.FailedPrecondition, "SyncthingPeer is being deleted")
	}
	if err := peer.Validate(remote.Spec); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if !peer.Contains(remote.Spec.AllowedNamespaces, claim.Namespace) {
		return nil, status.Error(codes.PermissionDenied, "PVC namespace is not authorized by the SyncthingPeer")
	}
	name := safeVolumeName(req.GetName())
	folderID := name
	if p["externalMode"] == "existing" {
		folderID = claim.Annotations[storage.ExternalFolderAnnotation]
		if err := peer.ValidateFolderID(folderID); err != nil {
			return nil, status.Error(codes.InvalidArgument, "existing mode requires a valid external-folder-id PVC annotation")
		}
		if selected := claim.Annotations[selectedFolderAnnotation]; selected != "" && selected != folderID {
			return nil, status.Error(codes.AlreadyExists, "external folder selection is immutable once provisioning starts")
		}
		// Preserve CSI name idempotency even if a user removes the PVC reservation.
		allocated := &storage.SyncthingVolumeList{}
		if err := s.reader().List(ctx, allocated); err != nil {
			return nil, status.Error(codes.Internal, "cannot resolve existing provisioning request")
		}
		for _, existing := range allocated.Items {
			if existing.Annotations[requestNameAnnotation] == req.GetName() && existing.Spec.FolderID != folderID {
				return nil, status.Error(codes.AlreadyExists, "provisioning request already selected a different external folder")
			}
		}
		if len(remote.Spec.AllowedFolderIDs) > 0 && !peer.Contains(remote.Spec.AllowedFolderIDs, folderID) {
			return nil, status.Error(codes.PermissionDenied, "folder ID is not authorized by the SyncthingPeer")
		}
		// One atomic Kubernetes create reserves each folder ID across the cluster.
		name = storage.ImportedVolumeHandle(folderID)
	} else if remote.Spec.FolderRoot == "" {
		return nil, status.Error(codes.FailedPrecondition, "managed mode requires peer folderRoot")
	}
	if len(name) > 63 || !dnsLabelPattern.MatchString(name) {
		return nil, status.Error(codes.InvalidArgument, "invalid volume handle")
	}
	ext := &storage.ExternalVolume{PeerName: remote.Name, DeviceID: remote.Spec.DeviceID, Mode: p["externalMode"], ReclaimPolicy: reclaim}
	volume := &storage.SyncthingVolume{}
	err := s.reader().Get(ctx, types.NamespacedName{Name: name}, volume)
	if apierrors.IsNotFound(err) {
		syncthing, err := peer.Connect(ctx, s.reader(), s.PeerNamespace, remote.Spec)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		defer syncthing.Client.CloseIdleConnections()
		if ext.Mode == "existing" {
			folder, err := syncthing.FolderConfig(ctx, folderID)
			if err != nil {
				return nil, status.Error(codes.FailedPrecondition, "external folder does not exist or cannot be inspected")
			}
			if folder["id"] != folderID || folder["type"] != "sendreceive" || folder["paused"] == true {
				return nil, status.Error(codes.FailedPrecondition, "bidirectional import requires an unpaused sendreceive external folder")
			}
			if err := s.reserveImport(ctx, claim, folderID); err != nil {
				return nil, err
			}
		}
		volume = &storage.SyncthingVolume{ObjectMeta: metav1.ObjectMeta{Name: name,
			Finalizers:  []string{storage.VolumeProtectionFinalizer},
			Annotations: map[string]string{requestNameAnnotation: req.GetName(), "syncthing-storage.sorend.github.com/capacity-bytes": fmt.Sprint(capacity)}},
			Spec: storage.SyncthingVolumeSpec{VolumeHandle: name, FolderID: folderID, External: ext, InitialSync: storage.InitialSyncPolicy{Policy: "wait"}, Retention: retention}}
		if err := s.Client.Create(ctx, volume); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return nil, status.Error(codes.Internal, "cannot create external volume")
			}
			if err := s.reader().Get(ctx, types.NamespacedName{Name: name}, volume); err != nil {
				return nil, status.Error(codes.Internal, "cannot read existing external volume")
			}
		}
	} else if err != nil {
		return nil, status.Error(codes.Internal, "cannot read external volume")
	}
	if !volume.DeletionTimestamp.IsZero() {
		return nil, status.Error(codes.Aborted, "volume is being deleted")
	}
	if volume.Annotations[requestNameAnnotation] != req.GetName() || volume.Spec.FolderID != folderID || !reflect.DeepEqual(volume.Spec.External, ext) || !reflect.DeepEqual(volume.Spec.Retention, retention) || volume.Spec.InitialSync.Policy != "wait" || volume.Annotations["syncthing-storage.sorend.github.com/capacity-bytes"] != fmt.Sprint(capacity) {
		return nil, status.Error(codes.AlreadyExists, "folder is already imported or the volume request has changed")
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: name, CapacityBytes: capacity, VolumeContext: map[string]string{"folderID": folderID}}}, nil
}

// Reserve the source on the PVC before allocating the folder-ID-named volume.
// Optimistic locking prevents concurrent retries with changed annotations from
// allocating different volumes for the same CSI provisioning name.
func (s *Controller) reserveImport(ctx context.Context, claim *corev1.PersistentVolumeClaim, folderID string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.PersistentVolumeClaim{}
		if err := s.reader().Get(ctx, client.ObjectKeyFromObject(claim), current); err != nil {
			return err
		}
		if current.UID != claim.UID || !current.DeletionTimestamp.IsZero() || current.Annotations[storage.ExternalFolderAnnotation] != folderID {
			return status.Error(codes.Aborted, "PVC identity or folder selection changed during provisioning")
		}
		if selected := current.Annotations[selectedFolderAnnotation]; selected != "" {
			if selected != folderID {
				return status.Error(codes.AlreadyExists, "PVC already reserved another external folder")
			}
			return nil
		}
		before := current.DeepCopy()
		if current.Annotations == nil {
			current.Annotations = make(map[string]string)
		}
		current.Annotations[selectedFolderAnnotation] = folderID
		return s.Client.Patch(ctx, current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	})
}

func externalConfigured(volume *storage.SyncthingVolume, nodeName string) bool {
	observed := volume.Status.External
	if observed == nil || !observed.Configured || observed.ObservedGeneration != volume.Generation || observed.LastSeen == nil || time.Since(observed.LastSeen.Time) >= 45*time.Second {
		return false
	}
	for _, completion := range observed.NodeCompletions {
		if completion.NodeName == nodeName && completion.Ready {
			return true
		}
	}
	return false
}
