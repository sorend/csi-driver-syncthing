package controller

import (
	"context"
	"fmt"
	"path"
	"reflect"
	"sort"
	"time"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"github.com/sorend/csi-driver-syncthing/internal/agent"
	"github.com/sorend/csi-driver-syncthing/internal/peer"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// SyncthingPeerReconciler serializes configuration changes per external daemon.
// Node agents never receive the management credentials.
type SyncthingPeerReconciler struct {
	client.Client
	Reader    client.Reader
	Namespace string
}

func (r *SyncthingPeerReconciler) reader() client.Reader {
	if r.Reader != nil {
		return r.Reader
	}
	return r.Client
}

func (r *SyncthingPeerReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	remote := &storage.SyncthingPeer{}
	if err := r.Get(ctx, req.NamespacedName, remote); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	volumes := &storage.SyncthingVolumeList{}
	if err := r.List(ctx, volumes); err != nil {
		return reconcile.Result{}, err
	}
	var selected []*storage.SyncthingVolume
	for i := range volumes.Items {
		v := &volumes.Items[i]
		if v.Spec.External != nil && v.Spec.External.PeerName == remote.Name {
			selected = append(selected, v)
		}
	}
	if !remote.DeletionTimestamp.IsZero() {
		if len(selected) > 0 {
			before := remote.DeepCopy()
			meta.SetStatusCondition(&remote.Status.Conditions, metav1.Condition{Type: "DeletionBlocked", Status: metav1.ConditionTrue, Reason: "InUse", Message: "Peer deletion is blocked by referencing volumes", ObservedGeneration: remote.Generation})
			if err := r.Status().Patch(ctx, remote, client.MergeFrom(before)); err != nil {
				return reconcile.Result{}, err
			}
			// Continue managing existing volumes so their cleanup can release references.
		} else {
			controllerutil.RemoveFinalizer(remote, storage.PeerProtectionFinalizer)
			return reconcile.Result{}, r.Update(ctx, remote)
		}
	}
	if !controllerutil.ContainsFinalizer(remote, storage.PeerProtectionFinalizer) {
		controllerutil.AddFinalizer(remote, storage.PeerProtectionFinalizer)
		if err := r.Update(ctx, remote); err != nil {
			return reconcile.Result{}, err
		}
	}
	s, err := peer.Connect(ctx, r.reader(), r.Namespace, remote.Spec)
	if err != nil {
		if err := r.publishPeer(ctx, remote, false, "ManagementUnavailable", err.Error(), ""); err != nil {
			return reconcile.Result{}, err
		}
		for _, volume := range selected {
			if err := r.externalFailure(ctx, volume.Name, "ManagementUnavailable"); err != nil {
				return reconcile.Result{}, err
			}
		}
		return reconcile.Result{RequeueAfter: 10 * time.Second}, nil
	}
	defer s.Client.CloseIdleConnections()
	version, err := s.Version(ctx)
	if err != nil {
		version = ""
	}
	if err := r.publishPeer(ctx, remote, true, "IdentityVerified", "Management API identity matches spec.deviceID", version); err != nil {
		return reconcile.Result{}, err
	}
	nodes := &storage.SyncthingNodeList{}
	if err := r.List(ctx, nodes); err != nil {
		return reconcile.Result{}, err
	}
	for _, volume := range selected {
		if volume.Spec.External.DeviceID != remote.Spec.DeviceID {
			if err := r.externalFailure(ctx, volume.Name, "IdentityChanged"); err != nil {
				return reconcile.Result{}, err
			}
			continue
		}
		if err := r.reconcileExternal(ctx, s, remote, volume, nodes.Items); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "External volume reconciliation failed", "volume", volume.Name, "peer", remote.Name)
			if err := r.externalFailure(ctx, volume.Name, "ReconciliationFailed"); err != nil {
				return reconcile.Result{}, err
			}
		}
	}
	return reconcile.Result{RequeueAfter: 10 * time.Second}, nil
}

func (r *SyncthingPeerReconciler) publishPeer(ctx context.Context, remote *storage.SyncthingPeer, ready bool, reason, message, version string) error {
	before := remote.DeepCopy()
	remote.Status.Ready = ready
	if ready {
		remote.Status.ObservedDeviceID = remote.Spec.DeviceID
		remote.Status.SyncthingVersion = version
		now := metav1.Now()
		remote.Status.LastSeen = &now
	}
	conditionStatus := metav1.ConditionFalse
	if ready {
		conditionStatus = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&remote.Status.Conditions, metav1.Condition{Type: "Ready", Status: conditionStatus, Reason: reason, Message: message, ObservedGeneration: remote.Generation})
	return r.Status().Patch(ctx, remote, client.MergeFrom(before))
}

func (r *SyncthingPeerReconciler) patchExternal(ctx context.Context, name string, mutate func(*storage.ExternalReplicaStatus)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		volume := &storage.SyncthingVolume{}
		if err := r.reader().Get(ctx, types.NamespacedName{Name: name}, volume); err != nil {
			return err
		}
		before := volume.DeepCopy()
		if volume.Status.External == nil {
			volume.Status.External = &storage.ExternalReplicaStatus{}
		}
		mutate(volume.Status.External)
		if reflect.DeepEqual(before.Status.External, volume.Status.External) {
			return nil
		}
		return r.Status().Patch(ctx, volume, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	})
}

func (r *SyncthingPeerReconciler) externalFailure(ctx context.Context, name, reason string) error {
	return r.patchExternal(ctx, name, func(observed *storage.ExternalReplicaStatus) {
		observed.Configured = false
		observed.NodeCompletions = nil
		observed.Reason = reason
	})
}

func usableNode(node storage.SyncthingNode) bool {
	return node.DeletionTimestamp.IsZero() && node.Status.Ready && node.Spec.DeviceID != "" && node.Spec.DeviceID == node.Status.ObservedDeviceID && node.Status.LastSeen != nil && time.Since(node.Status.LastSeen.Time) < 45*time.Second
}

func (r *SyncthingPeerReconciler) reconcileExternal(ctx context.Context, s *agent.Syncthing, remote *storage.SyncthingPeer, volume *storage.SyncthingVolume, nodes []storage.SyncthingNode) error {
	if err := peer.ValidateFolderID(volume.Spec.FolderID); err != nil {
		return err
	}
	if volume.Name != volume.Spec.VolumeHandle {
		return fmt.Errorf("volume handle must match resource name")
	}
	if volume.Spec.External.Mode == "existing" && volume.Name != storage.ImportedVolumeHandle(volume.Spec.FolderID) {
		return fmt.Errorf("imported volume handle must reserve its folder ID")
	}
	if volume.Spec.External.Mode != "managed" && volume.Spec.External.Mode != "existing" {
		return fmt.Errorf("unsupported external mode")
	}
	if volume.Spec.External.ReclaimPolicy != "Retain" && volume.Spec.External.ReclaimPolicy != "Delete" {
		return fmt.Errorf("unsupported external reclaim policy")
	}
	if volume.Spec.InitialSync.Policy != "wait" {
		return fmt.Errorf("external volumes require initialSync wait")
	}
	if volume.Status.External == nil {
		volume.Status.External = &storage.ExternalReplicaStatus{}
	}
	observed := volume.Status.External
	deleting := !volume.DeletionTimestamp.IsZero()
	purge := deleting && volume.Spec.External.ReclaimPolicy == "Delete" && !observed.ContentsDeleted
	if purge && observed.CleanupNode == "" {
		// Prefer an existing complete copy, otherwise synchronize a fresh worker.
		for _, replica := range volume.Status.Replicas {
			for _, node := range nodes {
				if replica.NodeName == node.Name && usableNode(node) && (replica.State == "Ready" || replica.State == "Cached" || replica.Purged) {
					observed.CleanupNode = node.Name
					break
				}
			}
			if observed.CleanupNode != "" {
				break
			}
		}
		if observed.CleanupNode == "" {
			for _, node := range nodes {
				if usableNode(node) {
					observed.CleanupNode = node.Name
					break
				}
			}
		}
		if observed.CleanupNode == "" {
			return fmt.Errorf("no usable worker is available to delete synchronized contents")
		}
		if err := r.patchExternal(ctx, volume.Name, func(current *storage.ExternalReplicaStatus) { current.CleanupNode = observed.CleanupNode }); err != nil {
			return err
		}
	}
	folder, err := s.FolderConfig(ctx, volume.Spec.FolderID)
	if err == agent.ErrNotFound && volume.Spec.External.Mode == "managed" && !deleting {
		if remote.Spec.FolderRoot == "" {
			return fmt.Errorf("managed peer requires folderRoot")
		}
		if err := s.EnsureFolder(ctx, agent.Folder{ID: volume.Spec.FolderID, Label: "syncthing-volume:" + volume.Name, Path: path.Join(remote.Spec.FolderRoot, volume.Spec.VolumeHandle), Type: "sendreceive"}); err != nil {
			return err
		}
		folder, err = s.FolderConfig(ctx, volume.Spec.FolderID)
	}
	if err == agent.ErrNotFound && volume.Spec.External.Mode == "managed" && deleting && observed.ContentsDeleted && replicasRemoved(volume.Status.Replicas) {
		return r.patchExternal(ctx, volume.Name, func(current *storage.ExternalReplicaStatus) { current.CleanupComplete = true })
	}
	if err != nil {
		return fmt.Errorf("external folder is missing or unavailable")
	}
	if folder["id"] != volume.Spec.FolderID {
		return fmt.Errorf("external folder identity does not match the requested folder")
	}
	if folder["type"] != "sendreceive" || folder["paused"] == true {
		return fmt.Errorf("external folder must remain an unpaused sendreceive folder")
	}
	if volume.Spec.External.Mode == "managed" && (folder["label"] != "syncthing-volume:"+volume.Name || folder["path"] != path.Join(remote.Spec.FolderRoot, volume.Spec.VolumeHandle)) {
		return fmt.Errorf("managed folder configuration is not owned by this volume")
	}
	known := make(map[string]storage.SyncthingNode, len(nodes))
	for _, node := range nodes {
		known[node.Name] = node
	}
	wanted := make(map[string]storage.SyncthingNode)
	addNode := func(name string) error {
		node, ok := known[name]
		if !ok || node.Spec.DeviceID == "" || node.Spec.DeviceID != node.Status.ObservedDeviceID {
			return fmt.Errorf("node %q has no verified device identity", name)
		}
		wanted[node.Spec.DeviceID] = node
		return nil
	}
	if !deleting {
		for _, replica := range volume.Spec.DesiredReplicas {
			if err := addNode(replica.NodeName); err != nil {
				return err
			}
		}
	} else if purge {
		if err := addNode(observed.CleanupNode); err != nil {
			return err
		}
	} else if !observed.ContentsDeleted {
		// Keep sharing until retained local copies have flushed their last changes.
		for _, replica := range volume.Status.Replicas {
			if replica.State != "Absent" {
				if err := addNode(replica.NodeName); err != nil {
					return err
				}
			}
		}
	}
	for _, node := range wanted {
		if err := s.AddDevice(ctx, agent.Device{DeviceID: node.Spec.DeviceID, Name: "kube-" + node.Name, Addresses: node.Spec.Addresses}); err != nil {
			return err
		}
	}
	existing, _ := folder["devices"].([]any)
	members := make(map[string]bool)
	for _, entry := range existing {
		if device, ok := entry.(map[string]any); ok {
			if id, ok := device["deviceID"].(string); ok {
				members[id] = true
			}
		}
	}
	owned := append([]string(nil), observed.OwnedDeviceIDs...)
	for id := range wanted {
		if !members[id] && !peer.Contains(owned, id) {
			owned = append(owned, id)
		}
	}
	sort.Strings(owned)
	// Write ownership before the remote PUT so a crash cannot orphan an addition.
	if err := r.patchExternal(ctx, volume.Name, func(current *storage.ExternalReplicaStatus) { current.OwnedDeviceIDs = owned }); err != nil {
		return err
	}
	updated := make([]any, 0, len(existing)+len(wanted))
	for _, entry := range existing {
		device, _ := entry.(map[string]any)
		id, _ := device["deviceID"].(string)
		if _, keep := wanted[id]; keep || !peer.Contains(owned, id) {
			updated = append(updated, entry)
		}
	}
	ids := make([]string, 0, len(wanted))
	for id := range wanted {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if !members[id] {
			updated = append(updated, map[string]any{"deviceID": id})
		}
	}
	if !reflect.DeepEqual(existing, updated) {
		folder["devices"] = updated
		if err := s.UpdateFolderConfig(ctx, volume.Spec.FolderID, folder); err != nil {
			return err
		}
	}
	folderStatus, err := s.FolderStatus(ctx, volume.Spec.FolderID)
	if err != nil {
		return err
	}
	var completions []storage.ExternalNodeCompletion
	for _, id := range ids {
		completion, err := s.DeviceCompletion(ctx, volume.Spec.FolderID, id)
		if err != nil {
			return err
		}
		ready := completion.RemoteState == "valid" && completion.Completion >= 100 && completion.NeedBytes == 0 && completion.NeedItems == 0 && completion.NeedDeletes == 0 && folderStatus.State == "idle" && folderStatus.PullErrors == 0 && folderStatus.NeedTotalItems == 0
		completions = append(completions, storage.ExternalNodeCompletion{NodeName: wanted[id].Name, Ready: ready, Sequence: completion.Sequence})
	}
	contentsDeleted := observed.ContentsDeleted
	if purge {
		for _, replica := range volume.Status.Replicas {
			for _, completion := range completions {
				if replica.NodeName == observed.CleanupNode && replica.Purged && replica.NodeName == completion.NodeName && completion.Ready && completion.Sequence >= replica.PurgeSequence && folderStatus.LocalFiles == 0 && folderStatus.LocalDirectories == 0 && folderStatus.LocalSymlinks == 0 {
					contentsDeleted = true
				}
			}
		}
	}
	cleanupComplete := deleting && !purge && len(wanted) == 0 && replicasRemoved(volume.Status.Replicas)
	if cleanupComplete && volume.Spec.External.Mode == "managed" && volume.Spec.External.ReclaimPolicy == "Delete" {
		if err := s.RemoveFolder(ctx, volume.Spec.FolderID); err != nil {
			return err
		}
	}
	return r.patchExternal(ctx, volume.Name, func(current *storage.ExternalReplicaStatus) {
		current.Configured = true
		current.ObservedGeneration = volume.Generation
		now := metav1.Now()
		current.LastSeen = &now
		current.Reason = "Reconciled"
		current.NodeCompletions = completions
		current.ContentsDeleted = contentsDeleted
		current.CleanupComplete = cleanupComplete
	})
}

func (r *SyncthingPeerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&storage.SyncthingPeer{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&storage.SyncthingVolume{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
			volume := object.(*storage.SyncthingVolume)
			if volume.Spec.External == nil {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: volume.Spec.External.PeerName}}}
		}), builder.WithPredicates(predicate.GenerationChangedPredicate{})).Complete(r)
}
