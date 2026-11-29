package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
)

func externalSynced(volume *storage.SyncthingVolume, nodeName string, sequence int64) bool {
	observed := volume.Status.External
	if observed == nil || !observed.Configured || observed.ObservedGeneration != volume.Generation || observed.LastSeen == nil || time.Since(observed.LastSeen.Time) >= 45*time.Second {
		return false
	}
	for _, completion := range observed.NodeCompletions {
		if completion.NodeName == nodeName && completion.Ready && completion.Sequence >= sequence {
			return true
		}
	}
	return false
}

func (a *Agent) externalCanRemove(ctx context.Context, volume *storage.SyncthingVolume) (bool, error) {
	if volume.Status.External != nil && volume.Status.External.ContentsDeleted {
		return true, nil
	}
	if err := a.Syncthing.Scan(ctx, volume.Spec.FolderID); err != nil {
		return false, err
	}
	status, err := a.Syncthing.FolderStatus(ctx, volume.Spec.FolderID)
	if err != nil {
		return false, err
	}
	return status.State == "idle" && status.PullErrors == 0 && status.NeedTotalItems == 0 && externalSynced(volume, a.NodeName, status.Sequence), nil
}

func (a *Agent) reconcileExternalReplica(ctx context.Context, localID string, volume *storage.SyncthingVolume, nodes map[string]storage.SyncthingNode) error {
	if !filepath.IsAbs(a.VolumesDir) || filepath.Clean(a.VolumesDir) != a.VolumesDir || !strings.HasPrefix(a.VolumesDir, "/var/lib/csi-syncthing/") {
		return fmt.Errorf("volume root must be under /var/lib/csi-syncthing")
	}
	if volume.Name != volume.Spec.VolumeHandle || len(volume.Name) > 63 || !volumeHandlePattern.MatchString(volume.Name) || volume.Spec.FolderID == "" {
		return fmt.Errorf("invalid external volume identity")
	}
	if volume.Spec.External.Mode == "existing" && volume.Name != storage.ImportedVolumeHandle(volume.Spec.FolderID) {
		return fmt.Errorf("invalid imported folder reservation")
	}
	if volume.Spec.InitialSync.Policy != "wait" {
		return fmt.Errorf("external replicas require initialSync wait")
	}
	path := filepath.Join(a.VolumesDir, volume.Spec.VolumeHandle)
	mode := ""
	for _, replica := range volume.Spec.DesiredReplicas {
		if replica.NodeName == a.NodeName {
			mode = replica.Mode
			break
		}
	}
	previous, exists := replicaForNode(volume, a.NodeName)
	deleting := !volume.DeletionTimestamp.IsZero()
	cleanup := deleting && volume.Spec.External.ReclaimPolicy == "Delete" && volume.Status.External != nil && !volume.Status.External.ContentsDeleted && volume.Status.External.CleanupNode == a.NodeName
	if deleting {
		mode = ""
	}
	if cleanup {
		mode = "cleanup"
	}
	if exists && previous.State == "Removing" {
		if mode == "cache" {
			return a.expireCachedReplica(ctx, localID, volume, path)
		}
		return a.removeLocalReplica(ctx, localID, volume, path)
	}
	if mode == "" {
		if !exists || previous.State == "Absent" {
			return nil
		}
		if deleting && volume.Spec.External.ReclaimPolicy == "Delete" && (volume.Status.External == nil || !volume.Status.External.ContentsDeleted) {
			mounted, err := a.hasPublishedMount(volume.Spec.VolumeHandle)
			if err != nil || mounted {
				return err
			}
			if hasMountedChild("/var/lib/kubelet/pods", volume.Spec.VolumeHandle) {
				return nil
			}
			return a.publishReplica(ctx, volume, storage.ReplicaStatus{NodeName: a.NodeName, State: "Draining"})
		}
		canRemove, err := a.externalCanRemove(ctx, volume)
		if err != nil || !canRemove {
			return err
		}
		return a.removeLocalReplica(ctx, localID, volume, path)
	}
	if cleanup && previous.Purged {
		return nil
	}
	local, ok := nodes[a.NodeName]
	if !ok || !local.Status.Ready || local.Spec.DeviceID != localID || local.Status.ObservedDeviceID != localID {
		return fmt.Errorf("local Syncthing identity is not ready")
	}
	if mode == "cache" {
		mounted, err := a.hasPublishedMount(volume.Spec.VolumeHandle)
		if err != nil || mounted {
			return err
		}
		retention := time.Duration(0)
		if volume.Spec.Retention != nil && volume.Spec.Retention.AfterDetach != "" {
			retention, err = time.ParseDuration(volume.Spec.Retention.AfterDetach)
			if err != nil || retention < 0 {
				return fmt.Errorf("invalid replica retention")
			}
		}
		if exists && previous.State == "Cached" && (retention == 0 || (previous.LastTransitionTime != nil && time.Since(previous.LastTransitionTime.Time) >= retention)) {
			canRemove, err := a.externalCanRemove(ctx, volume)
			if err != nil {
				return err
			}
			if canRemove {
				return a.expireCachedReplica(ctx, localID, volume, path)
			}
		}
	}
	if err := createLocalVolumeDirectory(path); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(a.VolumesDir, ".ownership"), 0775); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(a.VolumesDir, ".ownership", volume.Spec.VolumeHandle), []byte(localID), 0664); err != nil {
		return err
	}
	remote := &storage.SyncthingPeer{}
	if err := a.Client.Get(ctx, types.NamespacedName{Name: volume.Spec.External.PeerName}, remote); err != nil {
		return err
	}
	if remote.Spec.DeviceID != volume.Spec.External.DeviceID || remote.Spec.DeviceID == localID {
		return fmt.Errorf("external device identity changed or matches the local daemon")
	}
	devices := []Device{{DeviceID: remote.Spec.DeviceID, Name: "external-" + remote.Name, Addresses: remote.Spec.Addresses}}
	for _, replica := range volume.Spec.DesiredReplicas {
		if replica.NodeName == a.NodeName {
			continue
		}
		node, ok := nodes[replica.NodeName]
		if !ok || node.Spec.DeviceID == "" || node.Spec.DeviceID != node.Status.ObservedDeviceID {
			return fmt.Errorf("node %q has no verified identity", replica.NodeName)
		}
		devices = append(devices, Device{DeviceID: node.Spec.DeviceID, Name: "kube-" + node.Name, Addresses: node.Spec.Addresses})
	}
	sort.Slice(devices, func(i, j int) bool { return devices[i].DeviceID < devices[j].DeviceID })
	members := make([]FolderDevice, 0, len(devices))
	for _, device := range devices {
		if err := a.Syncthing.EnsureDevice(ctx, device); err != nil {
			return err
		}
		members = append(members, FolderDevice{DeviceID: device.DeviceID})
	}
	if err := a.Syncthing.EnsureFolder(ctx, Folder{ID: volume.Spec.FolderID, Label: "syncthing-volume:" + volume.Name, Path: path, Type: "sendreceive", Devices: members}); err != nil {
		return err
	}
	if err := a.Syncthing.SetFolderPause(ctx, volume.Spec.FolderID, false); err != nil {
		return err
	}
	status, err := a.Syncthing.FolderStatus(ctx, volume.Spec.FolderID)
	if err != nil {
		return err
	}
	completion, err := a.Syncthing.Completion(ctx, volume.Spec.FolderID)
	if err != nil {
		return err
	}
	sourceCompletion, err := a.Syncthing.DeviceCompletion(ctx, volume.Spec.FolderID, remote.Spec.DeviceID)
	if err != nil {
		return err
	}
	connected := sourceCompletion.RemoteState == "valid"
	ready := connected && status.State == "idle" && status.PullErrors == 0 && status.NeedTotalItems == 0 && completion.NeedBytes == 0 && completion.NeedItems == 0 && completion.NeedDeletes == 0 && externalSynced(volume, a.NodeName, status.Sequence)
	if cleanup && ready {
		mounted, err := a.hasPublishedMount(volume.Spec.VolumeHandle)
		if err != nil || mounted {
			return err
		}
		if hasMountedChild("/var/lib/kubelet/pods", volume.Spec.VolumeHandle) {
			return nil
		}
		for _, replica := range volume.Status.Replicas {
			if replica.NodeName != a.NodeName && replica.State != "Absent" && replica.State != "Draining" {
				return nil
			}
		}
		if err := clearSynchronizedContents(path); err != nil {
			return err
		}
		if err := a.Syncthing.Scan(ctx, volume.Spec.FolderID); err != nil {
			return err
		}
		status, err := a.Syncthing.FolderStatus(ctx, volume.Spec.FolderID)
		if err != nil {
			return err
		}
		if status.State != "idle" || status.LocalFiles != 0 || status.LocalDirectories != 0 || status.LocalSymlinks != 0 {
			return nil
		}
		return a.publishReplica(ctx, volume, storage.ReplicaStatus{NodeName: a.NodeName, State: "Purging", Purged: true, PurgeSequence: status.Sequence})
	}
	state := "Syncing"
	if ready {
		state = "Ready"
	}
	if mode == "cache" {
		state = "Cached"
	}
	return a.publishReplica(ctx, volume, storage.ReplicaStatus{NodeName: a.NodeName, State: state, Completion: ParseCompletion(completion), NeedBytes: completion.NeedBytes, NeedItems: completion.NeedItems, Connected: connected})
}

// Keep Syncthing's local bookkeeping and ignore policy out of content reclamation.
func clearSynchronizedContents(root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == ".stfolder" || entry.Name() == ".stignore" || entry.Name() == ".stversions" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

// Newly allocated replicas must be writable by the separate, unprivileged
// Syncthing daemon. Mkdir's requested mode alone is reduced by the agent's umask.
// Never change permissions on an existing replica (kubelet may have set fsGroup).
func createLocalVolumeDirectory(path string) error {
	if err := os.Mkdir(path, 0777); err != nil {
		if !os.IsExist(err) {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("volume path is not a directory")
		}
		return nil
	}
	return os.Chmod(path, 0777)
}
