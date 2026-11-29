package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestExternalReadinessRequiresFreshSourceAcknowledgement(t *testing.T) {
	now := metav1.Now()
	volume := &storage.SyncthingVolume{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Status: storage.SyncthingVolumeStatus{External: &storage.ExternalReplicaStatus{Configured: true, ObservedGeneration: 2, LastSeen: &now, NodeCompletions: []storage.ExternalNodeCompletion{{NodeName: "worker", Ready: true, Sequence: 9}}}}}
	if !externalSynced(volume, "worker", 9) {
		t.Fatal("complete acknowledged replica was rejected")
	}
	if externalSynced(volume, "worker", 10) {
		t.Fatal("unacknowledged local changes were accepted")
	}
	if externalSynced(volume, "other", 0) {
		t.Fatal("an empty new worker without a source acknowledgement was accepted")
	}
	volume.Status.External.NodeCompletions[0].Ready = false
	if externalSynced(volume, "worker", 0) {
		t.Fatal("unshared or incomplete source was accepted")
	}
	volume.Status.External.NodeCompletions[0].Ready = true
	volume.Status.External.ObservedGeneration = 1
	if externalSynced(volume, "worker", 0) {
		t.Fatal("stale membership was accepted")
	}
	volume.Status.External.ObservedGeneration = 2
	volume.Status.External.LastSeen = &metav1.Time{Time: time.Now().Add(-time.Minute)}
	if externalSynced(volume, "worker", 0) {
		t.Fatal("stale source status was accepted")
	}
}

func TestContentPurgePreservesSyncthingMetadataAndDoesNotFollowSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "keep"), []byte("untouched"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{".stfolder", ".stversions", "documents"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{".stignore", "hello.txt", "documents/nested.txt"} {
		if err := os.WriteFile(filepath.Join(root, file), []byte("content"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := clearSynchronizedContents(root); err != nil {
		t.Fatal(err)
	}
	for _, entry := range []string{".stfolder", ".stignore", ".stversions"} {
		if _, err := os.Stat(filepath.Join(root, entry)); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range []string{"hello.txt", "documents", "link"} {
		if _, err := os.Lstat(filepath.Join(root, entry)); !os.IsNotExist(err) {
			t.Fatalf("content was not removed: %s", entry)
		}
	}
	if _, err := os.Stat(filepath.Join(outside, "keep")); err != nil {
		t.Fatal("purge followed a symlink outside the volume")
	}
}

func TestNewReplicaDirectoryIsWritableWithoutChangingExistingPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica")
	if err := createLocalVolumeDirectory(path); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0777 {
		t.Fatalf("new directory permissions = %o, want 777", info.Mode().Perm())
	}
	if err := os.Chmod(path, 0750); err != nil {
		t.Fatal(err)
	}
	if err := createLocalVolumeDirectory(path); err != nil {
		t.Fatal(err)
	}
	info, err = os.Stat(path)
	if err != nil || info.Mode().Perm() != 0750 {
		t.Fatal("existing replica permissions were overwritten")
	}
	link := filepath.Join(t.TempDir(), "replica-link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if err := createLocalVolumeDirectory(link); err == nil {
		t.Fatal("a symlink was accepted as a replica directory")
	}
}
