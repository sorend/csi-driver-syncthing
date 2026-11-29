package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const PeerProtectionFinalizer = "syncthing-storage.sorend.github.com/peer-protection"
const ExternalFolderAnnotation = "syncthing-storage.sorend.github.com/external-folder-id"

// ImportedVolumeHandle provides an atomic, cluster-wide folder-ID reservation.
func ImportedVolumeHandle(folderID string) string {
	digest := sha256.Sum256([]byte(folderID))
	return "st-import-" + hex.EncodeToString(digest[:20])
}

// SyncthingPeer identifies an administrator-managed external Syncthing daemon.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
type SyncthingPeer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SyncthingPeerSpec   `json:"spec"`
	Status            SyncthingPeerStatus `json:"status,omitempty"`
}

type SyncthingPeerSpec struct {
	DeviceID          string   `json:"deviceID"`
	Addresses         []string `json:"addresses"`
	API               PeerAPI  `json:"api"`
	FolderRoot        string   `json:"folderRoot,omitempty"`
	AllowedNamespaces []string `json:"allowedNamespaces"`
	AllowedFolderIDs  []string `json:"allowedFolderIDs,omitempty"`
}

type PeerAPI struct {
	URL         string              `json:"url"`
	Credentials PeerCredentials     `json:"credentials"`
	CASecretRef *SecretKeyReference `json:"caSecretRef,omitempty"`
	// AllowHTTP permits plaintext management only on an independently protected network.
	AllowHTTP bool `json:"allowHTTP,omitempty"`
}

type PeerCredentials struct {
	SecretRef SecretKeyReference `json:"secretRef"`
}

// SecretKeyReference always resolves in the driver's configured namespace.
type SecretKeyReference struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

type SyncthingPeerStatus struct {
	Ready            bool               `json:"ready,omitempty"`
	ObservedDeviceID string             `json:"observedDeviceID,omitempty"`
	SyncthingVersion string             `json:"syncthingVersion,omitempty"`
	LastSeen         *metav1.Time       `json:"lastSeen,omitempty"`
	Conditions       []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
type SyncthingPeerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SyncthingPeer `json:"items"`
}

func init() { SchemeBuilder.Register(&SyncthingPeer{}, &SyncthingPeerList{}) }
