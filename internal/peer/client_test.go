package peer

import (
	"context"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testSpec(url string) storage.SyncthingPeerSpec {
	return storage.SyncthingPeerSpec{DeviceID: strings.Repeat("AAAAAAA-", 7) + "AAAAAAA", Addresses: []string{"tcp://example.net:22000"}, AllowedNamespaces: []string{"app"}, API: storage.PeerAPI{URL: url, Credentials: storage.PeerCredentials{SecretRef: storage.SecretKeyReference{Name: "credentials", Key: "apiKey"}}}}
}

func TestConnectAuthenticatesWithTrustedTLSAndReloadsSecret(t *testing.T) {
	key := "first-key"
	spec := testSpec("")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != key {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		fmt.Fprintf(w, `{"myID":%q}`, spec.DeviceID)
	}))
	defer server.Close()
	spec.API.URL = server.URL
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: "driver"}, Data: map[string][]byte{"apiKey": []byte(key), "ca.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	if _, err := Connect(context.Background(), c, "driver", spec); err == nil {
		t.Fatal("untrusted TLS certificate was accepted")
	}
	spec.API.CASecretRef = &storage.SecretKeyReference{Name: "credentials", Key: "ca.crt"}
	first, err := Connect(context.Background(), c, "driver", spec)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Client.CloseIdleConnections()
	key = "rotated-key"
	secret.Data["apiKey"] = []byte(key)
	if err := c.Update(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	second, err := Connect(context.Background(), c, "driver", spec)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Client.CloseIdleConnections()
	if second.APIKey != key {
		t.Fatal("rotated credentials were not loaded")
	}
	if _, err := Connect(context.Background(), c, "other-namespace", spec); err == nil {
		t.Fatal("credential namespace was ignored")
	}
}

func TestConnectRejectsIdentityMismatchAndDoesNotFollowRedirects(t *testing.T) {
	for _, mode := range []string{"identity", "redirect", "credential-echo"} {
		t.Run(mode, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "credentials", Namespace: "driver"}, Data: map[string][]byte{"apiKey": []byte("do-not-leak")}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
			followed := false
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { followed = true }))
			defer target.Close()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch mode {
				case "identity":
					fmt.Fprint(w, `{"myID":"unexpected"}`)
				case "redirect":
					http.Redirect(w, r, target.URL, http.StatusFound)
				case "credential-echo":
					http.Error(w, r.Header.Get("X-API-Key"), http.StatusUnauthorized)
				}
			}))
			defer server.Close()
			spec := testSpec(server.URL)
			spec.API.AllowHTTP = true
			_, err := Connect(context.Background(), c, "driver", spec)
			if err == nil || strings.Contains(err.Error(), "do-not-leak") || followed {
				t.Fatalf("unsafe connection result: %v, followed=%v", err, followed)
			}
		})
	}
}

func TestValidatePeerConfiguration(t *testing.T) {
	for _, change := range []func(*storage.SyncthingPeerSpec){
		func(s *storage.SyncthingPeerSpec) { s.API.URL = "http://example.net:8384" },
		func(s *storage.SyncthingPeerSpec) { s.API.URL = "https://user:key@example.net" },
		func(s *storage.SyncthingPeerSpec) { s.API.URL = "https://example.net?key=secret" },
		func(s *storage.SyncthingPeerSpec) { s.DeviceID = "not-a-device" },
		func(s *storage.SyncthingPeerSpec) { s.Addresses = []string{"dynamic"} },
		func(s *storage.SyncthingPeerSpec) { s.FolderRoot = "/srv/../etc" },
		func(s *storage.SyncthingPeerSpec) { s.AllowedNamespaces = nil },
	} {
		spec := testSpec("https://example.net:8384")
		change(&spec)
		if err := Validate(spec); err == nil {
			t.Fatalf("invalid configuration accepted: %+v", spec)
		}
	}
	for _, id := range []string{"", ".", "..", "folder\x00id", strings.Repeat("x", 257)} {
		if ValidateFolderID(id) == nil {
			t.Fatalf("invalid folder ID accepted: %q", id)
		}
	}
	if err := ValidateFolderID("opaque/folder id"); err != nil {
		t.Fatal(err)
	}
}
