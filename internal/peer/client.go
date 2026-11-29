// Package peer provides authenticated, identity-checked external management clients.
package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"

	storage "github.com/sorend/csi-driver-syncthing/api/v1alpha1"
	"github.com/sorend/csi-driver-syncthing/internal/agent"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var deviceIDPattern = regexp.MustCompile(`^[A-Z2-7]{7}(-[A-Z2-7]{7}){7}$`)

func Validate(spec storage.SyncthingPeerSpec) error {
	if !deviceIDPattern.MatchString(spec.DeviceID) {
		return fmt.Errorf("invalid Syncthing device ID")
	}
	if len(spec.Addresses) == 0 {
		return fmt.Errorf("at least one TCP transport address is required")
	}
	for _, address := range spec.Addresses {
		u, err := url.Parse(address)
		if err != nil || u.Scheme != "tcp" || u.Hostname() == "" || u.Port() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("transport addresses must be tcp://host:port")
		}
	}
	u, err := url.Parse(spec.API.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return fmt.Errorf("management URL must be an absolute origin without credentials, query, or path")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && spec.API.AllowHTTP) {
		return fmt.Errorf("HTTPS is required unless allowHTTP is explicitly enabled for a protected network")
	}
	if spec.API.Credentials.SecretRef.Name == "" || spec.API.Credentials.SecretRef.Key == "" {
		return fmt.Errorf("API key Secret name and key are required")
	}
	if len(spec.AllowedNamespaces) == 0 {
		return fmt.Errorf("allowedNamespaces must explicitly authorize at least one namespace")
	}
	if spec.FolderRoot != "" && (!path.IsAbs(spec.FolderRoot) || path.Clean(spec.FolderRoot) != spec.FolderRoot || spec.FolderRoot == "/") {
		return fmt.Errorf("folderRoot must be a clean, non-root absolute path")
	}
	return nil
}

func ValidateFolderID(id string) error {
	if id == "" || len(id) > 256 || id == "." || id == ".." || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return fmt.Errorf("invalid Syncthing folder ID")
	}
	return nil
}

func Contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func SecretValue(ctx context.Context, reader client.Reader, namespace string, ref storage.SecretKeyReference) ([]byte, error) {
	if namespace == "" || ref.Name == "" || ref.Key == "" {
		return nil, fmt.Errorf("Secret namespace, name, and key are required")
	}
	secret := &corev1.Secret{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, secret); err != nil {
		return nil, fmt.Errorf("cannot read peer credential Secret %q", ref.Name)
	}
	value := secret.Data[ref.Key]
	if len(value) == 0 {
		return nil, fmt.Errorf("peer Secret %q has no value for key %q", ref.Name, ref.Key)
	}
	return value, nil
}

// Connect reads fresh credentials on every reconciliation and never follows redirects.
func Connect(ctx context.Context, reader client.Reader, namespace string, spec storage.SyncthingPeerSpec) (*agent.Syncthing, error) {
	if err := Validate(spec); err != nil {
		return nil, err
	}
	key, err := SecretValue(ctx, reader, namespace, spec.API.Credentials.SecretRef)
	if err != nil {
		return nil, err
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if spec.API.CASecretRef != nil {
		pem, err := SecretValue(ctx, reader, namespace, *spec.API.CASecretRef)
		if err != nil {
			return nil, err
		}
		roots, err := x509.SystemCertPool()
		if err != nil {
			roots = x509.NewCertPool()
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("peer CA Secret contains no valid certificates")
		}
		tlsConfig.RootCAs = roots
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	s := &agent.Syncthing{BaseURL: spec.API.URL, APIKey: string(key), Client: &http.Client{
		Timeout:       20 * time.Second,
		Transport:     transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}}
	identity, err := s.Status(ctx)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("peer management API is unavailable or authentication failed")
	}
	if identity.MyID != spec.DeviceID {
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("peer device identity does not match spec.deviceID")
	}
	return s, nil
}
