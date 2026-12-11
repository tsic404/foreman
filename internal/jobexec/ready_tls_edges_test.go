package jobexec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/rsbxendpoint"
)

// TestLoadSettings__RefusesAnUnusableJobCredential keeps a missing, malformed or
// tokenless credential from becoming an empty bearer token.
func TestLoadSettings__RefusesAnUnusableJobCredential(t *testing.T) {
	withEnv(t, adapterEnv(t, probeAwareCarrier))
	dir := t.TempDir()
	malformed := filepath.Join(dir, "malformed.json")
	if err := os.WriteFile(malformed, []byte("{not json"), 0o400); err != nil {
		t.Fatalf("write the malformed credential: %v", err)
	}
	tokenless := filepath.Join(dir, "tokenless.json")
	if err := os.WriteFile(tokenless, []byte(`{"token":"  "}`), 0o400); err != nil {
		t.Fatalf("write the tokenless credential: %v", err)
	}
	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{name: "missing", path: filepath.Join(dir, "missing.json"), want: "read the Job credential"},
		{name: "malformed", path: malformed, want: "decode the Job credential"},
		{name: "tokenless", path: tokenless, want: "carries no token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvTokenFile, tc.path)
			if _, err := LoadSettings(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadSettings = %v, want %q", err, tc.want)
			}
		})
	}
}

// TestResolveTLSMaterial__CoversTheDeploymentShapes: a single certificate
// bundle, a CA-only directory and a full authenticated set each resolve to
// their own material, and incomplete or escaping references are refused.
func TestResolveTLSMaterial__CoversTheDeploymentShapes(t *testing.T) {
	source := t.TempDir()
	caPath, _, _ := writeTLSMaterial(t, source)

	bundleDir := t.TempDir()
	bundle := filepath.Join(bundleDir, "bundle.pem")
	caBody, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("read the CA: %v", err)
	}
	if err := os.WriteFile(bundle, caBody, 0o600); err != nil {
		t.Fatalf("write the bundle: %v", err)
	}
	material, err := resolveTLSMaterial(Settings{}, bundle, rsbxendpoint.TransportSSH)
	if err != nil || material.CA != bundle || material.Fingerprint == "" || material.Cert != "" {
		t.Fatalf("bundle = %+v, %v; want the certificate bundle", material, err)
	}
	notCertificate := filepath.Join(bundleDir, "garbage.pem")
	if err := os.WriteFile(notCertificate, []byte("not a certificate"), 0o600); err != nil {
		t.Fatalf("write the garbage bundle: %v", err)
	}
	if _, err := resolveTLSMaterial(Settings{}, notCertificate, rsbxendpoint.TransportSSH); err == nil ||
		!strings.Contains(err.Error(), "no parseable certificate") {
		t.Fatalf("garbage bundle = %v, want the certificate refusal", err)
	}

	caOnly := t.TempDir()
	if err := os.WriteFile(filepath.Join(caOnly, tlsCAFile), caBody, 0o600); err != nil {
		t.Fatalf("write the CA-only directory: %v", err)
	}
	material, err = resolveTLSMaterial(Settings{}, caOnly, rsbxendpoint.TransportUnix)
	if err != nil || material.Fingerprint == "" || material.Cert != "" || material.Key != "" {
		t.Fatalf("CA-only directory = %+v, %v; want only the trust anchor", material, err)
	}
	missingCA := t.TempDir()
	if _, err := resolveTLSMaterial(Settings{}, missingCA, rsbxendpoint.TransportUnix); err == nil ||
		!strings.Contains(err.Error(), "no trust anchor") {
		t.Fatalf("missing CA = %v, want the trust-anchor refusal", err)
	}

	material, err = resolveTLSMaterial(Settings{TLSDir: source}, source, rsbxendpoint.TransportTLS)
	if err != nil || material.Cert == "" || material.Key == "" || material.ServerName != "rsbxd.example.test" {
		t.Fatalf("full material = %+v, %v; want the client pair and server name", material, err)
	}

	t.Setenv(EnvTLSDir, "")
	if material, err := resolveTLSMaterial(Settings{}, "relative.pem", rsbxendpoint.TransportUnix); err != nil || material.CA != "" {
		t.Fatalf("optional relative reference = %+v, %v; want no material", material, err)
	}
	t.Setenv(EnvTLSDir, source)
	if _, err := resolveTLSMaterial(Settings{TLSDir: source}, "../escape", rsbxendpoint.TransportUnix); err == nil ||
		!strings.Contains(err.Error(), "escapes") {
		t.Fatalf("escaping reference = %v, want the escape refusal", err)
	}
}
