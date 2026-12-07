package observability

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	runtimemetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestMetricsTLSClientAuthentication(t *testing.T) {
	dir := t.TempDir()
	ca, signer, caPEM, _, _ := certificate(t, nil, nil, "trusted", true, false)
	_, _, serverPEM, keyPEM, _ := certificate(t, ca, signer, "metrics", false, false)
	_, _, _, _, trusted := certificate(t, ca, signer, "collector", false, true)
	other, otherSigner, _, _, _ := certificate(t, nil, nil, "foreign", true, false)
	_, _, _, _, foreign := certificate(t, other, otherSigner, "other", false, true)
	for name, data := range map[string][]byte{"ca.crt": caPEM, "tls.crt": serverPEM, "tls.key": keyPEM} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	opts, err := MetricsServerOptions(ClusterMetricsAddress, dir)
	if err != nil {
		t.Fatal(err)
	}
	if !opts.SecureServing {
		t.Fatal("cluster metrics aren't served over HTTPS")
	}
	m, err := Register(runtimemetrics.Registry)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { runtimemetrics.Registry.Unregister(m) })
	// Test the actual controller-runtime /metrics listener on a free local port.
	opts.BindAddress = "127.0.0.1:0"
	s, err := metricsserver.NewServer(opts, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	getAddr := s.(interface{ GetBindAddr() string }).GetBindAddr
	deadline := time.Now().Add(2 * time.Second)
	for getAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if getAddr() == "" {
		t.Fatal("metrics listener did not bind")
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caPEM)
	for _, test := range []struct {
		name string
		cert *tls.Certificate
		ok   bool
	}{{"trusted", &trusted, true}, {"anonymous", nil, false}, {"foreign", &foreign, false}} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &tls.Config{RootCAs: roots}
			if test.cert != nil {
				cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return test.cert, nil }
			}
			tr := &http.Transport{TLSClientConfig: cfg}
			defer tr.CloseIdleConnections()
			hc := &http.Client{Transport: tr, Timeout: 2 * time.Second}
			resp, err := hc.Get("https://" + getAddr() + "/metrics")
			if err != nil {
				if test.ok {
					t.Fatal(err)
				}
				return
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			if !test.ok || err != nil || resp.StatusCode != 200 || !strings.Contains(string(data), "kubeml_budget_violations_total") {
				t.Fatalf("unexpected scrape: %d %q %v", resp.StatusCode, data, err)
			}
		})
	}
	if err := os.Remove(filepath.Join(dir, "tls.key")); err != nil {
		t.Fatal(err)
	}
	if _, err := MetricsServerOptions(ClusterMetricsAddress, dir); err == nil {
		t.Fatal("missing mounted key allowed a listener")
	}
}

func TestMetricsRejectsUnsafeBind(t *testing.T) {
	opt, err := MetricsServerOptions(LoopbackMetricsAddress, "")
	if err != nil || opt.SecureServing || opt.BindAddress != "127.0.0.1:8080" {
		t.Fatalf("default: %+v, %v", opt, err)
	}
	for _, addr := range []string{"", ":8080", "0.0.0.0:8080", "[::]:8080", "127.0.0.1:9000"} {
		if _, err := MetricsServerOptions(addr, ""); err == nil {
			t.Errorf("unsafe plain listener %q allowed", addr)
		}
	}
	if _, err := MetricsServerOptions(LoopbackMetricsAddress, t.TempDir()); err == nil {
		t.Fatal("ignored explicit TLS configuration")
	}
}

func certificate(t *testing.T, issuer *x509.Certificate, signer ed25519.PrivateKey, name string, ca, client bool) (*x509.Certificate, ed25519.PrivateKey, []byte, []byte, tls.Certificate) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: ca, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature}
	switch {
	case ca:
		tpl.KeyUsage |= x509.KeyUsageCertSign
		issuer, signer = tpl, key
	case client:
		tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	default:
		tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, issuer, pub, signer)
	if err != nil {
		t.Fatal(err)
	}
	crt, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return crt, key, certPEM, keyPEM, pair
}
