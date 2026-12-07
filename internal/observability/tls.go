package observability

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"

	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const (
	LoopbackMetricsAddress = "127.0.0.1:8080"
	ClusterMetricsAddress  = ":8080"
)

// MetricsServerOptions allows plaintext only on the fixed loopback endpoint.
// For the cluster endpoint all three files must come from the mounted Secret.
// Restart the manager after rotating the Secret to reload all trust material
// together. A failed load never enables runtime's self-signed fallback.
func MetricsServerOptions(addr, secretDir string) (metricsserver.Options, error) {
	options := metricsserver.Options{BindAddress: addr}
	switch {
	case secretDir == "" && (addr == LoopbackMetricsAddress || addr == "0"):
		return options, nil
	case secretDir != "" && addr == ClusterMetricsAddress:
		return authenticatedMetrics(options, secretDir)
	default:
		return metricsserver.Options{}, fmt.Errorf("metrics must bind to %s (or 0 to disable), or use %s with --metrics-tls-secret-dir", LoopbackMetricsAddress, ClusterMetricsAddress)
	}
}

func authenticatedMetrics(options metricsserver.Options, dir string) (metricsserver.Options, error) {
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return metricsserver.Options{}, fmt.Errorf("load metrics server certificate and key: %w", err)
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return metricsserver.Options{}, fmt.Errorf("read metrics client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return metricsserver.Options{}, fmt.Errorf("metrics client CA must contain PEM certificates")
	}
	options.SecureServing = true
	options.TLSOpts = []func(*tls.Config){func(cfg *tls.Config) {
		cfg.MinVersion = tls.VersionTLS12
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &cert, nil }
	}}
	return options, nil
}
