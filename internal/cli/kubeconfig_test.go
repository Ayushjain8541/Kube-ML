package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubeconfigCallerCredentialsAndNamespace(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cli-test-token" {
			http.Error(w, "expected kubeconfig credentials", http.StatusUnauthorized)
			return
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /apis/scheduling.kubeml.io/v1alpha1/namespaces/context-ns/trainingjobs/j":
		case "PATCH /apis/scheduling.kubeml.io/v1alpha1/namespaces/selected-ns/trainingjobs/j":
			data, err := io.ReadAll(r.Body)
			if err != nil || string(data) != `{"spec":{"desiredState":"Suspend"}}` || r.Header.Get("Content-Type") != "application/merge-patch+json" {
				http.Error(w, "expected an intent-only merge patch", http.StatusBadRequest)
				return
			}
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		ns := strings.Split(r.URL.Path, "/")[5]
		fmt.Fprintf(w, `{"apiVersion":"scheduling.kubeml.io/v1alpha1","kind":"TrainingJob","metadata":{"namespace":%q,"name":"j"},"spec":{"queueName":"q","desiredState":"Suspend"},"status":{"phase":"Running","conditions":[{"type":"SuspendBlocked","status":"True","reason":"CheckpointDeadlineExceeded"}]}}`, ns)
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "config")
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
  - name: cluster
    cluster:
      server: %s
      certificate-authority-data: %s
contexts:
  - name: active
    context:
      cluster: cluster
      user: caller
      namespace: context-ns
current-context: active
users:
  - name: caller
    user:
      token: cli-test-token
`, server.URL, base64.StdEncoding.EncodeToString(ca))
	if err := os.WriteFile(file, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", file)
	var out, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"status", "j"}, nil, &out, &stderr, KubeconfigClient); code != 0 || !strings.Contains(out.String(), "Phase: Running") || !strings.Contains(out.String(), "SuspendBlocked=True") {
		t.Fatalf("exit %d: stdout %s, stderr %s", code, &out, &stderr)
	}
	out.Reset()
	if code := Run(context.Background(), []string{"--kubeconfig", file, "-n", "selected-ns", "suspend", "j"}, nil, &out, &stderr, KubeconfigClient); code != 0 || !strings.Contains(out.String(), "suspend requested for TrainingJob selected-ns/j") {
		t.Fatalf("exit %d: stdout %s, stderr %s", code, &out, &stderr)
	}
}
