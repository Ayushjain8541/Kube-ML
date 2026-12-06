package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"kubeml.dev/scheduler/internal/execution"

	"k8s.io/apimachinery/pkg/types"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "pod gate:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	namespace, name := os.Getenv("KUBEML_NAMESPACE"), os.Getenv("KUBEML_CONTROL_NAME")
	attempt, pod := os.Getenv("KUBEML_ATTEMPT_ID"), types.UID(os.Getenv("KUBEML_POD_UID"))
	if host == "" || port == "" || namespace == "" {
		return fmt.Errorf("Kubernetes host, port and pod namespace are required")
	}
	client, err := corev1.NewForConfig(&rest.Config{
		Host:            "https://" + net.JoinHostPort(host, port),
		BearerTokenFile: filepath.Join(execution.TokenDirectory, "token"),
		TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(execution.TokenDirectory, "ca.crt")},
		Timeout:         5 * time.Second,
	})
	if err != nil {
		return err
	}
	return execution.WaitForPermit(ctx, client.ConfigMaps(namespace).Get, name, attempt, pod)
}
