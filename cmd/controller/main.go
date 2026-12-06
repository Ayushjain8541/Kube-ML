package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"kubeml.dev/scheduler/api/v1alpha1"
)

const leaderElectionID = "kubeml-controller"

type poolConfig struct {
	Capacity     v1alpha1.Resources  `json:"capacity"`
	NodeSelector map[string]string   `json:"nodeSelector"`
	Tolerations  []corev1.Toleration `json:"tolerations"`
}

func main() {
	ctrl.SetLogger(zap.New())
	if err := run(); err != nil {
		ctrl.Log.Error(err, "controller stopped")
		os.Exit(1)
	}
}

func run() error {
	metricsAddr := flag.String("metrics-bind-address", ":8080", "Address for the metrics endpoint")
	healthAddr := flag.String("health-probe-bind-address", ":8081", "Address for the health and readiness endpoints")
	flag.Parse()

	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return errors.New("POD_NAMESPACE is required")
	}
	var pool poolConfig
	if err := json.Unmarshal([]byte(os.Getenv("KUBEML_POOL")), &pool); err != nil {
		return fmt.Errorf("parse KUBEML_POOL: %w", err)
	}
	if len(pool.NodeSelector) == 0 || pool.Capacity.CPUMilli <= 0 || pool.Capacity.MemoryBytes <= 0 || pool.Capacity.GPUs < 0 {
		return errors.New("KUBEML_POOL requires a node selector, positive CPU and memory, and nonnegative GPUs")
	}

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                     scheme,
		Cache:                      cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
		Metrics:                    metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress:     *healthAddr,
		LeaderElection:             true,
		LeaderElectionResourceLock: "leases",
		LeaderElectionNamespace:    namespace,
		LeaderElectionID:           leaderElectionID,
	})
	if err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	ctrl.Log.Info("starting namespace manager", "namespace", namespace, "poolCapacity", pool.Capacity)
	return mgr.Start(ctrl.SetupSignalHandler())
}
