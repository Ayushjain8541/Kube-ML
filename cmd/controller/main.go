package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	runtimecontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/controller"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"
	"kubeml.dev/scheduler/internal/observability"
)

const leaderElectionID = "kubeml-controller"

func main() {
	ctrl.SetLogger(zap.New())
	if err := run(); err != nil {
		ctrl.Log.Error(err, "controller stopped")
		os.Exit(1)
	}
}

func run() error {
	metricsAddr := flag.String("metrics-bind-address", observability.LoopbackMetricsAddress, "Metrics address: loopback by default, 0 to disable, or :8080 with authenticated TLS")
	metricsTLS := flag.String("metrics-tls-secret-dir", "", "Directory of the mounted metrics Secret (tls.crt, tls.key, ca.crt)")
	healthAddr := flag.String("health-probe-bind-address", ":8081", "Address for the health and readiness endpoints")
	flag.Parse()

	metricsOpts, err := observability.MetricsServerOptions(*metricsAddr, *metricsTLS)
	if err != nil {
		return err
	}

	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return errors.New("POD_NAMESPACE is required")
	}
	var pool execution.PoolConfig
	if err := json.Unmarshal([]byte(os.Getenv("KUBEML_POOL")), &pool); err != nil {
		return fmt.Errorf("parse KUBEML_POOL: %w", err)
	}
	if len(pool.NodeSelector) == 0 || pool.Capacity.CPUMilli <= 0 || pool.Capacity.MemoryBytes <= 0 || pool.Capacity.GPUs < 0 {
		return errors.New("KUBEML_POOL requires a node selector, positive CPU and memory, and nonnegative GPUs")
	}
	pool.GateImage = os.Getenv("KUBEML_GATE_IMAGE")
	if pool.GateImage == "" {
		return errors.New("KUBEML_GATE_IMAGE is required")
	}

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, batchv1.AddToScheme, rbacv1.AddToScheme} {
		if err := add(scheme); err != nil {
			return err
		}
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                     scheme,
		Cache:                      cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
		Metrics:                    metricsOpts,
		HealthProbeBindAddress:     *healthAddr,
		LeaderElection:             true,
		LeaderElectionResourceLock: "leases",
		LeaderElectionNamespace:    namespace,
		LeaderElectionID:           leaderElectionID,
	})
	if err != nil {
		return err
	}
	live, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mgr.GetRESTMapper()})
	if err != nil {
		return err
	}
	schedulerMetrics, err := observability.Register(metrics.Registry)
	if err != nil {
		return err
	}
	if err := registerScheduler(mgr, live, namespace, pool, schedulerMetrics); err != nil {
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

func registerScheduler(mgr ctrl.Manager, live client.Client, namespace string, pool execution.PoolConfig, metrics *observability.Metrics) error {
	key := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: namespace}}
	enqueue := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != namespace {
			return nil
		}
		return []reconcile.Request{key}
	})
	startup := make(chan event.GenericEvent, 1)
	start := &corev1.ConfigMap{}
	start.Namespace = namespace
	startup <- event.GenericEvent{Object: start}
	generation := builder.WithPredicates(predicate.GenerationChangedPredicate{})
	managed := builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()[ledger.ManagedLabel] == "true"
	}))
	r := &namespaceLeader{live: live, cfg: mgr.GetConfig(), namespace: namespace, pool: pool,
		identity: os.Getenv("HOSTNAME") + "/" + string(uuid.NewUUID()), metrics: metrics}
	// The manager cancels the controller on leadership loss and exits. A
	// replacement manager gets a new reconciler and a fresh Store.
	return ctrl.NewControllerManagedBy(mgr).Named("namespace-scheduler").
		WithOptions(runtimecontroller.Options{MaxConcurrentReconciles: 1, NeedLeaderElection: ptr.To(true)}).
		Watches(&v1alpha1.TrainingJob{}, enqueue, generation).
		Watches(&v1alpha1.TrainingQueue{}, enqueue, generation).
		Watches(&batchv1.Job{}, enqueue, managed).
		Watches(&corev1.Pod{}, enqueue, managed).
		WatchesRawSource(source.Channel(startup, enqueue)).
		Complete(r)
}

type namespaceLeader struct {
	live                client.Client
	cfg                 *rest.Config
	namespace, identity string
	pool                execution.PoolConfig
	scheduler           *controller.Scheduler
	metrics             *observability.Metrics
}

func (r *namespaceLeader) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != r.namespace || req.Name != "" {
		return ctrl.Result{}, nil
	}
	if r.scheduler == nil {
		if err := requireReportAdmission(ctx, r.live, r.namespace); err != nil {
			return ctrl.Result{}, err
		}
		// No write authority is created in the follower or in the cache.
		store, err := ledger.OpenBoundStore(ctx, r.live, r.cfg, r.namespace)
		if err != nil {
			return ctrl.Result{}, err
		}
		snapshot, err := store.BeginEpoch(ctx, r.identity)
		if err != nil {
			return ctrl.Result{}, err
		}
		attempts := execution.NewAttempts(r.live, store, r.namespace, snapshot.State.Epoch, r.pool)
		r.scheduler = controller.NewScheduler(r.live, store, attempts, r.pool.Capacity, time.Now)
		r.scheduler.SetMetrics(r.metrics)
	}
	return r.scheduler.Reconcile(ctx, req)
}

// An installed policy object does not prove the API endpoint enforces it.
// Observe an intentional denial before opening any namespace write authority.
// This is a check of the serving endpoint, not a fleet-wide HA cache barrier.
func requireReportAdmission(ctx context.Context, c client.Client, namespace string) error {
	digest := sha256.Sum256([]byte(namespace))
	policy := fmt.Sprintf("kubeml-worker-report-%x", digest[:16])
	cause := fmt.Sprintf("ValidatingAdmissionPolicy '%s' with binding '%s' denied request: kubeml-worker-report-readiness-v1", policy, policy)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: ledger.DefaultName}}
	err := c.Patch(ctx, cm, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"scheduling.kubeml.io/admission-probe":"true"}}}`)), client.DryRunAll)
	if err == nil {
		return errors.New("worker report admission policy not active: dry-run ledger patch was accepted")
	}
	var status *apierrors.StatusError
	if apierrors.IsForbidden(err) && errors.As(err, &status) &&
		status.ErrStatus.Details != nil && status.ErrStatus.Details.Name == ledger.DefaultName {
		for _, detail := range status.ErrStatus.Details.Causes {
			if detail.Message == cause {
				return nil
			}
		}
	}
	return fmt.Errorf("worker report admission policy not active: %w", err)
}
