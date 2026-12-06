package v1alpha1_test

import (
	"context"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestAPIServerValidation(t *testing.T) {
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	queueClient := client.Resource(schema.GroupVersionResource{Group: "scheduling.kubeml.io", Version: "v1alpha1", Resource: "trainingqueues"}).Namespace("default")
	jobClient := client.Resource(schema.GroupVersionResource{Group: "scheduling.kubeml.io", Version: "v1alpha1", Resource: "trainingjobs"}).Namespace("default")
	queue := func(name string) *unstructured.Unstructured {
		return fixture("TrainingQueue", name, map[string]any{
			"budget": map[string]any{"cpuMilli": int64(2000), "memoryBytes": int64(1073741824), "gpus": int64(0)},
		})
	}
	job := func(name string) *unstructured.Unstructured {
		return fixture("TrainingJob", name, map[string]any{
			"queueName": "cpu-queue", "image": "trainer:v1", "command": []any{"train"},
			"resources":  map[string]any{"cpuMilli": int64(500), "memoryBytes": int64(1048576), "gpus": int64(0)},
			"checkpoint": map[string]any{"size": "1Gi"},
		})
	}

	t.Run("defaults omitted fields and accepts CPU only", func(t *testing.T) {
		createdQueue, err := queueClient.Create(ctx, queue("cpu-queue"), metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		assertField(t, createdQueue, "FIFO", "spec", "policy")
		assertField(t, createdQueue, int64(1), "spec", "cpuWeight")
		assertField(t, createdQueue, int64(1), "spec", "gpuWeight")
		assertField(t, createdQueue, int64(120), "spec", "placementTimeoutSeconds")
		assertField(t, createdQueue, false, "spec", "backfill")
		assertField(t, createdQueue, int64(0), "spec", "agingIntervalSeconds")
		assertField(t, createdQueue, int64(0), "spec", "agingMaxBoost")
		assertField(t, createdQueue, int64(30), "spec", "minRunSeconds")
		assertField(t, createdQueue, int64(60), "spec", "cooldownSeconds")
		assertField(t, createdQueue, int64(15), "spec", "telemetryMaxAgeSeconds")
		assertField(t, createdQueue, int64(5), "spec", "recoveryAllowanceSeconds")
		assertField(t, createdQueue, int64(120), "spec", "startupTimeoutSeconds")
		assertField(t, createdQueue, int64(0), "spec", "graceSeconds")
		assertField(t, createdQueue, "UseLastCommitted", "spec", "graceExpiry")
		assertField(t, createdQueue, int64(0), "spec", "budget", "gpus")

		createdJob, err := jobClient.Create(ctx, job("cpu-job"), metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		assertField(t, createdJob, "Run", "spec", "desiredState")
		assertField(t, createdJob, int64(0), "spec", "priority")
		assertField(t, createdJob, int64(2), "spec", "maxCrashRetries")
		assertField(t, createdJob, int64(2), "spec", "maxPlacementRetries")
		assertField(t, createdJob, int64(2), "spec", "checkpoint", "retainVersions")
		assertField(t, createdJob, false, "spec", "checkpoint", "allowOlderFallback")
		assertField(t, createdJob, "Delete", "spec", "checkpoint", "pvcOnDelete")
		assertField(t, createdJob, int64(0), "spec", "resources", "gpus")
	})
	t.Run("queue accepts explicit zero aging interval", func(t *testing.T) {
		disabled := queue("aging-disabled")
		setField(t, disabled, int64(0), "spec", "agingIntervalSeconds")
		created, err := queueClient.Create(ctx, disabled, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		assertField(t, created, int64(0), "spec", "agingIntervalSeconds")
	})

	for _, tc := range []struct {
		name  string
		field string
		value int64
	}{
		{"zero-cpu", "cpuMilli", 0},
		{"zero-memory", "memoryBytes", 0},
		{"negative-gpus", "gpus", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := job(tc.name)
			setField(t, invalid, tc.value, "spec", "resources", tc.field)
			_, err := jobClient.Create(ctx, invalid, metav1.CreateOptions{})
			requireInvalid(t, err)
		})
	}
	t.Run("queue rejects nonpositive weights together", func(t *testing.T) {
		invalid := queue("invalid-weights")
		setField(t, invalid, int64(0), "spec", "cpuWeight")
		setField(t, invalid, int64(-1), "spec", "gpuWeight")
		_, err := queueClient.Create(ctx, invalid, metav1.CreateOptions{})
		requireInvalid(t, err)
	})
	for _, weight := range []struct{ name, field string }{
		{"zero-cpu-weight", "cpuWeight"},
		{"zero-gpu-weight", "gpuWeight"},
	} {
		t.Run(weight.name, func(t *testing.T) {
			invalid := queue(weight.name)
			setField(t, invalid, int64(0), "spec", weight.field)
			_, err := queueClient.Create(ctx, invalid, metav1.CreateOptions{})
			requireInvalid(t, err)
		})
	}
	t.Run("queue rejects zero placement timeout", func(t *testing.T) {
		invalid := queue("invalid-timeout")
		setField(t, invalid, int64(0), "spec", "placementTimeoutSeconds")
		_, err := queueClient.Create(ctx, invalid, metav1.CreateOptions{})
		requireInvalid(t, err)
	})
	t.Run("checkpoint size must be positive", func(t *testing.T) {
		invalid := job("invalid-storage")
		setField(t, invalid, "0Gi", "spec", "checkpoint", "size")
		_, err := jobClient.Create(ctx, invalid, metav1.CreateOptions{})
		requireInvalid(t, err)
	})
	t.Run("command executable cannot be empty", func(t *testing.T) {
		invalid := job("invalid-command")
		setField(t, invalid, []any{""}, "spec", "command")
		_, err := jobClient.Create(ctx, invalid, metav1.CreateOptions{})
		requireInvalid(t, err)
	})
	t.Run("job image is immutable", func(t *testing.T) {
		created, err := jobClient.Create(ctx, job("immutable-image"), metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setField(t, created, "trainer:v2", "spec", "image")
		_, err = jobClient.Update(ctx, created, metav1.UpdateOptions{})
		requireInvalid(t, err)
	})
	t.Run("job args cannot be removed", func(t *testing.T) {
		withArgs := job("immutable-args")
		setField(t, withArgs, []any{"--train"}, "spec", "args")
		created, err := jobClient.Create(ctx, withArgs, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		unstructured.RemoveNestedField(created.Object, "spec", "args")
		_, err = jobClient.Update(ctx, created, metav1.UpdateOptions{})
		requireInvalid(t, err)
	})
	t.Run("typed lifecycle updates preserve equivalent checkpoint and args", func(t *testing.T) {
		scheme := runtime.NewScheme()
		if err := api.AddToScheme(scheme); err != nil {
			t.Fatal(err)
		}
		typed, err := crclient.New(cfg, crclient.Options{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			size any
		}{
			{"integer-quantity", int64(1024)},
			{"equivalent-quantity-string", "1024Mi"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := job(tc.name)
				setField(t, raw, tc.size, "spec", "checkpoint", "size")
				setField(t, raw, "", "spec", "checkpoint", "storageClassName")
				setField(t, raw, []any{}, "spec", "args")
				if _, err := jobClient.Create(ctx, raw, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				var obj api.TrainingJob
				if err := typed.Get(ctx, crclient.ObjectKey{Namespace: "default", Name: tc.name}, &obj); err != nil {
					t.Fatal(err)
				}
				obj.Spec.DesiredState = api.DesiredStateSuspend
				if err := typed.Update(ctx, &obj); err != nil {
					t.Fatalf("typed suspend with an equivalent checkpoint: %v", err)
				}
				if obj.Spec.DesiredState != api.DesiredStateSuspend {
					t.Fatalf("stored state = %q, want Suspend", obj.Spec.DesiredState)
				}
				for _, change := range []func(*api.CheckpointSpec){
					func(c *api.CheckpointSpec) { c.Size = resource.MustParse("2Gi") },
					func(c *api.CheckpointSpec) { c.StorageClassName = "another-class" },
					func(c *api.CheckpointSpec) { c.RetainVersions++ },
					func(c *api.CheckpointSpec) { c.AllowOlderFallback = true },
					func(c *api.CheckpointSpec) { c.PVCOnDelete = "Retain" },
				} {
					mutated := obj.DeepCopy()
					change(&mutated.Spec.Checkpoint)
					requireInvalid(t, typed.Update(ctx, mutated))
				}
				withArgs := obj.DeepCopy()
				withArgs.Spec.Args = []string{"new-arg"}
				requireInvalid(t, typed.Update(ctx, withArgs))

				noRetries := api.TrainingJob{
					ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: tc.name + "-no-retries"},
					Spec:       obj.Spec,
				}
				noRetries.Spec.MaxCrashRetries = 0
				noRetries.Spec.MaxPlacementRetries = 0
				if err := typed.Create(ctx, &noRetries); err != nil {
					t.Fatal(err)
				}
				if noRetries.Spec.MaxCrashRetries != 0 || noRetries.Spec.MaxPlacementRetries != 0 {
					t.Errorf("typed explicit zero retries were defaulted: crash=%d, placement=%d",
						noRetries.Spec.MaxCrashRetries, noRetries.Spec.MaxPlacementRetries)
				}
			})
		}
	})
	t.Run("cancel is terminal", func(t *testing.T) {
		created, err := jobClient.Create(ctx, job("cancel-terminal"), metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		assertField(t, created, "Run", "spec", "desiredState")
		for _, state := range []string{"Suspend", "Run", "Cancel"} {
			setField(t, created, state, "spec", "desiredState")
			created, err = jobClient.Update(ctx, created, metav1.UpdateOptions{})
			if err != nil {
				t.Fatalf("update to %s: %v", state, err)
			}
			assertField(t, created, state, "spec", "desiredState")
		}
		setField(t, created, "Run", "spec", "desiredState")
		_, err = jobClient.Update(ctx, created, metav1.UpdateOptions{})
		requireInvalid(t, err)

		unstructured.RemoveNestedField(created.Object, "spec", "desiredState")
		_, err = jobClient.Update(ctx, created, metav1.UpdateOptions{})
		requireInvalid(t, err)
	})
}

func fixture(kind, name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "scheduling.kubeml.io/v1alpha1", "kind": kind,
		"metadata": map[string]any{"name": name}, "spec": spec,
	}}
}

func setField(t *testing.T, obj *unstructured.Unstructured, value any, fields ...string) {
	t.Helper()
	if err := unstructured.SetNestedField(obj.Object, value, fields...); err != nil {
		t.Fatal(err)
	}
}

func assertField(t *testing.T, obj *unstructured.Unstructured, want any, fields ...string) {
	t.Helper()
	got, found, err := unstructured.NestedFieldNoCopy(obj.Object, fields...)
	if err != nil || !found || got != want {
		t.Errorf("%v = %v (found %t, err %v), want %v", fields, got, found, err, want)
	}
}

func requireInvalid(t *testing.T, err error) {
	t.Helper()
	if !apierrors.IsInvalid(err) {
		t.Fatalf("expected Invalid, got %v", err)
	}
}
