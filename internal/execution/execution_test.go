package execution_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAttemptJobStartsSuspended(t *testing.T) {
	for _, tt := range []struct {
		name string
		gpus int64
	}{{"CPU only", 0}, {"GPU requested", 2}} {
		t.Run(tt.name, func(t *testing.T) {
			job := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Name: "training", Namespace: "work", UID: "abc-def"},
				Spec: api.TrainingJobSpec{Image: "trainer:v1", Command: []string{"train"}}}
			hold := ledger.Hold{Key: ledger.AttemptKey{JobUID: job.UID, Number: 7}, Resources: api.Resources{CPUMilli: 500, MemoryBytes: 1048576, GPUs: tt.gpus}}
			built := execution.BuildJob(job, hold, execution.PoolConfig{GateImage: "controller:v1", NodeSelector: map[string]string{"pool": "dedicated"}})
			sp := built.Spec
			if built.Name != "km-abcdef-7" || sp.Suspend == nil || !*sp.Suspend || sp.Completions == nil || *sp.Completions != 1 || sp.Parallelism == nil || *sp.Parallelism != 1 || sp.BackoffLimit == nil || *sp.BackoffLimit != 0 || sp.PodReplacementPolicy == nil || *sp.PodReplacementPolicy != batchv1.Failed {
				t.Fatalf("unsafe Job %s: %+v", built.Name, sp)
			}
			for _, labels := range []map[string]string{built.Labels, sp.Template.Labels} {
				if labels[ledger.ManagedLabel] != "true" || labels["scheduling.kubeml.io/job-uid"] != "abc-def" || labels["scheduling.kubeml.io/attempt"] != "7" {
					t.Fatalf("missing execution identity: %v", labels)
				}
			}
			pod := sp.Template.Spec
			if len(pod.SchedulingGates) != 1 || pod.RestartPolicy != corev1.RestartPolicyNever || pod.NodeSelector["pool"] != "dedicated" || pod.TerminationGracePeriodSeconds == nil || *pod.TerminationGracePeriodSeconds != 10 || pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken || len(pod.InitContainers) != 1 || len(pod.Containers) != 1 {
				t.Fatalf("unsafe Pod template: %+v", pod)
			}
			worker, gate := pod.Containers[0], pod.InitContainers[0]
			gpu, gpuRequest := worker.Resources.Requests["nvidia.com/gpu"]
			limit, gpuLimit := worker.Resources.Limits["nvidia.com/gpu"]
			if gpuRequest != (tt.gpus > 0) || gpuLimit != gpuRequest || gpu.Value() != tt.gpus || limit.Value() != tt.gpus || len(gate.Resources.Requests) != 0 {
				t.Fatalf("unexpected GPU reservation: worker=%+v gate=%+v", worker.Resources, gate.Resources)
			}
			if gate.Image != "controller:v1" || !reflect.DeepEqual(gate.Command, []string{"/pod-gate"}) {
				t.Fatalf("wrong init gate: %+v", gate)
			}
			for _, container := range []corev1.Container{worker, gate} {
				env := map[string]corev1.EnvVar{}
				for _, v := range container.Env {
					env[v.Name] = v
				}
				for key, want := range map[string]string{"KUBEML_JOB_UID": "abc-def", "KUBEML_ATTEMPT_ID": "abc-def/7", "KUBEML_CONTROL_NAME": "km-abcdef-7-ctl", "KUBEML_REPORT_NAME": "km-abcdef-7-report"} {
					if env[key].Value != want {
						t.Errorf("%s %s=%q, want %q", container.Name, key, env[key].Value, want)
					}
				}
				for key, field := range map[string]string{"KUBEML_POD_UID": "metadata.uid", "KUBEML_NAMESPACE": "metadata.namespace"} {
					if src := env[key].ValueFrom; src == nil || src.FieldRef == nil || src.FieldRef.FieldPath != field {
						t.Errorf("%s %s must come from %s", container.Name, key, field)
					}
				}
				mounted := false
				for _, mount := range container.VolumeMounts {
					if mount.MountPath != "/var/run/kubeml/token" || !mount.ReadOnly {
						continue
					}
					for _, volume := range pod.Volumes {
						if volume.Name == mount.Name && volume.Projected != nil {
							var token, ca bool
							for _, projection := range volume.Projected.Sources {
								if s := projection.ServiceAccountToken; s != nil && s.Path == "token" && s.ExpirationSeconds != nil && *s.ExpirationSeconds == 600 {
									token = true
								}
								if c := projection.ConfigMap; c != nil && c.Name == "kube-root-ca.crt" && reflect.DeepEqual(c.Items, []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}) {
									ca = true
								}
							}
							mounted = token && ca
						}
					}
				}
				if !mounted {
					t.Errorf("%s lacks its short-lived projected credential and CA", container.Name)
				}
			}
		})
	}
}

func TestAttemptJobGateRejectsWrongPodOrAttempt(t *testing.T) {
	for _, tt := range []struct{ name, data string }{
		{"wrong pod", `{"attemptId":"job/7","permitPodUid":"duplicate"}`},
		{"wrong attempt", `{"attemptId":"job/8","permitPodUid":"selected"}`},
		{"malformed JSON", `{"attemptId":"job/7","permitPodUid":}`},
		{"invalid field type", `{"attemptId":"job/7","permitPodUid":17}`},
		{"duplicate permit field", `{"attemptId":"job/7","permitPodUid":"duplicate","permitPodUid":"selected"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			polls := 0
			const valid = `{"attemptId":"job/7","permitPodUid":"selected","mustRestore":false,"allowOlderFallback":false,"retainVersions":2}`
			err := execution.WaitForPermit(ctx, func(ctx context.Context, name string, _ metav1.GetOptions) (*corev1.ConfigMap, error) {
				if name != "km-job-7-ctl" || ctx.Err() != nil {
					t.Fatalf("gate did not poll the own ConfigMap with a live context: name=%s context=%v", name, ctx.Err())
				}
				polls++
				raw := valid
				if polls == 1 {
					raw = tt.data
				}
				return &corev1.ConfigMap{Data: map[string]string{"control.json": raw}}, nil
			}, "km-job-7-ctl", "job/7", "selected")
			if err != nil || polls != 2 {
				t.Fatalf("bad control must not authorize the gate; want success on valid second response, polls=%d err=%v", polls, err)
			}
		})
	}
}
