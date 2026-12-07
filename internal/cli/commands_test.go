package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	api "kubeml.dev/scheduler/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func newCLIClient(t *testing.T, job *api.TrainingJob, funcs interceptor.Funcs) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	b := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.TrainingJob{}).WithInterceptorFuncs(funcs)
	if job != nil {
		b.WithObjects(job)
	}
	return b.Build()
}

func TestCLIVersionWorksWithoutKubeconfig(t *testing.T) {
	var out, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"version"}, strings.NewReader(""), &out, &stderr, nil); code != 0 || out.String() != "devel\n" || stderr.Len() != 0 {
		t.Fatalf("version: exit %d stdout %q stderr %q", code, &out, &stderr)
	}
}

func TestCLIManualControls(t *testing.T) {
	ctx := context.Background()
	j := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: "operator-ns", Name: "j"}, Spec: api.TrainingJobSpec{DesiredState: api.DesiredStateRun, QueueName: "q", Image: "worker", Command: []string{"train"}}, Status: api.TrainingJobStatus{Phase: api.PhaseRunning, ProgressStep: 31}}
	deny := false
	var patch string
	c := newCLIClient(t, j, interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
		b, err := p.Data(obj)
		if err != nil {
			return err
		}
		patch = string(b)
		if deny {
			return apierrors.NewForbidden(api.GroupVersion.WithResource("trainingjobs").GroupResource(), obj.GetName(), errors.New("permission denied"))
		}
		return c.Patch(ctx, obj, p, opts...)
	}})
	factory := func(_ string, ns string) (client.Client, string, error) {
		if ns != "operator-ns" {
			t.Fatalf("namespace %q", ns)
		}
		return c, ns, nil
	}
	for _, tc := range []struct {
		command string
		state   api.DesiredState
	}{{"suspend", api.DesiredStateSuspend}, {"resume", api.DesiredStateRun}, {"cancel", api.DesiredStateCancel}} {
		var out, stderr bytes.Buffer
		if code := Run(ctx, []string{tc.command, "j", "-n", "operator-ns"}, strings.NewReader(""), &out, &stderr, factory); code != 0 || stderr.Len() != 0 || !strings.Contains(out.String(), "requested") {
			t.Fatalf("%s: exit %d stdout %q stderr %q", tc.command, code, &out, &stderr)
		}
		if patch != `{"spec":{"desiredState":"`+string(tc.state)+`"}}` {
			t.Fatalf("unsafe patch: %s", patch)
		}
		got := &api.TrainingJob{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(j), got); err != nil {
			t.Fatal(err)
		}
		want := j.Spec
		want.DesiredState = tc.state
		if !equality.Semantic.DeepEqual(got.Spec, want) || !equality.Semantic.DeepEqual(got.Status, j.Status) {
			t.Fatalf("unexpected job spec/status: %+v %+v", got.Spec, got.Status)
		}
	}
	deny = true
	var out, stderr bytes.Buffer
	if code := Run(ctx, []string{"resume", "j", "--namespace", "operator-ns"}, nil, &out, &stderr, factory); code == 0 || out.Len() != 0 || !strings.Contains(stderr.String(), "operator-ns/j") || !strings.Contains(stderr.String(), "forbidden") {
		t.Fatalf("forbidden: exit %d stdout %q stderr %q", code, &out, &stderr)
	}
}

func TestStatusAndDecisionJSON(t *testing.T) {
	ctx := context.Background()
	drain := metav1.Now()
	j := &api.TrainingJob{ObjectMeta: metav1.ObjectMeta{Namespace: "ctx-ns", Name: "j"}, Spec: api.TrainingJobSpec{QueueName: "batch", DesiredState: api.DesiredStateRun}, Status: api.TrainingJobStatus{
		Phase: api.PhaseQueued, QueueReason: "PoolContention", EffectivePriority: 17, ProgressStep: 42, LatestCheckpoint: &api.CheckpointStatus{Attempt: 2, Sequence: 3, Step: 39, FirstAcceptedAt: metav1.NewTime(time.Now().Add(-30 * time.Second))},
		Attempt: &api.JobAttemptStatus{Number: 2, DrainedAt: &drain, OutcomeReason: "Preempted"}, Conditions: []metav1.Condition{{Type: "Queued", Status: metav1.ConditionTrue, Reason: "PoolContention", LastTransitionTime: drain}},
		LastDecision: &api.SchedulingDecisionStatus{ID: "d-2", Policy: api.PolicyCheckpointAware, Reason: "PreemptionRequired", Fallback: true, Cost: api.SchedulingCostStatus{CPUMilliCoreSeconds: 45}},
	}}
	c := newCLIClient(t, j, interceptor.Funcs{})
	before := &api.TrainingJob{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(j), before); err != nil {
		t.Fatal(err)
	}
	factory := func(kubeconfig, ns string) (client.Client, string, error) {
		if kubeconfig != "caller.conf" || ns != "" {
			t.Fatalf("unexpected selection: %q, %q", kubeconfig, ns)
		}
		return c, "ctx-ns", nil
	}
	var out, stderr bytes.Buffer
	args := []string{"--kubeconfig", "caller.conf", "status", "j", "-o", "json"}
	if code := Run(ctx, args, nil, &out, &stderr, factory); code != 0 || stderr.Len() != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	var status struct {
		Phase                string
		QueueReason          string
		EffectivePriority    int64
		ProgressStep         int64
		CheckpointAgeSeconds *int64
		Attempt              *api.JobAttemptStatus
		Conditions           []metav1.Condition
		LastDecision         *api.SchedulingDecisionStatus
	}
	if err := json.Unmarshal(out.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if status.Phase != "Queued" || status.QueueReason != "PoolContention" || status.EffectivePriority != 17 || status.ProgressStep != 42 || status.CheckpointAgeSeconds == nil || *status.CheckpointAgeSeconds < 30 || *status.CheckpointAgeSeconds > 40 || status.Attempt == nil || status.Attempt.OutcomeReason != "Preempted" || len(status.Conditions) != 1 || !reflect.DeepEqual(status.LastDecision, j.Status.LastDecision) {
		t.Fatalf("bad status: %s", &out)
	}
	out.Reset()
	args[2] = "decisions"
	if code := Run(ctx, args, nil, &out, &stderr, factory); code != 0 || stderr.Len() != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	var decision api.SchedulingDecisionStatus
	if err := json.Unmarshal(out.Bytes(), &decision); err != nil || !reflect.DeepEqual(&decision, j.Status.LastDecision) {
		t.Fatalf("bad decision: %s (%v)", &out, err)
	}
	after := &api.TrainingJob{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(j), after); err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("read commands wrote the job: %v", err)
	}
}

func TestSubmitUsesSelectedNamespace(t *testing.T) {
	c := newCLIClient(t, nil, interceptor.Funcs{})
	factory := func(_, _ string) (client.Client, string, error) { return c, "ctx-ns", nil }
	var out, stderr bytes.Buffer
	manifest := "apiVersion: scheduling.kubeml.io/v1alpha1\nkind: TrainingJob\nmetadata:\n  name: j\nspec:\n  queueName: q\n  image: worker\n"
	if code := Run(context.Background(), []string{"submit", "-f", "-"}, strings.NewReader(manifest), &out, &stderr, factory); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	var got api.TrainingJob
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ctx-ns", Name: "j"}, &got); err != nil || got.Spec.QueueName != "q" {
		t.Fatalf("wrong submission: %+v (%v)", got.Spec, err)
	}
	for _, invalid := range []string{strings.Replace(manifest, "  name: j", "  name: other\n  namespace: different", 1), manifest + "---\n" + manifest} {
		if code := Run(context.Background(), []string{"submit", "-f", "-"}, strings.NewReader(invalid), io.Discard, &stderr, factory); code == 0 {
			t.Fatalf("accepted invalid manifest: %s", invalid)
		}
	}
}
