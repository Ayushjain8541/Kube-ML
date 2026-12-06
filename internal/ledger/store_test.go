package ledger_test

import (
	"context"
	"errors"
	"math"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

var (
	env    *envtest.Environment
	config *rest.Config
	live   client.Client
)

func TestMain(m *testing.M) {
	code := m.Run()
	if env != nil {
		if err := env.Stop(); err != nil {
			println(err.Error())
			code = 1
		}
	}
	os.Exit(code)
}

func TestLedgerEpochFencesOldWriter(t *testing.T) {
	ctx, store, cm := fixture(t)
	one := epoch(t, ctx, store, "leader-one")
	h := hold("first", "queue", "queue-uid", 1500)
	one, err := store.Reserve(ctx, one, h, capCPU(2000), capCPU(2000))
	ok(t, err)
	nextStore, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
	ok(t, err)
	two := epoch(t, ctx, nextStore, "leader-two")
	if two.State.Epoch.Number != one.State.Epoch.Number+1 {
		t.Fatalf("epoch did not advance: %+v -> %+v", one.State.Epoch, two.State.Epoch)
	}
	updateWithEpochOneAfterEpochTwo := updateErr(ctx, store, one, one.State)
	isError(t, updateWithEpochOneAfterEpochTwo, ledger.ErrConflict)
	// A caller cannot override the epoch carried by an old snapshot's token.
	one.State.Epoch = two.State.Epoch
	one.ResourceVersion = two.ResourceVersion
	isError(t, updateErr(ctx, store, one, one.State), ledger.ErrConflict)
	reloaded, err := store.Load(ctx)
	ok(t, err)
	_, err = store.Reserve(ctx, reloaded, hold("late", "queue", "queue-uid", 500), capCPU(2000), capCPU(2000))
	isError(t, err, ledger.ErrConflict)
	got, err := nextStore.Load(ctx)
	ok(t, err)
	onlyHold(t, got, h)
}

func TestReservationBudget(t *testing.T) {
	ctx, store, _ := fixture(t)
	start := epoch(t, ctx, store, "leader")
	first := hold("first", "a", "a-uid", 1500)
	kept, err := store.Reserve(ctx, start, first, capCPU(2000), capCPU(2000))
	ok(t, err)
	for _, test := range []struct {
		name              string
		h                 ledger.Hold
		queueCap, poolCap int64
	}{
		{"pool", hold("second", "b", "b-uid", 1000), 2000, 2000},
		{"queue-cap-decreased", hold("second", "a", "a-uid", 1), 1000, 2000},
		{"pool-cap-decreased", hold("second", "b", "b-uid", 1), 2000, 1000},
		{"queue-name-reused", hold("second", "a", "new-a-uid", 1000), 2000, 2000},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := store.Reserve(ctx, kept, test.h, capCPU(test.queueCap), capCPU(test.poolCap))
			isError(t, err, ledger.ErrBudget)
			got, err := store.Load(ctx)
			ok(t, err)
			onlyHold(t, got, first)
		})
	}
	// The old queue UID keeps charging the pool without charging the new queue's cap.
	_, err = store.Reserve(ctx, kept, hold("second", "a", "new-a-uid", 500), capCPU(500), capCPU(2000))
	ok(t, err)
}

func TestReservationContention(t *testing.T) {
	ctx, _, cm := fixture(t)
	checkedConfig := rest.CopyConfig(config)
	var gateWrites atomic.Bool
	writes := make(chan struct{}, 2)
	send := make(chan struct{})
	checkedConfig.Wrap(func(transport http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if gateWrites.Load() && req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/configmaps/"+cm.Name) {
				select {
				case writes <- struct{}{}:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
				select {
				case <-send:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return transport.RoundTrip(req)
		})
	})
	store, err := ledger.NewStore(checkedConfig, cm.Namespace, cm.Name, cm.UID, cm.ResourceVersion)
	ok(t, err)
	first := epoch(t, ctx, store, "leader")
	second, err := store.Load(ctx)
	ok(t, err)
	gateWrites.Store(true)
	if first.ResourceVersion != second.ResourceVersion {
		t.Fatal("writers did not start from the same version")
	}
	type result struct {
		h   ledger.Hold
		err error
	}
	results := make(chan result, 2)
	reserve := func(from ledger.Snapshot, h ledger.Hold) {
		_, err := store.Reserve(ctx, from, h, capCPU(2000), capCPU(2000))
		results <- result{h, err}
	}
	go reserve(first, hold("first", "a", "a-uid", 1500))
	go reserve(second, hold("second", "b", "b-uid", 1500))
	for range 2 {
		select {
		case <-writes:
		case early := <-results:
			t.Fatalf("reserve returned before reaching the API server CAS: %v", early.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(send)
	a, b := <-results, <-results
	if a.err != nil {
		a, b = b, a
	}
	ok(t, a.err)
	isError(t, b.err, ledger.ErrConflict)
	got, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, got, a.h)
	_, err = store.Reserve(ctx, got, b.h, capCPU(2000), capCPU(2000))
	isError(t, err, ledger.ErrBudget)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestLedgerReleasesOnlyAfterVerifiedStopAndRetirement(t *testing.T) {
	ctx, store, _ := fixture(t)
	h := hold("first", "a", "a-uid", 1500)
	one, err := store.Reserve(ctx, epoch(t, ctx, store, "first"), h, capCPU(2000), capCPU(2000))
	ok(t, err)
	h.NativeJob = ledger.ObjectIdentity{Name: "native", UID: "native-uid"}
	h.Pod = ledger.ObjectIdentity{Name: "pod", UID: "pod-uid"}
	h.Node = ledger.ObjectIdentity{Name: "node", UID: "node-uid"}
	h.BoundAt = h.ReservedAt.Add(time.Second)
	h.PermittedAt = h.BoundAt.Add(time.Second)
	one.State.Holds[h.Key] = h
	one.State.Decision = &ledger.Decision{
		ID: "decision", Incoming: ledger.AttemptIdentity{Key: hold("incoming", "b", "b-uid", 1000).Key, JobName: "incoming"},
		Victims: []ledger.AttemptIdentity{{Key: h.Key, JobName: h.JobName}},
		Phase:   ledger.DecisionGrace, Deadline: h.PermittedAt.Add(time.Minute), Reason: "higher-priority",
	}
	_, err = store.Update(ctx, one, one.State)
	ok(t, err)
	two := epoch(t, ctx, store, "second")
	onlyHold(t, two, h)
	if got := two.State.Decision; got == nil || got.Phase != ledger.DecisionGrace || got.Victims[0].Key != h.Key {
		t.Fatalf("lost in-flight decision across epoch: %+v", got)
	}
	h.Stop = ledger.StopProof{Kind: ledger.StopNeverPermitted, At: h.PermittedAt.Add(time.Second)}
	two.State.Holds[h.Key] = h
	isError(t, updateErr(ctx, store, two, two.State), ledger.ErrInvalidState)
	h.Stop.Kind = ledger.StopPodTerminal
	two.State.Holds[h.Key] = h
	two.State.Decision.Phase = ledger.DecisionStop
	two, err = store.Update(ctx, two, two.State)
	ok(t, err)
	next := two.State
	next.Holds = map[ledger.AttemptKey]ledger.Hold{}
	isError(t, updateErr(ctx, store, two, next), ledger.ErrInvalidState)
	h.RetiredAt = h.Stop.At.Add(time.Second)
	two.State.Holds[h.Key] = h
	two, err = store.Update(ctx, two, two.State)
	ok(t, err)
	two, err = store.Update(ctx, two, next)
	ok(t, err)
	_, err = store.Reserve(ctx, two, hold("incoming", "b", "b-uid", 1000), capCPU(2000), capCPU(2000))
	ok(t, err)
}

func TestReservationOverflowAndIdentity(t *testing.T) {
	ctx, store, _ := fixture(t)
	start := epoch(t, ctx, store, "leader")
	first := hold("first", "a", "a-uid", math.MaxInt64)
	one, err := store.Reserve(ctx, start, first, capCPU(math.MaxInt64), capCPU(math.MaxInt64))
	ok(t, err)
	_, err = store.Reserve(ctx, one, hold("second", "b", "b-uid", 1), capCPU(2000), capCPU(math.MaxInt64))
	isError(t, err, ledger.ErrBudget)
	for _, change := range []func(*ledger.Hold){
		func(h *ledger.Hold) { h.JobName = "different" },
		func(h *ledger.Hold) { h.Queue.Name = "different" },
		func(h *ledger.Hold) { h.Queue.UID = "different" },
		func(h *ledger.Hold) { h.Resources.CPUMilli-- },
	} {
		proposed := one.State
		proposed.Holds = map[ledger.AttemptKey]ledger.Hold{first.Key: first}
		h := first
		change(&h)
		proposed.Holds[first.Key] = h
		isError(t, updateErr(ctx, store, one, proposed), ledger.ErrInvalidState)
	}
	proposed := one.State
	proposed.Holds = map[ledger.AttemptKey]ledger.Hold{}
	isError(t, updateErr(ctx, store, one, proposed), ledger.ErrInvalidState)
	second := hold("second", "b", "b-uid", 1)
	proposed.Holds = map[ledger.AttemptKey]ledger.Hold{first.Key: first, second.Key: second}
	isError(t, updateErr(ctx, store, one, proposed), ledger.ErrInvalidState)
	got, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, got, first)
}

func TestLedgerBootstrapRequiresPrecreatedEmptyLedgerAndNoExecutions(t *testing.T) {
	ctx, store, cm := fixture(t)
	withoutToken, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
	ok(t, err)
	_, err = withoutToken.BeginEpoch(ctx, "leader")
	isError(t, err, ledger.ErrInvalidState)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: cm.Namespace, Name: "orphan", OwnerReferences: []metav1.OwnerReference{{
			APIVersion: api.GroupVersion.String(), Kind: "TrainingJob", Name: "missing", UID: "old-job-uid",
		}}},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "train", Image: "trainer"}}, RestartPolicy: corev1.RestartPolicyNever,
		}}},
	}
	ok(t, live.Create(ctx, job))
	_, err = store.BeginEpoch(ctx, "leader")
	isError(t, err, ledger.ErrInvalidState)
	ok(t, live.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: cm.Namespace, Name: "orphan-pod", Labels: map[string]string{ledger.ManagedLabel: "true"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "train", Image: "trainer"}}},
	}
	ok(t, live.Create(ctx, pod))
	_, err = store.BeginEpoch(ctx, "leader")
	isError(t, err, ledger.ErrInvalidState)
	ok(t, live.Delete(ctx, pod, client.GracePeriodSeconds(0)))
	fresh := epoch(t, ctx, store, "leader")
	if len(fresh.State.Holds) != 0 {
		t.Fatal("fresh bootstrap has holds")
	}
}

func TestLedgerCorruptedStateRequiresRestoration(t *testing.T) {
	ctx, store, cm := fixture(t)
	provisionedVersion := cm.ResourceVersion
	h := hold("first", "a", "a-uid", 1500)
	one, err := store.Reserve(ctx, epoch(t, ctx, store, "first"), h, capCPU(2000), capCPU(2000))
	ok(t, err)
	key := client.ObjectKeyFromObject(cm)
	ok(t, live.Get(ctx, key, cm))
	good := cm.Data["state.json"]
	for _, damaged := range []string{"", "{", strings.Replace(good, `"schemaVersion":1`, `"schemaVersion":99`, 1), strings.Replace(good, `"schemaVersion":1`, `"schemaVersion":1,"schemaVersion":1`, 1), strings.Repeat(" ", 1<<20-100)} {
		if damaged == "" {
			delete(cm.Data, "state.json")
		} else {
			cm.Data["state.json"] = damaged
		}
		ok(t, live.Update(ctx, cm))
		restarted, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, provisionedVersion)
		ok(t, err)
		_, err = restarted.Load(ctx)
		isError(t, err, ledger.ErrInvalidState)
		_, err = restarted.BeginEpoch(ctx, "second")
		isError(t, err, ledger.ErrInvalidState)
		isError(t, updateErr(ctx, store, one, one.State), ledger.ErrInvalidState)
		cm.Data = map[string]string{"state.json": good}
	}
	ok(t, live.Update(ctx, cm))
	onlyHold(t, epoch(t, ctx, store, "second"), h)
	ok(t, live.Delete(ctx, cm))
	_, err = store.BeginEpoch(ctx, "third")
	isError(t, err, ledger.ErrInvalidState)
	replacement := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cm.Namespace, Name: cm.Name}, Data: cm.Data}
	ok(t, live.Create(ctx, replacement))
	_, err = store.Load(ctx)
	isError(t, err, ledger.ErrInvalidState)
	_, err = store.BeginEpoch(ctx, "third")
	isError(t, err, ledger.ErrInvalidState)
}

func fixture(t *testing.T) (context.Context, *ledger.Store, *corev1.ConfigMap) {
	t.Helper()
	if live == nil {
		env = &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true}
		var err error
		config, err = env.Start()
		ok(t, err)
		scheme := runtime.NewScheme()
		ok(t, corev1.AddToScheme(scheme))
		ok(t, batchv1.AddToScheme(scheme))
		ok(t, api.AddToScheme(scheme))
		live, err = client.New(config, client.Options{Scheme: scheme})
		ok(t, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "ledger-"}}
	ok(t, live.Create(ctx, ns))
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "admission"}}
	ok(t, live.Create(ctx, cm))
	store, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, cm.ResourceVersion)
	ok(t, err)
	return ctx, store, cm
}

func epoch(t *testing.T, ctx context.Context, store *ledger.Store, leader string) ledger.Snapshot {
	t.Helper()
	s, err := store.BeginEpoch(ctx, leader)
	ok(t, err)
	return s
}

func hold(job, queue, queueUID string, cpu int64) ledger.Hold {
	return ledger.Hold{
		Key: ledger.AttemptKey{JobUID: types.UID(job + "-uid"), Number: 1}, JobName: job,
		Queue: ledger.ObjectIdentity{Name: queue, UID: types.UID(queueUID)}, Resources: api.Resources{CPUMilli: cpu, MemoryBytes: 1},
		ReservedAt: time.Unix(10, 0).UTC(),
	}
}

func capCPU(cpu int64) api.Resources { return api.Resources{CPUMilli: cpu, MemoryBytes: 1024} }

func updateErr(ctx context.Context, store *ledger.Store, from ledger.Snapshot, next ledger.State) error {
	_, err := store.Update(ctx, from, next)
	return err
}

func onlyHold(t *testing.T, snapshot ledger.Snapshot, want ledger.Hold) {
	t.Helper()
	if got := snapshot.State.Holds[want.Key]; len(snapshot.State.Holds) != 1 || got != want {
		t.Fatalf("holds = %+v; want only %+v", snapshot.State.Holds, want)
	}
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func isError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v; want %v", err, want)
	}
}
