package ledger_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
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

func TestLedgerStoreHasOneLeadershipTenure(t *testing.T) {
	ctx, _, cm := fixture(t)
	cfg, arm, parked, release := parkLedgerWrite(cm.Name)
	store, err := ledger.NewStore(cfg, cm.Namespace, cm.Name, cm.UID, cm.ResourceVersion)
	ok(t, err)
	arm.Store(true)
	first := make(chan error, 1)
	go func() {
		_, err := store.BeginEpoch(ctx, "first")
		first <- err
	}()
	select {
	case <-parked:
	case err := <-first:
		t.Fatalf("first epoch returned before its CAS: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, concurrentErr := store.BeginEpoch(ctx, "concurrent")
	close(release)
	isError(t, concurrentErr, ledger.ErrConflict)
	ok(t, <-first)
	_, err = store.BeginEpoch(ctx, "second")
	isError(t, err, ledger.ErrConflict)
	got, err := store.Load(ctx)
	ok(t, err)
	if got.State.Epoch != (ledger.Epoch{Number: 1, Leader: "first"}) {
		t.Fatalf("unexpected epoch after repeated acquisition: %+v", got.State.Epoch)
	}
}

func TestLedgerEpochCASFencesWriteAfterLastRead(t *testing.T) {
	ctx, _, cm := fixture(t)
	cfg, arm, parked, release := parkLedgerWrite(cm.Name)
	old, err := ledger.NewStore(cfg, cm.Namespace, cm.Name, cm.UID, cm.ResourceVersion)
	ok(t, err)
	one := epoch(t, ctx, old, "first")
	h := hold("first", "a", "a-uid", 1000)
	one, err = old.Reserve(ctx, one, h, capCPU(2000), capCPU(2000))
	ok(t, err)
	arm.Store(true)
	late := make(chan error, 1)
	go func() {
		_, err := old.Reserve(ctx, one, hold("late", "a", "a-uid", 500), capCPU(2000), capCPU(2000))
		late <- err
	}()
	select {
	case <-parked:
	case err := <-late:
		t.Fatalf("old write returned before its CAS: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	next, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
	ok(t, err)
	two := epoch(t, ctx, next, "second")
	close(release)
	isError(t, <-late, ledger.ErrConflict)
	got, err := next.Load(ctx)
	ok(t, err)
	onlyHold(t, got, h)
	if got.ResourceVersion != two.ResourceVersion {
		t.Fatal("old writer changed the ledger after its epoch was fenced")
	}
}

func parkLedgerWrite(name string) (*rest.Config, *atomic.Bool, <-chan struct{}, chan struct{}) {
	cfg := rest.CopyConfig(config)
	arm := &atomic.Bool{}
	parked, release := make(chan struct{}), make(chan struct{})
	cfg.Wrap(func(transport http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/configmaps/"+name) && arm.Swap(false) {
				close(parked)
				select {
				case <-release:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return transport.RoundTrip(req)
		})
	})
	return cfg, arm, parked, release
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
	ctx, store, cm := fixture(t)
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
		Queue: h.Queue, IncomingGeneration: 1, QueueGeneration: 1, Baselines: []int64{0}, Policy: api.PolicyCheckpointAware,
	}
	_, err = store.Update(ctx, one, one.State)
	ok(t, err)
	store, err = ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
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
	for _, tt := range []struct {
		name    string
		rewrite func(*ledger.Hold)
	}{
		{"permit", func(h *ledger.Hold) { h.PermittedAt = h.BoundAt }},
		{"stop", func(h *ledger.Hold) { h.Stop.At = h.PermittedAt }},
		{"retirement", func(h *ledger.Hold) { h.RetiredAt = h.Stop.At }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rewritten := h
			tt.rewrite(&rewritten)
			proposed := two.State
			proposed.Holds = map[ledger.AttemptKey]ledger.Hold{h.Key: rewritten}
			isError(t, updateErr(ctx, store, two, proposed), ledger.ErrInvalidState)
		})
	}
	two, err = store.Update(ctx, two, next)
	ok(t, err)
	_, err = store.Reserve(ctx, two, hold("incoming", "b", "b-uid", 1000), capCPU(2000), capCPU(2000))
	ok(t, err)
}

func TestLedgerStopDecisionCannotAbandonVictims(t *testing.T) {
	ctx, store, _ := fixture(t)
	h := hold("worker", "queue", "queue-uid", 1000)
	s, err := store.Reserve(ctx, epoch(t, ctx, store, "leader"), h, capCPU(2000), capCPU(2000))
	ok(t, err)
	d := ledger.Decision{
		ID: "decision", Incoming: ledger.AttemptIdentity{Key: ledger.AttemptKey{JobUID: "incoming", Number: 1}, JobName: "incoming"},
		Victims: []ledger.AttemptIdentity{{Key: h.Key, JobName: h.JobName}},
		Phase:   ledger.DecisionGrace, Deadline: h.ReservedAt.Add(time.Minute), Reason: "PreemptionRequired",
		Queue: h.Queue, IncomingGeneration: 1, QueueGeneration: 1, Baselines: []int64{0}, Policy: api.PolicyCheckpointAware,
	}
	s.State.Decision = &d
	s, err = store.Update(ctx, s, s.State)
	ok(t, err)
	s.State.Decision.Phase = ledger.DecisionStop
	s, err = store.Update(ctx, s, s.State)
	ok(t, err)
	next := s.State
	next.Decision = nil
	isError(t, updateErr(ctx, store, s, next), ledger.ErrInvalidState)
}

func TestLedgerDrainIntentCannotBeClearedOrPermitIssuedAfterward(t *testing.T) {
	ctx, store, _ := fixture(t)
	h := hold("draining", "a", "queue-uid", 500)
	initial, err := store.Reserve(ctx, epoch(t, ctx, store, "leader"), h, capCPU(2000), capCPU(2000))
	ok(t, err)
	h.NativeJob = ledger.ObjectIdentity{Name: "native", UID: "native-uid"}
	h.Pod = ledger.ObjectIdentity{Name: "pod", UID: "pod-uid"}
	h.Node = ledger.ObjectIdentity{Name: "node", UID: "node-uid"}
	h.BoundAt = h.ReservedAt.Add(time.Second)
	h.DrainStartedAt = h.BoundAt.Add(time.Second)
	initial.State.Holds[h.Key] = h
	draining, err := store.Update(ctx, initial, initial.State)
	ok(t, err)
	for _, change := range []func(*ledger.Hold){
		func(h *ledger.Hold) { h.DrainStartedAt = time.Time{} },
		func(h *ledger.Hold) { h.DrainStartedAt = h.DrainStartedAt.Add(time.Second) },
		func(h *ledger.Hold) { h.PermittedAt = h.BoundAt }, // Backdating cannot circumvent intent.
		func(h *ledger.Hold) { h.DrainStartedAt = time.Time{}; h.PermittedAt = h.BoundAt },
	} {
		proposed := h
		change(&proposed)
		draining.State.Holds[h.Key] = proposed
		isError(t, updateErr(ctx, store, draining, draining.State), ledger.ErrInvalidState)
	}
	persisted, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, persisted, h)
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
	got, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, got, first)
}

func TestReservationUpdateCannotAddHold(t *testing.T) {
	ctx, store, _ := fixture(t)
	first := hold("first", "a", "a-uid", 1500)
	one, err := store.Reserve(ctx, epoch(t, ctx, store, "leader"), first, capCPU(2000), capCPU(2000))
	ok(t, err)
	second := hold("second", "b", "b-uid", 1000)
	proposed := one.State
	proposed.Holds = map[ledger.AttemptKey]ledger.Hold{first.Key: first, second.Key: second}
	isError(t, updateErr(ctx, store, one, proposed), ledger.ErrInvalidState)
	got, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, got, first)
}

func TestReservationDirectDecisionIsDurableAndImmutable(t *testing.T) {
	ctx, store, _ := fixture(t)
	start := epoch(t, ctx, store, "leader")
	h := hold("first", "a", "a-uid", 1500)
	h.Direct = ledger.DirectAdmission{Policy: api.PolicyPriorityOnly, Reason: "PreemptionRequired"}
	_, err := store.Reserve(ctx, start, h, capCPU(2000), capCPU(2000))
	isError(t, err, ledger.ErrInvalidState)
	h.Direct.Reason = "Backfill"
	_, err = store.Reserve(ctx, start, h, capCPU(2000), capCPU(2000))
	ok(t, err)
	persisted, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, persisted, h)
	next := persisted.State
	changed := h
	changed.Direct.Reason = "Fits"
	next.Holds = map[ledger.AttemptKey]ledger.Hold{h.Key: changed}
	isError(t, updateErr(ctx, store, persisted, next), ledger.ErrInvalidState)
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
	digest := cm.Annotations[digestKey]
	for _, damaged := range []string{"", "{", strings.Replace(good, `"schemaVersion":1`, `"schemaVersion":99`, 1), strings.Replace(good, `"schemaVersion":1`, `"schemaVersion":1,"schemaVersion":1`, 1), strings.Repeat(" ", 1<<20-100)} {
		if damaged == "" {
			delete(cm.Data, "state.json")
		} else {
			cm.Data["state.json"] = damaged
		}
		signState(cm, damaged) // Test structural validation even if the checksum is correct.
		ok(t, live.Update(ctx, cm))
		restarted, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, provisionedVersion)
		ok(t, err)
		_, err = restarted.Load(ctx)
		isError(t, err, ledger.ErrInvalidState)
		_, err = restarted.BeginEpoch(ctx, "second")
		isError(t, err, ledger.ErrInvalidState)
		isError(t, updateErr(ctx, store, one, one.State), ledger.ErrInvalidState)
		cm.Data = map[string]string{"state.json": good}
		signState(cm, good)
	}
	ok(t, live.Update(ctx, cm))
	restarted, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, provisionedVersion)
	ok(t, err)
	onlyHold(t, epoch(t, ctx, restarted, "second"), h)
	ok(t, live.Delete(ctx, cm))
	_, err = restarted.Load(ctx)
	isError(t, err, ledger.ErrInvalidState)
	replacement := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cm.Namespace, Name: cm.Name, Annotations: map[string]string{digestKey: digest}}, Data: cm.Data}
	ok(t, live.Create(ctx, replacement))
	_, err = store.Load(ctx)
	isError(t, err, ledger.ErrInvalidState)
	reopened, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, provisionedVersion)
	ok(t, err)
	_, err = reopened.BeginEpoch(ctx, "third")
	isError(t, err, ledger.ErrInvalidState)
}

const digestKey = "scheduling.kubeml.io/state-sha256"

func signState(cm *corev1.ConfigMap, data string) {
	if cm.Annotations == nil {
		cm.Annotations = make(map[string]string)
	}
	cm.Annotations[digestKey] = fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
}

func TestLedgerRejectsAbsentOrNullHoldResources(t *testing.T) {
	ctx, store, cm := fixture(t)
	h := hold("charged", "a", "a-uid", 1500)
	_, err := store.Reserve(ctx, epoch(t, ctx, store, "first"), h, capCPU(2000), capCPU(2000))
	ok(t, err)
	ok(t, live.Get(ctx, client.ObjectKeyFromObject(cm), cm))
	good := cm.Data["state.json"]
	for _, tt := range []struct{ name, old, replacement string }{
		{"missing GPU", `,"gpus":0`, ""},
		{"null GPU", `"gpus":0`, `"gpus":null`},
		{"missing CPU", `"cpuMilli":1500,`, ""},
		{"null CPU", `"cpuMilli":1500`, `"cpuMilli":null`},
		{"missing memory", `"memoryBytes":1,`, ""},
		{"null memory", `"memoryBytes":1`, `"memoryBytes":null`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			invalid := strings.Replace(good, tt.old, tt.replacement, 1)
			if invalid == good {
				t.Fatal("fixture did not remove the intended value")
			}
			cm.Data["state.json"] = invalid
			signState(cm, invalid)
			ok(t, live.Update(ctx, cm))
			_, err := store.Load(ctx)
			isError(t, err, ledger.ErrInvalidState)
		})
	}
	cm.Data["state.json"] = good
	signState(cm, good)
	ok(t, live.Update(ctx, cm))
	got, err := store.Load(ctx)
	ok(t, err)
	onlyHold(t, got, h) // Explicit gpus:0 is valid.
}

func TestLedgerRejectsStateReplay(t *testing.T) {
	ctx, old, cm := fixture(t)
	one := epoch(t, ctx, old, "first")
	key := client.ObjectKeyFromObject(cm)
	ok(t, live.Get(ctx, key, cm))
	earlier := cm.Data["state.json"]
	h := hold("charged", "a", "a-uid", 1500)
	_, err := old.Reserve(ctx, one, h, capCPU(2000), capCPU(2000))
	ok(t, err)
	newWriter, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
	ok(t, err)
	two := epoch(t, ctx, newWriter, "second")
	ok(t, live.Get(ctx, key, cm))
	current := cm.Data["state.json"]
	cm.Data["state.json"] = earlier
	ok(t, live.Update(ctx, cm))
	_, err = old.Load(ctx)
	isError(t, err, ledger.ErrInvalidState)
	_, err = old.Reserve(ctx, one, h, capCPU(2000), capCPU(2000))
	isError(t, err, ledger.ErrInvalidState)
	isError(t, updateErr(ctx, newWriter, two, two.State), ledger.ErrInvalidState)
	fresh, err := ledger.NewStore(config, cm.Namespace, cm.Name, cm.UID, "")
	ok(t, err)
	_, err = fresh.BeginEpoch(ctx, "third")
	isError(t, err, ledger.ErrInvalidState)
	cm.Data["state.json"] = current
	ok(t, live.Update(ctx, cm))
	got, err := old.Load(ctx)
	ok(t, err)
	onlyHold(t, got, h)
	_, err = old.Reserve(ctx, got, hold("late", "a", "a-uid", 500), capCPU(2000), capCPU(2000))
	isError(t, err, ledger.ErrConflict)
	onlyHold(t, epoch(t, ctx, fresh, "third"), h)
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
