//go:build e2e

// Package e2e exercises the released chart in an owned, disposable kind cluster.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/execution"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	poolSelector = "scheduling.kubeml.io/pool=acceptance"
	managedPods  = "scheduling.kubeml.io/managed=true"
	queueName    = "acceptance"
	jobPin       = "acceptance.kubeml.io/hold-job-gc"
	jobMemory    = 512 << 20
	poolMemory   = 2 << 30
	pollInterval = 125 * time.Millisecond
)

type harness struct {
	t                   *testing.T
	ctx                 context.Context
	cfg                 *rest.Config
	kube                *kubernetes.Clientset
	api                 client.Client
	ns, config, context string
	root, artifacts     string
	poolCPU             int64
	obs                 *observation
}

type attempt struct {
	job, pod                    string
	jobUID, podUID, trainingUID types.UID
	number                      int
}

type persisted struct {
	ResourceVersion string `json:"resourceVersion"`
	Epoch           ledger.Epoch
	Holds           []ledger.Hold
	Decision        *ledger.Decision
}

type podEvent struct {
	kind                     watch.EventType
	name, job, node          string
	uid, jobUID, trainingUID types.UID
	number                   int
	phase                    corev1.PodPhase
	unschedulable, running   bool
	exit                     *int32
}

type observation struct {
	mu       sync.Mutex
	pods     []podEvent
	states   []persisted
	err      error
	done     chan struct{}
	queueCPU int64
}

func install(t *testing.T, poolCPU int64, replicas int) *harness {
	t.Helper()
	config, clusterContext := os.Getenv("KUBEML_E2E_KUBECONFIG"), os.Getenv("KUBEML_E2E_CONTEXT")
	cluster, valid := strings.CutPrefix(clusterContext, "kind-kubeml-")
	if !valid || cluster == "" || !filepath.IsAbs(config) || filepath.Base(config) != "kubeconfig" {
		t.Fatal("run via make e2e: an explicit owned kind kubeconfig is required")
	}
	owner, err := os.ReadFile(filepath.Join(filepath.Dir(config), "owned-cluster"))
	ok(t, err)
	ownerName, _, complete := strings.Cut(string(owner), "\n")
	if !complete || clusterContext != "kind-"+ownerName {
		t.Fatal("kubeconfig and kind ownership marker disagree")
	}
	raw, err := clientcmd.LoadFromFile(config)
	ok(t, err)
	if raw.CurrentContext != clusterContext || len(raw.Contexts) != 1 {
		t.Fatal("kubeconfig must contain only the generated kind context")
	}
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, clusterContext, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	ok(t, err)
	server, err := url.Parse(cfg.Host)
	ok(t, err)
	if server.Scheme != "https" || server.Hostname() != "127.0.0.1" || cfg.ExecProvider != nil || cfg.AuthProvider != nil {
		t.Fatal("expected local kind API server without an external credential provider")
	}
	cfg.Timeout = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	kube, err := kubernetes.NewForConfig(cfg)
	ok(t, err)
	scheme := runtime.NewScheme()
	ok(t, api.AddToScheme(scheme))
	apiClient, err := client.New(cfg, client.Options{Scheme: scheme})
	ok(t, err)
	if poolCPU == 0 {
		nodes, err := kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: poolSelector})
		ok(t, err)
		for _, n := range nodes.Items {
			poolCPU += n.Status.Allocatable.Cpu().MilliValue()
		}
	}
	h := &harness{t: t, ctx: ctx, cfg: cfg, kube: kube, api: apiClient, config: config, context: clusterContext,
		ns: "e2e-" + strings.ToLower(strings.TrimPrefix(t.Name(), "TestKind")), root: os.Getenv("KUBEML_E2E_ROOT"),
		artifacts: filepath.Join(os.Getenv("KUBEML_E2E_ARTIFACTS"), t.Name()), poolCPU: poolCPU,
		obs: &observation{done: make(chan struct{})}}
	if !filepath.IsAbs(h.root) || !filepath.IsAbs(h.artifacts) {
		t.Fatal("absolute repository and artifact paths are required")
	}
	ok(t, os.MkdirAll(h.artifacts, 0700))
	t.Cleanup(h.collect)
	h.run(nil, "helm", "install", "kubeml", filepath.Join(h.root, "charts/kubeml"), "--kubeconfig", config, "--kube-context", clusterContext,
		"--namespace", h.ns, "--create-namespace", "--wait", "--timeout", "90s",
		"--set", "image.repository=kubeml-controller,image.tag=e2e,image.pullPolicy=Never",
		"--set", fmt.Sprintf("replicaCount=%d,pool.capacity.cpuMilli=%d,pool.capacity.memoryBytes=%d", replicas, poolCPU, poolMemory),
		"--set", `pool.nodeSelector.scheduling\.kubeml\.io/pool=acceptance`)
	h.wait("controller acquired leadership and initialized ledger", func() bool { return h.state().Epoch.Number > 0 })
	h.observe()
	return h
}

func (h *harness) forTest(t *testing.T) *harness {
	copy := *h
	copy.t = t
	return &copy
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func gone(t *testing.T, err error) bool {
	t.Helper()
	if apierrors.IsNotFound(err) {
		return true
	}
	ok(t, err)
	return false
}

func key(ns, name string) client.ObjectKey { return client.ObjectKey{Namespace: ns, Name: name} }

func (h *harness) wait(what string, condition func() bool) {
	h.t.Helper()
	// Kubernetes includes a scheduler, admission caches, volume binding,
	// kubelet termination and garbage collection; synchronize on their facts.
	timer := time.NewTimer(45 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for !condition() {
		select {
		case <-timer.C:
			h.t.Fatalf("timed out waiting for %s (artifacts: %s)", what, h.artifacts)
		case <-tick.C:
		}
	}
}

func (h *harness) run(input []byte, name string, args ...string) string {
	h.t.Helper()
	timeout := 30 * time.Second
	if name == "helm" {
		timeout = 100 * time.Second
	}
	ctx, cancel := context.WithTimeout(h.ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		h.t.Fatalf("%s %q: %v\n%s", name, args, err, out)
	}
	return string(out)
}

func (h *harness) kubectlArgs(args ...string) []string {
	return append([]string{"--kubeconfig", h.config, "--context", h.context, "-n", h.ns}, args...)
}

func (h *harness) cli(args ...string) string {
	h.t.Helper()
	return h.run(nil, os.Getenv("KUBEML_E2E_CLI"), append([]string{"--kubeconfig", h.config, "-n", h.ns}, args...)...)
}

func (h *harness) queueSpec(cpu int64, policy api.Policy, grace, placement int32) *api.TrainingQueue {
	return &api.TrainingQueue{ObjectMeta: metav1.ObjectMeta{Namespace: h.ns, Name: queueName}, Spec: api.TrainingQueueSpec{
		Budget: api.Resources{CPUMilli: cpu, MemoryBytes: poolMemory}, Policy: policy,
		GraceSeconds: grace, GraceExpiry: api.GraceExpiryUseLastCommitted, PlacementTimeoutSeconds: placement, StartupTimeoutSeconds: 35,
	}}
}

func (h *harness) queue(cpu int64, policy api.Policy, grace, placement int32) {
	h.t.Helper()
	ok(h.t, h.api.Create(h.ctx, h.queueSpec(cpu, policy, grace, placement)))
	h.obs.queueCPU = cpu
}

func (h *harness) fixture(name, image string, priority int32, cpu int64, command, args []string) *api.TrainingJob {
	return &api.TrainingJob{TypeMeta: metav1.TypeMeta{APIVersion: api.GroupVersion.String(), Kind: "TrainingJob"},
		ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: api.TrainingJobSpec{QueueName: queueName, Image: image, Command: command, Args: args,
			Priority: priority, DesiredState: api.DesiredStateRun, Resources: api.Resources{CPUMilli: cpu, MemoryBytes: jobMemory},
			Checkpoint:      api.CheckpointSpec{StorageClassName: "standard", Size: resource.MustParse("128Mi"), RetainVersions: 4, PVCOnDelete: api.PVCDelete},
			MaxCrashRetries: 1, MaxPlacementRetries: 1,
		}}
}

func (h *harness) torch(name string, priority int32, cpu int64, steps int, pause string, killOnTerm bool) *api.TrainingJob {
	return h.fixture(name, "kubeml-pytorch:e2e", priority, cpu, []string{"python", "-u", "-c", supervisor}, []string{
		strconv.FormatBool(killOnTerm), torchProbe, pause, "--steps", strconv.Itoa(steps), "--checkpoint-every", "5", "--step-delay-ms", "125",
	})
}

func (h *harness) submit(job *api.TrainingJob) {
	h.t.Helper()
	data, err := json.Marshal(job)
	ok(h.t, err)
	h.run(data, os.Getenv("KUBEML_E2E_CLI"), "--kubeconfig", h.config, "-n", h.ns, "submit", "-f", "-")
}

func (h *harness) job(name string) *api.TrainingJob {
	h.t.Helper()
	j := &api.TrainingJob{}
	ok(h.t, h.api.Get(h.ctx, key(h.ns, name), j))
	return j
}

func (h *harness) waitJob(what, name string, predicate func(*api.TrainingJob) bool) *api.TrainingJob {
	h.t.Helper()
	var current *api.TrainingJob
	h.wait(what, func() bool {
		current = h.job(name)
		return predicate(current)
	})
	return current
}

func (h *harness) phase(name string, want api.Phase) *api.TrainingJob {
	h.t.Helper()
	return h.waitJob(name+" "+string(want), name, func(j *api.TrainingJob) bool {
		if j.Status.Phase == want {
			return j.Status.ObservedGeneration == j.Generation
		}
		switch j.Status.Phase {
		case api.PhaseFailed, api.PhaseCancelled, api.PhaseSucceeded:
			h.t.Fatalf("%s reached %s, not %s (reason: %s, attempt: %+v)", name, j.Status.Phase, want, j.Status.QueueReason, j.Status.Attempt)
		}
		return false
	})
}

func parseState(cm *corev1.ConfigMap) (persisted, error) {
	var s persisted
	var err error
	if text := cm.Data["state.json"]; text != "" {
		err = json.Unmarshal([]byte(text), &s)
	}
	s.ResourceVersion = cm.ResourceVersion
	return s, err
}

func (h *harness) state() persisted {
	h.t.Helper()
	cm, err := h.kube.CoreV1().ConfigMaps(h.ns).Get(h.ctx, "kubeml-ledger", metav1.GetOptions{})
	ok(h.t, err)
	s, err := parseState(cm)
	ok(h.t, err)
	return s
}

func (h *harness) decision(phase ledger.DecisionPhase) *ledger.Decision {
	h.t.Helper()
	var d *ledger.Decision
	h.wait("persisted preemption decision "+string(phase), func() bool {
		d = h.state().Decision
		return d != nil && d.Phase == phase
	})
	return d
}

func (h *harness) checkDecision(d *ledger.Decision, victim attempt, incoming string) {
	h.t.Helper()
	if len(d.Victims) != 1 || d.Victims[0].Key.JobUID != victim.trainingUID || d.Victims[0].Key.Number != int64(victim.number) || d.Incoming.Key.JobUID != h.job(incoming).UID {
		h.t.Fatalf("expected decision for %s against attempt %+v; got %+v", incoming, victim, d)
	}
}

func (h *harness) noHold(uid types.UID) {
	h.t.Helper()
	for _, hold := range h.state().Holds {
		if hold.Key.JobUID == uid {
			h.t.Fatalf("retired/blocked job %s still has hold %+v", uid, hold)
		}
	}
}

func (h *harness) emptyLedger() persisted {
	h.t.Helper()
	var final persisted
	h.wait("all native holds and decisions released", func() bool {
		final = h.state()
		return final.Epoch.Number > 0 && len(final.Holds) == 0 && final.Decision == nil
	})
	return final
}

// Verify the hold order through the exact final version served by the live
// API. A current GET alone cannot prove a buffered watch was fully consumed.
func (h *harness) verifyRestartHistory(final persisted, expected ...ledger.AttemptKey) {
	h.t.Helper()
	if final.ResourceVersion == "" {
		h.t.Fatal("live final ledger has no resourceVersion")
	}
	h.wait("ledger watch reaches exact final resourceVersion "+final.ResourceVersion, func() bool {
		h.obs.mu.Lock()
		defer h.obs.mu.Unlock()
		ok(h.t, h.obs.err)
		end := slices.IndexFunc(h.obs.states, func(s persisted) bool { return s.ResourceVersion == final.ResourceVersion })
		if end == -1 {
			return false
		}
		if end < len(expected) || len(h.obs.states[end].Holds) != 0 || h.obs.states[end].Decision != nil {
			h.t.Fatalf("short or nonfinal ledger history at %q: %d snapshots", final.ResourceVersion, end+1)
		}
		observed := make([]ledger.AttemptKey, 0, len(expected))
		var previous ledger.AttemptKey
		for _, s := range h.obs.states[:end] {
			if len(s.Holds) == 0 {
				previous = ledger.AttemptKey{}
				continue
			}
			if len(s.Holds) != 1 {
				h.t.Fatalf("single-slot history has overlapping holds at %q: %+v", s.ResourceVersion, s.Holds)
			}
			current := s.Holds[0].Key
			if previous != current {
				observed = append(observed, current)
				previous = current
			}
		}
		if !slices.Equal(observed, expected) {
			h.t.Fatalf("ledger watch holds before final resourceVersion %q: got %v, want %v", final.ResourceVersion, observed, expected)
		}
		h.t.Logf("ledger watch consumed exact final resourceVersion %q after %d ordered snapshots; observed holds %v", final.ResourceVersion, end+1, observed)
		return true
	})
}

func (h *harness) noAdmission(name string) {
	h.t.Helper()
	j := h.job(name)
	h.noHold(j.UID)
	if j.Status.Attempt != nil || len(h.nativeJobs(j.UID)) != 0 {
		h.t.Fatalf("%s obtained a native attempt before victim retirement", name)
	}
}

func (h *harness) nativeJobs(uid types.UID) []batchv1.Job {
	h.t.Helper()
	jobs, err := h.kube.BatchV1().Jobs(h.ns).List(h.ctx, metav1.ListOptions{LabelSelector: execution.JobUIDLabel + "=" + string(uid)})
	ok(h.t, err)
	return jobs.Items
}

func fromStatus(j *api.TrainingJob) attempt {
	a := j.Status.Attempt
	return attempt{job: a.JobRef.Name, jobUID: a.JobRef.UID, pod: a.PodRef.Name, podUID: a.PodRef.UID, trainingUID: j.UID, number: int(a.Number)}
}

func (h *harness) atCheckpoint(name string, number, step int) attempt {
	h.t.Helper()
	j := h.waitJob(fmt.Sprintf("%s attempt %d accepted checkpoint step %d", name, number, step), name, func(j *api.TrainingJob) bool {
		a, c := j.Status.Attempt, j.Status.LatestCheckpoint
		if j.Status.Phase == api.PhaseFailed {
			h.t.Fatalf("%s failed before checkpoint: %+v", name, j.Status)
		}
		return j.Status.Phase == api.PhaseRunning && a != nil && a.Number == int64(number) && a.JobRef != nil && a.PodRef != nil && c != nil && c.Attempt == int64(number) && c.Step == int64(step)
	})
	a := fromStatus(j)
	h.waitPodEvent(a.pod, "selected worker running under its native Job", func(e podEvent) bool {
		return e.uid == a.podUID && e.jobUID == a.jobUID && e.running && e.node != ""
	})
	claim, err := h.kube.CoreV1().PersistentVolumeClaims(h.ns).Get(h.ctx, execution.CheckpointClaimName(j.UID), metav1.GetOptions{})
	ok(h.t, err)
	if claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName == "" {
		h.t.Fatalf("no bound native checkpoint PVC for %s", name)
	}
	return a
}

func (h *harness) waitRequest(a attempt, prefix string) execution.Control {
	h.t.Helper()
	var control execution.Control
	h.wait("checkpoint request "+prefix+" for "+a.job, func() bool {
		cm, err := h.kube.CoreV1().ConfigMaps(h.ns).Get(h.ctx, a.job+"-ctl", metav1.GetOptions{})
		ok(h.t, err)
		control = execution.Control{}
		ok(h.t, json.Unmarshal([]byte(cm.Data[execution.ControlDataKey]), &control))
		return control.PermitPodUID == a.podUID && control.CheckpointRequest != nil && strings.HasPrefix(control.CheckpointRequest.ID, prefix)
	})
	return control
}

func (h *harness) pinJob(a attempt) func() {
	h.t.Helper()
	obj, err := h.kube.BatchV1().Jobs(h.ns).Get(h.ctx, a.job, metav1.GetOptions{})
	ok(h.t, err)
	if obj.UID != a.jobUID || obj.DeletionTimestamp != nil {
		h.t.Fatalf("expected exact live native Job before adding test barrier: %+v", a)
	}
	obj.Finalizers = append(obj.Finalizers, jobPin)
	_, err = h.kube.BatchV1().Jobs(h.ns).Update(h.ctx, obj, metav1.UpdateOptions{})
	ok(h.t, err)
	remove := h.removeFinalizerOnCleanup("job", a.job, jobPin)
	return func() {
		h.wait("controller initiated foreground native Job GC", func() bool {
			job, err := h.kube.BatchV1().Jobs(h.ns).Get(h.ctx, a.job, metav1.GetOptions{})
			ok(h.t, err)
			return job.UID == a.jobUID && job.DeletionTimestamp != nil && slices.Contains(job.Finalizers, jobPin)
		})
		remove()
	}
}

func (h *harness) removeFinalizerOnCleanup(kind, name, pin string) func() {
	h.t.Helper()
	remove := func() error {
		ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
		defer cancel()
		var obj client.Object = &corev1.ConfigMap{}
		if kind == "job" {
			obj = &batchv1.Job{}
		}
		c, err := client.New(h.cfg, client.Options{})
		if err != nil {
			return err
		}
		if err := c.Get(ctx, key(h.ns, name), obj); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !slices.Contains(obj.GetFinalizers(), pin) {
			return nil
		}
		before := obj.DeepCopyObject().(client.Object)
		obj.SetFinalizers(slices.DeleteFunc(obj.GetFinalizers(), func(f string) bool { return f == pin }))
		return client.IgnoreNotFound(c.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})))
	}
	h.t.Cleanup(func() {
		if err := remove(); err != nil {
			h.t.Errorf("remove test finalizer from %s/%s: %v", kind, name, err)
		}
	})
	return func() { h.t.Helper(); ok(h.t, remove()) }
}

func (h *harness) waitPodGone(a attempt) {
	h.t.Helper()
	h.wait("native Pod deletion "+a.pod, func() bool {
		_, err := h.kube.CoreV1().Pods(h.ns).Get(h.ctx, a.pod, metav1.GetOptions{})
		return gone(h.t, err)
	})
}

func (h *harness) retired(a attempt) {
	h.t.Helper()
	h.waitPodGone(a)
	h.wait("foreground native Job GC "+a.job, func() bool {
		_, err := h.kube.BatchV1().Jobs(h.ns).Get(h.ctx, a.job, metav1.GetOptions{})
		return gone(h.t, err)
	})
}

func (h *harness) leader() string {
	h.t.Helper()
	l, err := h.kube.CoordinationV1().Leases(h.ns).Get(h.ctx, "kubeml-controller", metav1.GetOptions{})
	ok(h.t, err)
	if l.Spec.HolderIdentity == nil {
		h.t.Fatal("leader lease has no holder")
	}
	pod, _, _ := strings.Cut(*l.Spec.HolderIdentity, "_")
	if !strings.HasPrefix(pod, "kubeml-controller-") {
		h.t.Fatalf("unexpected leader pod %q", pod)
	}
	return pod
}

func (h *harness) replaceLeader(old string, epoch int64) {
	h.t.Helper()
	p, err := h.kube.CoreV1().Pods(h.ns).Get(h.ctx, old, metav1.GetOptions{})
	ok(h.t, err)
	ok(h.t, h.kube.CoreV1().Pods(h.ns).Delete(h.ctx, old, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &p.UID}}))
	h.wait("new controller writer epoch", func() bool {
		s := h.state()
		return s.Epoch.Number > epoch && h.leader() != old && strings.HasPrefix(s.Epoch.Leader, h.leader()+"/")
	})
}

func (h *harness) exec(pod string, cmd ...string) string {
	h.t.Helper()
	return h.run(nil, "kubectl", h.kubectlArgs(append([]string{"exec", "pod/" + pod, "-c", "worker", "--"}, cmd...)...)...)
}

func (h *harness) release(a attempt, step int) {
	h.t.Helper()
	h.exec(a.pod, "touch", fmt.Sprintf("/tmp/release-%d", step))
}

func (h *harness) killTrainer(a attempt) {
	h.t.Helper()
	h.exec(a.pod, "python", "-c", `import os, signal; os.kill(int(open('/tmp/trainer.pid').read()), signal.SIGKILL)`)
}

func (h *harness) observe() {
	h.t.Helper()
	ctx, cancel := context.WithCancel(h.ctx)
	// A watch spans a case, independently of the short request timeout used
	// for ordinary reads. Failing closed on a broken watch avoids asserting
	// safety from an incomplete event history.
	cfg := rest.CopyConfig(h.cfg)
	cfg.Timeout = 0
	kube, err := kubernetes.NewForConfig(cfg)
	ok(h.t, err)
	pods := kube.CoreV1().Pods(h.ns)
	list, err := pods.List(h.ctx, metav1.ListOptions{LabelSelector: managedPods})
	ok(h.t, err)
	podWatch, err := pods.Watch(ctx, metav1.ListOptions{LabelSelector: managedPods, ResourceVersion: list.ResourceVersion})
	ok(h.t, err)
	maps := kube.CoreV1().ConfigMaps(h.ns)
	ledgerFilter := "metadata.name=kubeml-ledger"
	cms, err := maps.List(h.ctx, metav1.ListOptions{FieldSelector: ledgerFilter})
	ok(h.t, err)
	ledgerWatch, err := maps.Watch(ctx, metav1.ListOptions{FieldSelector: ledgerFilter, ResourceVersion: cms.ResourceVersion})
	ok(h.t, err)
	go h.obs.record(ctx, podWatch, ledgerWatch)
	h.t.Cleanup(func() {
		cancel()
		<-h.obs.done
		h.obs.verify(h.t, h.poolCPU)
	})
}

func (o *observation) record(ctx context.Context, pods, states watch.Interface) {
	defer close(o.done)
	defer pods.Stop()
	defer states.Stop()
	for {
		var err error
		select {
		case <-ctx.Done():
			return
		case e, open := <-pods.ResultChan():
			if p, ok := e.Object.(*corev1.Pod); open && ok {
				if item, found := nativePodEvent(e.Type, p); found {
					o.mu.Lock()
					o.pods = append(o.pods, item)
					o.mu.Unlock()
				}
			} else {
				err = fmt.Errorf("native Pod watch ended (%s)", e.Type)
			}
		case e, open := <-states.ResultChan():
			switch cm, ok := e.Object.(*corev1.ConfigMap); {
			case !open || !ok || (e.Type != watch.Added && e.Type != watch.Modified):
				err = fmt.Errorf("ledger watch ended or returned an invalid event (%s)", e.Type)
			case cm.ResourceVersion == "":
				err = fmt.Errorf("ledger watch returned an event without resourceVersion")
			default:
				var snapshot persisted
				snapshot, err = parseState(cm)
				if err == nil {
					o.mu.Lock()
					o.states = append(o.states, snapshot)
					o.mu.Unlock()
				}
			}
		}
		if err != nil {
			if ctx.Err() == nil {
				o.mu.Lock()
				o.err = err
				o.mu.Unlock()
			}
			return
		}
	}
}

func nativePodEvent(kind watch.EventType, p *corev1.Pod) (podEvent, bool) {
	owner := metav1.GetControllerOf(p)
	number, err := strconv.Atoi(p.Labels[execution.AttemptLabel])
	if owner == nil || owner.Kind != "Job" || err != nil {
		return podEvent{}, false
	}
	e := podEvent{kind: kind, name: p.Name, job: owner.Name, node: p.Spec.NodeName, uid: p.UID, jobUID: owner.UID,
		trainingUID: types.UID(p.Labels[execution.JobUIDLabel]), number: number, phase: p.Status.Phase}
	for _, c := range p.Status.Conditions {
		e.unschedulable = e.unschedulable || (c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == "Unschedulable")
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == "worker" {
			e.running = c.State.Running != nil
			if terminated := c.State.Terminated; terminated != nil {
				e.exit = &terminated.ExitCode
			}
		}
	}
	return e, true
}

func (o *observation) verify(t *testing.T, poolCPU int64) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		t.Error(o.err)
	}
	for _, s := range o.states {
		var cpu, memory, gpu int64
		seen := make(map[types.UID]bool, len(s.Holds))
		for _, h := range s.Holds {
			if seen[h.Key.JobUID] {
				t.Fatalf("duplicate job hold in observed ledger: %+v", s)
			}
			seen[h.Key.JobUID] = true
			cpu += h.Resources.CPUMilli
			memory += h.Resources.MemoryBytes
			gpu += h.Resources.GPUs
		}
		if cpu > poolCPU || cpu > o.queueCPU || memory > poolMemory || gpu != 0 {
			t.Fatalf("over-budget persisted hold(s): CPU=%dm memory=%d GPU=%d, queue CPU=%dm pool CPU=%dm", cpu, memory, gpu, o.queueCPU, poolCPU)
		}
	}
}

func (h *harness) waitPodEvent(pod, what string, test func(podEvent) bool) {
	h.t.Helper()
	h.wait(pod+": "+what, func() bool {
		found := false
		h.forPod(pod, func(e podEvent) { found = found || test(e) })
		return found
	})
}

func (h *harness) forPod(pod string, visit func(podEvent)) {
	h.t.Helper()
	h.obs.mu.Lock()
	defer h.obs.mu.Unlock()
	ok(h.t, h.obs.err)
	for _, e := range h.obs.pods {
		if e.name == pod {
			visit(e)
		}
	}
}

func (h *harness) exitCode(a attempt, want int32) {
	h.t.Helper()
	h.waitPodEvent(a.pod, fmt.Sprintf("worker exit %d", want), func(e podEvent) bool {
		if e.exit != nil && *e.exit != want {
			h.t.Fatalf("%s exited %d; want %d", a.pod, *e.exit, want)
		}
		return e.exit != nil
	})
}

func (h *harness) exitSummary(a attempt) string {
	h.t.Helper()
	out := "unobserved"
	h.forPod(a.pod, func(e podEvent) {
		if e.exit != nil {
			out = strconv.Itoa(int(*e.exit))
		}
	})
	return out
}

func (h *harness) observedAttempt(j *api.TrainingJob, number int) attempt {
	h.t.Helper()
	var a attempt
	h.wait(fmt.Sprintf("%s native attempt %d", j.Name, number), func() bool {
		h.obs.mu.Lock()
		defer h.obs.mu.Unlock()
		ok(h.t, h.obs.err)
		for _, e := range h.obs.pods {
			if e.trainingUID == j.UID && e.number == number {
				a = attempt{job: e.job, pod: e.name, jobUID: e.jobUID, podUID: e.uid, trainingUID: j.UID, number: e.number}
				return true
			}
		}
		return false
	})
	return a
}

func (h *harness) assertAttempts(name string, count int) {
	h.t.Helper()
	j := h.job(name)
	if j.Status.Attempt == nil || j.Status.Attempt.Number != int64(count) {
		h.t.Fatalf("expected %s to finish after %d attempts, got %+v", name, count, j.Status.Attempt)
	}
	h.obs.mu.Lock()
	defer h.obs.mu.Unlock()
	seen := map[int]types.UID{}
	for _, e := range h.obs.pods {
		if e.trainingUID == j.UID {
			if old, found := seen[e.number]; found && old != e.uid {
				h.t.Fatalf("native Job created duplicate Pods for %s attempt %d: %s and %s", name, e.number, old, e.uid)
			}
			seen[e.number] = e.uid
		}
	}
	for i := 1; i <= count; i++ {
		if seen[i] == "" {
			h.t.Fatalf("missing real Pod for %s attempt %d: %v", name, i, seen)
		}
	}
	if len(seen) != count {
		h.t.Fatalf("unexpected attempts for %s: %v", name, seen)
	}
}

func (h *harness) noOverlap(first attempt, nextName string, nextNumber int) {
	h.t.Helper()
	next := h.observedAttempt(h.job(nextName), nextNumber)
	h.waitPodEvent(next.pod, "successor entered execution", func(e podEvent) bool { return e.running || e.exit != nil })
	h.obs.mu.Lock()
	defer h.obs.mu.Unlock()
	retired := false
	for _, e := range h.obs.pods {
		if e.uid == first.podUID && e.kind == watch.Deleted {
			retired = true
		}
		if e.uid == next.podUID && (e.running || e.exit != nil) {
			if !retired {
				h.t.Fatalf("successor %s executed before victim Pod %s was deleted", next.pod, first.pod)
			}
			return
		}
	}
}

func (h *harness) trace(j *api.TrainingJob) string {
	h.t.Helper()
	claim := execution.CheckpointClaimName(j.UID)
	pod, err := h.kube.CoreV1().Pods(h.ns).Create(h.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "read-checkpoint-"}, Spec: corev1.PodSpec{
		AutomountServiceAccountToken: new(bool), RestartPolicy: corev1.RestartPolicyNever,
		Containers: []corev1.Container{{Name: "read", Image: "kubeml-pytorch:e2e", ImagePullPolicy: corev1.PullNever,
			Command: []string{"cat", "/checkpoints/trace"}, VolumeMounts: []corev1.VolumeMount{{Name: "checkpoints", MountPath: "/checkpoints", ReadOnly: true}}}},
		Volumes: []corev1.Volume{{Name: "checkpoints", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim, ReadOnly: true}}}},
	}}, metav1.CreateOptions{})
	ok(h.t, err)
	defer func() { _ = h.kube.CoreV1().Pods(h.ns).Delete(h.ctx, pod.Name, metav1.DeleteOptions{}) }()
	h.wait("uncredentialed PVC trace reader for "+j.Name, func() bool {
		p, err := h.kube.CoreV1().Pods(h.ns).Get(h.ctx, pod.Name, metav1.GetOptions{})
		ok(h.t, err)
		return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	})
	data, err := h.kube.CoreV1().Pods(h.ns).GetLogs(pod.Name, &corev1.PodLogOptions{Container: "read"}).DoRaw(h.ctx)
	ok(h.t, err)
	h.save(j.Name+"-training.log", data)
	return string(data)
}

func events(trace string, attempt int, kind string) []int {
	prefix := fmt.Sprintf("%d %s ", attempt, kind)
	var found []int
	for line := range strings.SplitSeq(trace, "\n") {
		if value, ok := strings.CutPrefix(line, prefix); ok {
			if step, err := strconv.Atoi(value); err == nil {
				found = append(found, step)
			}
		}
	}
	return found
}

func hasEvent(trace string, attempt int, kind string, step int) bool {
	return slices.Contains(events(trace, attempt, kind), step)
}

func (h *harness) exactRestore(trace string, attempt, step int) {
	h.t.Helper()
	if got := events(trace, attempt, "restore"); !slices.Equal(got, []int{step}) {
		h.t.Fatalf("attempt %d restored %v; expected exactly checkpoint step %d:\n%s", attempt, got, step, trace)
	}
}

func (h *harness) assertUpdates(trace string, attempt, first, last int) {
	h.t.Helper()
	got := events(trace, attempt, "update")
	if len(got) != last-first+1 {
		h.t.Fatalf("attempt %d executed optimizer updates %v; want exactly %d..%d", attempt, got, first, last)
	}
	for i, step := range got {
		if step != first+i {
			h.t.Fatalf("attempt %d executed out-of-order or duplicate optimizer updates: %v", attempt, got)
		}
	}
}

func (h *harness) save(name string, content []byte) {
	h.t.Helper()
	if err := os.WriteFile(filepath.Join(h.artifacts, name), content, 0600); err != nil {
		h.t.Errorf("write acceptance artifact %s: %v", name, err)
	}
}

func (h *harness) saveLogs(pod, file string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 4*time.Second)
	defer cancel()
	data, err := h.kube.CoreV1().Pods(h.ns).GetLogs(pod, &corev1.PodLogOptions{}).DoRaw(ctx)
	if err != nil {
		h.t.Logf("collect logs for %s: %v", pod, err)
		return
	}
	h.save(file, data)
}

func (h *harness) collect() {
	if h.t.Failed() {
		ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
		defer cancel()
		// Deliberately exclude Secrets, kubeconfigs, environment dumps and
		// raw kubelet logs. These are namespaced summaries of synthetic work.
		cmd := exec.CommandContext(ctx, "kubectl", h.kubectlArgs("get", "trainingjobs,trainingqueues,jobs,pods,pvc,events", "-o", "wide")...)
		out, _ := cmd.CombinedOutput()
		h.save("status.txt", out)
		pods, err := h.kube.CoreV1().Pods(h.ns).List(ctx, metav1.ListOptions{})
		if err == nil {
			for _, pod := range pods.Items {
				for _, c := range append(pod.Spec.InitContainers, pod.Spec.Containers...) {
					data, err := h.kube.CoreV1().Pods(h.ns).GetLogs(pod.Name, &corev1.PodLogOptions{Container: c.Name}).DoRaw(ctx)
					if err == nil {
						h.save(pod.Name+"-"+c.Name+".log", data)
					}
				}
			}
		}
	}
	h.obs.mu.Lock()
	defer h.obs.mu.Unlock()
	var activity strings.Builder
	for _, p := range h.obs.pods {
		exit := "-"
		if p.exit != nil {
			exit = strconv.Itoa(int(*p.exit))
		}
		fmt.Fprintf(&activity, "%s pod=%s job=%s attempt=%d node=%s phase=%s running=%t exit=%s unschedulable=%t\n", p.kind, p.name, p.job, p.number, p.node, p.phase, p.running, exit, p.unschedulable)
	}
	h.save("native-pods.log", []byte(activity.String()))
	data, err := json.MarshalIndent(h.obs.states, "", "  ")
	if err == nil {
		h.save("ledger-history.json", data)
	}
}

// Start the unchanged example in a child so a probe or kubelet can force a
// real trainer exit, even though the container's PID 1 cannot be SIGKILLed
// by another process in its own PID namespace.
const supervisor = `import pathlib, signal, subprocess, sys
kill_on_term, code, *args = sys.argv[1:]
child = subprocess.Popen([sys.executable, '-u', '-c', code, *args])
signal.signal(signal.SIGTERM, lambda *_: child.send_signal(signal.SIGKILL if kill_on_term == 'true' else signal.SIGTERM))
pathlib.Path('/tmp/trainer.pid').write_text(str(child.pid))
rc = child.wait()
sys.exit(128 - rc if rc < 0 else rc)
`

// Only add observation and a deterministic pause after a real commit. Do not
// substitute the SDK, API transport, optimizer, data, or checkpoint contents.
const torchProbe = `import hashlib, json, os, runpy, sys, tempfile, time
from pathlib import Path
import numpy as np
import torch
from kubeml import torch_trainer as impl

pauses = set(sys.argv.pop(1).split(','))
attempt = os.environ['KUBEML_ATTEMPT_ID'].split('/')[1]

def emit(kind, step, extra=''):
    line = f'{attempt} {kind} {step}{extra}'
    print(line, flush=True)
    with open('/checkpoints/trace', 'a') as stream:
        print(line, file=stream, flush=True)
        os.fsync(stream.fileno())

def normalize(value):
    if isinstance(value, torch.Tensor):
        value = value.detach().cpu().numpy()
    if isinstance(value, np.ndarray):
        return ['array', str(value.dtype), list(value.shape), value.tobytes().hex()]
    if isinstance(value, dict):
        return {str(key): normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    return value

save = impl._Attempt.save

def observe_save(self, step, write_payload):
    save(self, step, write_payload)
    emit('commit', step)
    if f'{attempt}:{step}' in pauses:
        release = Path(f'/tmp/release-{step}')
        while not release.exists() and not self.worker.termination_requested:
            time.sleep(0.025)
        if release.exists():
            self.check_control(refresh=True)

impl._Attempt.save = observe_save

class ObservedAdapter(impl.TorchCheckpointAdapter):
    def restore(self, path):
        step = super().restore(path)
        emit('restore', step)
        return step

    def _step(self, *args, **kwargs):
        super()._step(*args, **kwargs)
        emit('update', self.global_step)

    def train(self, *args, **kwargs):
        step = super().train(*args, **kwargs)
        with tempfile.TemporaryDirectory() as tmp:
            self.save(Path(tmp))
            state = torch.load(Path(tmp) / 'training.pt', map_location='cpu', weights_only=False)
        digest = hashlib.sha256(json.dumps(normalize(state), sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        emit('final', step, f' {digest}')
        return step

impl.TorchCheckpointAdapter = ObservedAdapter
runpy.run_path('/app/train.py', run_name='__main__')
`
