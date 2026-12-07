//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	api "kubeml.dev/scheduler/api/v1alpha1"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const reportFinalizer = "acceptance.kubeml.io/pin-report"

func TestKindWorkerAccess(t *testing.T) {
	h := install(t, 1000, 1)
	h.queue(1000, api.PolicyFIFO, 0, 8)
	h.verifyAdmissionStartup()
	for _, name := range []string{"worker", "peer"} {
		h.submit(h.torch(name, 0, 500, 25, "1:5", false))
	}
	own := h.atCheckpoint("worker", 1, 5)
	peer := h.atCheckpoint("peer", 1, 5)
	namespace := h.ns + "-outside"
	_, err := h.kube.CoreV1().Namespaces().Create(h.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{})
	ok(t, err)
	foreign := h.torch("outside-release-scope", 0, 500, 2, "", false)
	foreign.Namespace = namespace
	foreignQueue := h.queueSpec(500, api.PolicyFIFO, 0, 8)
	foreignQueue.Namespace = namespace
	ok(t, h.api.Create(h.ctx, foreignQueue))
	ok(t, h.api.Create(h.ctx, foreign))

	worker := h.podCredential(own.job, own.pod, own.podUID)
	identity, err := worker.AuthenticationV1().SelfSubjectReviews().Create(h.ctx, &authv1.SelfSubjectReview{}, metav1.CreateOptions{})
	ok(t, err)
	user := identity.Status.UserInfo
	if user.Username != "system:serviceaccount:"+h.ns+":"+own.job ||
		!slices.Contains(user.Extra["authentication.kubernetes.io/pod-uid"], string(own.podUID)) {
		t.Fatalf("API did not authenticate the selected attempt ServiceAccount and Pod: %s", user.Username)
	}
	maps := worker.CoreV1().ConfigMaps(h.ns)
	_, err = maps.Get(h.ctx, own.job+"-ctl", metav1.GetOptions{})
	ok(t, err)
	// A dry-run detects admission-cache propagation without mutating the
	// report when the new policy/binding has not become active yet.
	metadataProbe := []byte(`{"metadata":{"annotations":{"acceptance.kubeml.io/probe":"denied"}}}`)
	h.wait("worker report admission policy enforcing metadata protection", func() bool {
		_, err := maps.Patch(h.ctx, own.job+"-report", types.MergePatchType, metadataProbe, metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		if err == nil {
			return false
		}
		forbidden(t, "dry-run annotation mutation", err)
		if !strings.Contains(err.Error(), "KubeML attempt workers may change only report data") {
			t.Fatalf("report policy did not deliberately deny the dry-run: %v", err)
		}
		return true
	})
	report, err := maps.Get(h.ctx, own.job+"-report", metav1.GetOptions{})
	ok(t, err)
	owner := metav1.GetControllerOf(report)
	if owner == nil || owner.Kind != "Job" || owner.UID != own.jobUID || (owner.BlockOwnerDeletion != nil && *owner.BlockOwnerDeletion) {
		t.Fatalf("report must keep its nonblocking native Job controller owner: %+v", owner)
	}
	// Advance actual report data without changing the paused worker's
	// previously published checkpoint.
	var payload map[string]json.RawMessage
	ok(t, json.Unmarshal([]byte(report.Data["report.json"]), &payload))
	var sequence int64
	ok(t, json.Unmarshal(payload["seq"], &sequence))
	nextReport := func(seq int64) string {
		payload["seq"] = json.RawMessage(strconv.FormatInt(seq, 10))
		data, err := json.Marshal(payload)
		ok(t, err)
		return string(data)
	}
	report.Data["report.json"] = nextReport(sequence + 1)
	report, err = maps.Update(h.ctx, report, metav1.UpdateOptions{})
	ok(t, err)
	newData := nextReport(sequence + 2)
	dataPatch, err := json.Marshal(map[string]map[string]string{"data": {"report.json": newData}})
	ok(t, err)
	patched, err := maps.Patch(h.ctx, report.Name, types.MergePatchType, dataPatch, metav1.PatchOptions{})
	ok(t, err)
	if patched.Data["report.json"] != newData {
		t.Fatal("authorized report data patch did not persist")
	}

	for _, probe := range []struct{ action, patch string }{
		{"block owner deletion", `[{"op":"add","path":"/metadata/ownerReferences/0/blockOwnerDeletion","value":true}]`},
		{"remove owner", `[{"op":"remove","path":"/metadata/ownerReferences"}]`},
		{"add finalizer", `[{"op":"add","path":"/metadata/finalizers","value":["acceptance.kubeml.io/pin-report"]}]`},
		{"remove identifying labels", `[{"op":"remove","path":"/metadata/labels"}]`},
		{"freeze report", `[{"op":"add","path":"/immutable","value":true}]`},
	} {
		_, err := maps.Patch(h.ctx, report.Name, types.JSONPatchType, []byte(probe.patch), metav1.PatchOptions{})
		forbidden(t, probe.action, err)
	}
	patched.Annotations = map[string]string{"acceptance.kubeml.io/probe": "denied"}
	_, err = maps.Update(h.ctx, patched, metav1.UpdateOptions{})
	forbidden(t, "update own report annotations", err)
	forbidden(t, "delete own report", maps.Delete(h.ctx, report.Name, metav1.DeleteOptions{}))

	// Inject the finalizer as the trusted operator. Even if a report is
	// pinned by an operator or older release, it must not block foreground GC.
	admin := h.kube.CoreV1().ConfigMaps(h.ns)
	report, err = admin.Get(h.ctx, report.Name, metav1.GetOptions{})
	ok(t, err)
	report.Finalizers = append(report.Finalizers, reportFinalizer)
	_, err = admin.Update(h.ctx, report, metav1.UpdateOptions{})
	ok(t, err)
	unpin := h.removeFinalizerOnCleanup("configmap", report.Name, reportFinalizer)

	for _, name := range []string{peer.job + "-ctl", peer.job + "-report", "kubeml-ledger", "kubeml-ledger-identity", "kubeml-fences"} {
		_, err = maps.Get(h.ctx, name, metav1.GetOptions{})
		forbidden(t, "read "+name, err)
	}
	for _, name := range []string{own.job + "-ctl", peer.job + "-ctl", peer.job + "-report", "kubeml-ledger", "kubeml-ledger-identity", "kubeml-fences"} {
		_, err = maps.Patch(h.ctx, name, types.MergePatchType, metadataProbe, metav1.PatchOptions{})
		forbidden(t, "patch "+name, err)
		_, err = maps.Update(h.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: h.ns}}, metav1.UpdateOptions{})
		forbidden(t, "update "+name, err)
	}
	_, err = maps.List(h.ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + report.Name})
	forbidden(t, "list own report even by name", err)
	_, err = maps.Create(h.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "unapproved-report", Namespace: h.ns}}, metav1.CreateOptions{})
	forbidden(t, "create report", err)
	_, err = worker.CoreV1().ConfigMaps(namespace).Get(h.ctx, "kube-root-ca.crt", metav1.GetOptions{})
	forbidden(t, "read ConfigMap outside release namespace", err)

	h.cli("cancel", "worker")
	finished := h.phase("worker", api.PhaseCancelled)
	h.retired(own)
	h.noHold(own.trainingUID)
	if finished.Status.Attempt == nil || finished.Status.Attempt.DrainedAt == nil {
		t.Fatal("Cancelled did not attest native retirement")
	}
	h.wait("foreground GC marked the nonblocking report for deletion", func() bool {
		pinned, err := h.kube.CoreV1().ConfigMaps(h.ns).Get(h.ctx, report.Name, metav1.GetOptions{})
		ok(t, err)
		if !slices.Contains(pinned.Finalizers, reportFinalizer) {
			t.Fatalf("foreground GC did not preserve the worker's report finalizer: %s", pinned.Name)
		}
		return pinned.DeletionTimestamp != nil
	})
	unpin()
	h.wait("pinned report deleted after operator cleanup", func() bool {
		_, err := h.kube.CoreV1().ConfigMaps(h.ns).Get(h.ctx, report.Name, metav1.GetOptions{})
		return gone(t, err)
	})

	ok(t, h.api.Get(h.ctx, key(foreign.Namespace, foreign.Name), foreign))
	ok(t, h.api.Get(h.ctx, key(foreignQueue.Namespace, foreignQueue.Name), foreignQueue))
	queueStatus := foreignQueue.Status
	if queueStatus.ObservedGeneration != 0 || len(queueStatus.Conditions) != 0 ||
		queueStatus.Reserved != (api.Resources{}) || queueStatus.Occupied != (api.Resources{}) {
		t.Fatalf("namespaced release published managed status on outside TrainingQueue: %+v", queueStatus)
	}
	jobs, err := h.kube.BatchV1().Jobs(namespace).List(h.ctx, metav1.ListOptions{})
	ok(t, err)
	claims, err := h.kube.CoreV1().PersistentVolumeClaims(namespace).List(h.ctx, metav1.ListOptions{})
	ok(t, err)
	if foreign.Status.ObservedGeneration != 0 || foreign.Status.Attempt != nil || len(jobs.Items) != 0 || len(claims.Items) != 0 {
		t.Fatalf("namespaced release acted on outside TrainingJob: %+v, jobs=%d claims=%d", foreign.Status, len(jobs.Items), len(claims.Items))
	}
	h.cli("cancel", "peer")
	h.phase("peer", api.PhaseCancelled)
	h.retired(peer)
	h.emptyLedger()
}

func (h *harness) podCredential(account, pod string, uid types.UID) *kubernetes.Clientset {
	h.t.Helper()
	seconds := int64(600)
	// The issued identity is the actual Pod-bound account. The client keeps
	// only the cluster CA and endpoint, not the harness's admin credentials.
	token, err := h.kube.CoreV1().ServiceAccounts(h.ns).CreateToken(h.ctx, account, &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{ExpirationSeconds: &seconds, BoundObjectRef: &authv1.BoundObjectReference{
			APIVersion: "v1", Kind: "Pod", Name: pod, UID: uid,
		}},
	}, metav1.CreateOptions{})
	ok(h.t, err)
	cfg := rest.AnonymousClientConfig(h.cfg)
	cfg.BearerToken = token.Status.Token
	if cfg.BearerToken == "" {
		h.t.Fatal("bound TokenRequest returned an empty credential")
	}
	c, err := kubernetes.NewForConfig(cfg)
	ok(h.t, err)
	return c
}

func (h *harness) verifyAdmissionStartup() {
	t := h.t
	t.Helper()
	digest := sha256.Sum256([]byte(h.ns))
	bindingName := fmt.Sprintf("kubeml-worker-report-%x", digest[:16])
	bindings := h.kube.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings()
	binding, err := bindings.Get(h.ctx, bindingName, metav1.GetOptions{})
	ok(t, err)
	ok(t, bindings.Delete(h.ctx, bindingName, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &binding.UID}}))

	// No attempt accounts exist while the admission guard is disarmed.
	old := h.leader()
	pod, err := h.kube.CoreV1().Pods(h.ns).Get(h.ctx, old, metav1.GetOptions{})
	ok(t, err)
	controller := h.podCredential(pod.Spec.ServiceAccountName, old, pod.UID)
	h.wait("serving API no longer applies the removed binding", func() bool {
		_, err := controller.CoreV1().ConfigMaps(h.ns).Patch(h.ctx, "kubeml-ledger", types.MergePatchType,
			[]byte(`{"metadata":{"annotations":{"scheduling.kubeml.io/admission-probe":"true"}}}`),
			metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		if apierrors.IsForbidden(err) && strings.Contains(err.Error(), "kubeml-worker-report-readiness-v1") {
			return false
		}
		ok(t, err)
		return true
	})
	oldEpoch := h.state().Epoch
	ok(t, h.kube.CoreV1().Pods(h.ns).Delete(h.ctx, old, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}}))
	h.wait("previous controller fully terminated before submitting new work", func() bool {
		_, err := h.kube.CoreV1().Pods(h.ns).Get(h.ctx, old, metav1.GetOptions{})
		return gone(t, err)
	})
	job := h.torch("startup-guard", 0, 500, 2, "", false)
	h.submit(job)
	var leader string
	h.wait("replacement refusing authorization without active chart admission", func() bool {
		if epoch := h.state().Epoch; epoch != oldEpoch {
			t.Fatalf("controller opened writer epoch %+v while worker report admission binding was absent (previous %+v)", epoch, oldEpoch)
		}
		h.noAdmission(job.Name)
		leader = h.leader()
		if leader == old {
			return false
		}
		data, err := h.kube.CoreV1().Pods(h.ns).GetLogs(leader, &corev1.PodLogOptions{}).DoRaw(h.ctx)
		if err == nil && strings.Contains(string(data), "worker report admission policy not active") {
			h.save("unarmed-leader.log", data)
			return true
		}
		return false
	})

	binding.ObjectMeta = metav1.ObjectMeta{Name: bindingName, Annotations: binding.Annotations, Labels: binding.Labels}
	_, err = bindings.Create(h.ctx, binding, metav1.CreateOptions{})
	ok(t, err)
	h.phase(job.Name, api.PhaseSucceeded)
	if epoch := h.state().Epoch; epoch.Number <= oldEpoch.Number || !strings.HasPrefix(epoch.Leader, leader+"/") {
		t.Fatalf("restored policy did not allow the live replacement to open an epoch: %+v", epoch)
	}
	cm, err := h.kube.CoreV1().ConfigMaps(h.ns).Get(h.ctx, "kubeml-ledger", metav1.GetOptions{})
	ok(t, err)
	if _, exists := cm.Annotations["scheduling.kubeml.io/admission-probe"]; exists {
		t.Fatal("controller readiness probe persisted an annotation on the ledger")
	}
	h.emptyLedger()
}

func forbidden(t *testing.T, action string, err error) {
	t.Helper()
	if !apierrors.IsForbidden(err) {
		t.Fatalf("attempt credential should be Forbidden to %s; got %v", action, err)
	}
}
