//go:build e2e

package e2e

import (
	"testing"

	api "kubeml.dev/scheduler/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKindUnschedulable(t *testing.T) {
	h := install(t, 0, 1)
	nodes, err := h.kube.CoreV1().Nodes().List(h.ctx, metav1.ListOptions{LabelSelector: poolSelector})
	ok(t, err)
	if len(nodes.Items) != 2 {
		t.Fatalf("expected exactly two labeled pool nodes; found %d", len(nodes.Items))
	}
	var largest, total int64
	for _, node := range nodes.Items {
		milli := node.Status.Allocatable.Cpu().MilliValue()
		largest = max(largest, milli)
		total += milli
	}
	if largest+1 > total {
		t.Fatalf("pool nodes must together offer more than the largest single node (%dm)", largest)
	}
	h.queue(largest+1, api.PolicyFIFO, 0, 5)
	blocked := h.torch("too-large-for-a-node", 0, largest+1, 2, "", false)
	blocked.Spec.MaxPlacementRetries = 1
	h.submit(blocked)
	failed := h.phase(blocked.Name, api.PhaseFailed)
	if failed.Status.Retry == nil || failed.Status.Retry.PlacementRetries != 1 || failed.Status.Retry.CrashRetries != 0 || failed.Status.Attempt.OutcomeReason != "PlacementTimeout" {
		t.Fatalf("expected one bounded placement retry and terminal PlacementTimeout: %+v", failed.Status)
	}
	for _, n := range []int{1, 2} {
		a := h.observedAttempt(failed, n)
		h.waitPodEvent(a.pod, "native scheduler marked placement unschedulable", func(e podEvent) bool {
			return e.unschedulable && e.node == ""
		})
		h.forPod(a.pod, func(e podEvent) {
			if e.node != "" || e.running || e.exit != nil {
				t.Fatalf("unplaceable attempt was bound or ran: %+v", e)
			}
		})
		h.retired(a)
	}
	h.assertAttempts(failed.Name, 2)
	h.emptyLedger()
	good := h.torch("fits", 0, 500, 2, "", false)
	h.submit(good)
	success := h.phase(good.Name, api.PhaseSucceeded)
	h.assertAttempts(good.Name, 1)
	a := h.observedAttempt(success, 1)
	h.waitPodEvent(a.pod, "replacement admission ran on a labeled node", func(e podEvent) bool {
		for _, node := range nodes.Items {
			if e.node == node.Name && (e.running || e.phase == corev1.PodSucceeded) {
				return true
			}
		}
		return false
	})
	h.emptyLedger()
}
