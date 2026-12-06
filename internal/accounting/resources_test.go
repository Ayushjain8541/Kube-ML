package accounting_test

import (
	"math"
	"testing"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/accounting"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestOccupiedExcludesUnboundAndTerminal(t *testing.T) {
	got, err := accounting.Occupied([]corev1.Pod{
		pod("node", corev1.PodRunning, "1"),
		pod("", corev1.PodPending, "2"),
		pod("node", corev1.PodSucceeded, "4"),
		pod("node", corev1.PodFailed, "8"),
	})
	if want := (api.Resources{CPUMilli: 1000}); err != nil || got != want {
		t.Fatalf("Occupied = %+v, %v; want %+v", got, err, want)
	}
}

func TestOccupiedIncludesRestartableInitAndOverhead(t *testing.T) {
	p := pod("node", corev1.PodPending, "1")
	always := corev1.ContainerRestartPolicyAlways
	p.Spec.InitContainers = []corev1.Container{
		{RestartPolicy: &always, Resources: requests("500m", "8Mi", "1")},
		{Resources: requests("2", "16Mi", "0")},
	}
	p.Spec.Containers[0].Resources = requests("1", "1Mi", "2")
	p.Spec.Overhead = requests("100m", "1Mi", "0").Requests
	got, err := accounting.Occupied([]corev1.Pod{p})
	if want := (api.Resources{CPUMilli: 2600, MemoryBytes: 25 << 20, GPUs: 3}); err != nil || got != want {
		t.Fatalf("Occupied = %+v, %v; want %+v", got, err, want)
	}
}

func TestOccupiedCountsInPlaceResize(t *testing.T) {
	for _, tt := range []struct {
		name              string
		allocated, actual string
		want              int64
	}{
		{"pending downsize", "2", "2", 2000},
		{"in-progress downsize", "1", "2", 2000},
		{"completed downsize", "1", "1", 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := pod("node", corev1.PodRunning, "1")
			p.Spec.Containers[0].Name = "trainer"
			actual := requests(tt.actual, "0", "0")
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: "trainer", Resources: &actual, AllocatedResources: requests(tt.allocated, "0", "0").Requests,
			}}
			got, err := accounting.Occupied([]corev1.Pod{p})
			if want := (api.Resources{CPUMilli: tt.want}); err != nil || got != want {
				t.Fatalf("Occupied = %+v, %v; want %+v", got, err, want)
			}
		})
	}
}

func TestResourceOverflow(t *testing.T) {
	if _, err := accounting.Reserved([]accounting.Reservation{
		{Resources: api.Resources{MemoryBytes: math.MaxInt64}}, {Resources: api.Resources{MemoryBytes: 1}},
	}); err == nil {
		t.Fatal("Reserved accepted a memory sum above int64")
	}
	for _, pods := range [][]corev1.Pod{
		{pod("node", corev1.PodRunning, "9223372036854776")},
		{pod("node", corev1.PodRunning, "9223372036854775807m"), pod("node", corev1.PodRunning, "1m")},
	} {
		if _, err := accounting.Occupied(pods); err == nil {
			t.Fatal("Occupied accepted a CPU request above int64 millicores")
		}
	}
}

func TestDeficitUsesBothBudgets(t *testing.T) {
	need := api.Resources{CPUMilli: 1500, MemoryBytes: 12, GPUs: 2}
	queueFree := api.Resources{CPUMilli: 1000, MemoryBytes: 15, GPUs: 2}
	poolFree := api.Resources{CPUMilli: 2000, MemoryBytes: 8, GPUs: 3}
	if got, want := accounting.Deficit(need, queueFree, poolFree), (api.Resources{CPUMilli: 500, MemoryBytes: 4}); got != want {
		t.Errorf("Deficit = %+v; want %+v", got, want)
	}
	if accounting.Fits(need, queueFree) || accounting.Fits(need, poolFree) || !accounting.Fits(need, need) {
		t.Fatal("Fits did not enforce component-wise limits")
	}
	if got := accounting.Deficit(api.Resources{CPUMilli: math.MaxInt64}, api.Resources{CPUMilli: -1}, api.Resources{CPUMilli: math.MaxInt64}); got.CPUMilli != math.MaxInt64 {
		t.Errorf("Deficit with a negative free CPU budget = %+v; want saturated CPU deficit", got)
	}
}

func pod(node string, phase corev1.PodPhase, cpu string) corev1.Pod {
	return corev1.Pod{
		Spec:   corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Resources: requests(cpu, "0", "0")}}},
		Status: corev1.PodStatus{Phase: phase},
	}
}

func requests(cpu, memory, gpu string) corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory),
		"nvidia.com/gpu": resource.MustParse(gpu),
	}}
}
