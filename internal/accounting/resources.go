// Package accounting works in millicores, bytes, and whole GPUs.
package accounting

import (
	"errors"
	"fmt"
	"math"

	api "kubeml.dev/scheduler/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	podresource "k8s.io/component-helpers/resource"
)

type Resources = api.Resources

type Reservation struct {
	Resources Resources
}

var errInvalidSum = errors.New("negative resources or resource sum exceeds int64")

// Fits checks all dimensions, including those with no requested units.
func Fits(need, free Resources) bool {
	return nonnegative(need) && need.CPUMilli <= free.CPUMilli && need.MemoryBytes <= free.MemoryBytes && need.GPUs <= free.GPUs
}

// Deficit is the amount needed in each dimension to satisfy both budgets. It
// saturates at MaxInt64 when a negative free balance makes the gap larger.
func Deficit(need, queueFree, poolFree Resources) Resources {
	return Resources{
		CPUMilli:    gap(need.CPUMilli, min(queueFree.CPUMilli, poolFree.CPUMilli)),
		MemoryBytes: gap(need.MemoryBytes, min(queueFree.MemoryBytes, poolFree.MemoryBytes)),
		GPUs:        gap(need.GPUs, min(queueFree.GPUs, poolFree.GPUs)),
	}
}

func gap(need, free int64) int64 {
	if need <= free {
		return 0
	}
	if free < 0 && need > math.MaxInt64+free {
		return math.MaxInt64
	}
	return need - free
}

func nonnegative(r Resources) bool { return r.CPUMilli >= 0 && r.MemoryBytes >= 0 && r.GPUs >= 0 }

// Add returns the checked sum of two nonnegative resource vectors.
func Add(a, b Resources) (Resources, error) {
	if !nonnegative(a) || !nonnegative(b) || b.CPUMilli > math.MaxInt64-a.CPUMilli ||
		b.MemoryBytes > math.MaxInt64-a.MemoryBytes || b.GPUs > math.MaxInt64-a.GPUs {
		return Resources{}, errInvalidSum
	}
	return Resources{CPUMilli: a.CPUMilli + b.CPUMilli, MemoryBytes: a.MemoryBytes + b.MemoryBytes, GPUs: a.GPUs + b.GPUs}, nil
}

// Reserved sums outstanding holds independently of whether their pods exist.
func Reserved(holds []Reservation) (Resources, error) {
	var sum Resources
	for _, h := range holds {
		var err error
		sum, err = Add(sum, h.Resources)
		if err != nil {
			return Resources{}, err
		}
	}
	return sum, nil
}

// Occupied reports requests of bound, nonterminal pods, including those that
// are pending or draining. This is an observation, not another admission charge.
func Occupied(pods []corev1.Pod) (Resources, error) {
	var sum Resources
	// Use the scheduler's 1.34 request math, including allocated and applied
	// resources during an in-place resize. Add overhead below without
	// mutating any pod-level quantities aliased by the returned map.
	opts := podresource.PodResourcesOptions{UseStatusResources: true, ExcludeOverhead: true}
	for i := range pods {
		p := &pods[i]
		if p.Spec.NodeName == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		opts.Reuse = podresource.PodRequests(p, opts)
		r, err := requests(opts.Reuse, p.Spec.Overhead)
		if err == nil {
			sum, err = Add(sum, r)
		}
		if err != nil {
			return Resources{}, fmt.Errorf("pod %s/%s: %w", p.Namespace, p.Name, err)
		}
	}
	return sum, nil
}

func requests(list, overhead corev1.ResourceList) (Resources, error) {
	cpu, err := inUnits(withOverhead(list[corev1.ResourceCPU], overhead[corev1.ResourceCPU]), resource.Milli)
	if err != nil {
		return Resources{}, fmt.Errorf("CPU request: %w", err)
	}
	memory, err := inUnits(withOverhead(list[corev1.ResourceMemory], overhead[corev1.ResourceMemory]), 0)
	if err != nil {
		return Resources{}, fmt.Errorf("memory request: %w", err)
	}
	gpu := withOverhead(list["nvidia.com/gpu"], overhead["nvidia.com/gpu"])
	gpus, err := inUnits(gpu, 0)
	if err != nil {
		return Resources{}, fmt.Errorf("GPU request: %w", err)
	}
	if gpu.CmpInt64(gpus) != 0 {
		return Resources{}, errors.New("fractional GPU request")
	}
	return Resources{CPUMilli: cpu, MemoryBytes: memory, GPUs: gpus}, nil
}

func withOverhead(q, overhead resource.Quantity) resource.Quantity {
	if !overhead.IsZero() {
		q = q.DeepCopy()
		q.Add(overhead)
	}
	return q
}

// Check the aggregate Quantity before rounding into int64; Kubernetes
// Quantity aggregation uses exact decimal arithmetic for large sums.
func inUnits(q resource.Quantity, scale resource.Scale) (int64, error) {
	if q.IsZero() {
		return 0, nil
	}
	if q.Sign() < 0 || q.Cmp(*resource.NewScaledQuantity(math.MaxInt64, scale)) > 0 {
		return 0, errors.New("quantity is negative or exceeds int64 in accounting units")
	}
	return q.ScaledValue(scale), nil
}
