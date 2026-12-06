// Package accounting works in millicores, bytes, and whole GPUs.
package accounting

import (
	"errors"
	"fmt"
	"math"

	api "kubeml.dev/scheduler/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	for i := range pods {
		p := &pods[i]
		if p.Spec.NodeName == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		r, err := podRequests(&p.Spec)
		if err == nil {
			sum, err = Add(sum, r)
		}
		if err != nil {
			return Resources{}, fmt.Errorf("pod %s/%s: %w", p.Namespace, p.Name, err)
		}
	}
	return sum, nil
}

func podRequests(p *corev1.PodSpec) (Resources, error) {
	var running, initPeak, sidecars Resources
	for i := range p.InitContainers {
		c := &p.InitContainers[i]
		r, err := requests(c.Resources.Requests)
		if err != nil {
			return Resources{}, err
		}
		withSidecars, err := Add(sidecars, r)
		if err != nil {
			return Resources{}, err
		}
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars = withSidecars
		}
		initPeak = maxResources(initPeak, withSidecars)
	}
	running = sidecars
	for i := range p.Containers {
		r, err := requests(p.Containers[i].Resources.Requests)
		if err != nil {
			return Resources{}, err
		}
		running, err = Add(running, r)
		if err != nil {
			return Resources{}, err
		}
	}
	r := maxResources(running, initPeak)
	if p.Resources != nil {
		var err error
		if cpu, found := p.Resources.Requests[corev1.ResourceCPU]; found {
			r.CPUMilli, err = inUnits(cpu, resource.Milli)
			if err != nil {
				return Resources{}, err
			}
		}
		if memory, found := p.Resources.Requests[corev1.ResourceMemory]; found {
			r.MemoryBytes, err = inUnits(memory, 0)
			if err != nil {
				return Resources{}, err
			}
		}
	}
	overhead, err := requests(p.Overhead)
	if err != nil {
		return Resources{}, err
	}
	return Add(r, overhead)
}

func maxResources(a, b Resources) Resources {
	return Resources{CPUMilli: max(a.CPUMilli, b.CPUMilli), MemoryBytes: max(a.MemoryBytes, b.MemoryBytes), GPUs: max(a.GPUs, b.GPUs)}
}

func requests(list corev1.ResourceList) (Resources, error) {
	cpu, err := inUnits(list[corev1.ResourceCPU], resource.Milli)
	if err != nil {
		return Resources{}, fmt.Errorf("CPU request: %w", err)
	}
	memory, err := inUnits(list[corev1.ResourceMemory], 0)
	if err != nil {
		return Resources{}, fmt.Errorf("memory request: %w", err)
	}
	gpu := list["nvidia.com/gpu"]
	gpus, err := inUnits(gpu, 0)
	if err != nil {
		return Resources{}, fmt.Errorf("GPU request: %w", err)
	}
	if gpu.CmpInt64(gpus) != 0 {
		return Resources{}, errors.New("fractional GPU request")
	}
	return Resources{CPUMilli: cpu, MemoryBytes: memory, GPUs: gpus}, nil
}

func inUnits(q resource.Quantity, scale resource.Scale) (int64, error) {
	if q.IsZero() {
		return 0, nil
	}
	if q.Sign() < 0 || q.Cmp(*resource.NewScaledQuantity(math.MaxInt64, scale)) > 0 {
		return 0, errors.New("quantity is negative or exceeds int64 in accounting units")
	}
	return q.ScaledValue(scale), nil
}
