package observability

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"

	api "kubeml.dev/scheduler/api/v1alpha1"
)

// QueueKey scopes samples to the current API object, but only Name is a label.
type QueueKey struct {
	Name string
	UID  types.UID
}

// QueueSample is the controller's last successful accounting observation.
// Wait is the maximum accumulated eligible wait among pending jobs; checkpoint
// age is the oldest latest accepted checkpoint among nonterminal jobs with one.
// A queue with no pending jobs has zero wait. Unknown checkpoint age is absent.
type QueueSample struct {
	Reserved, Occupied  api.Resources
	Wait, CheckpointAge time.Duration
	HasCheckpoint       bool
}

type Metrics struct {
	mu                            sync.RWMutex
	tracked                       map[QueueKey]struct{}
	queues                        map[QueueKey]QueueSample
	wait, age, reserved, occupied *prometheus.Desc
	grace, checkpoint, recovery   *prometheus.HistogramVec
	decisions, fallback           *prometheus.CounterVec
	budget                        *prometheus.CounterVec
}

func Register(reg prometheus.Registerer) (*Metrics, error) {
	const prefix = "kubeml_"
	seconds := []float64{0.001, 0.01, 0.1, 1, 5, 15, 30, 60, 120, 300, 900, 3600, 86400}
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: prefix + name + "_seconds", Help: help, Buckets: seconds}, labels)
	}
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + name + "_total", Help: help}, labels)
	}
	gauge := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prefix+name, help, labels, nil)
	}
	m := &Metrics{
		wait:       gauge("queue_seconds", "Oldest accumulated eligible wait among pending jobs in the queue, in seconds.", "queue"),
		age:        gauge("checkpoint_age_seconds", "Oldest latest accepted checkpoint observation among nonterminal jobs with a checkpoint, in seconds.", "queue"),
		reserved:   gauge("resources_reserved", "Ledger reservations including draining and unconfirmed holds, in millicores, bytes or GPUs.", "queue", "resource"),
		occupied:   gauge("resources_occupied", "Requests of nonterminal bound Pods owned by held native Jobs, in millicores, bytes or GPUs.", "queue", "resource"),
		grace:      histogram("preemption_grace", "Time from persisted preemption proposal to STOP authorization or abort, excluding native drain, in seconds.", "queue", "policy", "reason"),
		checkpoint: histogram("checkpoint_duration", "Program-reported checkpoint write time for newly accepted checkpoint versions, in seconds.", "queue"),
		recovery:   histogram("recovery_duration", "Program-reported successful restore time on first accepted reports, in seconds.", "queue"),
		decisions:  counter("decisions", "Persisted scheduling decisions by queue, policy and reason.", "queue", "policy", "reason"),
		fallback:   counter("telemetry_fallback", "Persisted scheduling decisions using fallback cost estimation.", "queue", "policy"),
		budget:     counter("budget_violations", "Transitions into over-budget ledger reservations, not denied admission requests.", "reason"),
	}
	m.budget.WithLabelValues("QueueBudget")
	m.budget.WithLabelValues("PoolBudget")
	if err := reg.Register(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Metrics) Describe(out chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{m.wait, m.age, m.reserved, m.occupied} {
		out <- d
	}
	for _, c := range []prometheus.Collector{m.grace, m.checkpoint, m.recovery, m.decisions, m.fallback, m.budget} {
		c.Describe(out)
	}
}

func (m *Metrics) Collect(out chan<- prometheus.Metric) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for q, s := range m.queues {
		out <- prometheus.MustNewConstMetric(m.wait, prometheus.GaugeValue, s.Wait.Seconds(), q.Name)
		if s.HasCheckpoint {
			out <- prometheus.MustNewConstMetric(m.age, prometheus.GaugeValue, s.CheckpointAge.Seconds(), q.Name)
		}
		resources(out, m.reserved, q.Name, s.Reserved)
		resources(out, m.occupied, q.Name, s.Occupied)
	}
	for _, c := range []prometheus.Collector{m.grace, m.checkpoint, m.recovery, m.decisions, m.fallback, m.budget} {
		c.Collect(out)
	}
}

func resources(out chan<- prometheus.Metric, d *prometheus.Desc, q string, r api.Resources) {
	out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(r.CPUMilli), q, "cpu_millicores")
	out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(r.MemoryBytes), q, "memory_bytes")
	out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(r.GPUs), q, "gpus")
}

// TrackQueues replaces the set of live queue identities. Dropping or replacing
// a queue removes its vectors and prevents stale observations re-adding them.
// The caller transfers ownership of the set.
func (m *Metrics) TrackQueues(active map[QueueKey]struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for q := range m.tracked {
		if _, keep := active[q]; keep {
			continue
		}
		delete(m.queues, q)
		labels := prometheus.Labels{"queue": q.Name}
		m.grace.DeletePartialMatch(labels)
		m.checkpoint.DeletePartialMatch(labels)
		m.recovery.DeletePartialMatch(labels)
		m.decisions.DeletePartialMatch(labels)
		m.fallback.DeletePartialMatch(labels)
	}
	m.tracked = active
}

// SetQueues replaces a complete snapshot. The caller transfers ownership.
func (m *Metrics) SetQueues(samples map[QueueKey]QueueSample) {
	m.mu.Lock()
	for q := range samples {
		if _, ok := m.tracked[q]; !ok {
			delete(samples, q)
		}
	}
	m.queues = samples
	m.mu.Unlock()
}

func (m *Metrics) Decision(queue QueueKey, p api.Policy, reason string, fallback bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.tracked[queue]; !ok {
		return
	}
	m.decisions.WithLabelValues(queue.Name, policyLabel(p), reason).Inc()
	if fallback {
		m.fallback.WithLabelValues(queue.Name, policyLabel(p)).Inc()
	}
}

func (m *Metrics) Grace(queue QueueKey, p api.Policy, reason string, d time.Duration) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.tracked[queue]; ok {
		m.grace.WithLabelValues(queue.Name, policyLabel(p), reason).Observe(max(0, d.Seconds()))
	}
}

func (m *Metrics) Checkpoint(queue QueueKey, writeMillis int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.tracked[queue]; ok {
		m.checkpoint.WithLabelValues(queue.Name).Observe(float64(writeMillis) / 1000)
	}
}

func (m *Metrics) Recovery(queue QueueKey, restoreMillis int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, ok := m.tracked[queue]; ok {
		m.recovery.WithLabelValues(queue.Name).Observe(float64(restoreMillis) / 1000)
	}
}

func (m *Metrics) BudgetViolation(reason string) { m.budget.WithLabelValues(reason).Inc() }

func policyLabel(p api.Policy) string {
	switch p {
	case api.PolicyCheckpointAware, api.PolicyPriorityOnly:
		return string(p)
	default:
		return string(api.PolicyFIFO)
	}
}
