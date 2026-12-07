package observability

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	api "kubeml.dev/scheduler/api/v1alpha1"
)

func TestMetricsAfterPreemption(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	m, err := Register(reg)
	if err != nil {
		t.Fatal(err)
	}
	m.Decision("batch", api.PolicyCheckpointAware, "PreemptionRequired", true)
	m.Grace("batch", api.PolicyCheckpointAware, "StopAuthorized", 2500*time.Millisecond)
	m.Checkpoint("batch", 20)
	m.Recovery("batch", 375)
	m.SetQueues(map[string]QueueSample{"batch": {Wait: 6 * time.Second, CheckpointAge: 11 * time.Second, HasCheckpoint: true,
		Reserved: api.Resources{CPUMilli: 2500, MemoryBytes: 4096, GPUs: 2}, Occupied: api.Resources{CPUMilli: 1500, MemoryBytes: 2048, GPUs: 1}}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*dto.MetricFamily{}
	for _, f := range families {
		got[f.GetName()] = f
		for _, s := range f.Metric {
			for _, label := range s.Label {
				switch label.GetName() {
				case "queue", "policy", "reason", "resource":
				default:
					t.Fatalf("unbounded label: %s", label.GetName())
				}
			}
		}
	}
	for name, want := range map[string]float64{"kubeml_decisions_total": 1, "kubeml_telemetry_fallback_total": 1, "kubeml_queue_seconds": 6, "kubeml_checkpoint_age_seconds": 11} {
		f := got[name]
		if len(f.GetMetric()) != 1 {
			t.Fatalf("%s: %v", name, f)
		}
		s := f.Metric[0]
		if n := s.GetCounter().GetValue() + s.GetGauge().GetValue(); n != want {
			t.Errorf("%s: %v != %v", name, n, want)
		}
	}
	budget := got["kubeml_budget_violations_total"].GetMetric()
	if len(budget) != 2 {
		t.Fatalf("wanted separate zero queue and pool counters: %v", budget)
	}
	for _, s := range budget {
		if s.GetCounter().GetValue() != 0 {
			t.Errorf("unexpected budget violation: %v", s)
		}
	}
	for name, want := range map[string]float64{"kubeml_preemption_grace_seconds": 2.5, "kubeml_checkpoint_duration_seconds": 0.020, "kubeml_recovery_duration_seconds": 0.375} {
		f := got[name]
		if len(f.GetMetric()) != 1 {
			t.Fatalf("%s: %v", name, f)
		}
		h := f.Metric[0].GetHistogram()
		if h.GetSampleCount() != 1 || h.GetSampleSum() != want {
			t.Errorf("%s: %v", name, h)
		}
	}
	for name, wants := range map[string]map[string]float64{"kubeml_resources_reserved": {"cpu_millicores": 2500, "memory_bytes": 4096, "gpus": 2}, "kubeml_resources_occupied": {"cpu_millicores": 1500, "memory_bytes": 2048, "gpus": 1}} {
		f := got[name]
		vals := map[string]float64{}
		for _, s := range f.GetMetric() {
			for _, l := range s.Label {
				if l.GetName() == "resource" {
					vals[l.GetValue()] = s.GetGauge().GetValue()
				}
			}
		}
		if len(vals) != len(wants) {
			t.Fatalf("%s: %v", name, vals)
		}
		for k, v := range wants {
			if vals[k] != v {
				t.Errorf("%s[%s]: %v != %v", name, k, vals[k], v)
			}
		}
	}
	m.SetQueues(nil)
	families, err = reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		switch f.GetName() {
		case "kubeml_queue_seconds", "kubeml_checkpoint_age_seconds", "kubeml_resources_reserved", "kubeml_resources_occupied":
			t.Fatalf("stale gauge: %s", f.GetName())
		}
	}
}
