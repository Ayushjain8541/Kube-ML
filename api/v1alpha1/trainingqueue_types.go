package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// +kubebuilder:validation:Enum=FIFO;PriorityOnly;CheckpointAware
type Policy string

const (
	PolicyFIFO            Policy = "FIFO"
	PolicyPriorityOnly    Policy = "PriorityOnly"
	PolicyCheckpointAware Policy = "CheckpointAware"
)

// +kubebuilder:validation:Enum=Abort;UseLastCommitted
type GraceExpiry string

const (
	GraceExpiryAbort            GraceExpiry = "Abort"
	GraceExpiryUseLastCommitted GraceExpiry = "UseLastCommitted"
)

type TrainingQueueSpec struct {
	// +kubebuilder:validation:XValidation:rule="self.cpuMilli > 0 && self.memoryBytes > 0",message="CPU and memory budgets must be positive"
	Budget Resources `json:"budget"`
	// +kubebuilder:default=FIFO
	Policy Policy `json:"policy,omitempty"`
	// +kubebuilder:default=false
	Backfill bool `json:"backfill,omitempty"`
	// Zero disables priority aging.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=0
	AgingIntervalSeconds int32 `json:"agingIntervalSeconds,omitempty"`
	// Zero disables priority aging.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000000
	// +kubebuilder:default=0
	AgingMaxBoost int32 `json:"agingMaxBoost,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +optional
	// +kubebuilder:default=30
	MinRunSeconds int32 `json:"minRunSeconds"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +optional
	// +kubebuilder:default=60
	CooldownSeconds int32 `json:"cooldownSeconds"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=15
	TelemetryMaxAgeSeconds int32 `json:"telemetryMaxAgeSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=5
	RecoveryAllowanceSeconds int32 `json:"recoveryAllowanceSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=120
	PlacementTimeoutSeconds int32 `json:"placementTimeoutSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=120
	StartupTimeoutSeconds int32 `json:"startupTimeoutSeconds,omitempty"`
	// Zero selects immediate preemption.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=0
	GraceSeconds int32 `json:"graceSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000000
	// +kubebuilder:default=1
	CPUWeight int32 `json:"cpuWeight,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000000
	// +kubebuilder:default=1
	GPUWeight int32 `json:"gpuWeight,omitempty"`
	// +kubebuilder:default=UseLastCommitted
	GraceExpiry GraceExpiry `json:"graceExpiry,omitempty"`
}

type TrainingQueueStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	Reserved   Resources          `json:"reserved,omitempty"`
	Occupied   Resources          `json:"occupied,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=tq
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Policy",type=string,JSONPath=`.spec.policy`
// +kubebuilder:printcolumn:name="Reserved CPU (m)",type=integer,JSONPath=`.status.reserved.cpuMilli`
// +kubebuilder:printcolumn:name="Occupied CPU (m)",type=integer,JSONPath=`.status.occupied.cpuMilli`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type TrainingQueue struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              TrainingQueueSpec   `json:"spec"`
	Status            TrainingQueueStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type TrainingQueueList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items          []TrainingQueue `json:"items"`
}

func init() {
	SchemeBuilder.Register(&TrainingQueue{}, &TrainingQueueList{})
}
