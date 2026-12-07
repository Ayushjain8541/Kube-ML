package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Resources is a CPU, memory and NVIDIA GPU vector. Request and budget vectors
// must have positive CPU and memory; status vectors can be zero.
type Resources struct {
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000000000
	CPUMilli int64 `json:"cpuMilli"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1125899906842624
	MemoryBytes int64 `json:"memoryBytes"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000000
	// +kubebuilder:default=0
	GPUs int64 `json:"gpus"`
}

// +kubebuilder:validation:Enum=Run;Suspend;Cancel
type DesiredState string

const (
	DesiredStateRun     DesiredState = "Run"
	DesiredStateSuspend DesiredState = "Suspend"
	DesiredStateCancel  DesiredState = "Cancel"
)

const (
	PVCDelete = "Delete"
	PVCRetain = "Retain"
)

// +kubebuilder:validation:XValidation:rule="isQuantity(string(self.size)) && quantity(string(self.size)).isGreaterThan(quantity('0'))",message="checkpoint size must be a positive Kubernetes quantity"
// +kubebuilder:validation:XValidation:rule="quantity(string(self.size)).compareTo(quantity(string(oldSelf.size))) == 0",message="checkpoint size is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.storageClassName) ? self.storageClassName : '') == (has(oldSelf.storageClassName) ? oldSelf.storageClassName : '')",message="checkpoint storage class is immutable"
// +kubebuilder:validation:XValidation:rule="self.retainVersions == oldSelf.retainVersions && self.allowOlderFallback == oldSelf.allowOlderFallback && self.pvcOnDelete == oldSelf.pvcOnDelete",message="checkpoint retention, fallback and deletion settings are immutable"
type CheckpointSpec struct {
	// Empty selects the cluster's default StorageClass.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^(|[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)$`
	StorageClassName string `json:"storageClassName,omitempty"`
	Size             resource.Quantity `json:"size"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=2
	RetainVersions int32 `json:"retainVersions,omitempty"`
	// +kubebuilder:default=false
	AllowOlderFallback bool `json:"allowOlderFallback,omitempty"`
	// +kubebuilder:validation:Enum=Delete;Retain
	// +kubebuilder:default=Delete
	PVCOnDelete string `json:"pvcOnDelete,omitempty"`
}

// TrainingJobSpec defines a job; only DesiredState can change after creation.
// +kubebuilder:validation:XValidation:rule="(has(self.args) ? self.args : []) == (has(oldSelf.args) ? oldSelf.args : [])",message="args are immutable"
// +kubebuilder:validation:XValidation:rule="oldSelf.desiredState != 'Cancel' || self.desiredState == 'Cancel'",message="Cancel is terminal"
type TrainingJobSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="queueName is immutable"
	QueueName string `json:"queueName"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^\S+$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="image is immutable"
	Image string `json:"image"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=4096
	// +kubebuilder:validation:XValidation:rule="self[0].size() > 0",message="command executable must not be empty"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="command is immutable"
	Command []string `json:"command"`
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=4096
	Args []string `json:"args,omitempty"`
	// +kubebuilder:validation:XValidation:rule="self.cpuMilli > 0 && self.memoryBytes > 0",message="CPU and memory requests must be positive"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="resources are immutable"
	Resources Resources `json:"resources"`
	// +kubebuilder:default=0
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="priority is immutable"
	Priority int32 `json:"priority,omitempty"`
	// +kubebuilder:default=Run
	DesiredState DesiredState `json:"desiredState,omitempty"`
	Checkpoint CheckpointSpec `json:"checkpoint"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="maxCrashRetries is immutable"
	MaxCrashRetries int32 `json:"maxCrashRetries"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="maxPlacementRetries is immutable"
	MaxPlacementRetries int32 `json:"maxPlacementRetries"`
}

// +kubebuilder:validation:Enum=Queued;Admitted;Running;Preempting;Suspended;Succeeded;Failed;Cancelled
type Phase string

const (
	PhaseQueued     Phase = "Queued"
	PhaseAdmitted   Phase = "Admitted"
	PhaseRunning    Phase = "Running"
	PhasePreempting Phase = "Preempting"
	PhaseSuspended  Phase = "Suspended"
	PhaseSucceeded  Phase = "Succeeded"
	PhaseFailed     Phase = "Failed"
	PhaseCancelled  Phase = "Cancelled"

	ConditionQueued         = "Queued"
	ConditionAdmitted       = "Admitted"
	ConditionRunning        = "Running"
	ConditionPreempting     = "Preempting"
	ConditionSuspended      = "Suspended"
	ConditionSucceeded      = "Succeeded"
	ConditionFailed         = "Failed"
	ConditionCancelled      = "Cancelled"
	ConditionSuspendBlocked = "SuspendBlocked"
)

type JobAttemptStatus struct {
	Number     int64                   `json:"number"`
	JobRef     *corev1.ObjectReference `json:"jobRef,omitempty"`
	PodRef     *corev1.ObjectReference `json:"podRef,omitempty"`
	AdmittedAt *metav1.Time            `json:"admittedAt,omitempty"`
	StartedAt  *metav1.Time            `json:"startedAt,omitempty"`
	DrainedAt  *metav1.Time            `json:"drainedAt,omitempty"`
	// OutcomeReason records the applied retirement outcome for this exact attempt.
	OutcomeReason string `json:"outcomeReason,omitempty"`
}

// RetryStatus accounts for retries granted to retired attempts, separately
// from voluntary stops. NotBefore gates admission after a failed attempt.
type RetryStatus struct {
	PlacementRetries int32             `json:"placementRetries,omitempty"`
	CrashRetries     int32             `json:"crashRetries,omitempty"`
	NotBefore        *metav1.MicroTime `json:"notBefore,omitempty"`
}

type CheckpointStatus struct {
	Attempt         int64       `json:"attempt"`
	Sequence        int64       `json:"sequence"`
	Step            int64       `json:"step"`
	FirstAcceptedAt metav1.Time `json:"firstAcceptedAt"`
}

// SchedulingCostStatus records separate fixed-point CPU and GPU costs.
type SchedulingCostStatus struct {
	CPUMilliCoreSeconds int64 `json:"cpuMilliCoreSeconds"`
	GPUMilliseconds     int64 `json:"gpuMilliseconds"`
}

type SchedulingDecisionStatus struct {
	ID               string               `json:"id"`
	Policy           Policy               `json:"policy"`
	VictimAttemptIDs []string             `json:"victimAttemptIDs,omitempty"`
	Reason           string               `json:"reason"`
	Fallback         bool                 `json:"fallback"`
	Cost             SchedulingCostStatus `json:"cost"`
}

type TrainingJobStatus struct {
	Phase Phase `json:"phase,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions         []metav1.Condition        `json:"conditions,omitempty"`
	ObservedGeneration int64                     `json:"observedGeneration,omitempty"`
	Attempt            *JobAttemptStatus         `json:"attempt,omitempty"`
	LatestCheckpoint   *CheckpointStatus         `json:"latestCheckpoint,omitempty"`
	ProgressStep       int64                     `json:"progressStep,omitempty"`
	EffectivePriority  int64                     `json:"effectivePriority,omitempty"`
	QueueReason        string                    `json:"queueReason,omitempty"`
	LastDecision       *SchedulingDecisionStatus `json:"lastDecision,omitempty"`
	// QueuedMillis is the frozen, accumulated eligible queue time.
	QueuedMillis  int64        `json:"queuedMillis,omitempty"`
	QueuedSince   *metav1.Time `json:"queuedSince,omitempty"`
	CooldownUntil *metav1.Time `json:"cooldownUntil,omitempty"`
	Retry         *RetryStatus `json:"retry,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=tj
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Queue",type=string,JSONPath=`.spec.queueName`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.spec.desiredState`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.queueReason`
// +kubebuilder:printcolumn:name="Priority",type=integer,JSONPath=`.status.effectivePriority`,priority=1
// +kubebuilder:printcolumn:name="Progress",type=integer,JSONPath=`.status.progressStep`,priority=1
// +kubebuilder:printcolumn:name="Checkpoint",type=date,JSONPath=`.status.latestCheckpoint.firstAcceptedAt`,priority=1
// +kubebuilder:printcolumn:name="Decision",type=string,JSONPath=`.status.lastDecision.reason`,priority=1
// +kubebuilder:printcolumn:name="Attempt Outcome",type=string,JSONPath=`.status.attempt.outcomeReason`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type TrainingJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              TrainingJobSpec   `json:"spec"`
	Status            TrainingJobStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type TrainingJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items          []TrainingJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(&TrainingJob{}, &TrainingJobList{})
}
