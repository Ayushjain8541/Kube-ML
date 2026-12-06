// Package execution owns native attempt resources and their execution gates.
package execution

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	api "kubeml.dev/scheduler/api/v1alpha1"
	"kubeml.dev/scheduler/internal/ledger"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	JobUIDLabel    = "scheduling.kubeml.io/job-uid"
	AttemptLabel   = "scheduling.kubeml.io/attempt"
	ControlDataKey = "control.json"
	ReportDataKey  = "report.json"
	TokenDirectory = "/var/run/kubeml/token"
	// RestoreRequiredCondition is set before a possibly executing attempt is released for retry.
	RestoreRequiredCondition = "CheckpointRestoreRequired"

	schedulingGate = "scheduling.kubeml.io/reserved-pod"
	podFinalizer   = "scheduling.kubeml.io/execution-protection"
	drainMarker    = "scheduling.kubeml.io/draining"
	workerName     = "worker"
	gateName       = "permit"
	gpuResource    = "nvidia.com/gpu"
)

type PoolConfig struct {
	Capacity     api.Resources       `json:"capacity"`
	NodeSelector map[string]string   `json:"nodeSelector"`
	Tolerations  []corev1.Toleration `json:"tolerations"`
	GateImage    string              `json:"-"`
}

func AttemptID(key ledger.AttemptKey) string {
	return string(key.JobUID) + "/" + strconv.FormatInt(key.Number, 10)
}

func AttemptName(key ledger.AttemptKey) string {
	return "km-" + strings.ReplaceAll(string(key.JobUID), "-", "") + "-" + strconv.FormatInt(key.Number, 10)
}

func ControlName(key ledger.AttemptKey) string { return AttemptName(key) + "-ctl" }
func ReportName(key ledger.AttemptKey) string  { return AttemptName(key) + "-report" }

func CheckpointClaimName(uid types.UID) string {
	return "km-" + strings.ReplaceAll(string(uid), "-", "") + "-checkpoints"
}

func attemptLabels(key ledger.AttemptKey) map[string]string {
	return map[string]string{JobUIDLabel: string(key.JobUID), AttemptLabel: strconv.FormatInt(key.Number, 10)}
}

func BuildJob(job *api.TrainingJob, hold ledger.Hold, pool PoolConfig) *batchv1.Job {
	key := hold.Key
	labels := attemptLabels(key)
	labels[ledger.ManagedLabel] = "true"
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(hold.Resources.CPUMilli, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(hold.Resources.MemoryBytes, resource.BinarySI),
	}
	var limits corev1.ResourceList
	if gpus := hold.Resources.GPUs; gpus > 0 {
		gpu := *resource.NewQuantity(gpus, resource.DecimalSI)
		requests[gpuResource] = gpu
		limits = corev1.ResourceList{gpuResource: gpu}
	}
	env := []corev1.EnvVar{
		{Name: "KUBEML_JOB_UID", Value: string(key.JobUID)},
		{Name: "KUBEML_ATTEMPT_ID", Value: AttemptID(key)},
		{Name: "KUBEML_CONTROL_NAME", Value: ControlName(key)},
		{Name: "KUBEML_REPORT_NAME", Value: ReportName(key)},
		{Name: "KUBEML_NAMESPACE", ValueFrom: field("metadata.namespace")},
		{Name: "KUBEML_POD_UID", ValueFrom: field("metadata.uid")},
	}
	tokenMount := corev1.VolumeMount{Name: "kube-api", MountPath: TokenDirectory, ReadOnly: true}
	owner := metav1.NewControllerRef(job, api.GroupVersion.WithKind("TrainingJob"))
	owner.BlockOwnerDeletion = nil
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: AttemptName(key), Namespace: job.Namespace, Labels: labels, OwnerReferences: []metav1.OwnerReference{*owner}},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(true), Completions: ptr.To(int32(1)), Parallelism: ptr.To(int32(1)), BackoffLimit: ptr.To(int32(0)), PodReplacementPolicy: ptr.To(batchv1.Failed),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(labels)},
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyNever,
					NodeSelector:                  maps.Clone(pool.NodeSelector),
					Tolerations:                   pool.Tolerations,
					TerminationGracePeriodSeconds: ptr.To(int64(10)),
					ServiceAccountName:            AttemptName(key),
					AutomountServiceAccountToken:  ptr.To(false),
					EnableServiceLinks:            ptr.To(false),
					SchedulingGates:               []corev1.PodSchedulingGate{{Name: schedulingGate}},
					InitContainers: []corev1.Container{{
						Name: gateName, Image: pool.GateImage, Command: []string{"/pod-gate"}, Env: slices.Clone(env), VolumeMounts: []corev1.VolumeMount{tokenMount},
						SecurityContext: &corev1.SecurityContext{RunAsNonRoot: ptr.To(true), AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true),
							Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}, SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
					}},
					Containers: []corev1.Container{{
						Name: workerName, Image: job.Spec.Image, Command: job.Spec.Command, Args: job.Spec.Args, Env: env,
						Resources:    corev1.ResourceRequirements{Requests: requests, Limits: limits},
						VolumeMounts: []corev1.VolumeMount{{Name: "checkpoints", MountPath: "/checkpoints"}, tokenMount},
					}},
					Volumes: []corev1.Volume{
						{Name: "checkpoints", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: CheckpointClaimName(job.UID)}}},
						{Name: tokenMount.Name, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
							{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token", ExpirationSeconds: ptr.To(int64(600))}},
							{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"}, Items: []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}}},
						}}}},
					},
				},
			},
		},
	}
}

func field(path string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: path}}
}

// Control is the controller-owned wire document read by the init gate and worker.
type Control struct {
	AttemptID          string             `json:"attemptId"`
	PermitPodUID       types.UID          `json:"permitPodUid"`
	MustRestore        bool               `json:"mustRestore"`
	AllowOlderFallback bool               `json:"allowOlderFallback"`
	RetainVersions     int32              `json:"retainVersions"`
	CheckpointRequest  *CheckpointRequest `json:"checkpointRequest,omitempty"`
}

type CheckpointRequest struct {
	ID       string    `json:"id"`
	Deadline time.Time `json:"deadline"`
}

func checkpointClaim(job *api.TrainingJob) *corev1.PersistentVolumeClaim {
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: CheckpointClaimName(job.UID), Namespace: job.Namespace, Labels: map[string]string{JobUIDLabel: string(job.UID)}},
		Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: job.Spec.Checkpoint.Size}}},
	}
	// A retained claim intentionally has no GC owner. Its UID identity label
	// and the per-job name both have to match before it can be mounted again.
	if job.Spec.Checkpoint.PVCOnDelete != api.PVCRetain {
		owner := metav1.NewControllerRef(job, api.GroupVersion.WithKind("TrainingJob"))
		owner.BlockOwnerDeletion = nil
		claim.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	if name := job.Spec.Checkpoint.StorageClassName; name != "" {
		claim.Spec.StorageClassName = &name
	}
	return claim
}

func attemptAssets(job *api.TrainingJob, native *batchv1.Job, h ledger.Hold) ([]client.Object, error) {
	key := h.Key
	name, controlName, reportName := native.Name, ControlName(key), ReportName(key)
	metadata := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: native.Namespace, Labels: attemptLabels(key),
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(native, batchv1.SchemeGroupVersion.WithKind("Job"))}}
	}
	control, err := json.Marshal(Control{AttemptID: AttemptID(key),
		MustRestore:        meta.IsStatusConditionTrue(job.Status.Conditions, RestoreRequiredCondition),
		AllowOlderFallback: job.Spec.Checkpoint.AllowOlderFallback, RetainVersions: job.Spec.Checkpoint.RetainVersions})
	if err != nil {
		return nil, err
	}
	report, err := json.Marshal(struct {
		AttemptID         string `json:"attemptId"`
		Seq               int64  `json:"seq"`
		CheckpointCapable bool   `json:"checkpointCapable"`
		ActiveMillis      int64  `json:"activeMillis"`
		Step              int64  `json:"step"`
		RestoreMillis     int64  `json:"restoreMillis"`
	}{AttemptID: AttemptID(key)})
	if err != nil {
		return nil, err
	}
	reportMeta := metadata(reportName)
	// Workers may update the report, including adding a finalizer. Keep
	// its owner UID for GC without letting it pin foreground Job deletion.
	reportMeta.OwnerReferences[0].BlockOwnerDeletion = ptr.To(false)
	return []client.Object{
		&corev1.ServiceAccount{ObjectMeta: metadata(name), AutomountServiceAccountToken: ptr.To(false)},
		&rbacv1.Role{ObjectMeta: metadata(name), Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{controlName}, Verbs: []string{"get"}},
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{reportName}, Verbs: []string{"get", "update", "patch"}},
		}},
		&rbacv1.RoleBinding{ObjectMeta: metadata(name), RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: native.Namespace, Name: name}}},
		&corev1.ConfigMap{ObjectMeta: metadata(controlName), Data: map[string]string{ControlDataKey: string(control)}},
		&corev1.ConfigMap{ObjectMeta: reportMeta, Data: map[string]string{ReportDataKey: string(report)}},
	}, nil
}
