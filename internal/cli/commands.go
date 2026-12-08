package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	strictyaml "sigs.k8s.io/yaml"

	api "kubeml.dev/scheduler/api/v1alpha1"
)

// Stamped by hack/release-check.sh for distribution.
var version = "devel"

// ClientFactory returns the API client and its effective namespace. Empty
// inputs mean the caller's normal kubeconfig search and current context.
type ClientFactory func(kubeconfig, namespace string) (client.Client, string, error)

func KubeconfigClient(kubeconfig, namespace string) (client.Client, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	raw, err := rules.Load()
	if err != nil {
		return nil, "", err
	}
	config := clientcmd.NewNonInteractiveClientConfig(*raw, raw.CurrentContext, &clientcmd.ConfigOverrides{Context: clientcmdapi.Context{Namespace: namespace}}, rules)
	cfg, err := config.ClientConfig()
	if err != nil {
		return nil, "", err
	}
	ns, _, err := config.Namespace()
	if err != nil {
		return nil, "", err
	}
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		return nil, "", err
	}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{api.GroupVersion})
	mapper.Add(api.GroupVersion.WithKind("TrainingJob"), meta.RESTScopeNamespace)
	c, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper})
	return c, ns, err
}

// Run parses one command and separates successful output from diagnostics.
func Run(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer, factory ClientFactory) int {
	fs := pflag.NewFlagSet("kubeml", pflag.ContinueOnError)
	fs.SetOutput(io.Discard)
	kubeconfig := fs.String("kubeconfig", "", "path to kubeconfig (defaults to the caller's kubeconfig)")
	ns := fs.StringP("namespace", "n", "", "TrainingJob namespace (defaults to the current kubeconfig context)")
	file := fs.StringP("filename", "f", "", "TrainingJob manifest or - for standard input")
	format := fs.StringP("output", "o", "", "output format: json (status and decisions)")
	usage := func(w io.Writer) {
		fmt.Fprintln(w, "Usage: kubeml version | [--kubeconfig FILE] [-n NAMESPACE] submit -f FILE|- | (status|decisions) JOB [-o json] | (suspend|resume|cancel) JOB")
	}
	bad := func(err error) int { fmt.Fprintln(errOut, "kubeml:", err); usage(errOut); return 2 }
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			usage(out)
			return 0
		}
		return bad(err)
	}
	command := fs.Arg(0)
	switch command {
	case "version":
		if fs.NArg() != 1 || fs.NFlag() != 0 {
			return bad(errors.New("version takes no arguments"))
		}
		if _, err := fmt.Fprintln(out, version); err != nil {
			fmt.Fprintln(errOut, "kubeml:", err)
			return 1
		}
		return 0
	case "submit":
		if fs.NArg() != 1 || *file == "" || fs.Changed("output") {
			return bad(errors.New("submit requires -f FILE or -f -"))
		}
	case "status", "decisions":
		if fs.NArg() != 2 || fs.Changed("filename") || fs.Changed("output") && *format != "json" {
			return bad(fmt.Errorf("%s requires a job name and supports only -o json", command))
		}
	case "suspend", "resume", "cancel":
		if fs.NArg() != 2 || fs.Changed("filename") || fs.Changed("output") {
			return bad(fmt.Errorf("%s requires one job name", command))
		}
	default:
		return bad(fmt.Errorf("unknown command %q", command))
	}
	c, namespace, err := factory(*kubeconfig, *ns)
	if err == nil {
		err = execute(ctx, c, namespace, command, fs.Arg(1), *file, *format, in, out)
	}
	if err != nil {
		fmt.Fprintln(errOut, "kubeml:", err)
		return 1
	}
	return 0
}

func execute(ctx context.Context, c client.Client, ns, command, name, file, format string, in io.Reader, out io.Writer) error {
	j := api.TrainingJob{}
	if command == "submit" {
		if err := readManifest(file, in, &j); err != nil {
			return err
		}
		if j.Namespace != "" && j.Namespace != ns {
			return fmt.Errorf("manifest namespace %q does not match selected namespace %q; use -n to select it", j.Namespace, ns)
		}
		j.Namespace = ns
		if err := c.Create(ctx, &j); err != nil {
			return fmt.Errorf("submit TrainingJob %s/%s: %w", ns, j.Name, err)
		}
		_, err := fmt.Fprintf(out, "TrainingJob %s/%s submitted\n", ns, j.Name)
		return err
	}
	j.Namespace, j.Name = ns, name
	switch command {
	case "status", "decisions":
		if err := c.Get(ctx, client.ObjectKeyFromObject(&j), &j); err != nil {
			return fmt.Errorf("read TrainingJob %s/%s: %w", ns, name, err)
		}
		if command == "decisions" {
			if format == "json" {
				return json.NewEncoder(out).Encode(j.Status.LastDecision)
			}
			return printDecision(out, j.Status.LastDecision)
		}
		return printStatus(out, &j, format, time.Now())
	default:
		desired := api.DesiredStateRun
		if command == "suspend" {
			desired = api.DesiredStateSuspend
		} else if command == "cancel" {
			desired = api.DesiredStateCancel
		}
		// This is an intent, not a read/modify/write of status (or any other spec field).
		patch := client.RawPatch(types.MergePatchType, []byte(fmt.Sprintf(`{"spec":{"desiredState":%q}}`, desired)))
		if err := c.Patch(ctx, &j, patch); err != nil {
			return fmt.Errorf("request %s for TrainingJob %s/%s: %w", command, ns, name, err)
		}
		_, err := fmt.Fprintf(out, "%s requested for TrainingJob %s/%s (desiredState=%s); use status to check progress\n", command, ns, name, desired)
		return err
	}
}

func readManifest(file string, in io.Reader, j *api.TrainingJob) error {
	if file != "-" {
		f, err := os.Open(file)
		if err != nil {
			return err
		}
		defer f.Close()
		in = f
	}
	if in == nil {
		return errors.New("submit -f - requires a manifest on standard input")
	}
	r := yaml.NewYAMLReader(bufio.NewReader(in))
	document, err := r.Read()
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	data, err := strictyaml.YAMLToJSONStrict(document)
	if err != nil {
		return fmt.Errorf("parse manifest: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(j); err != nil {
		return fmt.Errorf("parse manifest: %w", err)
	}
	for {
		another, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read manifest: %w", err)
		}
		data, err := strictyaml.YAMLToJSONStrict(another)
		if err != nil {
			return fmt.Errorf("parse manifest: %w", err)
		}
		if string(data) != "null" {
			return errors.New("submit expects exactly one TrainingJob manifest")
		}
	}
	if j.Kind != "TrainingJob" || j.APIVersion != api.GroupVersion.String() {
		return fmt.Errorf("manifest must be a %s TrainingJob", api.GroupVersion)
	}
	j.Status = api.TrainingJobStatus{}
	return nil
}

func printStatus(out io.Writer, j *api.TrainingJob, format string, now time.Time) error {
	var age *int64
	if c := j.Status.LatestCheckpoint; c != nil && !c.FirstAcceptedAt.IsZero() {
		s := int64(max(0, now.Sub(c.FirstAcceptedAt.Time)) / time.Second)
		age = &s
	}
	if format == "json" {
		return json.NewEncoder(out).Encode(struct {
			Name                 string                        `json:"name"`
			Namespace            string                        `json:"namespace"`
			Queue                string                        `json:"queue"`
			DesiredState         api.DesiredState              `json:"desiredState"`
			Generation           int64                         `json:"generation"`
			CheckpointAgeSeconds *int64                        `json:"checkpointAgeSeconds"`
			Phase                api.Phase                     `json:"phase"`
			QueueReason          string                        `json:"queueReason"`
			EffectivePriority    int64                         `json:"effectivePriority"`
			ProgressStep         int64                         `json:"progressStep"`
			LastDecision         *api.SchedulingDecisionStatus `json:"lastDecision"`
			api.TrainingJobStatus
		}{Name: j.Name, Namespace: j.Namespace, Queue: j.Spec.QueueName, DesiredState: j.Spec.DesiredState,
			Generation: j.Generation, CheckpointAgeSeconds: age, Phase: j.Status.Phase, QueueReason: j.Status.QueueReason,
			EffectivePriority: j.Status.EffectivePriority, ProgressStep: j.Status.ProgressStep, LastDecision: j.Status.LastDecision, TrainingJobStatus: j.Status})
	}
	var b strings.Builder
	fmt.Fprintf(&b, "TrainingJob: %s/%s\nQueue: %s\nDesired state: %s\nPhase: %s\nQueue reason: %s\nEffective priority: %d\nProgress step: %d\n", j.Namespace, j.Name, j.Spec.QueueName, j.Spec.DesiredState, orNone(string(j.Status.Phase)), orNone(j.Status.QueueReason), j.Status.EffectivePriority, j.Status.ProgressStep)
	if age == nil {
		fmt.Fprintln(&b, "Checkpoint age: none observed")
	} else {
		fmt.Fprintf(&b, "Checkpoint age: %ds\n", *age)
	}
	fmt.Fprintf(&b, "Observed generation: %d/%d\n", j.Status.ObservedGeneration, j.Generation)
	if a := j.Status.Attempt; a != nil {
		fmt.Fprintf(&b, "Attempt: %d\nAttempt outcome: %s\n", a.Number, orNone(a.OutcomeReason))
		if a.DrainedAt != nil {
			fmt.Fprintf(&b, "Attempt drained at: %s\n", a.DrainedAt.UTC().Format(time.RFC3339))
		}
	}
	if r := j.Status.Retry; r != nil {
		fmt.Fprintf(&b, "Placement retries: %d\nCrash retries: %d\n", r.PlacementRetries, r.CrashRetries)
		if r.NotBefore != nil {
			fmt.Fprintf(&b, "Retry not before: %s\n", r.NotBefore.UTC().Format(time.RFC3339Nano))
		}
	}
	for _, c := range j.Status.Conditions {
		fmt.Fprintf(&b, "Condition %s=%s (generation %d, %s): %s\n", c.Type, c.Status, c.ObservedGeneration, c.Reason, c.Message)
	}
	_ = printDecision(&b, j.Status.LastDecision)
	_, err := io.WriteString(out, b.String())
	return err
}

func printDecision(out io.Writer, d *api.SchedulingDecisionStatus) error {
	if d == nil {
		_, err := fmt.Fprintln(out, "Last decision: none recorded")
		return err
	}
	_, err := fmt.Fprintf(out, "Last decision: %s (%s, %s, fallback=%t)\nVictim attempts: %s\nCost: %d millicore-seconds, %d GPU-milliseconds\n", d.ID, d.Policy, d.Reason, d.Fallback, orNone(strings.Join(d.VictimAttemptIDs, ", ")), d.Cost.CPUMilliCoreSeconds, d.Cost.GPUMilliseconds)
	return err
}

func orNone(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
