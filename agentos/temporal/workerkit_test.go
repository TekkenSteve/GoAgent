package temporal

import (
	"context"
	"errors"
	"slices"
	"testing"

	agentosproc "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosprocess"
	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

func TestNewWorkerKitRequiresPostgresURL(t *testing.T) {
	t.Parallel()

	cfg := WorkerConfig{}

	_, err := NewWorkerKit(context.Background(), &cfg)
	if !errors.Is(err, ErrWorkerPostgresURLRequired) {
		t.Fatalf("NewWorkerKit error = %v, want %v", err, ErrWorkerPostgresURLRequired)
	}
}

func TestNewWorkerKitRequiresArtifactStoreBackend(t *testing.T) {
	t.Parallel()

	cfg := WorkerConfig{
		BackboneConfig: BackboneConfig{
			PostgresURL:        "postgres://localhost:5432/testdb",
			TemporalTaskQueues: DefaultTaskQueues(),
		},
	}

	_, err := NewWorkerKit(context.Background(), &cfg)
	if !errors.Is(err, ErrWorkerArtifactStoreBackendRequired) {
		t.Fatalf("NewWorkerKit error = %v, want %v", err, ErrWorkerArtifactStoreBackendRequired)
	}
}

func TestNewWorkerKitRequiresLocalArtifactStoreRoot(t *testing.T) {
	t.Parallel()

	cfg := WorkerConfig{
		BackboneConfig: BackboneConfig{
			PostgresURL:        "postgres://localhost:5432/testdb",
			TemporalTaskQueues: DefaultTaskQueues(),
			ArtifactStore: ArtifactStoreConfig{
				Backend: ArtifactStoreBackendLocal,
			},
		},
	}

	_, err := NewWorkerKit(context.Background(), &cfg)
	if !errors.Is(err, ErrWorkerArtifactStoreLocalRootRequired) {
		t.Fatalf("NewWorkerKit error = %v, want %v", err, ErrWorkerArtifactStoreLocalRootRequired)
	}
}

func TestNewWorkerKitRequiresS3ArtifactStoreBucket(t *testing.T) {
	t.Parallel()

	cfg := WorkerConfig{
		BackboneConfig: BackboneConfig{
			PostgresURL:        "postgres://localhost:5432/testdb",
			TemporalTaskQueues: DefaultTaskQueues(),
			ArtifactStore: ArtifactStoreConfig{
				Backend: ArtifactStoreBackendS3,
			},
		},
	}

	_, err := NewWorkerKit(context.Background(), &cfg)
	if !errors.Is(err, ErrWorkerArtifactStoreS3BucketRequired) {
		t.Fatalf("NewWorkerKit error = %v, want %v", err, ErrWorkerArtifactStoreS3BucketRequired)
	}
}

func TestWorkerKitRegistersPlanWorkflowAndActivities(t *testing.T) {
	t.Parallel()
	kit := &WorkerKit{
		planActivities:    newTestPlanActivities(t, &fakePlanRuntime{}),
		processActivities: newTestProcessActivities(t),
	}
	workers := fakeWorkerSet()

	if err := kit.Register(workers.workerSet()); err != nil {
		t.Fatalf("Register: %v", err)
	}

	for _, name := range []string{
		PlanWorkflowName,
	} {
		if !workers.planControl.workflowRegistered(name) {
			t.Fatalf("workflow %q was not registered on plan control; got %#v", name, workers.planControl.workflows)
		}
	}

	for _, name := range []string{
		ValidatePlanActivityName,
		ResolvePlanNodeInputActivityName,
		StartPlanNodeActivityName,
		StatusPlanNodeActivityName,
		ControlPlanNodeActivityName,
		PublishPlanArtifactsActivityName,
		EvaluatePlanExpansionActivityName,
		PersistPlanStateActivityName,
	} {
		if !workers.planActivity.activityRegistered(name) {
			t.Fatalf("activity %q was not registered on plan activity; got %#v", name, workers.planActivity.activities)
		}
	}
}

func TestPlanWorkerKitRegistersOnlyPlanWorkloads(t *testing.T) {
	t.Parallel()

	kit := &PlanWorkerKit{planActivities: newTestPlanActivities(t, &fakePlanRuntime{})}
	control := &fakeWorker{}
	activityWorker := &fakeWorker{}

	if err := kit.Register(&PlanWorkerSet{Control: control, Activity: activityWorker}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if !control.workflowRegistered(PlanWorkflowName) {
		t.Fatalf("plan workflow was not registered: %#v", control.workflows)
	}

	if !activityWorker.activityRegistered(StartPlanNodeActivityName) {
		t.Fatalf("plan activity was not registered: %#v", activityWorker.activities)
	}
}

func TestWorkerKitRegistersProcessWorkflowAndActivities(t *testing.T) {
	t.Parallel()

	kit := &WorkerKit{
		planActivities:    newTestPlanActivities(t, &fakePlanRuntime{}),
		processActivities: newTestProcessActivities(t),
	}
	workers := fakeWorkerSet()

	if err := kit.Register(workers.workerSet()); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if !workers.processControl.workflowRegistered(ProcessWorkflowName) {
		t.Fatalf("process workflow was not registered on process control; got %#v", workers.processControl.workflows)
	}

	for _, name := range []string{
		StartProcessActivityName,
		SignalProcessActivityName,
		ControlProcessActivityName,
		FireProcessTimerActivityName,
	} {
		if !workers.processActivity.activityRegistered(name) {
			t.Fatalf("process activity %q was not registered on process activity; got %#v", name, workers.processActivity.activities)
		}
	}
}

func TestAgentOSOwnedWorkflowRegistrationsHaveVersionPins(t *testing.T) {
	t.Parallel()

	kit := &WorkerKit{
		planActivities:    newTestPlanActivities(t, &fakePlanRuntime{}),
		processActivities: newTestProcessActivities(t),
	}
	workers := fakeWorkerSet()

	if err := kit.Register(workers.workerSet()); err != nil {
		t.Fatalf("Register: %v", err)
	}

	triggerWorker := &fakeWorker{}
	if err := RegisterTriggerDispatcher(triggerWorker, func(context.Context, agentosproc.TriggerDelivery) error {
		return nil
	}); err != nil {
		t.Fatalf("RegisterTriggerDispatcher: %v", err)
	}

	registered := append([]string{}, workers.planControl.workflows...)
	registered = append(registered, workers.processControl.workflows...)
	registered = append(registered, triggerWorker.workflows...)

	for _, pin := range agentOSWorkflowVersionPins() {
		if !slices.Contains(registered, pin.Name) {
			t.Fatalf("workflow %q has version pin but was not registered; got %#v", pin.Name, registered)
		}

		registered = slices.DeleteFunc(registered, func(name string) bool {
			return name == pin.Name
		})
	}

	if len(registered) != 0 {
		t.Fatalf("registered AgentOS-owned workflows are missing version pins: %#v", registered)
	}
}

func newTestProcessActivities(t *testing.T) *ProcessActivities {
	t.Helper()

	store := agentosprocess.NewMemoryStore()

	activities, err := NewProcessActivities(store, store)
	if err != nil {
		t.Fatalf("NewProcessActivities: %v", err)
	}

	return activities
}

type fakeWorker struct {
	workflows     []string
	activities    []string
	nexusServices []*nexus.Service
}

func (w *fakeWorker) RegisterWorkflow(any) {}

func (w *fakeWorker) RegisterWorkflowWithOptions(_ any, options workflow.RegisterOptions) {
	w.workflows = append(w.workflows, options.Name)
}

func (w *fakeWorker) RegisterActivity(any) {}

func (w *fakeWorker) RegisterActivityWithOptions(_ any, options activity.RegisterOptions) {
	w.activities = append(w.activities, options.Name)
}

func (w *fakeWorker) RegisterNexusService(svc *nexus.Service) {
	w.nexusServices = append(w.nexusServices, svc)
}

func (w *fakeWorker) Start() error { return nil }

func (w *fakeWorker) Run(<-chan any) error { return nil }

func (w *fakeWorker) Stop() {}

func (w *fakeWorker) workflowRegistered(name string) bool {
	return slices.Contains(w.workflows, name)
}

func (w *fakeWorker) activityRegistered(name string) bool {
	return slices.Contains(w.activities, name)
}

func (w *fakeWorker) nexusServiceCount() int {
	return len(w.nexusServices)
}

type fakeWorkers struct {
	planControl     *fakeWorker
	planActivity    *fakeWorker
	processControl  *fakeWorker
	processActivity *fakeWorker
}

func fakeWorkerSet() fakeWorkers {
	return fakeWorkers{
		planControl:     &fakeWorker{},
		planActivity:    &fakeWorker{},
		processControl:  &fakeWorker{},
		processActivity: &fakeWorker{},
	}
}

func (w fakeWorkers) workerSet() *WorkerSet {
	return &WorkerSet{
		PlanControl:     w.planControl,
		PlanActivity:    w.planActivity,
		ProcessControl:  w.processControl,
		ProcessActivity: w.processActivity,
	}
}
