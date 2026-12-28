package talosupgrade

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	tupprv1alpha1 "github.com/home-operations/tuppr/api/v1alpha1"
	"github.com/home-operations/tuppr/internal/constants"
)

const (
	testHookDRBD    = "drbd-uptodate"
	testHookPrimary = "db-primary"
)

func withPreBatchHooks(retry *tupprv1alpha1.HookRetrySpec, hooks ...tupprv1alpha1.HookSpec) func(*tupprv1alpha1.TalosUpgrade) {
	return func(tu *tupprv1alpha1.TalosUpgrade) {
		if tu.Spec.Hooks == nil {
			tu.Spec.Hooks = &tupprv1alpha1.HooksSpec{}
		}
		tu.Spec.Hooks.PreBatch = hooks
		tu.Spec.Hooks.PreBatchRetry = retry
	}
}

func withPreBatchState(state *tupprv1alpha1.PreBatchHookStatus) func(*tupprv1alpha1.TalosUpgrade) {
	return func(tu *tupprv1alpha1.TalosUpgrade) {
		tu.Status.PreBatchHooks = state
	}
}

func preBatchHook(name string) tupprv1alpha1.HookSpec {
	return tupprv1alpha1.HookSpec{Name: name, Image: testCephImage}
}

func listUpgradeJobs(t *testing.T, cl client.Client) []batchv1.Job {
	t.Helper()
	var out []batchv1.Job
	for _, job := range listJobs(t, cl) {
		if job.Labels[appLabelKey] == talosUpgradeAppName {
			out = append(out, job)
		}
	}
	return out
}

// onePreBatchJob returns the only pre-batch hook Job, failing otherwise.
func onePreBatchJob(t *testing.T, cl client.Client) batchv1.Job {
	t.Helper()
	jobs := listHookJobs(t, cl, hookPhasePreBatch)
	if len(jobs) != 1 {
		t.Fatalf("expected 1 pre-batch hook job, got %d", len(jobs))
	}
	return jobs[0]
}

func hookEnv(job batchv1.Job, name string) string {
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

type preBatchFixture struct {
	r     *Reconciler
	cl    client.Client
	hc    *mockHealthChecker
	tc    *mockTalosClient
	clock *fixedClock
}

func (f *preBatchFixture) reconcile(t *testing.T) {
	t.Helper()
	reconcileTalos(t, f.r, "tu")
}

func (f *preBatchFixture) status(t *testing.T) tupprv1alpha1.TalosUpgradeStatus {
	t.Helper()
	return getTalosUpgrade(t, f.cl, "tu").Status
}

// closeWindow gives the run a maintenance window that is closed now.
func (f *preBatchFixture) closeWindow(t *testing.T) {
	t.Helper()
	f.setMaintenance(t, &tupprv1alpha1.MaintenanceSpec{Windows: []tupprv1alpha1.WindowSpec{{
		Start: testCronEvery2, Duration: metav1.Duration{Duration: time.Hour}, Timezone: testTimezoneUTC,
	}}})
}

// setMaintenance changes the run's maintenance windows, keeping its progress:
// it exercises the window, not a spec change.
func (f *preBatchFixture) setMaintenance(t *testing.T, spec *tupprv1alpha1.MaintenanceSpec) {
	t.Helper()
	tu := getTalosUpgrade(t, f.cl, "tu")
	tu.Spec.Maintenance = spec
	if err := f.cl.Update(context.Background(), tu); err != nil {
		t.Fatalf("update spec: %v", err)
	}
	tu = getTalosUpgrade(t, f.cl, "tu")
	tu.Status.ObservedGeneration = tu.Generation
	if err := f.cl.Status().Update(context.Background(), tu); err != nil {
		t.Fatalf("update status: %v", err)
	}
}

func (f *preBatchFixture) setSuspend(t *testing.T, on bool) {
	t.Helper()
	tu := getTalosUpgrade(t, f.cl, "tu")
	if on {
		tu.Annotations = map[string]string{constants.SuspendAnnotation: "true"}
	} else {
		delete(tu.Annotations, constants.SuspendAnnotation)
	}
	if err := f.cl.Update(context.Background(), tu); err != nil {
		t.Fatalf("update suspend annotation: %v", err)
	}
}

// forgetPrePulls makes the next pass pull the installer images again.
func (f *preBatchFixture) forgetPrePulls(t *testing.T) {
	t.Helper()
	tu := getTalosUpgrade(t, f.cl, "tu")
	tu.Status.PrePulledNodes = nil
	if err := f.cl.Status().Update(context.Background(), tu); err != nil {
		t.Fatalf("update status: %v", err)
	}
}

func (f *preBatchFixture) updateNode(t *testing.T, name string, change func(*corev1.Node)) {
	t.Helper()
	node := &corev1.Node{}
	if err := f.cl.Get(context.Background(), client.ObjectKey{Name: name}, node); err != nil {
		t.Fatalf("get node: %v", err)
	}
	change(node)
	if err := f.cl.Update(context.Background(), node); err != nil {
		t.Fatalf("update node: %v", err)
	}
}

// newPreBatchFixture builds a run on node-a and node-b, both needing the
// upgrade, at parallelism 1.
func newPreBatchFixture(t *testing.T, opts ...func(*tupprv1alpha1.TalosUpgrade)) *preBatchFixture {
	t.Helper()
	scheme := newTestScheme()
	tu := newTalosUpgrade("tu", append([]func(*tupprv1alpha1.TalosUpgrade){withFinalizer, withPhase(tupprv1alpha1.JobPhasePending)}, opts...)...)
	tc := &mockTalosClient{
		nodeVersions:  map[string]string{testNodeIP1: testV110Talos, testNodeIP2: testV110Talos},
		installImages: map[string]string{testNodeIP1: testFactoryInstaller, testNodeIP2: testFactoryInstaller},
	}
	hc := &mockHealthChecker{}
	cl := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(tu, newNode(fakeNodeA, testNodeIP1), newNode(fakeNodeB, testNodeIP2)).
		WithStatusSubresource(tu).Build()
	r := newTalosReconciler(cl, scheme, tc, hc)
	clock := &fixedClock{t: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
	r.Now = clock
	return &preBatchFixture{r: r, cl: cl, hc: hc, tc: tc, clock: clock}
}

func TestPreBatchHooks_GateEveryBatch(t *testing.T) {
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD), preBatchHook(testHookPrimary)),
		withHealthChecks(nodeCheck()))

	// Batch 1: the health checks run, then the first hook starts.
	f.reconcile(t)
	st := f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks == nil {
		t.Fatalf("expected PreHook with pre-batch state, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}
	if want := `Running pre-batch hook "drbd-uptodate" (1/2) for node(s) node-a`; st.Message != want {
		t.Fatalf("expected message %q, got %q", want, st.Message)
	}
	if f.hc.calls != 1 {
		t.Fatalf("expected the health checks before the first hook, got %d calls", f.hc.calls)
	}
	job := onePreBatchJob(t, f.cl)
	if job.Name != st.PreBatchHooks.Job {
		t.Fatalf("expected status to name the hook job %s, got %q", job.Name, st.PreBatchHooks.Job)
	}
	if got := hookEnv(job, constants.PreBatchNodesEnv); got != fakeNodeA {
		t.Fatalf("expected %s=%s, got %q", constants.PreBatchNodesEnv, fakeNodeA, got)
	}

	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	if st := f.status(t); st.PreBatchHooks.Index != 1 || st.PreBatchHooks.Job != "" {
		t.Fatalf("expected the first hook recorded as done, got %+v", st.PreBatchHooks)
	}
	if jobs := listHookJobs(t, f.cl, hookPhasePreBatch); len(jobs) != 0 {
		t.Fatalf("expected the finished hook job deleted, got %d", len(jobs))
	}

	// The health checks gate the second hook too.
	f.reconcile(t)
	if f.hc.calls != 2 {
		t.Fatalf("expected the health checks before the second hook, got %d calls", f.hc.calls)
	}
	markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	st = f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks.CompletedAt == nil {
		t.Fatalf("expected the hooks complete while still in PreHook, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}

	// The batch starts without re-running the checks.
	f.reconcile(t)
	st = f.status(t)
	if st.Phase != tupprv1alpha1.JobPhaseUpgrading || st.PreBatchHooks != nil {
		t.Fatalf("expected Upgrading with the pre-batch state cleared, got phase %s (%s), state %+v", st.Phase, st.Message, st.PreBatchHooks)
	}
	if f.hc.calls != 2 {
		t.Fatalf("expected no health check between the hooks and the batch, got %d calls", f.hc.calls)
	}
	upgradeJobs := listUpgradeJobs(t, f.cl)
	if len(upgradeJobs) != 1 || upgradeJobs[0].Labels[targetNodeLabelKey] != fakeNodeA {
		t.Fatalf("expected one upgrade job for %s, got %d", fakeNodeA, len(upgradeJobs))
	}

	// Batch 1 completes; batch 2 runs the checks and hooks again.
	upgradeJobs[0].Status.Succeeded = 1
	if err := f.cl.Status().Update(context.Background(), &upgradeJobs[0]); err != nil {
		t.Fatalf("mark upgrade job succeeded: %v", err)
	}
	f.tc.nodeVersions[testNodeIP1] = fakeTalosVersion
	f.reconcile(t)
	f.reconcile(t)

	st = f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks == nil || st.PreBatchHooks.Nodes[0] != fakeNodeB {
		t.Fatalf("expected the pre-batch hooks for %s, got phase %s (%s), state %+v", fakeNodeB, st.Phase, st.Message, st.PreBatchHooks)
	}
	if f.hc.calls != 3 {
		t.Fatalf("expected the health checks before batch 2's hooks, got %d calls", f.hc.calls)
	}
	if got := hookEnv(onePreBatchJob(t, f.cl), constants.PreBatchNodesEnv); got != fakeNodeB {
		t.Fatalf("expected %s=%s for batch 2, got %q", constants.PreBatchNodesEnv, fakeNodeB, got)
	}
}

func TestPreBatchHooks_HealthChecksGateEveryRetry(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))

	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	st := f.status(t)
	state := st.PreBatchHooks
	if st.Phase != tupprv1alpha1.JobPhasePreHook || state.Failed || state.FailingSince == nil ||
		state.RetryAt == nil || !state.RetryAt.Time.Equal(f.clock.t.Add(defaultPreBatchRetryInterval)) {
		t.Fatalf("expected a retry one interval out, got phase %s, state %+v", st.Phase, state)
	}
	if !strings.Contains(st.Message, "retrying in 30s") {
		t.Fatalf("expected a retry message, got %q", st.Message)
	}

	// Before retryAt: no checks, no new Job.
	f.reconcile(t)
	if f.hc.calls != 1 || len(listHookJobs(t, f.cl, hookPhasePreBatch)) != 0 {
		t.Fatalf("expected nothing to run before retryAt, got %d check calls", f.hc.calls)
	}

	// A failing check holds the retry back.
	f.clock.t = f.clock.t.Add(defaultPreBatchRetryInterval)
	f.hc.err = errors.New("node not ready")
	f.reconcile(t)
	st = f.status(t)
	if st.Phase != tupprv1alpha1.JobPhaseHealthChecking || len(listHookJobs(t, f.cl, hookPhasePreBatch)) != 0 {
		t.Fatalf("expected the retry held by the health checks, got phase %s", st.Phase)
	}
	if st.PreBatchHooks == nil || st.PreBatchHooks.FailingSince == nil {
		t.Fatalf("expected the failure streak kept while the checks fail, got %+v", st.PreBatchHooks)
	}

	f.hc.err = nil
	f.reconcile(t)
	markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	state = f.status(t).PreBatchHooks
	if state.Index != 1 || state.FailingSince != nil || state.RetryAt != nil {
		t.Fatalf("expected the hook done with the failure streak cleared, got %+v", state)
	}
}

func TestPreBatchHooks_FailurePastTimeoutRunsPostHooksThenFails(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Second},
	}
	f := newPreBatchFixture(t,
		withHooks(nil, []tupprv1alpha1.HookSpec{cephNoutHook("unset-noout", "unset")}),
		withPreBatchHooks(retry, preBatchHook(testHookDRBD)))

	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	f.clock.t = f.clock.t.Add(30 * time.Second)
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	// Past the deadline, the run fails without another attempt.
	f.clock.t = f.clock.t.Add(30 * time.Second)
	f.reconcile(t)

	st := f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePostHook || st.PreBatchHooks == nil || !st.PreBatchHooks.Failed {
		t.Fatalf("expected PostHook with the pre-batch failure recorded, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}
	if jobs := listHookJobs(t, f.cl, hookPhasePreBatch); len(jobs) != 0 {
		t.Fatalf("expected no attempt after the deadline, got %d pre-batch hook jobs", len(jobs))
	}

	f.reconcile(t)
	postJobs := listHookJobs(t, f.cl, hookPhasePost)
	if len(postJobs) != 1 {
		t.Fatalf("expected the post-hook to run as cleanup, got %d jobs", len(postJobs))
	}
	markJobSucceeded(t, f.cl, postJobs[0])
	f.reconcile(t)
	f.reconcile(t)

	st = f.status(t)
	if st.Phase != tupprv1alpha1.JobPhaseFailed {
		t.Fatalf("expected Failed after the post-hooks, got %s (%s)", st.Phase, st.Message)
	}
	if !strings.Contains(st.Message, "Pre-batch hook failed for node(s) "+fakeNodeA) {
		t.Fatalf("expected the failure message to name the batch, got %q", st.Message)
	}
	if jobs := listUpgradeJobs(t, f.cl); len(jobs) != 0 {
		t.Fatalf("expected no upgrade job after the pre-batch hook failed, got %d", len(jobs))
	}
}

func TestPreBatchHooks_RecordedFailureFinalizesFromAnyPhase(t *testing.T) {
	// A suspend landed between recording the failure and finalizing.
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD)),
		withPreBatchState(&tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA}, Failed: true}))

	f.reconcile(t)

	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhaseFailed {
		t.Fatalf("expected Failed, got %s (%s)", st.Phase, st.Message)
	}
	if jobs := listJobs(t, f.cl); len(jobs) != 0 {
		t.Fatalf("expected no job, got %d", len(jobs))
	}
}

// A hook result observed late keeps the Job's completion time, so it can't
// clear a batch more than preBatchHookValidity after the hook finished.
func TestPreBatchHooks_LateObservedResultKeepsJobCompletionTime(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)

	finished := f.clock.t.Add(-preBatchHookValidity - time.Minute)
	job.Status.CompletionTime = &metav1.Time{Time: finished}
	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	state := f.status(t).PreBatchHooks
	if state == nil || state.CompletedAt == nil || !state.CompletedAt.Time.Equal(finished) {
		t.Fatalf("expected CompletedAt %s from the job, got %+v", finished, state)
	}

	f.reconcile(t)
	st := f.status(t)
	if st.Phase == tupprv1alpha1.JobPhaseUpgrading {
		t.Fatalf("expected the stale result not to start the batch, got %s (%s)", st.Phase, st.Message)
	}
	if st.PreBatchHooks == nil || st.PreBatchHooks.Index != 0 || st.PreBatchHooks.CompletedAt != nil {
		t.Fatalf("expected the hooks restarted, got %+v", st.PreBatchHooks)
	}
	if f.hc.calls != 2 {
		t.Fatalf("expected the health checks before the re-run, got %d calls", f.hc.calls)
	}
}

// A failure observed late keeps the Job's failure time, so the retry
// timeout counts from when the hook failed, not from when it was noticed.
func TestPreBatchHooks_LateObservedFailureKeepsJobFailureTime(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Second},
	}
	tests := []struct {
		name      string
		failedAgo time.Duration
		wantFail  bool
	}{
		{name: "noticed past the timeout fails the run", failedAgo: 2 * time.Minute, wantFail: true},
		{name: "noticed within the timeout retries", failedAgo: 30 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t, withPreBatchHooks(retry, preBatchHook(testHookDRBD)))
			f.reconcile(t)
			job := onePreBatchJob(t, f.cl)

			failed := f.clock.t.Add(-tt.failedAgo)
			job.Status.Failed = 1
			job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{
				Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Time{Time: failed},
			})
			if err := f.cl.Status().Update(context.Background(), &job); err != nil {
				t.Fatalf("mark job failed: %v", err)
			}
			f.reconcile(t)

			state := f.status(t).PreBatchHooks
			if state == nil || state.FailingSince == nil || !state.FailingSince.Time.Equal(failed) {
				t.Fatalf("expected FailingSince %s from the job, got %+v", failed, state)
			}
			if state.Failed != tt.wantFail {
				t.Fatalf("expected Failed=%t, got %+v", tt.wantFail, state)
			}
		})
	}
}

func TestPreBatchHooks_RerunWhenResultDoesNotCoverBatch(t *testing.T) {
	now := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name  string
		state *tupprv1alpha1.PreBatchHookStatus
	}{
		{
			name:  "hooks ran for a different batch",
			state: &tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeB}, Index: 1, CompletedAt: &metav1.Time{Time: now}},
		},
		{
			name:  "hook result went stale",
			state: &tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA}, Index: 1, CompletedAt: &metav1.Time{Time: now.Add(-preBatchHookValidity)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()), withPreBatchState(tt.state))

			tu := getTalosUpgrade(t, f.cl, "tu")
			stale := f.r.buildHookJob(tu, preBatchHook(testHookDRBD), hookPhasePreBatch, 0)
			stale.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: tupprv1alpha1.GroupVersion.String(), Kind: "TalosUpgrade", Name: "tu", UID: tu.UID, Controller: ptr.To(true),
			}}
			stale.Status.Succeeded = 1
			if err := f.cl.Create(context.Background(), stale); err != nil {
				t.Fatalf("create stale hook job: %v", err)
			}

			f.reconcile(t)

			state := f.status(t).PreBatchHooks
			if state == nil || state.Index != 0 || state.CompletedAt != nil || len(state.Nodes) != 1 || state.Nodes[0] != fakeNodeA {
				t.Fatalf("expected the hooks restarted for [%s], got %+v", fakeNodeA, state)
			}
			if f.hc.calls != 1 {
				t.Fatalf("expected the health checks before the re-run, got %d calls", f.hc.calls)
			}
			if job := onePreBatchJob(t, f.cl); job.Name == stale.Name || job.Name != state.Job {
				t.Fatalf("expected the stale job replaced by the recorded one, got %s (stale %s, recorded %s)", job.Name, stale.Name, state.Job)
			}
			if jobs := listUpgradeJobs(t, f.cl); len(jobs) != 0 {
				t.Fatalf("expected no upgrade job, got %d", len(jobs))
			}
		})
	}
}

// BatchStarted is written before the drain and the upgrade Jobs, so a run
// interrupted there may start the batch on the hook result it still has. A
// stale result never starts it, whatever the batch already did to its nodes.
func TestPreBatchHooks_StartedBatch(t *testing.T) {
	now := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	stale := metav1.Time{Time: now.Add(-time.Hour)}
	fresh := metav1.Time{Time: now.Add(-time.Minute)}
	cordon := func(n *corev1.Node) { n.Spec.Unschedulable = true }
	label := func(n *corev1.Node) { n.Labels = map[string]string{constants.NodeUpgradingLabel: upgradingLabelValue} }
	tests := []struct {
		name        string
		phase       tupprv1alpha1.JobPhase
		batchNodes  []string
		completedAt metav1.Time
		tupprDrains bool
		completed   []string
		touch       map[string]func(*corev1.Node)
		wantNodes   []string // nodes the hooks run again for; nil if the batch starts
	}{
		{name: "fresh result still in PreHook starts", phase: tupprv1alpha1.JobPhasePreHook, batchNodes: []string{fakeNodeA}, completedAt: fresh},
		{name: "fresh result after leaving PreHook", phase: tupprv1alpha1.JobPhaseDraining, batchNodes: []string{fakeNodeA}, completedAt: fresh, wantNodes: []string{fakeNodeA}},
		{name: "stale result", phase: tupprv1alpha1.JobPhasePreHook, batchNodes: []string{fakeNodeA}, completedAt: stale, wantNodes: []string{fakeNodeA}},
		{
			name: "stale result on a drained node", phase: tupprv1alpha1.JobPhasePreHook, batchNodes: []string{fakeNodeA}, completedAt: stale, tupprDrains: true,
			touch: map[string]func(*corev1.Node){fakeNodeA: cordon}, wantNodes: []string{fakeNodeA},
		},
		{
			name: "stale result on a node with the upgrading label", phase: tupprv1alpha1.JobPhasePreHook, batchNodes: []string{fakeNodeA}, completedAt: stale,
			touch: map[string]func(*corev1.Node){fakeNodeA: label}, wantNodes: []string{fakeNodeA},
		},
		{
			name: "stale result on the node left over from a batch", phase: tupprv1alpha1.JobPhasePreHook, batchNodes: []string{fakeNodeA, fakeNodeB}, completedAt: stale,
			completed: []string{fakeNodeA}, wantNodes: []string{fakeNodeB},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t,
				withPreBatchHooks(nil, preBatchHook(testHookDRBD)),
				withHealthChecks(nodeCheck()),
				withPrePullDisabled, // a pre-pull would void the result by itself
				withPhase(tt.phase),
				withPreBatchState(&tupprv1alpha1.PreBatchHookStatus{Nodes: tt.batchNodes, Index: 1, CompletedAt: &tt.completedAt, BatchStarted: true}),
				withCompletedNodes(tt.completed...),
				func(tu *tupprv1alpha1.TalosUpgrade) {
					if tt.tupprDrains {
						tu.Spec.Drain = &tupprv1alpha1.DrainSpec{Enabled: true}
					}
				})
			for _, done := range tt.completed {
				f.tc.nodeVersions[map[string]string{fakeNodeA: testNodeIP1, fakeNodeB: testNodeIP2}[done]] = fakeTalosVersion
			}
			for name, touch := range tt.touch {
				f.updateNode(t, name, touch)
			}

			f.reconcile(t)

			st := f.status(t)
			if tt.wantNodes == nil {
				if st.Phase != tupprv1alpha1.JobPhaseUpgrading || f.hc.calls != 0 || len(listHookJobs(t, f.cl, hookPhasePreBatch)) != 0 {
					t.Fatalf("expected the batch to start without checks or hooks, got %s (%s), %d check calls", st.Phase, st.Message, f.hc.calls)
				}
				return
			}
			if st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks == nil || st.PreBatchHooks.CompletedAt != nil || f.hc.calls != 1 {
				t.Fatalf("expected the checks and hooks to run again, got phase %s, state %+v, %d check calls", st.Phase, st.PreBatchHooks, f.hc.calls)
			}
			if got, want := hookEnv(onePreBatchJob(t, f.cl), constants.PreBatchNodesEnv), strings.Join(tt.wantNodes, ","); got != want {
				t.Fatalf("expected the hook to run for %s, got %q", want, got)
			}
			if jobs := listUpgradeJobs(t, f.cl); len(jobs) != 0 {
				t.Fatalf("expected no upgrade job on the old result, got %d", len(jobs))
			}
		})
	}
}

// With more pending nodes than the parallelism, the leftover node of a
// half-started batch isn't regrouped with a new node: the started batch [a, b]
// lost b's upgrade Job create, a finished, and the next pending pair is [b, c].
// The hooks run again for b, and b then starts alone on their result.
func TestPreBatchHooks_HalfStartedBatchResumesAlone(t *testing.T) {
	stale := metav1.Time{Time: time.Date(2026, 10, 31, 11, 0, 0, 0, time.UTC)}
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD)),
		withHealthChecks(nodeCheck()),
		withParallelism(2),
		withPhase(tupprv1alpha1.JobPhasePending),
		withPreBatchState(&tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA, fakeNodeB}, Index: 1, CompletedAt: &stale, BatchStarted: true}),
		withCompletedNodes(fakeNodeA))
	f.tc.nodeVersions[testNodeIP1] = fakeTalosVersion
	f.tc.nodeVersions[testNodeIP3] = testV110Talos
	f.tc.installImages[testNodeIP3] = testFactoryInstaller
	if err := f.cl.Create(context.Background(), newNode(fakeNodeC, testNodeIP3)); err != nil {
		t.Fatalf("create node-c: %v", err)
	}

	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)
	if got := hookEnv(job, constants.PreBatchNodesEnv); got != fakeNodeB || f.hc.calls != 1 {
		t.Fatalf("expected the checks and hook to run again for %s, got %q, %d check calls", fakeNodeB, got, f.hc.calls)
	}
	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	f.reconcile(t)

	jobs := listUpgradeJobs(t, f.cl)
	if len(jobs) != 1 || jobs[0].Labels[targetNodeLabelKey] != fakeNodeB {
		t.Fatalf("expected %s to start alone, got %d upgrade jobs, status %+v", fakeNodeB, len(jobs), f.status(t))
	}
}

// completeHook runs the single pre-batch hook of the next batch to success and
// returns its Job, leaving the batch to start on the next reconcile.
func (f *preBatchFixture) completeHook(t *testing.T) batchv1.Job {
	t.Helper()
	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)
	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks == nil || st.PreBatchHooks.CompletedAt == nil {
		t.Fatalf("expected the hook complete in PreHook, got phase %s (%s), state %+v", st.Phase, st.Message, st.PreBatchHooks)
	}
	return job
}

// expectRerun reconciles once and checks that it runs the health checks and
// the hook again instead of starting the batch on old's result, then lets the
// new result start the batch.
func (f *preBatchFixture) expectRerun(t *testing.T, old batchv1.Job) {
	t.Helper()
	checks := f.hc.calls
	f.reconcile(t)
	if jobs := listUpgradeJobs(t, f.cl); len(jobs) != 0 {
		t.Fatalf("expected no upgrade job on the old result, got %d", len(jobs))
	}
	if f.hc.calls != checks+1 {
		t.Fatalf("expected the health checks before the re-run, got %d more calls", f.hc.calls-checks)
	}
	job := onePreBatchJob(t, f.cl)
	if job.Name == old.Name {
		t.Fatalf("expected a new hook job, got %s again", job.Name)
	}
	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	f.reconcile(t)
	if jobs := listUpgradeJobs(t, f.cl); len(jobs) != 1 {
		t.Fatalf("expected the new result to start the batch, got %d upgrade jobs, status %+v", len(jobs), f.status(t))
	}
}

// Whatever parks the run between the hooks' success and the batch start voids
// the result, however short the park: the clock doesn't move here.
func TestPreBatchHooks_ParkVoidsResult(t *testing.T) {
	tests := []struct {
		name      string
		park      func(*testing.T, *preBatchFixture)
		unpark    func(*testing.T, *preBatchFixture)
		wantPhase tupprv1alpha1.JobPhase
	}{
		{
			name: "unreachable node",
			park: func(_ *testing.T, f *preBatchFixture) {
				f.tc.nodeVersionErrs = map[string]error{testNodeIP2: errors.New("dial tcp: i/o timeout")}
			},
			unpark:    func(_ *testing.T, f *preBatchFixture) { f.tc.nodeVersionErrs = nil },
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
		{
			name: "cluster health",
			park: func(_ *testing.T, f *preBatchFixture) {
				f.tc.machineReadyErrs = map[string]error{testNodeIP2: errors.New("booting")}
			},
			unpark:    func(_ *testing.T, f *preBatchFixture) { f.tc.machineReadyErrs = nil },
			wantPhase: tupprv1alpha1.JobPhaseHealthChecking,
		},
		{
			name: "control-plane slot",
			park: func(t *testing.T, f *preBatchFixture) {
				for _, name := range []string{fakeNodeA, fakeNodeB} {
					f.updateNode(t, name, func(n *corev1.Node) { n.Labels = map[string]string{controlPlaneLabel: ""} })
				}
				f.updateNode(t, fakeNodeB, func(n *corev1.Node) { n.Labels[constants.NodeUpgradingLabel] = upgradingLabelValue })
			},
			unpark: func(t *testing.T, f *preBatchFixture) {
				f.updateNode(t, fakeNodeB, func(n *corev1.Node) { delete(n.Labels, constants.NodeUpgradingLabel) })
			},
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
		{
			name:      "closed maintenance window",
			park:      func(t *testing.T, f *preBatchFixture) { f.closeWindow(t) },
			unpark:    func(t *testing.T, f *preBatchFixture) { f.setMaintenance(t, nil) },
			wantPhase: tupprv1alpha1.JobPhaseMaintenanceWindow,
		},
		{
			name: "failed pre-pull",
			park: func(t *testing.T, f *preBatchFixture) {
				f.forgetPrePulls(t)
				f.tc.pullErr = errors.New("registry down")
			},
			unpark:    func(_ *testing.T, f *preBatchFixture) { f.tc.pullErr = nil },
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
		{
			name: "unavailable image",
			park: func(_ *testing.T, f *preBatchFixture) {
				f.r.ImageChecker = &mockImageChecker{err: errors.New("registry down")}
			},
			unpark:    func(_ *testing.T, f *preBatchFixture) { f.r.ImageChecker = &mockImageChecker{} },
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
		{
			name: "failed upgrade Job create",
			park: func(_ *testing.T, f *preBatchFixture) {
				f.r.Client = interceptor.NewClient(f.cl.(client.WithWatch), interceptor.Funcs{
					Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
						return errors.New("apiserver unavailable")
					},
				})
			},
			unpark:    func(_ *testing.T, f *preBatchFixture) { f.r.Client = f.cl },
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
		{
			name:      "suspend",
			park:      func(t *testing.T, f *preBatchFixture) { f.setSuspend(t, true) },
			unpark:    func(t *testing.T, f *preBatchFixture) { f.setSuspend(t, false) },
			wantPhase: tupprv1alpha1.JobPhasePending,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
			old := f.completeHook(t)

			tt.park(t, f)
			f.reconcile(t)
			if st := f.status(t); st.Phase != tt.wantPhase || len(listUpgradeJobs(t, f.cl)) != 0 {
				t.Fatalf("expected the run parked in %s, got %s (%s)", tt.wantPhase, st.Phase, st.Message)
			}

			tt.unpark(t, f)
			f.expectRerun(t, old)
		})
	}
}

// A pre-pull that succeeds goes on to the batch in the same pass, but it can
// take minutes and other plans may run meanwhile.
func TestPreBatchHooks_PrePullVoidsResult(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
	old := f.completeHook(t)

	f.forgetPrePulls(t)
	f.expectRerun(t, old)
}

// Health checks run between two hooks. If they park the run there, the hooks
// that had succeeded run again too.
func TestPreBatchHooks_HealthCheckParkVoidsEarlierHooks(t *testing.T) {
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD), preBatchHook(testHookPrimary)),
		withHealthChecks(nodeCheck()))
	f.reconcile(t)
	markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	f.hc.err = errors.New("node not ready")
	f.reconcile(t)
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhaseHealthChecking || st.PreBatchHooks.Index != 1 {
		t.Fatalf("expected the health checks to hold the second hook, got %s, state %+v", st.Phase, st.PreBatchHooks)
	}

	f.hc.err = nil
	f.reconcile(t)
	if got := onePreBatchJob(t, f.cl).Labels[hookNameLabel]; got != testHookDRBD {
		t.Fatalf("expected the hooks to start over from %s, got %s", testHookDRBD, got)
	}
}

// Starting over because the second hook's retry was parked doesn't restart the
// retry timeout.
func TestPreBatchHooks_StartingOverKeepsFirstFailureTime(t *testing.T) {
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD), preBatchHook(testHookPrimary)),
		withHealthChecks(nodeCheck()))
	f.reconcile(t)
	markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	first := f.clock.t

	f.clock.t = f.clock.t.Add(defaultPreBatchRetryInterval)
	f.hc.err = errors.New("node not ready")
	f.reconcile(t)
	f.hc.err = nil
	f.reconcile(t)

	state := f.status(t).PreBatchHooks
	if state == nil || state.Index != 0 || state.FailingSince == nil || !state.FailingSince.Time.Equal(first) {
		t.Fatalf("expected the hooks started over, failing since %s, got %+v", first, state)
	}
}

// An undisturbed run stays in PreHook from the last hook to the batch start,
// so every hook runs exactly once for each batch.
func TestPreBatchHooks_UndisturbedRunRunsEachHookOncePerBatch(t *testing.T) {
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD), preBatchHook(testHookPrimary)),
		withHealthChecks(nodeCheck()))
	runs := map[string]int{}
	f.r.APIReader = f.cl
	f.r.Client = interceptor.NewClient(f.cl.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if job, ok := obj.(*batchv1.Job); ok && job.Labels[hookPhaseLabel] == hookPhasePreBatch {
				runs[job.Labels[hookNameLabel]+" "+hookEnv(*job, constants.PreBatchNodesEnv)]++
			}
			return c.Create(ctx, obj, opts...)
		},
	})

	nodeIPs := map[string]string{fakeNodeA: testNodeIP1, fakeNodeB: testNodeIP2}
	for range 40 {
		f.clock.t = f.clock.t.Add(10 * time.Second)
		f.reconcile(t)
		if f.status(t).Phase == tupprv1alpha1.JobPhaseCompleted {
			break
		}
		for _, job := range listJobs(t, f.cl) {
			if job.Status.Succeeded > 0 {
				continue
			}
			if ip, ok := nodeIPs[job.Labels[targetNodeLabelKey]]; ok {
				f.tc.nodeVersions[ip] = fakeTalosVersion
			}
			markJobSucceeded(t, f.cl, job)
		}
	}

	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhaseCompleted {
		t.Fatalf("expected the run to complete, got %s (%s)", st.Phase, st.Message)
	}
	want := map[string]int{
		testHookDRBD + " " + fakeNodeA:    1,
		testHookPrimary + " " + fakeNodeA: 1,
		testHookDRBD + " " + fakeNodeB:    1,
		testHookPrimary + " " + fakeNodeB: 1,
	}
	if !maps.Equal(runs, want) {
		t.Fatalf("expected each hook once per batch, got %v", runs)
	}
}

// While a run is suspended another plan may take the turn, so the resumed run
// waits for it with its hook state kept, whatever that state is.
func TestPreBatchHooks_ResumeWaitsForOtherPlan(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{Timeout: &metav1.Duration{Duration: time.Minute}}
	failing := func(f *preBatchFixture, t *testing.T) {
		markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
		f.reconcile(t)
	}
	tests := []struct {
		name     string
		before   func(*preBatchFixture, *testing.T) // before the suspend
		during   func(*preBatchFixture, *testing.T) // while suspended
		wantFail bool                               // the run fails once it has the turn
	}{
		{
			name:   "hook succeeded",
			during: func(f *preBatchFixture, t *testing.T) { markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl)) },
		},
		{
			name:   "hook failed",
			during: func(f *preBatchFixture, t *testing.T) { markJobFailed(t, f.cl, onePreBatchJob(t, f.cl)) },
		},
		{
			name:     "retry deadline passed",
			before:   failing,
			during:   func(f *preBatchFixture, _ *testing.T) { f.clock.t = f.clock.t.Add(2 * time.Minute) },
			wantFail: true,
		},
		{
			name: "failure recorded",
			during: func(f *preBatchFixture, t *testing.T) {
				tu := getTalosUpgrade(t, f.cl, "tu")
				tu.Status.PreBatchHooks.Job = ""
				tu.Status.PreBatchHooks.Failed = true
				if err := f.cl.Status().Update(context.Background(), tu); err != nil {
					t.Fatalf("record failure: %v", err)
				}
			},
			wantFail: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t,
				withHooks(nil, []tupprv1alpha1.HookSpec{cephNoutHook("unset-noout", "unset")}),
				withPreBatchHooks(retry, preBatchHook(testHookDRBD)))
			f.reconcile(t)
			if tt.before != nil {
				tt.before(f, t)
			}
			f.setSuspend(t, true)
			f.reconcile(t)
			tt.during(f, t)

			other := newTalosUpgrade("other", withFinalizer, withPhase(tupprv1alpha1.JobPhaseUpgrading))
			if err := f.cl.Create(context.Background(), other); err != nil {
				t.Fatalf("create other plan: %v", err)
			}
			f.setSuspend(t, false)
			state, jobs := f.status(t).PreBatchHooks, len(listJobs(t, f.cl))
			for range 2 {
				f.reconcile(t)
				st := f.status(t)
				if st.Phase != tupprv1alpha1.JobPhasePending || !strings.Contains(st.Message, "TalosUpgrade plan 'other'") {
					t.Fatalf("expected the run to wait for the other plan, got %s (%s)", st.Phase, st.Message)
				}
				if !equality.Semantic.DeepEqual(st.PreBatchHooks, state) || len(listJobs(t, f.cl)) != jobs {
					t.Fatalf("expected the hook state and jobs kept while waiting, got %+v, want %+v", st.PreBatchHooks, state)
				}
			}

			if err := f.cl.Delete(context.Background(), other); err != nil {
				t.Fatalf("delete other plan: %v", err)
			}
			if err := f.cl.Get(context.Background(), client.ObjectKeyFromObject(other), other); err == nil {
				other.Finalizers = nil
				if err := f.cl.Update(context.Background(), other); err != nil {
					t.Fatalf("release other plan: %v", err)
				}
			}
			f.reconcile(t)
			st := f.status(t)
			if gotFail := st.Phase == tupprv1alpha1.JobPhasePostHook; gotFail != tt.wantFail || !st.Phase.IsActive() {
				t.Fatalf("expected the run to take the turn (failing: %t), got %s (%s)", tt.wantFail, st.Phase, st.Message)
			}
		})
	}
}

// A hook that finished while the run was suspended: its success says nothing
// about now, its failure still counts from when it failed.
func TestPreBatchHooks_HookFinishedDuringSuspend(t *testing.T) {
	t.Run("success runs again", func(t *testing.T) {
		f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
		f.reconcile(t)
		old := onePreBatchJob(t, f.cl)
		f.setSuspend(t, true)
		f.reconcile(t)
		markJobSucceeded(t, f.cl, old)
		f.setSuspend(t, false)

		f.reconcile(t)
		if st := f.status(t); st.PreBatchHooks != nil || len(listJobs(t, f.cl)) != 0 {
			t.Fatalf("expected the result and its job discarded, got %+v", st.PreBatchHooks)
		}
		f.expectRerun(t, old)
	})

	t.Run("failure keeps the first failure time", func(t *testing.T) {
		f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)))
		f.reconcile(t)
		markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
		f.reconcile(t)
		first := f.clock.t
		f.clock.t = f.clock.t.Add(defaultPreBatchRetryInterval)
		f.reconcile(t)
		job := onePreBatchJob(t, f.cl)
		f.setSuspend(t, true)
		f.reconcile(t)
		markJobFailed(t, f.cl, job)
		f.clock.t = f.clock.t.Add(time.Minute)
		f.setSuspend(t, false)

		f.reconcile(t)
		st := f.status(t)
		if state := st.PreBatchHooks; st.Phase != tupprv1alpha1.JobPhasePreHook || state == nil || state.FailingSince == nil || !state.FailingSince.Time.Equal(first) || state.RetryAt == nil {
			t.Fatalf("expected a retry failing since %s, got %s, state %+v", first, st.Phase, state)
		}
	})
}

// A suspend while the second hook runs voids the first one's success, so the
// hooks start over once the running Job is done, however it ends.
func TestPreBatchHooks_SuspendDuringSecondHookStartsOver(t *testing.T) {
	for name, finish := range map[string]func(*testing.T, client.Client, batchv1.Job){
		"second hook succeeds": markJobSucceeded,
		"second hook fails":    markJobFailed,
	} {
		for _, finishedBeforeResume := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, finished before resume %t", name, finishedBeforeResume), func(t *testing.T) {
				f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD), preBatchHook(testHookPrimary)))
				f.reconcile(t)
				markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
				f.reconcile(t)
				f.reconcile(t)
				second := onePreBatchJob(t, f.cl)
				f.setSuspend(t, true)
				f.reconcile(t)
				if finishedBeforeResume {
					finish(t, f.cl, second)
				}
				f.setSuspend(t, false)

				if !finishedBeforeResume {
					for range 2 {
						f.reconcile(t)
						if st := f.status(t); !st.Phase.IsActive() || onePreBatchJob(t, f.cl).Name != second.Name {
							t.Fatalf("expected the running hook kept with the turn held, got %s (%s)", st.Phase, st.Message)
						}
					}
					finish(t, f.cl, second)
				}
				f.reconcile(t)
				f.clock.t = f.clock.t.Add(defaultPreBatchRetryInterval)
				f.reconcile(t)
				if got := onePreBatchJob(t, f.cl).Labels[hookNameLabel]; got != testHookDRBD {
					t.Fatalf("expected the hooks to start over from %s, got %s", testHookDRBD, got)
				}
			})
		}
	}
}

// Deleting a hook Job can wake the controller before its cache has the status
// written with it. It must wait for the cache instead of acting on the old
// status.
func TestPreBatchHooks_StaleCacheWaits(t *testing.T) {
	tests := []struct {
		name string
		// advance moves the live status on from the one the cache keeps.
		advance func(*preBatchFixture, *testing.T)
	}{
		{
			name: "hook succeeded",
			advance: func(f *preBatchFixture, t *testing.T) {
				markJobSucceeded(t, f.cl, onePreBatchJob(t, f.cl))
				f.reconcile(t)
			},
		},
		{
			name: "hook failed",
			advance: func(f *preBatchFixture, t *testing.T) {
				markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
				f.reconcile(t)
			},
		},
		{
			name: "run left PreHook",
			advance: func(f *preBatchFixture, t *testing.T) {
				tu := getTalosUpgrade(t, f.cl, "tu")
				tu.Status.Phase = tupprv1alpha1.JobPhaseHealthChecking
				if err := f.cl.Status().Update(context.Background(), tu); err != nil {
					t.Fatalf("update status: %v", err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
			f.reconcile(t)
			cached := getTalosUpgrade(t, f.cl, "tu")
			tt.advance(f, t)

			f.r.APIReader = f.cl
			f.r.Client = interceptor.NewClient(f.cl.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if tu, ok := obj.(*tupprv1alpha1.TalosUpgrade); ok {
						cached.DeepCopyInto(tu)
						return nil
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			live, jobs, checks := f.status(t), len(listJobs(t, f.cl)), f.hc.calls

			if result := reconcileTalos(t, f.r, "tu"); result.RequeueAfter != time.Second {
				t.Fatalf("expected a retry in 1s, got %v", result.RequeueAfter)
			}
			if st := f.status(t); !equality.Semantic.DeepEqual(st, live) {
				t.Fatalf("expected the live status untouched, got %+v, want %+v", st, live)
			}
			if got := len(listJobs(t, f.cl)); got != jobs || f.hc.calls != checks {
				t.Fatalf("expected no job or health check, got %d jobs (had %d), %d check calls (had %d)", got, jobs, f.hc.calls, checks)
			}
		})
	}
}

// The deadline also passes while the run waits on failing health checks; the
// run then fails without another attempt once the checks pass.
func TestPreBatchHooks_DeadlinePassesDuringHealthChecks(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Second},
	}
	f := newPreBatchFixture(t, withPreBatchHooks(retry, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	f.clock.t = f.clock.t.Add(30 * time.Second)
	f.hc.err = errors.New("node not ready")
	f.reconcile(t)
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhaseHealthChecking {
		t.Fatalf("expected the retry held by the health checks, got %s", st.Phase)
	}

	f.clock.t = f.clock.t.Add(time.Minute)
	f.hc.err = nil
	f.reconcile(t)
	st := f.status(t)
	if st.PreBatchHooks == nil || !st.PreBatchHooks.Failed || len(listHookJobs(t, f.cl, hookPhasePreBatch)) != 0 {
		t.Fatalf("expected the run to fail without another attempt, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}
}

// slowHealthChecker passes after moving the clock on, like checks that take a
// while against a slow apiserver.
type slowHealthChecker struct {
	clock *fixedClock
	takes time.Duration
}

func (c *slowHealthChecker) CheckHealth(context.Context, []tupprv1alpha1.HealthCheckSpec) error {
	c.clock.t = c.clock.t.Add(c.takes)
	return nil
}

// Health checks that cross the deadline mid-pass don't let one more attempt
// start.
func TestPreBatchHooks_DeadlinePassesWithinHealthChecks(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Second},
	}
	f := newPreBatchFixture(t, withPreBatchHooks(retry, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	f.clock.t = f.clock.t.Add(50 * time.Second)
	f.r.HealthChecker = &slowHealthChecker{clock: f.clock, takes: 20 * time.Second}
	f.reconcile(t)

	st := f.status(t)
	if st.PreBatchHooks == nil || !st.PreBatchHooks.Failed || len(listHookJobs(t, f.cl, hookPhasePreBatch)) != 0 {
		t.Fatalf("expected the run to fail without another attempt, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}
}

// A hook Job the cache hasn't caught up with yet is confirmed against the API
// server, so the run neither re-runs the health checks nor leaves PreHook.
func TestPreBatchHooks_JobMissingFromCacheIsStillObserved(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withHealthChecks(nodeCheck()))
	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)

	missedOnce := false
	f.r.APIReader = f.cl
	f.r.Client = interceptor.NewClient(f.cl.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isJob := obj.(*batchv1.Job); isJob && key.Name == job.Name && !missedOnce {
				missedOnce = true
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	f.reconcile(t)

	if !missedOnce {
		t.Fatal("expected the cache miss to be exercised")
	}
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks.Job != job.Name || f.hc.calls != 1 {
		t.Fatalf("expected the running hook observed, got phase %s, state %+v, %d check calls", st.Phase, st.PreBatchHooks, f.hc.calls)
	}
}

// A running hook keeps the run in PreHook, an active phase that holds other
// plans back, even when the maintenance window closes while it runs.
func TestPreBatchHooks_RunningHookOutlivesClosedWindow(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)))
	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)

	f.closeWindow(t)

	f.reconcile(t)
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks.Job != job.Name {
		t.Fatalf("expected the running hook to keep the run in PreHook, got phase %s (%s), state %+v", st.Phase, st.Message, st.PreBatchHooks)
	}

	markJobSucceeded(t, f.cl, job)
	f.reconcile(t)
	if state := f.status(t).PreBatchHooks; state.Index != 1 || state.CompletedAt == nil {
		t.Fatalf("expected the hook's outcome recorded, got %+v", state)
	}
}

// A failing hook's deadline holds while a closed maintenance window holds
// the run: it wakes at the deadline and fails through the post-hooks.
func TestPreBatchHooks_DeadlinePassesWhileWindowClosed(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Second},
	}
	f := newPreBatchFixture(t,
		withHooks(nil, []tupprv1alpha1.HookSpec{cephNoutHook("unset-noout", "unset")}),
		withPreBatchHooks(retry, preBatchHook(testHookDRBD)))
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)
	f.closeWindow(t)

	f.clock.t = f.clock.t.Add(20 * time.Second)
	result := reconcileTalos(t, f.r, "tu")
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhaseMaintenanceWindow {
		t.Fatalf("expected the closed window to hold the run, got %s (%s)", st.Phase, st.Message)
	}
	if result.RequeueAfter != 40*time.Second {
		t.Fatalf("expected to wake at the deadline in 40s, got %v", result.RequeueAfter)
	}

	f.clock.t = f.clock.t.Add(40 * time.Second)
	f.reconcile(t)
	st := f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePostHook || st.PreBatchHooks == nil || !st.PreBatchHooks.Failed {
		t.Fatalf("expected PostHook with the pre-batch failure recorded, got phase %s (%s), state %+v", st.Phase, st.Message, st.PreBatchHooks)
	}
	if jobs := listHookJobs(t, f.cl, hookPhasePreBatch); len(jobs) != 0 {
		t.Fatalf("expected no attempt after the deadline, got %d pre-batch hook jobs", len(jobs))
	}
}

// After a failure the run wakes at the retry deadline even when the retry
// interval is longer, and fails then.
func TestPreBatchHooks_WaitingRetryWakesAtDeadline(t *testing.T) {
	retry := &tupprv1alpha1.HookRetrySpec{
		Timeout:  &metav1.Duration{Duration: time.Minute},
		Interval: &metav1.Duration{Duration: 10 * time.Minute},
	}
	f := newPreBatchFixture(t, withPreBatchHooks(retry, preBatchHook(testHookDRBD)))
	f.reconcile(t)
	markJobFailed(t, f.cl, onePreBatchJob(t, f.cl))
	f.reconcile(t)

	f.clock.t = f.clock.t.Add(20 * time.Second)
	if result := reconcileTalos(t, f.r, "tu"); result.RequeueAfter != 40*time.Second {
		t.Fatalf("expected to wake at the deadline in 40s, got %v", result.RequeueAfter)
	}
}

func TestPreBatchHooks_OnlyRecordedJobCounts(t *testing.T) {
	const recorded = "tu-pre-batch-hook-recorded"
	f := newPreBatchFixture(t,
		withPreBatchHooks(nil, preBatchHook(testHookDRBD)),
		withHealthChecks(nodeCheck()),
		withPhase(tupprv1alpha1.JobPhasePreHook),
		withPreBatchState(&tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA}, Job: recorded}))

	// A succeeded Job for the same hook index that isn't the recorded one.
	tu := getTalosUpgrade(t, f.cl, "tu")
	other := f.r.buildHookJob(tu, preBatchHook(testHookDRBD), hookPhasePreBatch, 0)
	other.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: tupprv1alpha1.GroupVersion.String(), Kind: "TalosUpgrade", Name: "tu", UID: tu.UID, Controller: ptr.To(true),
	}}
	other.Status.Succeeded = 1
	if err := f.cl.Create(context.Background(), other); err != nil {
		t.Fatalf("create other hook job: %v", err)
	}

	// The recorded Job is missing (its create failed, or it was deleted
	// before its outcome was recorded). It must pass fresh health checks
	// before it runs again under that name.
	f.hc.err = errors.New("node not ready")
	f.reconcile(t)
	var job batchv1.Job
	if err := f.cl.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: recorded}, &job); err == nil {
		t.Fatal("expected no hook job while the health checks fail")
	}

	f.hc.err = nil
	f.reconcile(t)
	if state := f.status(t).PreBatchHooks; state.Index != 0 || state.Job != recorded {
		t.Fatalf("expected the hook still pending on %s, got %+v", recorded, state)
	}
	if f.hc.calls != 2 {
		t.Fatalf("expected the health checks before each attempt to re-create the job, got %d calls", f.hc.calls)
	}
	if err := f.cl.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: recorded}, &job); err != nil {
		t.Fatalf("expected the recorded hook job re-created: %v", err)
	}
	if got := hookEnv(job, constants.PreBatchNodesEnv); got != fakeNodeA {
		t.Fatalf("expected %s=%s on the re-created job, got %q", constants.PreBatchNodesEnv, fakeNodeA, got)
	}
}

func TestPreBatchHooks_SuspendKeepsRunningHook(t *testing.T) {
	f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)))
	f.reconcile(t)
	job := onePreBatchJob(t, f.cl)

	f.setSuspend(t, true)
	f.reconcile(t)
	if st := f.status(t); st.Phase != tupprv1alpha1.JobPhasePending || st.PreBatchHooks == nil || st.PreBatchHooks.Job != job.Name {
		t.Fatalf("expected Pending with the hook state kept, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}

	f.setSuspend(t, false)
	f.reconcile(t)
	st := f.status(t)
	if st.Phase != tupprv1alpha1.JobPhasePreHook || st.PreBatchHooks.Job != job.Name {
		t.Fatalf("expected the same hook job resumed in PreHook, got phase %s, state %+v", st.Phase, st.PreBatchHooks)
	}
	if jobs := listHookJobs(t, f.cl, hookPhasePreBatch); len(jobs) != 1 || jobs[0].Name != job.Name {
		t.Fatalf("expected the running hook job kept, got %d jobs", len(jobs))
	}
}

func TestPreBatchHooks_RunResetsClearState(t *testing.T) {
	state := &tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA}, Index: 1, Failed: true}
	tests := []struct {
		name string
		opt  func(*tupprv1alpha1.TalosUpgrade)
	}{
		{
			name: "reset annotation",
			opt: func(tu *tupprv1alpha1.TalosUpgrade) {
				tu.Annotations = map[string]string{constants.ResetAnnotation: testResetValue}
			},
		},
		{
			name: "spec change",
			opt: func(tu *tupprv1alpha1.TalosUpgrade) {
				tu.Generation = 2
				tu.Status.ObservedGeneration = 1
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPreBatchFixture(t, withPreBatchHooks(nil, preBatchHook(testHookDRBD)), withPreBatchState(state.DeepCopy()), tt.opt)

			f.reconcile(t)

			if st := f.status(t); st.PreBatchHooks != nil {
				t.Fatalf("expected the pre-batch state cleared, got %+v", st.PreBatchHooks)
			}
		})
	}
}

func TestPreBatchHooks_UpgradeJobIsNotRetried(t *testing.T) {
	timeout := 30 * time.Minute
	tests := []struct {
		name         string
		hooks        *tupprv1alpha1.HooksSpec
		wantBackoff  int32
		wantDeadline int64
	}{
		{"pre-batch hooks", &tupprv1alpha1.HooksSpec{PreBatch: []tupprv1alpha1.HookSpec{preBatchHook(testHookDRBD)}}, 0, 1800 + 600},
		{"pre-hooks only", &tupprv1alpha1.HooksSpec{Pre: []tupprv1alpha1.HookSpec{preBatchHook(testHookDRBD)}}, 2, 3*1800 + 600},
		{"no hooks", nil, 2, 3*1800 + 600},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := newTestScheme()
			tu := newTalosUpgrade("tu")
			tu.Spec.Hooks = tt.hooks
			tu.Spec.Policy.Timeout = &metav1.Duration{Duration: timeout}
			cl := fake.NewClientBuilder().WithScheme(scheme).
				WithObjects(newNode(fakeNodeA, testNodeIP1), newNode(fakeNodeB, testNodeIP2)).Build()
			r := newTalosReconciler(cl, scheme, &mockTalosClient{}, &mockHealthChecker{})

			job := r.buildJob(context.Background(), tu, fakeNodeA, testNodeIP1, testNodeIP1, testFactoryInstaller)

			if got := *job.Spec.BackoffLimit; got != tt.wantBackoff {
				t.Errorf("backoffLimit = %d, want %d", got, tt.wantBackoff)
			}
			if got := *job.Spec.ActiveDeadlineSeconds; got != tt.wantDeadline {
				t.Errorf("activeDeadlineSeconds = %d, want %d", got, tt.wantDeadline)
			}
		})
	}
}

func TestBuildHookJob_PreBatchNodesEnv(t *testing.T) {
	scheme := newTestScheme()
	r := newTalosReconciler(fake.NewClientBuilder().WithScheme(scheme).Build(), scheme, &mockTalosClient{}, &mockHealthChecker{})
	tu := newTalosUpgrade("tu", withPreBatchState(&tupprv1alpha1.PreBatchHookStatus{Nodes: []string{fakeNodeA, fakeNodeB}}))
	hook := preBatchHook(testHookDRBD)
	hook.Env = []corev1.EnvVar{{Name: "LINSTOR_URL", Value: "http://linstor"}}

	job := r.buildHookJob(tu, hook, hookPhasePreBatch, 0)

	if got := hookEnv(*job, constants.PreBatchNodesEnv); got != fakeNodeA+","+fakeNodeB {
		t.Fatalf("expected %s=%s,%s, got %q", constants.PreBatchNodesEnv, fakeNodeA, fakeNodeB, got)
	}
	if got := hookEnv(*job, "LINSTOR_URL"); got != "http://linstor" {
		t.Fatalf("expected the hook's own env kept, got %q", got)
	}
	if len(hook.Env) != 1 {
		t.Fatalf("expected the spec's env left untouched, got %v", hook.Env)
	}
	if got := hookEnv(*r.buildHookJob(tu, hook, hookPhasePre, 0), constants.PreBatchNodesEnv); got != "" {
		t.Fatalf("expected no %s on a pre-hook, got %q", constants.PreBatchNodesEnv, got)
	}
}
