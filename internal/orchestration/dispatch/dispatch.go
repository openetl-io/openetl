package dispatch

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/encoding/protojson"

	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/internal/heal"
	"github.com/openetl-io/openetl/internal/orchestration/contract"
	"github.com/openetl-io/openetl/internal/orchestration/sizing"
	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/platform/ints"
	"github.com/openetl-io/openetl/internal/platform/resources"
	"github.com/openetl-io/openetl/internal/store"
	"github.com/openetl-io/openetl/internal/store/db"
	"github.com/openetl-io/openetl/internal/store/stored"
)

// Waker tells a workflow that work it sent has finished. It returns nil if
// the workflow is gone.
type Waker interface {
	Wake(ctx context.Context, workflowID, workID string) error
}

// Options are the dispatcher's timings; zero means production's.
type Options struct {
	// How long a runner's report counts for placing work on it. Zero: 30 s.
	ReportLapse time.Duration
	// How long a runner has to start an attempt placed on it, and a pod
	// launcher to take one. Zero: 30 s.
	StartTimeout time.Duration
	// How long a pod launcher's pod has to start an attempt from when the
	// launcher takes it, a new node's start-up included. Zero: 5 minutes.
	PodStartTimeout time.Duration
	// How long a request waits before it reserves a runner, or fails if none
	// could take it. Zero: DefaultReserveAfter.
	ReserveAfter time.Duration
	// How often Run looks at leases, placements and wakes. Zero: 1 s.
	Every time.Duration
	// How long a poll waits for work. Zero: 20 s.
	PollWait time.Duration
	// How long finished attempts are kept, and light operations, whose results
	// a workflow has by then. Zero: a day, and 10 minutes.
	History, LightHistory time.Duration
}

// Dispatcher is the control plane's side of dispatch.
type Dispatcher struct {
	Store   *store.Store
	Waker   Waker
	Options Options
	Logger  *slog.Logger

	hub      hub
	stopOnce sync.Once
	stopped  chan struct{}
	initOnce sync.Once
}

func (d *Dispatcher) init() {
	d.initOnce.Do(func() { d.stopped = make(chan struct{}) })
}

func (d *Dispatcher) log() *slog.Logger {
	if d.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return d.Logger
}

func (d *Dispatcher) lapse() time.Duration {
	return cmp.Or(d.Options.ReportLapse, 30*time.Second)
}

func (d *Dispatcher) reserveAfter() time.Duration {
	return cmp.Or(d.Options.ReserveAfter, DefaultReserveAfter)
}

func planeKey(org uuid.UUID, dataPlane string) string { return org.String() + "/" + dataPlane }

func marshalOutcome(o contract.WorkOutcome) []byte {
	b, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	return b
}

// Enqueue records work a workflow sends, once per ID, and places it if it's
// an attempt with room waiting.
func (d *Dispatcher) Enqueue(ctx context.Context, in contract.WorkInput, needs []Need) error {
	org, err := uuid.Parse(in.OrgID)
	if err != nil {
		return err
	}
	input, err := json.Marshal(in.Input)
	if err != nil {
		return err
	}
	needed, err := json.Marshal(needs)
	if err != nil {
		return err
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	trace, err := json.Marshal(carrier)
	if err != nil {
		return err
	}
	start := in.Pickup
	if in.Light == "" {
		start = cmp.Or(d.Options.StartTimeout, 30*time.Second)
	}
	if in.Priority < contract.PriorityManual || in.Priority > contract.PriorityBackfill {
		return fmt.Errorf("dispatch: %s's priority %d isn't one of contract's", in.ID, in.Priority)
	}
	priority := int16(in.Priority)
	workers, err := workersOf(in.Workers)
	if err != nil {
		return err
	}
	coordinator := in.Coordinator
	if workers == 0 {
		coordinator = resources.Size{}
	}
	err = d.Store.Tx(ctx, func(q *db.Queries) error {
		_, err := q.EnqueueDispatch(ctx, db.EnqueueDispatchParams{
			OrgID: org, ID: in.ID, DataPlaneID: in.DataPlane, WorkflowID: in.WorkflowID, Kind: in.Kind, Input: input,
			Light: in.Light, Pool: cmp.Or(in.Pool, defaultPool), SizeCpu: in.Size.CPU, SizeMemory: in.Size.Memory, Priority: priority,
			Needs: needed, Trace: trace, HeartbeatMs: in.Heartbeat.Milliseconds(), StartTimeoutMs: start.Milliseconds(), TimeoutMs: in.Timeout.Milliseconds(),
			Workers: workers, CoordinatorCpu: coordinator.CPU, CoordinatorMemory: coordinator.Memory,
		})
		if err != nil {
			return err
		}
		if in.SyncID != "" {
			pipeline, err := uuid.Parse(in.PipelineID)
			if err != nil {
				return err
			}
			sync, err := uuid.Parse(in.SyncID)
			if err != nil {
				return err
			}
			err = q.InsertAttempt(ctx, db.InsertAttemptParams{
				OrgID: org, ID: in.ID, PipelineID: pipeline, SyncID: sync, Attempt: in.Attempt,
				SizeCpu: in.Size.CPU, SizeMemory: in.Size.Memory, SizeReason: in.SizeReason, Workers: workers, OnePod: in.OnePod,
			})
			if err != nil {
				return err
			}
		}
		if in.Light != "" {
			return q.NotifyDispatch(ctx, planeKey(org, in.DataPlane))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if in.Light != "" {
		return nil
	}
	return d.pass(ctx, org, in.DataPlane)
}

const defaultPool = sizing.DefaultPool

// workersOf is an attempt's workers as the store keeps them.
func workersOf(n int) (int32, error) {
	if n < 0 || n > math.MaxInt32 {
		return 0, fmt.Errorf("dispatch: %d workers", n)
	}
	return int32(n), nil
}

// Capacities are the capacities of the pool's runners reporting now, that
// aren't stopping.
func (d *Dispatcher) Capacities(ctx context.Context, org uuid.UUID, dataPlane, pool string) ([]resources.Size, error) {
	rows, err := d.Store.PlacementRunners(ctx, db.PlacementRunnersParams{OrgID: org, DataPlaneID: dataPlane, LapseMs: d.lapse().Milliseconds()})
	if err != nil {
		return nil, err
	}
	var out []resources.Size
	for _, r := range rows {
		switch {
		case r.Pool != pool || r.Draining:
		case r.Launcher:
			out = append(out, podsOf(r).Largest())
		default:
			out = append(out, resources.Size{CPU: r.CapacityCpu, Memory: r.CapacityMemory})
		}
	}
	return out, nil
}

// Launchers are the pool's pod launchers reporting now, that aren't
// stopping, and whether any runner of the data plane reports now.
func (d *Dispatcher) Launchers(ctx context.Context, org uuid.UUID, dataPlane, pool string) ([]*Pods, bool, error) {
	rows, err := d.Store.PlacementRunners(ctx, db.PlacementRunnersParams{OrgID: org, DataPlaneID: dataPlane, LapseMs: d.lapse().Milliseconds()})
	if err != nil {
		return nil, false, err
	}
	var out []*Pods
	for _, r := range rows {
		if r.Launcher && r.Pool == pool && !r.Draining {
			out = append(out, podsOf(r))
		}
	}
	return out, len(rows) > 0, nil
}

// AllowsWorkers reports whether the launcher could ever take an attempt on
// workers, each of size, with a coordinator of coordinator.
func (p *Pods) AllowsWorkers(workers int, size, coordinator resources.Size) bool {
	return fitsEver(&Runner{Pods: p}, Request{Size: size, Workers: workers, Coordinator: coordinator})
}

// runnersOf is the runners as the placer sees them, and the CPU placed on
// them.
func runnersOf(rows []db.PlacementRunnersRow) ([]Runner, int64) {
	runners := make([]Runner, len(rows))
	reserved := int64(0)
	for i, r := range rows {
		reserved += r.UsedCpu
		runners[i] = Runner{
			RunnerFacts: RunnerFacts{ID: r.ID, Release: r.Release, Protocol: r.Protocol, Platform: r.Platform, Features: r.Features, Launchers: r.Launchers},
			Pool:        r.Pool, Draining: r.Draining, Attempts: int(r.Attempts), Unreaped: int(r.UnreapedPods),
			Capacity: resources.Size{CPU: r.CapacityCpu, Memory: r.CapacityMemory},
			Used: resources.Size{
				CPU:    r.UsedCpu + r.OrphanCpu + r.UnreapedCpu,
				Memory: r.UsedMemory + r.OrphanMemory + r.UnreapedMemory,
			},
			Pods: podsOf(r),
		}
	}
	return runners, reserved
}

// podsOf is a pod launcher's limits, or nil if r is a runner.
func podsOf(r db.PlacementRunnersRow) *Pods {
	if !r.Launcher {
		return nil
	}
	return &Pods{
		Min:     resources.Size{CPU: r.PodMinCpu, Memory: r.PodMinMemory},
		Max:     resources.Size{CPU: r.PodMaxCpu, Memory: r.PodMaxMemory},
		MaxPods: int(r.MaxPods), MaxCPU: r.MaxPodCpu,
	}
}

// Status reports whether the work finished, and how. Work that's gone counts
// as lost, so the workflow moves on.
func (d *Dispatcher) Status(ctx context.Context, ref contract.WorkRef) (contract.WorkStatus, error) {
	org, err := uuid.Parse(ref.OrgID)
	if err != nil {
		return contract.WorkStatus{}, err
	}
	row, err := d.Store.GetDispatchOutcome(ctx, db.GetDispatchOutcomeParams{OrgID: org, ID: ref.ID})
	if errors.Is(err, pgx.ErrNoRows) {
		return contract.WorkStatus{Done: true, Outcome: lost()}, nil
	}
	if err != nil {
		return contract.WorkStatus{}, err
	}
	if row.State != stateFinished {
		return contract.WorkStatus{}, nil
	}
	st := contract.WorkStatus{Done: true, Epoch: ints.Uint64(row.Epoch)}
	if err := json.Unmarshal(row.Outcome, &st.Outcome); err != nil {
		return st, fmt.Errorf("dispatch: outcome of %s: %w", ref.ID, err)
	}
	return st, nil
}

const stateFinished = "finished"

func lost() contract.WorkOutcome {
	return contract.WorkOutcome{Code: errs.Transient.String(), Message: errs.New(errs.Transient, "its runner stopped reporting it, or it ran out of time").Error()}
}

// Cancel stops work: at once if no runner has started it, and otherwise on
// its runner's next report.
func (d *Dispatcher) Cancel(ctx context.Context, ref contract.WorkRef) error {
	org, err := uuid.Parse(ref.OrgID)
	if err != nil {
		return err
	}
	return d.Store.CancelDispatch(ctx, db.CancelDispatchParams{OrgID: org, ID: ref.ID, Outcome: cancelled()})
}

func cancelled() []byte { return marshalOutcome(contract.WorkOutcome{Cancelled: true}) }

// Forget deletes work, finished or not, with its outcome. A runner still
// running it is told to stop on its next report, as for cancelled work, and
// its result is refused.
func (d *Dispatcher) Forget(ctx context.Context, ref contract.WorkRef) error {
	org, err := uuid.Parse(ref.OrgID)
	if err != nil {
		return err
	}
	return d.Store.DeleteDispatch(ctx, db.DeleteDispatchParams{OrgID: org, ID: ref.ID})
}

// Report is a runner's report.
type Report struct {
	Org       uuid.UUID
	DataPlane string
	Runner    db.ReportRunnerParams
	Running   []RunningWork
	// A pod launcher listed its pods: Holding is its placements with a pod
	// that hasn't ended, or whose pods it's making. The room its other
	// placements held goes once they've ended.
	Listed  bool
	Holding []Launch
}

// RunningWork is what a report says of one running piece of work.
type RunningWork struct {
	ID    string
	Epoch int64
	Size  resources.Size
	// Nil for a light operation.
	Usage *AttemptUsage
}

// AttemptUsage is what an attempt has used so far, and what its source has
// emitted.
type AttemptUsage struct {
	resources.Usage
	Rows, Bytes int64
	Lanes       resources.Lanes
}

// recordUsage records what attempts have used, of those its caller has checked
// are its runner's.
func recordUsage(ctx context.Context, q *db.Queries, org uuid.UUID, works []RunningWork) error {
	var p db.RecordAttemptUsageParams
	for _, w := range works {
		if u := w.Usage; u != nil {
			p.Ids = append(p.Ids, w.ID)
			p.CpuSeconds = append(p.CpuSeconds, u.CPU)
			p.PeakMemory = append(p.PeakMemory, u.Memory)
			p.RunnerCpuSeconds = append(p.RunnerCpuSeconds, u.RunnerCPU)
			p.RunnerMemory = append(p.RunnerMemory, u.RunnerMemory)
			p.Seconds = append(p.Seconds, u.Seconds)
			p.Rows = append(p.Rows, u.Rows)
			p.Bytes = append(p.Bytes, u.Bytes)
			p.Lanes = append(p.Lanes, count32(u.Lanes.Count))
			p.LaneLimit = append(p.LaneLimit, count32(u.Lanes.Limit))
			p.BusySeconds = append(p.BusySeconds, u.Lanes.Busy)
			p.BackpressuredSeconds = append(p.BackpressuredSeconds, u.Lanes.Backpressured)
			p.IdleSeconds = append(p.IdleSeconds, u.Lanes.Idle)
			p.LaneRows = append(p.LaneRows, u.Lanes.Rows)
		}
	}
	if len(p.Ids) == 0 {
		return nil
	}
	p.OrgID = org
	return q.RecordAttemptUsage(ctx, p)
}

func count32(n int) int32 {
	if n > 0 && n <= math.MaxInt32 {
		return int32(n)
	}
	return 0
}

// Report records a runner's report and extends the leases of what it runs.
// It returns the work the runner should stop, and the attempts it should
// drain for a rescale.
func (d *Dispatcher) Report(ctx context.Context, r Report) (stop, drain []string, err error) {
	ids, epochs := make([]string, len(r.Running)), make([]int64, len(r.Running))
	for i, w := range r.Running {
		ids[i], epochs[i] = w.ID, w.Epoch
	}
	err = d.Store.Tx(ctx, func(q *db.Queries) error {
		id := r.Runner.ID
		live, err := q.ExtendLeases(ctx, db.ExtendLeasesParams{Epochs: epochs, Ids: ids, OrgID: r.Org, DataPlaneID: r.DataPlane, Runner: &id})
		if err != nil {
			return err
		}
		keep := map[string]bool{}
		for _, l := range live {
			keep[l.ID] = true
			switch {
			case l.Cancel:
				stop = append(stop, l.ID)
			case l.Drain:
				drain = append(drain, l.ID)
			}
		}
		params := r.Runner
		params.OrgID, params.DataPlaneID = r.Org, r.DataPlane
		var own []RunningWork
		for _, w := range r.Running {
			if keep[w.ID] {
				own = append(own, w)
				continue
			}
			stop = append(stop, w.ID)
			params.OrphanCpu += w.Size.CPU
			params.OrphanMemory += w.Size.Memory
		}
		if err := recordUsage(ctx, q, r.Org, own); err != nil {
			return err
		}
		if params.Draining {
			if err := q.ReturnPlaced(ctx, db.ReturnPlacedParams{OrgID: r.Org, DataPlaneID: r.DataPlane, Runner: &id}); err != nil {
				return err
			}
		}
		if err := q.ReportRunner(ctx, params); err != nil || !r.Listed || !params.Launcher {
			return err
		}
		release := db.ReleaseLaunchesParams{OrgID: r.Org, DataPlaneID: r.DataPlane, Launcher: id, Ids: []string{}, Placements: []int32{}}
		for _, l := range r.Holding {
			release.Ids, release.Placements = append(release.Ids, l.Attempt), append(release.Placements, l.Placement)
		}
		return q.ReleaseLaunches(ctx, release)
	})
	slices.Sort(stop)
	slices.Sort(drain)
	return stop, drain, err
}

// Poll waits for work for the runner, and hands it over.
func (d *Dispatcher) Poll(ctx context.Context, org uuid.UUID, dataPlane, runner string, freeOps, freeLogs int32) ([]db.Dispatch, error) {
	d.init()
	timer := time.NewTimer(cmp.Or(d.Options.PollWait, 20*time.Second))
	defer timer.Stop()
	key := planeKey(org, dataPlane)
	for {
		// Before claiming, so what's enqueued after the claim wakes it.
		wake := d.hub.wait(key)
		work, err := d.claim(ctx, org, dataPlane, runner, freeOps, freeLogs)
		if ctx.Err() != nil {
			d.disconnected(context.WithoutCancel(ctx), org, dataPlane, runner)
			return nil, ctx.Err()
		}
		if err != nil || len(work) > 0 {
			return work, err
		}
		select {
		case <-wake:
		// NOTIFY doesn't reach everywhere, such as through a transaction pooler.
		case <-time.After(pollFallback):
		case <-timer.C:
			return nil, nil
		case <-d.stopped:
			return nil, nil
		case <-ctx.Done():
			d.disconnected(context.WithoutCancel(ctx), org, dataPlane, runner)
			return nil, ctx.Err()
		}
	}
}

const pollFallback = 5 * time.Second

// disconnected takes a runner whose poll was dropped out of placement, without
// waiting for its reports to lapse, and sends what's placed on it elsewhere. A
// dropped connection usually means the runner died; if it didn't, its next
// report brings it back.
func (d *Dispatcher) disconnected(ctx context.Context, org uuid.UUID, dataPlane, runner string) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := d.Store.Tx(ctx, func(q *db.Queries) error {
		if err := q.RunnerDisconnected(ctx, db.RunnerDisconnectedParams{LapseMs: d.lapse().Milliseconds(), OrgID: org, DataPlaneID: dataPlane, ID: runner}); err != nil {
			return err
		}
		return q.ReturnPlaced(ctx, db.ReturnPlacedParams{OrgID: org, DataPlaneID: dataPlane, Runner: &runner})
	})
	if err != nil {
		d.log().Warn("taking a disconnected runner out of placement failed; its reports lapse", "runner", runner, "err", err)
	}
}

func (d *Dispatcher) claim(ctx context.Context, org uuid.UUID, dataPlane, runner string, freeOps, freeLogs int32) ([]db.Dispatch, error) {
	id := &runner
	work, err := d.Store.ClaimPlaced(ctx, db.ClaimPlacedParams{OrgID: org, DataPlaneID: dataPlane, Runner: id})
	if err != nil {
		return nil, err
	}
	podStart := cmp.Or(d.Options.PodStartTimeout, 5*time.Minute).Milliseconds()
	launches, err := d.Store.ClaimLaunches(ctx, db.ClaimLaunchesParams{PodStartMs: podStart, OrgID: org, DataPlaneID: dataPlane, Launcher: id})
	if err != nil {
		return work, err
	}
	work = append(work, launches...)
	for _, l := range []struct {
		light string
		free  int32
	}{{contract.LightOps, freeOps}, {contract.LightLogs, freeLogs}} {
		if l.free <= 0 {
			continue
		}
		rows, err := d.Store.ClaimLight(ctx, db.ClaimLightParams{Runner: id, OrgID: org, DataPlaneID: dataPlane, Light: l.light, MaxRows: l.free})
		if err != nil {
			return work, err
		}
		work = append(work, rows...)
	}
	return work, nil
}

// ClaimAttempt hands a pod the attempt its launcher made it for, if it's
// still that placement's and in time; otherwise none.
func (d *Dispatcher) ClaimAttempt(ctx context.Context, org uuid.UUID, dataPlane, runner, id string, placement int32) ([]db.Dispatch, error) {
	return d.Store.ClaimLaunched(ctx, db.ClaimLaunchedParams{Runner: &runner, OrgID: org, DataPlaneID: dataPlane, ID: id, Placement: placement})
}

// LaunchResult records what a pod launcher says of a placement it launched,
// whose pod couldn't be made or ended without a result: noCapacity places it
// again, and otherwise out is its outcome. It returns false if the attempt has
// moved on from that placement.
func (d *Dispatcher) LaunchResult(ctx context.Context, org uuid.UUID, dataPlane, launcher, id string, placement int32, out contract.WorkOutcome, noCapacity bool) (bool, error) {
	if noCapacity {
		n, err := d.Store.ReturnLaunch(ctx, db.ReturnLaunchParams{OrgID: org, DataPlaneID: dataPlane, ID: id, Launcher: &launcher, Placement: placement})
		if err != nil || n == 0 {
			return false, err
		}
		return true, d.pass(ctx, org, dataPlane)
	}
	var n int64
	err := d.Store.Tx(ctx, func(q *db.Queries) error {
		var err error
		n, err = q.FinishLaunch(ctx, db.FinishLaunchParams{Outcome: marshalOutcome(out), OrgID: org, DataPlaneID: dataPlane, ID: id, Launcher: &launcher, Placement: placement})
		if err != nil || n == 0 {
			return err
		}
		if err := q.SetAttemptCode(ctx, db.SetAttemptCodeParams{OrgID: org, ID: id, Code: out.Code}); err != nil {
			return err
		}
		return attemptFailed(ctx, q, org, id, out)
	})
	if err != nil || n == 0 {
		return false, err
	}
	row, err := d.Store.GetDispatchWorkflow(ctx, db.GetDispatchWorkflowParams{OrgID: org, ID: id})
	if err != nil {
		return true, err
	}
	if err := d.wake(ctx, org, id, row); err != nil {
		d.log().Warn("waking the workflow failed", "work", id, "workflow", row, "err", err)
	}
	return true, nil
}

// OpenWorkers records where the workers of an attempt running on the runner
// join their coordinator, target's worker aside. It returns false if the
// attempt isn't the runner's, or doesn't run on workers.
func (d *Dispatcher) OpenWorkers(ctx context.Context, org uuid.UUID, dataPlane, runner, id string, target *dataplanev1.WorkerTarget) (bool, error) {
	b, err := protojson.Marshal(target)
	if err != nil {
		return false, err
	}
	n, err := d.Store.OpenWorkers(ctx, db.OpenWorkersParams{WorkerTarget: b, OrgID: org, DataPlaneID: dataPlane, ID: id, Runner: &runner})
	return n > 0, err
}

// WorkerAttempt is a worker pod's attempt while that placement is live, and
// where the worker joins its coordinator once the coordinator has said; nil
// once the placement has moved on.
func (d *Dispatcher) WorkerAttempt(ctx context.Context, org uuid.UUID, dataPlane, id string, placement int32, worker int32) (*db.Dispatch, *dataplanev1.WorkerTarget, error) {
	rows, err := d.Store.WorkerAttempt(ctx, db.WorkerAttemptParams{OrgID: org, DataPlaneID: dataPlane, ID: id, Placement: placement, Worker: worker})
	if err != nil || len(rows) == 0 {
		return nil, nil, err
	}
	w := rows[0]
	if w.State != "running" || len(w.WorkerTarget) == 0 {
		return &w, nil, nil
	}
	var t dataplanev1.WorkerTarget
	if err := stored.Unmarshal(w.WorkerTarget, &t); err != nil {
		return nil, nil, fmt.Errorf("dispatch: %s's workers' target: %w", id, err)
	}
	t.Worker = uint32(max(0, worker))
	return &w, &t, nil
}

// OnePod places an attempt again, as the same attempt, on one pod: its
// coordinator found it can't run on workers, for why. It returns false if
// the attempt isn't the runner's, or doesn't run on workers.
func (d *Dispatcher) OnePod(ctx context.Context, org uuid.UUID, dataPlane, runner, id, why string) (bool, error) {
	var n int64
	err := d.Store.Tx(ctx, func(q *db.Queries) error {
		var err error
		n, err = q.ReturnOnePod(ctx, db.ReturnOnePodParams{Cancelled: cancelled(), OrgID: org, DataPlaneID: dataPlane, ID: id, Runner: &runner})
		if err != nil || n == 0 {
			return err
		}
		return q.SetAttemptOnePod(ctx, db.SetAttemptOnePodParams{OrgID: org, ID: id, OnePod: why})
	})
	if err != nil || n == 0 {
		return false, err
	}
	return true, d.pass(ctx, org, dataPlane)
}

// Launch is an attempt's placement on a pod launcher, as its pod says.
type Launch struct {
	Attempt   string
	Placement int32
}

// Reap is which of a launcher's pods to delete: those whose placements no
// longer wait to start or run.
func (d *Dispatcher) Reap(ctx context.Context, org uuid.UUID, pods []Launch) ([]Launch, error) {
	if len(pods) == 0 {
		return nil, nil
	}
	ids := make([]string, len(pods))
	for i, p := range pods {
		ids[i] = p.Attempt
	}
	live, err := d.Store.LiveLaunches(ctx, db.LiveLaunchesParams{OrgID: org, Ids: ids})
	if err != nil {
		return nil, err
	}
	current := map[string]int32{}
	for _, l := range live {
		current[l.ID] = l.Placements
	}
	var reap []Launch
	for _, p := range pods {
		if n, ok := current[p.Attempt]; !ok || n != p.Placement {
			reap = append(reap, p)
		}
	}
	return reap, nil
}

// Result records what a runner says of its work, and wakes the workflow
// waiting for it. It returns false if the work isn't the runner's any more.
func (d *Dispatcher) Result(ctx context.Context, org uuid.UUID, dataPlane, runner, id string, out contract.WorkOutcome, noCapacity bool, usage *AttemptUsage) (bool, error) {
	who := &runner
	if noCapacity {
		n, err := d.Store.ReplaceRunning(ctx, db.ReplaceRunningParams{Cancelled: cancelled(), OrgID: org, DataPlaneID: dataPlane, ID: id, Runner: who})
		return n > 0, err
	}
	var n int64
	err := d.Store.Tx(ctx, func(q *db.Queries) error {
		var err error
		n, err = q.FinishRunning(ctx, db.FinishRunningParams{Outcome: marshalOutcome(out), OrgID: org, DataPlaneID: dataPlane, ID: id, Runner: who})
		if err != nil || n == 0 {
			return err
		}
		if err := recordUsage(ctx, q, org, []RunningWork{{ID: id, Usage: usage}}); err != nil {
			return err
		}
		if err := q.SetAttemptCode(ctx, db.SetAttemptCodeParams{OrgID: org, ID: id, Code: out.Code}); err != nil {
			return err
		}
		return attemptFailed(ctx, q, org, id, out)
	})
	if err != nil {
		return false, err
	}
	if n == 0 {
		return d.Store.IsFinishedByRunner(ctx, db.IsFinishedByRunnerParams{OrgID: org, DataPlaneID: dataPlane, ID: id, Runner: who, Outcome: marshalOutcome(out)})
	}
	row, err := d.Store.GetDispatchWorkflow(ctx, db.GetDispatchWorkflowParams{OrgID: org, ID: id})
	if err != nil {
		return true, err
	}
	if err := d.wake(ctx, org, id, row); err != nil {
		// Run tries again.
		d.log().Warn("waking the workflow failed", "work", id, "workflow", row, "err", err)
	}
	return true, nil
}

// wake tells the workflow that sent the work. Work the API sent without a
// workflow has nothing to wake: its sender looks at the work itself.
func (d *Dispatcher) wake(ctx context.Context, org uuid.UUID, id, workflow string) error {
	if d.Waker == nil {
		return nil
	}
	if workflow != "" {
		if err := d.Waker.Wake(ctx, workflow, id); err != nil {
			return err
		}
	}
	return d.Store.MarkWoken(ctx, db.MarkWokenParams{OrgID: org, ID: id})
}

// pass gives the room on a data plane's runners to the attempts waiting. If
// another pass has the data plane, it does nothing and returns nil: what's
// waiting stays pending, and Run's next tick places it.
func (d *Dispatcher) pass(ctx context.Context, org uuid.UUID, dataPlane string) error {
	return d.Store.Tx(ctx, func(q *db.Queries) error {
		key := planeKey(org, dataPlane)
		locked, err := q.TryLockPlacement(ctx, key)
		if err != nil || !locked {
			return err
		}
		pending, err := q.PendingAttempts(ctx, db.PendingAttemptsParams{OrgID: org, DataPlaneID: dataPlane, MaxRows: maxPending})
		if err != nil || len(pending) == 0 {
			return err
		}
		rows, err := q.PlacementRunners(ctx, db.PlacementRunnersParams{OrgID: org, DataPlaneID: dataPlane, LapseMs: d.lapse().Milliseconds()})
		if err != nil {
			return err
		}
		runners, reserved := runnersOf(rows)
		requests := make([]Request, len(pending))
		for i, p := range pending {
			var needs []Need
			if err := json.Unmarshal(p.Needs, &needs); err != nil {
				return fmt.Errorf("dispatch: needs of %s: %w", p.ID, err)
			}
			requests[i] = Request{
				ID: p.ID, Org: org.String(), Pool: p.Pool, Size: resources.Size{CPU: p.SizeCpu, Memory: p.SizeMemory},
				Priority: int(p.Priority), Waited: time.Duration(p.WaitedMs) * time.Millisecond, Needs: needs,
				Workers: int(p.Workers), Coordinator: resources.Size{CPU: p.CoordinatorCpu, Memory: p.CoordinatorMemory},
			}
		}
		decisions := Plan(runners, requests, map[string]int64{org.String(): reserved}, d.reserveAfter())
		for _, dec := range decisions {
			if dec.Runner == "" {
				out := contract.WorkOutcome{Code: errs.ConfigInvalid.String(), Message: errs.New(errs.ConfigInvalid, "%s", dec.Failure).Error(), NonRetryable: true}
				if err := q.FinishDispatch(ctx, db.FinishDispatchParams{OrgID: org, ID: dec.ID, Outcome: marshalOutcome(out)}); err != nil {
					return err
				}
				continue
			}
			place := db.PlaceDispatchParams{OrgID: org, ID: dec.ID, Runner: &dec.Runner}
			if dec.Launch {
				place.Launcher = &dec.Runner
			}
			if err := q.PlaceDispatch(ctx, place); err != nil {
				return err
			}
			if dec.Launch {
				if err := q.HoldLaunch(ctx, db.HoldLaunchParams{OrgID: org, ID: dec.ID, Launcher: &dec.Runner}); err != nil {
					return err
				}
			}
		}
		if len(decisions) == 0 {
			return nil
		}
		return q.NotifyDispatch(ctx, key)
	})
}

// maxPending bounds the attempts one pass looks at, the first by priority and
// age; a pass places far fewer than this.
const maxPending = 1000

// Run looks after what no request does: work whose deadlines pass, attempts
// that can have room now, and workflows not yet told their work finished. Any
// number of them can run, as each step is safe to repeat.
func (d *Dispatcher) Run(ctx context.Context) error {
	t := time.NewTicker(cmp.Or(d.Options.Every, time.Second))
	defer t.Stop()
	var cleaned, warned time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		orgs, err := d.Store.ListOrgs(ctx)
		if err == nil {
			clean := time.Since(cleaned) >= time.Minute
			for _, org := range orgs {
				err = errors.Join(err, d.tick(ctx, org, clean))
			}
			if clean {
				cleaned = time.Now()
			}
		}
		if err != nil && ctx.Err() == nil && time.Since(warned) >= time.Minute {
			d.log().Warn("looking after dispatched work failed; trying again", "err", err)
			warned = time.Now()
		}
	}
}

// expireLeases finishes the work whose runner stopped reporting it or that
// ran out of time. Its runner may never tell anyone, so an attempt's failure
// counts here.
func (d *Dispatcher) expireLeases(ctx context.Context, org uuid.UUID) error {
	return d.Store.Tx(ctx, func(q *db.Queries) error {
		out := lost()
		ids, err := q.ExpireLeases(ctx, db.ExpireLeasesParams{OrgID: org, Outcome: marshalOutcome(out)})
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := q.SetAttemptCode(ctx, db.SetAttemptCodeParams{OrgID: org, ID: id, Code: out.Code}); err != nil {
				return err
			}
			if err := attemptFailed(ctx, q, org, id, out); err != nil {
				return err
			}
		}
		return nil
	})
}

// attemptFailed counts an attempt that ended badly: a runner stopping or an
// attempt fenced by a newer one isn't a failure. Work that isn't an attempt
// counts for nothing.
func attemptFailed(ctx context.Context, q *db.Queries, org uuid.UUID, id string, out contract.WorkOutcome) error {
	if out.Code == "" || out.Cancelled || out.Code == errs.Draining.String() || out.Code == errs.Fenced.String() {
		return nil
	}
	a, err := q.AttemptOfDispatch(ctx, db.AttemptOfDispatchParams{OrgID: org, ID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return heal.AttemptFailed(ctx, q, org, heal.AttemptFailure{
		Pipeline: a.PipelineID, RunID: a.RunID, Attempt: a.Attempt, Code: out.Code, Message: out.Message, Time: time.Now(),
	})
}

func (d *Dispatcher) tick(ctx context.Context, org uuid.UUID, clean bool) error {
	if _, err := d.Store.ReturnUnstarted(ctx, org); err != nil {
		return err
	}
	noRunner := contract.WorkOutcome{Code: contract.NoRunner, Message: "no runner took it in time", NonRetryable: true}
	if _, err := d.Store.ExpireUnclaimed(ctx, db.ExpireUnclaimedParams{OrgID: org, Outcome: marshalOutcome(noRunner)}); err != nil {
		return err
	}
	if err := d.expireLeases(ctx, org); err != nil {
		return err
	}
	planes, err := d.Store.PendingDataPlanes(ctx, org)
	if err != nil {
		return err
	}
	for _, p := range planes {
		if err := d.pass(ctx, org, p); err != nil {
			return err
		}
	}
	unwoken, err := d.Store.UnwokenDispatches(ctx, db.UnwokenDispatchesParams{OrgID: org, MaxRows: 100})
	if err != nil {
		return err
	}
	for _, u := range unwoken {
		if err := d.wake(ctx, org, u.ID, u.WorkflowID); err != nil {
			return err
		}
	}
	if clean {
		before, light := time.Now().Add(-cmp.Or(d.Options.History, 24*time.Hour)), time.Now().Add(-cmp.Or(d.Options.LightHistory, 10*time.Minute))
		return d.Store.DeleteFinishedDispatches(ctx, db.DeleteFinishedDispatchesParams{OrgID: org, Before: &before, LightBefore: &light})
	}
	return nil
}

// hub wakes long polls of a data plane when there may be work for them.
type hub struct {
	mu      sync.Mutex
	waiters map[string]chan struct{}
}

// wait returns a channel closed by the next wake of key.
func (h *hub) wait(key string) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.waiters == nil {
		h.waiters = map[string]chan struct{}{}
	}
	c, ok := h.waiters[key]
	if !ok {
		c = make(chan struct{})
		h.waiters[key] = c
	}
	return c
}

func (h *hub) wake(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c, ok := h.waiters[key]; ok {
		close(c)
		delete(h.waiters, key)
	}
}

// Listen wakes this server's long polls when the database says there's work,
// until ctx ends, and then ends the polls. Polls also look now and then, so a
// lost connection only slows them.
func (d *Dispatcher) Listen(ctx context.Context) error {
	d.init()
	defer d.stopOnce.Do(func() { close(d.stopped) })
	var warned time.Time
	for ctx.Err() == nil {
		err := d.Store.Listen(ctx, notifyChannel, d.hub.wake)
		if ctx.Err() != nil {
			break
		}
		if time.Since(warned) >= time.Minute {
			d.log().Warn("listening for dispatched work failed; long polls look every few seconds meanwhile", "err", err)
			warned = time.Now()
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return nil
}

const notifyChannel = "openetl_dispatch"
