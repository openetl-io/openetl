package activities

import (
	"context"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/gen/openetl/dataplane/v1/dataplanev1connect"
	"github.com/openetl-io/openetl/internal/checkpoint"
	"github.com/openetl-io/openetl/internal/plan"
	"github.com/openetl-io/openetl/internal/platform/ints"
	"github.com/openetl-io/openetl/internal/platform/resources"
	"github.com/openetl-io/openetl/internal/runner"
	"github.com/openetl-io/openetl/internal/runner/worker"
	"github.com/openetl-io/openetl/internal/streamschema"
	"github.com/openetl-io/openetl/sdk/go/destination"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
	"github.com/openetl-io/openetl/sdk/go/source"
)

// reporter sends a pipeline's schemas and checkpoints to the control plane,
// in commit order and off the commit path. A report it can't send is logged
// and dropped: the next attempt reports every schema again, and the
// checkpoint mirror misses that checkpoint.
type reporter struct {
	api      dataplanev1connect.DataPlaneServiceClient
	pipeline string
	runID    string
	log      *slog.Logger
	ctx      context.Context
	cancel   context.CancelFunc
	queue    chan report
	done     chan struct{}
	digests  map[string]string // by Arrow schema; owned by run()
	// What the read reports of its progress; nil if nothing.
	progress *runner.Progress
	// What the attempt uses; nil if nothing counts it.
	meter *resources.Meter
	// As Job.Lowered says.
	lowered map[string]runner.Lowered
	// How the source reads each stream, the paused ones too.
	reads map[string]apiv1.SyncMode
	// The streams paused on their own.
	paused map[string]bool
}

type report struct {
	what  string
	epoch uint64
	send  func(ctx context.Context) error
}

func newReporter(ctx context.Context, api dataplanev1connect.DataPlaneServiceClient, pipeline, run string, log *slog.Logger) *reporter {
	r := &reporter{
		api:      api,
		pipeline: pipeline,
		runID:    run,
		log:      log,
		queue:    make(chan report, 64),
		done:     make(chan struct{}),
		digests:  make(map[string]string),
	}
	r.ctx, r.cancel = context.WithCancel(context.WithoutCancel(ctx))
	go r.run()
	return r
}

// schemas queues a schema history report without blocking.
func (r *reporter) schemas(e destination.Epoch, schemas, outputs map[string][]byte) {
	req := &dataplanev1.ReportSchemasRequest{PipelineId: r.pipeline, Generation: e.Generation, Epoch: e.N, Schemas: schemas, OutputSchemas: outputs}
	r.enqueue(report{what: "schema history", epoch: e.N, send: func(ctx context.Context) error {
		_, err := r.api.ReportSchemas(ctx, connect.NewRequest(req))
		return err
	}})
}

// checkpoint queues a checkpoint mirror report without blocking. rec must
// not change. held are the cells each stream, or a SQL transform's output,
// held in rec's epoch.
func (r *reporter) checkpoint(rec *checkpoint.Record, collapsed, held map[string]uint64) {
	var progress []source.Progress
	if r.progress != nil {
		progress = r.progress.Latest()
	}
	var usage *apiv1.Usage
	if r.meter != nil {
		usage = worker.APIUsage(r.meter.Usage())
	}
	r.enqueue(report{what: "checkpoint mirror", epoch: rec.Epoch, send: func(ctx context.Context) error {
		req := r.mirrored(rec, collapsed, held, progress)
		req.Usage = usage
		_, err := r.api.ReportCheckpoint(ctx, connect.NewRequest(req))
		return err
	}})
}

func (r *reporter) mirrored(rec *checkpoint.Record, collapsed, held map[string]uint64, progress []source.Progress) *dataplanev1.ReportCheckpointRequest {
	req := &dataplanev1.ReportCheckpointRequest{
		PipelineId: r.pipeline, RunId: r.runID, Generation: rec.Generation, Epoch: rec.Epoch,
		CreateTime: timestamppb.New(rec.CreatedAt), LastReset: rec.Reset,
	}
	for _, p := range progress {
		req.Progress = append(req.Progress, progressProto(p))
	}
	for _, s := range rec.Snapshots {
		if !runner.IsVersions(s.Operator) && !slices.Contains(req.Operators, s.Operator) {
			req.Operators = append(req.Operators, s.Operator)
		}
	}
	slices.Sort(req.Operators)
	for _, o := range rec.Operators {
		req.OperatorStats = append(req.OperatorStats, operatorStats(o))
	}
	if p := rec.Previous; p != nil {
		req.Previous = &dataplanev1.CheckpointRef{Generation: p.Generation, Epoch: p.Epoch}
	}
	for name, st := range rec.Streams {
		cs := &dataplanev1.CheckpointStream{
			Name: name, Rows: st.Rows, Forced: slices.Contains(rec.Forced, name), Complete: st.Complete,
			SchemaDigest: r.digest(name, st.Schema), CollapsedRows: collapsed[name],
		}
		if n, ok := rec.SyncRows[name]; ok {
			cs.SyncRows = &n
		}
		for _, q := range rec.Quarantine {
			if q.Stream == name {
				cs.QuarantinedRows += q.Rows
				if !q.Output {
					cs.QuarantineFiles = append(cs.QuarantineFiles, quarantineFile(q))
				}
			}
		}
		cs.Read, cs.Paused = r.reads[name], r.paused[name]
		if st.Holds != nil {
			cs.Holds, cs.HeldCells = mirroredHolds(st.Holds), held[name]
		}
		if l, ok := r.lowered[name]; ok && slices.Contains(rec.Reread, name) {
			cs.Level, cs.PlannedLevel = plan.APILevel(l.Level), plan.APILevel(l.Planned)
		}
		req.Streams = append(req.Streams, cs)
	}
	outputs := map[string][]*dataplanev1.CheckpointQuarantineFile{}
	for _, q := range rec.Quarantine {
		if q.Output {
			outputs[q.Stream] = append(outputs[q.Stream], quarantineFile(q))
		}
	}
	for name := range rec.Outputs {
		if _, ok := outputs[name]; !ok {
			outputs[name] = nil
		}
	}
	for _, name := range slices.Sorted(maps.Keys(outputs)) {
		h := rec.Outputs[name].Holds
		if h == nil && len(outputs[name]) == 0 {
			continue
		}
		o := &dataplanev1.CheckpointOutput{Name: name, QuarantineFiles: outputs[name]}
		if h != nil {
			o.Holds, o.HeldCells = mirroredHolds(h), held[name]
		}
		req.Outputs = append(req.Outputs, o)
	}
	return req
}

// quarantineFile is q as the control plane's index keeps it: its path,
// without the URL's query, and its rows by cause.
func quarantineFile(q checkpoint.QuarantineFile) *dataplanev1.CheckpointQuarantineFile {
	f := &dataplanev1.CheckpointQuarantineFile{Path: checkpoint.QuarantinePath(q.URL), Url: withoutQuery(q.URL), Rows: q.Rows}
	for _, c := range q.Causes {
		f.Causes = append(f.Causes, &apiv1.QuarantineCause{Code: c.Code, Column: c.Column, NotHeld: c.NotHeld, Rows: c.Rows})
	}
	return f
}

// operatorStats is what o did in its record's epoch, as the control plane
// keeps it.
func operatorStats(o checkpoint.Operator) *apiv1.OperatorStats {
	req := func(r checkpoint.Requests) *apiv1.StateRequests {
		return &apiv1.StateRequests{Count: r.Count, Bytes: r.Bytes}
	}
	s := &apiv1.OperatorStats{
		Operator: o.Operator, RowsIn: o.RowsIn, Inserts: o.Inserts, Updates: o.Updates, Deletes: o.Deletes, LateRows: o.Late, Repeats: o.Repeats,
		Windows: o.Windows, MemoryBytes: o.MemoryBytes, StoredBytes: o.StoredBytes, CheckpointBytes: o.CheckpointBytes,
		BarrierRequests: req(o.Barrier), ReadRequests: req(o.Lookup), RestoreRequests: req(o.Restore),
		MergeWriteRequests: req(o.MergeWrite), MergeReadRequests: req(o.MergeRead), DiskReads: &apiv1.DiskReads{Count: o.Disk.Count, Bytes: o.Disk.Bytes},
	}
	switch {
	case o.Watermark == nil:
	case *o.Watermark == runner.EndOfInput:
		s.EndOfInput = true
	default:
		// A time outside years 1 to 9999 has no Timestamp, and would fail
		// the whole report: it's left out.
		if ts := timestamppb.New(time.UnixMicro(*o.Watermark)); ts.CheckValid() == nil {
			s.Watermark = ts
		}
	}
	return s
}

func progressProto(p source.Progress) *protocolv1.Progress {
	m := &protocolv1.Progress{Stream: p.Stream, LagBytes: p.LagBytes, LagRecords: p.LagRecords, RetentionLeftBytes: p.RetentionLeftBytes}
	if p.Lag != nil {
		m.Lag = durationpb.New(*p.Lag)
	}
	if p.RetentionLeft != nil {
		m.RetentionLeft = durationpb.New(*p.RetentionLeft)
	}
	return m
}

func (r *reporter) digest(stream string, schema []byte) string {
	if len(schema) == 0 {
		return ""
	}
	if d, ok := r.digests[string(schema)]; ok {
		return d
	}
	d, err := streamschema.Describe(schema)
	if err != nil {
		r.log.Warn("checkpoint mirror: unreadable schema", "stream", stream, "err", err)
		return ""
	}
	r.digests[string(schema)] = d.Digest
	return d.Digest
}

func (r *reporter) enqueue(rep report) {
	select {
	case r.queue <- rep:
	default:
		r.log.Warn(rep.what+" report dropped: too many queued", "epoch", rep.epoch)
	}
}

func (r *reporter) run() {
	defer close(r.done)
	for rep := range r.queue {
		ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		err := rep.send(ctx)
		cancel()
		if err != nil {
			r.log.Warn(rep.what+" report failed", "epoch", rep.epoch, "err", err)
		}
	}
}

// close sends what is queued, for up to grace.
func (r *reporter) close(grace time.Duration) {
	close(r.queue)
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-r.done:
	case <-t.C:
	}
	r.cancel()
}

var holdKinds = map[checkpoint.HoldKind]apiv1.HoldCauseKind{
	checkpoint.HoldPolicy:      apiv1.HoldCauseKind_HOLD_CAUSE_KIND_POLICY,
	checkpoint.HoldRefused:     apiv1.HoldCauseKind_HOLD_CAUSE_KIND_REFUSED,
	checkpoint.HoldFixed:       apiv1.HoldCauseKind_HOLD_CAUSE_KIND_FIXED,
	checkpoint.HoldColumnLimit: apiv1.HoldCauseKind_HOLD_CAUSE_KIND_COLUMN_LIMIT,
	checkpoint.HoldGroup:       apiv1.HoldCauseKind_HOLD_CAUSE_KIND_GROUP,
}

func holdCause(c *checkpoint.HoldCause) *apiv1.HoldCause {
	if c == nil {
		return nil
	}
	return &apiv1.HoldCause{
		Kind: holdKinds[c.Kind], SourceColumn: c.Source, From: c.From, To: c.To, Policy: c.Policy, With: c.With,
		Refusal: c.Refusal, FromType: c.FromType, ToType: c.ToType, Fix: c.Fix,
	}
}

// mirroredHolds are a stream's open holds. A released column held whole
// stays listed, as releasing, until its values are patched in.
func mirroredHolds(h *checkpoint.Holds) []*dataplanev1.CheckpointHold {
	if h == nil {
		return nil
	}
	ref := func(r checkpoint.RecordRef) *dataplanev1.CheckpointRef {
		return &dataplanev1.CheckpointRef{Generation: r.Generation, Epoch: r.Epoch}
	}
	var replay []string
	if h.Replay != nil {
		replay = h.Replay.Columns
	}
	var out []*dataplanev1.CheckpointHold
	refused := func(ch *dataplanev1.CheckpointHold, r *checkpoint.Refused) {
		if r != nil {
			ch.RefusedRelease, ch.Refused = r.Release, &apiv1.HoldRefusal{Reason: r.Reason}
		}
	}
	for _, c := range h.Columns {
		ch := &dataplanev1.CheckpointHold{
			Column: c.Column, Whole: true, Reason: c.Reason, Since: ref(c.Since),
			StartTime: timestamppb.New(c.Started), Discarded: c.Discarded, Cause: holdCause(c.Cause),
		}
		refused(ch, c.Refused)
		out = append(out, ch)
	}
	for _, col := range slices.Sorted(maps.Keys(h.Cells)) {
		c := h.Cells[col]
		ch := &dataplanev1.CheckpointHold{
			Column: col, Reason: c.Reason, Since: ref(c.Since), StartTime: timestamppb.New(c.Started),
			Cells: c.Cells, Releasing: slices.Contains(replay, col),
		}
		refused(ch, c.Refused)
		out = append(out, ch)
	}
	for _, col := range replay {
		// A column held whole has its row; the table keeps one of each.
		_, cells := h.Cells[col]
		if !cells && !slices.ContainsFunc(h.Columns, func(c checkpoint.ColumnHold) bool { return c.Column == col }) {
			out = append(out, &dataplanev1.CheckpointHold{Column: col, Whole: true, Reason: "released", Since: ref(h.Replay.Since[col]), Releasing: true})
		}
	}
	return out
}

// streamReads are how the job's source reads each stream, and which it
// doesn't, as they're paused.
func streamReads(j *runner.Job) (map[string]apiv1.SyncMode, map[string]bool) {
	reads, paused := map[string]apiv1.SyncMode{}, map[string]bool{}
	for _, s := range j.Streams {
		reads[s.Name] = ints.Enum[apiv1.SyncMode](s.Read)
	}
	for _, s := range j.Paused {
		reads[s.Name], paused[s.Name] = ints.Enum[apiv1.SyncMode](s.Read), true
	}
	return reads, paused
}

// withoutQuery is a storage URL without its query or user, which may hold
// settings the control plane has no use for.
func withoutQuery(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return ""
	}
	u.RawQuery, u.User = "", nil
	return u.String()
}

// rewound queues the report of a restart from the checkpoint before an
// unreadable one without blocking.
func (r *reporter) rewound(rw runner.Rewound) {
	req := &dataplanev1.ReportRewindRequest{
		PipelineId: r.pipeline, RunId: r.runID, Reason: rw.Reason, Approval: rw.Approval, Time: timestamppb.Now(),
		Unreadable: &dataplanev1.CheckpointRef{Generation: rw.Unreadable.Generation, Epoch: rw.Unreadable.Epoch},
	}
	if p := rw.Restored; p != nil {
		req.Restored = &dataplanev1.CheckpointRef{Generation: p.Generation, Epoch: p.Epoch}
	}
	r.enqueue(report{what: "rewind", epoch: rw.Unreadable.Epoch, send: func(ctx context.Context) error {
		_, err := r.api.ReportRewind(ctx, connect.NewRequest(req))
		return err
	}})
}
