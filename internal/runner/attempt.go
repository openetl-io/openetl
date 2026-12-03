// Package runner runs a pipeline's jobs: it hosts the connectors, drives the
// dataflow, and coordinates checkpoints.
package runner

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/openetl-io/openetl/internal/checkpoint"
	"github.com/openetl-io/openetl/internal/delivery"
	"github.com/openetl-io/openetl/internal/plan"
	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/platform/ints"
	"github.com/openetl-io/openetl/internal/platform/resources"
	"github.com/openetl-io/openetl/sdk/go/destination"
	"github.com/openetl-io/openetl/sdk/go/source"
)

type Stream struct {
	Name   string
	Replay source.Replay
	// How the source reads it; 0 if neither the spec nor the catalog says.
	Read        source.SyncMode
	Mode        destination.WriteMode
	PrimaryKey  []string
	CursorField string
	// Declared logical types under source names; nil: inferred.
	Schema *arrow.Schema
	// Its seq control column's type, if the source declares one.
	Seq arrow.DataType
	// Decimal columns that arrive as another type instead, by source name:
	// String or Float64.
	Overrides map[string]arrow.DataType
	// Timestamps keep nanoseconds, which the destination must too.
	NanosecondTimestamps bool
	// Columns, by source name, whose values can change on every read while
	// the row doesn't: the hash of a row's values leaves them out.
	VolatileColumns []string
	// Overrides Settings.Require; 0: the pipeline's.
	Require delivery.Level
	// Whether rows with the same content become one; nil: the default
	// delivery.Stream gives.
	Collapse *bool
	// How merge applies deletes; zero: soft.
	Deletes destination.DeleteMode
	// The destination may change a column's type itself when the stream's
	// widens.
	AllowTypeChanges bool
	// One of a transform's outputs that the user's code or a statement
	// writes, whose Replay is exact when every input's is. Its Read is CDC
	// when it's a changelog: merged, from a changelog. A stream a SQL
	// transform passes through isn't.
	Transformed bool
	// Nil: the stream holds nothing back.
	Holds *StreamHolds
	// How its rows are spread over lanes on their way to the writer: what
	// its source gives (plan.SourcePartitioning), and for a statement's
	// output, that past the statement. The zero value is unpartitioned.
	Partitioning plan.Partitioning
	// Its name in the destination, exactly; empty: from Name, by the naming.
	Table string
	// One of a SQL transform's outputs: the stream its statement reads, or
	// the stream itself where it passes through.
	From string
	// A SQL statement's output that replaces a source's stream, of its own
	// name, and so takes that stream's require.
	Replaces bool
	// A stream a SQL transform reads whose rows' time is a column's; nil
	// for none.
	EventTime *EventTime
	// A SQL dedupe's output, as delivery.Stream has it.
	Deduped   bool
	Remembers time.Duration
}

func (s Stream) delivery() delivery.Stream {
	return delivery.Stream{Name: s.Name, Replay: s.Replay, Mode: s.Mode, Keyed: len(s.PrimaryKey) > 0, Require: s.Require, Collapse: s.Collapse, Transformed: s.Transformed,
		Deduped: s.Deduped, Remembers: s.Remembers, Refreshed: s.Deduped && s.Read == source.FullRefresh, DedupeOf: s.From, Replaces: s.Replaces}
}

// configured is how a read of s asks for it, from its start: the columns
// and types Schema declares, as the source's Discover gave them. Never
// Declared: a source compares them with what it finds, and an override
// isn't the source's type.
func (s Stream) configured() source.ConfiguredStream {
	cs := source.ConfiguredStream{Name: s.Name, SyncMode: s.Read, Cursor: s.CursorField, Schema: s.Schema}
	if s.Schema != nil {
		cs.Columns = make([]string, s.Schema.NumFields())
		for i, f := range s.Schema.Fields() {
			cs.Columns[i] = f.Name
		}
	}
	return cs
}

// Declared is Schema with Overrides applied.
func (s Stream) Declared() *arrow.Schema {
	if s.Schema == nil || len(s.Overrides) == 0 {
		return s.Schema
	}
	fields := s.Schema.Fields()
	for i, f := range fields {
		if t, ok := s.Overrides[f.Name]; ok {
			fields[i] = arrow.Field{Name: f.Name, Type: t, Nullable: f.Nullable}
		}
	}
	md := s.Schema.Metadata()
	return arrow.NewSchema(fields, &md)
}

func (s Stream) checkOverrides() error {
	for _, name := range slices.Sorted(maps.Keys(s.Overrides)) {
		if t := s.Overrides[name]; !arrow.TypeEqual(t, arrow.BinaryTypes.String) && !arrow.TypeEqual(t, arrow.PrimitiveTypes.Float64) {
			return fmt.Errorf("stream %q: column %q can't be overridden to %s, only to string or float64", s.Name, name, t)
		}
		var fs []arrow.Field
		if s.Schema != nil {
			fs, _ = s.Schema.FieldsByName(name)
		}
		if len(fs) != 1 || fs[0].Type.ID() != arrow.DECIMAL128 {
			return fmt.Errorf("stream %q: column %q has a type override, but the source doesn't declare it a decimal", s.Name, name)
		}
	}
	return nil
}

type Job struct {
	// Unique per attempt.
	Owner string
	// Identifies the sync. Its attempts don't read again the streams one of
	// them completed. Empty: every attempt reads every stream.
	Sync     string
	Org      string
	Pipeline string
	// The read never ends (a continuous pipeline's).
	Continuous bool
	Log        *checkpoint.Log
	Source     source.Reader
	Streams    []Stream
	// Streams paused on their own: the attempt doesn't read them, and each
	// record it writes carries their state from the record it restored.
	Paused      []Stream
	Destination destination.Destination
	// The destination's schema or dataset; empty for its default.
	Namespace string
	// Tables and columns keep their source names instead of normalized ones.
	KeepSourceNames bool
	SchemaPolicy    SchemaPolicy
	// Where the dataflow keeps records it can't take, as Plan says.
	QuarantineURL string
	// How long the files of committed epochs' quarantined records are
	// kept: the attempt deletes older ones when it starts, and hourly while
	// it runs. Zero: they're kept.
	QuarantineRetention time.Duration
	// Where the dataflow's stateful operators keep their state, as Plan
	// says.
	StateURL string
	// The stateful operators of earlier versions that the pipeline's
	// version changed or dropped, as removing transform.sql drops them all:
	// an attempt drops their state from the record it restores.
	DroppedOperators []string
	// Infinite dates and timestamps are quarantined instead of clamped.
	UnfitInfinity bool
	Dataflow      Dataflow
	Settings      delivery.Settings
	Logger        *slog.Logger
	// Called on the coordinator's goroutine after each epoch commits. It
	// must not block.
	OnCommit func(epoch uint64)
	// Counts what its source emits. Nil: nothing does.
	Meter *resources.Meter
	// Called after an epoch commits with the schemas that changed since the
	// last call, the source's streams' and a transform's outputs' apart, the
	// attempt's first holding every one. Each is an Arrow IPC stream holding
	// only the schema. It must not block.
	OnSchemas func(e destination.Epoch, schemas, outputs map[string][]byte)
	// Called after an epoch commits, and after OnSchemas, with its record,
	// which it must not modify, the rows each stream's apply didn't insert
	// because of dedupe, and the cells each stream, or a SQL transform's
	// output, held in the epoch. It must not block.
	OnCheckpoint func(rec *checkpoint.Record, collapsed, held map[string]uint64)
	// Closing it stops the attempt at its next checkpoint with ErrDrained,
	// unless the read has already ended, in which case it finishes.
	Drain <-chan struct{}
	// Records kept along the checkpoint chain, at least 2. Zero: 10.
	KeepRecords int
	// Gets what the source reports of its progress. Nil: dropped.
	Progress *Progress
	// Where the dataflow stages epochs for a destination with
	// destination.DeliveryStaged, which needs one.
	Staging Staging
	// The user's code between the source and the destination; nil for
	// none. With one, Streams are its inputs, and Outputs, which it needs,
	// the destination's streams.
	Transform Transform
	Outputs   []Stream
	// SQL the engine runs; nil for none. With it, Streams are its inputs,
	// and Outputs, which it needs, the destination's streams.
	SQL *SQLTransform
	// The user's Flink job between the source and the destination of a
	// continuous pipeline; nil for none. With one, Outputs are the
	// destination's streams, and Bridge serves the job.
	Flink  Flink
	Bridge Bridge
	// How long the job may run without a reader on every stream and a sink
	// on every output, from its enumerator's hello. Zero: a minute.
	FlinkConnectTimeout time.Duration
	// Where the dataflow keeps held values; empty: nothing is held.
	HeldURL string
	// Holds released or discarded since they started.
	Releases []Release
	// Streams to read again from the start, oldest first. The attempt takes
	// those newer than its restored record's, and its records carry the
	// newest it took.
	Resets []Reset
	// What the attempt does when the record HEAD points to can't be read.
	Rewind Rewind
	// Called once the attempt restarted from the record before HEAD's, which
	// couldn't be read. It must not block.
	OnRewind func(Rewound)
	// The most lanes the attempt runs; 0: one. It runs no more than
	// it has splits to read, and has as many writer lanes, up to what the
	// destination takes.
	Lanes int
	// The pipeline's key groups; 0: checkpoint.KeyGroups. A restore from a
	// record with another count fails.
	KeyGroups int
	// Set: the attempt runs on workers, and this runner coordinates it
	// (OnWorkers says which jobs can). Nil: it runs here.
	Workers *Workers
	// Columns the destination refused in an earlier attempt of this call.
	refused []RefusedColumn
	// A worker's writer lanes, as its assignment gives them; 0: as many as
	// the lanes and the destination allow.
	writers int
}

// lanes are at most the key groups, so each lane owns one or more.
func (j *Job) lanes() int { return min(max(j.Lanes, 1), j.keyGroups()) }

// Reset is a request to read streams again from the start.
type Reset struct {
	// Ordered by creation.
	ID string
	// Empty: every stream.
	Streams []string
}

// Rewind says whether an attempt that can't read the record HEAD points to
// restarts from the one before it, which delivers that record's epoch
// again.
type Rewind struct {
	Policy RewindPolicy
	// A person's approval, for RewindAny.
	Approval string
}

type RewindPolicy int

const (
	// The attempt fails with CHECKPOINT_CORRUPT.
	RewindNever RewindPolicy = iota
	// Only if delivering the epoch again keeps every stream's guarantee:
	// it's merged, deduped at apply, or delivered at least once anyway.
	RewindSafe
	// Whatever it does to the streams' guarantees.
	RewindAny
)

// Rewound is a restart from the record before an unreadable one.
type Rewound struct {
	Unreadable checkpoint.RecordRef
	// Nil: there was none before it, and the read started again.
	Restored *checkpoint.RecordRef
	Reason   string
	Approval string
}

// inTurn says a stream's frames can go to the lanes in turn: it has no key
// to keep together, and its destination puts rows in tables, whose order
// doesn't follow what a stream emits. A log keeps a split's order, as a
// partition's or a shard's matters there. A destination whose lanes commit
// on their own has each split's rows on one, so a redo can find them, and
// a stream with event time, so each split's watermark is one lane's.
func (j *Job) inTurn(s Stream) bool {
	caps := j.Destination.Capabilities()
	return j.lanes() > 1 && len(s.PrimaryKey) == 0 && caps.Class == destination.StageAndApply && !caps.LaneCommits && s.EventTime == nil
}

// canResplit says the source splits a running split's remainder. Not where
// the destination's lanes commit on their own: a redo reads a split again
// as its epoch read it, which a split made since doesn't.
func (j *Job) canResplit(ctx context.Context) bool {
	if j.Destination.Capabilities().LaneCommits {
		return false
	}
	rs, ok := j.Source.(source.Resplitter)
	if !ok {
		return false
	}
	if c, ok := rs.(interface{ Resplits(context.Context) bool }); ok {
		return c.Resplits(ctx)
	}
	return true
}

// settleLanes bounds the attempt's lanes by the splits there are to read,
// unless a stream is read in splits by a source that can make more, and
// records them, with that bound, on the attempt's meter.
func (j *Job) settleLanes(ctx context.Context, splits map[string][]checkpoint.SplitState, done map[string]bool) {
	limit := j.laneLimit(ctx, splits, done)
	if limit > 0 {
		j.Lanes = min(j.lanes(), limit)
	}
	j.Meter.SetLanes(j.lanes(), limit)
}

// laneLimit is the most lanes the attempt could use: its open splits, or 0
// if its source splits running splits. Spark and Flink transforms run one
// lane.
func (j *Job) laneLimit(ctx context.Context, splits map[string][]checkpoint.SplitState, done map[string]bool) int {
	if j.ownCode() {
		return 1
	}
	open, inParts := 0, false
	for _, s := range j.Streams {
		if done[s.Name] {
			continue
		}
		for _, sp := range splits[s.Name] {
			if !sp.Complete {
				open++
				inParts = inParts || sp.ID != checkpoint.WholeStream
			}
		}
	}
	if inParts && j.canResplit(ctx) {
		return 0
	}
	return max(open, 1)
}

// writerLanes are the attempt's, or a worker's. On one pod, a destination
// whose lanes commit on their own gets one, whose recovery rolls an epoch
// back whole.
func (j *Job) writerLanes() int {
	caps := j.Destination.Capabilities()
	switch {
	case j.writers > 0:
		return j.writers
	case caps.LaneCommits:
		return 1
	}
	return min(j.lanes(), caps.Lanes())
}

func (j *Job) keyGroups() int { return cmp.Or(j.KeyGroups, checkpoint.KeyGroups) }

// transformed: the user's code runs between the source and the destination.
func (j *Job) transformed() bool { return j.ownCode() || j.SQL != nil }

// ownCode: the user's Spark or Flink code runs between the source and the
// destination.
func (j *Job) ownCode() bool { return j.Transform != nil || j.Flink != nil }

// keepsState: the SQL has stateful operators, whose state the records name.
func (j *Job) keepsState() bool { return j.SQL != nil && len(j.SQL.Operators) > 0 }

// sinkStreams are the destination's streams.
func (j *Job) sinkStreams() []Stream {
	if j.transformed() {
		return j.Outputs
	}
	return j.Streams
}

// Staging keeps the epochs staged for a destination with
// destination.DeliveryStaged: the dataflow writes them below URL, and the
// destination reads the files it was handed.
type Staging interface {
	URL() string
	// Hand lets the destination read a stream's files of epoch e.
	Hand(e destination.Epoch, stream string, files []destination.StagedFile) error
	// Flush writes the latest delivery cursor the destination saved for e,
	// if it isn't written yet.
	Flush(ctx context.Context, e destination.Epoch) error
	// Drop deletes what was staged for e, and its cursor.
	Drop(ctx context.Context, e destination.Epoch) error
	// Sweep deletes what's staged except keep's epoch and generation gen's
	// epochs after it, and returns how many objects it deleted.
	Sweep(ctx context.Context, keep destination.Epoch, gen uint64) (int, error)
}

// ErrDrained: the attempt stopped at a checkpoint because Job.Drain closed.
var ErrDrained = errors.New("runner: drained at a checkpoint")

type Result struct {
	Generation uint64
	Recovery   destination.Recovery
	// The epoch the attempt resumed from; 0 from the beginning.
	Restored uint64
	// Epochs committed by this attempt.
	Committed int
	// The last epoch committed, or Restored.
	Last uint64
}

const defaultKeepRecords = 10

// commitAttempts bounds in-process retries of the idempotent commit steps.
// Recovery in the next attempt finishes what still fails.
const commitAttempts = 4

// RunAttempt runs one attempt of a bounded sync: claim, recover HEAD's epoch,
// then read until every stream is complete, committing along the way. If
// the destination refuses columns before an epoch is recorded, it runs
// another attempt at once that holds them; one it refuses again, or one
// that can't be held, fails it with SCHEMA_DRIFT.
func RunAttempt(ctx context.Context, job Job) (Result, error) {
	for {
		res, err := runAttempt(ctx, job)
		// A fenced attempt's refusal stays in its error, but another claim
		// would fence the attempt that took over.
		if errors.Is(err, checkpoint.ErrFenced) {
			return res, err
		}
		var re *RefusedError
		if !errors.As(err, &re) {
			return res, err
		}
		for _, c := range re.Columns {
			if slices.ContainsFunc(job.refused, func(r RefusedColumn) bool { return r.Stream == c.Stream && r.Column == c.Column }) {
				return res, errs.Wrap(errs.SchemaDrift, err, "runner: refused again after holding it")
			}
			if !slices.ContainsFunc(job.sinkStreams(), func(s Stream) bool { return s.Name == c.Stream && job.holdsOn(s) }) {
				return res, errs.Wrap(errs.SchemaDrift, err, "runner: the stream doesn't hold columns")
			}
			if c.NotHeld != "" {
				return res, c.unheld()
			}
		}
		job.refused = append(job.refused, re.Columns...)
		if job.Logger != nil {
			job.Logger.Info("holding refused columns; starting another attempt", "err", re)
		}
	}
}

func runAttempt(ctx context.Context, job Job) (res Result, err error) {
	if err := job.validate(); err != nil {
		return res, err
	}
	if job.Workers != nil {
		if err := job.checkWorkers(); err != nil {
			return res, err
		}
	}
	if job.Flink != nil {
		return runFlink(ctx, job)
	}
	log := job.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	log = log.With("pipeline", job.Pipeline, "owner", job.Owner)
	if job.Progress != nil {
		live.Store(job.Progress, struct{}{})
		defer live.Delete(job.Progress)
	}

	rctx, span := tracer.Start(ctx, "recover", trace.WithAttributes(attribute.String("openetl.pipeline", job.Pipeline)))
	// Ended before the epochs start; a later End is ignored.
	defer func() { endSpan(span, err) }()
	sess, err := job.Log.Claim(rctx, job.Owner)
	if err != nil {
		return res, err
	}
	// An attempt that fails once another has claimed the pipeline was fenced,
	// whatever it failed on: staging the other's recovery dropped, or a
	// source connection the other took over.
	defer func() {
		if err == nil || errors.Is(err, ErrDrained) || errors.Is(err, checkpoint.ErrFenced) || errors.Is(err, destination.ErrFenced) {
			return
		}
		if ferr := sess.Check(context.WithoutCancel(ctx)); errors.Is(ferr, checkpoint.ErrFenced) {
			err = fmt.Errorf("%w; the attempt failed with: %w", ferr, err)
		}
	}()
	res.Generation = sess.Generation()
	log = log.With("generation", res.Generation)

	at, err := job.load(rctx, sess, log)
	if err != nil {
		return res, err
	}
	head, prev, prevErr, rewound, forced := at.head, at.prev, at.prevErr, at.rewound, at.forced
	if job.Workers != nil {
		return job.coordinate(ctx, rctx, span, sess, at, res, log)
	}
	canForce := job.canForce()
	// After a rewind, the restored record's epoch is applied, and the
	// destination may have dropped its markers since, so only the fence is
	// raised.
	recovering := head
	if rewound != nil {
		recovering = nil
	}
	// Where the destination's lanes commit on their own, each committable is
	// settled on a writer of its own lane, before lane 0 opens.
	byLane := settlesByLane(job.Destination.Capabilities(), recovering)
	var settled destination.Recovery
	if byLane {
		every := make([]int, len(recovering.Committables))
		for i := range every {
			every[i] = i
		}
		rs, err := job.settleCommittables(rctx, res.Generation, recovering, prev, every, forced, log)
		if err != nil {
			return res, err
		}
		if settled, err = settledAs(rs); err != nil {
			return res, err
		}
	}
	ws := make([]destination.Writer, 0, job.writerLanes())
	defer func() {
		for i, w := range ws {
			if cerr := w.Close(context.WithoutCancel(ctx)); err == nil && cerr != nil {
				err = fmt.Errorf("runner: close destination lane %d: %w", i, cerr)
			}
		}
	}()
	w, err := job.Destination.Open(rctx, job.openConfig(res.Generation, forced, 0))
	if err != nil {
		return res, fmt.Errorf("runner: open destination: %w", err)
	}
	ws = append(ws, w)

	var e destination.Epoch
	var staged []destination.Staged
	applied := map[string]*arrow.Schema{}
	var limits map[string]destination.TableLimits
	if recovering != nil {
		if !byLane {
			e, staged = destination.Epoch{Generation: head.Generation, N: head.Epoch}, committables(head)
		}
		a, err := job.applyRecorded(rctx, w, applied, recovering)
		if err != nil {
			return res, err
		}
		limits = a.Limits
	}
	if job.staged() && recovering != nil {
		if err := handOver(rctx, job.Staging, w, e, stagedFiles(head.Files)); err != nil {
			return res, err
		}
	}
	if res.Recovery, err = w.Recover(rctx, res.Generation, e, staged); err != nil {
		return res, fmt.Errorf("runner: recover epoch %d: %w", e.N, err)
	}
	if byLane {
		res.Recovery = settled
	}
	if job.staged() && recovering != nil {
		flush(rctx, job.Staging, e, log)
	}
	restored := head
	if res.Recovery == destination.Lost {
		if prevErr != nil {
			return res, errs.Wrap(errs.CheckpointCorrupt, prevErr, fmt.Sprintf("runner: the destination lost epoch %d, and the checkpoint before it can't be read", e.N))
		}
		// Safe because the epoch never became visible, and upstream is
		// acknowledged at most up to the previous record.
		if err := sess.RewindTo(rctx, prev); err != nil {
			return res, err
		}
		restored = prev
	}
	restored, reset, resetStreams := job.restoring(restored, log)
	if restored != nil {
		res.Restored = restored.Epoch
	}
	log.Debug("attempt recovered", "recovery", res.Recovery.String(), "restored", res.Restored)
	done := job.doneStreams(restored)
	splits, err := job.readSplits(rctx, restored, done)
	if err != nil {
		return res, err
	}
	job.settleLanes(rctx, splits, done)
	// The other lanes open behind the fence lane 0 raised.
	for lane := 1; lane < job.writerLanes(); lane++ {
		lw, err := job.Destination.Open(rctx, job.openConfig(res.Generation, forced, lane))
		if err != nil {
			return res, fmt.Errorf("runner: open destination lane %d: %w", lane, err)
		}
		ws = append(ws, lw)
	}
	prune(rctx, sess, restored, job.keep(), job.Staging, job.HeldURL != "", log)
	pruneQuarantine(rctx, sess, restored, job.QuarantineRetention, log)
	holds, holdPlans, err := job.startHolds(rctx, restored, limits)
	if err != nil {
		return res, err
	}
	span.SetAttributes(attribute.Int64("openetl.generation", ints.Int64Clamped(res.Generation)), attribute.String("openetl.recovery", res.Recovery.String()), attribute.Int64("openetl.epoch", ints.Int64Clamped(res.Restored)))
	span.End()

	c := &coordinator{job: &job, sess: sess, w: w, ws: ws, log: log, res: &res, pending: make(map[uint64]*epochState), applied: applied, reset: reset,
		resetStreams: resetStreams, reported: map[string]*arrow.Schema{}, reportedOutputs: map[string]*arrow.Schema{}, measures: map[string]metric.MeasurementOption{},
		holds: holds, holdPlans: holdPlans, windows: checkpoint.KeptWindows(restored)}
	for _, p := range holdPlans {
		c.replaying = c.replaying || p.Replay != nil
	}
	if restored != nil && len(restored.Files) > 0 {
		c.lastStaged = destination.Epoch{Generation: restored.Generation, N: restored.Epoch}
	}
	if job.transformed() {
		c.outputSchemas = outputSchemas(restored)
	}
	if job.Transform != nil {
		// Stopped even if it didn't start: a submission whose outcome is
		// unknown may be running.
		defer func() {
			if serr := job.Transform.Stop(context.WithoutCancel(ctx)); serr != nil {
				log.Warn("stopping the transform failed", "err", serr)
			}
		}()
		if err := job.Transform.Start(ctx, res.Generation); err != nil {
			return res, fmt.Errorf("runner: start the transform: %w", err)
		}
	}
	return res, c.run(ctx, restored, canForce, splits, done)
}

// loaded is where an attempt starts.
type loaded struct {
	// The record HEAD points to, or the one before it after a rewind; nil
	// for none.
	head *checkpoint.Record
	// The record before head, needed if the destination reports head's epoch
	// lost; nil with prevErr if it can't be read, which fails the attempt
	// only then.
	prev    *checkpoint.Record
	prevErr error
	rewound *Rewound
	// The streams a record that may be restored was forced on.
	forced map[string]bool
}

// load reads where the claimed attempt starts.
func (j *Job) load(ctx context.Context, sess *checkpoint.Session, log *slog.Logger) (loaded, error) {
	var at loaded
	head, err := sess.Load(ctx)
	if errors.Is(err, checkpoint.ErrUnreadable) {
		head, at.rewound, err = j.rewind(ctx, sess, err)
	}
	if err != nil {
		return at, err
	}
	if head != nil && head.KeyGroupCount() != j.keyGroups() {
		return at, errs.New(errs.ConfigInvalid, "runner: the pipeline has %d key groups, and its checkpoint %d-g%d has %d", j.keyGroups(), head.Epoch, head.Generation, head.KeyGroupCount())
	}
	at.head = head
	if head != nil && head.Previous != nil {
		if at.prev, err = j.Log.Record(ctx, *head.Previous); errors.Is(err, checkpoint.ErrUnreadable) {
			at.prev, at.prevErr = nil, err
		} else if err != nil {
			return at, err
		}
	}

	// Either record may become the restore point, so dedupe conservatively.
	at.forced = make(map[string]bool)
	for _, r := range []*checkpoint.Record{head, at.prev} {
		if r != nil {
			for _, s := range r.Forced {
				at.forced[s] = true
			}
		}
	}
	if rw := at.rewound; rw != nil {
		// The unreadable record's epoch was delivered, and is read again.
		for _, s := range j.Streams {
			at.forced[s.Name] = true
		}
		markForced(head, j.Streams)
		if j.OnRewind != nil {
			j.OnRewind(*rw)
		}
		log.Warn("restarted from the checkpoint before the one HEAD pointed to, which can't be read", "unreadable", rw.Unreadable, "reason", rw.Reason)
	}
	return at, nil
}

// rewind restarts from the record before HEAD's, which can't be read (cause),
// if the job lets it, and returns that record. It fails with
// CHECKPOINT_CORRUPT if it doesn't.
func (j *Job) rewind(ctx context.Context, sess *checkpoint.Session, cause error) (*checkpoint.Record, *Rewound, error) {
	h := sess.Head()
	at := *h.Record
	fail := func(format string, args ...any) error {
		return errs.Wrap(errs.CheckpointCorrupt, cause, fmt.Sprintf("runner: the checkpoint the pipeline resumes from, %d-g%d, can't be read; ", at.Epoch, at.Generation)+fmt.Sprintf(format, args...))
	}
	before, known := h.Before()
	if !known {
		return nil, nil, fail("HEAD doesn't name the checkpoint before it, as one written by an older runner doesn't, so it can't restart from that")
	}
	switch j.Rewind.Policy {
	case RewindNever:
		return nil, nil, fail("restarting from the checkpoint before it delivers its epoch again, which the pipeline's heal mode leaves to a person")
	case RewindSafe:
		if lowered := j.replayLowers(); len(lowered) > 0 {
			return nil, nil, fail("restarting from the checkpoint before it would deliver its epoch again, and %s would get rows twice, below the guarantee they require", quoteList(lowered))
		}
	}
	var prev *checkpoint.Record
	if before != nil {
		var err error
		if prev, err = j.Log.Record(ctx, *before); errors.Is(err, checkpoint.ErrUnreadable) {
			return nil, nil, fail("nor can the one before it (%v)", err)
		} else if err != nil {
			return nil, nil, err
		}
	}
	if err := sess.RewindTo(ctx, prev); err != nil {
		return nil, nil, err
	}
	rw := &Rewound{Unreadable: at, Reason: cause.Error(), Approval: j.Rewind.Approval}
	if prev != nil {
		ref := prev.Ref()
		rw.Restored = &ref
	}
	return prev, rw, nil
}

// replayLowers are the streams whose guarantee rows read twice would lower,
// sorted.
func (j *Job) replayLowers() []string {
	var out []string
	for name, ok := range j.canForce() {
		if !ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = strconv.Quote(n)
	}
	if len(q) == 1 {
		return "stream " + q[0]
	}
	return "streams " + strings.Join(q[:len(q)-1], ", ") + " and " + q[len(q)-1]
}

// markForced marks the open splits of rec's streams that the attempt reads
// as forced: restoring from rec reads rows again that may be applied. A
// paused stream isn't read, so it keeps its marks.
func markForced(rec *checkpoint.Record, streams []Stream) {
	if rec == nil {
		return
	}
	for _, s := range streams {
		name := s.Name
		if _, ok := rec.Streams[name]; !ok {
			continue
		}
		splits := rec.Splits(name)
		for i := range splits {
			splits[i].Forced = splits[i].Forced || !splits[i].Complete
		}
		rec.SetSplits(name, splits)
	}
}

// reset returns rec with the positions and watermarks of the streams of
// resets newer than its own dropped, as a copy, the newest reset it then
// carries, and those streams. A stream keeps its schema and holds: the
// destination still has them. A paused stream is reset too, so it carries no position and reads
// from the start once it's resumed. The state of a statement that reads one
// goes too, so the statement builds it again from the new read, and so does
// state no statement of the job keeps, which the engine wouldn't restore.
func (j *Job) reset(rec *checkpoint.Record) (*checkpoint.Record, string, []string) {
	var taken string
	if rec != nil {
		taken = rec.Reset
	}
	newest, all := taken, false
	want := map[string]bool{}
	for _, r := range j.Resets {
		if r.ID <= taken {
			continue
		}
		newest = max(newest, r.ID)
		all = all || len(r.Streams) == 0
		for _, s := range r.Streams {
			want[s] = true
		}
	}
	if newest == taken {
		return rec, taken, nil
	}
	var streams []string
	for _, s := range slices.Concat(j.Streams, j.Paused) {
		if all || want[s.Name] {
			streams = append(streams, s.Name)
		}
	}
	if rec == nil {
		return nil, newest, streams
	}
	cp := j.restart(rec, streams)
	cp.Reset = newest
	return cp, newest, streams
}

// restart is rec as an attempt that reads streams again from the start
// restores it, a copy: without their positions, the state of the
// statements that read them, under their IDs or aliases, or the state no
// statement keeps. The versions of their records stay, as their schemas
// do.
func (j *Job) restart(rec *checkpoint.Record, streams []string) *checkpoint.Record {
	cp := *rec
	cp.Streams = maps.Clone(rec.Streams)
	cp.Forced, cp.Reread = slices.Clone(rec.Forced), slices.Clone(rec.Reread)
	for _, name := range streams {
		st, ok := cp.Streams[name]
		if !ok {
			continue
		}
		st.State, st.Splits, st.Complete, st.ReadStart, st.Watermark = nil, nil, false, 0, nil
		st.Floor, st.Closed = nil, nil
		cp.Streams[name] = st
		cp.Forced = slices.DeleteFunc(cp.Forced, func(s string) bool { return s == name })
		cp.Reread = slices.DeleteFunc(cp.Reread, func(s string) bool { return s == name })
	}
	kept := map[string]bool{}
	if j.SQL != nil {
		for _, op := range j.SQL.Operators {
			for _, id := range append([]string{op}, j.SQL.Aliases[op]...) {
				kept[id] = true
			}
		}
		for _, e := range j.SQL.Expected {
			if e.Operator != "" && slices.Contains(streams, e.Input) {
				for _, id := range append([]string{e.Operator}, j.SQL.Aliases[e.Operator]...) {
					kept[id] = false
				}
			}
		}
	}
	cp.Snapshots = slices.DeleteFunc(slices.Clone(rec.Snapshots), func(s checkpoint.Snapshot) bool { return !kept[s.Operator] })
	return &cp
}

// doneStreams are those a retry within the sync doesn't read again.
func (j *Job) doneStreams(restored *checkpoint.Record) map[string]bool {
	return doneIn(restored, j.Sync)
}

// doneIn are the streams that an attempt of sync, restoring restored,
// doesn't read again: those that completed earlier in the sync.
func doneIn(restored *checkpoint.Record, sync string) map[string]bool {
	done := map[string]bool{}
	if restored != nil && sync != "" && restored.Sync == sync {
		for name, st := range restored.Streams {
			done[name] = st.Complete
		}
	}
	return done
}

// openConfig is the destination's for writer lane lane of generation gen.
// forced are the streams a record that may be restored was forced on.
func (j *Job) openConfig(gen uint64, forced map[string]bool, lane int) destination.OpenConfig {
	caps := j.Destination.Capabilities()
	cfg := destination.OpenConfig{Pipeline: j.Pipeline, Generation: gen, Scope: j.Settings.Scope, Namespace: j.Namespace, CommitInterval: j.Settings.CommitInterval,
		Lane: lane}
	for _, s := range j.sinkStreams() {
		cfg.Streams = append(cfg.Streams, destination.Stream{
			Name:             s.Name,
			Mode:             s.Mode,
			PrimaryKey:       s.PrimaryKey,
			Dedupe:           delivery.Dedupe(caps, s.delivery(), j.Settings.Require, forced[s.Name] || s.Transformed && len(forced) > 0),
			Deletes:          s.Deletes,
			AllowTypeChanges: s.AllowTypeChanges,
		})
	}
	return cfg
}

// canForce says, by stream, whether a barrier may be forced on it.
func (j *Job) canForce() map[string]bool {
	caps := j.Destination.Capabilities()
	// A barrier forced on any input makes every output superset.
	outputsCanForce := true
	for _, o := range j.Outputs {
		outputsCanForce = outputsCanForce && delivery.CanForce(caps, o.delivery(), j.Settings.Require)
	}
	canForce := make(map[string]bool, len(j.Streams))
	for _, s := range j.Streams {
		canForce[s.Name] = delivery.CanForce(caps, s.delivery(), j.Settings.Require)
		if j.transformed() {
			canForce[s.Name] = outputsCanForce
		}
	}
	return canForce
}

// Lowered is the level of the rows a stream reads again after a restore from
// a forced barrier, and the one planned for it.
type Lowered struct{ Level, Planned delivery.Level }

// Lowered says, by stream, the level of the rows it reads again after a
// restore from a forced barrier, where that's below its planned level.
func (j *Job) Lowered() map[string]Lowered {
	caps, require := j.Destination.Capabilities(), j.Settings.Require
	lowered := func(of []Stream) (Lowered, bool) {
		l, ok := Lowered{delivery.ExactlyOnce, delivery.ExactlyOnce}, false
		for _, s := range of {
			planned := delivery.PlanStream(caps, s.delivery(), require).Level
			if got := delivery.PlanStream(caps, s.delivery().Forced(require), require).Level; got < planned {
				l, ok = Lowered{min(l.Level, got), min(l.Planned, planned)}, true
			}
		}
		return l, ok
	}
	out := map[string]Lowered{}
	for _, s := range j.Streams {
		of := []Stream{s}
		if j.transformed() {
			// An input read again makes every output superset.
			of = j.Outputs
		}
		if l, ok := lowered(of); ok {
			out[s.Name] = l
		}
	}
	return out
}

// outputSchemas are a record's outputs' schemas; nil without a record.
func outputSchemas(r *checkpoint.Record) map[string][]byte {
	if r == nil {
		return nil
	}
	schemas := make(map[string][]byte, len(r.Outputs))
	for name, o := range r.Outputs {
		if o.Schema != nil {
			schemas[name] = o.Schema
		}
	}
	return schemas
}

func (j *Job) keep() int { return cmp.Or(j.KeepRecords, defaultKeepRecords) }

func (j *Job) staged() bool {
	return j.Destination.Capabilities().Delivery == destination.DeliveryStaged
}

// prune is best effort: a later prune deletes what it leaves. Only
// restored's epoch can be recovered again, so it's the one whose staging is
// kept, with whatever this attempt stages after it.
func prune(ctx context.Context, sess *checkpoint.Session, restored *checkpoint.Record, keep int, staging Staging, held bool, log *slog.Logger) {
	if n, err := sess.Prune(ctx, restored, keep); err != nil {
		log.Warn("pruning the checkpoint log failed", "deleted", n, "err", err)
	} else if n > 0 {
		log.Debug("pruned the checkpoint log", "deleted", n)
	}
	if held {
		if n, err := sess.PruneHeld(ctx, restored); err != nil {
			log.Warn("pruning held values failed", "deleted", n, "err", err)
		} else if n > 0 {
			log.Debug("pruned held values", "deleted", n)
		}
	}
	if staging == nil {
		return
	}
	var e destination.Epoch
	if restored != nil {
		e = destination.Epoch{Generation: restored.Generation, N: restored.Epoch}
	}
	if n, err := staging.Sweep(ctx, e, sess.Generation()); err != nil {
		log.Warn("sweeping staged epochs failed", "deleted", n, "err", err)
	} else if n > 0 {
		log.Debug("swept staged epochs", "deleted", n)
	}
}

// How often a long attempt deletes the quarantine files past their
// retention after it starts.
const quarantinePruneEvery = time.Hour

// pruneQuarantine deletes the quarantine files of epochs up to restored's
// written more than retention ago; nothing if retention is zero. It's best
// effort, as prune is.
func pruneQuarantine(ctx context.Context, sess *checkpoint.Session, restored *checkpoint.Record, retention time.Duration, log *slog.Logger) {
	if retention <= 0 {
		return
	}
	if n, err := sess.PruneQuarantine(ctx, restored, time.Now().Add(-retention)); err != nil {
		log.Warn("deleting quarantine files past their retention failed", "deleted", n, "err", err)
	} else if n > 0 {
		log.Info("deleted quarantine files past their retention", "deleted", n, "retention", retention)
	}
}

// handOver lets the destination read an epoch's staged files, and hands them
// to its writer, stream by stream.
func handOver(ctx context.Context, staging Staging, w destination.Writer, e destination.Epoch, files map[string][]destination.StagedFile) error {
	sw, ok := w.(destination.StagedWriter)
	if !ok {
		return errs.New(errs.Internal, "runner: the destination loads staged epochs, and its writer takes no files")
	}
	for _, stream := range slices.Sorted(maps.Keys(files)) {
		if err := staging.Hand(e, stream, files[stream]); err != nil {
			return fmt.Errorf("runner: epoch %d: %w", e.N, err)
		}
		if err := sw.WriteStaged(ctx, e, stream, files[stream]); err != nil {
			return fmt.Errorf("runner: hand over %s in epoch %d: %w", stream, e.N, err)
		}
	}
	return nil
}

// flush is best effort: the cursor is a hint, and a lost one only means the
// next attempt delivers more again.
func flush(ctx context.Context, staging Staging, e destination.Epoch, log *slog.Logger) {
	if err := retry(ctx, func() error { return staging.Flush(ctx, e) }, nil); err != nil {
		log.Warn("writing the delivery cursor failed", "epoch", e.N, "err", err)
	}
}

// readSplits are each stream's splits as the attempt starts: a read it
// continues, or one that completed earlier in the sync (done), keeps its
// restored splits, and a read that starts gets the source's, from where the
// last one's ended.
func (j *Job) readSplits(ctx context.Context, restored *checkpoint.Record, done map[string]bool) (map[string][]checkpoint.SplitState, error) {
	return j.startSplits(restored, done, j.readKinds(), j.readTargets(), func(s Stream, ended []source.Split) ([]checkpoint.SplitState, error) {
		splits, err := j.newSplits(ctx, s, ended)
		if err != nil {
			return nil, err
		}
		var out []checkpoint.SplitState
		for _, sp := range splits {
			out = append(out, checkpoint.SplitState{ID: sp.ID, State: sp.State})
		}
		return out, nil
	})
}

// startSplits are each stream's splits as an attempt that restores
// restored, and starts reads as kinds and targets have them, starts: a read
// it continues, or one that completed earlier in the sync (done), keeps its
// restored splits, and a read that starts gets those fresh gives it, from
// the last read's endedSplits, with the last read's watermarks carried. The
// floors of an attempt's lanes are these splits'.
func (j *Job) startSplits(restored *checkpoint.Record, done map[string]bool, kinds map[string]checkpoint.ReadKind, targets map[string]*checkpoint.ReadTarget,
	fresh func(s Stream, ended []source.Split) ([]checkpoint.SplitState, error),
) (map[string][]checkpoint.SplitState, error) {
	out := make(map[string][]checkpoint.SplitState, len(j.Streams))
	for _, s := range j.Streams {
		prev, starts := j.startsRead(restored, done, s, kinds[s.Name], targets[s.Name])
		if !starts {
			out[s.Name] = prev
			continue
		}
		splits, err := fresh(s, endedSplits(kinds[s.Name], restored, s.Name))
		if err != nil {
			return nil, err
		}
		out[s.Name] = carryMarks(s.EventTime, prev, splits)
	}
	return out, nil
}

// endedSplits are where the last read of stream ended, its splits in
// restored, as a read of kind that starts goes on from them. They're nil if
// it never was; for a full refresh or an overwrite, whose read must hold
// the whole stream, even from a source that goes on from where it last
// stopped; and where the last read didn't complete and started as another
// kind, so it ended nowhere a read can go on from.
func endedSplits(kind checkpoint.ReadKind, restored *checkpoint.Record, stream string) []source.Split {
	if restored == nil || kind != checkpoint.ReadOn {
		return nil
	}
	prev := restored.Splits(stream)
	if st := restored.Streams[stream]; prev == nil || !st.Complete && st.ReadKind != kind {
		return nil
	}
	ended := make([]source.Split, 0, len(prev))
	for _, sp := range prev {
		ended = append(ended, source.Split{ID: sp.ID, State: sp.State})
	}
	return ended
}

// startsRead returns a stream's splits in restored, and whether its read
// starts in the attempt, which starts it as kind, an overwrite of target:
// it doesn't continue one, nor did it complete earlier in the sync (done).
// An unfinished read that started as another kind is not continued: one
// that went on from the last read holds less than a full refresh or an
// overwrite needs, and the rows of one written as it read are not in an
// overwrite, nor those of an overwrite in the table. Nor is an overwrite of
// other tables: a destination keeps what an overwrite wrote with the table
// it replaces, so the new table would get only the rows read since.
func (j *Job) startsRead(restored *checkpoint.Record, done map[string]bool, s Stream, kind checkpoint.ReadKind, target *checkpoint.ReadTarget) ([]checkpoint.SplitState, bool) {
	var prev []checkpoint.SplitState
	if restored != nil {
		prev = restored.Splits(s.Name)
	}
	// A continuous read follows every split, so one that a bounded read
	// completed means a new read.
	ongoing := prev != nil && goesOn(restored.Streams[s.Name], kind, target) && !(j.Continuous && slices.ContainsFunc(prev, func(sp checkpoint.SplitState) bool { return sp.Complete }))
	return prev, !done[s.Name] && !ongoing
}

// goesOn says an attempt that starts a stream's read as kind, an overwrite
// of target, goes on with the read st records: it hasn't completed, and
// started the same.
func goesOn(st checkpoint.StreamState, kind checkpoint.ReadKind, target *checkpoint.ReadTarget) bool {
	return !st.Complete && st.ReadKind == kind && st.ReadTarget.Equal(target)
}

// readKind is how the job starts a read of s: with no state for a full
// refresh or an overwrite, and otherwise from where the last read ended.
// With a transform, s's read is an overwrite if an output it reaches is
// overwritten.
func (j *Job) readKind(s Stream) checkpoint.ReadKind {
	overwrite := s.Mode == destination.Overwrite
	for _, o := range j.Outputs {
		overwrite = overwrite || o.Mode == destination.Overwrite && (j.SQL == nil || o.From == s.Name)
	}
	switch {
	case overwrite:
		return checkpoint.ReadOverwrite
	case s.Read == source.FullRefresh:
		return checkpoint.ReadWhole
	}
	return checkpoint.ReadOn
}

// readKinds are readKind's of the job's streams, by name.
func (j *Job) readKinds() map[string]checkpoint.ReadKind {
	out := make(map[string]checkpoint.ReadKind, len(j.Streams))
	for _, s := range j.Streams {
		out[s.Name] = j.readKind(s)
	}
	return out
}

// readTarget is what the job's read of s replaces, where it's an
// overwrite: the destination's namespace, and the tables of s, or of the
// outputs that make it an overwrite, as the job names them. Nil for another
// read.
func (j *Job) readTarget(s Stream) *checkpoint.ReadTarget {
	if j.readKind(s) != checkpoint.ReadOverwrite {
		return nil
	}
	t := &checkpoint.ReadTarget{Namespace: j.Namespace, Tables: map[string]string{}, SourceNames: j.KeepSourceNames}
	if s.Mode == destination.Overwrite && !j.transformed() {
		t.Tables[s.Name] = s.Table
	}
	for _, o := range j.Outputs {
		if o.Mode == destination.Overwrite && (j.SQL == nil || o.From == s.Name) {
			t.Tables[o.Name] = o.Table
		}
	}
	return t
}

// readTargets are readTarget's of the job's streams, by name.
func (j *Job) readTargets() map[string]*checkpoint.ReadTarget {
	out := make(map[string]*checkpoint.ReadTarget, len(j.Streams))
	for _, s := range j.Streams {
		out[s.Name] = j.readTarget(s)
	}
	return out
}

// readStarts are when the reads of the job's streams started, in
// microseconds since the Unix epoch: a read that goes on from restored's
// keeps its start, and one that starts has now.
func (j *Job) readStarts(restored *checkpoint.Record, now int64) map[string]int64 {
	out := make(map[string]int64, len(j.Streams))
	for _, s := range j.Streams {
		out[s.Name] = now
		if restored == nil {
			continue
		}
		if st := restored.Streams[s.Name]; st.ReadStart != 0 && goesOn(st, j.readKind(s), j.readTarget(s)) {
			out[s.Name] = st.ReadStart
		}
	}
	return out
}

// newSplits are the splits of a read of s that starts from where the last
// one's ended, nil if it never was.
func (j *Job) newSplits(ctx context.Context, s Stream, ended []source.Split) ([]source.Split, error) {
	splitter, _ := j.Source.(source.Splitter)
	var splits []source.Split
	var err error
	// A Spark or Flink transform's read isn't split, unless its last
	// read was, which only the source knows how to go on from.
	split := len(ended) > 1 || len(ended) == 1 && ended[0].ID != checkpoint.WholeStream
	if splitter != nil && (!j.ownCode() || split) {
		splits, err = splitter.Splits(ctx, source.ConfiguredStream{Name: s.Name, SyncMode: s.Read, Cursor: s.CursorField}, ended)
	} else {
		splits, err = source.Whole(ended)
	}
	if err != nil {
		return nil, fmt.Errorf("runner: the splits of stream %q: %w", s.Name, err)
	}
	return splits, checkSplits(s.Name, splits)
}

func checkSplits(stream string, splits []source.Split) error {
	if len(splits) == 0 {
		return errs.New(errs.Internal, "runner: the source gave stream %q no splits", stream)
	}
	seen := map[string]bool{}
	for _, sp := range splits {
		if seen[sp.ID] {
			return errs.New(errs.Internal, "runner: the source gave stream %q split %q twice", stream, sp.ID)
		}
		seen[sp.ID] = true
	}
	return nil
}

// readRequest reads the splits of every stream not done that haven't
// completed, and streams read whole from their states.
func (j *Job) readRequest(splits map[string][]checkpoint.SplitState, done map[string]bool) source.ReadRequest {
	req := source.ReadRequest{Pipeline: j.Pipeline, Continuous: j.Continuous, Lanes: j.lanes()}
	for _, s := range j.Streams {
		if done[s.Name] {
			continue
		}
		cs := s.configured()
		if ss := splits[s.Name]; len(ss) == 1 && ss[0].ID == checkpoint.WholeStream {
			cs.State = ss[0].State
		} else {
			for _, sp := range ss {
				if !sp.Complete {
					cs.Splits = append(cs.Splits, source.Split{ID: sp.ID, State: sp.State})
				}
			}
		}
		req.Streams = append(req.Streams, cs)
	}
	return req
}

// States are a record's streams' states as an Acknowledger takes them.
func States(rec *checkpoint.Record) (map[string][]byte, map[string][]source.Split) {
	splits := make(map[string][]checkpoint.SplitState, len(rec.Streams))
	for name := range rec.Streams {
		splits[name] = rec.Splits(name)
	}
	return acknowledged(splits)
}

// acknowledged are an epoch's splits as an Acknowledger takes them: the
// states of streams read whole, and the splits of those that aren't.
func acknowledged(splits map[string][]checkpoint.SplitState) (map[string][]byte, map[string][]source.Split) {
	states := map[string][]byte{}
	var split map[string][]source.Split
	for name, ss := range splits {
		if len(ss) == 1 && ss[0].ID == checkpoint.WholeStream {
			states[name] = ss[0].State
			continue
		}
		if split == nil {
			split = map[string][]source.Split{}
		}
		for _, sp := range ss {
			split[name] = append(split[name], source.Split{ID: sp.ID, State: sp.State})
		}
	}
	return states, split
}

// committables are a record's, as the destination takes them.
func committables(r *checkpoint.Record) []destination.Staged {
	out := make([]destination.Staged, len(r.Committables))
	for i, c := range r.Committables {
		out[i] = c
	}
	return out
}

func stagedFiles(m map[string][]checkpoint.StagedFile) map[string][]destination.StagedFile {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string][]destination.StagedFile, len(m))
	for stream, fs := range m {
		for _, f := range fs {
			out[stream] = append(out[stream], destination.StagedFile(f))
		}
	}
	return out
}

func recordFiles(m map[string][]destination.StagedFile) map[string][]checkpoint.StagedFile {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string][]checkpoint.StagedFile, len(m))
	for stream, fs := range m {
		for _, f := range fs {
			out[stream] = append(out[stream], checkpoint.StagedFile(f))
		}
	}
	return out
}

func (j *Job) validate() error { return j.validateRun(true) }

// validateRun checks the job; a worker's needs no log.
func (j *Job) validateRun(log bool) error {
	switch {
	case j.Owner == "":
		return errors.New("runner: job has no owner")
	case log && j.Log == nil || j.Source == nil || j.Destination == nil || j.Dataflow == nil:
		return errors.New("runner: job is missing its log, source, destination or dataflow")
	case len(j.Streams) == 0:
		return errors.New("runner: job has no streams")
	case j.KeepRecords < 0 || j.KeepRecords == 1:
		return fmt.Errorf("runner: the job keeps %d checkpoint records, not at least 2", j.KeepRecords)
	case j.Settings.Require == 0 || j.Settings.Scope == 0:
		return errors.New("runner: job settings need Require and Scope")
	case j.staged() && j.Staging == nil:
		return errs.New(errs.ConfigInvalid, "runner: the destination loads staged epochs, and this runner has nowhere to stage them")
	}
	switch {
	case j.Transform != nil && len(j.Outputs) == 0:
		return errs.New(errs.ConfigInvalid, "runner: the transform has no outputs")
	case j.Transform != nil && j.Continuous:
		return errs.New(errs.ConfigInvalid, "runner: a transform runs in a scheduled pipeline's syncs")
	case j.Flink != nil && (!j.Continuous || j.Transform != nil || j.Bridge == nil || len(j.Outputs) == 0):
		return errs.New(errs.ConfigInvalid, "runner: a Flink job runs in a continuous pipeline, with a bridge and outputs, and without a Spark transform")
	case j.SQL != nil && len(j.Outputs) == 0:
		return errs.New(errs.ConfigInvalid, "runner: the SQL transform has no outputs")
	case j.SQL != nil && (j.Transform != nil || j.Flink != nil):
		return errs.New(errs.ConfigInvalid, "runner: a pipeline has one transform, and this one has SQL and Spark or Flink")
	case !j.transformed() && len(j.Outputs) > 0:
		return errors.New("runner: outputs without a transform")
	case j.lanes() > 1 && j.ownCode():
		return errs.New(errs.ConfigInvalid, "runner: a Spark or Flink transform runs on one lane")
	case j.KeyGroups < 0 || j.KeyGroups&(j.KeyGroups-1) != 0:
		return errs.New(errs.ConfigInvalid, "runner: %d key groups, not a power of two", j.KeyGroups)
	}
	seen := make(map[string]bool)
	for _, s := range j.Streams {
		if seen[s.Name] {
			return errs.New(errs.ConfigInvalid, "runner: stream %q configured twice", s.Name)
		}
		seen[s.Name] = true
		if err := s.checkOverrides(); err != nil {
			return errs.Wrap(errs.ConfigInvalid, err, "runner")
		}
		switch {
		case s.NanosecondTimestamps && j.Transform != nil:
			return errs.New(errs.ConfigInvalid, "runner: stream %q keeps nanosecond timestamps, and Spark keeps only microseconds", s.Name)
		case j.Flink != nil && s.Replay != source.Exact:
			return errs.New(errs.ConfigInvalid, "runner: stream %q doesn't replay exactly from a resume point, which a Flink job's restores need", s.Name)
		case s.NanosecondTimestamps && !j.Destination.Capabilities().NanosecondTimestamps:
			return errs.New(errs.ConfigInvalid, "runner: stream %q keeps nanosecond timestamps, but the destination keeps only microseconds", s.Name)
		}
	}
	if err := j.checkHolds(); err != nil {
		return errs.Wrap(errs.ConfigInvalid, err, "runner")
	}
	clear(seen)
	for _, o := range j.Outputs {
		if seen[o.Name] || !o.Transformed && o.From == "" {
			return errs.New(errs.ConfigInvalid, "runner: output %q configured twice, or not as an output", o.Name)
		}
		seen[o.Name] = true
	}
	streams := make([]delivery.Stream, 0, len(j.sinkStreams()))
	for _, s := range j.sinkStreams() {
		ds := s.delivery()
		switch {
		case j.Flink != nil:
			ds.Engine = "flink"
		case j.SQL != nil:
			ds.Engine = "sql"
		}
		streams = append(streams, ds)
	}
	return errs.Wrap(errs.ConfigInvalid, delivery.Check(j.Destination.Capabilities(), j.Settings, streams), "runner: plan checks")
}

type eventKind uint8

const (
	evPlaced    eventKind = iota + 1 // every stream crossed barrier epoch; complete lists the streams it ended
	evStaged                         // the sink staged epoch
	evReady                          // the dataflow's part of epoch is durable
	evThreshold                      // CommitMaxBytes was reached
	evReadDone                       // Read returned; active says whether anything emitted after barrier epoch is uncommitted
	evCommitted                      // epoch is visible in the destination
	evEmitted                        // the source emitted after barrier epoch was requested; a worker's
	evShared                         // every worker shared epoch, merged in shared
)

type event struct {
	kind  eventKind
	epoch uint64
	lane  int // evStaged's writer lane; with workers, evReadDone's worker
	// evPlaced's: each stream's splits at the barrier.
	splits map[string][]checkpoint.SplitState
	rows   map[string]uint64
	// A worker's evPlaced: the lane of each split that emitted rows in the
	// epoch, laneAll where its rows went to every lane, and where it began.
	splitLanes map[checkpoint.SplitRef]splitRead
	staged     destination.Staged
	ready      *Ready
	active     bool
	shared     *shared
}

// laneAll is the lane of a split whose rows go to the lanes in turn.
const laneAll = -2

type epochState struct {
	requested time.Time
	// When the epoch began: the barrier before it, or the attempt's start.
	began         time.Time
	placed, ready bool
	// Each writer lane's committable, which lanes have staged, and how many.
	descs    []destination.Staged
	stagedOn []bool
	staged   int
	splits   map[string][]checkpoint.SplitState
	rows     map[string]uint64
	flow     *Ready
	// In a Flink pipeline, the Flink checkpoint the epoch ends at.
	flink *checkpoint.FlinkCheckpoint
	// With workers, what each committable holds.
	coverage []checkpoint.Coverage
}

type commitReq struct {
	n  uint64
	st *epochState
}

// coordinator requests barriers and commits each epoch once it is placed and
// staged. Commits run one at a time, in epoch order, on the committer's
// goroutine, so barriers keep being requested while an epoch commits.
type coordinator struct {
	job  *Job
	sess *checkpoint.Session
	// Lane 0's writer, which applies schemas and commits, and every lane's.
	w   destination.Writer
	ws  []destination.Writer
	log *slog.Logger
	res *Result
	// The newest reset the attempt took, which its records carry.
	reset string
	// Owned by the committer: the streams the attempt reads again from the
	// start by the resets it took, which its first record names.
	resetStreams []string

	events      chan event
	commits     chan commitReq
	pump        *sourcePump
	next        uint64 // the next epoch to request
	outstanding bool   // a barrier is being placed
	want        bool   // a commit trigger fired
	readDone    bool
	active      bool // emitted after the last barrier, so a final epoch is needed
	committing  bool
	draining    bool
	drainEpoch  uint64 // the barrier requested after draining began; 0 until then
	pending     map[uint64]*epochState
	committed   uint64                             // the last epoch committed or restored
	ackStates   map[string][]checkpoint.SplitState // owned by the committer: splits of the committed epoch, acked after the next commit
	applied     map[string]*arrow.Schema           // owned by the committer: each sink stream's schema last applied
	reported    map[string]*arrow.Schema           // owned by the committer: each stream's schema last passed to OnSchemas
	// Owned by the committer: each output's schema last passed to OnSchemas.
	reportedOutputs map[string]*arrow.Schema
	// The restored record's outputs' schemas.
	outputSchemas map[string][]byte
	readStarts    map[string]int64
	// The paused streams' states and splits in the restored record, which
	// every record carries.
	carried    map[string]carried
	sincePrune int // owned by the committer: commits since it last pruned
	// Owned by the committer: when it last deleted quarantine files past
	// their retention; zero until then.
	quarantinePruned time.Time
	seen             uint64 // what the source had emitted when the last barrier was requested
	lastBarrier      time.Time
	lastStaged       destination.Epoch                   // owned by the committer: the last recorded epoch with staged files
	syncStart        *checkpoint.RecordRef               // the record the sync started after; nil if unknown
	syncRows         map[string]uint64                   // owned by the committer: rows by stream in the sync so far; nil without a sync
	measures         map[string]metric.MeasurementOption // owned by the committer: metrics' attributes by stream, "" for the job
	// Called on the committer's goroutine after it pruned the log.
	afterPrune func(ctx context.Context, head *checkpoint.Record)
	// Owned by the committer: each holding stream's holds as last recorded,
	// or as the attempt started them.
	holds     map[string]*checkpoint.Holds
	holdPlans map[string]*HoldPlan
	// A release is being patched in, so barriers go on after the read ends.
	replaying bool
	// Owned by the committer: by stream with event time, where its
	// watermark past an exchange starts the next epoch: the attempt's
	// floor, then where a group window's keyed lanes had it at the last
	// barrier.
	windowFloors map[string]int64
	// Nil: the attempt has no workers, and its lanes run here. Set: w is the
	// workers' first writer lane, through them.
	fleet *fleet
	// Owned by the committer: the windows each stateful operator kept as of
	// the last record.
	windows map[string]int64
}

func (c *coordinator) writerLanes() int {
	if c.fleet != nil {
		return c.fleet.writers
	}
	return len(c.ws)
}

func (c *coordinator) run(ctx context.Context, restored *checkpoint.Record, canForce map[string]bool, splits map[string][]checkpoint.SplitState, done map[string]bool) error {
	schemas := c.begin(restored)
	g, gctx := errgroup.WithContext(ctx)
	toFlow := make(chan Frame, 16)
	fromFlow := make(chan Frame, 16)
	c.events = make(chan event, 64)
	c.commits = make(chan commitReq, 1)
	ends := newReadEnds()
	c.pump = newSourcePump(gctx, c.job, c.committed, splits, canForce, done, ends, toFlow, c.events)
	plan := c.job.plan(c.sess.Generation(), c.next, restored, c.readStarts, schemas, c.outputSchemas, c.holdPlans)
	plan.Floors = floors(c.job.Streams, splits)
	c.windowFloors = maps.Clone(plan.Floors)
	var staging Staging
	if c.job.staged() {
		staging = c.job.Staging
		plan.Sink = SinkPlan{StagedURL: staging.URL()}
	}
	starts, sinkEnds := c.job.sinkStarts(c.readStarts, done, ends)
	lanes := make([]chan Frame, len(c.ws))
	sinks := make([]*sinkPump, len(c.ws))
	for i, w := range c.ws {
		lanes[i] = make(chan Frame, 16)
		sinks[i] = newSinkPump(w, i, c.sess.Generation(), c.next, plan.Sink != SinkPlan{}, staging, c.job.sinkStreams(), starts, sinkEnds, lanes[i], c.events)
	}

	req := c.job.readRequest(splits, done)
	g.Go(func() error {
		if len(req.Streams) > 0 {
			if err := c.job.Source.Read(gctx, req, c.pump); err != nil {
				return fmt.Errorf("runner: read: %w", err)
			}
		}
		return c.pump.readDone()
	})
	g.Go(c.pump.run)
	if c.job.Transform != nil {
		c.runTransform(gctx, g, plan, toFlow, fromFlow)
	} else {
		g.Go(func() error { return c.job.Dataflow.Run(gctx, plan, toFlow, fromFlow) })
	}
	g.Go(func() error { return demux(gctx, fromFlow, lanes) })
	for _, sink := range sinks {
		g.Go(func() error { return sink.run(gctx) })
	}
	g.Go(func() error { return c.committer(gctx) })
	g.Go(func() error {
		defer close(c.commits)
		return c.loop(gctx)
	})
	err := g.Wait()
	for _, ch := range append([]chan Frame{toFlow, fromFlow}, lanes...) {
		drainFrames(ch)
	}
	return err
}

// plan is the dataflow's plan of an attempt of generation gen whose first
// barrier is first, restored from restored.
func (j *Job) plan(gen, first uint64, restored *checkpoint.Record, readStarts map[string]int64, schemas, outputSchemas map[string][]byte, holdPlans map[string]*HoldPlan) Plan {
	plan := Plan{
		Org:        j.Org,
		Pipeline:   j.Pipeline,
		Owner:      j.Owner,
		Generation: gen,
		FirstEpoch: first,
		Streams:    j.Streams,
		Naming: Naming{
			KeepSource: j.KeepSourceNames,
			MaxLength:  j.Destination.Capabilities().MaxIdentifierLength,
		},
		Policy:        j.SchemaPolicy,
		QuarantineURL: j.QuarantineURL,
		UnfitInfinity: j.UnfitInfinity,
		ReadStarts:    readStarts,
		Schemas:       schemas,
	}
	if j.SQL != nil {
		plan.SQL, plan.Outputs, plan.OutputSchemas = j.SQL, j.Outputs, outputSchemas
		plan.StateURL = j.StateURL
	}
	if plan.Versions = j.versions(); plan.Versions != nil {
		plan.StateURL = j.StateURL
	}
	if len(holdPlans) > 0 {
		plan.HeldURL, plan.Holds = j.HeldURL, holdPlans
	}
	plan.Lanes, plan.WriterLanes, plan.KeyGroups = j.lanes(), j.writerLanes(), j.keyGroups()
	plan.Exchanges = j.exchanges(plan.WriterLanes)
	plan.RecordSteps = j.recordsSteps()
	if restored != nil {
		plan.Snapshots = versionsState(restored.Snapshots, plan.Versions, restored.Versions)
	}
	if es, ok := j.Destination.(EngineSink); ok {
		plan.Sink = es.EngineSink()
	}
	return plan
}

// exchanges are the columns each of the destination's streams is exchanged
// by before the writer, on writers writer lanes; nil for none. A stateful
// statement's output never is: its keyed lanes, which own their key groups
// by the statement's keys, give its rows to their own writer lanes, and its
// primary key holds those keys. So a writer lane's part of an epoch is of
// the key groups of the statement's keys, which a redo reads it again by.
func (j *Job) exchanges(writers int) map[string][]string {
	var out map[string][]string
	versions := j.versions()
	for _, s := range j.sinkStreams() {
		if _, keyed := j.keyedBy(s.Name); keyed {
			continue
		}
		if cols := exchange(s, writers, versions[s.Name] != ""); cols != nil {
			if out == nil {
				out = map[string][]string{}
			}
			out[s.Name] = cols
		}
	}
	return out
}

// exchange is the columns a stream's rows are exchanged by before the
// writer, on writers writer lanes: the writer's need, its primary key, where
// the stream's partitioning doesn't meet it; nil where it does, as on one
// writer lane, which every lane merges into. A writer that keeps the
// versions of the stream's records (versions) needs each key's rows on the
// writer lane that owns its key group, which splits by key don't meet.
func exchange(s Stream, writers int, versions bool) []string {
	w := plan.WriterOperator(s.PrimaryKey, writers <= 1)
	w.Need.KeyGroups = versions
	p := plan.Place(s.Partitioning, w)
	if !p.Steps[0].Exchange {
		return nil
	}
	return p.Steps[0].Need.Columns
}

// stateful says the job's SQL transform has a statement with state, as a
// group window.
func (j *Job) stateful() bool { return j.SQL != nil && len(j.SQL.Operators) > 0 }

// keyedBy is the columns a stateful statement that writes output exchanges
// its input's rows by, to the keyed lanes that keep its state; false where
// none writes it.
func (j *Job) keyedBy(output string) ([]string, bool) {
	if j.SQL == nil {
		return nil, false
	}
	for _, e := range j.SQL.Expected {
		if e.Name == output && e.Operator != "" {
			return e.Need, true
		}
	}
	return nil, false
}

// exchangeKey is the columns whose key groups an exchange sends d's rows
// by, on their way to its writer lanes: those of the stateful statement
// that writes it, before the statement, or else d's primary key.
func (j *Job) exchangeKey(d Stream) []string {
	if need, ok := j.keyedBy(d.Name); ok {
		return need
	}
	return d.PrimaryKey
}

// keyGrouped says a stream's rows meet the writer through an exchange by key
// group when there is more than one writer lane; a stateful statement's
// output's never do (exchanges). versions is j.versions().
func (j *Job) keyGrouped(s Stream, versions map[string]string) bool {
	_, keyed := j.keyedBy(s.Name)
	return !keyed && exchange(s, 2, versions[s.Name] != "") != nil
}

// sinkStarts are the starts of the reads of the destination's streams that
// the attempt reads, and where their reads end.
func (j *Job) sinkStarts(readStarts map[string]int64, done map[string]bool, ends *readEnds) (map[string]time.Time, readEnder) {
	starts := map[string]time.Time{}
	for _, s := range j.Streams {
		if !done[s.Name] {
			starts[s.Name] = time.UnixMicro(readStarts[s.Name]).UTC()
		}
	}
	if !j.transformed() {
		return starts, ends
	}
	if j.SQL != nil {
		// An output's read is the one stream its statement reads, or that
		// it passes through.
		from := map[string]string{}
		out := map[string]time.Time{}
		for _, o := range j.Outputs {
			from[o.Name] = o.From
			if t, ok := starts[o.From]; ok {
				out[o.Name] = t
			}
		}
		return out, fromEnd{ends: ends, from: from}
	}
	// An output's read starts with its inputs' first, and ends with
	// their last.
	var first time.Time
	var reading []string
	for _, s := range j.Streams {
		if t, ok := starts[s.Name]; ok {
			reading = append(reading, s.Name)
			if first.IsZero() || t.Before(first) {
				first = t
			}
		}
	}
	starts = map[string]time.Time{}
	for _, o := range j.Outputs {
		if len(reading) > 0 {
			starts[o.Name] = first
		}
	}
	return starts, lastEnd{ends: ends, inputs: reading}
}

// begin sets the coordinator up from the restored record, and returns the
// schemas the dataflow starts with.
func (c *coordinator) begin(restored *checkpoint.Record) map[string][]byte {
	schemas := map[string][]byte{}
	c.readStarts = c.job.readStarts(restored, time.Now().UnixMicro())
	if restored != nil {
		c.committed = restored.Epoch
		c.ackStates = map[string][]checkpoint.SplitState{}
		for name, st := range restored.Streams {
			c.ackStates[name] = restored.Splits(name)
			if st.Schema != nil {
				schemas[name] = st.Schema
			}
		}
		for _, s := range c.job.Paused {
			if st, ok := restored.Streams[s.Name]; ok {
				if c.carried == nil {
					c.carried = map[string]carried{}
				}
				// Not read in the epoch, so nothing is read again; a forced
				// position stays forced.
				splits := slices.Clone(restored.Splits(s.Name))
				for i := range splits {
					splits[i].Reread = false
				}
				st.Rows = 0
				versions := slices.DeleteFunc(slices.Clone(restored.Versions), func(sn checkpoint.Snapshot) bool { return sn.Operator != VersionsOperator(s.Name) })
				c.carried[s.Name] = carried{st, splits, versions}
				// The source isn't reading it, so it isn't told about it.
				delete(c.ackStates, s.Name)
			}
		}
	}
	c.next = c.committed + 1
	c.res.Last = c.committed
	c.lastBarrier = time.Now()
	if c.job.Sync != "" {
		c.syncStart, c.syncRows = syncSoFar(restored, c.job.Sync)
	}
	return schemas
}

func (c *coordinator) loop(ctx context.Context) error {
	var tick <-chan time.Time
	if d := c.job.Settings.CommitInterval; d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		tick = t.C
	}
	drain := c.job.Drain
	for {
		// Events first, so decisions don't depend on select's random choice.
		select {
		case ev := <-c.events:
			if err := c.handle(ctx, ev); err != nil {
				return err
			}
			continue
		default:
		}
		if c.finished() {
			if c.fleet == nil {
				c.pump.stop()
			}
			return nil
		}
		if c.drained() {
			c.log.Info("drained", "epoch", c.committed)
			return ErrDrained
		}
		if c.shouldRequest() {
			c.outstanding, c.want = true, false
			// After Read, this barrier covers everything.
			if c.fleet != nil {
				c.fleet.coverReadEnds()
				c.active = c.fleet.active()
			} else {
				c.active = c.active && !c.readDone
			}
			n := c.next
			c.next++
			if c.draining && c.drainEpoch == 0 {
				c.drainEpoch = n
			}
			now := time.Now()
			c.pending[n] = &epochState{requested: now, began: c.lastBarrier}
			c.lastBarrier = now
			if c.fleet != nil {
				if err := c.fleet.barrier(ctx, n); err != nil {
					return err
				}
				continue
			}
			c.seen = c.pump.emitted.Load()
			if err := c.pump.requestBarrier(n); err != nil {
				return err
			}
			continue
		}
		select {
		case ev := <-c.events:
			if err := c.handle(ctx, ev); err != nil {
				return err
			}
		case <-tick:
			// An idle source's epoch would hold nothing, unless it carries
			// patches.
			if c.fleet != nil {
				c.want = c.want || c.fleet.emitted
			} else {
				c.want = c.want || c.pump.emitted.Load() != c.seen || c.replaying
			}
		case <-drain:
			drain = nil
			c.draining, c.want = true, true
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// One epoch staging, one waiting to commit; with a transform, one more in
// it.
const maxInFlight = 2

// How far commit times can raise an epoch's byte threshold.
const maxEpochBytes = 16 << 30

func (c *coordinator) shouldRequest() bool {
	limit := uint64(maxInFlight)
	if c.job.Transform != nil {
		limit++
	}
	if c.outstanding || c.next-1-c.committed >= limit {
		return false
	}
	if c.readDone {
		return c.active || c.replaying
	}
	return c.want && c.drainEpoch == 0
}

func (c *coordinator) finished() bool {
	return c.readDone && !c.active && !c.replaying && c.settled()
}

func (c *coordinator) drained() bool {
	return c.drainEpoch != 0 && !c.readDone && c.settled()
}

// settled: no barrier is being placed and every epoch requested has committed.
func (c *coordinator) settled() bool {
	return !c.outstanding && !c.committing && c.committed == c.next-1
}

func (c *coordinator) handle(ctx context.Context, ev event) error {
	switch ev.kind {
	case evThreshold:
		c.want = true
		return nil
	case evReadDone:
		// A barrier requested after the pump's last one is placed after Read
		// ended, so it covers everything.
		if c.fleet != nil {
			c.readDone = c.fleet.readEnded(ev.lane, ev.active && ev.epoch == c.next-1)
			c.active = c.fleet.active()
			return nil
		}
		c.readDone, c.active = true, ev.active && ev.epoch == c.next-1
		return nil
	case evEmitted:
		c.fleet.emitted = c.fleet.emitted || ev.epoch == c.next-1
		return nil
	case evPlaced:
		st := c.pending[ev.epoch]
		if st == nil || st.placed {
			return fmt.Errorf("runner: unexpected placement of epoch %d", ev.epoch)
		}
		st.placed = true
		if c.fleet == nil {
			st.splits, st.rows = ev.splits, ev.rows
		}
		c.outstanding = false
	case evShared:
		st := c.pending[ev.epoch]
		if st == nil || st.ready {
			return fmt.Errorf("runner: unexpected shares of epoch %d", ev.epoch)
		}
		sh := ev.shared
		st.splits, st.rows, st.descs, st.coverage, st.flow = sh.splits, sh.rows, sh.descs, sh.coverage, sh.flow
		st.staged, st.ready = len(sh.descs), true
		c.replayed(sh.flow)
	case evStaged:
		st := c.pending[ev.epoch]
		if st != nil && st.descs == nil {
			st.descs, st.stagedOn = make([]destination.Staged, len(c.ws)), make([]bool, len(c.ws))
		}
		if st == nil || ev.lane >= len(c.ws) || st.stagedOn[ev.lane] {
			return fmt.Errorf("runner: unexpected staging of epoch %d on lane %d", ev.epoch, ev.lane)
		}
		st.descs[ev.lane], st.stagedOn[ev.lane] = ev.staged, true
		st.staged++
	case evReady:
		st := c.pending[ev.epoch]
		if st == nil || st.ready {
			return fmt.Errorf("runner: unexpected readiness of epoch %d", ev.epoch)
		}
		st.ready, st.flow = true, ev.ready
		c.replayed(ev.ready)
	case evCommitted:
		if !c.committing || ev.epoch != c.committed+1 {
			return fmt.Errorf("runner: unexpected commit of epoch %d", ev.epoch)
		}
		c.committing = false
		c.committed = ev.epoch
		c.res.Committed++
		c.res.Last = ev.epoch
		delete(c.pending, ev.epoch)
		if c.job.OnCommit != nil {
			c.job.OnCommit(ev.epoch)
		}
	}
	n := c.committed + 1
	st := c.pending[n]
	if c.committing || st == nil || !st.placed || st.staged < c.writerLanes() || !st.ready {
		return nil
	}
	c.committing = true
	select {
	case c.commits <- commitReq{n: n, st: st}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// replayed notes from an epoch ready whether a release is still being
// patched in.
func (c *coordinator) replayed(r *Ready) {
	if len(c.holdPlans) == 0 {
		return
	}
	c.replaying = false
	for _, h := range r.Holds {
		c.replaying = c.replaying || h.Replayed != nil && !h.Replayed.Done
	}
}

func (c *coordinator) committer(ctx context.Context) error {
	for req := range c.commits {
		if err := c.commit(ctx, req.n, req.st); err != nil {
			return err
		}
	}
	return nil
}

// commit records the checkpoint, makes the epoch visible, reports it to the
// loop, then acknowledges the previous epoch upstream.
func (c *coordinator) commit(ctx context.Context, n uint64, st *epochState) (err error) {
	start := time.Now()
	ctx, span := tracer.Start(ctx, "commit", trace.WithAttributes(attribute.String("openetl.pipeline", c.job.Pipeline), attribute.Int64("openetl.epoch", ints.Int64Clamped(n))))
	defer func() { endSpan(span, err) }()
	// Before the record: a refused column can then be held, with the epoch
	// read again.
	if err := c.applySchemas(ctx, n, st); err != nil {
		return err
	}
	rec, err := c.record(ctx, n, st)
	if err != nil {
		return err
	}
	if err := c.apply(ctx, n, st, rec, start); err != nil {
		return err
	}
	select {
	case c.events <- event{kind: evCommitted, epoch: n}:
	case <-ctx.Done():
		return ctx.Err()
	}
	c.acknowledge(ctx, st, rec)
	return nil
}

// carried is a paused stream as the restored record has it.
type carried struct {
	state  checkpoint.StreamState
	splits []checkpoint.SplitState
	// The versions of its records.
	versions []checkpoint.Snapshot
}

// record writes epoch n's checkpoint record, and drops what the epoch
// before it staged.
func (c *coordinator) record(ctx context.Context, n uint64, st *epochState) (*checkpoint.Record, error) {
	rec := &checkpoint.Record{
		Epoch:        n,
		Streams:      make(map[string]checkpoint.StreamState, len(st.splits)),
		KeyGroups:    c.job.keyGroups(),
		Committables: make([][]byte, len(st.descs)),
		Files:        recordFiles(st.flow.Files()),
		Operators:    checkpoint.Operators(st.flow.Operators, c.windows, st.flow.Snapshots),
		Quarantine:   st.flow.Quarantine,
		Sync:         c.job.Sync,
		Flink:        st.flink,
		Reset:        c.reset,
		ResetStreams: c.resetStreams,
		CreatedAt:    time.Now().UTC(),
	}
	for _, s := range st.flow.Snapshots {
		if isVersions(s.Operator) {
			rec.Versions = append(rec.Versions, s)
		} else {
			rec.Snapshots = append(rec.Snapshots, s)
		}
	}
	c.resetStreams = nil
	if c.syncRows != nil {
		for name, rows := range st.rows {
			c.syncRows[name] += rows
		}
		rec.SyncStart, rec.SyncRows = c.syncStart, maps.Clone(c.syncRows)
	}
	at := checkpoint.RecordRef{Epoch: n, Generation: c.sess.Generation()}
	holds := make(map[string]*checkpoint.Holds, len(c.holds))
	for name, h := range c.holds {
		delivered := st.flow.Delivered[name]
		switch {
		case delivered != nil:
		case c.job.transformed():
			delivered = st.flow.OutputSchemas[name]
		default:
			delivered = st.flow.Schemas[name]
		}
		holds[name] = mergeHolds(h, st.flow.Holds[name], at, rec.CreatedAt, delivered)
	}
	// The destination's streams' holds: a transform's outputs', or else the
	// streams'.
	sinks := !c.job.transformed()
	markSplits(st.splits, st.flow.Watermarks)
	kinds, targets := c.job.readKinds(), c.job.readTargets()
	for _, name := range slices.Sorted(maps.Keys(st.splits)) {
		s := checkpoint.StreamState{
			Schema:     st.flow.Schemas[name],
			ReadStart:  c.readStarts[name],
			ReadKind:   kinds[name],
			ReadTarget: targets[name],
			Rows:       st.rows[name],
		}
		if closed, ok := st.flow.WindowMarks[name]; ok {
			floor, ok := c.windowFloors[name]
			if !ok {
				floor = math.MinInt64
			}
			s.Floor, s.Closed = &floor, &closed
		}
		if sinks {
			s.Delivered, s.Holds = st.flow.Delivered[name], holds[name]
		}
		rec.Streams[name] = s
		rec.SetSplits(name, st.splits[name])
		if s.Floor != nil {
			c.recordSteps(rec, name, *s.Floor, st.flow.Operators)
		}
	}
	for name, cs := range c.carried {
		rec.Streams[name] = cs.state
		rec.SetSplits(name, cs.splits)
		rec.Versions = append(rec.Versions, cs.versions...)
	}
	if c.job.transformed() {
		rec.Outputs = make(map[string]checkpoint.OutputState, len(c.job.Outputs))
		for _, o := range c.job.Outputs {
			rec.Outputs[o.Name] = checkpoint.OutputState{
				Schema: st.flow.OutputSchemas[o.Name], Rows: st.flow.OutputRows[o.Name],
				Delivered: st.flow.Delivered[o.Name], Holds: holds[o.Name],
			}
		}
	}
	for i, d := range st.descs {
		rec.Committables[i] = d
	}
	rec.Coverage, rec.SQLDigest = st.coverage, c.job.SQL.digest()
	if err := retry(ctx, func() error { return c.sess.Commit(ctx, rec) }, checkpoint.ErrFenced); err != nil {
		return nil, fmt.Errorf("runner: record checkpoint %d: %w", n, err)
	}
	for name := range c.holds {
		c.holds[name] = holds[name]
	}
	for name, closed := range st.flow.WindowMarks {
		if c.windowFloors == nil {
			c.windowFloors = map[string]int64{}
		}
		c.windowFloors[name] = closed
	}
	for _, o := range rec.Operators {
		c.windows[o.Operator] = o.Windows
	}
	e := destination.Epoch{Generation: c.sess.Generation(), N: n}
	c.dropStaged(ctx, e, len(rec.Files) > 0)
	if c.job.Transform != nil {
		if err := c.job.Transform.Drop(ctx, e); err != nil {
			c.log.Warn("dropping the transform's files of an epoch failed", "epoch", n, "err", err)
		}
	}
	return rec, nil
}

// applySchemas applies epoch n's schemas, as the destination gets them,
// before n is recorded. A refusal is a RefusedError.
func (c *coordinator) applySchemas(ctx context.Context, n uint64, st *epochState) error {
	sinkSchemas := maps.Clone(st.flow.Schemas)
	if c.job.transformed() {
		sinkSchemas = maps.Clone(st.flow.OutputSchemas)
	}
	maps.Copy(sinkSchemas, st.flow.Delivered)
	before := maps.Clone(c.applied)
	var a destination.SchemaApplied
	err := retry(ctx, func() (err error) {
		a, err = applySchemas(ctx, c.w, c.applied, sinkSchemas)
		return err
	}, nil)
	if err != nil {
		return fmt.Errorf("runner: epoch %d: %w", n, err)
	}
	if len(a.Refused) == 0 {
		return nil
	}
	cols, err := refusedColumns(a, before)
	if err != nil {
		return fmt.Errorf("runner: epoch %d: %w", n, err)
	}
	if err := c.job.markUnheld(cols, a.Limits, sinkSchemas); err != nil {
		return fmt.Errorf("runner: epoch %d: %w", n, err)
	}
	return &RefusedError{Columns: cols}
}

// apply makes recorded epoch n visible, and reports it. start is when its
// commit began.
func (c *coordinator) apply(ctx context.Context, n uint64, st *epochState, rec *checkpoint.Record, start time.Time) error {
	e := destination.Epoch{Generation: c.sess.Generation(), N: n}
	collapsed := map[string]uint64{}
	err := retry(ctx, func() error {
		done, err := c.w.Commit(ctx, e, st.descs)
		for name, rows := range done.Collapsed {
			collapsed[name] += rows
		}
		return err
	}, destination.ErrFenced)
	if err != nil {
		return fmt.Errorf("runner: commit epoch %d: %w", n, err)
	}
	if len(rec.Files) > 0 {
		flush(ctx, c.job.Staging, e, c.log)
	}
	c.log.Debug("epoch committed", "epoch", n, "forced", rec.Forced, "commit", time.Since(start), "since_requested", time.Since(st.requested), "since_began", time.Since(st.began))
	c.measure(ctx, rec, st.flow, collapsed, time.Since(start), time.Since(st.requested))
	c.growEpochs(time.Since(start), time.Since(st.began))
	if c.job.OnSchemas != nil {
		inputs, err := changedRaw(c.reported, st.flow.Schemas)
		if err != nil {
			return fmt.Errorf("runner: epoch %d: %w", n, err)
		}
		outputs, err := changedRaw(c.reportedOutputs, st.flow.OutputSchemas)
		if err != nil {
			return fmt.Errorf("runner: epoch %d: %w", n, err)
		}
		if len(inputs) > 0 || len(outputs) > 0 {
			c.job.OnSchemas(e, inputs, outputs)
		}
	}
	if c.job.OnCheckpoint != nil {
		held := map[string]uint64{}
		for name, h := range st.flow.Holds {
			if h == nil {
				continue
			}
			for _, cell := range h.Cells {
				held[name] += cell.Cells
			}
		}
		c.job.OnCheckpoint(rec, collapsed, held)
	}
	return nil
}

// acknowledge acknowledges the epoch before rec upstream, and prunes now and
// then.
func (c *coordinator) acknowledge(ctx context.Context, st *epochState, rec *checkpoint.Record) {
	// Trail by one checkpoint, so recovery can fall back one record.
	if c.fleet != nil {
		if err := c.fleet.acknowledge(c.ackStates, rec); err != nil {
			c.log.Warn("sending the workers the positions to acknowledge failed", "epoch", rec.Epoch, "err", err)
		}
	} else if ack, ok := c.job.Source.(source.Acknowledger); ok && c.ackStates != nil {
		states, splits := acknowledged(c.ackStates)
		if err := ack.Committed(ctx, states, splits); err != nil {
			c.log.Warn("upstream acknowledgement failed; the next commit retries it", "epoch", rec.Epoch-1, "err", err)
		}
	}
	c.ackStates = st.splits

	// A long job prunes as it goes, not only when it starts.
	if c.sincePrune++; c.sincePrune >= c.job.keep() {
		c.sincePrune = 0
		prune(ctx, c.sess, rec, c.job.keep(), c.job.Staging, c.job.HeldURL != "", c.log)
		if c.afterPrune != nil {
			c.afterPrune(ctx, rec)
		}
	}
	if c.job.QuarantineRetention > 0 {
		switch {
		case c.quarantinePruned.IsZero():
			// The attempt pruned them when it started.
			c.quarantinePruned = time.Now()
		case time.Since(c.quarantinePruned) >= quarantinePruneEvery:
			c.quarantinePruned = time.Now()
			pruneQuarantine(ctx, c.sess, rec, c.job.QuarantineRetention, c.log)
		}
	}
}

// dropStaged drops the staging of the epoch recorded before e, now that e's
// record is HEAD and it can't be recovered again. It's best effort: the
// attempt's pruning sweeps what it leaves.
func (c *coordinator) dropStaged(ctx context.Context, e destination.Epoch, staged bool) {
	if prev := c.lastStaged; !prev.IsZero() {
		if err := c.job.Staging.Drop(ctx, prev); err != nil {
			c.log.Warn("dropping a staged epoch failed", "epoch", prev.N, "generation", prev.Generation, "err", err)
		}
		c.lastStaged = destination.Epoch{}
	}
	if staged {
		c.lastStaged = e
	}
}

// growEpochs raises the byte threshold when commits take more than a quarter
// of an epoch's time, since one committer manages only a few a second.
func (c *coordinator) growEpochs(commit, epoch time.Duration) {
	if c.job.Settings.CommitMaxBytesSet || commit*4 <= epoch {
		return
	}
	var maxBytes *atomic.Int64
	if c.fleet != nil {
		maxBytes = &c.fleet.maxBytes
	} else {
		maxBytes = &c.pump.maxBytes
	}
	if b := maxBytes.Load(); b > 0 && b < maxEpochBytes {
		maxBytes.Store(min(b*2, maxEpochBytes))
		c.log.Debug("epochs grow", "bytes", min(b*2, maxEpochBytes), "commit", commit, "epoch", epoch)
	}
}

func (c *coordinator) measure(ctx context.Context, rec *checkpoint.Record, ready *Ready, collapsed map[string]uint64, commit, epoch time.Duration) {
	job := c.attrs("")
	epochs.Add(ctx, 1, job)
	commitLength.Record(ctx, commit.Seconds(), job)
	epochLength.Record(ctx, epoch.Seconds(), job)
	quarantined := map[string]uint64{}
	for _, q := range rec.Quarantine {
		quarantined[q.Stream] += q.Rows
	}
	for name, st := range rec.Streams {
		attrs := c.attrs(name)
		rowsCommitted.Add(ctx, ints.Int64Clamped(st.Rows), attrs)
		if q := quarantined[name]; q > 0 {
			rowsQuarantined.Add(ctx, ints.Int64Clamped(q), attrs)
		}
		if n := collapsed[name]; n > 0 {
			rowsCollapsed.Add(ctx, ints.Int64Clamped(n), attrs)
		}
		if !c.job.transformed() {
			c.measureHolds(ctx, name, st.Holds, ready.Holds[name], rec.CreatedAt)
		}
	}
	if c.job.SQL != nil {
		for name, o := range rec.Outputs {
			c.measureHolds(ctx, name, o.Holds, ready.Holds[name], rec.CreatedAt)
		}
	}
	for _, o := range rec.Operators {
		measureOperator(ctx, c.job.Org, c.job.Pipeline, o, rec.CreatedAt)
	}
}

func (c *coordinator) measureHolds(ctx context.Context, stream string, h *checkpoint.Holds, r *ReadyHolds, now time.Time) {
	column := func(col string) metric.MeasurementOption {
		return metric.WithAttributes(attribute.String("openetl.org", c.job.Org), attribute.String("openetl.pipeline", c.job.Pipeline),
			attribute.String("openetl.stream", stream), attribute.String("openetl.column", col))
	}
	if r != nil {
		for col, cell := range r.Cells {
			cellsHeld.Add(ctx, ints.Int64Clamped(cell.Cells), column(col))
		}
		var bytes uint64
		for _, f := range r.Files {
			bytes += f.Bytes
		}
		if bytes > 0 {
			heldBytes.Add(ctx, int64(bytes), c.attrs(stream))
		}
	}
	if h == nil {
		return
	}
	for _, col := range h.Columns {
		if !col.Discarded && !col.Started.IsZero() {
			holdAge.Record(ctx, now.Sub(col.Started).Seconds(), column(col.Column))
		}
	}
	for name, cell := range h.Cells {
		if !cell.Started.IsZero() {
			holdAge.Record(ctx, now.Sub(cell.Started).Seconds(), column(name))
		}
	}
}

// attrs returns metrics' attributes for a stream, or for the job.
func (c *coordinator) attrs(stream string) metric.MeasurementOption {
	if m, ok := c.measures[stream]; ok {
		return m
	}
	kv := []attribute.KeyValue{attribute.String("openetl.org", c.job.Org), attribute.String("openetl.pipeline", c.job.Pipeline)}
	if stream != "" {
		kv = append(kv, attribute.String("openetl.stream", stream))
	}
	m := metric.WithAttributes(kv...)
	c.measures[stream] = m
	return m
}

func retry(ctx context.Context, f func() error, fatal error) error {
	backoff := 100 * time.Millisecond
	var err error
	for i := range commitAttempts {
		if err = f(); err == nil || errors.Is(err, fatal) || ctx.Err() != nil {
			return err
		}
		if i == commitAttempts-1 {
			break
		}
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
		backoff *= 2
	}
	return err
}

// changedRaw returns the schemas that differ from those in known, and
// records them there; nil if none do.
func changedRaw(known map[string]*arrow.Schema, schemas map[string][]byte) (map[string][]byte, error) {
	changed, err := changedSchemas(known, schemas)
	if err != nil || len(changed) == 0 {
		return nil, err
	}
	raw := make(map[string][]byte, len(changed))
	for _, s := range changed {
		raw[s.Name] = schemas[s.Name]
		known[s.Name] = s.Schema
	}
	return raw, nil
}

// applySchemas applies the schemas that differ from those in applied, if the
// writer has a schema, and records them there; refused ones aren't.
func applySchemas(ctx context.Context, w destination.Writer, applied map[string]*arrow.Schema, schemas map[string][]byte) (destination.SchemaApplied, error) {
	sa, ok := w.(destination.SchemaApplier)
	if !ok {
		return destination.SchemaApplied{}, nil
	}
	changed, err := changedSchemas(applied, schemas)
	if err != nil || len(changed) == 0 {
		return destination.SchemaApplied{}, err
	}
	a, err := sa.ApplySchema(ctx, changed)
	if err != nil {
		return a, fmt.Errorf("apply schemas: %w", err)
	}
	for _, s := range changed {
		if !slices.ContainsFunc(a.Refused, func(r destination.RefusedColumn) bool { return r.Stream == s.Name }) {
			applied[s.Name] = s.Schema
		}
	}
	return a, nil
}

// changedSchemas decodes the schemas that differ from those in known, sorted
// by stream.
func changedSchemas(known map[string]*arrow.Schema, schemas map[string][]byte) ([]destination.StreamSchema, error) {
	var changed []destination.StreamSchema
	for name, b := range schemas {
		if b == nil {
			continue
		}
		s, err := decodeSchema(b)
		if err != nil {
			return nil, fmt.Errorf("stream %s schema: %w", name, err)
		}
		if prev := known[name]; prev == nil || !sameSchema(prev, s) {
			changed = append(changed, destination.StreamSchema{Name: name, Schema: s})
		}
	}
	slices.SortFunc(changed, func(a, b destination.StreamSchema) int { return strings.Compare(a.Name, b.Name) })
	return changed, nil
}

func decodeSchema(b []byte) (*arrow.Schema, error) {
	r, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer r.Release()
	return r.Schema(), nil
}

// sameSchema compares fields and metadata; the engine encodes metadata in
// no particular order.
func sameSchema(a, b *arrow.Schema) bool {
	if !slices.EqualFunc(a.Fields(), b.Fields(), func(x, y arrow.Field) bool { return x.Equal(y) }) {
		return false
	}
	am, bm := a.Metadata(), b.Metadata()
	if am.Len() != bm.Len() {
		return false
	}
	for i, k := range am.Keys() {
		if v, ok := bm.GetValue(k); !ok || v != am.Values()[i] {
			return false
		}
	}
	return true
}

// syncSoFar is where the sync started and the rows it has committed, from the
// record an attempt restored. A record of the same sync from before records
// carried them leaves the start unknown.
func syncSoFar(restored *checkpoint.Record, sync string) (*checkpoint.RecordRef, map[string]uint64) {
	switch {
	case restored == nil:
		return &checkpoint.RecordRef{}, map[string]uint64{}
	case restored.Sync != sync:
		ref := restored.Ref()
		return &ref, map[string]uint64{}
	}
	rows := maps.Clone(restored.SyncRows)
	if rows == nil {
		rows = map[string]uint64{}
	}
	return restored.SyncStart, rows
}
