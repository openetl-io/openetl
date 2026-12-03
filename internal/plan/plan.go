// Package plan works out how a pipeline version will sync before a runner
// runs it: its delivery settings, each stream's level, and the checks a sync
// would fail. The API plans from the source's latest catalog, and the runner
// checks again against the catalog it discovers.
package plan

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/delivery"
	"github.com/openetl-io/openetl/internal/sqlplan"
	"github.com/openetl-io/openetl/internal/streamschema"
	"github.com/openetl-io/openetl/sdk/go/destination"
	"github.com/openetl-io/openetl/sdk/go/source"
)

// Defaults for scheduled pipelines.
const (
	defaultCommitInterval     = 5 * time.Minute
	defaultCommitMaxBytes     = 256e6
	defaultResumePointTimeout = time.Minute
)

// A continuous pipeline's commit interval unless it or its destination sets
// one.
const continuousCommitInterval = 10 * time.Second

// Settings settles the spec's delivery against the destination's
// capabilities.
func Settings(p *apiv1.PipelineSpec, caps destination.Capabilities) delivery.Settings {
	s := delivery.Settings{
		Require:            delivery.ExactlyOnce,
		CommitInterval:     defaultCommitInterval,
		CommitMaxBytes:     defaultCommitMaxBytes,
		Scope:              destination.ScopeStream,
		ResumePointTimeout: defaultResumePointTimeout,
	}
	if Continuous(p) {
		s.CommitInterval = continuousCommitInterval
		if caps.DefaultCommitInterval > 0 {
			s.CommitInterval = caps.DefaultCommitInterval
		}
	}
	d := p.GetDelivery()
	if caps.SupportsScope(destination.ScopePipeline) {
		s.Scope = destination.ScopePipeline
	}
	if r := Level(d.GetRequire()); r != 0 {
		s.Require = r
	}
	if c := d.GetCommit(); c != nil {
		if c.GetInterval() != nil {
			s.CommitInterval = c.GetInterval().AsDuration()
		}
		if c.GetMaxBytes() > 0 {
			s.CommitMaxBytes, s.CommitMaxBytesSet = c.GetMaxBytes(), true
		}
		switch c.GetScope() {
		case apiv1.CommitScope_COMMIT_SCOPE_PIPELINE:
			s.Scope = destination.ScopePipeline
		case apiv1.CommitScope_COMMIT_SCOPE_STREAM:
			s.Scope = destination.ScopeStream
		}
	}
	if t := d.GetResumePointTimeout(); t != nil {
		s.ResumePointTimeout = t.AsDuration()
	}
	return s
}

// WriteMode is the spec's destination.write; 0 if it's unset.
func WriteMode(p *apiv1.PipelineSpec) destination.WriteMode {
	switch p.GetDestination().GetWrite() {
	case apiv1.WriteMode_WRITE_MODE_APPEND:
		return destination.Append
	case apiv1.WriteMode_WRITE_MODE_OVERWRITE:
		return destination.Overwrite
	case apiv1.WriteMode_WRITE_MODE_MERGE:
		return destination.Merge
	}
	return 0
}

// apiWriteMode is m as the API has it, WriteMode's inverse.
func apiWriteMode(m destination.WriteMode) apiv1.WriteMode {
	switch m {
	case destination.Append:
		return apiv1.WriteMode_WRITE_MODE_APPEND
	case destination.Overwrite:
		return apiv1.WriteMode_WRITE_MODE_OVERWRITE
	case destination.Merge:
		return apiv1.WriteMode_WRITE_MODE_MERGE
	}
	return apiv1.WriteMode_WRITE_MODE_UNSPECIFIED
}

// ReadMode is how a stream is read: its sync in the spec, or else the way
// its source declares it reads it first, or in a continuous pipeline the
// first declared way whose reads don't end. Unspecified if none says.
func ReadMode(p *apiv1.PipelineSpec, declared []apiv1.SyncMode, ps *apiv1.PipelineStream) apiv1.SyncMode {
	if m := ps.GetSync(); m != apiv1.SyncMode_SYNC_MODE_UNSPECIFIED {
		return m
	}
	if Continuous(p) {
		for _, m := range declared {
			if m == apiv1.SyncMode_SYNC_MODE_CDC || m == apiv1.SyncMode_SYNC_MODE_STREAM {
				return m
			}
		}
	}
	if len(declared) > 0 {
		return declared[0]
	}
	return apiv1.SyncMode_SYNC_MODE_UNSPECIFIED
}

// StreamMode is a stream's write mode: destination.write, or without one,
// where the destination has it, so its table holds what the source holds:
// overwrite for a full refresh, and merge for a keyed stream read with cdc;
// append otherwise.
func StreamMode(p *apiv1.PipelineSpec, caps destination.Capabilities, read apiv1.SyncMode, keyed bool) destination.WriteMode {
	if m := WriteMode(p); m != 0 {
		return m
	}
	switch {
	case read == apiv1.SyncMode_SYNC_MODE_FULL_REFRESH && caps.SupportsMode(destination.Overwrite):
		return destination.Overwrite
	case read == apiv1.SyncMode_SYNC_MODE_CDC && keyed && caps.SupportsMode(destination.Merge):
		return destination.Merge
	}
	return destination.Append
}

func Deletes(p *apiv1.PipelineSpec) destination.DeleteMode {
	if p.GetDestination().GetDeletes() == apiv1.DeleteMode_DELETE_MODE_HARD {
		return destination.HardDelete
	}
	return destination.SoftDelete
}

// TypeChanges reports whether the destination may change a column's type
// itself when the stream's widens: the stream's typeChanges, or else the
// destination's. A Spark or Flink transform's outputs take the
// destination's, and a SQL transform's those of the stream they replace.
func TypeChanges(p *apiv1.PipelineSpec, ps *apiv1.PipelineStream) bool {
	return typeChanges(p, ps) == apiv1.TypeChanges_TYPE_CHANGES_ALLOW
}

// typeChanges is TypeChanges as the plan has it: refuse where neither says.
func typeChanges(p *apiv1.PipelineSpec, ps *apiv1.PipelineStream) apiv1.TypeChanges {
	return cmp.Or(ps.GetTypeChanges(), p.GetDestination().GetTypeChanges(), apiv1.TypeChanges_TYPE_CHANGES_REFUSE)
}

// apiDedupe is d as the API has it.
func apiDedupe(d destination.Dedupe) apiv1.ApplyDedupe {
	switch d {
	case destination.DedupeEpoch:
		return apiv1.ApplyDedupe_APPLY_DEDUPE_EPOCH
	case destination.DedupeTarget:
		return apiv1.ApplyDedupe_APPLY_DEDUPE_TARGET
	}
	return apiv1.ApplyDedupe_APPLY_DEDUPE_NONE
}

// typeChangeWarnings say what typeChanges: allow lets through, and when the
// schema policy lets none through.
func typeChangeWarnings(p *apiv1.PipelineSpec) []*apiv1.PlanWarning {
	allowed := TypeChanges(p, nil) && (p.GetTransform() != nil || len(p.GetSource().GetStreams()) == 0)
	for _, ps := range p.GetSource().GetStreams() {
		allowed = allowed || !ownCode(p) && TypeChanges(p, ps)
	}
	if !allowed {
		return nil
	}
	switch p.GetSchemaPolicy() {
	case apiv1.SchemaPolicy_SCHEMA_POLICY_BLOCK:
		return []*apiv1.PlanWarning{{Message: "typeChanges: allow changes nothing, as schemaPolicy block holds every type change"}}
	case apiv1.SchemaPolicy_SCHEMA_POLICY_IGNORE_NEW:
		return []*apiv1.PlanWarning{{Message: "typeChanges: allow changes nothing, as schemaPolicy ignore_new casts values to the type a column has"}}
	}
	return []*apiv1.PlanWarning{{Message: "typeChanges: allow lets the destination change a column's type itself as the source's widens: " +
		"int16 to int32 to int64 to float64, float32 to float64, an integer or decimal to a decimal that holds it, and anything to a string. " +
		"A database may rewrite the table to do it, and lock it meanwhile"}}
}

// ownCode reports whether the pipeline runs a Spark or Flink transform,
// whose outputs it lists.
func ownCode(p *apiv1.PipelineSpec) bool {
	return p.GetTransform().GetSpark() != nil || p.GetTransform().GetFlink() != nil
}

// declaredOutputs are the outputs a Spark or Flink transform lists.
func declaredOutputs(p *apiv1.PipelineSpec) []*apiv1.TransformOutput {
	if f := p.GetTransform().GetFlink(); f != nil {
		return f.GetOutputs()
	}
	return p.GetTransform().GetSpark().GetOutputs()
}

// eventTimeProblem fails a stream whose eventTime isn't one of the columns
// the catalog lists for it. A stream the catalog lists no columns for
// passes.
func eventTimeProblem(cs *apiv1.CatalogStream, ps *apiv1.PipelineStream) error {
	column := ps.GetEventTime()
	if column == "" || len(cs.GetColumns()) == 0 ||
		slices.ContainsFunc(cs.GetColumns(), func(c *apiv1.CatalogColumn) bool { return c.GetName() == column }) {
		return nil
	}
	return fmt.Errorf("stream %q: eventTime names column %q, which the source's latest catalog doesn't have; if it's new, openetl discover refreshes that", cs.GetName(), column)
}

// volatileWarnings warns once of a stream's volatileColumns where no hash of
// its rows' values reads them (matters is false), and otherwise of each name
// that isn't one of the columns the catalog lists for it, by the source's
// names, which the hash matches: a typo stays in the hash. It's a warning,
// not a problem, as a column a source gives only as it reads, a column
// dropped since, or a stale catalog would otherwise refuse every apply. A
// stream the catalog lists no columns for passes.
func volatileWarnings(cs *apiv1.CatalogStream, ps *apiv1.PipelineStream, matters bool) []*apiv1.PlanWarning {
	if len(ps.GetVolatileColumns()) == 0 {
		return nil
	}
	if !matters {
		return []*apiv1.PlanWarning{{Stream: cs.GetName(), Message: "volatileColumns has no effect on this stream, so it's ignored: OpenETL compares a row's versions by their values " +
			"only in a keyed stream read with incremental, deduped at apply and read by no transform, and in a SQL transform's group window or OVER " +
			"over a stream with an eventTime whose reads can give a row again"}}
	}
	if len(cs.GetColumns()) == 0 {
		return nil
	}
	var out []*apiv1.PlanWarning
	seen := map[string]bool{}
	for _, column := range ps.GetVolatileColumns() {
		if seen[column] {
			continue
		}
		seen[column] = true
		if !slices.ContainsFunc(cs.GetColumns(), func(c *apiv1.CatalogColumn) bool { return c.GetName() == column }) {
			out = append(out, &apiv1.PlanWarning{Stream: cs.GetName(), Message: fmt.Sprintf("volatileColumns names column %q, which the source's latest catalog doesn't have, so the column stays in the versions' hash unless the source gives it by that name as it reads; it takes the source's names of columns, not the destination's, and if the column is new, openetl discover refreshes the catalog", column)})
		}
	}
	return out
}

func Continuous(p *apiv1.PipelineSpec) bool {
	return p.GetMode() == apiv1.PipelineMode_PIPELINE_MODE_CONTINUOUS
}

// ReadProblem fails a stream of a continuous pipeline whose read ends: it
// needs cdc or stream.
func ReadProblem(p *apiv1.PipelineSpec, stream string, read apiv1.SyncMode) error {
	if !Continuous(p) {
		return nil
	}
	switch read {
	case apiv1.SyncMode_SYNC_MODE_CDC, apiv1.SyncMode_SYNC_MODE_STREAM:
		return nil
	case apiv1.SyncMode_SYNC_MODE_UNSPECIFIED:
		return fmt.Errorf("stream %q: the source doesn't say how it reads it, and a continuous pipeline needs streams read with cdc or stream", stream)
	}
	return fmt.Errorf("stream %q is read with %s, whose reads end, and a continuous pipeline needs streams read with cdc or stream", stream, syncName(read))
}

func syncName(m apiv1.SyncMode) string {
	return strings.ToLower(strings.TrimPrefix(m.String(), "SYNC_MODE_"))
}

// SyncProblem fails a stream whose read mode its write mode can't take:
// overwrite replaces the table with what one read wrote, so it needs a full
// refresh.
func SyncProblem(mode destination.WriteMode, stream string, read apiv1.SyncMode) error {
	if mode != destination.Overwrite {
		return nil
	}
	switch read {
	case apiv1.SyncMode_SYNC_MODE_INCREMENTAL, apiv1.SyncMode_SYNC_MODE_CDC, apiv1.SyncMode_SYNC_MODE_STREAM:
		return fmt.Errorf("destination.write: overwrite replaces each table with what one read wrote, so it needs full_refresh, and stream %q is read with %s",
			stream, syncName(read))
	}
	return nil
}

// Holds reports whether a stream holds columns instead of stopping on a
// change, and cells if its spec asks: a keyed stream the destination gets,
// so not a transform's input, into a destination that patches its write
// mode.
func Holds(caps destination.Capabilities, mode destination.WriteMode, keyed bool) bool {
	return keyed && caps.Holds.Takes(mode)
}

// AsksHolds reports whether a stream's spec sets how it holds.
func AsksHolds(ps *apiv1.PipelineStream) bool {
	if ps.GetUnfitValues() == apiv1.UnfitValues_UNFIT_VALUES_HOLD || ps.GetHeld() != nil || len(ps.GetGroups()) > 0 {
		return true
	}
	for _, c := range ps.GetColumns() {
		if c.GetHeld() != nil {
			return true
		}
	}
	return false
}

// HoldProblem fails a stream whose spec sets how it holds where it can't:
// unkeyed, into a destination that doesn't patch its write mode, or showing
// held cells' last values without merge.
func HoldProblem(caps destination.Capabilities, mode destination.WriteMode, keyed bool, stream string, ps *apiv1.PipelineStream) error {
	if !AsksHolds(ps) {
		return nil
	}
	if !keyed {
		return fmt.Errorf("stream %q sets how it holds cells or columns, and only a keyed stream holds them", stream)
	}
	if !caps.Holds.Takes(mode) {
		name := strings.ToLower(strings.TrimPrefix(apiWriteMode(mode).String(), "WRITE_MODE_"))
		return fmt.Errorf("stream %q sets how it holds cells or columns, and the destination doesn't patch %s streams", stream, name)
	}
	last := ps.GetHeld().GetMode() == apiv1.HeldMode_HELD_MODE_LAST
	for _, c := range ps.GetColumns() {
		last = last || c.GetHeld().GetMode() == apiv1.HeldMode_HELD_MODE_LAST
	}
	if last && (mode != destination.Merge || !caps.Holds.Last) {
		return fmt.Errorf("stream %q shows held cells' last values, which needs merge and a destination that keeps them", stream)
	}
	return nil
}

// Level is a spec's delivery level; 0 if it's unset.
func Level(l apiv1.DeliveryLevel) delivery.Level {
	for k, v := range levels {
		if v == l {
			return k
		}
	}
	return 0
}

// APILevel is l as the API has it.
func APILevel(l delivery.Level) apiv1.DeliveryLevel { return levels[l] }

// deliveryStream is what sets a stream's level: the catalog's, and the
// spec's settings for it, if it names the stream.
func deliveryStream(cs *apiv1.CatalogStream, ps *apiv1.PipelineStream, read apiv1.SyncMode, mode destination.WriteMode) delivery.Stream {
	d := delivery.Stream{Name: cs.GetName(), Replay: Replay(replay(cs.GetReplay()), read), Mode: mode, Keyed: len(cs.GetPrimaryKey()) > 0, Require: Level(ps.GetRequire())}
	if ps != nil {
		d.Collapse = ps.Collapse
	}
	return d
}

var levels = map[delivery.Level]apiv1.DeliveryLevel{
	delivery.AtLeastOnce:       apiv1.DeliveryLevel_DELIVERY_LEVEL_AT_LEAST_ONCE,
	delivery.ExactlyOnceWithin: apiv1.DeliveryLevel_DELIVERY_LEVEL_EXACTLY_ONCE_WITHIN,
	delivery.EffectivelyOnce:   apiv1.DeliveryLevel_DELIVERY_LEVEL_EFFECTIVELY_ONCE,
	delivery.ExactlyOnce:       apiv1.DeliveryLevel_DELIVERY_LEVEL_EXACTLY_ONCE,
}

// Pipeline plans each stream the spec reads, and returns every check a sync
// would fail and what the plan warns about. Without a catalog, it checks
// only the settings.
func Pipeline(spec *apiv1.PipelineSpec, cat *apiv1.Catalog, caps destination.Capabilities) ([]*apiv1.StreamPlan, []error, []*apiv1.PlanWarning) {
	return PipelineSQL(spec, cat, caps, nil)
}

// PipelineSQL is Pipeline for a pipeline with transform.sql, given what
// planning its statements gave. The destination's streams are then the
// statements' outputs and the source's streams that pass through. Without an
// answer, as when the statements have errors or couldn't be planned, it
// checks the streams only as inputs, and plans none.
func PipelineSQL(spec *apiv1.PipelineSpec, cat *apiv1.Catalog, caps destination.Capabilities, answer *sqlplan.Answer) ([]*apiv1.StreamPlan, []error, []*apiv1.PlanWarning) {
	settings := Settings(spec, caps)
	warnings := typeChangeWarnings(spec)
	deletesIgnored := func(merges bool) {
		if spec.GetDestination().GetDeletes() != apiv1.DeleteMode_DELETE_MODE_UNSPECIFIED && !merges {
			warnings = append(warnings, &apiv1.PlanWarning{Message: "destination.deletes applies only to merge, so it's ignored"})
		}
	}
	if cat == nil {
		deletesIgnored(mayMerge(spec, caps))
		problems := append(delivery.Problems(caps, settings, nil), tableProblems(spec, caps, nil)...)
		if m := WriteMode(spec); m != 0 {
			if err := delivery.ModeProblem(caps, m); err != nil {
				problems = append(problems, err)
			}
		}
		for _, ps := range spec.GetSource().GetStreams() {
			read := ReadMode(spec, nil, ps)
			if err := SyncProblem(StreamMode(spec, caps, read, false), ps.GetName(), read); err != nil {
				problems = append(problems, err)
			}
			if read == apiv1.SyncMode_SYNC_MODE_UNSPECIFIED {
				continue
			}
			if err := ReadProblem(spec, ps.GetName(), read); err != nil {
				problems = append(problems, err)
			}
		}
		return nil, problems, warnings
	}
	var problems []error
	type selected struct {
		cs *apiv1.CatalogStream
		ps *apiv1.PipelineStream
	}
	var streams []selected
	if len(spec.GetSource().GetStreams()) == 0 {
		for _, cs := range cat.GetStreams() {
			streams = append(streams, selected{cs: cs})
		}
	}
	for _, ps := range spec.GetSource().GetStreams() {
		i := slices.IndexFunc(cat.GetStreams(), func(cs *apiv1.CatalogStream) bool { return cs.GetName() == ps.GetName() })
		if i < 0 {
			problems = append(problems, fmt.Errorf("the source has no stream %q in its latest catalog; if it's new, openetl discover refreshes that", ps.GetName()))
			continue
		}
		streams = append(streams, selected{cs: cat.GetStreams()[i], ps: ps})
	}
	names := make([]string, len(streams))
	for i, s := range streams {
		names[i] = s.cs.GetName()
		if streamschema.Reserved(names[i]) {
			problems = append(problems, fmt.Errorf("the source's stream %q starts with %s, and names that do are OpenETL's own: list source.streams without it", names[i], streamschema.ReservedPrefix))
		}
	}
	sql := spec.GetTransform().GetSql() != nil
	switch {
	case sql && answer == nil:
		// destination.tables names outputs, which only planning the
		// statements gives.
		problems = append(problems, tableProblems(spec, caps, nil)...)
	case sql:
		var delivered []string
		for _, name := range names {
			if Lands(spec, answer, name) {
				delivered = append(delivered, name)
			}
		}
		for _, st := range answer.Statements {
			delivered = append(delivered, st.Output)
		}
		problems = append(problems, tableProblems(spec, caps, delivered)...)
	case ownCode(spec) && len(declaredOutputs(spec)) > 0:
		var delivered []string
		for _, o := range declaredOutputs(spec) {
			delivered = append(delivered, o.GetName())
		}
		problems = append(problems, tableProblems(spec, caps, delivered)...)
	default:
		problems = append(problems, tableProblems(spec, caps, names)...)
	}
	for _, s := range streams {
		if err := eventTimeProblem(s.cs, s.ps); err != nil {
			problems = append(problems, err)
		}
	}

	var plans []*apiv1.StreamPlan
	var ds []delivery.Stream
	var inputs []Input
	merges := false
	// Every lane merges into a destination's one writer lane.
	oneLane := caps.Lanes() == 1
	for _, s := range streams {
		name := s.cs.GetName()
		for _, column := range slices.Sorted(maps.Keys(s.ps.GetColumns())) {
			if s.ps.GetColumns()[column].GetType() == apiv1.ColumnType_COLUMN_TYPE_UNSPECIFIED {
				continue
			}
			i := slices.IndexFunc(s.cs.GetColumns(), func(c *apiv1.CatalogColumn) bool { return c.GetName() == column })
			if i < 0 || !strings.HasPrefix(s.cs.GetColumns()[i].GetType(), "decimal(") {
				problems = append(problems, fmt.Errorf("stream %q: column %q has a type override, but the source doesn't declare it a decimal", name, column))
			}
		}
		if s.ps.GetTimestamps() == apiv1.TimestampUnit_TIMESTAMP_UNIT_NANOSECOND && !caps.NanosecondTimestamps {
			problems = append(problems, fmt.Errorf("stream %q keeps nanosecond timestamps, but the destination keeps only microseconds", name))
		}
		read := ReadMode(spec, s.cs.GetSyncModes(), s.ps)
		if err := CursorProblem(name, read, len(s.cs.GetPrimaryKey()) > 0, cmp.Or(s.ps.GetCursor(), s.cs.GetCursorField())); err != nil {
			problems = append(problems, err)
		}
		// A group window or OVER drops a row that a read gives again by
		// the hash of its values (delivery.Stream.Rereads).
		rehashed := sql && s.ps.GetEventTime() != "" && deliveryStream(s.cs, s.ps, read, 0).Rereads(settings.Require)
		if ownCode(spec) || sql {
			in := Input{Name: name, PrimaryKey: s.cs.GetPrimaryKey(), Read: read, Replay: Replay(replay(s.cs.GetReplay()), read),
				Cursor: cmp.Or(s.ps.GetCursor(), s.cs.GetCursorField()), Spec: s.ps}
			inputs = append(inputs, in)
		}
		if ownCode(spec) || sql && (answer == nil || !Lands(spec, answer, name)) {
			in := inputs[len(inputs)-1]
			for _, err := range []error{ReadProblem(spec, name, read), InputProblem(spec, in)} {
				if err != nil {
					problems = append(problems, err)
				}
			}
			warnings = append(warnings, volatileWarnings(s.cs, s.ps, rehashed)...)
			continue
		}
		mode := StreamMode(spec, caps, read, len(s.cs.GetPrimaryKey()) > 0)
		merges = merges || mode == destination.Merge
		if err := SyncProblem(mode, name, read); err != nil {
			problems = append(problems, err)
		}
		if err := HoldProblem(caps, mode, len(s.cs.GetPrimaryKey()) > 0, name, s.ps); err != nil {
			problems = append(problems, err)
		}
		if err := ReadProblem(spec, name, read); err != nil {
			problems = append(problems, err)
		}
		d := deliveryStream(s.cs, s.ps, read, mode)
		ds = append(ds, d)
		p := delivery.PlanStream(caps, d, settings.Require)
		cursor := cmp.Or(s.ps.GetCursor(), s.cs.GetCursorField())
		versions := !sql && keepsVersions(read, d.Keyed, cursor, p.Dedupe)
		if w := cursorWarning(read, d.Keyed, p.Dedupe, versions, cursor, s.cs.GetColumns()); w != "" {
			warnings = append(warnings, &apiv1.PlanWarning{Stream: name, Message: w})
		}
		warnings = append(warnings, volatileWarnings(s.cs, s.ps, versions || rehashed)...)
		sp := &apiv1.StreamPlan{Name: name, Level: levels[p.Level], Dedupe: apiDedupe(p.Dedupe), Collapse: p.Collapse, Reason: p.Why,
			Write: apiWriteMode(mode), TypeChanges: typeChanges(spec, s.ps), Table: spec.GetDestination().GetTables()[name]}
		w := WriterOperator(s.cs.GetPrimaryKey(), oneLane)
		w.Need.KeyGroups = versions
		sp.Partitioning, sp.Operators = Place(sourceOf(spec, s.cs, s.ps), w).API()
		plans = append(plans, sp)
	}
	if ownCode(spec) {
		for _, o := range Outputs(spec, caps, inputs) {
			if err := OutputProblem(o, inputs); err != nil {
				problems = append(problems, err)
			}
			merges = merges || o.Mode == destination.Merge
			d := o.Delivery()
			ds = append(ds, d)
			p := delivery.PlanStream(caps, d, settings.Require)
			sp := &apiv1.StreamPlan{Name: o.Name, Level: levels[p.Level], Dedupe: apiDedupe(p.Dedupe), Reason: p.Why, Write: apiWriteMode(o.Mode),
				TypeChanges: typeChanges(spec, nil)}
			// The user's code gives its outputs no partitioning.
			sp.Partitioning, sp.Operators = Place(Partitioning{}, WriterOperator(o.PrimaryKey, oneLane)).API()
			plans = append(plans, sp)
		}
	}
	if sql && answer != nil {
		outs, reads := SQLOutputs(spec, caps, answer, inputs)
		for i, o := range outs {
			if err := OutputProblem(o, reads[i]); err != nil {
				problems = append(problems, err)
			}
			merges = merges || o.Mode == destination.Merge
			d := o.Delivery()
			ds = append(ds, d)
			p := delivery.PlanStream(caps, d, settings.Require)
			sp := &apiv1.StreamPlan{Name: o.Name, Level: levels[p.Level], Dedupe: apiDedupe(p.Dedupe), Reason: p.Why, Write: apiWriteMode(o.Mode),
				TypeChanges: typeChanges(spec, o.Spec), Table: spec.GetDestination().GetTables()[o.Name]}
			st := answer.Statements[i]
			sp.Partitioning, sp.Operators = StatementPath(statementSource(spec, cat, st), st, o.PrimaryKey, oneLane).API()
			plans = append(plans, sp)
		}
		problems = append(problems, SQLSettingProblems(spec, caps, answer, inputs, outs)...)
	}
	deletesIgnored(merges || len(streams) == 0 && WriteMode(spec) == destination.Merge)
	problems = append(problems, delivery.Problems(caps, settings, ds)...)
	for _, w := range delivery.Warnings(caps, settings, ds) {
		warnings = append(warnings, &apiv1.PlanWarning{Stream: w.Stream, Message: w.Message})
	}
	return plans, problems, warnings
}

// mayMerge reports whether, without the source's catalog, a stream may be
// written with merge: the spec or a transform's output sets merge, or with no
// mode set, a stream may be keyed and read with cdc into a destination that
// merges.
func mayMerge(spec *apiv1.PipelineSpec, caps destination.Capabilities) bool {
	if slices.ContainsFunc(declaredOutputs(spec), func(o *apiv1.TransformOutput) bool { return o.GetWrite() == apiv1.WriteMode_WRITE_MODE_MERGE }) {
		return true
	}
	if m := WriteMode(spec); m != 0 {
		return m == destination.Merge
	}
	if !caps.SupportsMode(destination.Merge) {
		return false
	}
	streams := spec.GetSource().GetStreams()
	return spec.GetTransform() != nil || len(streams) == 0 || slices.ContainsFunc(streams, func(ps *apiv1.PipelineStream) bool {
		read := ReadMode(spec, nil, ps)
		return read == apiv1.SyncMode_SYNC_MODE_UNSPECIFIED || read == apiv1.SyncMode_SYNC_MODE_CDC
	})
}

// tableProblems fails what destination.tables can't do: a table too long for
// the destination and, given the streams the destination gets (nil if that
// isn't known), a stream that isn't one of them, or a table that's another
// stream's own name. Without a transform, the destination gets the streams
// the pipeline reads; with transform.sql, its outputs and the streams that
// pass through. It fails a stream too whose table, as the engine names it,
// would be reserved.
func tableProblems(spec *apiv1.PipelineSpec, caps destination.Capabilities, read []string) []error {
	tables := spec.GetDestination().GetTables()
	var out []error
	keep := spec.GetDestination().GetNaming() == apiv1.Naming_NAMING_SOURCE
	for _, stream := range read {
		if table := streamschema.TableName(stream, keep); tables[stream] == "" && !streamschema.Reserved(stream) && streamschema.Reserved(table) {
			out = append(out, fmt.Errorf("stream %q would land in table %q, which starts with %s, and names that do are OpenETL's own: give it another in destination.tables", stream, table, streamschema.ReservedPrefix))
		}
	}
	for _, stream := range slices.Sorted(maps.Keys(tables)) {
		table := tables[stream]
		if limit := caps.MaxIdentifierLength; limit > 0 && len(table) > limit {
			out = append(out, fmt.Errorf("stream %q: table %q is longer than the destination's %d bytes", stream, table, limit))
		}
		switch {
		case read == nil || slices.Contains(read, stream):
		case spec.GetTransform().GetSql() != nil:
			out = append(out, fmt.Errorf("destination.tables names stream %q, which is neither an output of transform.sql nor a stream that passes through", stream))
		default:
			out = append(out, fmt.Errorf("destination.tables names stream %q, which the pipeline doesn't read", stream))
		}
		if table != stream && tables[table] == "" && slices.Contains(read, table) {
			out = append(out, fmt.Errorf("streams %q and %q would land in the same table, %q", stream, table, table))
		}
	}
	return out
}

// TableChanges warns of each stream a new version gives another table: what
// it delivered stays where it is, and the new table starts with what's read
// next. A stream the version before didn't read has delivered nothing.
func TableChanges(before, after *apiv1.PipelineSpec) []*apiv1.PlanWarning {
	was, now := before.GetDestination().GetTables(), after.GetDestination().GetTables()
	listed := before.GetSource().GetStreams()
	all := map[string]string{}
	maps.Copy(all, was)
	maps.Copy(all, now)
	var out []*apiv1.PlanWarning
	for _, stream := range slices.Sorted(maps.Keys(all)) {
		read := len(listed) == 0 || slices.ContainsFunc(listed, func(s *apiv1.PipelineStream) bool { return s.GetName() == stream })
		if read && was[stream] != now[stream] {
			out = append(out, &apiv1.PlanWarning{Stream: stream, Message: fmt.Sprintf(
				"its table changes: what it delivered stays in the old table, and the new one starts with what's read next; openetl reset --stream %s reads it all again", stream)})
		}
	}
	return out
}

// Replay is how a stream replays as it's read: as its catalog says, but
// superset when it's read with incremental, since each read starts at the
// last one's cursor floor, ties included.
func Replay(r source.Replay, read apiv1.SyncMode) source.Replay {
	if read == apiv1.SyncMode_SYNC_MODE_INCREMENTAL {
		return source.Superset
	}
	return r
}

// CursorProblem fails a stream read with incremental without a cursor, and a
// keyed one read with stream without one: its read start never changes, so
// without a cursor every event of a key would get the first's record ID, and
// be dropped as a repeat of it.
func CursorProblem(stream string, read apiv1.SyncMode, keyed bool, cursor string) error {
	if cursor != "" {
		return nil
	}
	switch {
	case read == apiv1.SyncMode_SYNC_MODE_INCREMENTAL:
		return fmt.Errorf("stream %q is read with incremental, which needs a cursor: the source names none, so set source.streams[].cursor", stream)
	case read == apiv1.SyncMode_SYNC_MODE_STREAM && keyed:
		return fmt.Errorf("stream %q has a primary key and is read with stream, which needs a cursor to tell one event of a key from the next: the source names none, so set source.streams[].cursor", stream)
	}
	return nil
}

// keepsVersions says the writer lanes of a stream the source writes to the
// destination keep the versions of its records, by key group: a keyed
// stream read with incremental by a cursor, deduped at apply, which gives a
// version read again at its cursor's value with other values an ID of its
// own (runner.VersionsOperator).
func keepsVersions(read apiv1.SyncMode, keyed bool, cursor string, dedupe destination.Dedupe) bool {
	return read == apiv1.SyncMode_SYNC_MODE_INCREMENTAL && keyed && cursor != "" && dedupe == destination.DedupeTarget
}

// cursorWarning warns of a keyed stream read with incremental and deduped at
// apply whose cursor's type holds whole days or seconds. Two changes of a row
// inside one such unit give it one cursor value, and so one _openetl_id.
// Where the stream's writer lanes keep the versions of its records
// (versions), the second gets an ID of its own, but a row that changes back
// within the unit to a version a read already gave doesn't: that version
// holds its ID, so the apply skips the change back, and the table ends
// with the version before it. Where
// they don't, once a read has written the first, the apply skips the second
// as a repeat. Empty means no warning, as for a cursor the catalog gives no
// type.
func cursorWarning(read apiv1.SyncMode, keyed bool, dedupe destination.Dedupe, versions bool, cursor string, columns []*apiv1.CatalogColumn) string {
	if read != apiv1.SyncMode_SYNC_MODE_INCREMENTAL || !keyed || dedupe != destination.DedupeTarget {
		return ""
	}
	i := slices.IndexFunc(columns, func(c *apiv1.CatalogColumn) bool { return c.GetName() == cursor })
	if i < 0 || !coarse(columns[i].GetType()) {
		return ""
	}
	const finer = "use a cursor that every update changes, at a finer precision, such as a microsecond timestamp, a row version or a sequence"
	if versions {
		return fmt.Sprintf("its cursor %q is %s, so two changes of a row can have one cursor value: "+
			"OpenETL tells the versions apart by their values, but a row that changes back within one cursor value to a version a read already gave "+
			"keeps that version's _openetl_id, so the apply skips it, and the table ends with the version before; "+finer, cursor, columns[i].GetType())
	}
	return fmt.Sprintf("its cursor %q is %s, so two changes of a row can have one cursor value, and then one _openetl_id: "+
		"once a read has written the first, the apply skips the second as a repeat, and the table keeps the first until a change moves the cursor; "+
		finer, cursor, columns[i].GetType())
}

// coarse reports whether an Arrow type, as the catalog names it, holds only
// whole days or seconds.
func coarse(t string) bool {
	return t == "date32" || t == "date64" || t == "time32[s]" || t == "timestamp[s]" || strings.HasPrefix(t, "timestamp[s, ")
}

func replay(r apiv1.Replay) source.Replay {
	if r == apiv1.Replay_REPLAY_EXACT {
		return source.Exact
	}
	return source.Superset
}
