package checkpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/platform/telemetry"
)

// ErrFenced: a newer generation has claimed the pipeline. The attempt must
// stop and never claim again.
var ErrFenced = errors.New("checkpoint: fenced by a newer generation")

// ErrUnreadable: a record HEAD or another record points to is missing, or
// isn't a record of that epoch and generation.
var ErrUnreadable = errors.New("checkpoint: record unreadable")

// ErrNewerFormat: a newer version wrote HEAD or a record in a way this one
// can't read without losing something, so it's refused. Its code is
// NEWER_VERSION.
var ErrNewerFormat = errors.New("checkpoint: the log was written by a newer version")

// currentFormat is the format of HEAD and of the records this version
// writes. A reader refuses with ErrNewerFormat a HEAD or record of a later
// format, and a record whose Requires names something not in requirements.
//
// What a version adds to the log follows these rules, so that the versions
// before it cope with it:
//   - A field that a version without it can do without is just added. That
//     version carries a record's keys it doesn't know to the records it
//     writes (Record.Carry), as they were, so they aren't lost; a field
//     whose value that would leave wrong isn't one of these.
//   - Any other field of a record, and every field that names objects (below
//     StateDir, HeldDir, QuarantineDir or the log's own), adds an entry to
//     requirements, which a record that holds the field names in Requires.
//     A version that doesn't know the entry refuses the record rather than
//     drop the field or delete what it names.
//   - A change no earlier version can read, such as a field changing its
//     meaning, and any field added to HEAD, which is written whole on every
//     claim and commit, raises currentFormat.
const currentFormat = 2

// requirements are what a record's Requires can name that this version
// reads; none yet.
var requirements = map[string]bool{}

// newer is the error for a HEAD or record (what) of format that requires
// requires, written by writer, which this version can't read; nil if it can.
func newer(what string, format uint32, requires []string, writer string) error {
	by := ""
	if writer != "" {
		by = ", written by OpenETL " + writer + ","
	}
	if format > currentFormat {
		return errs.Wrap(errs.NewerVersion, fmt.Errorf("%w: %s%s is format %d, and this version (%s) reads up to format %d; run the pipeline on a newer version", ErrNewerFormat, what, by, format, release(), currentFormat), "")
	}
	for _, r := range requires {
		if !requirements[r] {
			return errs.Wrap(errs.NewerVersion, fmt.Errorf("%w: %s%s requires %q, which this version (%s) doesn't know; run the pipeline on a newer version", ErrNewerFormat, what, by, r, release()), "")
		}
	}
	return nil
}

// release is the version that writes HEAD and records: this build's release.
var release = telemetry.Release

const claimAttempts = 16

type RecordRef struct {
	Epoch      uint64 `json:"epoch"`
	Generation uint64 `json:"generation"`
}

type Head struct {
	// The format HEAD is written in.
	Format uint32 `json:"format"`
	// The release of the version that wrote it; "dev" for a build that
	// isn't one.
	Writer     string `json:"writer,omitempty"`
	Generation uint64 `json:"generation"`
	// Owner is unique per attempt, so every HEAD write is distinct and an
	// unknown outcome can be resolved by reading HEAD back.
	Owner string `json:"owner"`
	// Nil before the first checkpoint.
	Record *RecordRef `json:"record,omitempty"`
	// The record's Previous, so a record that can't be read can be stepped
	// back from. Nil with First, and without Record.
	Previous *RecordRef `json:"previous,omitempty"`
	// Record is the log's first.
	First bool `json:"first,omitempty"`
}

func (h Head) equal(o Head) bool {
	if h.Generation != o.Generation || h.Owner != o.Owner || h.First != o.First {
		return false
	}
	return sameRef(h.Record, o.Record) && sameRef(h.Previous, o.Previous)
}

// check is why HEAD can't be read; nil if it can.
func (h Head) check() error {
	if err := newer("HEAD", h.Format, nil, h.Writer); err != nil {
		return err
	}
	switch {
	case h.Format == 0:
		return errors.New("checkpoint: HEAD has no format")
	case h.Record != nil && h.Previous == nil && !h.First:
		return fmt.Errorf("checkpoint: HEAD names record %d-g%d, and not the one before it", h.Record.Epoch, h.Record.Generation)
	}
	return nil
}

func sameRef(a, b *RecordRef) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// Before is the record before HEAD's: nil when HEAD's is the log's first,
// or there is none.
func (h Head) Before() *RecordRef { return h.Previous }

type StreamState struct {
	// The stream's splits: one, WholeStream, for a stream read whole.
	Splits []SplitState `json:"splits,omitempty"`
	// The engine's schema for the stream at this checkpoint: an Arrow IPC
	// stream holding only the schema.
	Schema []byte `json:"schema,omitempty"`
	// When the stream's current read started, in microseconds since the Unix
	// epoch. Rows read without a cursor carry it as their sequence.
	ReadStart int64 `json:"read_start,omitempty"`
	// How the stream's current read started. An attempt goes on with an
	// unfinished read only if it would start the stream's read the same way.
	ReadKind ReadKind `json:"read_kind,omitempty"`
	// What the stream's current read replaces, for an overwrite. An attempt
	// goes on with an unfinished overwrite only if it would replace the
	// same tables.
	ReadTarget *ReadTarget `json:"read_target,omitempty"`
	// The stream completed: every split did, and their states are where its
	// next sync starts.
	Complete bool `json:"complete,omitempty"`
	// Rows the source emitted in the epoch, quarantined ones included.
	Rows uint64 `json:"rows,omitempty"`
	// The schema the destination has, where columns are held whole; nil
	// where it's Schema.
	Delivered []byte `json:"delivered,omitempty"`
	// Columns and cells held back.
	Holds *Holds `json:"holds,omitempty"`
	// A stream a group window reads: its watermark past the exchange into
	// the window's keyed lanes, where the epoch started it and where its
	// barrier found it, which the windows closed up to, in microseconds
	// since the Unix epoch; the least int64 where it had none. A redo of
	// the epoch starts its windows at Floor and closes them at Closed. Nil:
	// not known.
	Floor  *int64 `json:"floor,omitempty"`
	Closed *int64 `json:"closed,omitempty"`
	// By group window's operator over the stream, where its destination's
	// writer lanes commit on their own: the steps of its watermark that
	// each keyed lane's rows met in the epoch, as EncodeSteps keeps them
	// against Splits and Floor, which a redo of the epoch replays. Missing:
	// none past Floor, or none recorded.
	Steps map[string][]byte `json:"steps,omitempty"`
}

// ReadKind is how a stream's read starts, and what the destination makes of
// it.
type ReadKind string

const (
	// ReadOn goes on from where the stream's last read ended, and writes its
	// rows as it reads them.
	ReadOn ReadKind = ""
	// ReadWhole starts with no state, to read the whole stream: a full
	// refresh, written as it reads.
	ReadWhole ReadKind = "whole"
	// ReadOverwrite starts with no state, and replaces the destination's
	// table with what it wrote when it ends.
	ReadOverwrite ReadKind = "overwrite"
)

// ReadTarget is what an overwrite read replaces, as the job names it.
type ReadTarget struct {
	// The destination's namespace; empty: its default.
	Namespace string `json:"namespace,omitempty"`
	// By the stream each table is of, its name in destination.tables;
	// empty: from the stream's name, by the naming.
	Tables map[string]string `json:"tables,omitempty"`
	// The naming keeps the source's names.
	SourceNames bool `json:"source_names,omitempty"`
}

// Equal reports whether t and u name the same tables; nil names none.
func (t *ReadTarget) Equal(u *ReadTarget) bool {
	if t == nil || u == nil {
		return t == u
	}
	return t.Namespace == u.Namespace && t.SourceNames == u.SourceNames && maps.Equal(t.Tables, u.Tables)
}

// WholeStream is the ID of the split that is the whole stream: a stream
// read whole has it alone.
const WholeStream = ""

// SplitState is one of a stream's splits: a resumable slice of its read,
// such as a key range or a partition.
type SplitState struct {
	ID    string `json:"id"`
	State []byte `json:"state,omitempty"`
	// The split completed, and State is where its part of the next sync
	// starts.
	Complete bool `json:"complete,omitempty"`
	// As Record.Forced and Record.Reread, for the split.
	Forced bool `json:"forced,omitempty"`
	Reread bool `json:"reread,omitempty"`
	// A stream with event time: the split's watermark at the barrier, in
	// microseconds since the Unix epoch, where a restore starts it; the
	// largest int64 is the end of its input. Nil: it has none.
	Watermark *int64 `json:"watermark,omitempty"`
}

// Holds are a stream's held columns and cells, where their values are, and
// how far a release has got.
type Holds struct {
	Columns []ColumnHold `json:"columns,omitempty"`
	// By column.
	Cells map[string]CellHold `json:"cells,omitempty"`
	// The epochs with held files, by generation. Records are pruned, so a
	// release finds the files by these, and a file outside them is an
	// orphan.
	Epochs []HeldEpochs `json:"epochs,omitempty"`
	Replay *Replay      `json:"replay,omitempty"`
}

// ColumnHold is a column held whole.
type ColumnHold struct {
	Column string `json:"column"`
	// The field the destination has, as an Arrow IPC stream holding a
	// schema with only it; nil if it has none.
	Delivered []byte    `json:"delivered,omitempty"`
	Reason    string    `json:"reason"`
	Since     RecordRef `json:"since"`
	Started   time.Time `json:"started,omitzero"`
	// Its values are dropped, and the column stays as the destination has
	// it.
	Discarded bool       `json:"discarded,omitempty"`
	Cause     *HoldCause `json:"cause,omitempty"`
	Refused   *Refused   `json:"refused,omitempty"`
}

// CellHold is a column's held cells.
type CellHold struct {
	Cells uint64 `json:"cells"`
	// The first cell's.
	Reason  string    `json:"reason"`
	Since   RecordRef `json:"since"`
	Started time.Time `json:"started,omitzero"`
	Refused *Refused  `json:"refused,omitempty"`
}

// HoldCause is why a column is held whole.
type HoldCause struct {
	Kind HoldKind `json:"kind,omitempty"`
	// HoldPolicy's schema policy.
	Policy string `json:"policy,omitempty"`
	// HoldGroup's column.
	With string `json:"with,omitempty"`
	// The column's source name.
	Source string `json:"source,omitempty"`
	// The change, in logical types. From is empty for a column the
	// destination doesn't have.
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
	// From the destination's refusal: what it can't do, the change in its
	// type names, and a statement that makes it take the change.
	Refusal  string `json:"refusal,omitempty"`
	FromType string `json:"from_type,omitempty"`
	ToType   string `json:"to_type,omitempty"`
	Fix      string `json:"fix,omitempty"`
}

type HoldKind string

const (
	HoldPolicy      HoldKind = "policy"
	HoldRefused     HoldKind = "refused"
	HoldFixed       HoldKind = "fixed"
	HoldColumnLimit HoldKind = "column_limit"
	HoldGroup       HoldKind = "group"
)

// Refused is a release that didn't clear its hold: the destination refused
// the column again, or released cells still don't fit. The hold stays, and
// the release isn't taken again.
type Refused struct {
	// The release's ID.
	Release string `json:"release"`
	Reason  string `json:"reason"`
}

// HeldEpochs are generation Generation's epochs From to To, inclusive.
type HeldEpochs struct {
	Generation uint64 `json:"generation"`
	From       uint64 `json:"from"`
	To         uint64 `json:"to"`
}

// Replay is a release being patched in: the released columns, the held
// files read in order, and where the replay has got.
type Replay struct {
	Columns []string `json:"columns"`
	Files   []string `json:"files"`
	// By column, the index in Files of the first file its values held
	// whole are read from, and the first its held cells are: what the files
	// before hold of it is of a hold of that kind that has ended. A column
	// without one is read from the first file.
	First      map[string]int `json:"first,omitempty"`
	FirstCells map[string]int `json:"first_cells,omitempty"`
	File       int            `json:"file,omitempty"`
	Row        uint64         `json:"row,omitempty"`
	// Cells read that still don't fit, which stay held.
	StillHeld uint64 `json:"still_held,omitempty"`
	// The released columns' cells held since the replay began, which aren't
	// in Files and stay held once it ends.
	Held map[string]CellHold `json:"held,omitempty"`
	// Released column holds whose values go to a new version of the
	// column, col__v2; the column keeps its delivered type.
	Versioned []ColumnHold `json:"versioned,omitempty"`
	// The IDs of the releases of cell holds, by column.
	CellReleases map[string]string `json:"cell_releases,omitempty"`
	// The IDs of the releases of columns held whole, by column.
	WholeReleases map[string]string `json:"whole_releases,omitempty"`
	// By column, where the hold it ends that held the column whole started;
	// missing for a column whose cells alone it releases.
	Since map[string]RecordRef `json:"since,omitempty"`
	// As Since, when that hold started; missing where it isn't known.
	Started map[string]time.Time `json:"started,omitempty"`
}

// Took reports whether the replay took release id, of col: a discard of a
// release names the replay by it, whatever holds col has since.
func (r *Replay) Took(col, id string) bool {
	return id != "" && (r.CellReleases[col] == id || r.WholeReleases[col] == id)
}

// HeldDir holds a pipeline's held values, next to its checkpoints:
// {org}/{pipeline}/_held/{g}/{N}/{stream}/part-{k}.parquet, with the
// stream's name percent-encoded.
const HeldDir = "_held"

// OutputState is one of a transform's outputs at a checkpoint.
type OutputState struct {
	// As StreamState's.
	Schema []byte `json:"schema,omitempty"`
	// Rows the transform output in the epoch, quarantined ones included.
	Rows uint64 `json:"rows,omitempty"`
	// As StreamState's, for a SQL transform's output; the source's streams
	// then hold nothing.
	Delivered []byte `json:"delivered,omitempty"`
	Holds     *Holds `json:"holds,omitempty"`
}

// HoldsOf are what the stream or output named holds at the record: an
// output's, with a SQL transform, and otherwise the stream's.
func (r *Record) HoldsOf(name string) *Holds {
	if h := r.Outputs[name].Holds; h != nil {
		return h
	}
	return r.Streams[name].Holds
}

// QuarantineFile holds the records of one stream the engine quarantined in
// an epoch.
type QuarantineFile struct {
	Stream string `json:"stream"`
	// Stream is one of a transform's outputs.
	Output bool   `json:"output,omitempty"`
	URL    string `json:"url"`
	Rows   uint64 `json:"rows"`
	// Its rows by cause, as the engine reports them.
	Causes []QuarantineCause `json:"causes,omitempty"`
}

// QuarantineCause is how many of a file's rows were quarantined for one
// cause, as the engine reports it.
type QuarantineCause struct {
	Code string `json:"code"`
	// Empty where no one column was the cause.
	Column string `json:"column,omitempty"`
	// Set where the stream holds cells: why the rows weren't held.
	NotHeld string `json:"not_held,omitempty"`
	Rows    uint64 `json:"rows"`
}

// Snapshot is a stateful operator's state on one lane at a checkpoint, for
// the lane's key groups. An operator's snapshots in a record hold every key
// group between them. A record keeps one that names no object too: Data
// holds what the engine keeps beside the runs, as where a group window's
// windows are gone up to, and Pending what the lane changed since its last
// run.
type Snapshot struct {
	Operator  string        `json:"operator"`
	KeyGroups KeyGroupRange `json:"key_groups"`
	// The layout of the state's keys.
	Layout uint32 `json:"layout"`
	// What the engine opens it by.
	Data []byte `json:"data,omitempty"`
	// The objects it names, below StateDir: what retention keeps.
	Runs []string `json:"runs,omitempty"`
	// The lane's changes since it last wrote a run, which the record carries
	// in place of one, in the engine's encoding. They name no object.
	Pending []byte `json:"pending,omitempty"`
}

// KeyGroups is how many key groups a pipeline has unless its job says
// otherwise.
const KeyGroups = 256

// KeyGroupRange is key groups First to Last, inclusive.
type KeyGroupRange struct {
	First int `json:"first"`
	Last  int `json:"last"`
}

// Record is one checkpoint. Records are immutable once written.
type Record struct {
	// The format it's written in, and the release of the version that wrote
	// it, which Commit sets.
	Format uint32 `json:"format"`
	Writer string `json:"writer,omitempty"`
	// What a version must know to read it (requirements).
	Requires   []string `json:"requires,omitempty"`
	Epoch      uint64   `json:"epoch"`
	Generation uint64   `json:"generation"`
	// What HEAD pointed to before this record. Recovery rewinds to it when the
	// epoch is lost.
	Previous *RecordRef `json:"previous,omitempty"`
	// The source's streams. With a transform, they're its inputs.
	Streams map[string]StreamState `json:"streams"`
	// A transform's outputs, which are the destination's streams. Nil
	// without a transform.
	Outputs map[string]OutputState `json:"outputs,omitempty"`
	// The pipeline's key groups.
	KeyGroups int `json:"key_groups"`
	// What the destination's writer lanes staged for the epoch, one each,
	// which commit and recovery get.
	Committables [][]byte `json:"committables"`
	// What each committable holds, by its index, in the layout of the
	// attempt that wrote it; nil from an attempt without workers.
	Coverage []Coverage `json:"coverage,omitempty"`
	// The SHA-256, in hex, of the SQL transform's statements that wrote the
	// epoch; empty without one.
	SQLDigest string `json:"sql_digest,omitempty"`
	// The files the dataflow staged for a destination that loads them, by
	// the destination's stream.
	Files map[string][]StagedFile `json:"files,omitempty"`
	// The state of the stateful operators, and of those that keep the
	// versions of keyed streams' records.
	Snapshots []Snapshot `json:"snapshots,omitempty"`
	// What each stateful operator did in the epoch, and held at its
	// barrier.
	Operators []Operator `json:"operators,omitempty"`
	// Records quarantined in this epoch. Files no record lists are orphans.
	Quarantine []QuarantineFile `json:"quarantine,omitempty"`
	// Streams whose barrier was placed without a resume point, on any of
	// their splits. Restoring from this record re-reads rows that may already
	// be applied.
	Forced []string `json:"forced,omitempty"`
	// Streams that read rows again in this epoch, on any of their splits:
	// after a restore from a forced barrier, before their next resume point.
	// Those rows may repeat rows an earlier epoch committed.
	Reread []string `json:"reread,omitempty"`
	// The sync that wrote it. A later attempt of the same sync doesn't read
	// the streams it completed.
	Sync string `json:"sync,omitempty"`
	// The record the sync started after, the zero ref if none, and the rows
	// each stream's source emitted in the sync so far. Pruning drops the
	// sync's earlier records, so this record alone says what the sync
	// committed. Nil without a sync.
	SyncStart *RecordRef        `json:"sync_start,omitempty"`
	SyncRows  map[string]uint64 `json:"sync_rows,omitempty"`
	// In a Flink pipeline, the Flink checkpoint the epoch ends at.
	Flink *FlinkCheckpoint `json:"flink,omitempty"`
	// The newest reset the log has taken, carried from record to record: an
	// attempt reads again the streams of resets newer than it.
	Reset string `json:"reset,omitempty"`
	// The streams that this record's attempt read again from the start, by
	// the resets it took, set only on its first record: its epoch started
	// from the record before without their positions and the state of the
	// statements that read them.
	ResetStreams []string  `json:"reset_streams,omitempty"`
	CreatedAt    time.Time `json:"created_at"`

	// Of a record read: what it holds that this version doesn't know.
	unknown *unknown
}

// FlinkCheckpoint is where a Flink pipeline's record stands in Flink's
// checkpoints. IDs repeat across jobs, so Job qualifies Checkpoint.
type FlinkCheckpoint struct {
	Job        string `json:"job"`
	Checkpoint int64  `json:"checkpoint"`
	// A stop's savepoint: the directory it's written below. Empty for a
	// checkpoint.
	Savepoint string `json:"savepoint,omitempty"`
	// The path Job was deployed from; empty for none.
	From string `json:"from,omitempty"`
}

// Coverage is what one committable holds: rows of its splits. With a SQL
// transform, a split is named once for each output whose rows of it the
// committable holds.
type Coverage struct {
	Splits []CoveredSplit `json:"splits,omitempty"`
	// With a SQL transform that keeps state: the key groups its writer lane
	// owned, of whose state the committable holds what the stateful
	// statements' outputs gave, windows the epoch closed with no row read
	// among them. Nil without one.
	KeyGroups *KeyGroupRange `json:"key_groups,omitempty"`
}

// CoveredSplit is a split whose rows in KeyGroups a committable holds.
type CoveredSplit struct {
	Stream string `json:"stream"`
	ID     string `json:"id,omitempty"`
	// With a SQL transform: the output, which a statement writes from
	// Stream, whose rows of the split these are.
	Output string `json:"output,omitempty"`
	// Nil: all of them.
	KeyGroups *KeyGroupRange `json:"key_groups,omitempty"`
	// Where the split's part of the epoch began: its state at the barrier
	// before, or as it joined the stream or its read started. Nil: its
	// beginning. The record's state of the split is where it ended.
	From []byte `json:"from,omitempty"`
	// The rows the split emitted in the epoch, to every writer lane; 0 if
	// not known.
	Rows uint64 `json:"rows,omitempty"`
	// With KeyGroups: the primary key whose groups they are, Output's with
	// one, else the stream's.
	Key []string `json:"key,omitempty"`
}

// SplitRef names one of a stream's splits.
type SplitRef struct {
	Stream, ID string
}

// StagedFile is one of an epoch's staged Parquet files, its path below the
// pipeline's staging prefix.
type StagedFile struct {
	Path  string `json:"path"`
	Rows  uint64 `json:"rows"`
	Bytes uint64 `json:"bytes"`
}

func (r *Record) Ref() RecordRef { return RecordRef{Epoch: r.Epoch, Generation: r.Generation} }

// check is why r, read as ref, can't be read; nil if it can. A record of a
// later format, or that requires what this version doesn't know, fails with
// ErrNewerFormat, and one that isn't a record of ref with ErrUnreadable.
func (r *Record) check(ref RecordRef) error {
	what := fmt.Sprintf("record %d-g%d", ref.Epoch, ref.Generation)
	if err := newer(what, r.Format, r.Requires, r.Writer); err != nil {
		return err
	}
	switch {
	case r.Ref() != ref:
		return fmt.Errorf("%w: %s holds %d-g%d", ErrUnreadable, what, r.Epoch, r.Generation)
	case r.Format == 0:
		return fmt.Errorf("%w: %s has no format", ErrUnreadable, what)
	case r.KeyGroups <= 0:
		return fmt.Errorf("%w: %s has no key groups", ErrUnreadable, what)
	}
	return nil
}

// Splits returns a stream's splits; nil if the record doesn't have the
// stream.
func (r *Record) Splits(stream string) []SplitState { return r.Streams[stream].Splits }

// SetSplits sets a stream's splits, and the record's marks for it, keeping
// its other fields.
func (r *Record) SetSplits(stream string, splits []SplitState) {
	st := r.Streams[stream]
	st.Splits, st.Complete = splits, len(splits) > 0
	forced, reread := false, false
	for _, sp := range splits {
		st.Complete = st.Complete && sp.Complete
		forced, reread = forced || sp.Forced, reread || sp.Reread
	}
	r.Streams[stream] = st
	r.Forced = slices.DeleteFunc(r.Forced, func(s string) bool { return s == stream })
	r.Reread = slices.DeleteFunc(r.Reread, func(s string) bool { return s == stream })
	if forced {
		r.Forced = append(r.Forced, stream)
		slices.Sort(r.Forced)
	}
	if reread {
		r.Reread = append(r.Reread, stream)
		slices.Sort(r.Reread)
	}
}

// Log is one pipeline's checkpoint log, under {org}/{pipeline}/_checkpoints/.
type Log struct {
	store Store
	// {org}/{pipeline}/
	root   string
	prefix string
}

func NewLog(store Store, org, pipeline string) *Log {
	root := org + "/" + pipeline + "/"
	return &Log{store: store, root: root, prefix: root + "_checkpoints/"}
}

func (l *Log) headKey() string { return l.prefix + "HEAD" }

// Zero-padded, so listings sort by epoch.
func (l *Log) recordKey(ref RecordRef) string {
	return fmt.Sprintf("%s%020d-g%020d.json", l.prefix, ref.Epoch, ref.Generation)
}

func (l *Log) readHead(ctx context.Context) (Head, Version, error) {
	data, v, err := l.store.Get(ctx, l.headKey())
	if err != nil {
		return Head{}, "", err
	}
	var h Head
	if err := json.Unmarshal(data, &h); err != nil {
		// A later format may have changed what a field holds.
		var f struct {
			Format uint32 `json:"format"`
			Writer string `json:"writer"`
		}
		if json.Unmarshal(data, &f) == nil {
			if err := newer("HEAD", f.Format, nil, f.Writer); err != nil {
				return Head{}, "", err
			}
		}
		return Head{}, "", fmt.Errorf("checkpoint: decode HEAD: %w", err)
	}
	if err := h.check(); err != nil {
		return Head{}, "", err
	}
	return h, v, nil
}

// Latest is HEAD's record, without claiming the pipeline; nil before the
// first checkpoint.
func (l *Log) Latest(ctx context.Context) (*Record, error) {
	h, _, err := l.readHead(ctx)
	if errors.Is(err, ErrNotFound) || (err == nil && h.Record == nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return l.Record(ctx, *h.Record)
}

// Restorable is the record an attempt would restore, without claiming the
// pipeline: HEAD's, or where that can't be read, the one before it, which
// an attempt rewinds to if its job lets it. Nil before the first checkpoint,
// and where the unreadable record is the log's first. It fails with
// ErrUnreadable if HEAD doesn't name the record before its own, or that one
// can't be read either.
func (l *Log) Restorable(ctx context.Context) (*Record, error) {
	h, _, err := l.readHead(ctx)
	if errors.Is(err, ErrNotFound) || (err == nil && h.Record == nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r, err := l.Record(ctx, *h.Record)
	if !errors.Is(err, ErrUnreadable) {
		return r, err
	}
	before := h.Before()
	if before == nil {
		return nil, nil
	}
	return l.Record(ctx, *before)
}

// Record reads a record. One that's missing, can't be decoded or isn't a
// record of ref fails with ErrUnreadable; one this version can't read
// without losing something with ErrNewerFormat.
func (l *Log) Record(ctx context.Context, ref RecordRef) (*Record, error) {
	data, _, err := l.store.Get(ctx, l.recordKey(ref))
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: record %d-g%d is missing (%w)", ErrUnreadable, ref.Epoch, ref.Generation, err)
	}
	if err != nil {
		return nil, fmt.Errorf("checkpoint: read record %d-g%d: %w", ref.Epoch, ref.Generation, err)
	}
	var r Record
	if err := json.Unmarshal(data, &r); err != nil {
		// A later format may have changed what a field holds: that's no
		// reason to step back from the record.
		var f struct {
			Format   uint32   `json:"format"`
			Writer   string   `json:"writer"`
			Requires []string `json:"requires"`
		}
		if json.Unmarshal(data, &f) == nil {
			if err := newer(fmt.Sprintf("record %d-g%d", ref.Epoch, ref.Generation), f.Format, f.Requires, f.Writer); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("%w: decode record %d-g%d: %w", ErrUnreadable, ref.Epoch, ref.Generation, err)
	}
	if err := r.check(ref); err != nil {
		return nil, err
	}
	return &r, nil
}

// Claim takes the pipeline for owner under HEAD's generation plus one. owner
// must be unique per attempt.
func (l *Log) Claim(ctx context.Context, owner string) (sess *Session, err error) {
	defer func(start time.Time) { recordWrite(ctx, "claim", start, err) }(time.Now())
	for range claimAttempts {
		cur, v, err := l.readHead(ctx)
		var (
			next  Head
			nv    Version
			werr  error
			fresh = errors.Is(err, ErrNotFound)
		)
		switch {
		case fresh:
			next = Head{Generation: 1, Owner: owner}
		case err != nil:
			return nil, fmt.Errorf("checkpoint: claim: %w", err)
		default:
			next = Head{Generation: cur.Generation + 1, Owner: owner, Record: cur.Record, Previous: cur.Previous, First: cur.First}
		}
		next.Format, next.Writer = currentFormat, release()
		data, err := json.Marshal(next)
		if err != nil {
			return nil, err
		}
		if fresh {
			nv, werr = l.store.Create(ctx, l.headKey(), data)
		} else {
			nv, werr = l.store.Swap(ctx, l.headKey(), data, v)
		}
		if werr == nil {
			return &Session{log: l, owner: owner, head: next, version: nv}, nil
		}
		if errors.Is(werr, ErrPrecondition) {
			recordConflict(ctx, "claim")
			continue // lost a race; claim on top of the winner
		}
		// Unknown outcome. Only our write carries our owner.
		got, gv, rerr := l.readHead(ctx)
		if errors.Is(rerr, ErrNotFound) {
			continue // the first create didn't land
		}
		if rerr != nil {
			return nil, fmt.Errorf("checkpoint: claim outcome unknown (%w), re-read failed: %w", werr, rerr)
		}
		if got.equal(next) {
			return &Session{log: l, owner: owner, head: next, version: gv}, nil
		}
	}
	return nil, fmt.Errorf("checkpoint: claim: gave up after %d attempts", claimAttempts)
}

// Session is an attempt's ownership of a pipeline's log. Its methods must not
// be called concurrently.
type Session struct {
	log     *Log
	owner   string
	head    Head
	version Version
}

func (s *Session) Generation() uint64 { return s.head.Generation }

// Head returns HEAD as this session last wrote or read it.
func (s *Session) Head() Head { return s.head }

// Load returns the record HEAD points to, or nil if there is none.
func (s *Session) Load(ctx context.Context) (*Record, error) {
	if s.head.Record == nil {
		return nil, nil
	}
	return s.log.Record(ctx, *s.head.Record)
}

// Commit writes rec, setting its Format, Writer, Generation and Previous,
// and moves HEAD to it. On an error other than ErrFenced the outcome is
// unknown, and calling Commit again with the same rec is safe.
func (s *Session) Commit(ctx context.Context, rec *Record) (err error) {
	defer func(start time.Time) { recordWrite(ctx, "commit", start, err) }(time.Now())
	if rec.KeyGroups <= 0 {
		return fmt.Errorf("checkpoint: record %d has no key groups", rec.Epoch)
	}
	for _, r := range rec.Requires {
		if !requirements[r] {
			return fmt.Errorf("checkpoint: record %d requires %q, which this version doesn't know", rec.Epoch, r)
		}
	}
	rec.Format, rec.Writer = currentFormat, release()
	rec.Generation = s.head.Generation
	rec.Previous = s.head.Record
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	ref := rec.Ref()
	key := s.log.recordKey(ref)
	if _, werr := s.log.store.Create(ctx, key, data); werr != nil {
		// It may exist from an earlier call with the same rec.
		existing, _, gerr := s.log.store.Get(ctx, key)
		switch {
		case gerr == nil && !bytes.Equal(existing, data):
			return fmt.Errorf("checkpoint: record %d-g%d exists with different content", ref.Epoch, ref.Generation)
		case gerr != nil:
			return fmt.Errorf("checkpoint: write record %d-g%d (%w), re-read: %w", ref.Epoch, ref.Generation, werr, gerr)
		}
	}
	return s.swapHead(ctx, Head{Generation: s.head.Generation, Owner: s.owner, Record: &ref, Previous: rec.Previous, First: rec.Previous == nil})
}

// Check reads HEAD, and returns ErrFenced if another attempt has claimed the
// pipeline since this session did.
func (s *Session) Check(ctx context.Context) error {
	cur, _, err := s.log.readHead(ctx)
	if err != nil {
		return fmt.Errorf("checkpoint: read HEAD: %w", err)
	}
	if cur.Generation != s.head.Generation || cur.Owner != s.owner {
		return fmt.Errorf("%w: HEAD is generation %d (%s), this session is %d", ErrFenced, cur.Generation, cur.Owner, s.head.Generation)
	}
	return nil
}

// RewindTo moves HEAD back to an earlier record, or to none.
func (s *Session) RewindTo(ctx context.Context, to *Record) (err error) {
	defer func(start time.Time) { recordWrite(ctx, "rewind", start, err) }(time.Now())
	next := Head{Generation: s.head.Generation, Owner: s.owner}
	if to != nil {
		ref := to.Ref()
		next.Record, next.Previous, next.First = &ref, to.Previous, to.Previous == nil
	}
	return s.swapHead(ctx, next)
}

func (s *Session) swapHead(ctx context.Context, next Head) error {
	next.Format, next.Writer = currentFormat, release()
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	v, werr := s.log.store.Swap(ctx, s.log.headKey(), data, s.version)
	if werr == nil {
		s.head, s.version = next, v
		return nil
	}
	if errors.Is(werr, ErrPrecondition) {
		recordConflict(ctx, "swap")
	}
	// Rejected or unknown: HEAD says which.
	cur, cv, err := s.log.readHead(ctx)
	if err != nil {
		return fmt.Errorf("checkpoint: HEAD swap failed (%w), re-read failed: %w", werr, err)
	}
	switch {
	case cur.equal(next): // our write landed
		s.head, s.version = next, cv
		return nil
	case cur.Generation != s.head.Generation || cur.Owner != s.owner: // replaced
		return fmt.Errorf("%w: HEAD is generation %d (%s), this session is %d", ErrFenced, cur.Generation, cur.Owner, s.head.Generation)
	case cur.equal(s.head): // our write didn't land; the caller may retry
		return fmt.Errorf("checkpoint: HEAD swap not applied: %w", werr)
	default:
		return fmt.Errorf("checkpoint: HEAD changed under this session to %+v", cur)
	}
}
