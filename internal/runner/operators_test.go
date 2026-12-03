package runner

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/openetl-io/openetl/internal/checkpoint"
)

// An attempt drops the state of operators its version changed or dropped,
// and leaves the state of any other operator its job doesn't keep, which
// the engine refuses.
func TestWithoutDropped(t *testing.T) {
	rec := &checkpoint.Record{Epoch: 4, Snapshots: []checkpoint.Snapshot{
		{Operator: "window-kept", Runs: []string{"r1"}},
		{Operator: "window-old", Runs: []string{"r2"}},
		{Operator: "window-old", Runs: []string{"r3"}},
		{Operator: "window-drifted", Runs: []string{"r4"}},
	}}
	j := &Job{DroppedOperators: []string{"window-old", "window-gone"}, SQL: &SQLTransform{Operators: []string{"window-kept", "window-new"}}}
	got, dropped := j.withoutDropped(rec)
	var left []string
	for _, s := range got.Snapshots {
		left = append(left, s.Operator)
	}
	if !slices.Equal(dropped, []string{"window-old"}) || !slices.Equal(left, []string{"window-kept", "window-drifted"}) || got.Epoch != 4 {
		t.Errorf("dropped %v, left %v", dropped, left)
	}
	if len(rec.Snapshots) != 4 {
		t.Errorf("the record itself changed: %v", rec.Snapshots)
	}
	if got, dropped := (&Job{SQL: &SQLTransform{Operators: []string{"window-kept"}}}).withoutDropped(rec); got != rec || dropped != nil {
		t.Errorf("without dropped operators: %v, %v", got, dropped)
	}
	if got, _ := j.withoutDropped(nil); got != nil {
		t.Errorf("without a record: %v", got)
	}
	// A version without transform.sql drops every operator the one before
	// it kept.
	noSQL := &Job{DroppedOperators: []string{"window-kept", "window-old", "window-drifted"}}
	if got, dropped := noSQL.withoutDropped(rec); len(got.Snapshots) != 0 || len(dropped) != 3 {
		t.Errorf("without SQL: keeps %v, drops %v", got.Snapshots, dropped)
	}
}

// State a record names under an alias of an operator the job keeps is
// that operator's, so an attempt keeps it, though the version dropped the
// alias's ID.
func TestWithoutDroppedKeepsAnAliasesState(t *testing.T) {
	rec := &checkpoint.Record{Snapshots: []checkpoint.Snapshot{{Operator: "window-old"}, {Operator: "window-gone"}}}
	j := &Job{DroppedOperators: []string{"window-old", "window-gone"},
		SQL: &SQLTransform{Operators: []string{"window-new"}, Aliases: map[string][]string{"window-new": {"window-old"}}}}
	got, dropped := j.withoutDropped(rec)
	if !slices.Equal(dropped, []string{"window-gone"}) || len(got.Snapshots) != 1 || got.Snapshots[0].Operator != "window-old" {
		t.Errorf("dropped %v, kept %v", dropped, got.Snapshots)
	}
}

// A redo starts without the state of the version's dropped operators, as
// the attempt that wrote the epoch did, whether or not that attempt took a
// reset.
func TestARedoStartsWithoutTheDroppedOperators(t *testing.T) {
	j := &Job{Streams: []Stream{{Name: "a"}}, DroppedOperators: []string{"window-old"}, SQL: &SQLTransform{Operators: []string{"window-new"},
		Expected: []ExpectedOutput{{Name: "x", Input: "a", Operator: "window-new"}}}}
	before := &checkpoint.Record{Epoch: 4, Generation: 1, Reset: "0001", Streams: map[string]checkpoint.StreamState{"a": {Splits: []checkpoint.SplitState{{State: []byte("4")}}}},
		Snapshots: []checkpoint.Snapshot{{Operator: "window-old", Runs: []string{"window-old/g1/e4/kg0-255.run"}}}}
	ref := before.Ref()
	for _, rec := range []*checkpoint.Record{
		{Epoch: 5, Generation: 2, Previous: &ref, Reset: "0001"},
		{Epoch: 5, Generation: 2, Previous: &ref, Reset: "0002", ResetStreams: []string{"a"}},
	} {
		if got := j.redoStart(rec, before); len(got.Snapshots) != 0 {
			t.Errorf("a redo of %+v restores %v", rec, got.Snapshots)
		}
	}
	if len(before.Snapshots) != 1 {
		t.Error("the record before was changed")
	}
}

// Both restore paths, on one process and on workers, take a newer reset
// and drop the version's dropped operators.
func TestRestoring(t *testing.T) {
	rec := &checkpoint.Record{Epoch: 4, Reset: "r1", Streams: map[string]checkpoint.StreamState{"orders": {Splits: []checkpoint.SplitState{{State: []byte("pos")}}}, "users": {Splits: []checkpoint.SplitState{{State: []byte("pos")}}}},
		Snapshots: []checkpoint.Snapshot{{Operator: "window-kept"}, {Operator: "window-old"}}}
	j := &Job{Streams: []Stream{{Name: "orders"}, {Name: "users"}}, Resets: []Reset{{ID: "r2", Streams: []string{"users"}}},
		DroppedOperators: []string{"window-old"}, SQL: &SQLTransform{Operators: []string{"window-kept"},
			Expected: []ExpectedOutput{{Name: "minutes", Input: "orders", Operator: "window-kept"}}}}
	got, reset, streams := j.restoring(rec, slog.New(slog.DiscardHandler))
	var left []string
	for _, s := range got.Snapshots {
		left = append(left, s.Operator)
	}
	if reset != "r2" || !slices.Equal(streams, []string{"users"}) || wholeState(got, "users") != nil || string(wholeState(got, "orders")) != "pos" || !slices.Equal(left, []string{"window-kept"}) {
		t.Errorf("reset %q, streams %v, operators %v", reset, got.Streams, left)
	}
}

// wholeState is the state of a stream's split read whole in r; nil if r
// hasn't the stream.
func wholeState(r *checkpoint.Record, stream string) []byte {
	if sp := r.Splits(stream); len(sp) > 0 {
		return sp[0].State
	}
	return nil
}
