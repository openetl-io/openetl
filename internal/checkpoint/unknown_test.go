package checkpoint_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/openetl-io/openetl/internal/checkpoint"
)

func recordKey(ref checkpoint.RecordRef) string {
	return "org/pipe/_checkpoints/" + pad(ref.Epoch) + "-g" + pad(ref.Generation) + ".json"
}

// rewrite replaces a record's object with edit's change to its JSON, as a
// later version would have written it.
func rewrite(t *testing.T, store checkpoint.Store, ref checkpoint.RecordRef, edit func(map[string]any)) {
	t.Helper()
	data, _, err := store.Get(t.Context(), recordKey(ref))
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	edit(raw)
	if err := store.Delete(t.Context(), recordKey(ref)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(t.Context(), recordKey(ref), must(json.Marshal(raw))); err != nil {
		t.Fatal(err)
	}
}

func rawRecord(t *testing.T, store checkpoint.Store, ref checkpoint.RecordRef) map[string]any {
	t.Helper()
	data, _, err := store.Get(t.Context(), recordKey(ref))
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

// at is the object at path in raw: a key of an object, or [k=v] for the
// element of a list whose k is v.
func at(raw any, path ...string) map[string]any {
	for _, p := range path {
		if strings.HasPrefix(p, "[") {
			key, want, _ := strings.Cut(p[1:len(p)-1], "=")
			list, _ := raw.([]any)
			raw = nil
			for _, e := range list {
				if m, ok := e.(map[string]any); ok && fmt.Sprint(m[key]) == want {
					raw = m
				}
			}
			continue
		}
		m, _ := raw.(map[string]any)
		raw = m[p]
	}
	m, _ := raw.(map[string]any)
	return m
}

// The objects a record carries, at paths in its JSON.
var carriedAt = [][]string{
	{},
	{"streams", "a"},
	{"streams", "a", "splits", "[id=0]"},
	{"streams", "a", "holds"},
	{"streams", "a", "holds", "columns", "[column=c]"},
	{"streams", "a", "holds", "columns", "[column=c]", "cause"},
	{"streams", "a", "holds", "cells", "d"},
	{"streams", "a", "holds", "replay"},
	{"streams", "b", "holds"},
	{"outputs", "o"},
	{"outputs", "o", "holds"},
}

// first is a record of streams a and b, and output o, with holds: as an
// attempt of this version writes them.
func first(readStart int64) *checkpoint.Record {
	holds := func() *checkpoint.Holds {
		return &checkpoint.Holds{
			Columns: []checkpoint.ColumnHold{{Column: "c", Reason: "r", Cause: &checkpoint.HoldCause{Kind: checkpoint.HoldPolicy}}},
			Cells:   map[string]checkpoint.CellHold{"d": {Cells: 1, Reason: "r"}},
			Epochs:  []checkpoint.HeldEpochs{{Generation: 1, From: 1, To: 1}},
			Replay:  &checkpoint.Replay{Columns: []string{"e"}, Files: []string{"1/1/a/part-00000.parquet"}},
		}
	}
	rec := &checkpoint.Record{Epoch: 1, KeyGroups: checkpoint.KeyGroups,
		Streams: map[string]checkpoint.StreamState{"a": {ReadStart: readStart, Holds: holds()}, "b": {ReadStart: readStart, Holds: holds()}},
		Outputs: map[string]checkpoint.OutputState{"o": {Rows: 1, Holds: holds()}},
		Snapshots: []checkpoint.Snapshot{
			{Operator: "w", KeyGroups: checkpoint.KeyGroupRange{Last: 255}, Layout: 1, Data: []byte("R")},
		},
	}
	rec.SetSplits("a", []checkpoint.SplitState{{ID: "0", State: []byte("0")}, {ID: "1", State: []byte("1")}})
	rec.SetSplits("b", []checkpoint.SplitState{{ID: "0", State: []byte("0")}})
	return rec
}

// A record's keys that this version doesn't know are in the records an
// attempt that restores it writes, as they were, on each object it
// carries that the new record has too: through a load, an epoch and a
// write. Those of a stream whose read started again, of its splits, of a
// split the new record doesn't have, and of its snapshots, are not.
func TestUnknownKeysAreCarried(t *testing.T) {
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	one := first(100)
	if err := a.Commit(t.Context(), one); err != nil {
		t.Fatal(err)
	}
	rewrite(t, store, one.Ref(), func(raw map[string]any) {
		for i, path := range carriedAt {
			at(raw, path...)["later"] = map[string]any{"at": i}
		}
		at(raw, "streams", "a", "splits", "[id=1]")["later"] = "gone"
		at(raw, "streams", "b")["later"] = "gone"
		at(raw, "streams", "b", "splits", "[id=0]")["later"] = "gone"
		at(raw, "snapshots", "[operator=w]")["later"] = "gone"
	})

	b := claim(t, l, "b")
	restored, err := b.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// An epoch: a's read goes on with split 0 alone, b's starts again.
	two := first(100)
	two.Epoch = 2
	two.SetSplits("a", []checkpoint.SplitState{{ID: "0", State: []byte("2")}})
	st := two.Streams["b"]
	st.ReadStart = 200
	two.Streams["b"] = st
	two.Carry(restored)
	if err := b.Commit(t.Context(), two); err != nil {
		t.Fatal(err)
	}
	raw := rawRecord(t, store, two.Ref())
	for i, path := range carriedAt {
		o := at(raw, path...)
		if o == nil {
			t.Fatalf("no %v in %v", path, raw)
		}
		if got, want := fmt.Sprint(o["later"]), fmt.Sprint(map[string]any{"at": float64(i)}); got != want {
			t.Errorf("%v: later is %s, want %s", path, got, want)
		}
	}
	for _, path := range [][]string{{"streams", "b"}, {"streams", "b", "splits", "[id=0]"}, {"snapshots", "[operator=w]"}} {
		if o := at(raw, path...); o == nil || o["later"] != nil {
			t.Errorf("%v: %v", path, o)
		}
	}
	if at(raw, "streams", "a", "splits", "[id=0]")["state"] != "Mg==" {
		t.Errorf("split 0's state isn't the new record's: %v", raw)
	}

	// The record read keeps them too, as it's passed on whole.
	c := claim(t, l, "c")
	back, err := c.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	again := map[string]any{}
	if err := json.Unmarshal(must(json.Marshal(back)), &again); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(again) != fmt.Sprint(raw) {
		t.Errorf("a record read and written again is\n%v\nnot\n%v", again, raw)
	}
}

// A record with keys this version doesn't know in its snapshots may name
// runs by them, so retention deletes no state while a kept record has
// them; nor held files while restored's holds have them.
func TestRetentionKeepsWhatItCantAttribute(t *testing.T) {
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	old := run(t, store, lane("w", 1, 1))
	commitNaming(t, a, 1, old)
	r2 := &checkpoint.Record{Epoch: 2, KeyGroups: checkpoint.KeyGroups, Snapshots: []checkpoint.Snapshot{
		{Operator: "w", KeyGroups: checkpoint.KeyGroupRange{Last: 255}, Layout: 1, Data: []byte("R"), Pending: []byte("p")},
	}}
	if err := a.Commit(t.Context(), r2); err != nil {
		t.Fatal(err)
	}
	rewrite(t, store, r2.Ref(), func(raw map[string]any) {
		at(raw, "snapshots", "[operator=w]")["later_runs"] = []string{old}
	})
	b := claim(t, l, "b")
	restored, err := b.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r3 := &checkpoint.Record{Epoch: 3, KeyGroups: checkpoint.KeyGroups}
	r3.Carry(restored)
	if err := b.Commit(t.Context(), r3); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Prune(t.Context(), r3, 2); err != nil {
		t.Fatal(err)
	}
	if got := runs(t, store); !slices.Equal(got, []string{old}) {
		t.Fatalf("state %v, want %v: epoch 2's record may name it", got, []string{old})
	}
	// Once no kept record has them, what none names goes.
	r4 := &checkpoint.Record{Epoch: 4, KeyGroups: checkpoint.KeyGroups}
	if err := b.Commit(t.Context(), r4); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Prune(t.Context(), r4, 2); err != nil {
		t.Fatal(err)
	}
	if got := runs(t, store); len(got) != 0 {
		t.Fatalf("state %v, want none", got)
	}

	file := held(t, store, 1, 2, "a")
	rec := first(1)
	rec.Epoch = 5
	rec.Streams["a"].Holds.Epochs = nil
	if err := b.Commit(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	rewrite(t, store, rec.Ref(), func(raw map[string]any) {
		at(raw, "streams", "a", "holds")["later_files"] = []string{"1/2/a/part-00000.parquet"}
	})
	c := claim(t, l, "c")
	if restored, err = c.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PruneHeld(t.Context(), restored); err != nil {
		t.Fatal(err)
	}
	if !exists(t, store, file) {
		t.Fatal("a held file that restored's holds may name went")
	}
	if _, err := c.PruneHeld(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	if exists(t, store, file) {
		t.Fatal("a held file no hold names stayed")
	}
}
