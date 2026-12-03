package checkpoint_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/openetl-io/openetl/internal/checkpoint"
)

func records(t *testing.T, s checkpoint.Store) []string {
	t.Helper()
	keys, err := s.List(t.Context(), "org/pipe/_checkpoints/")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, k := range keys {
		if name := strings.TrimPrefix(k, "org/pipe/_checkpoints/"); name != "HEAD" {
			var e, g uint64
			if _, err := fmt.Sscanf(name, "%d-g%d.json", &e, &g); err != nil {
				t.Fatalf("record key %q: %v", k, err)
			}
			out = append(out, fmt.Sprintf("%d-g%d", e, g))
		}
	}
	return out
}

func quarantine(t *testing.T, s checkpoint.Store, g, n uint64) string {
	t.Helper()
	key := fmt.Sprintf("org/pipe/%s/%d/%d/users/part-00000.jsonl", checkpoint.QuarantineDir, g, n)
	if _, err := s.Create(t.Context(), key, []byte("{}\n")); err != nil {
		t.Fatal(err)
	}
	return key
}

func exists(t *testing.T, s checkpoint.Store, key string) bool {
	t.Helper()
	keys, err := s.List(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	return slices.Contains(keys, key)
}

func prune(t *testing.T, s *checkpoint.Session, keep int) {
	t.Helper()
	restored, err := s.Load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(t.Context(), restored, keep); err != nil {
		t.Fatal(err)
	}
}

func TestPruneKeepsTheLastRecordsOfTheChain(t *testing.T) {
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	for n := uint64(1); n <= 6; n++ {
		commit(t, a, n)
	}
	q2 := quarantine(t, store, 1, 2)

	b := claim(t, l, "b")
	prune(t, b, 3)
	if got, want := records(t, store), []string{"4-g1", "5-g1", "6-g1"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
	if !exists(t, store, q2) {
		t.Error("pruning a committed record deleted its quarantined records")
	}
	// The next attempt still restores, and can fall back a record.
	if _, err := claim(t, l, "c").Load(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPruneDeletesWhatNeverCommitted(t *testing.T) {
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	commit(t, a, 1)
	commit(t, a, 2)
	kept := quarantine(t, store, 1, 2)
	// Generation 1 quarantined epoch 3's records, then lost its HEAD swap.
	orphan := quarantine(t, store, 1, 3)
	if _, err := store.Create(ctx, "org/pipe/_checkpoints/00000000000000000003-g00000000000000000001.json", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	// Generation 2 staged epoch 3 and died before its record.
	orphan2 := quarantine(t, store, 2, 3)
	claim(t, l, "b")

	c := claim(t, l, "c")
	prune(t, c, 10)
	if got, want := records(t, store), []string{"1-g1", "2-g1"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
	if exists(t, store, orphan) || exists(t, store, orphan2) {
		t.Error("quarantined records of epochs that never committed are left")
	}
	if !exists(t, store, kept) {
		t.Error("quarantined records of a committed epoch were deleted")
	}
}

// Retention deletes the files of committed epochs written before its
// cutoff, and keeps newer ones and those of epochs after the restored one.
func TestPruneQuarantineDeletesCommittedFilesPastRetention(t *testing.T) {
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	clock := now.Add(-48 * time.Hour)
	store.SetClock(func() time.Time { return clock })
	l := newLog(store)
	a := claim(t, l, "a")
	commit(t, a, 1)
	commit(t, a, 2)
	old := quarantine(t, store, 1, 1)
	oldOutput := "org/pipe/" + checkpoint.QuarantineDir + "/" + checkpoint.QuarantineOutputs + "/1/2/daily/part-00001.jsonl"
	if _, err := store.Create(ctx, oldOutput, []byte("{}\n")); err != nil {
		t.Fatal(err)
	}
	// Not an epoch's file.
	other := "org/pipe/" + checkpoint.QuarantineDir + "/notes.txt"
	if _, err := store.Create(ctx, other, []byte("x")); err != nil {
		t.Fatal(err)
	}
	clock = now.Add(-time.Hour)
	commit(t, a, 3)
	recent := quarantine(t, store, 1, 3)
	clock = now.Add(-48 * time.Hour)
	// An old file of an epoch after the one restored: not committed.
	later := quarantine(t, store, 1, 4)

	b := claim(t, l, "b")
	restored, err := b.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := b.PruneQuarantine(ctx, nil, now); n != 0 || err != nil {
		t.Fatalf("without a restored record: %d, %v", n, err)
	}
	n, err := b.PruneQuarantine(ctx, restored, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || exists(t, store, old) || exists(t, store, oldOutput) {
		t.Errorf("deleted %d; the files past retention are left: %v, %v", n, exists(t, store, old), exists(t, store, oldOutput))
	}
	for _, k := range []string{recent, later, other} {
		if !exists(t, store, k) {
			t.Errorf("%s was deleted", k)
		}
	}
}

func TestPruneLeavesNewerGenerationsAlone(t *testing.T) {
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	commit(t, a, 1)
	zombie := claim(t, l, "zombie")
	restored, err := zombie.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A newer attempt takes over and commits before the zombie prunes.
	b := claim(t, l, "b")
	commit(t, b, 2)
	q := quarantine(t, store, 3, 2)
	if _, err := zombie.Prune(ctx, restored, 2); err != nil {
		t.Fatal(err)
	}
	if got, want := records(t, store), []string{"1-g1", "2-g3"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
	if !exists(t, store, q) {
		t.Error("a zombie deleted a newer generation's quarantined records")
	}
}

func TestPruneAfterRewind(t *testing.T) {
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	for n := uint64(1); n <= 4; n++ {
		commit(t, a, n)
	}
	b := claim(t, l, "b")
	head, err := b.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The sink lost epoch 4, so b falls back to 3.
	restored, err := l.Record(ctx, *head.Previous)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RewindTo(ctx, restored); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Prune(ctx, restored, 2); err != nil {
		t.Fatal(err)
	}
	if got, want := records(t, store), []string{"2-g1", "3-g1"}; !slices.Equal(got, want) {
		t.Fatalf("records = %v, want %v", got, want)
	}
	// What the next attempt reads is there.
	c := claim(t, l, "c")
	rec, err := c.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Record(ctx, *rec.Previous); err != nil {
		t.Fatal(err)
	}
}

func TestPruneKeepsAtLeastTwo(t *testing.T) {
	s := claim(t, newLog(checkpoint.NewMemStore()), "a")
	if _, err := s.Prune(context.Background(), nil, 1); err == nil {
		t.Fatal("Prune kept 1 record")
	}
}

func held(t *testing.T, s checkpoint.Store, g, n uint64, stream string) string {
	t.Helper()
	key := fmt.Sprintf("org/pipe/%s/%d/%d/%s/part-00000.parquet", checkpoint.HeldDir, g, n, stream)
	if _, err := s.Create(t.Context(), key, []byte("PAR1")); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestHeldFilesAreFoundByEpochsAndPrunedOutsideThem(t *testing.T) {
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	l := newLog(store)
	a := claim(t, l, "a")
	inRange := held(t, store, 1, 2, "users")
	held(t, store, 1, 3, "users")
	other := held(t, store, 1, 2, "a%2Fb")
	orphan := held(t, store, 1, 5, "users")
	// A SQL transform's output's held files are its own.
	output := held(t, store, 1, 3, "emails")
	rec := &checkpoint.Record{Epoch: 3, KeyGroups: checkpoint.KeyGroups, Streams: map[string]checkpoint.StreamState{
		"users": {Holds: &checkpoint.Holds{Epochs: []checkpoint.HeldEpochs{{Generation: 1, From: 2, To: 3}}}},
		"a/b":   {},
	}, Outputs: map[string]checkpoint.OutputState{
		"emails": {Holds: &checkpoint.Holds{Epochs: []checkpoint.HeldEpochs{{Generation: 1, From: 3, To: 3}}}},
	}}
	if err := a.Commit(ctx, rec); err != nil {
		t.Fatal(err)
	}
	files, err := l.HeldFiles(ctx, "users", rec.Streams["users"].Holds.Epochs)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"1/2/users/part-00000.parquet", "1/3/users/part-00000.parquet"}; !slices.Equal(files, want) {
		t.Fatalf("files = %v, want %v", files, want)
	}

	b := claim(t, l, "b")
	ownGen := held(t, store, b.Generation(), 9, "users")
	if _, err := b.PruneHeld(ctx, rec); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]bool{inRange: true, other: false, orphan: false, ownGen: true, output: true} {
		if exists(t, store, key) != want {
			t.Errorf("%s kept = %v, want %v", key, !want, want)
		}
	}
}

// The vectors in crates/engine/testdata/object_keys.json, which the engine
// asserts too: StreamSegment names a stream as the engine does, and the
// keys it writes read back as its stream's.
func TestStreamSegmentsAreTheEngines(t *testing.T) {
	raw, err := os.ReadFile("../../crates/engine/testdata/object_keys.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Streams []struct {
			Stream, Segment, Quarantine, Staging string
		}
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Streams) < 10 {
		t.Fatalf("%d vectors", len(doc.Streams))
	}
	ctx := t.Context()
	store := checkpoint.NewMemStore()
	l := newLog(store)
	epochs := []checkpoint.HeldEpochs{{Generation: 3, From: 17, To: 17}}
	for _, v := range doc.Streams {
		if got := checkpoint.StreamSegment(v.Stream); got != v.Segment {
			t.Errorf("StreamSegment(%q) = %q, want %q", v.Stream, got, v.Segment)
		}
		if got, err := url.PathUnescape(v.Segment); err != nil || got != v.Stream {
			t.Errorf("PathUnescape(%q) = %q, %v; want %q", v.Segment, got, err, v.Stream)
		}
		if got := checkpoint.QuarantinePath("s3://bucket/pre/org/pipe/_quarantine/" + v.Quarantine); got != v.Quarantine {
			t.Errorf("QuarantinePath of %q = %q", v.Quarantine, got)
		}
		// Held files are staged as the vectors' staging keys.
		if _, err := store.Create(ctx, "org/pipe/"+checkpoint.HeldDir+"/"+v.Staging, []byte("PAR1")); err != nil {
			t.Fatal(err)
		}
		files, err := l.HeldFiles(ctx, v.Stream, epochs)
		if err != nil || !slices.Equal(files, []string{v.Staging}) {
			t.Errorf("HeldFiles(%q) = %v, %v; want %s", v.Stream, files, err, v.Staging)
		}
	}
}
