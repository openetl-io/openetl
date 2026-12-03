package engineclient

import (
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/runner"
	"github.com/openetl-io/openetl/internal/sqlplan"
	"github.com/openetl-io/openetl/sdk/go/arrowipc"
)

// users is a stream whose source declares its columns.
func users() runner.Stream {
	return runner.Stream{
		Name:       "users",
		PrimaryKey: []string{"id"},
		Schema: arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "email", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil),
	}
}

const contacts = "INSERT INTO contacts\nSELECT id AS uid, lower(email) AS address FROM users WHERE id > 1"

// A runner plans with the schemas a job starts with: the declared one, and
// the one a sync recorded, whose columns the source may no longer declare.
func TestPlanReadsTheSchemasAJobStartsWith(t *testing.T) {
	opts := planEngine(t)
	declared, err := arrowipc.EncodeSchema(arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil))
	if err != nil {
		t.Fatal(err)
	}
	restored, err := arrowipc.EncodeSchema(users().Schema)
	if err != nil {
		t.Fatal(err)
	}
	in := sqlplan.Stream{Name: "users", Key: []string{"id"}, DeclaredSchema: declared}
	a, err := Plan(t.Context(), opts, sqlplan.Request{SQL: contacts, Streams: []sqlplan.Stream{in}})
	if err != nil || len(a.Errors) != 1 || !strings.Contains(a.Errors[0].Message, "email") {
		t.Fatalf("without the restored schema: %+v, %v", a, err)
	}
	in.RestoredSchema = restored
	a, err = Plan(t.Context(), opts, sqlplan.Request{SQL: contacts, Streams: []sqlplan.Stream{in}})
	if err != nil || len(a.Errors) != 0 || len(a.Statements) != 1 {
		t.Fatalf("%+v, %v", a, err)
	}
	if st := a.Statements[0]; st.Output != "contacts" || !slices.Equal(st.Key, []string{"uid"}) || !slices.Equal(st.Inputs, []string{"users"}) ||
		len(st.Columns) != 2 || st.Columns[1] != (sqlplan.Field{Name: "address", Type: "utf8", Nullable: true}) {
		t.Errorf("%+v", st)
	}
}

// expected is what planning gave, as a job's start takes it.
func expected(t *testing.T, a sqlplan.Answer) []runner.ExpectedOutput {
	t.Helper()
	var out []runner.ExpectedOutput
	for _, st := range a.Statements {
		schema, err := arrowipc.DecodeSchema(st.ArrowSchema)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, runner.ExpectedOutput{Name: st.Output, Schema: schema, PrimaryKey: st.Key, Input: st.Inputs[0], Need: st.Need})
	}
	return out
}

// The engine runs a statement between the normalizer's halves: its output
// is named and given metadata columns, and the stream passes through too.
func TestEngineRunsSQL(t *testing.T) {
	ctx := testContext(t)
	df := &Dataflow{Options: options(t, nil)}
	in := users()
	declared, err := arrowipc.EncodeSchema(in.Schema)
	if err != nil {
		t.Fatal(err)
	}
	a, err := Plan(ctx, planEngine(t), sqlplan.Request{SQL: contacts, Streams: []sqlplan.Stream{{Name: "users", Key: in.PrimaryKey, DeclaredSchema: declared}}})
	if err != nil || len(a.Errors) != 0 {
		t.Fatal(a.Errors, err)
	}
	p := plan()
	p.Streams = []runner.Stream{in}
	p.Outputs = []runner.Stream{
		{Name: "contacts", PrimaryKey: []string{"uid"}, Transformed: true},
		{Name: "users", PrimaryKey: []string{"id"}, Transformed: true},
	}
	p.SQL = &runner.SQLTransform{SQL: contacts, Expected: expected(t, a)}
	got, err := run(ctx, df, p,
		runner.Frame{Kind: runner.FrameRows, Stream: "users", Rows: rows(`{"id": 1, "email": "A@x"}`, `{"id": 2, "email": "B@x"}`)},
		runner.Frame{Kind: runner.FrameBarrier, Stream: "users", Epoch: 5},
	)
	defer release(got)
	if err != nil {
		t.Fatal(err)
	}
	c := got["contacts"]
	if len(c) != 2 || c[0].Kind != runner.FrameBatch || c[1].Kind != runner.FrameBarrier {
		t.Fatalf("contacts: %+v", c)
	}
	b := c[0].Batch
	if b.NumRows() != 1 {
		t.Fatalf("contacts has %d rows, want 1", b.NumRows())
	}
	idx := b.Schema().FieldIndices("address")
	if len(idx) != 1 || b.Column(idx[0]).(*array.String).Value(0) != "b@x" {
		t.Errorf("address: %v", b)
	}
	if len(b.Schema().FieldIndices("_openetl_id")) != 1 {
		t.Errorf("no _openetl_id: %v", b.Schema())
	}
	if u := got["users"]; len(u) != 2 || u[0].Batch.NumRows() != 2 {
		t.Errorf("users: %+v", u)
	}
	ready := got[""]
	if len(ready) != 1 {
		t.Fatalf("ready: %+v", ready)
	}
	r := ready[0].Ready
	if len(r.Schemas) != 1 || r.Schemas["users"] == nil || len(r.OutputSchemas) != 2 || r.OutputSchemas["contacts"] == nil {
		t.Errorf("schemas %v, outputs' %v", r.Schemas, r.OutputSchemas)
	}
}

// What planning refuses, StartJob refuses too.
func TestEngineRefusesSQLItCantPlan(t *testing.T) {
	p := plan()
	p.Streams = []runner.Stream{users()}
	p.Outputs = []runner.Stream{{Name: "b", Transformed: true}}
	p.SQL = &runner.SQLTransform{SQL: "INSERT INTO b SELECT count(*) AS n FROM users"}
	_, err := run(testContext(t), &Dataflow{Options: options(t, nil)}, p)
	if errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "transform.sql: 1:") {
		t.Fatalf("err = %v", err)
	}
}

// A group window over a stream read whole, whose watermark holds until the
// read ends, keeps its state at each barrier, and closes its windows once
// the read's end moves the watermark to the end of input, in that epoch,
// whose snapshot then names no state.
func TestEngineRunsAGroupWindow(t *testing.T) {
	ctx := testContext(t)
	df := &Dataflow{Options: options(t, nil)}
	in := runner.Stream{
		Name: "orders",
		Schema: arrow.NewSchema([]arrow.Field{
			{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "at", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		}, nil),
		EventTime: &runner.EventTime{Column: "at", Held: true},
	}
	declared, err := arrowipc.EncodeSchema(in.Schema)
	if err != nil {
		t.Fatal(err)
	}
	const sql = "INSERT INTO minutes SELECT window_start, region, count(*) AS n FROM orders GROUP BY tumble(at, INTERVAL '1 minute'), region"
	a, err := Plan(ctx, planEngine(t), sqlplan.Request{SQL: sql, Streams: []sqlplan.Stream{{Name: "orders", DeclaredSchema: declared, EventTime: "at"}}})
	if err != nil || len(a.Errors) != 0 {
		t.Fatal(a.Errors, err)
	}
	p := plan()
	p.Pipeline = "windowed"
	state := t.TempDir()
	p.StateURL = "file://" + state
	p.Streams = []runner.Stream{in}
	p.Outputs = []runner.Stream{{Name: "minutes", PrimaryKey: []string{"window_start", "region"}, Transformed: true}}
	p.SQL = &runner.SQLTransform{SQL: sql, Expected: expected(t, a), Operators: []string{a.Statements[0].Operator}}
	got, err := run(ctx, df, p,
		runner.Frame{Kind: runner.FrameSplit, Stream: "orders", Split: "whole"},
		runner.Frame{Kind: runner.FrameRows, Stream: "orders", Split: "whole", Rows: rows(`{"region": "eu", "at": "2026-01-01T00:00:10Z"}`, `{"region": "eu", "at": "2026-01-01T00:00:20Z"}`)},
		runner.Frame{Kind: runner.FrameBarrier, Stream: "orders", Epoch: 5},
		runner.Frame{Kind: runner.FrameRows, Stream: "orders", Split: "whole", Rows: rows(`{"region": "us", "at": "2026-01-01T00:01:10Z"}`)},
		runner.Frame{Kind: runner.FrameSplit, Stream: "orders", Split: "whole", Watermark: mark(runner.EndOfInput)},
		runner.Frame{Kind: runner.FrameBarrier, Stream: "orders", Epoch: 6},
	)
	defer release(got)
	if err != nil {
		t.Fatal(err)
	}
	m := got["minutes"]
	if len(m) != 3 || m[0].Kind != runner.FrameBarrier || m[0].Epoch != 5 || m[1].Kind != runner.FrameBatch || m[2].Kind != runner.FrameBarrier {
		t.Fatalf("minutes: %+v", m)
	}
	b := m[1].Batch
	if b.NumRows() != 2 {
		t.Fatalf("minutes has %d rows, want 2", b.NumRows())
	}
	ready := got[""]
	if len(ready) != 2 {
		t.Fatalf("ready: %+v", ready)
	}
	// Epoch 5 carries what the lane changed, which is small, and writes no
	// run; epoch 6 is at the end of input, which closed every window, and
	// names no state.
	s := ready[0].Ready.Snapshots
	if len(s) != 1 || s[0].Operator != a.Statements[0].Operator || len(s[0].Runs) != 0 || len(s[0].Data) == 0 || len(s[0].Pending) == 0 {
		t.Fatalf("epoch %d's snapshots: %+v", ready[0].Epoch, s)
	}
	if files, err := os.ReadDir(state); err != nil || len(files) != 0 {
		t.Errorf("epoch %d wrote %v: %v", ready[0].Epoch, files, err)
	}
	if s := ready[1].Ready.Snapshots; len(s) != 0 {
		t.Fatalf("epoch %d's snapshots: %+v", ready[1].Epoch, s)
	}
}

// A group window over a stream that the runner marks as one whose reads can
// give a record again counts a row read twice once; over one replayed
// exactly, twice.
func TestAGroupWindowTakesARowReadAgainOnce(t *testing.T) {
	for name, rereads := range map[string]bool{"exact": false, "rereads": true} {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			in := runner.Stream{
				Name: "orders", PrimaryKey: []string{"id"}, CursorField: "at",
				Schema: arrow.NewSchema([]arrow.Field{
					{Name: "id", Type: arrow.PrimitiveTypes.Int64},
					{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
					{Name: "at", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
				}, nil),
				EventTime: &runner.EventTime{Column: "at", Delay: time.Second, Idle: time.Hour, Rereads: rereads},
			}
			declared, err := arrowipc.EncodeSchema(in.Schema)
			if err != nil {
				t.Fatal(err)
			}
			const sql = "INSERT INTO minutes SELECT window_start, region, count(*) AS n FROM orders GROUP BY tumble(at, INTERVAL '1 minute'), region"
			a, err := Plan(ctx, planEngine(t), sqlplan.Request{SQL: sql, Streams: []sqlplan.Stream{{Name: "orders", DeclaredSchema: declared, EventTime: "at"}}})
			if err != nil || len(a.Errors) != 0 {
				t.Fatal(a.Errors, err)
			}
			p := plan()
			p.Pipeline = "rereads"
			p.StateURL = "file://" + t.TempDir()
			p.Streams = []runner.Stream{in}
			p.Outputs = []runner.Stream{{Name: "minutes", PrimaryKey: []string{"window_start", "region"}, Transformed: true}}
			p.SQL = &runner.SQLTransform{SQL: sql, Expected: expected(t, a), Operators: []string{a.Statements[0].Operator}}
			const x = `{"id": 1, "region": "eu", "at": "2026-01-01T00:00:10Z"}`
			got, err := run(ctx, &Dataflow{Options: options(t, nil)}, p,
				runner.Frame{Kind: runner.FrameSplit, Stream: "orders", Split: "whole"},
				runner.Frame{Kind: runner.FrameRows, Stream: "orders", Split: "whole", Rows: rows(x)},
				runner.Frame{Kind: runner.FrameBarrier, Stream: "orders", Epoch: 5},
				runner.Frame{Kind: runner.FrameRows, Stream: "orders", Split: "whole", Rows: rows(x, `{"id": 2, "region": "us", "at": "2026-01-01T00:01:10Z"}`)},
				runner.Frame{Kind: runner.FrameSplit, Stream: "orders", Split: "whole", Watermark: mark(runner.EndOfInput)},
				runner.Frame{Kind: runner.FrameBarrier, Stream: "orders", Epoch: 6},
			)
			defer release(got)
			if err != nil {
				t.Fatal(err)
			}
			n := map[string]int64{}
			for _, f := range got["minutes"] {
				if f.Kind != runner.FrameBatch {
					continue
				}
				r, c := f.Batch.Schema().FieldIndices("region"), f.Batch.Schema().FieldIndices("n")
				for i := range int(f.Batch.NumRows()) {
					n[f.Batch.Column(r[0]).(*array.String).Value(i)] += f.Batch.Column(c[0]).(*array.Int64).Value(i)
				}
			}
			want := map[string]int64{"eu": 2, "us": 1}
			if rereads {
				want["eu"] = 1
			}
			if !maps.Equal(n, want) {
				t.Errorf("counts %v, want %v", n, want)
			}
		})
	}
}

// The engine gets each operator's aliases, by operator.
func TestTransformCarriesAliases(t *testing.T) {
	out, err := transform(&runner.SQLTransform{SQL: "…", Operators: []string{"window-a", "window-b"},
		Aliases: map[string][]string{"window-b": {"window-y", "window-x"}}})
	if err != nil {
		t.Fatal(err)
	}
	as := out.GetOperatorAliases()
	if len(as) != 1 || as[0].GetOperator() != "window-b" || !slices.Equal(as[0].GetAliases(), []string{"window-y", "window-x"}) {
		t.Errorf("%v", as)
	}
}
