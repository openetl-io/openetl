package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/gen/openetl/api/v1/apiv1connect"
	"github.com/openetl-io/openetl/internal/spec"
)

type fakeApply struct {
	apiv1connect.UnimplementedApplyServiceHandler
}

func (fakeApply) Apply(_ context.Context, req *connect.Request[apiv1.ApplyRequest]) (*connect.Response[apiv1.ApplyResponse], error) {
	if !req.Msg.GetValidateOnly() {
		return nil, connect.NewError(connect.CodeInternal, errors.New("want validate only"))
	}
	return connect.NewResponse(&apiv1.ApplyResponse{
		Resources: []*apiv1.AppliedResource{
			{Name: "workspaces/default/sources/shop", Action: apiv1.ApplyAction_APPLY_ACTION_UPDATED, Version: "0123456789abcdef"},
			{Name: "workspaces/default/destinations/lake", Action: apiv1.ApplyAction_APPLY_ACTION_CREATED, Version: "abababababababab"},
			{Name: "workspaces/default/pipelines/shop-to-lake", Action: apiv1.ApplyAction_APPLY_ACTION_CREATED},
		},
		Dependents: []*apiv1.AppliedResource{
			{Name: "workspaces/default/pipelines/shop-to-dw", Action: apiv1.ApplyAction_APPLY_ACTION_UPDATED, Version: "fedcba9876543210"},
		},
		Plans: []*apiv1.PipelinePlan{{
			Pipeline: "workspaces/default/pipelines/shop-to-lake",
		}, {
			Pipeline: "workspaces/default/pipelines/shop-to-dw", Version: "fedcba9876543210",
			Changes: []*apiv1.PlanChange{{Field: "source.version", Before: `"01"`, After: `"02"`}, {Field: "delivery.require", After: `"at_least_once"`}},
			Streams: []*apiv1.StreamPlan{
				{Name: "orders", Level: apiv1.DeliveryLevel_DELIVERY_LEVEL_EXACTLY_ONCE, Reason: "exact replay", Write: apiv1.WriteMode_WRITE_MODE_OVERWRITE,
					TypeChanges: apiv1.TypeChanges_TYPE_CHANGES_ALLOW},
				{Name: "events", Level: apiv1.DeliveryLevel_DELIVERY_LEVEL_AT_LEAST_ONCE, Reason: "superset replay, no primary key, and not collapsed", Write: apiv1.WriteMode_WRITE_MODE_APPEND},
			},
			Problems: []string{`delivery.require: stream "events" gets at_least_once`},
			Notes:    []string{"a note"},
			Warnings: []*apiv1.PlanWarning{{Stream: "logs", Message: "it has no primary key"}},
			Job:      &apiv1.JobPlan{Size: &apiv1.JobSize{Preset: "m", CpuMillis: 2000, MemoryBytes: 4 << 30}, Reason: apiv1.JobSizeReason_JOB_SIZE_REASON_HISTORY, Pool: "batch"},
		}},
	}), nil
}

// openetl apply lists the pipelines that a change gave new versions, and
// openetl plan shows their plans. A pipeline a dry run can't give a version
// shows that only the apply knows it.
func TestApplyListsDependents(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewApplyServiceHandler(fakeApply{}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	t.Setenv("OPENETL_API_KEY", "oetl_test")
	file := filepath.Join(t.TempDir(), "shop.yaml")
	if err := os.WriteFile(file, []byte("apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: shop}\nspec: {connector: faker}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(t.Context(), []string{"apply", "--api-url", srv.URL, "--dry-run", "-f", file}, &out); err != nil {
		t.Fatal(err)
	}
	want := "would be updated workspaces/default/sources/shop (version 0123456789ab)\n" +
		"would be created workspaces/default/destinations/lake (version abababababab)\n" +
		"would be created workspaces/default/pipelines/shop-to-lake (version known after apply)\n" +
		"would be updated workspaces/default/pipelines/shop-to-dw (version fedcba987654), which uses what changed\n"
	if w := want + "\nwarnings for workspaces/default/pipelines/shop-to-dw:\n  logs: it has no primary key\n"; out.String() != w {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), w)
	}

	out.Reset()
	err := run(t.Context(), []string{"plan", "--api-url", srv.URL, "-f", file}, &out)
	if err == nil || !strings.Contains(err.Error(), "apply would refuse it") {
		t.Errorf("a plan with problems: %v", err)
	}
	want += `
workspaces/default/pipelines/shop-to-lake (version known after apply)

workspaces/default/pipelines/shop-to-dw (version fedcba987654)
  changes:
    source.version: "01" -> "02"
    delivery.require: (unset) -> "at_least_once"
  job size: m (2 vCPU, 4 GiB), from its recent peaks, in pool batch
  streams:
    orders  overwrite  exactly_once   exact replay; columns' types change in place
    events  append     at_least_once  superset replay, no primary key, and not collapsed
  problems:
    delivery.require: stream "events" gets at_least_once
  warnings:
    logs: it has no primary key
  notes:
    a note
`
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
}

type fakeConnectorApply struct {
	apiv1connect.UnimplementedApplyServiceHandler
	refs *[]string
}

// Apply applies each reference as the version it names, or 0.2.0.
func (f fakeConnectorApply) Apply(_ context.Context, req *connect.Request[apiv1.ApplyRequest]) (*connect.Response[apiv1.ApplyResponse], error) {
	out := &apiv1.ApplyResponse{}
	for _, d := range req.Msg.GetDocuments() {
		*f.refs = append(*f.refs, d.GetReference())
		v := "0.2.0"
		if i := strings.LastIndexAny(d.GetReference(), ":@"); i > len("oci:") {
			v = d.GetReference()[i+1:]
		}
		out.Resources = append(out.Resources, &apiv1.AppliedResource{
			Kind: "Connector", Name: "connectors/openetl/postgres/versions/" + v, Action: apiv1.ApplyAction_APPLY_ACTION_CREATED, Version: "sha256:93636aaaaaaa",
		})
	}
	return connect.NewResponse(out), nil
}

// openetl connector apply sends references as they're given, and says which
// version a reference without one took; one with a version is applied as it
// is.
func TestConnectorApplyUnversioned(t *testing.T) {
	var refs []string
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewApplyServiceHandler(fakeConnectorApply{refs: &refs}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	t.Setenv("OPENETL_API_KEY", "oetl_test")
	const unversioned = "oci://ghcr.io/openetl-io/openetl-connectors/postgres"
	var out bytes.Buffer
	if err := run(t.Context(), []string{"connector", "apply", "--api-url", srv.URL, unversioned, unversioned + ":0.1.0", "github.com/acme/conn/postgres"}, &out); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(refs, " "); got != unversioned+" "+unversioned+":0.1.0 github.com/acme/conn/postgres" {
		t.Errorf("sent %s", got)
	}
	want := "created connectors/openetl/postgres/versions/0.2.0 (version sha256:93636), the newest version of " + unversioned + "\n" +
		"created connectors/openetl/postgres/versions/0.1.0 (version sha256:93636)\n" +
		"created connectors/openetl/postgres/versions/0.2.0 (version sha256:93636), the newest version of github.com/acme/conn/postgres\n"
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
	if err := run(t.Context(), []string{"connector", "apply", "--api-url", srv.URL, "ghcr.io/openetl-io/openetl-connectors/postgres"}, &out); err == nil || !strings.Contains(err.Error(), "isn't a reference") {
		t.Errorf("a reference without its scheme: %v", err)
	}
}

// A fake of what the checks after an apply call: a source that passes, a
// destination whose check the test sets, and a pipeline that uses both.
type fakeChecks struct {
	apiv1connect.UnimplementedSourceServiceHandler
	apiv1connect.UnimplementedDestinationServiceHandler
	apiv1connect.UnimplementedPipelineServiceHandler
	applied     *apiv1.ApplyResponse
	destination *apiv1.CheckResult
	preflight   *apiv1.PreflightResult
	problems    []string
	mu          sync.Mutex
	calls       []string
	// What GetPipelinePlan answers in place of a plan, with problems, of the
	// version preflight gives: another plan, or an error.
	plan    *apiv1.PipelinePlan
	planErr error
}

func (f *fakeChecks) called(what string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, what)
}

type fakeAppliedHandler struct {
	apiv1connect.UnimplementedApplyServiceHandler
	f *fakeChecks
}

func (h fakeAppliedHandler) Apply(context.Context, *connect.Request[apiv1.ApplyRequest]) (*connect.Response[apiv1.ApplyResponse], error) {
	return connect.NewResponse(h.f.applied), nil
}

func (f *fakeChecks) CheckSource(_ context.Context, r *connect.Request[apiv1.CheckSourceRequest]) (*connect.Response[apiv1.CheckSourceResponse], error) {
	f.called("check " + r.Msg.GetName() + "@" + r.Msg.GetDataPlane())
	return connect.NewResponse(&apiv1.CheckSourceResponse{Result: &apiv1.CheckResult{Ok: true}}), nil
}

func (f *fakeChecks) DiscoverSource(_ context.Context, r *connect.Request[apiv1.DiscoverSourceRequest]) (*connect.Response[apiv1.DiscoverSourceResponse], error) {
	f.called("discover " + r.Msg.GetName())
	return connect.NewResponse(&apiv1.DiscoverSourceResponse{Catalog: &apiv1.Catalog{Streams: []*apiv1.CatalogStream{{Name: "orders"}, {Name: "users"}}}}), nil
}

func (f *fakeChecks) CheckDestination(_ context.Context, r *connect.Request[apiv1.CheckDestinationRequest]) (*connect.Response[apiv1.CheckDestinationResponse], error) {
	f.called("check " + r.Msg.GetName() + "@" + r.Msg.GetDataPlane())
	return connect.NewResponse(&apiv1.CheckDestinationResponse{Result: f.destination}), nil
}

func (f *fakeChecks) GetPipeline(_ context.Context, r *connect.Request[apiv1.GetPipelineRequest]) (*connect.Response[apiv1.GetPipelineResponse], error) {
	return connect.NewResponse(&apiv1.GetPipelineResponse{Pipeline: &apiv1.Pipeline{Name: r.Msg.GetName(), Spec: &apiv1.PipelineSpec{
		DataPlane: "dp1", Source: &apiv1.PipelineSource{Ref: "shop"}, Destination: &apiv1.PipelineDestination{Ref: "lake"},
	}}}), nil
}

func (f *fakeChecks) PreflightPipeline(_ context.Context, r *connect.Request[apiv1.PreflightPipelineRequest]) (*connect.Response[apiv1.PreflightPipelineResponse], error) {
	f.called("preflight " + r.Msg.GetName())
	return connect.NewResponse(&apiv1.PreflightPipelineResponse{Result: f.preflight}), nil
}

// The parts of a preflight, in the order the runner runs them.
const (
	partSourceCheck = iota
	partDestinationCheck
	partPlan
	partSourcePreflight
	partDestinationPreflight
)

// preflight is a result as the API gives it, whose destination check fails
// with code and message, and so its destination preflight is skipped; and
// passes otherwise. The plan's part has the item the API gives a plan
// without problems.
func preflight(code, message string, items ...*apiv1.CheckItem) *apiv1.PreflightResult {
	ok := code == ""
	parts := []*apiv1.PreflightPart{
		partSourceCheck:      {Role: "source", Stage: "check", Resource: "workspaces/default/sources/shop", Ok: true},
		partDestinationCheck: {Role: "destination", Stage: "check", Resource: "workspaces/default/destinations/lake", Ok: ok, Code: code, Message: message, Items: items},
		partPlan: {Role: "sync", Stage: "plan", Ok: true, Items: []*apiv1.CheckItem{
			{Name: "plan", Title: "The plan", Status: "passed", Kind: "configuration", Message: "2 streams, no problems"}}},
		partSourcePreflight: {Role: "source", Stage: "preflight", Resource: "workspaces/default/sources/shop", Ok: true,
			Items: []*apiv1.CheckItem{{Name: "s", Title: "Read orders", Status: "passed"}}},
		partDestinationPreflight: {Role: "destination", Stage: "preflight", Resource: "workspaces/default/destinations/lake", Ok: ok},
	}
	if !ok {
		parts[partDestinationPreflight].Skipped = "the destination's check failed"
	}
	return &apiv1.PreflightResult{Ok: ok, Version: "abababababababab", Parts: parts}
}

func (f *fakeChecks) GetPipelinePlan(_ context.Context, r *connect.Request[apiv1.GetPipelinePlanRequest]) (*connect.Response[apiv1.GetPipelinePlanResponse], error) {
	if f.planErr != nil {
		return nil, f.planErr
	}
	plan := f.plan
	if plan == nil {
		plan = &apiv1.PipelinePlan{Pipeline: r.Msg.GetName(), Version: "abababababababab", Problems: f.problems}
	}
	return connect.NewResponse(&apiv1.GetPipelinePlanResponse{Plan: plan}), nil
}

func checksServer(t *testing.T, f *fakeChecks) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewApplyServiceHandler(fakeAppliedHandler{f: f}))
	mux.Handle(apiv1connect.NewSourceServiceHandler(f))
	mux.Handle(apiv1connect.NewDestinationServiceHandler(f))
	mux.Handle(apiv1connect.NewPipelineServiceHandler(f))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Setenv("OPENETL_API_KEY", "oetl_test")
	return srv.URL
}

func documentFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "shop.yaml")
	if err := os.WriteFile(file, []byte("apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: shop}\nspec: {connector: faker}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func createdPipeline() *apiv1.ApplyResponse {
	return &apiv1.ApplyResponse{
		Resources: []*apiv1.AppliedResource{
			{Name: "workspaces/default/sources/shop", Action: apiv1.ApplyAction_APPLY_ACTION_UNCHANGED, Version: "0123456789abcdef"},
			{Name: "workspaces/default/pipelines/shop-to-lake", Action: apiv1.ApplyAction_APPLY_ACTION_CREATED, Version: "abababababababab"},
		},
	}
}

// What an apply changed is checked: a preflight of each pipeline it
// changed, and a check of each other connection. One that fails warns
// without failing the apply.
func TestApplyChecksWhatChanged(t *testing.T) {
	applied := createdPipeline()
	applied.Resources = append(applied.Resources, &apiv1.AppliedResource{Name: "workspaces/default/sources/other", Action: apiv1.ApplyAction_APPLY_ACTION_UPDATED, Version: "cdcdcdcdcdcdcdcd"})
	f := &fakeChecks{
		applied:   applied,
		preflight: preflight("AUTH_INVALID", "no CREATE on schema", &apiv1.CheckItem{Name: "c", Title: "Create tables", Status: "failed", Fix: "GRANT CREATE"}),
	}
	url := checksServer(t, f)
	var out bytes.Buffer
	if err := run(t.Context(), []string{"apply", "--api-url", url, "-f", documentFile(t)}, &out); err != nil {
		t.Fatalf("a failing preflight failed the apply: %v", err)
	}
	want := "unchanged workspaces/default/sources/shop (version 0123456789ab)\n" +
		"created workspaces/default/pipelines/shop-to-lake (version abababababab)\n" +
		"updated workspaces/default/sources/other (version cdcdcdcdcdcd)\n" +
		"checked source other\n" +
		"\nthe apply stands, but its checks found:\n" +
		"  pipeline shop-to-lake: destination lake's check failed: AUTH_INVALID: no CREATE on schema\n" +
		"    failed   Create tables\n" +
		"             fix: GRANT CREATE\n"
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
	slices.Sort(f.calls)
	if got := strings.Join(f.calls, ", "); got != "check workspaces/default/sources/other@, discover workspaces/default/sources/other, preflight workspaces/default/pipelines/shop-to-lake" {
		t.Errorf("calls: %s", got)
	}
}

func TestApplyWithoutChangesOrWithNoCheckChecksNothing(t *testing.T) {
	unchanged := createdPipeline()
	unchanged.Resources[1].Action = apiv1.ApplyAction_APPLY_ACTION_UNCHANGED
	for name, c := range map[string]struct {
		applied *apiv1.ApplyResponse
		flags   []string
	}{
		"nothing changed": {applied: unchanged},
		"--no-check":      {applied: createdPipeline(), flags: []string{"--no-check"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeChecks{applied: c.applied, destination: &apiv1.CheckResult{Ok: true}}
			url := checksServer(t, f)
			var out bytes.Buffer
			if err := run(t.Context(), append([]string{"apply", "--api-url", url, "-f", documentFile(t)}, c.flags...), &out); err != nil {
				t.Fatal(err)
			}
			if len(f.calls) != 0 || strings.Contains(out.String(), "checked") {
				t.Errorf("calls %v, printed\n%s", f.calls, out.String())
			}
		})
	}
}

func TestPreflight(t *testing.T) {
	f := &fakeChecks{preflight: preflight("", "")}
	url := checksServer(t, f)
	var out bytes.Buffer
	if err := run(t.Context(), []string{"preflight", "--api-url", url, "shop-to-lake"}, &out); err != nil {
		t.Fatal(err)
	}
	want := "source shop's check: passed\ndestination lake's check: passed\nthe sync's plan: passed\n  passed   The plan\n           2 streams, no problems\n" +
		"source shop's preflight: passed\n  passed   Read orders\ndestination lake's preflight: passed\n\nworkspaces/default/pipelines/shop-to-lake (version abababababab)\n"
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}

	f.preflight = preflight("PERMISSION_DENIED", "no PutRecords",
		&apiv1.CheckItem{Name: "connect", Title: "Reach Kinesis", Status: "passed"},
		&apiv1.CheckItem{Name: "write", Title: "Write to clicks", Status: "failed", Code: "PERMISSION_DENIED", Message: "no PutRecords", Fix: "allow kinesis:PutRecords", Field: "streams"})
	out.Reset()
	err := run(t.Context(), []string{"preflight", "--api-url", url, "shop-to-lake"}, &out)
	if err == nil || !strings.Contains(err.Error(), "destination lake's check failed: PERMISSION_DENIED: no PutRecords") {
		t.Errorf("a failing preflight: %v", err)
	}
	for _, line := range []string{
		"destination lake's check: failed: PERMISSION_DENIED: no PutRecords\n",
		"  passed   Reach Kinesis\n",
		"  failed   Write to clicks\n           no PutRecords\n           fix: allow kinesis:PutRecords\n           field: streams\n           code: PERMISSION_DENIED\n",
		"destination lake's preflight: skipped, the destination's check failed\n",
	} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("no %q in\n%s", line, out.String())
		}
	}

}

func TestCheckPrintsItems(t *testing.T) {
	f := &fakeChecks{destination: &apiv1.CheckResult{Ok: true, Version: "0123456789abcdef", Items: []*apiv1.CheckItem{{Name: "connect", Title: "Reach Kinesis", Status: "passed"}}}}
	url := checksServer(t, f)
	var out bytes.Buffer
	if err := run(t.Context(), []string{"check", "--api-url", url, "destination", "lake"}, &out); err != nil {
		t.Fatal(err)
	}
	if want := "workspaces/default/destinations/lake passed its check (version 0123456789ab)\n  passed   Reach Kinesis\n"; out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
}

// parsingApply parses each document as the API's Apply does, and refuses one
// that doesn't parse as it does.
type parsingApply struct {
	apiv1connect.UnimplementedApplyServiceHandler
}

func (parsingApply) Apply(_ context.Context, req *connect.Request[apiv1.ApplyRequest]) (*connect.Response[apiv1.ApplyResponse], error) {
	for _, d := range req.Msg.GetDocuments() {
		if _, err := spec.Parse(d.GetContent()); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%s: %w", d.GetOrigin(), err))
		}
	}
	return connect.NewResponse(&apiv1.ApplyResponse{}), nil
}

// An integer field given a number that isn't whole, such as a worker count
// or a Flink job's parallelism, is refused by openetl plan and openetl apply
// alike, naming the field and the value.
func TestPlanAndApplyRefuseFractions(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewApplyServiceHandler(parsingApply{}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	t.Setenv("OPENETL_API_KEY", "oetl_test")
	header := "apiVersion: openetl.io/v1alpha1\nkind: Pipeline\nmetadata: {name: p}\nspec:\n"
	for doc, want := range map[string]string{
		header + "  schedule: {every: 1h}\n  source: {ref: s}\n  destination: {ref: d}\n  resources: {workers: 1.9}\n": `resources.workers: "1.9" isn't a whole number from 1 to 64`,
		header + "  mode: continuous\n  source: {ref: s, streams: [{name: payments}]}\n  destination: {ref: d}\n" +
			"  transform: {flink: {cluster: fl, code: {jar: 's3://j/a.jar', sha256: " + strings.Repeat("cd", 32) + "}, parallelism: 2.5}}\n": `transform.flink.parallelism: "2.5" isn't a whole number from 0 to 2147483647`,
	} {
		file := filepath.Join(t.TempDir(), "p.yaml")
		if err := os.WriteFile(file, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, cmd := range []string{"plan", "apply"} {
			var out bytes.Buffer
			err := run(t.Context(), []string{cmd, "--api-url", srv.URL, "-f", file}, &out)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("openetl %s: %v, want %q", cmd, err, want)
			}
		}
	}
}

// openetl plan says how many workers a job runs on; the plan's warnings say
// why one that asks for them doesn't.
func TestPlanShowsWorkers(t *testing.T) {
	var out bytes.Buffer
	printPlan(&out, &apiv1.PipelinePlan{
		Pipeline: "workspaces/default/pipelines/shop", Version: "0123456789abcdef",
		Job: &apiv1.JobPlan{Size: &apiv1.JobSize{Preset: "m", CpuMillis: 2000, MemoryBytes: 4 << 30}, Reason: apiv1.JobSizeReason_JOB_SIZE_REASON_SPEC, Pool: "default", Workers: 4},
	})
	if want := "  workers: 4, each of the job's size, and their coordinator\n"; !strings.Contains(out.String(), want) {
		t.Errorf("printed\n%s\nwant a line %q", out.String(), want)
	}
}

// openetl plan shows a SQL transform's statements: each one's class, output,
// key and exchange, its output's columns, and which streams reach the
// destination as they are.
func TestPlanShowsSQLTransform(t *testing.T) {
	var out bytes.Buffer
	printPlan(&out, &apiv1.PipelinePlan{
		Pipeline: "workspaces/default/pipelines/shop", Version: "0123456789abcdef",
		Transform: &apiv1.TransformPlan{
			Statements: []*apiv1.StatementPlan{
				{Line: 1, Column: 1, Output: "customers", Replaces: true, Class: "row_wise", Inputs: []string{"customers"}, PrimaryKey: []string{"id"},
					Columns: []*apiv1.SchemaColumn{{Name: "id", Type: "int64", Nullable: true}, {Name: "email", Type: "utf8", Nullable: true}}},
				{Line: 5, Column: 1, Output: "contact_emails", Class: "row_wise", Inputs: []string{"customers"}, Views: []string{"cleaned"},
					Columns: []*apiv1.SchemaColumn{{Name: "email", Type: "utf8", Nullable: true}}},
			},
			Views:         []*apiv1.ViewPlan{{Name: "cleaned", Line: 4, Column: 13, Inputs: []string{"customers"}}},
			PassedThrough: []string{"orders"},
			Withheld:      []string{"customers", "events"},
		},
		Streams: []*apiv1.StreamPlan{
			{Name: "orders", Level: apiv1.DeliveryLevel_DELIVERY_LEVEL_EXACTLY_ONCE, Reason: "exact replay", Write: apiv1.WriteMode_WRITE_MODE_MERGE},
			{Name: "customers", Level: apiv1.DeliveryLevel_DELIVERY_LEVEL_EXACTLY_ONCE, Reason: "a transform's output over exact inputs", Write: apiv1.WriteMode_WRITE_MODE_MERGE, Table: "dim_customers"},
		},
	})
	want := `
workspaces/default/pipelines/shop (version 0123456789ab)
  transform.sql:
    1:1  INSERT INTO customers       row_wise  key id                  no exchange  reads customers; replaces stream customers
    5:1  INSERT INTO contact_emails  row_wise  no key, so append only  no exchange  reads customers through view cleaned
    view cleaned, at 4:13, reads customers
    output customers: id int64, email utf8
    output contact_emails: email utf8
    passed through: orders
    not delivered, as passthrough is none: events
  streams:
    orders                      merge  exactly_once  exact replay
    customers -> dim_customers  merge  exactly_once  a transform's output over exact inputs
`
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
}
