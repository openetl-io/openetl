package contract_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/openetl-io/openetl/internal/orchestration"
	"github.com/openetl-io/openetl/internal/orchestration/activities"
	"github.com/openetl-io/openetl/internal/orchestration/contract"
	"github.com/openetl-io/openetl/internal/orchestration/dispatch"
	"github.com/openetl-io/openetl/internal/orchestration/temporalbackend"
	"github.com/openetl-io/openetl/internal/orchestration/workflows"
	"github.com/openetl-io/openetl/internal/platform/temporalx"
	"github.com/openetl-io/openetl/internal/platform/wiretest"
	dpactivities "github.com/openetl-io/openetl/internal/runner/activities"
)

// These pin what workflows, steps and runners exchange, as Temporal's
// histories, DBOS's rows, the dispatches table and runners of other releases
// keep and read it. Each kind's, workflow's and step's types are those of the
// function registered for it, so a new one is pinned once it's registered.
// OPENETL_UPDATE_GOLDEN=1 rewrites the files, for a change meant to change
// what every release still has to read.

// The types whose methods runners register as work kinds.
var runnerActivities = []reflect.Type{
	reflect.TypeFor[*dpactivities.Sync](), reflect.TypeFor[*dpactivities.Dbt](), reflect.TypeFor[*dpactivities.Spark](),
	reflect.TypeFor[*dpactivities.Ops](), reflect.TypeFor[*dpactivities.Logs](), reflect.TypeFor[*dpactivities.Quarantine](),
	reflect.TypeFor[*dpactivities.Plans](),
}

func TestWorkEncodings(t *testing.T) {
	consts := stringConstants(t, "contract.go")
	got := map[string]any{}
	for ident, method := range runnerKinds(t) {
		kind, ok := consts[ident]
		if !ok {
			t.Fatalf("runners register contract.%s, which isn't a string constant of contract.go", ident)
		}
		in, out := signature(t, method, methodOf(t, method, runnerActivities))
		got[kind] = map[string]any{"input": wiretest.EncodingsOf(t, in), "result": wiretest.EncodingsOf(t, out)}
	}
	wiretest.Golden(t, "testdata/wire/work.json", got)
}

func TestWorkflowEncodings(t *testing.T) {
	got := map[string]any{}
	for _, w := range (workflows.Workflows{}).All() {
		name := strings.TrimSuffix(w.Name, "Workflow")
		m, ok := reflect.TypeFor[workflows.Workflows]().MethodByName(name)
		if !ok {
			t.Fatalf("workflow %s has no method Workflows.%s", w.Name, name)
		}
		in, out := signature(t, name, m.Type)
		got[w.Name] = map[string]any{"input": wiretest.EncodingsOf(t, in), "result": wiretest.EncodingsOf(t, out)}
	}
	got["signal"] = wiretest.Encodings[orchestration.Message](t)
	got["attributes"] = wiretest.Encodings[orchestration.Attributes](t)
	got["failure"] = wiretest.Encodings[orchestration.Failure](t)
	wiretest.Golden(t, "testdata/wire/workflows.json", got)
}

func TestStepEncodings(t *testing.T) {
	got := map[string]any{}
	for _, s := range (&activities.Activities{}).Steps() {
		m, ok := reflect.TypeFor[*activities.Activities]().MethodByName(s.Name)
		if !ok {
			t.Fatalf("step %s has no method Activities.%s", s.Name, s.Name)
		}
		in, out := signature(t, s.Name, m.Type)
		got[s.Name] = map[string]any{"input": wiretest.EncodingsOf(t, in), "result": wiretest.EncodingsOf(t, out)}
	}
	wiretest.Golden(t, "testdata/wire/steps.json", got)
}

// The dispatches table's input is a kind's input, as work.json has it.
func TestDispatchEncodings(t *testing.T) {
	wiretest.Golden(t, "testdata/wire/dispatch.json", map[string]any{
		"dispatches.outcome": wiretest.Encodings[contract.WorkOutcome](t),
		"dispatches.needs":   wiretest.Encodings[[]dispatch.Need](t),
	})
}

// The names that workflow histories, DBOS's rows, the dispatches table and
// runners of other releases keep: the contract's strings, the kinds runners
// register, the workflows and steps orchestrators register, Temporal's task
// queue, signal and search attributes, and the changes workflows ask
// Version about.
func TestNames(t *testing.T) {
	consts := stringConstants(t, "contract.go")
	var kinds []string
	for ident := range runnerKinds(t) {
		kinds = append(kinds, consts[ident])
	}
	var flows, steps, attrs []string
	for _, w := range (workflows.Workflows{}).All() {
		flows = append(flows, w.Name)
	}
	for _, s := range (&activities.Activities{}).Steps() {
		steps = append(steps, s.Name)
	}
	for _, a := range temporalx.SearchAttributes {
		attrs = append(attrs, a.GetName())
	}
	values := make([]string, 0, len(consts))
	for _, v := range consts {
		values = append(values, v)
	}
	for _, l := range [][]string{kinds, flows, steps, attrs, values} {
		slices.Sort(l)
	}
	wiretest.Golden(t, "testdata/wire/names.json", map[string]any{
		"contract":       values,
		"workKinds":      kinds,
		"workflows":      flows,
		"steps":          steps,
		"stop":           orchestration.Stop,
		"versionChanges": versionChanges(t),
		"temporal": map[string]any{
			"taskQueue": temporalbackend.Queue, "signal": temporalbackend.Mailbox, "searchAttributes": attrs,
		},
	})
}

// stringConstants are a file's constants that are string literals, by name.
func stringConstants(t *testing.T, file string) map[string]string {
	t.Helper()
	f := parse(t, file)
	out := map[string]string{}
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			vs := s.(*ast.ValueSpec)
			for i, name := range vs.Names {
				if i >= len(vs.Values) {
					continue
				}
				if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					v, err := strconv.Unquote(lit.Value)
					if err != nil {
						t.Fatal(err)
					}
					out[name.Name] = v
				}
			}
		}
	}
	return out
}

// runnerKinds are the kinds a runner registers, as the daemon does, by the
// name of their contract constant, each with the name of its handler's
// method.
func runnerKinds(t *testing.T) map[string]string {
	t.Helper()
	f := parse(t, filepath.Join("..", "..", "daemon", "daemon.go"))
	kinds := map[string]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		kv, ok := n.(*ast.KeyValueExpr)
		if !ok {
			return true
		}
		if id, ok := kv.Key.(*ast.Ident); !ok || id.Name != "Kinds" {
			return true
		}
		lit, ok := kv.Value.(*ast.CompositeLit)
		if !ok {
			t.Fatal("the daemon's Kinds isn't a composite literal")
		}
		for _, e := range lit.Elts {
			kv := e.(*ast.KeyValueExpr)
			sel, ok := kv.Key.(*ast.SelectorExpr)
			if !ok || sel.X.(*ast.Ident).Name != "contract" {
				t.Fatalf("a kind the daemon registers isn't a contract constant: %#v", kv.Key)
			}
			kinds[sel.Sel.Name] = handlerMethod(t, kv.Value)
		}
		return false
	})
	if len(kinds) == 0 {
		t.Fatal("found no kinds the daemon registers")
	}
	return kinds
}

// handlerMethod is the method a kind's Handler: dpworker.Handle(x.Method) is
// of.
func handlerMethod(t *testing.T, kind ast.Expr) string {
	t.Helper()
	for _, e := range kind.(*ast.CompositeLit).Elts {
		kv := e.(*ast.KeyValueExpr)
		if kv.Key.(*ast.Ident).Name != "Handler" {
			continue
		}
		call, ok := kv.Value.(*ast.CallExpr)
		if ok && len(call.Args) == 1 {
			if sel, ok := call.Args[0].(*ast.SelectorExpr); ok {
				return sel.Sel.Name
			}
		}
	}
	t.Fatalf("a kind's handler isn't dpworker.Handle of a method: %#v", kind)
	return ""
}

// methodOf is the one method of that name among types.
func methodOf(t *testing.T, name string, types []reflect.Type) reflect.Type {
	t.Helper()
	var found []reflect.Type
	for _, typ := range types {
		if m, ok := typ.MethodByName(name); ok {
			found = append(found, m.Type)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d of the runner's activities have a method %s, want 1", len(found), name)
	}
	return found[0]
}

// signature is the input and result of a function of (receiver, context,
// input) that returns a result or a pointer to one, and an error, or only an
// error, whose result is then struct{}.
func signature(t *testing.T, name string, fn reflect.Type) (in, out reflect.Type) {
	t.Helper()
	if fn.NumIn() < 2 || fn.NumOut() == 0 || fn.NumOut() > 2 {
		t.Fatalf("%s is %s, not a function of an input that returns a result and an error", name, fn)
	}
	in, out = fn.In(fn.NumIn()-1), reflect.TypeFor[struct{}]()
	if fn.NumOut() == 2 {
		out = fn.Out(0)
		if out.Kind() == reflect.Pointer {
			out = out.Elem()
		}
	}
	return in, out
}

// versionChanges are the changes the workflows ask Context.Version about.
func versionChanges(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "workflows", "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		ast.Inspect(parse(t, file), func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) != 1 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Version" {
				return true
			}
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				t.Fatalf("%s: Version's change isn't a string literal", file)
			}
			v, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
			return true
		})
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func parse(t *testing.T, file string) *ast.File {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
