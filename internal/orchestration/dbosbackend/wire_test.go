package dbosbackend

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dbos-inc/dbos-transact-golang/dbos"

	"github.com/openetl-io/openetl/internal/orchestration"
	"github.com/openetl-io/openetl/internal/orchestration/workflows"
	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// These pin what the system database keeps of workflows: the names its rows
// and queues go by, and the encodings of a workflow's input, its steps'
// outcomes and the failure it ends with. OPENETL_UPDATE_GOLDEN=1 rewrites the
// files, for a change meant to change what every release still has to read.

func TestNames(t *testing.T) {
	queues := map[string]string{}
	for _, w := range (workflows.Workflows{}).All() {
		queues[w.Name] = queueFor(w.Name)
	}
	var attrs []string
	for k := range attributes("id", wiretest.Full[orchestration.Attributes](t)) {
		attrs = append(attrs, k)
	}
	slices.Sort(attrs)
	wiretest.Golden(t, "testdata/wire/names.json", map[string]any{
		"queues":      queues,
		"mailbox":     mailbox,
		"stoppedCode": stoppedCode,
		"failure":     failureName,
		"steps":       stepNames(t),
		"attributes":  attrs,
	})
}

func TestEncodings(t *testing.T) {
	failure, err := (&storedFailure{wiretest.Full[orchestration.Failure](t)}).GobEncode()
	if err != nil {
		t.Fatal(err)
	}
	wiretest.Golden(t, "testdata/wire/rows.json", map[string]any{
		"envelope":  wiretest.Encodings[envelope](t),
		"step":      wiretest.Encodings[stepResult](t),
		"continued": wiretest.Encodings[continuedOutput](t),
		"failure":   json.RawMessage(failure),
	})
}

// A workflow's failure goes through DBOS's encoding of errors and back with
// its fields, under its name, as their JSON.
func TestFailureRoundTrip(t *testing.T) {
	want := wiretest.Full[orchestration.Failure](t)
	enc, err := dbos.NewGobSerializer().Encode(error(&storedFailure{want}))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.DecodeString(*enc)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(failureName)) || !bytes.Contains(raw, payload) {
		t.Errorf("the stored failure %q doesn't hold its name %s and its JSON %s", raw, failureName, payload)
	}
	dec, err := dbos.NewGobSerializer().Decode(enc)
	if err != nil {
		t.Fatal(err)
	}
	derr, ok := dec.(error)
	if !ok {
		t.Fatalf("decoded a %T, not an error", dec)
	}
	got, ok := errors.AsType[*orchestration.Failure](FailureOf(derr))
	if !ok || *got != want {
		t.Errorf("got %#v, want %#v", FailureOf(derr), want)
	}
}

// stepNames are the steps this package runs of its own, which DBOS records
// by name and checks when a workflow runs again.
func stepNames(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) != 1 {
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); !ok || sel.Sel.Name != "WithStepName" {
				return true
			}
			if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				v, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, v)
			}
			return true
		})
	}
	slices.Sort(out)
	return out
}
