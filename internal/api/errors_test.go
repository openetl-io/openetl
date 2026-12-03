package api

import (
	"bufio"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/store"
	"github.com/openetl-io/openetl/internal/store/db"
)

func errorInfo(t *testing.T, err error) *errdetails.ErrorInfo {
	t.Helper()
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("%v isn't a Connect error", err)
	}
	for _, d := range ce.Details() {
		v, err := d.Value()
		if info, ok := v.(*errdetails.ErrorInfo); err == nil && ok {
			return info
		}
	}
	t.Fatalf("%v has no ErrorInfo", err)
	return nil
}

func TestErrorsCarryTheirReason(t *testing.T) {
	var err error = apiError(apiv1.ErrorReason_RESOURCE_IN_USE, map[string]string{"used_by": "a,b"}, errors.New("x is used by a, b"))
	info := errorInfo(t, err)
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || info.GetReason() != "RESOURCE_IN_USE" || info.GetDomain() != "openetl.io" ||
		info.GetMetadata()["used_by"] != "a,b" {
		t.Errorf("%v: %v", err, info)
	}
	// A prefix keeps the code and the reason.
	err = prefixed("shop.yaml", err)
	if info := errorInfo(t, err); connect.CodeOf(err) != connect.CodeFailedPrecondition || info.GetReason() != "RESOURCE_IN_USE" ||
		!strings.HasPrefix(err.Error(), "failed_precondition: shop.yaml: x is used") {
		t.Errorf("prefixed: %v: %v", err, info)
	}
	if info := errorInfo(t, notFound("x doesn't exist")); info.GetReason() != "RESOURCE_NOT_FOUND" {
		t.Errorf("notFound: %v", info)
	}
	if info := errorInfo(t, badPageToken()); info.GetReason() != "INVALID_PAGE_TOKEN" {
		t.Errorf("badPageToken: %v", info)
	}
}

// Every reason has its code, and every error the API makes is made by
// apiError, which takes a reason: connect.NewError is called only in
// errors.go.
func TestErrorsHaveReasons(t *testing.T) {
	for v := range apiv1.ErrorReason_name {
		r := apiv1.ErrorReason(v)
		if _, ok := reasonCodes[r]; !ok && r != apiv1.ErrorReason_ERROR_REASON_UNSPECIFIED {
			t.Errorf("%s has no code", r)
		}
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "errors.go" {
			continue
		}
		parsed, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "NewError" {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == "connect" {
					t.Errorf("%s: connect.NewError makes an error without a reason; use fail or apiError", fset.Position(n.Pos()))
				}
			}
			return true
		})
	}
}

// The proto says each reason's code, and the reference page lists each
// reason with it.
func TestReasonsAreDocumented(t *testing.T) {
	codeName := func(r apiv1.ErrorReason) string { return strings.ToUpper(reasonCodes[r].String()) }

	f, err := os.Open("../../proto/openetl/api/v1/error_reason.proto")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	value := regexp.MustCompile(`^\s*([A-Z_]+) = \d+;`)
	var comment []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if c, ok := strings.CutPrefix(line, "//"); ok {
			comment = append(comment, strings.TrimSpace(c))
			continue
		}
		if m := value.FindStringSubmatch(line); m != nil && m[1] != "ERROR_REASON_UNSPECIFIED" {
			r := apiv1.ErrorReason(apiv1.ErrorReason_value[m[1]])
			if want := codeName(r) + ":"; len(comment) == 0 || !strings.HasPrefix(comment[0], want) {
				t.Errorf("the proto's comment on %s doesn't start with %s", m[1], want)
			}
		}
		comment = nil
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}

	page, err := os.ReadFile("../../docs/reference/api-errors.md")
	if err != nil {
		t.Fatal(err)
	}
	row := regexp.MustCompile("(?m)^\\| `([A-Z_]+)` \\| `([A-Z_]+)` \\|")
	listed := map[string]bool{}
	for _, m := range row.FindAllStringSubmatch(string(page), -1) {
		r, ok := apiv1.ErrorReason_value[m[1]]
		switch {
		case !ok || r == 0:
			t.Errorf("api-errors.md lists %s, which isn't a reason", m[1])
		case codeName(apiv1.ErrorReason(r)) != m[2]:
			t.Errorf("api-errors.md gives %s code %s, not %s", m[1], m[2], codeName(apiv1.ErrorReason(r)))
		}
		listed[m[1]] = true
	}
	for v, name := range apiv1.ErrorReason_name {
		if v != 0 && !listed[name] {
			t.Errorf("api-errors.md doesn't list %s", name)
		}
	}
}

// A REST call's error has the reason in its body's details, as
// google.rpc.Status lays them out.
func TestRESTErrorsCarryTheReason(t *testing.T) {
	s := &Server{Store: &store.Store{Queries: db.New(noDB{})}, PublicURL: "http://localhost:8080"}
	h, err := s.Handler()
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "http://localhost:8080/v1/workspaces/default/pipelines", nil))
	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Details []struct {
			Type     string            `json:"@type"`
			Reason   string            `json:"reason"`
			Domain   string            `json:"domain"`
			Metadata map[string]string `json:"metadata"`
		} `json:"details"`
	}
	t.Logf("%d %s", w.Code, w.Body.String())
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusUnauthorized || body.Code != int(connect.CodeUnauthenticated) || len(body.Details) != 1 ||
		body.Details[0].Type != "type.googleapis.com/google.rpc.ErrorInfo" || body.Details[0].Reason != "CREDENTIAL_MISSING" || body.Details[0].Domain != "openetl.io" {
		t.Errorf("%d %s", w.Code, w.Body.String())
	}
}
