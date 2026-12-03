package store

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	queryName = regexp.MustCompile(`(?m)^-- name: (\w+)`)
	orgsTable = regexp.MustCompile(`(?i)\b(FROM|INTO|UPDATE)\s+orgs\b`)
)

// Looking up a credential comes before its org is known; the rest work for
// the whole deployment.
var unscoped = map[string]bool{"AuthenticateAPIKey": true, "AuthenticateRunnerToken": true, "AuthenticateSession": true, "LockApply": true, "TryLockPlacement": true, "NotifyDispatch": true,
	"ClaimRetentionProbes": true}

func TestQueriesAreOrgScoped(t *testing.T) {
	files, err := filepath.Glob("queries/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no query files: %v", err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		names := queryName.FindAllStringSubmatch(string(b), -1)
		for i, q := range queryName.Split(string(b), -1)[1:] {
			_, q, _ = strings.Cut(q, "\n") // the :one, :many or :exec annotation
			q = strings.TrimSpace(q)
			scoped := strings.Contains(q, "org_id = @org_id")
			if strings.HasPrefix(q, "INSERT") {
				scoped = strings.Contains(q, "@org_id")
			}
			if !scoped && !orgsTable.MatchString(q) && !unscoped[names[i][1]] {
				t.Errorf("%s: %s isn't scoped by org_id", f, names[i][1])
			}
		}
	}
}

func TestClaim(t *testing.T) {
	for _, c := range []struct {
		name string
		cur  *install
		want install
	}{
		{"a new database", nil, install{2, "v3", "v3"}},
		{"the same format keeps who set it", &install{2, "v1", "v2"}, install{2, "v1", "v3"}},
		{"an older format is raised", &install{1, "v1", "v2"}, install{2, "v3", "v3"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := claim(c.cur, 2, "v3")
			if err != nil || got != c.want {
				t.Errorf("got %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
	_, err := claim(&install{3, "v5", "v6"}, 2, "v3")
	tooNew, ok := errors.AsType[*TooNewError](err)
	if !ok || *tooNew != (TooNewError{Format: 3, Release: "v5", Binary: 2, BinaryRelease: "v3"}) {
		t.Fatalf("a newer format: %v", err)
	}
	for _, want := range []string{"format 3, which openetld v5 set", "this openetld (v3) runs only on format 2 or lower", "it changed nothing", "Upgrade openetld to v5 or later"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%q doesn't say %q", err, want)
		}
	}
}
