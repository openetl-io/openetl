package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// jsonColumns are what each query file reads JSON keys of, by the
// expression it reads them from: a column and the encodings pinned of it.
// An empty column is JSON whose keys something else names.
var jsonColumns = map[string]map[string]string{
	"dispatch.sql":            {"input": "dispatches.input"},
	"checkpoint_mirror.sql":   {"st": "checkpoint_mirror.streams", "c.streams": "checkpoint_mirror.streams"},
	"stream_schemas.sql":      {"e": "checkpoint_mirror.streams"},
	"checkpoint_requests.sql": {"c.progress": "checkpoint_mirror.progress"},
	// protojson of apiv1.PipelineSpec, whose .proto names its keys.
	"quarantine.sql": {"v.spec": ""},
}

var (
	// expr -> 'k1' ->> 'k2' ...
	jsonPath = regexp.MustCompile(`([\w.]+)((?:\s*->>?\s*'\w+')+)`)
	pathKey  = regexp.MustCompile(`'(\w+)'`)
	// expr @> jsonb_build_array(jsonb_build_object('k', ...
	contains = regexp.MustCompile(`([\w.]+)\s*@>\s*jsonb_build_array\(jsonb_build_object\('(\w+)'`)
	// jsonb_path_*(expr, '$[*].k')
	jsonPathQuery = regexp.MustCompile(`jsonb_path_\w+\(([\w.]+),\s*'\$\[\*\]\.(\w+)'\)`)
	jsonOperator  = regexp.MustCompile(`->|@>|#>|jsonb_path_`)
)

// The keys queries read of the JSON the platform encodes are keys its
// pinned encodings have, so that neither changes without the other.
func TestQueriesReadPinnedKeys(t *testing.T) {
	encodings := pinnedObjects(t)
	files, err := filepath.Glob("queries/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no queries: %v", err)
	}
	for _, file := range files {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		base := filepath.Base(file)
		for n, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "--") || !jsonOperator.MatchString(line) {
				continue
			}
			at := base + ":" + strconv.Itoa(n+1)
			reads := keyReads(line)
			if len(reads) == 0 {
				t.Errorf("%s reads JSON in a way this test doesn't follow: %s", at, strings.TrimSpace(line))
			}
			for _, r := range reads {
				column, ok := jsonColumns[base][r.expr]
				switch {
				case !ok:
					t.Errorf("%s reads %s of %s, which jsonColumns doesn't tie to a pinned encoding", at, strings.Join(r.path, "."), r.expr)
				case column == "":
				default:
					for _, obj := range encodings[column] {
						if !has(obj, r.path) {
							t.Errorf("%s reads %s of %s, which its pinned encodings don't have", at, strings.Join(r.path, "."), column)
							break
						}
					}
				}
			}
		}
	}
}

type keyRead struct {
	expr string
	path []string
}

func keyReads(line string) []keyRead {
	var out []keyRead
	for _, m := range jsonPath.FindAllStringSubmatch(line, -1) {
		r := keyRead{expr: m[1]}
		for _, k := range pathKey.FindAllStringSubmatch(m[2], -1) {
			r.path = append(r.path, k[1])
		}
		out = append(out, r)
	}
	for _, re := range []*regexp.Regexp{contains, jsonPathQuery} {
		for _, m := range re.FindAllStringSubmatch(line, -1) {
			out = append(out, keyRead{expr: m[1], path: []string{m[2]}})
		}
	}
	return out
}

// pinnedObjects are, for each column, the objects whose keys every read of
// it must find: the full encodings pinned in testdata/wire.
func pinnedObjects(t *testing.T) map[string][]map[string]any {
	t.Helper()
	work := golden(t, "../orchestration/contract/testdata/wire/work.json")
	rows := golden(t, "../api/testdata/wire/rows.json")
	out := map[string][]map[string]any{}
	// What a sync runs carries its sync, which the dispatches table finds
	// it by.
	for _, kind := range []string{"RunSyncAttempt", "RunStreamJob", "RunDbt", "RunSpark"} {
		out["dispatches.input"] = append(out["dispatches.input"], object(t, work, kind, "input", "full"))
	}
	for _, column := range []string{"checkpoint_mirror.streams", "checkpoint_mirror.progress"} {
		list, ok := object(t, rows, column)["full"].([]any)
		if !ok || len(list) != 1 {
			t.Fatalf("%s's full encoding isn't a list of one", column)
		}
		elem, _ := list[0].(map[string]any)
		out[column] = append(out[column], elem)
	}
	return out
}

func golden(t *testing.T, file string) map[string]any {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return v
}

func object(t *testing.T, v map[string]any, path ...string) map[string]any {
	t.Helper()
	for _, k := range path {
		next, ok := v[k].(map[string]any)
		if !ok {
			t.Fatalf("no object at %s", strings.Join(path, "."))
		}
		v = next
	}
	return v
}

func has(v map[string]any, path []string) bool {
	for i, k := range path {
		next, ok := v[k]
		if !ok {
			return false
		}
		if i == len(path)-1 {
			return true
		}
		if v, ok = next.(map[string]any); !ok {
			return false
		}
	}
	return false
}
