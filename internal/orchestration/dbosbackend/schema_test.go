package dbosbackend

import (
	"slices"
	"strings"
	"testing"
)

func TestPlan(t *testing.T) {
	all := []string{"a", "b", "c"}
	for _, c := range []struct {
		name string
		cur  *schemaVersion
		run  []string
		next schemaVersion
	}{
		{"a new schema", nil, all, schemaVersion{3, 2, "v3", "v3"}},
		{"one from before versions", &schemaVersion{0, 0, "", ""}, all, schemaVersion{3, 2, "v3", "v3"}},
		{"the steps it lacks", &schemaVersion{1, 2, "v1", "v2"}, []string{"b", "c"}, schemaVersion{3, 2, "v1", "v3"}},
		{"an older format is raised", &schemaVersion{2, 1, "v1", "v2"}, []string{"c"}, schemaVersion{3, 2, "v3", "v3"}},
		{"up to date", &schemaVersion{3, 2, "v1", "v2"}, nil, schemaVersion{3, 2, "v1", "v3"}},
		{"a newer binary's steps of the same format", &schemaVersion{5, 2, "v1", "v9"}, nil, schemaVersion{5, 2, "v1", "v3"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			run, next, err := plan(c.cur, all, 2, "v3")
			if err != nil || !slices.Equal(run, c.run) || next != c.next {
				t.Errorf("got %v, %+v, %v; want %v, %+v", run, next, err, c.run, c.next)
			}
		})
	}
	for _, cur := range []schemaVersion{{3, 3, "v5", "v5"}, {5, 3, "v5", "v6"}} {
		_, _, err := plan(&cur, all, 2, "v3")
		if err == nil || !strings.Contains(err.Error(), "format 3, which openetld v5 set") || !strings.Contains(err.Error(), "Upgrade openetld to v5 or later") {
			t.Errorf("%+v: %v", cur, err)
		}
	}
}
