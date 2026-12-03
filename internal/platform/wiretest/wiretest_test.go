package wiretest

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"
)

type recorder struct {
	*testing.T
	errs []string
}

func (r *recorder) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

type inner struct {
	Untagged int
	Tagged   string `json:"tagged"`
}

type Embedded struct {
	Flat string `json:"flat"`
}

type value struct {
	Embedded
	Name     string            `json:"name"`
	Options  int               `json:",omitempty"`
	Skipped  string            `json:"-"`
	Items    []inner           `json:"items"`
	ByName   map[string]*inner `json:"byName"`
	At       time.Time         `json:"at"`
	Raw      json.RawMessage   `json:"raw"`
	Any      any               `json:"any"`
	Duration time.Duration     `json:"duration"`
	hidden   int
}

func TestTaggedFindsFieldsWithoutKeys(t *testing.T) {
	r := &recorder{T: t}
	Tagged[value](r)
	if len(r.errs) != 2 {
		t.Fatalf("got %q, want the errors of Options and inner.Untagged", r.errs)
	}
	if !slices.ContainsFunc(r.errs, func(e string) bool {
		return e == `wiretest.value.Options names no JSON key, so encoding/json names it after the Go field; give it json:"Options"`
	}) {
		t.Errorf("no error for Options in %q", r.errs)
	}
}

func TestFullSetsEveryKey(t *testing.T) {
	v := Full[value](t)
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Canonical(b)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{
  "Options": 96,
  "any": "any",
  "at": "2026-01-02T03:04:05.000000006Z",
  "byName": {
    "byName<key>": {
      "Untagged": 50,
      "tagged": "byName{}.tagged"
    }
  },
  "duration": 6,
  "flat": "flat",
  "items": [
    {
      "Untagged": 91,
      "tagged": "items[].tagged"
    }
  ],
  "name": "name",
  "raw": "raw"
}
`
	if string(got) != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
	if v.hidden != 0 || v.Skipped != "" {
		t.Error("Full set fields encoding/json leaves out")
	}
}
