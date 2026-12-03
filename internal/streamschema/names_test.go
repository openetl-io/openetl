package streamschema

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestReserved(t *testing.T) {
	for _, name := range []string{"_openetl", "_openetl_markers", "_OpenETL_x", "_OPENETLfoo"} {
		if !Reserved(name) {
			t.Errorf("%q isn't reserved", name)
		}
	}
	for _, name := range []string{"", "_openet", "openetl", "__openetl_id", "x_openetl", "_öpenetl"} {
		if Reserved(name) {
			t.Errorf("%q is reserved", name)
		}
	}
}

// TableName names as the engine does: the vectors are the engine's own
// tests', read from its source.
func TestTableName(t *testing.T) {
	b, err := os.ReadFile("../../crates/normalize/src/naming.rs")
	if err != nil {
		t.Fatal(err)
	}
	test := func(name string) string {
		_, body, ok := strings.Cut(string(b), "fn "+name+"() {")
		if !ok {
			t.Fatalf("naming.rs has no test %s", name)
		}
		body, _, _ = strings.Cut(body, "\n    }\n")
		return body
	}
	str := `("(?:[^"\\]|\\.)*")`
	unquote := func(s string) string {
		u, err := strconv.Unquote(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		return u
	}
	n := 0
	for _, m := range regexp.MustCompile(`\(`+str+`, `+str+`\)`).FindAllStringSubmatch(test("normalizes_names"), -1) {
		if got, want := TableName(unquote(m[1]), false), unquote(m[2]); got != want {
			t.Errorf("TableName(%s) = %q, want %q", m[1], got, want)
		}
		n++
	}
	for _, m := range regexp.MustCompile(`n\.base\(`+str+`\), `+str+`\)`).FindAllStringSubmatch(test("keeps_source_names_when_asked"), -1) {
		if got, want := TableName(unquote(m[1]), true), unquote(m[2]); got != want {
			t.Errorf("TableName(%s, kept) = %q, want %q", m[1], got, want)
		}
		n++
	}
	if n < 10 {
		t.Fatalf("read %d vectors from naming.rs", n)
	}
	// Rust lowercases İ to two characters.
	for in, want := range map[string]string{"public.Orders": "public_orders", "İd": "i_d", "2fa": "_2fa", "\u212Aelvin": "kelvin"} {
		if got := TableName(in, false); got != want {
			t.Errorf("TableName(%q) = %q, want %q", in, got, want)
		}
	}
}
