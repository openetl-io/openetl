// Package wiretest pins encodings that outlive the process that wrote them:
// what workflow histories, the database or a runner of another release read.
// A test encodes a value of each such type with every field set, and its
// zero value, and compares them with a golden file; and it requires every
// field to name its JSON key in a tag, so that renaming a Go field can't
// rename a key.
//
// A failing comparison means the change alters what other releases and
// stored rows read. To change an encoding on purpose, run the test with
// OPENETL_UPDATE_GOLDEN=1, which rewrites the files, and commit them.
package wiretest

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Update, set in the environment, makes Golden write its files.
const Update = "OPENETL_UPDATE_GOLDEN"

// Time is the time Full sets every time.Time to.
var Time = time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)

var (
	timeType      = reflect.TypeFor[time.Time]()
	rawType       = reflect.TypeFor[json.RawMessage]()
	marshalerType = reflect.TypeFor[json.Marshaler]()
	textType      = reflect.TypeFor[encoding.TextMarshaler]()
)

// Full is a T with every field set to a value made from its JSON key's path,
// so its encoding has every key, and a field renamed in Go keeps its value:
// strings are the path, numbers a hash of it, booleans true, slices and maps
// one element, and time.Time Time.
func Full[T any](t testing.TB) T {
	t.Helper()
	v, _ := FullOf(t, reflect.TypeFor[T]()).Interface().(T)
	return v
}

// FullOf is Full of a type known at run time.
func FullOf(t testing.TB, typ reflect.Type) reflect.Value {
	t.Helper()
	v := reflect.New(typ).Elem()
	f := filler{t: t, open: map[reflect.Type]bool{}}
	f.fill(v, "")
	return v
}

type filler struct {
	t    testing.TB
	open map[reflect.Type]bool
}

func (f *filler) fill(v reflect.Value, path string) {
	t := v.Type()
	switch t {
	case timeType:
		v.Set(reflect.ValueOf(Time))
		return
	case rawType:
		v.SetBytes([]byte(fmt.Sprintf("%q", path)))
		return
	}
	if t.Kind() != reflect.Pointer && encodesItself(t) {
		f.t.Fatalf("wiretest: %s at %q encodes itself, and Full can't fill it", t, path)
	}
	switch t.Kind() {
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(number(path)))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(number(path)))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(float64(number(path)) + 0.5)
	case reflect.String:
		v.SetString(path)
	case reflect.Interface:
		if t.NumMethod() > 0 {
			f.t.Fatalf("wiretest: Full can't fill %s at %q", t, path)
		}
		v.Set(reflect.ValueOf(path))
	case reflect.Pointer:
		if f.open[t.Elem()] {
			return
		}
		p := reflect.New(t.Elem())
		f.fill(p.Elem(), path)
		v.Set(p)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			v.SetBytes([]byte(path))
			return
		}
		s := reflect.MakeSlice(t, 1, 1)
		f.fill(s.Index(0), path+"[]")
		v.Set(s)
	case reflect.Array:
		for i := range v.Len() {
			f.fill(v.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.Map:
		m := reflect.MakeMapWithSize(t, 1)
		k, e := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
		f.fill(k, path+"<key>")
		f.fill(e, path+"{}")
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Struct:
		f.open[t] = true
		defer delete(f.open, t)
		for i := range t.NumField() {
			sf := t.Field(i)
			name, skip := key(sf)
			switch {
			case skip:
			case sf.Anonymous && name == "":
				f.fill(v.Field(i), path)
			default:
				f.fill(v.Field(i), join(path, cmp.Or(name, sf.Name)))
			}
		}
	default:
		f.t.Fatalf("wiretest: Full can't fill %s at %q", t, path)
	}
}

// number is 1 to 99, from path.
func number(path string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(path))
	return 1 + h.Sum32()%99
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

// key is the JSON key a field's tag names, empty if it names none, and
// whether encoding/json leaves the field out.
func key(sf reflect.StructField) (string, bool) {
	if !sf.IsExported() && !sf.Anonymous {
		return "", true
	}
	tag := sf.Tag.Get("json")
	if tag == "-" {
		return "", true
	}
	name, _, _ := strings.Cut(tag, ",")
	return name, false
}

func encodesItself(t reflect.Type) bool {
	return t.Implements(marshalerType) || reflect.PointerTo(t).Implements(marshalerType) ||
		t.Implements(textType) || reflect.PointerTo(t).Implements(textType)
}

// Tagged fails t for each field of T, and of the types T holds, that
// encoding/json would name after its Go identifier: one that names no key in
// a json tag, besides an embedded struct whose fields it takes in.
func Tagged[T any](t testing.TB) {
	t.Helper()
	TaggedOf(t, reflect.TypeFor[T]())
}

// TaggedOf is Tagged of a type known at run time.
func TaggedOf(t testing.TB, typ reflect.Type) {
	t.Helper()
	tagged(t, typ, map[reflect.Type]bool{})
}

func tagged(t testing.TB, typ reflect.Type, seen map[reflect.Type]bool) {
	t.Helper()
	if seen[typ] || typ == timeType || typ == rawType || encodesItself(typ) {
		return
	}
	seen[typ] = true
	switch typ.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		tagged(t, typ.Elem(), seen)
	case reflect.Map:
		tagged(t, typ.Key(), seen)
		tagged(t, typ.Elem(), seen)
	case reflect.Struct:
		for i := range typ.NumField() {
			sf := typ.Field(i)
			name, skip := key(sf)
			switch {
			case skip:
				continue
			case name == "" && !sf.Anonymous:
				t.Errorf("%s.%s names no JSON key, so encoding/json names it after the Go field; give it json:%q", typ, sf.Name, sf.Name)
			}
			tagged(t, sf.Type, seen)
		}
	}
}

// Encodings is how T encodes with every field set, as Full sets them, and
// with none, for Golden. It requires T to be Tagged.
func Encodings[T any](t testing.TB) map[string]json.RawMessage {
	t.Helper()
	return EncodingsOf(t, reflect.TypeFor[T]())
}

// EncodingsOf is Encodings of a type known at run time.
func EncodingsOf(t testing.TB, typ reflect.Type) map[string]json.RawMessage {
	t.Helper()
	TaggedOf(t, typ)
	return map[string]json.RawMessage{
		"full": marshal(t, FullOf(t, typ).Interface()),
		"zero": marshal(t, reflect.New(typ).Elem().Interface()),
	}
}

func marshal(t testing.TB, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Golden compares v's JSON with file's, both with sorted keys, or writes it
// to file if Update is set. file is below the test's directory.
func Golden(t testing.TB, file string, v any) {
	t.Helper()
	got, err := Canonical(marshal(t, v))
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.OpenRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if os.Getenv(Update) != "" {
		if err := dir.MkdirAll(filepath.Dir(file), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := dir.WriteFile(file, got, 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := dir.ReadFile(file)
	if err != nil {
		t.Fatalf("%v; %s=1 writes it", err, Update)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s differs from the encoding:\n%s\nA change to what other releases and stored rows read must be deliberate: %s=1 rewrites the file.",
			file, firstDifference(want, got), Update)
	}
}

// Canonical is JSON indented, with object keys sorted and numbers as they
// were.
func Canonical(b []byte) ([]byte, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	e := json.NewEncoder(&out)
	e.SetEscapeHTML(false)
	e.SetIndent("", "  ")
	if err := e.Encode(v); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func firstDifference(want, got []byte) string {
	w, g := strings.Split(string(want), "\n"), strings.Split(string(got), "\n")
	i := 0
	for i < len(w) && i < len(g) && w[i] == g[i] {
		i++
	}
	line := func(lines []string) string {
		if i < len(lines) {
			return lines[i]
		}
		return "(end)"
	}
	return fmt.Sprintf("line %d: the file has\n\t%s\nand the encoding\n\t%s", i+1, line(w), line(g))
}
