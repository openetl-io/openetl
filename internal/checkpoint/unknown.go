package checkpoint

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
)

// unknown is what a record read holds that this version doesn't know.
type unknown struct {
	// What Carry carries.
	carried *object
	// Its snapshots have keys this version doesn't know, as do the holds
	// of a stream or an output. Those may name objects below StateDir and
	// HeldDir, which retention would otherwise delete.
	state, held bool
}

// object is the keys an object has that this version doesn't know, and
// those of the objects below it that are carried: by the field they're in,
// and for an entry of a map or a list, by its key or identity.
type object struct {
	keys   map[string]json.RawMessage
	fields map[string]*object
	sets   map[string]map[string]*object
	// For an object of a type in scopes: the value that names its read.
	scope json.RawMessage
}

// carried are the objects whose keys a version that doesn't know them
// carries from a record to the next, onto the same object, while the next
// has it: the record, its streams and their splits, its outputs, and their
// holds. For an object in a list: the key that names it there.
var carried = map[reflect.Type]string{
	reflect.TypeFor[Record]():      "",
	reflect.TypeFor[StreamState](): "",
	reflect.TypeFor[SplitState]():  "id",
	reflect.TypeFor[OutputState](): "",
	reflect.TypeFor[Holds]():       "",
	reflect.TypeFor[ColumnHold]():  "column",
	reflect.TypeFor[CellHold]():    "",
	reflect.TypeFor[HoldCause]():   "",
	reflect.TypeFor[Refused]():     "",
	reflect.TypeFor[Replay]():      "",
}

// scopes are the objects whose own keys, and those of the objects in their
// maps and lists, belong to a read, by the key that names the read: a
// stream's and its splits' go once its read starts again. Its holds' stay.
var scopes = map[reflect.Type]string{
	reflect.TypeFor[StreamState](): "read_start",
}

// Carry gives r what from, the record r follows, holds that this version
// doesn't know, as from has it, on the carried objects that r has too. So a
// version writes on the fields it doesn't know rather than drop them.
func (r *Record) Carry(from *Record) {
	if from != nil && from.unknown != nil {
		r.unknown = &unknown{carried: from.unknown.carried, held: from.unknown.held}
	}
}

// MarshalJSON writes r with what it carries.
func (r Record) MarshalJSON() ([]byte, error) {
	type plain Record
	b, err := json.Marshal(plain(r))
	if err != nil || r.unknown == nil || r.unknown.carried == nil {
		return b, err
	}
	return graft(b, r.unknown.carried, reflect.TypeFor[Record]())
}

// UnmarshalJSON reads a record, and what it holds that this version doesn't
// know.
func (r *Record) UnmarshalJSON(data []byte) error {
	type plain Record
	var p plain
	strict := json.NewDecoder(bytes.NewReader(data))
	strict.DisallowUnknownFields()
	if strict.Decode(&p) == nil {
		*r = Record(p)
		return nil
	}
	p = plain{}
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	u, err := unknownOf(data)
	if err != nil {
		return err
	}
	*r = Record(p)
	r.unknown = u
	return nil
}

// namesState and namesHeld say whether retention can tell from r what
// objects it names below StateDir, and below HeldDir: r has no keys this
// version doesn't know where a record names them.
func (r *Record) namesState() bool { return r.unknown == nil || !r.unknown.state }
func (r *Record) namesHeld() bool  { return r.unknown == nil || !r.unknown.held }

func unknownOf(data []byte) (*unknown, error) {
	o, err := scan(data, reflect.TypeFor[Record]())
	if err != nil {
		return nil, err
	}
	type holder struct {
		Holds json.RawMessage `json:"holds"`
	}
	var top struct {
		Snapshots json.RawMessage   `json:"snapshots"`
		Streams   map[string]holder `json:"streams"`
		Outputs   map[string]holder `json:"outputs"`
	}
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, err
	}
	u := &unknown{carried: o, state: !known[[]Snapshot](top.Snapshots)}
	for _, h := range top.Streams {
		u.held = u.held || !known[Holds](h.Holds)
	}
	for _, h := range top.Outputs {
		u.held = u.held || !known[Holds](h.Holds)
	}
	if o == nil && !u.state && !u.held {
		return nil, nil
	}
	return u, nil
}

// known says whether this version knows every key of raw, a T; true for
// none.
func known[T any](raw json.RawMessage) bool {
	if len(raw) == 0 {
		return true
	}
	strict := json.NewDecoder(bytes.NewReader(raw))
	strict.DisallowUnknownFields()
	var v T
	return strict.Decode(&v) == nil
}

// scan is what raw, an object of type t, has that this version doesn't
// know, where t is carried; nil for nothing.
func scan(raw []byte, t reflect.Type) (*object, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return nil, err
	}
	o := &object{}
	fields := jsonFields(t)
	for k, v := range m {
		name, ft, ok := field(fields, k)
		if !ok {
			if o.keys == nil {
				o.keys = map[string]json.RawMessage{}
			}
			o.keys[k] = v
			continue
		}
		e, how := below(ft)
		switch how {
		case one:
			child, err := scan(v, e)
			if err != nil {
				return nil, err
			}
			if child != nil {
				if o.fields == nil {
					o.fields = map[string]*object{}
				}
				o.fields[name] = child
			}
		case entries, elements:
			add := func(id string, ev json.RawMessage) error {
				child, err := scan(ev, e)
				if err != nil || child == nil {
					return err
				}
				if o.sets == nil {
					o.sets = map[string]map[string]*object{}
				}
				if o.sets[name] == nil {
					o.sets[name] = map[string]*object{}
				}
				o.sets[name][id] = child
				return nil
			}
			if how == entries {
				var set map[string]json.RawMessage
				if err := json.Unmarshal(v, &set); err != nil {
					return nil, err
				}
				for id, ev := range set {
					if err := add(id, ev); err != nil {
						return nil, err
					}
				}
				continue
			}
			var list []json.RawMessage
			if err := json.Unmarshal(v, &list); err != nil {
				return nil, err
			}
			for _, ev := range list {
				id, err := identity(ev, carried[e])
				if err != nil {
					return nil, err
				}
				if err := add(id, ev); err != nil {
					return nil, err
				}
			}
		}
	}
	if o.keys == nil && o.fields == nil && o.sets == nil {
		return nil, nil
	}
	if k, ok := scopes[t]; ok {
		o.scope = m[k]
	}
	return o, nil
}

// graft is raw, an object of type t, with o's keys, and those below it on
// the objects raw has too. A scoped object's own keys and sets go where its
// read isn't o's.
func graft(raw []byte, o *object, t reflect.Type) ([]byte, error) {
	if o == nil {
		return raw, nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return raw, err
	}
	same := true
	if k, ok := scopes[t]; ok {
		same = bytes.Equal(o.scope, m[k])
	}
	if same {
		for k, v := range o.keys {
			if _, ok := m[k]; !ok {
				m[k] = v
			}
		}
	}
	fields := jsonFields(t)
	for k, child := range o.fields {
		v, ok := m[k]
		if !ok {
			continue
		}
		e, _ := below(fields[k])
		g, err := graft(v, child, e)
		if err != nil {
			return nil, err
		}
		m[k] = g
	}
	for k, set := range o.sets {
		v, ok := m[k]
		if !ok || !same {
			continue
		}
		e, how := below(fields[k])
		g, err := graftSet(v, set, e, how)
		if err != nil {
			return nil, err
		}
		m[k] = g
	}
	return json.Marshal(m)
}

func graftSet(raw []byte, set map[string]*object, e reflect.Type, how nesting) ([]byte, error) {
	if how == entries {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, err
		}
		for id, child := range set {
			if v, ok := m[id]; ok {
				g, err := graft(v, child, e)
				if err != nil {
					return nil, err
				}
				m[id] = g
			}
		}
		return json.Marshal(m)
	}
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	for i, v := range list {
		id, err := identity(v, carried[e])
		if err != nil {
			return nil, err
		}
		if child, ok := set[id]; ok {
			if list[i], err = graft(v, child, e); err != nil {
				return nil, err
			}
		}
	}
	return json.Marshal(list)
}

type nesting int

const (
	none nesting = iota
	// A carried object, or a pointer to one.
	one
	// A map of them by string.
	entries
	// A list of them, each named by the key carried has for it.
	elements
)

// below is the carried type that a field of type t holds, and how; none if
// it holds none.
func below(t reflect.Type) (reflect.Type, nesting) {
	deref := func(t reflect.Type) reflect.Type {
		if t.Kind() == reflect.Pointer {
			return t.Elem()
		}
		return t
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Struct:
		if _, ok := carried[deref(t)]; ok {
			return deref(t), one
		}
	case reflect.Map:
		if _, ok := carried[deref(t.Elem())]; ok && t.Key().Kind() == reflect.String {
			return deref(t.Elem()), entries
		}
	case reflect.Slice:
		if carried[deref(t.Elem())] != "" {
			return deref(t.Elem()), elements
		}
	}
	return nil, none
}

// identity is the string at key in raw, an object; empty if it has none.
func identity(raw []byte, key string) (string, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", err
	}
	var id string
	if v, ok := m[key]; ok {
		if err := json.Unmarshal(v, &id); err != nil {
			return "", err
		}
	}
	return id, nil
}

var fieldsOf sync.Map

// jsonFields are a struct type's fields, by their names in JSON.
func jsonFields(t reflect.Type) map[string]reflect.Type {
	if f, ok := fieldsOf.Load(t); ok {
		return f.(map[string]reflect.Type)
	}
	out := map[string]reflect.Type{}
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		switch name {
		case "-":
			continue
		case "":
			name = f.Name
		}
		out[name] = f.Type
	}
	fieldsOf.Store(t, out)
	return out
}

// field is the field that key names, as encoding/json matches it: by its
// name, or else by its name in another case.
func field(fields map[string]reflect.Type, key string) (string, reflect.Type, bool) {
	if t, ok := fields[key]; ok {
		return key, t, true
	}
	for name, t := range fields {
		if strings.EqualFold(name, key) {
			return name, t, true
		}
	}
	return "", nil, false
}
