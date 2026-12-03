// Package stored reads the protobuf messages OpenETL keeps in Postgres as
// the JSON protojson writes: specs, plans, catalogs, causes and the like.
// Every read of one goes through Unmarshal, so a row that a later version
// wrote still reads.
package stored

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ErrNewer is the error of a stored value that a later version of OpenETL
// wrote and this one can't read without changing what it says.
var ErrNewer = errors.New("written by a newer version of OpenETL")

// Unmarshal reads b, as protojson wrote it, into m. A field that m's type
// doesn't have is skipped. An enum value whose name this version doesn't
// know fails the read with an error that wraps ErrNewer and names the field:
// skipped, it would read as the field's zero value, which may stand for a
// default the writer didn't choose.
func Unmarshal(b []byte, m proto.Message) error {
	if protojson.Unmarshal(b, m) == nil {
		return nil
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if dec.Decode(&v) == nil {
		if err := message(v, m.ProtoReflect().Descriptor(), ""); err != nil {
			return err
		}
	}
	return protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(b, m)
}

// message finds an enum value name that md's fields don't know in v, a
// message's JSON. The well-known types' JSON has none.
func message(v any, md protoreflect.MessageDescriptor, path string) error {
	obj, ok := v.(map[string]any)
	if !ok || md.ParentFile().Package() == "google.protobuf" {
		return nil
	}
	fields := md.Fields()
	for _, k := range slices.Sorted(maps.Keys(obj)) {
		fd := fields.ByJSONName(k)
		if fd == nil {
			fd = fields.ByTextName(k)
		}
		if fd == nil {
			continue
		}
		if err := field(obj[k], fd, join(path, k)); err != nil {
			return err
		}
	}
	return nil
}

func field(v any, fd protoreflect.FieldDescriptor, path string) error {
	switch {
	case fd.IsMap():
		obj, _ := v.(map[string]any)
		for _, k := range slices.Sorted(maps.Keys(obj)) {
			if err := value(obj[k], fd.MapValue(), fmt.Sprintf("%s[%q]", path, k)); err != nil {
				return err
			}
		}
	case fd.IsList():
		list, _ := v.([]any)
		for i, e := range list {
			if err := value(e, fd, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	default:
		return value(v, fd, path)
	}
	return nil
}

func value(v any, fd protoreflect.FieldDescriptor, path string) error {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		if s, ok := v.(string); ok && fd.Enum().Values().ByName(protoreflect.Name(s)) == nil {
			return fmt.Errorf("%w: %s is %q, which this version doesn't know", ErrNewer, path, s)
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return message(v, fd.Message(), path)
	}
	return nil
}

func join(path, k string) string {
	if path == "" {
		return k
	}
	return path + "." + k
}
