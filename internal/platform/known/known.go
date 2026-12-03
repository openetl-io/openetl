// Package known checks a message from another component, which may be of a
// newer release, for what this release doesn't know: an enum number that
// isn't one of its enum's values, and a behavior a requires list names that
// this release doesn't implement. Each is an error with CONFIG_INVALID that
// names it, which the receiver fails with in place of taking a default.
package known

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/openetl-io/openetl/internal/platform/errs"
)

// behaviors are the names a requires list may give that this release
// implements. None yet.
var behaviors []string

// errorCode isn't checked: errs doesn't retry an error of a code it doesn't
// know, which is how a receiver treats one.
const errorCode protoreflect.FullName = "openetl.connector.v1.ErrorCode"

// Enums returns an error naming the first field of m, at any depth, that
// holds an enum number this release doesn't know, but an error's code; nil
// if none does. what names m in the error, such as "the sync spec".
func Enums(what string, m proto.Message) error {
	if m == nil {
		return nil
	}
	if f, ok := unknownEnum(m.ProtoReflect(), ""); ok {
		return errs.New(errs.ConfigInvalid, "%s: %s is %d, which this release doesn't know: it was written by a newer version", what, f.path, f.number)
	}
	return nil
}

type field struct {
	path   string
	number protoreflect.EnumNumber
}

func unknownEnum(m protoreflect.Message, prefix string) (field, bool) {
	var found field
	ok := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		name := prefix + string(fd.Name())
		switch {
		case fd.IsList():
			l := v.List()
			for i := range l.Len() {
				if found, ok = unknownValue(fd, l.Get(i), fmt.Sprintf("%s[%d]", name, i)); ok {
					break
				}
			}
		case fd.IsMap():
			v.Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
				found, ok = unknownValue(fd.MapValue(), v, fmt.Sprintf("%s[%v]", name, k.Interface()))
				return !ok
			})
		default:
			found, ok = unknownValue(fd, v, name)
		}
		return !ok
	})
	return found, ok
}

func unknownValue(fd protoreflect.FieldDescriptor, v protoreflect.Value, path string) (field, bool) {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		if fd.Enum().FullName() != errorCode && fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return field{path: path, number: v.Enum()}, true
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return unknownEnum(v.Message(), path+".")
	}
	return field{}, false
}

// Requires returns an error naming the entries of names that this release
// doesn't implement; nil if it implements every one. what names the message
// that lists them, such as "the work".
func Requires(what string, names []string) error {
	return requires(what, names, behaviors)
}

func requires(what string, names, implemented []string) error {
	var unknown []string
	for _, n := range names {
		if q := fmt.Sprintf("%q", n); !slices.Contains(implemented, n) && !slices.Contains(unknown, q) {
			unknown = append(unknown, q)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	return errs.New(errs.ConfigInvalid, "%s requires %s, which this release doesn't know: it was written by a newer version", what, strings.Join(unknown, ", "))
}
