// Package streamschema describes the stream schemas the engine reports: an
// Arrow IPC stream holding only the schema.
package streamschema

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// Schema metadata the engine writes.
const (
	tableKey       = "openetl.table"
	sourceNamesKey = "openetl.source_names"
)

type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
	// Where the destination name differs.
	Source string `json:"source,omitempty"`
}

type Description struct {
	Table   string
	Columns []Column
	// Of the table and columns, so the same schema always has the same
	// digest and a schema history records it once.
	Digest string
}

func Describe(raw []byte) (Description, error) {
	r, err := ipc.NewReader(bytes.NewReader(raw))
	if err != nil {
		return Description{}, err
	}
	defer r.Release()
	s := r.Schema()
	var d Description
	d.Table, _ = s.Metadata().GetValue(tableKey)
	sources, err := SourceNames(s)
	if err != nil {
		return Description{}, err
	}
	d.Columns = Columns(s)
	for i := range d.Columns {
		d.Columns[i].Source = sources[d.Columns[i].Name]
	}
	cols, err := json.Marshal(d.Columns)
	if err != nil {
		return Description{}, err
	}
	sum := sha256.Sum256(append([]byte(d.Table+"\x00"), cols...))
	d.Digest = hex.EncodeToString(sum[:])
	return d, nil
}

// SourceNames maps each column of s the engine renamed, by its destination
// name, to its source name. A column it doesn't name has its source's name.
func SourceNames(s *arrow.Schema) (map[string]string, error) {
	v, ok := s.Metadata().GetValue(sourceNamesKey)
	if !ok {
		return nil, nil
	}
	var sources map[string]string
	if err := json.Unmarshal([]byte(v), &sources); err != nil {
		return nil, err
	}
	return sources, nil
}

// Columns describes a schema's fields.
func Columns(s *arrow.Schema) []Column {
	cols := make([]Column, 0, s.NumFields())
	for _, f := range s.Fields() {
		cols = append(cols, Column{Name: f.Name, Type: typeName(f), Nullable: f.Nullable})
	}
	return cols
}

// typeName is the field's Arrow type, named as `openetl-engine plan` reads
// it: an extension by its name, whether its type or the field's metadata
// names it, and a list by its item's. Names are stored, hashed into schema
// digests and compared between releases, so every one is spelled here, never
// by the Arrow library.
func typeName(f arrow.Field) string {
	if ext, ok := f.Type.(arrow.ExtensionType); ok {
		return "extension<" + ext.ExtensionName() + ">"
	}
	if ext, ok := f.Metadata.GetValue("ARROW:extension:name"); ok {
		return "extension<" + ext + ">"
	}
	switch t := f.Type.(type) {
	case *arrow.ListType:
		return "list<" + itemName(t.ElemField()) + ">"
	case *arrow.LargeListType:
		return "large_list<" + itemName(t.ElemField()) + ">"
	case *arrow.StringViewType:
		return "utf8_view"
	}
	return typeString(f.Type)
}

func itemName(f arrow.Field) string {
	if f.Nullable {
		return f.Name + ": " + typeName(f) + ", nullable"
	}
	return f.Name + ": " + typeName(f)
}

// typeString spells a type as arrow-go 18.8's String spelled it, which names
// that are stored already have; a type it doesn't know, by fallback.
func typeString(t arrow.DataType) string {
	switch t.ID() {
	case arrow.NULL:
		return "null"
	case arrow.BOOL:
		return "bool"
	case arrow.INT8:
		return "int8"
	case arrow.INT16:
		return "int16"
	case arrow.INT32:
		return "int32"
	case arrow.INT64:
		return "int64"
	case arrow.UINT8:
		return "uint8"
	case arrow.UINT16:
		return "uint16"
	case arrow.UINT32:
		return "uint32"
	case arrow.UINT64:
		return "uint64"
	case arrow.FLOAT16:
		return "float16"
	case arrow.FLOAT32:
		return "float32"
	case arrow.FLOAT64:
		return "float64"
	case arrow.STRING:
		return "utf8"
	case arrow.LARGE_STRING:
		return "large_utf8"
	case arrow.STRING_VIEW:
		return "string_view"
	case arrow.BINARY:
		return "binary"
	case arrow.LARGE_BINARY:
		return "large_binary"
	case arrow.BINARY_VIEW:
		return "binary_view"
	case arrow.DATE32:
		return "date32"
	case arrow.DATE64:
		return "date64"
	case arrow.INTERVAL_MONTHS:
		return "month_interval"
	case arrow.INTERVAL_DAY_TIME:
		return "day_time_interval"
	case arrow.INTERVAL_MONTH_DAY_NANO:
		return "month_day_nano_interval"
	case arrow.FIXED_SIZE_BINARY:
		if t, ok := t.(*arrow.FixedSizeBinaryType); ok {
			return "fixed_size_binary[" + strconv.Itoa(t.ByteWidth) + "]"
		}
	case arrow.TIMESTAMP:
		if t, ok := t.(*arrow.TimestampType); ok {
			if t.TimeZone == "" {
				return "timestamp[" + unitName(t.Unit) + "]"
			}
			return "timestamp[" + unitName(t.Unit) + ", tz=" + t.TimeZone + "]"
		}
	case arrow.TIME32:
		if t, ok := t.(*arrow.Time32Type); ok {
			return "time32[" + unitName(t.Unit) + "]"
		}
	case arrow.TIME64:
		if t, ok := t.(*arrow.Time64Type); ok {
			return "time64[" + unitName(t.Unit) + "]"
		}
	case arrow.DURATION:
		if t, ok := t.(*arrow.DurationType); ok {
			return "duration[" + unitName(t.Unit) + "]"
		}
	case arrow.DECIMAL32:
		if t, ok := t.(*arrow.Decimal32Type); ok {
			return decimalName("decimal32", t.Precision, t.Scale)
		}
	case arrow.DECIMAL64:
		if t, ok := t.(*arrow.Decimal64Type); ok {
			return decimalName("decimal64", t.Precision, t.Scale)
		}
	case arrow.DECIMAL128:
		if t, ok := t.(*arrow.Decimal128Type); ok {
			return decimalName("decimal", t.Precision, t.Scale)
		}
	case arrow.DECIMAL256:
		if t, ok := t.(*arrow.Decimal256Type); ok {
			return decimalName("decimal256", t.Precision, t.Scale)
		}
	case arrow.LIST:
		if t, ok := t.(*arrow.ListType); ok {
			return "list<" + itemString(t.ElemField()) + ">"
		}
	case arrow.LARGE_LIST:
		if t, ok := t.(*arrow.LargeListType); ok {
			return "large_list<" + itemString(t.ElemField()) + ">"
		}
	case arrow.LIST_VIEW:
		if t, ok := t.(*arrow.ListViewType); ok {
			return "list_view<" + itemString(t.ElemField()) + ">"
		}
	case arrow.LARGE_LIST_VIEW:
		if t, ok := t.(*arrow.LargeListViewType); ok {
			return "large_list_view<" + itemString(t.ElemField()) + ">"
		}
	case arrow.FIXED_SIZE_LIST:
		if t, ok := t.(*arrow.FixedSizeListType); ok {
			return "fixed_size_list<" + itemString(t.ElemField()) + ">[" + strconv.FormatInt(int64(t.Len()), 10) + "]"
		}
	case arrow.STRUCT:
		if t, ok := t.(*arrow.StructType); ok {
			return "struct<" + fieldsString(t.Fields()) + ">"
		}
	case arrow.MAP:
		if t, ok := t.(*arrow.MapType); ok {
			s := "map<" + typeString(t.KeyType()) + ", " + typeString(t.ItemType())
			if t.KeysSorted {
				s += ", keys_sorted"
			}
			if t.ItemField().Nullable {
				return s + ", items_nullable>"
			}
			return s + ", items_non_nullable>"
		}
	case arrow.SPARSE_UNION:
		if t, ok := t.(arrow.UnionType); ok {
			return "sparse_union" + unionString(t)
		}
	case arrow.DENSE_UNION:
		if t, ok := t.(arrow.UnionType); ok {
			return "dense_union" + unionString(t)
		}
	case arrow.DICTIONARY:
		if t, ok := t.(*arrow.DictionaryType); ok {
			return "dictionary<values=" + typeString(t.ValueType) + ", indices=" + typeString(t.IndexType) +
				", ordered=" + strconv.FormatBool(t.Ordered) + ">"
		}
	case arrow.RUN_END_ENCODED:
		if t, ok := t.(*arrow.RunEndEncodedType); ok {
			return "run_end_encoded<run_ends: " + typeString(t.RunEnds()) + ", values: " + typeString(t.Encoded()) + ">"
		}
	case arrow.EXTENSION:
		if t, ok := t.(arrow.ExtensionType); ok {
			return extensionString(t)
		}
	}
	return fallback(t)
}

func unitName(u arrow.TimeUnit) string {
	switch u {
	case arrow.Second:
		return "s"
	case arrow.Millisecond:
		return "ms"
	case arrow.Microsecond:
		return "us"
	case arrow.Nanosecond:
		return "ns"
	}
	return "unit" + strconv.Itoa(int(u))
}

func decimalName(name string, precision, scale int32) string {
	return name + "(" + strconv.FormatInt(int64(precision), 10) + ", " + strconv.FormatInt(int64(scale), 10) + ")"
}

// itemString is a list's item, nested in another type.
func itemString(f arrow.Field) string {
	if f.Nullable {
		return f.Name + ": " + typeString(f.Type) + ", nullable"
	}
	return f.Name + ": " + typeString(f.Type)
}

func fieldsString(fields []arrow.Field) string {
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = f.Name + ": " + typeString(f.Type)
		if f.Nullable {
			parts[i] += " nullable"
		}
	}
	return strings.Join(parts, ", ")
}

// unionString is a union's children, each with its type code, a child as
// arrow-go 18.8 spelled a field.
func unionString(t arrow.UnionType) string {
	codes, fields := t.TypeCodes(), t.Fields()
	parts := make([]string, 0, len(codes))
	for i, code := range codes {
		if i >= len(fields) {
			break
		}
		f := fields[i]
		s := f.Name + ": type=" + typeString(f.Type)
		if f.Nullable {
			s += ", nullable"
		}
		if f.HasMetadata() {
			s += "\n" + strings.Repeat(" ", len(f.Name)+2) + "metadata: " + metadataString(f.Metadata)
		}
		parts = append(parts, s+"="+strconv.Itoa(int(code)))
	}
	return "<" + strings.Join(parts, ", ") + ">"
}

func metadataString(md arrow.Metadata) string {
	parts := make([]string, md.Len())
	for i, k := range md.Keys() {
		parts[i] = strconv.Quote(k) + ": " + strconv.Quote(md.Values()[i])
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// extensionString is an extension type nested in another type, as arrow-go's
// extensions spelled themselves; one it doesn't know, by its name.
func extensionString(t arrow.ExtensionType) string {
	name := t.ExtensionName()
	switch t := t.(type) {
	case *extensions.JSONType:
		return "extension<" + name + "[storage_type=" + typeString(t.StorageType()) + "]>"
	case *extensions.OpaqueType:
		return "extension<" + name + "[storage_type=" + typeString(t.StorageType()) + ", type_name=" + t.TypeName +
			", vendor_name=" + t.VendorName + "]>"
	}
	return "extension<" + name + ">"
}

// fallback spells a type typeString doesn't know: by its type ID, and its
// fields if it has any.
func fallback(t arrow.DataType) string {
	s := "type" + strconv.Itoa(int(t.ID()))
	if n, ok := t.(arrow.NestedType); ok {
		s += "<" + fieldsString(n.Fields()) + ">"
	}
	return s
}
