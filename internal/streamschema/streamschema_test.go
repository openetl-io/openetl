package streamschema

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// typeCases are the names columns' types have, which stream schemas, their
// digests and catalogs keep: every type a stream can carry, at the top and
// nested. A name here changes only on purpose, as every stored digest and
// catalog has it.
func typeCases(t *testing.T) []struct {
	f    arrow.Field
	want string
} {
	t.Helper()
	js, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	if err != nil {
		t.Fatal(err)
	}
	largeJS, err := extensions.NewJSONType(arrow.BinaryTypes.LargeString)
	if err != nil {
		t.Fatal(err)
	}
	named := func(name string) arrow.Metadata {
		return arrow.NewMetadata([]string{"ARROW:extension:name"}, []string{name})
	}
	field := func(dt arrow.DataType) arrow.Field { return arrow.Field{Type: dt} }
	uuid, opaque := extensions.NewUUIDType(), extensions.NewOpaqueType(arrow.BinaryTypes.Binary, "geometry", "acme")
	nested := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.ListOf(arrow.BinaryTypes.String)},
		arrow.Field{Name: "j", Type: js, Nullable: true},
		arrow.Field{Name: "u", Type: uuid},
		arrow.Field{Name: "o", Type: opaque},
		arrow.Field{Name: "v", Type: arrow.BinaryTypes.StringView},
		arrow.Field{Name: "m", Type: arrow.BinaryTypes.String, Metadata: named("arrow.json")},
		arrow.Field{Name: "s", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.FixedWidthTypes.Boolean})},
	)
	sorted := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Float64)
	sorted.KeysSorted = true
	return []struct {
		f    arrow.Field
		want string
	}{
		{field(arrow.Null), "null"},
		{field(arrow.FixedWidthTypes.Boolean), "bool"},
		{field(arrow.PrimitiveTypes.Int8), "int8"},
		{field(arrow.PrimitiveTypes.Int16), "int16"},
		{field(arrow.PrimitiveTypes.Int32), "int32"},
		{field(arrow.PrimitiveTypes.Int64), "int64"},
		{field(arrow.PrimitiveTypes.Uint8), "uint8"},
		{field(arrow.PrimitiveTypes.Uint16), "uint16"},
		{field(arrow.PrimitiveTypes.Uint32), "uint32"},
		{field(arrow.PrimitiveTypes.Uint64), "uint64"},
		{field(arrow.FixedWidthTypes.Float16), "float16"},
		{field(arrow.PrimitiveTypes.Float32), "float32"},
		{field(arrow.PrimitiveTypes.Float64), "float64"},
		{field(arrow.BinaryTypes.String), "utf8"},
		{field(arrow.BinaryTypes.LargeString), "large_utf8"},
		{field(arrow.BinaryTypes.StringView), "utf8_view"},
		{field(arrow.BinaryTypes.Binary), "binary"},
		{field(arrow.BinaryTypes.LargeBinary), "large_binary"},
		{field(arrow.BinaryTypes.BinaryView), "binary_view"},
		{field(&arrow.FixedSizeBinaryType{ByteWidth: 16}), "fixed_size_binary[16]"},
		{field(arrow.FixedWidthTypes.Date32), "date32"},
		{field(arrow.FixedWidthTypes.Date64), "date64"},
		{field(&arrow.TimestampType{Unit: arrow.Second}), "timestamp[s]"},
		{field(&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}), "timestamp[ms, tz=UTC]"},
		{field(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}), "timestamp[us, tz=UTC]"},
		{field(&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "America/New_York"}), "timestamp[ns, tz=America/New_York]"},
		{field(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "+05:30"}), "timestamp[us, tz=+05:30]"},
		{field(arrow.FixedWidthTypes.Time32s), "time32[s]"},
		{field(arrow.FixedWidthTypes.Time32ms), "time32[ms]"},
		{field(arrow.FixedWidthTypes.Time64us), "time64[us]"},
		{field(arrow.FixedWidthTypes.Time64ns), "time64[ns]"},
		{field(arrow.FixedWidthTypes.Duration_s), "duration[s]"},
		{field(arrow.FixedWidthTypes.Duration_ms), "duration[ms]"},
		{field(arrow.FixedWidthTypes.Duration_us), "duration[us]"},
		{field(arrow.FixedWidthTypes.Duration_ns), "duration[ns]"},
		{field(arrow.FixedWidthTypes.MonthInterval), "month_interval"},
		{field(arrow.FixedWidthTypes.DayTimeInterval), "day_time_interval"},
		{field(arrow.FixedWidthTypes.MonthDayNanoInterval), "month_day_nano_interval"},
		{field(&arrow.Decimal32Type{Precision: 9, Scale: 2}), "decimal32(9, 2)"},
		{field(&arrow.Decimal64Type{Precision: 18, Scale: 4}), "decimal64(18, 4)"},
		{field(&arrow.Decimal128Type{Precision: 12, Scale: 2}), "decimal(12, 2)"},
		{field(&arrow.Decimal128Type{Precision: 38, Scale: -3}), "decimal(38, -3)"},
		{field(&arrow.Decimal256Type{Precision: 76, Scale: 0}), "decimal256(76, 0)"},
		{field(js), "extension<arrow.json>"},
		{field(largeJS), "extension<arrow.json>"},
		{field(uuid), "extension<arrow.uuid>"},
		{field(extensions.NewBool8Type()), "extension<arrow.bool8>"},
		{field(opaque), "extension<arrow.opaque>"},
		{field(extensions.NewDefaultVariantType()), "extension<arrow.parquet.variant>"},
		{field(extensions.NewTimestampWithOffsetType(arrow.Microsecond)), "extension<arrow.timestamp_with_offset>"},
		{arrow.Field{Type: arrow.BinaryTypes.String, Metadata: named("arrow.json")}, "extension<arrow.json>"},
		{arrow.Field{Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}, Metadata: named("arrow.uuid")}, "extension<arrow.uuid>"},
		{field(arrow.ListOf(arrow.PrimitiveTypes.Int64)), "list<item: int64, nullable>"},
		{field(arrow.ListOfNonNullable(arrow.BinaryTypes.String)), "list<item: utf8>"},
		{field(arrow.ListOf(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"})), "list<item: timestamp[us, tz=UTC], nullable>"},
		{field(arrow.ListOf(js)), "list<item: extension<arrow.json>, nullable>"},
		{field(arrow.ListOfNonNullable(uuid)), "list<item: extension<arrow.uuid>>"},
		{field(arrow.ListOfField(arrow.Field{Name: "item", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: named("arrow.json")})),
			"list<item: extension<arrow.json>, nullable>"},
		{field(arrow.ListOfField(arrow.Field{Name: "element", Type: arrow.BinaryTypes.StringView})), "list<element: utf8_view>"},
		{field(arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))), "list<item: list<item: int32, nullable>, nullable>"},
		{field(arrow.LargeListOf(arrow.PrimitiveTypes.Int64)), "large_list<item: int64, nullable>"},
		{field(arrow.LargeListOf(js)), "large_list<item: extension<arrow.json>, nullable>"},
		{field(arrow.ListOf(arrow.StructOf(arrow.Field{Name: "j", Type: js}))), "list<item: struct<j: extension<arrow.json[storage_type=utf8]>>, nullable>"},
		{field(arrow.ListViewOf(arrow.PrimitiveTypes.Int64)), "list_view<item: int64, nullable>"},
		{field(arrow.LargeListViewOfNonNullable(arrow.BinaryTypes.String)), "large_list_view<item: utf8>"},
		{field(arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Float32)), "fixed_size_list<item: float32, nullable>[3]"},
		{field(arrow.FixedSizeListOfNonNullable(2, arrow.BinaryTypes.StringView)), "fixed_size_list<item: string_view>[2]"},
		{field(nested), "struct<a: int64 nullable, b: list<item: utf8, nullable>, j: extension<arrow.json[storage_type=utf8]> nullable, " +
			"u: extension<arrow.uuid>, o: extension<arrow.opaque[storage_type=binary, type_name=geometry, vendor_name=acme]>, " +
			"v: string_view, m: utf8, s: struct<x: bool>>"},
		{field(arrow.StructOf()), "struct<>"},
		{field(arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64)), "map<utf8, int64, items_nullable>"},
		{field(sorted), "map<utf8, float64, keys_sorted, items_nullable>"},
		{field(arrow.MapOfFields(arrow.Field{Name: "key", Type: arrow.BinaryTypes.String}, arrow.Field{Name: "value", Type: largeJS})),
			"map<utf8, extension<arrow.json[storage_type=large_utf8]>, items_non_nullable>"},
		{field(arrow.SparseUnionOf([]arrow.Field{
			{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, {Name: "s", Type: arrow.BinaryTypes.String, Metadata: named("arrow.json")},
		}, []arrow.UnionTypeCode{0, 5})), "sparse_union<i: type=int64, nullable=0, s: type=utf8\n   metadata: [\"ARROW:extension:name\": \"arrow.json\"]=5>"},
		{field(arrow.DenseUnionOf([]arrow.Field{{Name: "f", Type: arrow.PrimitiveTypes.Float64}}, []arrow.UnionTypeCode{2})), "dense_union<f: type=float64=2>"},
		{field(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}), "dictionary<values=utf8, indices=int32, ordered=false>"},
		{field(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: js, Ordered: true}),
			"dictionary<values=extension<arrow.json[storage_type=utf8]>, indices=uint8, ordered=true>"},
		{field(arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)), "run_end_encoded<run_ends: int32, values: utf8>"},
	}
}

// Columns name each type as `openetl-engine plan` reads it: an extension by
// its name, whether its Go type or the field's metadata carries it, in a
// list's item too.
func TestTypeNames(t *testing.T) {
	for _, c := range typeCases(t) {
		c.f.Name = "c"
		if got := Columns(arrow.NewSchema([]arrow.Field{c.f}, nil))[0].Type; got != c.want {
			t.Errorf("%s is named %q, want %q", c.f.Type, got, c.want)
		}
	}
}

// The names are arrow-go 18.8's, whose String spelled stored names before
// they were spelled here: as the library named them then, a list's items and
// extensions aside. An upgrade of arrow-go that spells a type otherwise fails
// this, and changes no name; its cases then go.
func TestTypeNamesAreArrowGo18_8s(t *testing.T) {
	for _, c := range typeCases(t) {
		if got := libraryName(c.f); got != c.want {
			t.Errorf("arrow-go names %s %q, and its stored name is %q", c.f.Type, got, c.want)
		}
	}
}

// libraryName is how stream schemas named types before they were spelled
// here.
func libraryName(f arrow.Field) string {
	if ext, ok := f.Type.(arrow.ExtensionType); ok {
		return "extension<" + ext.ExtensionName() + ">"
	}
	if ext, ok := f.Metadata.GetValue("ARROW:extension:name"); ok {
		return "extension<" + ext + ">"
	}
	item := func(f arrow.Field) string {
		if f.Nullable {
			return f.Name + ": " + libraryName(f) + ", nullable"
		}
		return f.Name + ": " + libraryName(f)
	}
	switch t := f.Type.(type) {
	case *arrow.ListType:
		return "list<" + item(t.ElemField()) + ">"
	case *arrow.LargeListType:
		return "large_list<" + item(t.ElemField()) + ">"
	case *arrow.StringViewType:
		return "utf8_view"
	}
	return f.Type.String()
}

// unknownType is a type of an Arrow type ID typeString doesn't know.
type unknownType struct{ arrow.StructType }

func (*unknownType) ID() arrow.Type { return arrow.Type(99) }
func (*unknownType) String() string { return "spelled by the library" }

func TestUnknownTypesAreSpelledHere(t *testing.T) {
	u := &unknownType{*arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true})}
	for _, c := range []struct {
		dt   arrow.DataType
		want string
	}{
		{u, "type99<a: int64 nullable>"},
		{arrow.ListOf(u), "list<item: type99<a: int64 nullable>, nullable>"},
	} {
		if got := Columns(arrow.NewSchema([]arrow.Field{{Name: "c", Type: c.dt}}, nil))[0].Type; got != c.want {
			t.Errorf("got %q, want %q", got, c.want)
		}
	}
}

// A schema's digest is the stream_schemas key, and checkpoints carry it:
// the same schema keeps it, release after release.
func TestDigest(t *testing.T) {
	js, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	if err != nil {
		t.Fatal(err)
	}
	md := arrow.NewMetadata([]string{tableKey, sourceNamesKey}, []string{"public.orders", `{"total_cents":"total"}`})
	s := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "total_cents", Type: &arrow.Decimal128Type{Precision: 12, Scale: 2}, Nullable: true},
		{Name: "placed_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "doc", Type: js, Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	}, &md)
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(s))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := Describe(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	const want = "39e872a27825d643315a1c5ba86324e1524a35243c2ea2dc8542914b91ca023e"
	if d.Digest != want {
		t.Errorf("digest %s, want %s; columns %+v", d.Digest, want, d.Columns)
	}
}

// stream_schemas.columns keeps a schema's columns as this encodes them, which
// its digest hashes. OPENETL_UPDATE_GOLDEN=1 rewrites the file, for a change
// meant to change what every release still has to read.
func TestEncodings(t *testing.T) {
	wiretest.Golden(t, "testdata/wire/rows.json", map[string]any{"stream_schemas.columns": wiretest.Encodings[[]Column](t)})
}
