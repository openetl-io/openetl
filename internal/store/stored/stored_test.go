package stored_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/internal/store/stored"
)

var update = flag.Bool("update", false, "rewrite testdata/stored.json")

func TestUnmarshalSkipsFieldsItDoesNotKnow(t *testing.T) {
	var spec apiv1.PipelineSpec
	b := []byte(`{"schedule": {"every": "60s", "later": {"x": 1}}, "later": [1, 2], "source": {"ref": "pg", "streams": [{"name": "users", "later": true}]}}`)
	if err := stored.Unmarshal(b, &spec); err != nil {
		t.Fatal(err)
	}
	if spec.GetSchedule().GetEvery().AsDuration().Seconds() != 60 || spec.GetSource().GetStreams()[0].GetName() != "users" {
		t.Fatalf("read %v", &spec)
	}
}

func TestUnmarshalRefusesAnEnumValueItDoesNotKnow(t *testing.T) {
	for _, c := range []struct {
		json, path string
		m          proto.Message
	}{
		{`{"source": {"streams": [{"name": "users", "typeChanges": "TYPE_CHANGES_LATER"}]}}`, `source.streams[0].typeChanges is "TYPE_CHANGES_LATER"`, &apiv1.PipelineSpec{}},
		{`{"source": {"streams": [{"name": "users", "columns": {"a": {"type": "COLUMN_TYPE_LATER"}}}]}, "later": 1}`, `source.streams[0].columns["a"].type is "COLUMN_TYPE_LATER"`, &apiv1.PipelineSpec{}},
		{`{"streams": [{"name": "users", "sync_modes": ["SYNC_MODE_FULL_REFRESH", "SYNC_MODE_LATER"]}]}`, `streams[0].sync_modes[1] is "SYNC_MODE_LATER"`, &apiv1.Catalog{}},
	} {
		err := stored.Unmarshal([]byte(c.json), c.m)
		if !errors.Is(err, stored.ErrNewer) || !strings.Contains(err.Error(), c.path) {
			t.Errorf("%s: %v", c.json, err)
		}
	}
}

func TestUnmarshalTakesAnEnumNumber(t *testing.T) {
	var c apiv1.Catalog
	if err := stored.Unmarshal([]byte(`{"streams": [{"name": "users", "syncModes": [1, 99]}]}`), &c); err != nil {
		t.Fatal(err)
	}
	if got := c.GetStreams()[0].GetSyncModes(); len(got) != 2 || got[1] != 99 {
		t.Fatalf("sync modes %v", got)
	}
}

func TestUnmarshalFailsOnWhatIsNotJSON(t *testing.T) {
	if err := stored.Unmarshal([]byte(`{"source":`), &apiv1.PipelineSpec{}); err == nil || errors.Is(err, stored.ErrNewer) {
		t.Fatalf("got %v", err)
	}
}

// storedAs is each column that holds a protojson message, and the message.
// SQL reads some of their JSON by name (internal/store/queries), and rows
// keep the names they were written with.
var storedAs = map[string]proto.Message{
	"checkpoint_mirror.operator_stats[]": &apiv1.OperatorStats{},
	"checkpoint_mirror.usage":            &apiv1.Usage{},
	"destination_versions.spec":          &apiv1.ConnectorConfig{},
	"destinations.spec":                  &apiv1.ConnectorConfig{},
	"dispatches.worker_target":           &dataplanev1.WorkerTarget{},
	"flink_cluster_versions.spec":        &apiv1.FlinkClusterSpec{},
	"flink_clusters.spec":                &apiv1.FlinkClusterSpec{},
	"holds.cause":                        &apiv1.HoldCause{},
	"pipeline_overrides.value":           &durationpb.Duration{},
	"pipeline_versions.spec":             &apiv1.PipelineSpec{},
	"pipeline_versions.sql_plan":         &apiv1.SqlPlan{},
	"source_catalogs.catalog":            &apiv1.Catalog{},
	"source_versions.spec":               &apiv1.ConnectorConfig{},
	"sources.spec":                       &apiv1.ConnectorConfig{},
	"spark_cluster_versions.spec":        &apiv1.SparkClusterSpec{},
	"spark_clusters.spec":                &apiv1.SparkClusterSpec{},
	"teardowns.spec":                     &apiv1.ConnectorConfig{},
	"webhooks.spec":                      &apiv1.WebhookSpec{},
}

// TestStoredNames pins the JSON names of every field and enum value of the
// stored messages, and an example of each as protojson writes it: renaming
// one would leave rows that no longer read as they were written. A change
// here that adds names is fine; one that changes or drops a name needs the
// rows rewritten.
func TestStoredNames(t *testing.T) {
	golden := map[string]any{"columns": map[string]string{}, "messages": map[string]any{}, "enums": map[string]any{}, "examples": map[string]any{}}
	columns := golden["columns"].(map[string]string)
	messages := golden["messages"].(map[string]any)
	enums := golden["enums"].(map[string]any)
	examples := golden["examples"].(map[string]any)
	var walk func(md protoreflect.MessageDescriptor)
	walk = func(md protoreflect.MessageDescriptor) {
		if _, ok := messages[string(md.FullName())]; ok {
			return
		}
		fields := map[string]string{}
		messages[string(md.FullName())] = fields
		for i := range md.Fields().Len() {
			fd := md.Fields().Get(i)
			fields[fd.JSONName()] = kind(fd)
			if fd.IsMap() {
				fd = fd.MapValue()
			}
			if e := fd.Enum(); e != nil {
				var names []string
				for j := range e.Values().Len() {
					names = append(names, string(e.Values().Get(j).Name()))
				}
				enums[string(e.FullName())] = names
			}
			if fd.Message() != nil {
				walk(fd.Message())
			}
		}
	}
	for column, m := range storedAs {
		md := m.ProtoReflect().Descriptor()
		columns[column] = string(md.FullName())
		walk(md)
		if _, ok := examples[string(md.FullName())]; ok {
			continue
		}
		example := m.ProtoReflect().New().Interface()
		fill(example.ProtoReflect(), nil)
		b, err := protojson.Marshal(example)
		if err != nil {
			t.Fatal(err)
		}
		back := m.ProtoReflect().New().Interface()
		if err := stored.Unmarshal(b, back); err != nil || !proto.Equal(back, example) {
			t.Fatalf("%s doesn't read back as written: %v", md.FullName(), err)
		}
		var v any
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		examples[string(md.FullName())] = v
	}
	got, err := json.MarshalIndent(golden, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	const path = "testdata/stored.json"
	if *update {
		if err := os.WriteFile(path, got, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("the stored messages' JSON names differ from %s; if no stored name changed, run go test ./internal/store/stored -update and review the diff", path)
	}
}

func kind(fd protoreflect.FieldDescriptor) string {
	one := func(fd protoreflect.FieldDescriptor) string {
		switch fd.Kind() {
		case protoreflect.MessageKind, protoreflect.GroupKind:
			return string(fd.Message().FullName())
		case protoreflect.EnumKind:
			return string(fd.Enum().FullName())
		}
		return fd.Kind().String()
	}
	switch {
	case fd.IsMap():
		return fmt.Sprintf("map<%s, %s>", one(fd.MapKey()), one(fd.MapValue()))
	case fd.IsList():
		return "repeated " + one(fd)
	}
	return one(fd)
}

// fill sets every field of m, the first of each oneof's, to a value that
// isn't its default. A message already being filled further up is left
// unset.
func fill(m protoreflect.Message, up []protoreflect.FullName) {
	md := m.Descriptor()
	switch md.FullName() {
	case "google.protobuf.Duration":
		proto.Merge(m.Interface(), durationpb.New(90e9))
		return
	case "google.protobuf.Timestamp":
		proto.Merge(m.Interface(), &timestamppb.Timestamp{Seconds: 1767225600})
		return
	case "google.protobuf.Struct":
		s, _ := structpb.NewStruct(map[string]any{"key": "value"})
		proto.Merge(m.Interface(), s)
		return
	case "google.protobuf.Value":
		proto.Merge(m.Interface(), structpb.NewStringValue("value"))
		return
	case "google.protobuf.ListValue":
		proto.Merge(m.Interface(), &structpb.ListValue{Values: []*structpb.Value{structpb.NewStringValue("value")}})
		return
	}
	if slices.Contains(up, md.FullName()) {
		return
	}
	up = append(up, md.FullName())
	set := map[protoreflect.FullName]bool{}
	for i := range md.Fields().Len() {
		fd := md.Fields().Get(i)
		if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() {
			if set[o.FullName()] {
				continue
			}
			set[o.FullName()] = true
		}
		switch {
		case fd.IsMap():
			v := sample(m.NewField(fd).Map().NewValue(), fd.MapValue(), up)
			if v.IsValid() {
				m.Mutable(fd).Map().Set(sample(protoreflect.Value{}, fd.MapKey(), up).MapKey(), v)
			}
		case fd.IsList():
			l := m.Mutable(fd).List()
			if v := sample(l.NewElement(), fd, up); v.IsValid() {
				l.Append(v)
			}
		default:
			if v := sample(m.NewField(fd), fd, up); v.IsValid() {
				m.Set(fd, v)
			}
		}
	}
}

// sample is a value of fd's kind: empty, a new message or element, is filled
// for a message. It's invalid for a message being filled further up.
func sample(empty protoreflect.Value, fd protoreflect.FieldDescriptor, up []protoreflect.FullName) protoreflect.Value {
	name := string(fd.Name())
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(name)
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte(name))
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(int32(fd.Number()))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(int64(fd.Number()))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(uint32(fd.Number()))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(uint64(fd.Number()))
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(1.5)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(1.5)
	case protoreflect.EnumKind:
		values := fd.Enum().Values()
		return protoreflect.ValueOfEnum(values.Get(values.Len() - 1).Number())
	}
	if slices.Contains(up, fd.Message().FullName()) {
		return protoreflect.Value{}
	}
	fill(empty.Message(), up)
	return empty
}
