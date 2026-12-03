package known

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/platform/errs"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

func TestEnums(t *testing.T) {
	stream := func(f func(s *apiv1.PipelineStream)) *apiv1.PipelineSpec {
		s := &apiv1.PipelineStream{Name: "b", Sync: apiv1.SyncMode_SYNC_MODE_CDC}
		f(s)
		return &apiv1.PipelineSpec{Source: &apiv1.PipelineSource{Streams: []*apiv1.PipelineStream{{Name: "a"}, s}}}
	}
	for _, tc := range []struct {
		name string
		m    proto.Message
		want string
	}{
		{"none", &apiv1.PipelineSpec{}, ""},
		{"known", &apiv1.PipelineSpec{SchemaPolicy: apiv1.SchemaPolicy_SCHEMA_POLICY_BLOCK, Destination: &apiv1.PipelineDestination{Write: apiv1.WriteMode_WRITE_MODE_MERGE}}, ""},
		{"top", &apiv1.PipelineSpec{SchemaPolicy: 999}, "schema_policy is 999"},
		{"nested", &apiv1.PipelineSpec{Destination: &apiv1.PipelineDestination{Write: 42}}, "destination.write is 42"},
		{"listed", stream(func(s *apiv1.PipelineStream) { s.Sync = 77 }), "source.streams[1].sync is 77"},
		{"mapped", stream(func(s *apiv1.PipelineStream) {
			s.Columns = map[string]*apiv1.PipelineColumn{"c": {Held: &apiv1.Held{Mode: 9}}}
		}), "source.streams[1].columns[c].held.mode is 9"},
		// errs doesn't retry an error of a code it doesn't know.
		{"error code", &protocolv1.Error{Code: 999}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Enums("the spec", tc.m)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("Enums = %v, want nil", err)
			case tc.want == "":
			case err == nil:
				t.Fatalf("Enums = nil, want %q", tc.want)
			case errs.CodeOf(err) != errs.ConfigInvalid:
				t.Errorf("code %s, want CONFIG_INVALID", errs.CodeOf(err))
			case !strings.Contains(err.Error(), "the spec: "+tc.want) || !strings.Contains(err.Error(), "newer version"):
				t.Errorf("Enums = %v, want it to name %q and a newer version", err, tc.want)
			}
		})
	}
}

func TestRequires(t *testing.T) {
	if err := Requires("the work", nil); err != nil {
		t.Errorf("Requires(nil) = %v", err)
	}
	err := Requires("the work", []string{"x", "y", "x"})
	if errs.CodeOf(err) != errs.ConfigInvalid || errs.CodeOf(err).Retryable() {
		t.Fatalf("Requires = %v, want CONFIG_INVALID, not retried", err)
	}
	if want := `the work requires "x", "y", which this release doesn't know`; !strings.Contains(err.Error(), want) {
		t.Errorf("Requires = %v, want %q", err, want)
	}
	if err := requires("the work", []string{"x"}, []string{"x"}); err != nil {
		t.Errorf("requires with x implemented = %v", err)
	}
	if err := requires("the work", []string{"x", "y"}, []string{"x"}); err == nil || strings.Contains(err.Error(), `"x"`) {
		t.Errorf("requires with x implemented = %v, want it to name only y", err)
	}
}
