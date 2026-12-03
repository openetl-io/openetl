package attempt

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"

	attemptv1 "github.com/openetl-io/openetl/gen/openetl/attempt/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	enginev1 "github.com/openetl-io/openetl/gen/openetl/engine/v1"
	"github.com/openetl-io/openetl/internal/platform/errs"
)

// newer is a hold cause's kind that a newer release could send.
const newer = enginev1.HoldCause_Kind(999)

// newerHolding is a column held for a newer release's cause.
func newerHolding() []*enginev1.ColumnHold {
	return []*enginev1.ColumnHold{{Column: "c", Cause: &enginev1.HoldCause{Kind: newer}}}
}

// failedNewer fails the test unless err is CONFIG_INVALID, says a newer
// version wrote what it names, and names what.
func failedNewer(t *testing.T, err error, what string) {
	t.Helper()
	if errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "newer version") || !strings.Contains(err.Error(), what) {
		t.Fatalf("err = %v, want CONFIG_INVALID naming %s, by a newer version", err, what)
	}
}

func TestAWorkerRefusesWhatItDoesntKnow(t *testing.T) {
	assignment := func(t *testing.T, r *rawCoordinator, a *attemptv1.Assignment) {
		t.Helper()
		if j := r.next(t).GetJoin(); j.GetRelease() != "9.9.9" {
			t.Fatalf("join: %v, want release 9.9.9", j)
		}
		a.Workers = []string{"w0:7720"}
		r.send(t, &attemptv1.AttendResponse{Message: &attemptv1.AttendResponse_Assignment{Assignment: a}})
	}
	tg := target(0)
	tg.Release = "9.9.9"
	t.Run("a requirement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := rawStart(t, tg, Options{})
			a := layout(1)
			a.Requires = []string{"x"}
			assignment(t, r, a)
			failure := r.next(t).GetFailure()
			if errs.CodeOf(errs.FromProto(failure)) != errs.ConfigInvalid || !strings.Contains(failure.GetMessage(), `"x"`) {
				t.Fatalf("the worker sent %v, want a CONFIG_INVALID failure naming x", failure)
			}
			within(t, w.Done(), time.Second, "the worker's end")
			failedNewer(t, w.Err(), `the assignment requires "x"`)
		})
	})
	t.Run("an enum number", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := rawStart(t, tg, Options{})
			assignment(t, r, layout(1))
			if request(t, w).GetAssignment() == nil {
				t.Fatal("no assignment")
			}
			r.send(t, &attemptv1.AttendResponse{Message: &attemptv1.AttendResponse_Schema{Schema: &attemptv1.StreamSchema{Stream: "events", Holding: newerHolding()}}})
			within(t, w.Done(), time.Second, "the worker's end")
			failedNewer(t, w.Err(), "schema.holding[0].cause.kind is 999")
		})
	})
}

func TestACoordinatorRefusesWhatItDoesntKnow(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  *attemptv1.AttendRequest
		want string
	}{
		{"an enum number", &attemptv1.AttendRequest{Message: &attemptv1.AttendRequest_SchemaProposal{SchemaProposal: &attemptv1.SchemaProposal{Stream: "events", Holding: newerHolding()}}},
			"worker 1's message: schema_proposal.holding[0].cause.kind is 999"},
		{"a oneof's case", &attemptv1.AttendRequest{}, "worker 1 sent an empty message"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := coordinatorFor(t, testAttemptOf(1), Options{})
				r := raw(t, c)
				r.join(t, target(0))
				r.send(t, tc.msg)
				within(t, c.Done(), time.Second, "the attempt's end")
				if !strings.Contains(c.Err().Error(), tc.want) {
					t.Fatalf("attempt: %v, want %q", c.Err(), tc.want)
				}
				if tc.name == "an enum number" {
					failedNewer(t, c.Err(), tc.want)
				}
			})
		})
	}
	t.Run("an answer's case", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := coordinatorFor(t, testAttemptOf(1), Options{})
			r := raw(t, c)
			r.join(t, target(0))
			answered := make(chan error, 1)
			go func() {
				_, err := c.Call(t.Context(), 0, &attemptv1.Call{Call: &attemptv1.Call_Settle{Settle: &attemptv1.Settle{}}})
				answered <- err
			}()
			call := r.next(t).GetCall()
			r.send(t, &attemptv1.AttendRequest{Message: &attemptv1.AttendRequest_Answer{Answer: &attemptv1.Answer{Id: call.GetId()}}})
			within(t, c.Done(), time.Second, "the attempt's end")
			if err := c.Err(); !strings.Contains(err.Error(), "with no answer it knows") {
				t.Fatalf("attempt: %v", err)
			}
			if err := <-answered; err == nil {
				t.Error("the call has an answer")
			}
		})
	})
}

// TestReceivedEnumsAreChecked fails when a message a runner receives carries
// an enum and isn't one whose receipt is checked with known.Enums: check it
// where it's received, then add it here.
func TestReceivedEnumsAreChecked(t *testing.T) {
	checked := map[protoreflect.FullName]string{
		"openetl.dataplane.v1.GetSyncSpecResponse": "internal/runner/activities syncSpec",
		"openetl.attempt.v1.AttendRequest":         "coordinator.handle",
		"openetl.attempt.v1.AttendResponse":        "worker.take",
		"openetl.engine.v1.EventsResponse":         "internal/engineclient consumeEvents",
		"openetl.engine.v1.SchemasResponse":        "internal/engineclient relaySchemas",
	}
	received := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	for _, s := range []protoreflect.ServiceDescriptor{
		dataplanev1.File_openetl_dataplane_v1_dataplane_proto.Services().ByName("DataPlaneService"),
		enginev1.File_openetl_engine_v1_engine_proto.Services().ByName("EngineService"),
		attemptv1.File_openetl_attempt_v1_attempt_proto.Services().ByName("AttemptService"),
	} {
		ms := s.Methods()
		for i := range ms.Len() {
			m := ms.Get(i)
			received[m.Output().FullName()] = m.Output()
			// Both ends of the attempt protocol are runners.
			if s.FullName() == "openetl.attempt.v1.AttemptService" {
				received[m.Input().FullName()] = m.Input()
			}
		}
	}
	for name, md := range received {
		if path := enumIn(md, string(md.Name()), map[protoreflect.FullName]bool{}); path != "" && checked[name] == "" {
			t.Errorf("%s carries an enum (%s), and its receipt isn't checked for numbers this release doesn't know", name, path)
		}
	}
}

// enumIn is the path of an enum field of md at any depth, but an error's
// code's and well-known types'; "" if it has none.
func enumIn(md protoreflect.MessageDescriptor, path string, seen map[protoreflect.FullName]bool) string {
	if seen[md.FullName()] || strings.HasPrefix(string(md.FullName()), "google.protobuf.") {
		return ""
	}
	seen[md.FullName()] = true
	fs := md.Fields()
	for i := range fs.Len() {
		f := fs.Get(i)
		p := path + "." + string(f.Name())
		if f.IsMap() {
			f = f.MapValue()
		}
		switch f.Kind() {
		case protoreflect.EnumKind:
			if f.Enum().FullName() != "openetl.connector.v1.ErrorCode" {
				return p
			}
		case protoreflect.MessageKind, protoreflect.GroupKind:
			if found := enumIn(f.Message(), p, seen); found != "" {
				return found
			}
		}
	}
	return ""
}
