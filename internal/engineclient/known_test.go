package engineclient

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"

	enginev1 "github.com/openetl-io/openetl/gen/openetl/engine/v1"
	"github.com/openetl-io/openetl/internal/platform/errs"
)

// events is an Events stream that gives these, then ends.
type events struct {
	grpc.ClientStream
	resps []*enginev1.EventsResponse
}

func (e *events) Recv() (*enginev1.EventsResponse, error) {
	if len(e.resps) == 0 {
		return nil, io.EOF
	}
	r := e.resps[0]
	e.resps = e.resps[1:]
	return r, nil
}

func TestEventsTheRunnerDoesntKnowFailTheJob(t *testing.T) {
	ready := &enginev1.EpochReady{Holds: map[string]*enginev1.StreamHolds{"s": {Holding: []*enginev1.ColumnHold{{Column: "c", Cause: &enginev1.HoldCause{Kind: 999}}}}}}
	for _, tc := range []struct {
		name string
		resp *enginev1.EventsResponse
		want string
	}{
		{"an enum number", &enginev1.EventsResponse{Event: &enginev1.EventsResponse_EpochReady{EpochReady: ready}}, "epoch_ready.holds[s].holding[0].cause.kind is 999"},
		{"a oneof's case", &enginev1.EventsResponse{}, "an event this runner doesn't know"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			took := false
			res := consumeEvents(&events{resps: []*enginev1.EventsResponse{tc.resp}}, slog.New(slog.DiscardHandler), func(*enginev1.EpochReady) error {
				took = true
				return nil
			}, newJobCounters("o", "p", nil))
			if took {
				t.Error("the runner took the epoch")
			}
			if errs.CodeOf(res.err) != errs.ConfigInvalid || !strings.Contains(res.err.Error(), tc.want) || !strings.Contains(res.err.Error(), "newer version") {
				t.Errorf("err = %v, want CONFIG_INVALID naming %q", res.err, tc.want)
			}
		})
	}
}
