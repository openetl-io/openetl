package activities

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/gen/openetl/dataplane/v1/dataplanev1connect"
	"github.com/openetl-io/openetl/internal/platform/errs"
)

// newerSpecAPI serves a spec whose schema policy a newer release added.
type newerSpecAPI struct {
	dataplanev1connect.UnimplementedDataPlaneServiceHandler
}

func (newerSpecAPI) GetSyncSpec(context.Context, *connect.Request[dataplanev1.GetSyncSpecRequest]) (*connect.Response[dataplanev1.GetSyncSpecResponse], error) {
	return connect.NewResponse(&dataplanev1.GetSyncSpecResponse{OrgId: "org", Pipeline: &apiv1.PipelineSpec{SchemaPolicy: 999}}), nil
}

func TestASpecWithAnEnumNumberTheRunnerDoesntKnowFails(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle(dataplanev1connect.NewDataPlaneServiceHandler(newerSpecAPI{}))
	srv := httptest.NewServer(mux)
	defer srv.Close()
	client := dataplanev1connect.NewDataPlaneServiceClient(srv.Client(), srv.URL)
	_, err := syncSpec(t.Context(), client, "org", "p", "v", false)
	if errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "the sync spec: pipeline.schema_policy is 999") || !strings.Contains(err.Error(), "newer version") {
		t.Fatalf("syncSpec = %v, want CONFIG_INVALID naming pipeline.schema_policy", err)
	}
}
