package api

import (
	"errors"
	"fmt"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
)

// errorDomain is the domain of the google.rpc.ErrorInfo every error but an
// internal one carries.
const errorDomain = "openetl.io"

// reasonCodes is the code each reason comes with.
var reasonCodes = map[apiv1.ErrorReason]connect.Code{
	apiv1.ErrorReason_INVALID_NAME:             connect.CodeInvalidArgument,
	apiv1.ErrorReason_INVALID_PAGE_TOKEN:       connect.CodeInvalidArgument,
	apiv1.ErrorReason_INVALID_FIELD:            connect.CodeInvalidArgument,
	apiv1.ErrorReason_INVALID_DOCUMENT:         connect.CodeInvalidArgument,
	apiv1.ErrorReason_REFERENCE_NOT_FOUND:      connect.CodeInvalidArgument,
	apiv1.ErrorReason_VERSION_EXISTS:           connect.CodeInvalidArgument,
	apiv1.ErrorReason_REPOSITORY_MISMATCH:      connect.CodeInvalidArgument,
	apiv1.ErrorReason_PASSWORD_REJECTED:        connect.CodeInvalidArgument,
	apiv1.ErrorReason_WRONG_PASSWORD:           connect.CodeInvalidArgument,
	apiv1.ErrorReason_CONNECTOR_CONFIG_INVALID: connect.CodeInvalidArgument,

	apiv1.ErrorReason_RESOURCE_IN_USE:              connect.CodeFailedPrecondition,
	apiv1.ErrorReason_LAST_OWNER:                   connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PIPELINE_PAUSED:              connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PIPELINE_CONTINUOUS:          connect.CodeFailedPrecondition,
	apiv1.ErrorReason_SYNC_RUNNING:                 connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PLAN_FAILED:                  connect.CodeFailedPrecondition,
	apiv1.ErrorReason_STREAM_NOT_PAUSABLE:          connect.CodeFailedPrecondition,
	apiv1.ErrorReason_INCIDENT_RESOLVED:            connect.CodeFailedPrecondition,
	apiv1.ErrorReason_WEBHOOK_DISABLED:             connect.CodeFailedPrecondition,
	apiv1.ErrorReason_HOLD_STATE_CONFLICT:          connect.CodeFailedPrecondition,
	apiv1.ErrorReason_RESET_NOT_SUPPORTED:          connect.CodeFailedPrecondition,
	apiv1.ErrorReason_SIZE_EXCEEDS_RUNNERS:         connect.CodeFailedPrecondition,
	apiv1.ErrorReason_SERVER_NOT_CONFIGURED:        connect.CodeFailedPrecondition,
	apiv1.ErrorReason_CONNECTOR_FAILED:             connect.CodeFailedPrecondition,
	apiv1.ErrorReason_FILE_UNREADABLE:              connect.CodeFailedPrecondition,
	apiv1.ErrorReason_FETCH_CREDENTIAL_UNAVAILABLE: connect.CodeFailedPrecondition,
	apiv1.ErrorReason_SIGN_IN_OFF:                  connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PASSWORD_LINK_INVALID:        connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PASSWORD_UNAVAILABLE:         connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PASSWORD_LOCKED:              connect.CodeFailedPrecondition,
	apiv1.ErrorReason_PASSWORD_CHANGED:             connect.CodeFailedPrecondition,

	apiv1.ErrorReason_RESOURCE_NOT_FOUND: connect.CodeNotFound,
	apiv1.ErrorReason_RESOURCE_EXISTS:    connect.CodeAlreadyExists,
	apiv1.ErrorReason_ETAG_MISMATCH:      connect.CodeAborted,
	apiv1.ErrorReason_CONCURRENT_CHANGE:  connect.CodeAborted,

	apiv1.ErrorReason_NO_RUNNER:                 connect.CodeUnavailable,
	apiv1.ErrorReason_CONNECTOR_UNAVAILABLE:     connect.CodeUnavailable,
	apiv1.ErrorReason_DATA_PLANE_UNAVAILABLE:    connect.CodeUnavailable,
	apiv1.ErrorReason_ORCHESTRATION_UNAVAILABLE: connect.CodeUnavailable,
	apiv1.ErrorReason_AUDIT_UNAVAILABLE:         connect.CodeUnavailable,
	apiv1.ErrorReason_REGISTRY_UNAVAILABLE:      connect.CodeUnavailable,

	apiv1.ErrorReason_DATA_PLANE_TIMEOUT:   connect.CodeDeadlineExceeded,
	apiv1.ErrorReason_SIGN_IN_RATE_LIMITED: connect.CodeResourceExhausted,

	apiv1.ErrorReason_MISSING_PERMISSION:    connect.CodePermissionDenied,
	apiv1.ErrorReason_PROCEDURE_NOT_ALLOWED: connect.CodePermissionDenied,
	apiv1.ErrorReason_WRONG_DATA_PLANE:      connect.CodePermissionDenied,
	apiv1.ErrorReason_ORIGIN_REFUSED:        connect.CodePermissionDenied,

	apiv1.ErrorReason_CREDENTIAL_MISSING: connect.CodeUnauthenticated,
	apiv1.ErrorReason_CREDENTIAL_INVALID: connect.CodeUnauthenticated,
	apiv1.ErrorReason_SIGN_IN_FAILED:     connect.CodeUnauthenticated,

	apiv1.ErrorReason_CANCELED: connect.CodeCanceled,
}

// apiError is err with reason, as a google.rpc.ErrorInfo with metadata, and
// the code the reason comes with. Every error the API returns, but an
// internal one, is made here: TestErrorsHaveReasons keeps it so.
func apiError(reason apiv1.ErrorReason, metadata map[string]string, err error) *connect.Error {
	code, ok := reasonCodes[reason]
	if !ok {
		code = connect.CodeInternal
	}
	e := connect.NewError(code, err)
	if d, derr := connect.NewErrorDetail(&errdetails.ErrorInfo{Reason: reason.String(), Domain: errorDomain, Metadata: metadata}); derr == nil {
		e.AddDetail(d)
	}
	return e
}

// fail is an error with reason, and the message fmt.Errorf makes.
func fail(reason apiv1.ErrorReason, format string, args ...any) error {
	return apiError(reason, nil, fmt.Errorf(format, args...))
}

// invalid is an error with reason INVALID_FIELD.
func invalid(format string, args ...any) error {
	return apiError(apiv1.ErrorReason_INVALID_FIELD, nil, fmt.Errorf(format, args...))
}

// notFound is an error with reason RESOURCE_NOT_FOUND.
func notFound(format string, args ...any) error {
	return apiError(apiv1.ErrorReason_RESOURCE_NOT_FOUND, nil, fmt.Errorf(format, args...))
}

func badPageToken() error {
	return apiError(apiv1.ErrorReason_INVALID_PAGE_TOKEN, nil, errors.New("bad page_token"))
}

// internalError is what a caller learns of an error the server logs.
func internalError() error {
	return connect.NewError(connect.CodeInternal, errors.New("internal error"))
}

// prefixed is err, a Connect error, with prefix and ": " before its message,
// and its code and details kept.
func prefixed(prefix string, err error) error {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	out := connect.NewError(ce.Code(), fmt.Errorf("%s: %s", prefix, ce.Message()))
	for _, d := range ce.Details() {
		out.AddDetail(d)
	}
	return out
}
