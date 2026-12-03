// Package errs is the error taxonomy. Its codes mirror
// openetl.connector.v1.ErrorCode.
package errs

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

type Code int32

const (
	Unspecified            = Code(protocolv1.ErrorCode_ERROR_CODE_UNSPECIFIED)
	Transient              = Code(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT)
	RateLimited            = Code(protocolv1.ErrorCode_ERROR_CODE_RATE_LIMITED)
	AuthExpired            = Code(protocolv1.ErrorCode_ERROR_CODE_AUTH_EXPIRED)
	AuthInvalid            = Code(protocolv1.ErrorCode_ERROR_CODE_AUTH_INVALID)
	PermissionDenied       = Code(protocolv1.ErrorCode_ERROR_CODE_PERMISSION_DENIED)
	ConfigInvalid          = Code(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID)
	SchemaDrift            = Code(protocolv1.ErrorCode_ERROR_CODE_SCHEMA_DRIFT)
	ContractChanged        = Code(protocolv1.ErrorCode_ERROR_CODE_CONTRACT_CHANGED)
	DataInvalid            = Code(protocolv1.ErrorCode_ERROR_CODE_DATA_INVALID)
	DestinationUnavailable = Code(protocolv1.ErrorCode_ERROR_CODE_DESTINATION_UNAVAILABLE)
	DestinationQuota       = Code(protocolv1.ErrorCode_ERROR_CODE_DESTINATION_QUOTA)
	ResourceExhausted      = Code(protocolv1.ErrorCode_ERROR_CODE_RESOURCE_EXHAUSTED)
	Internal               = Code(protocolv1.ErrorCode_ERROR_CODE_INTERNAL)
	Fenced                 = Code(protocolv1.ErrorCode_ERROR_CODE_FENCED)
	Draining               = Code(protocolv1.ErrorCode_ERROR_CODE_DRAINING)
	PositionLost           = Code(protocolv1.ErrorCode_ERROR_CODE_POSITION_LOST)
	CheckpointCorrupt      = Code(protocolv1.ErrorCode_ERROR_CODE_CHECKPOINT_CORRUPT)
	NewerVersion           = Code(protocolv1.ErrorCode_ERROR_CODE_NEWER_VERSION)
)

// SCHEMA_DRIFT comes only from a schema policy pausing a stream, which no
// retry changes until approvals exist. NEWER_VERSION is retried: the retry
// may land on a runner of the version that wrote the checkpoint, as during
// a rolling upgrade. DATA_INVALID is retried: some pass on
// a retry, such as the engine's batch failures whose rows pass one at a
// time, or a staging file that failed to write on the runner's own disk, and
// a retry picks up a fix made outside OpenETL, such as a raised limit or a
// replaced file. A continuous pipeline stops retrying one that keeps failing
// (Recurs).
var retryable = map[Code]bool{
	Transient:              true,
	RateLimited:            true,
	AuthExpired:            true,
	AuthInvalid:            false,
	PermissionDenied:       false,
	ConfigInvalid:          false,
	SchemaDrift:            false,
	ContractChanged:        false,
	DataInvalid:            true,
	DestinationUnavailable: true,
	DestinationQuota:       false,
	ResourceExhausted:      true,
	Internal:               true,
	Fenced:                 false,
	Draining:               true,
	PositionLost:           false,
	CheckpointCorrupt:      false,
	NewerVersion:           true,
}

// Retryable reports whether an attempt that failed with c is retried.
func (c Code) Retryable() bool { return retryable[c] }

// recurs are the codes of failures that last as long as something outside
// the job does, such as an outage, a rate limit, expiring credentials, a
// runner that drains, an attempt that started late or a runner older than
// the checkpoint's writer, and pass once it ends.
// Any other code, DATA_INVALID and INTERNAL among them and any code added
// later, can mean a failure that a retry repeats unchanged.
var recurs = map[Code]bool{
	Transient:              true,
	RateLimited:            true,
	AuthExpired:            true,
	DestinationUnavailable: true,
	ResourceExhausted:      true,
	Draining:               true,
	Fenced:                 true,
	NewerVersion:           true,
}

// Recurs reports whether a continuous pipeline's job that keeps failing with
// c is retried for as long as it fails. A job that keeps failing with
// another code that is retried stops being retried after a number of
// failures in a row.
func (c Code) Recurs() bool { return recurs[c] }

// Named is the code named name, such as "RATE_LIMITED"; Unspecified if no
// code has that name.
func Named(name string) Code {
	return Code(protocolv1.ErrorCode_value["ERROR_CODE_"+name])
}

// NonRetryable returns the names of the codes that aren't retried, sorted.
func NonRetryable() []string {
	var names []string
	// Sorted below, so workflows can call it.
	//workflowcheck:ignore
	for c, r := range retryable {
		if !r {
			names = append(names, c.String())
		}
	}
	slices.Sort(names)
	return names
}

// String returns the name without the enum prefix, such as "RATE_LIMITED".
func (c Code) String() string {
	name, ok := protocolv1.ErrorCode_name[int32(c)]
	if !ok {
		return fmt.Sprintf("Code(%d)", int32(c))
	}
	return name[len("ERROR_CODE_"):]
}

type Error struct {
	Code Code
	// No secrets or record contents.
	Msg        string
	RetryAfter time.Duration
	Err        error
}

func (e *Error) Error() string { return e.Code.String() + ": " + e.text() }

func (e *Error) text() string {
	switch {
	case e.Err == nil:
		return e.Msg
	case e.Msg == "":
		return e.Err.Error()
	default:
		return e.Msg + ": " + e.Err.Error()
	}
}

func (e *Error) Unwrap() error { return e.Err }

// ErrorCode is e's code as the connector protocol has it, which check.Classify
// reads.
func (e *Error) ErrorCode() protocolv1.ErrorCode { return protocolv1.ErrorCode(e.Code) }

func New(c Code, format string, args ...any) error {
	return &Error{Code: c, Msg: fmt.Sprintf(format, args...)}
}

// Wrap classifies err as c. It returns nil if err is nil.
func Wrap(c Code, err error, msg string) error {
	if err == nil {
		return nil
	}
	return &Error{Code: c, Msg: msg, Err: err}
}

// coded is how connectors classify errors (sdk.WithCode).
type coded interface {
	error
	ErrorCode() protocolv1.ErrorCode
}

// CodeOf returns the code of the first *Error in err's chain, or else of the
// first error a connector classified: Internal if there is none, Unspecified
// if err is nil.
func CodeOf(err error) Code {
	if err == nil {
		return Unspecified
	}
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Code
	}
	if e, ok := errors.AsType[coded](err); ok {
		return Code(e.ErrorCode())
	}
	return Internal
}

func ToProto(err error) *protocolv1.Error {
	if err == nil {
		return nil
	}
	p := &protocolv1.Error{Code: protocolv1.ErrorCode(CodeOf(err)), Message: err.Error()}
	// The code has its own field, so a message that is only an *Error's
	// leaves it out; a wrapper's text keeps it.
	if e, ok := errors.AsType[*Error](err); ok && p.Message == e.Error() {
		p.Message = e.text()
	}
	if d := RetryAfterOf(err); d > 0 {
		p.RetryAfter = durationpb.New(d)
	}
	return p
}

// RetryAfterOf returns how long err says to wait before retrying, from the
// first *Error in its chain or else the first error with a RetryAfter
// method, such as a host.StatusError.
func RetryAfterOf(err error) time.Duration {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.RetryAfter
	}
	if e, ok := errors.AsType[interface {
		error
		RetryAfter() time.Duration
	}](err); ok {
		return e.RetryAfter()
	}
	return 0
}

func FromProto(p *protocolv1.Error) error {
	if p == nil {
		return nil
	}
	return &Error{Code: Code(p.GetCode()), Msg: p.GetMessage(), RetryAfter: p.GetRetryAfter().AsDuration()}
}
