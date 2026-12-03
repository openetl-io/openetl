// Package attempt is the attempt protocol (openetl.attempt.v1) between the
// runner that coordinates an attempt and the attempt's workers, each a
// runner in a pod of its own. It carries the protocol's messages and keeps
// its rules: who may join, the order of barriers, shares, positions and
// commits, one share per worker for an epoch, heartbeats, and that anything
// lost, late or out of the protocol fails the whole attempt. What the
// messages say, an assignment's layout or a share's content, is its
// callers'.
package attempt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	attemptv1 "github.com/openetl-io/openetl/gen/openetl/attempt/v1"
	"github.com/openetl-io/openetl/internal/platform/errs"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

// ErrRefused: the coordinator refused the worker, which is of another
// attempt or generation, or the runner doesn't coordinate its attempt.
var ErrRefused = errors.New("attempt: refused")

// ErrLost: the other end went quiet for longer than the heartbeat timeout,
// or its call broke.
var ErrLost = errors.New("attempt: lost")

// ErrProtocol: the other end sent something the protocol doesn't allow
// there.
var ErrProtocol = errors.New("attempt: out of the protocol")

// ErrAborted: the coordinator ended the attempt because it failed.
var ErrAborted = errors.New("attempt: the coordinator ended the attempt")

// ErrOver: the attempt ended, so there's nothing more to send or wait for.
var ErrOver = errors.New("attempt: over")

const (
	DefaultHeartbeat   = 2 * time.Second
	DefaultTimeout     = 10 * time.Second
	DefaultJoinTimeout = 5 * time.Minute
	// Another worker's own failure follows its engine's at once, and a
	// call breaks at once when its pod is gone.
	DefaultPeerLostGrace = 5 * time.Second
)

// PeerLost is a worker's failure that says only that its engine lost
// another worker's engine, whose own failure, or loss, says why: the
// coordinator prefers that one, if it comes within a moment.
type PeerLost struct{ Err error }

func (e *PeerLost) Error() string { return e.Err.Error() }

func (e *PeerLost) Unwrap() error { return e.Err }

// Options are the protocol's timings, and where a coordinator logs. Zero
// fields take the defaults. Both ends of an attempt run one image, so they
// share them.
type Options struct {
	// How often each end sends a heartbeat.
	Heartbeat time.Duration
	// How long each end waits to hear from the other before taking it as
	// lost.
	Timeout time.Duration
	// How long a coordinator's workers have to join once it's opened. A
	// worker waits this long and Timeout more for its assignment.
	JoinTimeout time.Duration
	// How long a worker's PeerLost failure waits for another worker's
	// failure or loss, which says why, before it fails the attempt.
	PeerLostGrace time.Duration
	// Where a coordinator logs the release each worker joins with. Nil:
	// nowhere.
	Logger *slog.Logger
}

func (o Options) peerLostGrace() time.Duration {
	if o.PeerLostGrace > 0 {
		return o.PeerLostGrace
	}
	return DefaultPeerLostGrace
}

func (o Options) heartbeat() time.Duration {
	if o.Heartbeat > 0 {
		return o.Heartbeat
	}
	return DefaultHeartbeat
}

func (o Options) timeout() time.Duration {
	if o.Timeout > 0 {
		return o.Timeout
	}
	return DefaultTimeout
}

func (o Options) joinTimeout() time.Duration {
	if o.JoinTimeout > 0 {
		return o.JoinTimeout
	}
	return DefaultJoinTimeout
}

// Attempt is an attempt as its coordinator serves it.
type Attempt struct {
	ID         string
	Generation uint64
	// How many workers it launched, which join as 0 up to Workers-1.
	Workers int
	// The secret its workers present, such as crypto/rand.Text's.
	Token string
}

// Coordinator is the coordinating runner's side of one attempt. Its methods
// may be called from any goroutine. Once the attempt fails, every method
// returns why, and every worker is told to stop.
type Coordinator interface {
	// Assign waits for every worker to join, then sends each the
	// assignment, its workers set to the addresses they joined with.
	Assign(ctx context.Context, a *attemptv1.Assignment) error
	// Barrier asks every worker to place barrier n: the assignment's first
	// epoch, then each next one. maxBytes is each worker's byte threshold
	// from then on; 0 leaves it.
	Barrier(n, maxBytes uint64) error
	// Shares waits for every worker's share of epoch n, the one after the
	// last it returned, and returns them by worker.
	Shares(ctx context.Context, n uint64) ([]*attemptv1.Share, error)
	// Acknowledge sends every worker a committed record's positions, which
	// are all a worker acknowledges to its sources. They go in the order of
	// their records, the restored one's or those of epochs Shares returned,
	// once every commit asked for up to them has succeeded.
	Acknowledge(p *attemptv1.Positions) error
	// Commit asks a worker to commit what a written record names, waiting
	// for the worker to join, and then for its answer, whose error says if
	// the commit failed. The record is of an epoch Shares returned, or, to
	// settle the restored one, of an earlier generation, which may be asked
	// before the assignment. Any worker may be asked for any of the record's
	// committables, whichever worker staged them. A request is idempotent:
	// asking again, as after a failed answer or a ctx that ended, sends it
	// again.
	Commit(ctx context.Context, worker int, c *attemptv1.Commit) (*protocolv1.WriteCommitted, error)
	// Call asks a worker for what needs a connector, waiting for it to join
	// and then for its answer, whose error says if the call failed. Before
	// the assignment too. Its ID is Call's to set.
	Call(ctx context.Context, worker int, c *attemptv1.Call) (*attemptv1.Answer, error)
	// Inbox has the workers' signals and schema proposals, each worker's in
	// the order it sent them.
	Inbox() <-chan From
	// Schema sends a stream's schema to a worker, or with worker -1 to
	// every worker, after the assignment.
	Schema(worker int, s *attemptv1.StreamSchema) error
	// Done is closed once the attempt is over: it failed, or End ended it.
	Done() <-chan struct{}
	// Err is why the attempt failed; nil while it runs, or once End ended
	// it without a cause.
	Err() error
	// End ends the attempt, unless it's over, with cause nil when it
	// finished. It tells every worker, waits until they've closed their
	// calls or ctx is done, and stops serving the attempt.
	End(ctx context.Context, cause error) error
}

// Worker is a worker's side of its attempt, from Join. Its methods may be
// called from any goroutine.
type Worker interface {
	// Requests are the coordinator's assignment, barriers, positions,
	// commits, calls and schemas, in the order it sent them. It's closed
	// once Done is. A
	// commit comes here once: asked again, it waits for the answer it's
	// waiting for, or the worker's side answers it as committed itself,
	// once Committed has or once positions have covered its epoch.
	Requests() <-chan *attemptv1.AttendResponse
	// Share sends the worker's share of the next epoch, once its barrier
	// was requested, the worker's lanes have passed it, and its snapshot
	// files and staging are durable. It holds a committable for each of the
	// worker's writer lanes.
	Share(s *attemptv1.Share) error
	// Committed answers a commit from Requests once it has happened, or
	// failed, naming its epoch and writer lanes.
	Committed(c *attemptv1.Committed) error
	// Answer answers a call from Requests, once.
	Answer(a *attemptv1.Answer) error
	// Signal tells the coordinator what the worker's read did since a
	// barrier, after the assignment.
	Signal(s *attemptv1.Signal) error
	// Propose offers a change to a stream's schema, after the assignment.
	// The coordinator's schemas come in Requests.
	Propose(p *attemptv1.SchemaProposal) error
	// Report tells the coordinator what the worker has used and moved so
	// far, after the assignment.
	Report(u *attemptv1.Usage) error
	// Fail tells the coordinator the worker failed, which fails the
	// attempt, and ends the worker's part in it.
	Fail(err error)
	// LostPeer tells the coordinator, as Fail does, that the worker's
	// engine lost another worker's, err a PeerLost, and leaves the part to
	// the coordinator's End, which says how this worker's part ended.
	// Engines stop once the attempt finishes, so an End without an error
	// ends the part with Err nil: the other engine stopped with it. An End
	// with an error ends it with err, also when the attempt finished and
	// the coordinator took this worker's loss before that; so does the
	// coordinator's loss.
	LostPeer(err error)
	// Done is closed once the worker's part in the attempt is over.
	Done() <-chan struct{}
	// Err is why: nil once the coordinator ended the attempt as finished,
	// but for a worker whose PeerLost the coordinator took before that,
	// which the PeerLost ends.
	Err() error
	// Close ends the worker's part, as Fail does if it isn't over, and
	// waits for its call to end.
	Close() error
}

// From is a worker's signal, schema proposal or usage; one is set.
type From struct {
	Worker   int
	Signal   *attemptv1.Signal
	Proposal *attemptv1.SchemaProposal
	Usage    *attemptv1.Usage
}

// Target is where a worker joins, and what as, from its pod's spec.
type Target struct {
	// The coordinating runner's attempt server, as host:port, and its
	// certificate, PEM-encoded, which is all the worker trusts there.
	Address     string
	Certificate []byte
	// Replaces Certificate: how the worker verifies the coordinator, and
	// any certificate it shows itself.
	TLS   *tls.Config
	Token string

	Attempt    string
	Generation uint64
	Worker     int
	// Where other workers' engines reach this worker's, as host:port;
	// empty: nowhere.
	Exchange string
	// Where this worker's engine listens for theirs, as host:port; empty:
	// Exchange.
	Listen string
	// Holds Listen's port, as ExchangeAddresses took it, until the
	// worker's engine is about to bind it; nil: nothing holds it.
	Held io.Closer
	// The worker's release, which its join carries.
	Release string
}

func lost(who string, cause error) error {
	return errs.Wrap(errs.Transient, fmt.Errorf("%w: %s: %w", ErrLost, who, cause), "")
}

func outOfProtocol(format string, args ...any) error {
	return errs.Wrap(errs.Internal, fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...)), "")
}

func refused(reason string) error {
	return errs.Wrap(errs.Fenced, fmt.Errorf("%w: %s", ErrRefused, reason), "")
}

// reported is an error the other end sent.
func reported(p *protocolv1.Error) error {
	if cause := errs.FromProto(p); cause != nil {
		return cause
	}
	return errs.New(errs.Internal, "no reason given")
}

// classedAs is err, which wraps cause, with cause's code.
func classedAs(cause, err error) error {
	return &errs.Error{Code: errs.CodeOf(cause), Err: err, RetryAfter: errs.RetryAfterOf(cause)}
}

func epochOf(gen, n uint64) *protocolv1.Epoch { return &protocolv1.Epoch{Generation: gen, N: n} }
