// Package events records platform events in the outbox, in the transaction
// that changes what they report, for the notifier to deliver to webhooks.
package events

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/openetl-io/openetl/internal/store/db"
)

//go:embed event.schema.json
var payloadSchema []byte

// PayloadSchema returns the JSON Schema of a Payload.
func PayloadSchema() []byte { return bytes.Clone(payloadSchema) }

const (
	SyncStarted     = "sync.started"
	SyncSucceeded   = "sync.succeeded"
	SyncFailed      = "sync.failed"
	SyncStopped     = "sync.stopped"
	PipelineCreated = "pipeline.created"
	PipelineUpdated = "pipeline.updated"
	PipelineDeleted = "pipeline.deleted"
	// Teardown of a deleted pipeline's connector or Flink cluster was given
	// up on, so what it would have removed is left behind.
	PipelineTeardownFailed = "pipeline.teardown_failed"
	PipelinePaused         = "pipeline.paused"
	PipelineResumed        = "pipeline.resumed"
	PipelineLagging        = "pipeline.lagging"
	PipelineRecovered      = "pipeline.recovered"
	PipelineRescaled       = "pipeline.rescaled"
	// Heal set one of its overrides, or someone removed one.
	PipelineOverridden = "pipeline.overridden"
	StreamPaused       = "stream.paused"
	StreamResumed      = "stream.resumed"
	// A committed epoch quarantined some of a stream's rows.
	StreamQuarantined = "stream.quarantined"
	PipelineReset     = "pipeline.reset"
	SchemaChanged     = "schema.changed"
	SchemaBlocked     = "schema.blocked"
	IncidentOpened    = "incident.opened"
	IncidentEscalated = "incident.escalated"
	IncidentResolved  = "incident.resolved"
	WebhookTest       = "webhook.test"
)

// Types is every event type there is.
var Types = []string{
	SyncStarted, SyncSucceeded, SyncFailed, SyncStopped,
	PipelineCreated, PipelineUpdated, PipelineDeleted, PipelineTeardownFailed, PipelinePaused, PipelineResumed, PipelineLagging, PipelineRecovered,
	PipelineRescaled, PipelineOverridden, StreamPaused, StreamResumed, StreamQuarantined, PipelineReset,
	SchemaChanged, SchemaBlocked,
	IncidentOpened, IncidentEscalated, IncidentResolved,
	WebhookTest,
}

// Event is one event to record. Data is its payload's data, which becomes
// JSON.
type Event struct {
	Workspace uuid.UUID
	Type      string
	// The pipeline's name, for webhooks' pipeline filters; empty for the
	// workspace's own events.
	Pipeline string
	Data     any
	// Set: the event is recorded once, however often it's recorded with the
	// same key.
	Key string
	// Set: only this webhook gets it.
	Webhook *uuid.UUID
}

// Record writes e to the outbox in q's transaction, and returns its ID.
func Record(ctx context.Context, q *db.Queries, org uuid.UUID, e Event) (uuid.UUID, error) {
	if !slices.Contains(Types, e.Type) {
		return uuid.Nil, fmt.Errorf("events: unknown type %q", e.Type)
	}
	data, err := json.Marshal(e.Data)
	if err != nil {
		return uuid.Nil, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, err
	}
	arg := db.InsertEventParams{OrgID: org, ID: id, WorkspaceID: e.Workspace, Type: e.Type, Data: data, WebhookID: e.Webhook}
	if e.Pipeline != "" {
		arg.Pipeline = &e.Pipeline
	}
	if e.Key != "" {
		arg.Key = &e.Key
	}
	return id, q.InsertEvent(ctx, arg)
}

// CheckPattern checks that p is an event type, or a glob (path.Match's
// syntax) that matches one.
func CheckPattern(p string) error {
	if _, err := path.Match(p, ""); err != nil {
		return fmt.Errorf("%q isn't a valid pattern", p)
	}
	for _, t := range Types {
		if ok, _ := path.Match(p, t); ok {
			return nil
		}
	}
	return fmt.Errorf("%q matches no event type; they are %s", p, strings.Join(Types, ", "))
}

// Matches reports whether typ matches any of the patterns.
func Matches(patterns []string, typ string) bool {
	for _, p := range patterns {
		if ok, _ := path.Match(p, typ); ok {
			return true
		}
	}
	return false
}

// Payload is a delivery's body, as Standard Webhooks lays it out, with the
// event's ID, which webhook-id carries too.
type Payload struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

// The data of each kind of event, in the dialect event.schema.json's page
// describes: fields in lowerCamelCase, left out when empty unless required;
// API resource names; times in RFC 3339, in fields whose names end in Time;
// durations as numbers of seconds, in fields whose names end in Seconds;
// counts as JSON numbers; values from a fixed list in lowercase snake_case,
// and taxonomy codes as the taxonomy writes them, such as SCHEMA_DRIFT.

// Sync is a sync's or a continuous pipeline's run's.
type Sync struct {
	Pipeline   string     `json:"pipeline"`
	Sync       string     `json:"sync"`
	Version    string     `json:"version"`
	Continuous bool       `json:"continuous"`
	StartTime  time.Time  `json:"startTime"`
	EndTime    *time.Time `json:"endTime,omitempty"`
	Error      string     `json:"error,omitempty"`
	// The error's code, such as SCHEMA_DRIFT.
	Code string `json:"code,omitempty"`
}

type Pipeline struct {
	Pipeline        string `json:"pipeline"`
	Version         string `json:"version,omitempty"`
	PreviousVersion string `json:"previousVersion,omitempty"`
	// Where the version came from, such as cli:shop.yaml#3.
	Provenance string `json:"provenance,omitempty"`
	// The incident a playbook paused it, or overrode its spec, for.
	Incident string `json:"incident,omitempty"`
	// A stream paused or resumed on its own.
	Stream string `json:"stream,omitempty"`
	// In a teardown's failure, the source, destination or Flink cluster it
	// was for, and what it last failed with.
	Connector string `json:"connector,omitempty"`
	Error     string `json:"error,omitempty"`
	// An override's spec field, and its value; nil once it's removed.
	Field string          `json:"field,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
	// The streams a reset reads again; empty for every stream.
	Streams []string `json:"streams,omitempty"`
}

// Lag is a continuous pipeline's read falling behind, or catching up.
type Lag struct {
	Pipeline         string    `json:"pipeline"`
	Sync             string    `json:"sync"`
	LagSeconds       float64   `json:"lagSeconds"`
	ThresholdSeconds float64   `json:"thresholdSeconds"`
	SinceTime        time.Time `json:"sinceTime"`
	// The stream furthest behind; empty for the whole read.
	Stream string `json:"stream,omitempty"`
}

// Rescale is a pipeline's jobs rescaled, through the API or by the job loop.
// A running job stops at a checkpoint and starts again at the new size.
type Rescale struct {
	Pipeline string `json:"pipeline"`
	Version  string `json:"version"`
	// api or autoscaler.
	By string `json:"by"`
	// The API's size; nil when it gives the spec back its say.
	Size *JobSize `json:"size,omitempty"`
	// The job loop's lanes, and those of the job it rescales.
	Lanes     int `json:"lanes,omitempty"`
	FromLanes int `json:"fromLanes,omitempty"`
}

// JobSize is the CPU and memory a job gets, as the API's JobSize has them.
type JobSize struct {
	// xs, s, m, l or xl, when the size is one; empty otherwise.
	Preset      string `json:"preset,omitempty"`
	CPUMillis   int64  `json:"cpuMillis"`
	MemoryBytes int64  `json:"memoryBytes"`
}

// Quarantine is what a committed epoch quarantined of one stream, or of one
// of a transform's outputs: its files, never their rows' values.
type Quarantine struct {
	Pipeline string `json:"pipeline"`
	Sync     string `json:"sync,omitempty"`
	Stream   string `json:"stream"`
	// The stream is one of a transform's outputs.
	Output     bool             `json:"output,omitempty"`
	Generation uint64           `json:"generation"`
	Epoch      uint64           `json:"epoch"`
	Rows       uint64           `json:"rows"`
	Files      []QuarantineFile `json:"files"`
}

type QuarantineFile struct {
	// Below the pipeline's _quarantine directory.
	Path   string            `json:"path"`
	URL    string            `json:"url"`
	Rows   uint64            `json:"rows"`
	Causes []QuarantineCause `json:"causes"`
}

type QuarantineCause struct {
	Code    string `json:"code"`
	Column  string `json:"column,omitempty"`
	NotHeld string `json:"notHeld,omitempty"`
	Rows    uint64 `json:"rows"`
}

type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

// Schema is a stream's new schema, and how it differs from the one before.
type Schema struct {
	Pipeline string `json:"pipeline"`
	Stream   string `json:"stream"`
	// The stream is one of a transform's outputs.
	Output  bool     `json:"output,omitempty"`
	Version int32    `json:"version"`
	Table   string   `json:"table"`
	Columns []Column `json:"columns"`
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Changed []string `json:"changed,omitempty"`
}

// Incident is an incident opened, escalated or resolved.
type Incident struct {
	Incident string `json:"incident"`
	Pipeline string `json:"pipeline"`
	Stream   string `json:"stream,omitempty"`
	// Such as auth or crash_loop.
	Class string `json:"class"`
	// The error's taxonomy code, if it came from one.
	Code        string            `json:"code,omitempty"`
	Severity    string            `json:"severity"`
	Summary     string            `json:"summary"`
	Message     string            `json:"message"`
	NextSteps   string            `json:"nextSteps,omitempty"`
	Fingerprint string            `json:"fingerprint"`
	Occurrences int32             `json:"occurrences"`
	Details     map[string]string `json:"details,omitempty"`
	Sync        string            `json:"sync,omitempty"`
	FirstSeen   time.Time         `json:"firstSeenTime"`
	LastSeen    time.Time         `json:"lastSeenTime"`
	Resolved    *time.Time        `json:"resolveTime,omitempty"`
	Resolution  string            `json:"resolution,omitempty"`
}

type Test struct {
	Webhook string `json:"webhook"`
}
