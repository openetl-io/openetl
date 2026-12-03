// Package contract names the workflows, the steps they take and the work they
// send to data planes, and defines their payloads, so workflows and runners
// can share them without importing each other.
//
// Workflow histories, the database and runners of other releases keep and
// read the payloads as JSON, so each field names its key in a tag, which a
// Go rename leaves as it is; testdata/wire pins the keys and the names.
package contract

import (
	"encoding/json"
	"time"

	"github.com/openetl-io/openetl/internal/platform/resources"
	"github.com/openetl-io/openetl/internal/sqlplan"
)

const (
	SyncWorkflow             = "SyncWorkflow"
	StreamSupervisorWorkflow = "StreamSupervisorWorkflow"
	ConnectorOpWorkflow      = "ConnectorOpWorkflow"
	RetentionWorkflow        = "RetentionWorkflow"
	CatalogRefreshWorkflow   = "CatalogRefreshWorkflow"
	ReadLogsWorkflow         = "ReadLogsWorkflow"
	RetentionProbeWorkflow   = "RetentionProbeWorkflow"
	PlanSQLWorkflow          = "PlanSQLWorkflow"

	// Steps on the control plane.
	StartSync            = "StartSync"
	FinishSync           = "FinishSync"
	GetStreamState       = "GetStreamState"
	StartRun             = "StartRun"
	EnqueueWork          = "EnqueueWork"
	GetWork              = "GetWork"
	CancelWork           = "CancelWork"
	DropMirrorPartitions = "DropMirrorPartitions"
	AuditPartitions      = "AuditPartitions"

	// Work on a runner.
	RunSyncAttempt      = "RunSyncAttempt"
	RunStreamJob        = "RunStreamJob"
	RunDbt              = "RunDbt"
	RunSpark            = "RunSpark"
	CheckConnector      = "CheckConnector"
	PreflightPipeline   = "PreflightPipeline"
	DiscoverSource      = "DiscoverSource"
	TeardownSource      = "TeardownSource"
	TeardownDestination = "TeardownDestination"
	TeardownFlink       = "TeardownFlink"
	ReadLogs            = "ReadLogs"
	// Reads the first lines of a quarantine file. The API sends it without
	// a workflow, since its result is the pipeline's data, which no
	// workflow's history may keep.
	ReadQuarantine = "ReadQuarantine"
	ProbeRetention = "ProbeRetention"
	PlanSQL        = "PlanSQL"
)

// Kinds of light operation, which runners take a fixed number of at a time,
// each kind apart so busy runners still answer log reads.
const (
	LightOps  = "ops"
	LightLogs = "logs"
)

// Priorities of attempts waiting for room; lower goes first.
const (
	PriorityManual = iota
	PriorityScheduled
	PriorityBackfill
)

// WakeMessage tells a workflow that work it sent finished. It carries the
// work's ID.
const WakeMessage = "work-finished"

// WorkInput is work a workflow sends to a data plane.
type WorkInput struct {
	OrgID     string `json:"OrgID"`
	DataPlane string `json:"DataPlane"`
	// Unique across retries; the same ID enqueues once.
	ID         string `json:"ID"`
	WorkflowID string `json:"WorkflowID"`
	// What runs it, such as RunSyncAttempt.
	Kind string `json:"Kind"`
	// Empty for an attempt, which is placed on a runner; otherwise LightOps
	// or LightLogs, which any runner of the data plane takes.
	Light string `json:"Light"`
	// The kind's input.
	Input    any `json:"Input"`
	Priority int `json:"Priority"`
	// What an attempt is placed for. Zero for a pipeline's sync attempt or stream
	// job: EnqueueWork works it out.
	Size resources.Size `json:"Size,omitzero"`
	// What set the size.
	SizeReason string `json:"SizeReason,omitempty"`
	// Set: the attempt runs on this many workers, each of Size, which a
	// coordinator of Coordinator leads. EnqueueWork works them out, as it
	// does the size.
	Workers     int            `json:"Workers,omitempty"`
	Coordinator resources.Size `json:"Coordinator,omitzero"`
	// Why it runs on one pod although its pipeline asks for workers.
	OnePod string `json:"OnePod,omitempty"`
	// The runners that may take an attempt. Empty: the default pool.
	Pool string `json:"Pool,omitempty"`
	// How long it may go unreported.
	Heartbeat time.Duration `json:"Heartbeat"`
	// How long a light operation may wait for a runner. An attempt waits for
	// room as long as it takes.
	Pickup time.Duration `json:"Pickup,omitempty"`
	// How long it may run.
	Timeout time.Duration `json:"Timeout"`
	// An attempt's pipeline version, whose connectors a runner must be able to
	// run; empty for other work.
	PipelineID string `json:"PipelineID,omitempty"`
	Version    string `json:"Version,omitempty"`
	// A sync attempt's or stream job's sync, and which of its attempts it is,
	// which keeps its usage. Empty for other work.
	SyncID  string `json:"SyncID,omitempty"`
	Attempt int32  `json:"Attempt,omitempty"`
}

// WorkRef names work a workflow sent.
type WorkRef struct {
	OrgID string `json:"OrgID"`
	ID    string `json:"ID"`
}

// WorkStatus is whether work has finished, and how.
type WorkStatus struct {
	Done    bool        `json:"Done"`
	Outcome WorkOutcome `json:"Outcome,omitzero"`
	// The last epoch a stream job or sync attempt committed, as its runner's
	// reports had it; 0 for none.
	Epoch uint64 `json:"Epoch,omitempty"`
}

// WorkOutcome is how work ended. It failed if it has a code, and stopped when
// asked to if it's Cancelled.
type WorkOutcome struct {
	Result       json.RawMessage `json:"Result,omitempty"`
	Code         string          `json:"Code,omitempty"`
	Message      string          `json:"Message,omitempty"`
	NonRetryable bool            `json:"NonRetryable,omitempty"`
	// How long to wait before a retry, if the failure says.
	RetryAfter time.Duration `json:"RetryAfter,omitempty"`
	Cancelled  bool          `json:"Cancelled,omitempty"`
}

// NoRunner is the code of a light operation no runner took in time.
const NoRunner = "NO_RUNNER"

// Failure is an error that ends work without a retry, whatever its code: one
// of its own, such as DbtFailed, or the taxonomy's, such as INTERNAL for a
// connector an operation started that didn't start or answer.
type Failure struct {
	Code    string
	Message string
}

func (f *Failure) Error() string { return f.Message }

// DbtFailed is the error type of a dbt command that ran and failed. It isn't
// retried; the next sync runs the step again.
const DbtFailed = "DBT_FAILED"

// SparkFailed is the error type of a Spark application that ran and failed.
// It isn't retried; the next sync runs the step again.
const SparkFailed = "SPARK_FAILED"

// FlinkFailed is the error type of a continuous pipeline's Flink job that
// failed past its restart strategy. It fails the run.
const FlinkFailed = "FLINK_FAILED"

// One retention schedule runs for the whole deployment.
const (
	RetentionWorkflowID = "gc"
	RetentionScheduleID = "schedule/gc"
)

// One catalog refresh schedule runs for the whole deployment, every
// CatalogRefreshEvery.
const (
	CatalogRefreshWorkflowID = "catalog"
	CatalogRefreshScheduleID = "schedule/catalog"
	CatalogRefreshEvery      = 15 * time.Minute
)

// RefreshCatalog lists every org's connected sources of connectors.
const RefreshCatalog = "RefreshCatalog"

// One retention probe schedule runs for the whole deployment, every
// RetentionProbeEvery. Each run asks the sources of pipelines that haven't
// reported their read's progress for RetentionProbeEvery how much of what
// they keep for them the pipelines have used.
const (
	RetentionProbeWorkflowID = "retention-probe"
	RetentionProbeScheduleID = "schedule/retention-probe"
	RetentionProbeEvery      = 15 * time.Minute
	// At most this many pipelines a run.
	RetentionProbeMax = 50
)

// ListRetentionProbes claims the pipelines a retention probe asks about, and
// returns an OpRetention for each.
const ListRetentionProbes = "ListRetentionProbes"

type ListRetentionProbesInput struct {
	// Pipelines that reported nothing, and weren't asked, since then.
	Before time.Time `json:"Before"`
	Max    int32     `json:"Max"`
}

type RetentionProbeResult struct {
	// Probes that answered, and those that failed or found no runner.
	Probed int `json:"Probed"`
	Failed int `json:"Failed"`
}

// ListedSource is what listing a connected source of connectors did.
type ListedSource struct {
	Org      string `json:"Org"`
	Source   string `json:"Source"`
	Packages int    `json:"Packages"`
	// Empty when it listed; the source keeps its last listing otherwise.
	Error string `json:"Error"`
}

type CatalogRefreshResult struct {
	Sources []ListedSource `json:"Sources"`
}

// DefaultCheckpointHistory is how long the control plane keeps the
// checkpoint mirror.
const DefaultCheckpointHistory = 30 * 24 * time.Hour

// DefaultLogHistory is how long a data plane keeps syncs' logs.
const DefaultLogHistory = 30 * 24 * time.Hour

// Connector operations.
const (
	OpCheck    = "check"
	OpDiscover = "discover"
	// Checks a pipeline's source and destination, then runs their preflights
	// for the streams a sync of its version would read and write.
	OpPreflight = "preflight"
	// Removes what a source or destination keeps for a deleted pipeline.
	OpTeardown = "teardown"
	// Cancels a deleted pipeline's Flink jobs.
	OpTeardownFlink = "teardown-flink"
	// Asks a source how much of its retention a pipeline that isn't running
	// has used, which the runner reports to the API.
	OpRetention = "retention"
)

// OpPickup is how long a connector operation waits for a runner of its data
// plane to take it.
const OpPickup = time.Minute

// OpTimeout is how long a connector operation may take in all.
const OpTimeout = 15 * time.Minute

// LogsPickup is how long a log read waits for a runner of its data plane.
const LogsPickup = 15 * time.Second

// QuarantinePickup is how long a read of a quarantine file waits for a
// runner of its data plane, and QuarantineTimeout how long it may run.
const (
	QuarantinePickup  = 30 * time.Second
	QuarantineTimeout = time.Minute
)

// PlanPickup is how long planning a SQL transform waits for a runner of its
// data plane, and PlanTimeout how long it may take in all. A plan or an
// apply waits for it.
const (
	PlanPickup  = 30 * time.Second
	PlanTimeout = 2 * time.Minute
)

func SyncWorkflowID(pipelineID string) string { return "sync/" + pipelineID }

func ScheduleID(pipelineID string) string { return "schedule/" + pipelineID }

func StreamWorkflowID(pipelineID string) string { return "stream/" + pipelineID }

// RefreshMessage asks a continuous pipeline's supervisor to look at the
// pipeline again: a new version, a pause or resume, a change of mode, or
// its deletion. It carries nothing.
const RefreshMessage = "refresh"

func OpWorkflowID(id string) string { return "op/" + id }

func LogsWorkflowID(id string) string { return "logs/" + id }

func PlanWorkflowID(id string) string { return "plan/" + id }

type SyncInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
}

type StartSyncResult struct {
	// Empty if the pipeline is paused or continuous, and no sync was
	// recorded.
	SyncID      string `json:"SyncID"`
	Version     string `json:"Version"`
	DataPlane   string `json:"DataPlane"`
	Paused      bool   `json:"Paused"`
	Continuous  bool   `json:"Continuous"`
	WorkspaceID string `json:"WorkspaceID"`
	// Of the source and the destination.
	Connectors []string `json:"Connectors"`
	// The pipeline version's post-sync steps, with the bundles it pins.
	PostSync []PostSyncStep `json:"PostSync"`
	// The API started it by hand.
	Manual bool `json:"Manual,omitempty"`
	// The pool the pipeline's work goes to; empty for the default.
	Pool string `json:"Pool,omitempty"`
}

// PostSyncStep is one of a pipeline's post-sync steps: Dbt or Spark.
type PostSyncStep struct {
	Dbt   *DbtStep   `json:"Dbt,omitempty"`
	Spark *SparkStep `json:"Spark,omitempty"`
}

type DbtStep struct {
	Project string `json:"Project"`
	// The bundle the pipeline version pins: sha256:{hex}.
	Digest string `json:"Digest"`
	// build, run or test.
	Command string `json:"Command"`
	Select  string `json:"Select"`
	Exclude string `json:"Exclude"`
	// Empty: the schema the pipeline writes to.
	Schema string `json:"Schema"`
}

// SparkStep runs the user's own Spark application.
type SparkStep struct {
	Cluster string `json:"Cluster"`
	// The cluster's version the pipeline version pins.
	ClusterVersion string `json:"ClusterVersion"`
	// One of Jar and Python: an s3:// or https:// URI.
	Jar       string            `json:"Jar"`
	Python    string            `json:"Python"`
	SHA256    string            `json:"SHA256"`
	MainClass string            `json:"MainClass"`
	Args      []string          `json:"Args"`
	Conf      map[string]string `json:"Conf"`
}

type SparkInput struct {
	OrgID      string    `json:"OrgID"`
	PipelineID string    `json:"PipelineID"`
	Version    string    `json:"Version"`
	Step       SparkStep `json:"Step"`
	SyncID     string    `json:"SyncID"`
	// The sync's run, which its checkpoint records name.
	RunKey string `json:"RunKey"`
	// The step's place in the pipeline's post-sync steps, from 1.
	StepNumber int `json:"StepNumber"`
	// The step's attempt, from 1.
	Attempt int32 `json:"Attempt"`
}

type SparkResult struct {
	Cluster string `json:"Cluster"`
	// What the cluster calls the application: a driver's or YARN
	// application's ID, a driver pod's name, or an EMR step's ID.
	Submission string `json:"Submission"`
	// As the cluster reports it, such as FINISHED or COMPLETED.
	State   string  `json:"State"`
	Seconds float64 `json:"Seconds"`
	// The application's UI, where the cluster has one.
	URL string `json:"URL,omitempty"`
}

type DbtInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	// The pipeline version the sync ran, for its destination.
	Version string  `json:"Version"`
	Step    DbtStep `json:"Step"`
	SyncID  string  `json:"SyncID"`
	// The step's place in the pipeline's post-sync steps, from 1.
	StepNumber int `json:"StepNumber"`
	// The step's attempt, from 1.
	Attempt int32 `json:"Attempt"`
}

type DbtResult struct {
	Project string `json:"Project"`
	Digest  string `json:"Digest"`
	Command string `json:"Command"`
	// Nodes by status, as dbt reports them: success, error, skipped, pass,
	// fail and so on.
	Nodes   map[string]int `json:"Nodes"`
	Seconds float64        `json:"Seconds"`
}

// PostSyncResult is a post-sync step's result.
type PostSyncResult struct {
	Dbt   *DbtResult   `json:"Dbt,omitempty"`
	Spark *SparkResult `json:"Spark,omitempty"`
}

type AttemptInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	Version    string `json:"Version"`
	SyncID     string `json:"SyncID"`
	// The sync's run, which its checkpoint records name.
	RunKey string `json:"RunKey"`
	// The sync's attempt, from 1, counting attempts that drained.
	Attempt int32 `json:"Attempt"`
}

type AttemptResult struct {
	Generation uint64 `json:"Generation"`
	// applied, redone or lost.
	Recovery string `json:"Recovery"`
	// The epoch the attempt resumed from; 0 from the beginning.
	Restored uint64 `json:"Restored"`
	// Epochs this attempt committed.
	Committed int    `json:"Committed"`
	Last      uint64 `json:"Last"`
}

type FinishSyncInput struct {
	OrgID  string `json:"OrgID"`
	SyncID string `json:"SyncID"`
	// Empty on success.
	Error string `json:"Error"`
	// The error's taxonomy code, if it has one, such as SCHEMA_DRIFT.
	Code string `json:"Code"`
	// A continuous pipeline's run that stopped when asked to, for a new
	// version, a pause or a change of mode.
	Stopped bool `json:"Stopped"`
	// The times in a row its job failed with Code, which ended the run as
	// StreamState.FailureLimit says; 0 if that didn't end it.
	Failures int32 `json:"Failures,omitempty"`
	// The attempt that committed the sync's data; nil if none did.
	Result *AttemptResult `json:"Result"`
	// The post-sync steps that succeeded.
	PostSync []PostSyncResult `json:"PostSync"`
}

type SyncResult struct {
	SyncID  string        `json:"SyncID"`
	Attempt AttemptResult `json:"Attempt"`
}

type StreamInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	// The run a previous workflow run continued as new in the middle of;
	// nil to look at the pipeline and start one.
	Run *StreamRun `json:"Run"`
}

// StreamState is what a continuous pipeline's supervisor acts on.
type StreamState struct {
	// False once the pipeline is deleted or scheduled, which ends the
	// supervisor.
	Continuous  bool   `json:"Continuous"`
	Paused      bool   `json:"Paused"`
	Version     string `json:"Version"`
	DataPlane   string `json:"DataPlane"`
	WorkspaceID string `json:"WorkspaceID"`
	// Of the source and the destination.
	Connectors []string `json:"Connectors"`
	// The newest hold release or discard, and the newest reset or rewind,
	// which a run takes when it starts; empty for none.
	Releases string `json:"Releases"`
	// The streams paused on their own, joined by commas in order, which a
	// job reads when it starts; empty for none.
	PausedStreams string `json:"PausedStreams,omitempty"`
	// The pool its jobs go to; empty for the default.
	Pool string `json:"Pool,omitempty"`
	// How many times in a row a run's job fails with the same code that
	// doesn't recur (errs.Code.Recurs), counted once its retries wait the
	// longest, before the run fails; 0 for the default, 5. The run keeps
	// the limit it started with.
	FailureLimit int32 `json:"FailureLimit,omitempty"`
	// A run still running, which an earlier supervisor left behind if this
	// one didn't start it.
	Left *LeftRun `json:"Left,omitempty"`
}

// LeftRun is a run the database shows running, and its latest job.
type LeftRun struct {
	SyncID    string `json:"SyncID"`
	RunKey    string `json:"RunKey"`
	Version   string `json:"Version"`
	DataPlane string `json:"DataPlane"`
	// As StreamState.Releases when its job started.
	Releases string `json:"Releases"`
	// Empty if it never got one. It may have ended since.
	Job      string    `json:"Job,omitempty"`
	JobStart time.Time `json:"JobStart"`
	// Attempts before Job.
	Earlier int32 `json:"Earlier"`
}

// StreamRun is one run of a continuous pipeline: a version running from when
// it starts until it is stopped or fails.
type StreamRun struct {
	State  StreamState `json:"State"`
	SyncID string      `json:"SyncID"`
	RunKey string      `json:"RunKey"`
	// Attempts before the current one, which drained or failed.
	Earlier int32 `json:"Earlier"`
	// The wait before the job's last retry; zero once a job has run long
	// enough to be healthy.
	Backoff time.Duration `json:"Backoff,omitempty"`
	// The next job is a retry, and waits Backoff first.
	Retry bool `json:"Retry,omitempty"`
	// The job running when a workflow run continued as new, which the next
	// workflow run waits for, and when it started.
	Job      string    `json:"Job,omitempty"`
	JobStart time.Time `json:"JobStart,omitzero"`
	// The jobs in a row that failed with the code Failed, counted once the
	// wait before a retry is the longest; zero after a job that was healthy
	// or committed, or that failed with another code.
	Failures int32  `json:"Failures,omitempty"`
	Failed   string `json:"Failed,omitempty"`
}

type StartRunInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	Version    string `json:"Version"`
}

type StartRunResult struct {
	SyncID string `json:"SyncID"`
	// Joins the run's checkpoints in the control plane's mirror
	// (syncs.run_id).
	RunKey string `json:"RunKey"`
}

type StreamJobInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	Version    string `json:"Version"`
	SyncID     string `json:"SyncID"`
	RunKey     string `json:"RunKey"`
	// The run's attempt, from 1, counting attempts that drained or failed.
	Attempt int32 `json:"Attempt"`
}

type ConnectorOpInput struct {
	// Names the workflow; the runner shows it to the API to read the
	// connector's config.
	OpID        string `json:"OpID"`
	OrgID       string `json:"OrgID"`
	WorkspaceID string `json:"WorkspaceID"`
	DataPlane   string `json:"DataPlane"`
	// The connector's name, such as postgres.
	Connector string `json:"Connector"`
	// OpCheck or OpTeardown, OpDiscover or OpRetention, which only sources
	// have, or OpTeardownFlink, on no connector.
	Op string `json:"Op"`
	// The deleted pipeline, for OpTeardown and OpTeardownFlink; the pipeline
	// asked about, for OpRetention and OpPreflight.
	PipelineID string `json:"PipelineID"`
	// The pipeline's version a preflight checks.
	Version string `json:"Version,omitempty"`
	// One of them.
	SourceID      string `json:"SourceID"`
	DestinationID string `json:"DestinationID"`
	// A teardown's try, from 1, so each try is a workflow of its own while
	// OpID stays the same; 0 for any other operation.
	Try int32 `json:"Try"`
}

type RetentionInput struct {
	// How long the checkpoint mirror keeps a day's checkpoints.
	CheckpointHistory time.Duration `json:"CheckpointHistory"`
	// How long the audit log keeps an entry at least: a month goes once it
	// ended that long ago. Zero keeps every entry.
	AuditHistory time.Duration `json:"AuditHistory"`
}

type RetentionResult struct {
	// The checkpoint mirror's partitions dropped.
	MirrorPartitions []string `json:"MirrorPartitions"`
	// The audit log's.
	AuditPartitions []string `json:"AuditPartitions"`
}

type AuditPartitionsInput struct {
	// The next month's partition is created ahead.
	Now time.Time `json:"Now"`
	// Months that end by then are dropped; none if it's zero.
	Before time.Time `json:"Before"`
}

type DropMirrorPartitionsInput struct {
	// Days that end by then are dropped.
	Before time.Time `json:"Before"`
}

type ReadLogsInput struct {
	// The data plane that ran the sync.
	DataPlane  string `json:"DataPlane"`
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	SyncID     string `json:"SyncID"`
	// Where the last read ended; empty for the start.
	After LogCursor `json:"After"`
	// At most this many bytes of lines, and unless it's 0, this many lines,
	// but at least one line.
	MaxBytes int `json:"MaxBytes"`
	MaxLines int `json:"MaxLines,omitempty"`
}

// LogCursor is a read's place in a sync's log: a chunk, and how many of its
// lines were read.
type LogCursor struct {
	Key   string `json:"Key"`
	Lines int    `json:"Lines"`
}

type ReadLogsResult struct {
	Lines []LogLine `json:"Lines"`
	Next  LogCursor `json:"Next"`
}

type LogLine struct {
	// The attempt's directory, such as attempt-001 or step-01-attempt-001.
	Task string `json:"Task"`
	// A JSON object.
	Text string `json:"Text"`
}

// ReadQuarantineInput is a read of the first lines of one of a pipeline's
// quarantine files.
type ReadQuarantineInput struct {
	OrgID      string `json:"OrgID"`
	PipelineID string `json:"PipelineID"`
	// Below the pipeline's _quarantine directory, as its index has it.
	Path string `json:"Path"`
	// At most this many lines, and at most MaxQuarantineRead bytes of them.
	Lines int `json:"Lines"`
}

// MaxQuarantineRead is the most a read of a quarantine file returns, in
// bytes of lines.
const MaxQuarantineRead = 256 << 10

// ReadQuarantineResult is the file's first lines, without their newlines.
type ReadQuarantineResult struct {
	Lines []string `json:"Lines"`
	// The file has lines after them.
	More bool `json:"More"`
	// The data plane's storage doesn't have the file: a retention or a
	// lifecycle rule deleted it.
	Missing bool `json:"Missing,omitempty"`
}

// PlanSQLInput is a SQL transform to plan on a runner of the data plane,
// whose engine plans it. Its result is a sqlplan.Answer.
type PlanSQLInput struct {
	OrgID     string          `json:"OrgID"`
	DataPlane string          `json:"DataPlane"`
	Request   sqlplan.Request `json:"Request"`
}

type ConnectorOpResult struct {
	// Of the source or destination the operation ran on.
	Version string `json:"Version"`
	// A failed check's taxonomy code and message; empty if it passed.
	Code    string `json:"Code"`
	Message string `json:"Message"`
	// The discovered catalog's digest (source_catalogs.digest).
	Catalog string `json:"Catalog"`
	// What a check looked at, item by item; none from a connector that
	// reports only a result.
	Checks []CheckItem `json:"Checks,omitempty"`
	// A preflight's parts, in the order they ran.
	Preflight []CheckGroup `json:"Preflight,omitempty"`
}

// CheckGroup is one part of a pipeline's preflight: a source's or a
// destination's check or preflight, or the sync's plan.
type CheckGroup struct {
	// source, destination or sync.
	Role string `json:"Role"`
	// check, preflight or plan.
	Stage string `json:"Stage"`
	// The connector version that answered; empty for the plan.
	Version string `json:"Version,omitempty"`
	// The part's failure; empty if it passed.
	Code    string `json:"Code,omitempty"`
	Message string `json:"Message,omitempty"`
	// Why it didn't run; empty if it ran.
	Skipped string      `json:"Skipped,omitempty"`
	Items   []CheckItem `json:"Items,omitempty"`
}

// CheckItem is one thing a connector's check or preflight looked at, as the
// connector said it. Title, Message, Fix and Description are templates whose
// {name} placeholders Params fill; nothing on the way to the API renders them.
type CheckItem struct {
	Name  string `json:"Name"`
	Title string `json:"Title"`
	// passed, warning, failed or skipped.
	Status  string `json:"Status"`
	Message string `json:"Message,omitempty"`
	// A failed or warning item's taxonomy code.
	Code  string `json:"Code,omitempty"`
	Fix   string `json:"Fix,omitempty"`
	Field string `json:"Field,omitempty"`
	// configuration, connection, authentication, permission, resource,
	// compatibility, quota or custom: the protocol's kinds in lowercase;
	// empty if unspecified.
	Kind        string            `json:"Kind,omitempty"`
	Description string            `json:"Description,omitempty"`
	Reason      string            `json:"Reason,omitempty"`
	Params      map[string]string `json:"Params,omitempty"`
	// The cause's text; not a template.
	Detail   string        `json:"Detail,omitempty"`
	Duration time.Duration `json:"Duration,omitempty"`
}
