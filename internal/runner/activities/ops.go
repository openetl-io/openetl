package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/gen/openetl/dataplane/v1/dataplanev1connect"
	"github.com/openetl-io/openetl/internal/awsroles"
	"github.com/openetl-io/openetl/internal/checkpoint"
	"github.com/openetl-io/openetl/internal/connectorhost"
	"github.com/openetl-io/openetl/internal/connectorhost/external"
	"github.com/openetl-io/openetl/internal/engineclient"
	"github.com/openetl-io/openetl/internal/flink"
	"github.com/openetl-io/openetl/internal/orchestration/contract"
	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/platform/ints"
	"github.com/openetl-io/openetl/internal/platform/known"
	"github.com/openetl-io/openetl/internal/runner"
	"github.com/openetl-io/openetl/internal/secretstore"
	"github.com/openetl-io/openetl/internal/streamschema"
	"github.com/openetl-io/openetl/sdk/go/check"
	"github.com/openetl-io/openetl/sdk/go/source"
)

// Ops runs connector operations for ConnectorOpWorkflow.
type Ops struct {
	API        dataplanev1connect.DataPlaneServiceClient
	Connectors connectorhost.Env
	// Nil: connector versions can't be fetched.
	Versions *connectorhost.Fetcher
	// Nil: secrets in cloud secret stores can't be read.
	Secrets *secretstore.Reader
	// The data plane's object store, as Sync's; empty for none, and then a
	// deleted pipeline's Flink jobs aren't cancelled.
	Storage string
	// Pipelines' checkpoint logs, for retention probes; nil for none.
	Checkpoints checkpoint.Store
	// How TeardownFlink reaches Flink clusters.
	Flink flink.Options
	// Assumes the aws roles that sources and destinations name. Nil: none
	// can be.
	AWSRoles *awsroles.Broker
	// Plans a preflight's SQL transform, as Sync's.
	Engine engineclient.Options
}

// CheckConnector checks a source or destination. What its connector
// answers is a result, failed or not; a connector that didn't start or
// didn't answer is a *contract.Failure, which isn't retried.
func (a *Ops) CheckConnector(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	cfg, err := a.config(ctx, in)
	if err != nil {
		return contract.ConnectorOpResult{}, err
	}
	res := contract.ConnectorOpResult{Version: cfg.GetVersion()}
	env, release, err := a.opEnv(ctx, in, cfg)
	defer release()
	if err != nil {
		return res, err
	}
	if err := readSecrets(ctx, a.Secrets, cfg.GetConfig(), cfg.GetSecrets()); err != nil {
		if errs.CodeOf(err) != errs.ConfigInvalid {
			return res, err
		}
		// A secret the config names that can't be read is the config's to fix.
		res.Checks, res.Code, res.Message = checkResult(check.FromError(err))
		return fitResult("connector check", res)
	}
	c, role, err := bindConnection(in, cfg.GetConfig(), env)
	if err != nil {
		// The SDK answers a config it can't bind as a failed check.
		res.Checks, res.Code, res.Message = checkResult(check.FromError(err))
		return fitResult("connector check", res)
	}
	defer connectorhost.Close(c)
	if err := connectorhost.Start(ctx, c); err != nil {
		return res, unanswered(ctx, err)
	}
	cctx, cancel, had := within(ctx, checkTimeout)
	defer cancel()
	r, err := runCheck(cctx, c)
	if err != nil {
		if cctx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
			err = errs.New(errs.Transient, "the %s's check didn't answer within %v", role, had.Round(time.Second))
		}
		return res, unanswered(ctx, err)
	}
	res.Checks, res.Code, res.Message = checkResult(r)
	return fitResult("connector check", res)
}

// maxResultBytes is the most bytes of an op's result with items, as
// encoding/json writes it for the workflow, which escapes <, > and & to six
// bytes each. The result travels as a workflow's, which must stay under the
// orchestrator's payload limit (Temporal's is 2 MB) with room for the
// workflow's own fields.
const maxResultBytes = 3 << 19 // 1.5 MiB

// fitResult is res of op, or, when res is larger than maxResultBytes as it
// travels, a *contract.Failure, which isn't retried.
func fitResult(op string, res contract.ConnectorOpResult) (contract.ConnectorOpResult, error) {
	b, err := json.Marshal(res)
	if err != nil {
		return contract.ConnectorOpResult{}, errs.Wrap(errs.Internal, err, "the "+op+"'s result")
	}
	if len(b) > maxResultBytes {
		return contract.ConnectorOpResult{}, &contract.Failure{Code: errs.Internal.String(), Message: fmt.Sprintf(
			"the result of the %s is %d bytes, and a result has at most %d: the connectors answered with too much", op, len(b), maxResultBytes)}
	}
	return res, nil
}

// unanswered is err, from a connector that didn't start or didn't answer, as
// an op's error that isn't retried; or ctx's error once ctx is done.
func unanswered(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return &contract.Failure{Code: errs.CodeOf(err).String(), Message: errs.ToProto(err).GetMessage()}
}

// The time a check and a preflight have, within their op's; closeMargin is
// what they leave of the op's time for closing the connectors and
// answering. A preflight op has 10 minutes: what's left after the
// connectors start, their checks, and both preflights' time is for
// settling what a sync reads and writes.
const (
	checkTimeout     = time.Minute
	preflightTimeout = 2 * time.Minute
	closeMargin      = 15 * time.Second
)

// within is ctx with at most budget, and closeMargin of ctx's own time left
// after it; and how long that is.
func within(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc, time.Duration) {
	if d, ok := ctx.Deadline(); ok {
		budget = max(0, min(budget, time.Until(d)-closeMargin))
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	return ctx, cancel, budget
}

// checkResult is r as a result: its items, as the connector answers them,
// templates and params unfilled, and the code and message of its error,
// which a failed item gives even when the connector's answer had no error;
// empty when r is OK.
func checkResult(r check.Report) (items []contract.CheckItem, code, message string) {
	ps, _ := r.Proto()
	for _, p := range ps {
		c := contract.CheckItem{
			Name: p.GetName(), Title: p.GetTitle(), Status: check.Status(p.GetStatus()).String(), Message: p.GetMessage(),
			Fix: p.GetFix(), Field: p.GetField(), Description: p.GetDescription(), Reason: p.GetReason(),
			Kind: check.Kind(p.GetKind()).String(), Params: p.GetParams(), Detail: p.GetDetail(), Duration: p.GetDuration().AsDuration(),
		}
		if e := p.GetError(); e != nil {
			c.Code = errs.Code(e.GetCode()).String()
		}
		items = append(items, c)
	}
	if err := r.Err(); err != nil {
		code, message = errs.CodeOf(err).String(), errs.ToProto(err).GetMessage()
	}
	return items, code, message
}

// opEnv is what an op's connector gets: its version's env, and the aws role
// its config names, leased until release.
func (a *Ops) opEnv(ctx context.Context, in contract.ConnectorOpInput, cfg *dataplanev1.GetConnectorConfigResponse) (connectorhost.Env, func(), error) {
	sd, dd := opDigests(in, cfg.GetConnector())
	env, err := connectorEnv(ctx, a.Connectors, a.Versions, sd, dd)
	if err != nil {
		return env, func() {}, err
	}
	role := "destination"
	if in.SourceID != "" {
		role = "source"
	}
	release, err := leaseAWS(ctx, a.AWSRoles, &env, cfg.GetWorkspace(), "", awsConnection{role, cfg.GetName(), cfg.GetConfig().GetAws()})
	return env, release, err
}

// opDigests are an op's connector version digest as the source's or the
// destination's, for connectorEnv.
func opDigests(in contract.ConnectorOpInput, digest string) (source, destination string) {
	if in.SourceID != "" {
		return digest, ""
	}
	return "", digest
}

// bindConnection binds a source's or destination's connector, unstarted,
// and says which it is.
func bindConnection(in contract.ConnectorOpInput, cfg *apiv1.ConnectorConfig, env connectorhost.Env) (c any, role string, err error) {
	raw, err := protojson.Marshal(cfg.GetConfig())
	if err != nil {
		return nil, "", err
	}
	name, _ := connectorhost.SplitRef(cfg.GetConnector())
	if in.SourceID != "" {
		c, err = connectorhost.NewSource(name, raw, env)
		return c, roleSource, err
	}
	c, err = connectorhost.NewDestination(name, raw, env)
	return c, roleDestination, err
}

// runCheck runs c's check, a source's or a destination's: an external
// connector's report of its answer, or a built-in one's run here. The error
// is an external connector's that didn't answer.
func runCheck(ctx context.Context, c any) (check.Report, error) {
	if e, ok := c.(interface {
		CheckReport(context.Context) (check.Report, error)
	}); ok {
		return e.CheckReport(ctx)
	}
	return check.Of(ctx, c), nil
}

// DiscoverSource discovers a source's catalog and reports it to the API,
// returning its digest.
func (a *Ops) DiscoverSource(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	var res contract.ConnectorOpResult
	cfg, err := a.config(ctx, in)
	if err != nil {
		return res, err
	}
	res.Version = cfg.GetVersion()
	if err := readSecrets(ctx, a.Secrets, cfg.GetConfig(), cfg.GetSecrets()); err != nil {
		return res, err
	}
	raw, err := protojson.Marshal(cfg.GetConfig().GetConfig())
	if err != nil {
		return res, err
	}
	env, release, err := a.opEnv(ctx, in, cfg)
	defer release()
	if err != nil {
		return res, err
	}
	name, _ := connectorhost.SplitRef(cfg.GetConfig().GetConnector())
	src, err := connectorhost.NewSource(name, raw, env)
	if err != nil {
		return res, err
	}
	defer connectorhost.Close(src)
	cat, err := src.Discover(ctx)
	if err != nil {
		return res, err
	}
	rep, err := a.API.ReportCatalog(ctx, connect.NewRequest(&dataplanev1.ReportCatalogRequest{
		SourceId: in.SourceID, Version: res.Version, Catalog: catalogProto(cat), OperationId: in.OpID,
	}))
	if err != nil {
		return res, errs.Wrap(errs.Transient, err, "report the catalog")
	}
	res.Catalog = rep.Msg.GetDigest()
	return res, nil
}

// TeardownSource removes what a source keeps upstream for a deleted
// pipeline.
func (a *Ops) TeardownSource(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	return a.teardown(ctx, in)
}

// TeardownDestination removes what a destination keeps for a deleted
// pipeline besides its data.
func (a *Ops) TeardownDestination(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	return a.teardown(ctx, in)
}

func (a *Ops) teardown(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	var res contract.ConnectorOpResult
	cfg, err := a.config(ctx, in)
	if err != nil {
		return res, err
	}
	res.Version = cfg.GetVersion()
	if err := readSecrets(ctx, a.Secrets, cfg.GetConfig(), cfg.GetSecrets()); err != nil {
		return res, err
	}
	raw, err := protojson.Marshal(cfg.GetConfig().GetConfig())
	if err != nil {
		return res, err
	}
	env, release, err := a.opEnv(ctx, in, cfg)
	defer release()
	if err != nil {
		return res, err
	}
	name, _ := connectorhost.SplitRef(cfg.GetConfig().GetConnector())
	var c any
	if in.SourceID != "" {
		c, err = connectorhost.NewSource(name, raw, env)
	} else {
		c, err = connectorhost.NewDestination(name, raw, env)
	}
	if err != nil {
		return res, err
	}
	defer connectorhost.Close(c)
	if t, ok := c.(interface {
		Teardown(context.Context, string) error
	}); ok {
		return res, t.Teardown(ctx, in.PipelineID)
	}
	return res, nil
}

// ProbeRetention asks the source of a pipeline that isn't running how much
// of what it keeps for the pipeline the latest checkpoint's positions have
// used, and reports what it says to the API. A pipeline with no checkpoint,
// or a source that can't tell, reports nothing.
func (a *Ops) ProbeRetention(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	var res contract.ConnectorOpResult
	if a.Checkpoints == nil {
		return res, errs.New(errs.ConfigInvalid, "a retention probe needs the data plane's checkpoint store, and this runner has none")
	}
	rec, err := checkpoint.NewLog(a.Checkpoints, in.OrgID, in.PipelineID).Latest(ctx)
	if errors.Is(err, checkpoint.ErrUnreadable) {
		return res, errs.Wrap(errs.CheckpointCorrupt, err, "the pipeline's latest checkpoint")
	}
	if err != nil || rec == nil {
		return res, err
	}
	cfg, err := a.config(ctx, in)
	if err != nil {
		return res, err
	}
	res.Version = cfg.GetVersion()
	if err := readSecrets(ctx, a.Secrets, cfg.GetConfig(), cfg.GetSecrets()); err != nil {
		return res, err
	}
	raw, err := protojson.Marshal(cfg.GetConfig().GetConfig())
	if err != nil {
		return res, err
	}
	env, release, err := a.opEnv(ctx, in, cfg)
	defer release()
	if err != nil {
		return res, err
	}
	name, _ := connectorhost.SplitRef(cfg.GetConfig().GetConnector())
	src, err := connectorhost.NewSource(name, raw, env)
	if err != nil {
		return res, err
	}
	defer connectorhost.Close(src)
	rr, ok := src.(source.RetentionReporter)
	if !ok {
		return res, nil
	}
	states, splits := runner.States(rec)
	ps, err := rr.Retention(ctx, in.PipelineID, states, splits)
	if err != nil || len(ps) == 0 {
		return res, err
	}
	req := &dataplanev1.ReportRetentionRequest{
		PipelineId: in.PipelineID, OperationId: in.OpID,
		Checkpoint: &dataplanev1.CheckpointRef{Generation: rec.Generation, Epoch: rec.Epoch},
	}
	for _, p := range ps {
		req.Progress = append(req.Progress, progressProto(p))
	}
	if _, err := a.API.ReportRetention(ctx, connect.NewRequest(req)); err != nil {
		return res, errs.Wrap(errs.Transient, err, "report the retention")
	}
	return res, nil
}

// TeardownFlink cancels a deleted pipeline's Flink jobs on the cluster its
// last version pinned, and waits until they're gone.
func (a *Ops) TeardownFlink(ctx context.Context, in contract.ConnectorOpInput) (contract.ConnectorOpResult, error) {
	return contract.ConnectorOpResult{}, a.teardownFlink(ctx, in)
}

func (a *Ops) teardownFlink(ctx context.Context, in contract.ConnectorOpInput) error {
	if a.Storage == "" {
		return errs.New(errs.ConfigInvalid, "cancelling a deleted pipeline's Flink jobs needs the data plane's object store, and this runner has none")
	}
	resp, err := a.API.GetFlinkTeardown(ctx, connect.NewRequest(&dataplanev1.GetFlinkTeardownRequest{OperationId: in.OpID}))
	if err != nil {
		code := errs.Transient
		if c := connect.CodeOf(err); c == connect.CodeNotFound || c == connect.CodeInvalidArgument {
			code = errs.ConfigInvalid
		}
		return errs.Wrap(code, err, "fetch the Flink cluster")
	}
	if resp.Msg.GetOrgId() != in.OrgID || resp.Msg.GetPipelineId() != in.PipelineID {
		return errs.New(errs.ConfigInvalid, "the Flink teardown is another pipeline's")
	}
	if err := known.Enums("the Flink teardown", resp.Msg); err != nil {
		return err
	}
	pc := resp.Msg.GetCluster()
	read := func(ctx context.Context, cfg *apiv1.ConnectorConfig, ext []*dataplanev1.ExternalSecret) error {
		return readSecrets(ctx, a.Secrets, cfg, ext)
	}
	if err := flink.ResolveSecrets(ctx, pc, read); err != nil {
		return err
	}
	s := flink.Settings{Org: in.OrgID, Pipeline: in.PipelineID, Store: a.Storage, Cluster: pc.GetSpec(), Transform: &apiv1.FlinkTransform{}}
	c, err := flink.New(ctx, s, a.Flink)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	return c.CancelAll(ctx)
}

func (a *Ops) config(ctx context.Context, in contract.ConnectorOpInput) (*dataplanev1.GetConnectorConfigResponse, error) {
	req := &dataplanev1.GetConnectorConfigRequest{OperationId: in.OpID}
	if in.SourceID != "" {
		req.Connector = &dataplanev1.GetConnectorConfigRequest_SourceId{SourceId: in.SourceID}
	} else {
		req.Connector = &dataplanev1.GetConnectorConfigRequest_DestinationId{DestinationId: in.DestinationID}
	}
	resp, err := a.API.GetConnectorConfig(ctx, connect.NewRequest(req))
	if err != nil {
		code := errs.Transient
		if c := connect.CodeOf(err); c == connect.CodeNotFound || c == connect.CodeInvalidArgument {
			code = errs.ConfigInvalid
		}
		return nil, errs.Wrap(code, err, "fetch the connector config")
	}
	if resp.Msg.GetOrgId() != in.OrgID {
		return nil, errs.New(errs.ConfigInvalid, "the connector belongs to another org")
	}
	if err := known.Enums("the connector config", resp.Msg); err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

var replays = map[source.Replay]apiv1.Replay{source.Exact: apiv1.Replay_REPLAY_EXACT, source.Superset: apiv1.Replay_REPLAY_SUPERSET}

func catalogProto(cat source.Catalog) *apiv1.Catalog {
	out := &apiv1.Catalog{}
	for _, cs := range cat.Streams {
		s := &apiv1.CatalogStream{Name: cs.Name, PrimaryKey: cs.PrimaryKey, CursorField: cs.CursorField, Replay: replays[cs.Replay], SplitsByKey: cs.SplitsByKey}
		for _, m := range cs.SyncModes {
			s.SyncModes = append(s.SyncModes, ints.Enum[apiv1.SyncMode](m))
		}
		if cs.Schema != nil {
			for _, c := range streamschema.Columns(cs.Schema) {
				s.Columns = append(s.Columns, &apiv1.CatalogColumn{Name: c.Name, Type: c.Type, Nullable: c.Nullable})
			}
		}
		out.Streams = append(out.Streams, s)
	}
	return out
}

// connectorEnv is env with the source's and the destination's connector
// versions added, by digest; an empty digest adds nothing.
// awsConnection is a source or destination, for leaseAWS.
type awsConnection struct {
	role, name string
	access     *apiv1.AWSAccess
}

// leaseAWS assumes the aws roles that conns name for their connectors in
// env, tagging each session with the workspace and the pipeline, until
// release.
func leaseAWS(ctx context.Context, b *awsroles.Broker, env *connectorhost.Env, workspace, pipeline string, conns ...awsConnection) (release func(), err error) {
	var leases []*awsroles.Lease
	release = func() {
		for _, l := range leases {
			l.Close()
		}
	}
	got := maps.Clone(env.AWS)
	for _, c := range conns {
		if c.access == nil {
			continue
		}
		if b == nil {
			release()
			return func() {}, errs.New(errs.ConfigInvalid, "%s %s names an aws role, and this runner can't assume roles", c.role, c.name)
		}
		l, err := b.Lease(ctx, c.access, awsroles.Session{Workspace: workspace, Kind: c.role, Name: c.name, Pipeline: pipeline})
		if err != nil {
			release()
			return func() {}, err
		}
		leases = append(leases, l)
		if got == nil {
			got = map[string]external.AWS{}
		}
		got[c.role] = external.AWS{URL: l.URL, Token: l.Token}
	}
	env.AWS = got
	return release, nil
}

func connectorEnv(ctx context.Context, env connectorhost.Env, versions *connectorhost.Fetcher, source, destination string) (connectorhost.Env, error) {
	for _, r := range []struct{ role, digest string }{{"source", source}, {"destination", destination}} {
		if r.digest == "" {
			continue
		}
		if versions == nil {
			return env, errs.New(errs.ConfigInvalid, "this runner can't fetch connector versions")
		}
		v, err := versions.Fetch(ctx, r.digest, r.role)
		if err != nil {
			return env, err
		}
		env = env.With(v, r.role)
	}
	return env, nil
}

// FetchCredentials asks the API for the credential of the connected source
// of connectors that covers a binary's URL.
func FetchCredentials(api dataplanev1connect.DataPlaneServiceClient) func(context.Context, string) (string, string, error) {
	return func(ctx context.Context, url string) (string, string, error) {
		res, err := api.GetFetchCredential(ctx, connect.NewRequest(&dataplanev1.GetFetchCredentialRequest{Url: url}))
		if err != nil {
			code := errs.Transient
			if connect.CodeOf(err) == connect.CodeFailedPrecondition {
				code = errs.ConfigInvalid
			}
			return "", "", errs.Wrap(code, err, "the credential for "+url)
		}
		return res.Msg.GetUsername(), res.Msg.GetPassword(), nil
	}
}

// Artifacts fetches artifacts by digest from the API, for
// connectorhost.Fetcher.
func Artifacts(api dataplanev1connect.DataPlaneServiceClient) func(context.Context, string) ([]byte, error) {
	return func(ctx context.Context, digest string) ([]byte, error) {
		res, err := api.GetArtifact(ctx, connect.NewRequest(&dataplanev1.GetArtifactRequest{Digest: digest}))
		if err != nil {
			code := errs.Transient
			if connect.CodeOf(err) == connect.CodeNotFound {
				code = errs.ConfigInvalid
			}
			return nil, errs.Wrap(code, err, "fetch artifact "+digest)
		}
		return res.Msg.GetContent(), nil
	}
}
