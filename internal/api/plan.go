package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/connectorhost"
	"github.com/openetl-io/openetl/internal/plan"
	"github.com/openetl-io/openetl/internal/sqlplan"
	"github.com/openetl-io/openetl/internal/store/db"
	"github.com/openetl-io/openetl/internal/store/stored"
	"github.com/openetl-io/openetl/sdk/go/destination"
	"github.com/openetl-io/openetl/sdk/go/source"
)

// bound is a source's or destination's config bound to its connector, with
// a placeholder for each secret it names.
type bound struct {
	secrets     []string
	source      source.Source
	destination destination.Destination
}

// bind binds a config to a connector of a kind, at version v; nil for a
// built-in, or one in the connectors directory.
func (s *Server) bind(kind, name string, v *connectorhost.Version, config *structpb.Struct) (*bound, error) {
	env := s.Connectors
	if v != nil {
		if err := v.Usable(kind); err != nil {
			return nil, invalid("%v", err)
		}
		env = env.With(v, kind)
	}
	props, known, err := connectorhost.SecretProperties(kind, name, env)
	if err != nil {
		return nil, fail(apiv1.ErrorReason_INVALID_DOCUMENT, "%v", err)
	}
	secrets, masked, err := bindSecrets(config, props, known)
	if err != nil {
		return nil, err
	}
	cfg, err := protojson.Marshal(masked)
	if err != nil {
		return nil, err
	}
	b := &bound{secrets: secrets}
	if kind == "source" {
		b.source, err = connectorhost.NewSource(name, cfg, env)
	} else {
		b.destination, err = connectorhost.NewDestination(name, cfg, env)
	}
	if err != nil {
		return nil, fail(apiv1.ErrorReason_INVALID_DOCUMENT, "%v", err)
	}
	return b, nil
}

// capabilities are what the destination's connector declares, and whether
// the engine writes its data; known is false if the control plane can't
// tell, as for a connector only runners have.
func (s *Server) capabilities(ctx context.Context, q *db.Queries, dst db.Destination) (caps destination.Capabilities, known, engine bool, err error) {
	var c apiv1.ConnectorConfig
	if err := stored.Unmarshal(dst.Spec, &c); err != nil {
		return destination.Capabilities{}, false, false, err
	}
	name, _ := connectorhost.SplitRef(c.GetConnector())
	var v *connectorhost.Version
	if dst.ConnectorDigest != "" {
		var err error
		if v, err = s.resolveConnector(ctx, q, "destination", name, dst.ConnectorDigest); err != nil {
			return destination.Capabilities{}, false, false, err
		}
	}
	// A config that no longer binds is the runner's to report.
	b, bindErr := s.bind("destination", name, v, c.GetConfig())
	if bindErr != nil {
		return destination.Capabilities{}, false, false, nil
	}
	caps = b.destination.Capabilities()
	if caps.Class == 0 && v == nil {
		// One in the connectors directory, without a descriptor: its spec
		// says, so run it long enough to read it.
		start, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if connectorhost.Start(start, b.destination) == nil {
			caps = b.destination.Capabilities()
		}
		connectorhost.Close(b.destination)
	}
	return caps, caps.Class != 0, connectorhost.EngineWritten(b.destination), nil
}

// planned is a pipeline an Apply gave a version.
type planned struct {
	id   uuid.UUID
	name string
	// The version that was current; empty for a new pipeline.
	prev    string
	version string
	action  apiv1.ApplyAction
	v       *pinned
	// Where the version came from.
	provenance string
	// What planning its transform.sql gave; nil without transform.sql, or if
	// the plan couldn't give it.
	sqlPlan *apiv1.SqlPlan
	// What planning gave the current version, which the plan's stateful
	// operators are compared with, the streams the pipeline has read, and
	// the operators whose state its last checkpoint names (nil: unknown);
	// set by planSQL.
	applied    *apiv1.SqlPlan
	read, held map[string]bool
}

func (v *pinned) pins() plan.Version {
	return plan.Version{
		Spec: v.spec, Source: v.src.Version, Destination: v.dst.Version,
		SourceConnector: v.src.ConnectorDigest, DestinationConnector: v.dst.ConnectorDigest, Dbt: v.dbt, SparkClusters: v.spark, FlinkClusters: v.flink,
	}
}

func pinsOf(r db.GetSyncSpecRow) (plan.Version, error) {
	v := plan.Version{
		Spec: &apiv1.PipelineSpec{}, Source: r.SourceVersion, Destination: r.DestinationVersion,
		SourceConnector: r.SourceConnector, DestinationConnector: r.DestinationConnector,
	}
	if err := stored.Unmarshal(r.PipelineSpec, v.Spec); err != nil {
		return v, err
	}
	if err := json.Unmarshal(r.Dbt, &v.Dbt); err != nil {
		return v, err
	}
	if err := json.Unmarshal(r.SparkClusters, &v.SparkClusters); err != nil {
		return v, err
	}
	return v, json.Unmarshal(r.FlinkClusters, &v.FlinkClusters)
}

// plan is how the pipeline's new version would sync, from its source's
// latest catalog, with what heal and people changed of how it runs.
func (s *Server) plan(ctx context.Context, q *db.Queries, p *planned) (*apiv1.PipelinePlan, error) {
	out, err := s.planVersion(ctx, q, p)
	if err != nil {
		return nil, err
	}
	return out, s.planRuntime(ctx, q, p, out)
}

func (s *Server) planVersion(ctx context.Context, q *db.Queries, p *planned) (*apiv1.PipelinePlan, error) {
	out := &apiv1.PipelinePlan{Pipeline: p.name, Version: p.version}
	if p.prev != "" && p.prev != p.version {
		row, err := q.GetSyncSpec(ctx, db.GetSyncSpecParams{OrgID: s.Tenant.Org, PipelineID: p.id, Version: p.prev})
		if err != nil {
			return nil, err
		}
		before, err := pinsOf(row)
		if err != nil {
			return nil, err
		}
		if out.Changes, err = plan.Diff(before, p.v.pins()); err != nil {
			return nil, err
		}
		out.Warnings = plan.TableChanges(before.Spec, p.v.spec)
	}
	unrunnable, notes, err := s.checkRunners(ctx, q, p.v)
	if err != nil {
		return nil, err
	}
	out.Problems, out.Notes = unrunnable, notes
	src, dst := p.v.spec.GetSource().GetRef(), p.v.spec.GetDestination().GetRef()
	var cat *apiv1.Catalog
	row, err := q.GetLatestSourceCatalog(ctx, db.GetLatestSourceCatalogParams{OrgID: s.Tenant.Org, SourceID: p.v.src.ID})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return nil, err
	default:
		cat = &apiv1.Catalog{}
		if err := stored.Unmarshal(row.Catalog, cat); err != nil {
			return nil, err
		}
	}
	answer, err := s.planSQL(ctx, q, p, cat, out)
	if err != nil {
		return nil, err
	}
	caps, known, engine, err := s.capabilities(ctx, q, p.v.dst)
	if err != nil {
		return nil, err
	}
	workers := planWorkers(p.v.spec, cat, answer, caps, known, engine, out)
	if err := s.planJob(ctx, q, p, workers, out); err != nil {
		return nil, err
	}
	for _, c := range []struct {
		kind, ref, digest string
		spec              []byte
	}{{"source", p.v.spec.GetSource().GetRef(), p.v.src.ConnectorDigest, p.v.src.Spec}, {"destination", p.v.spec.GetDestination().GetRef(), p.v.dst.ConnectorDigest, p.v.dst.Spec}} {
		var cfg apiv1.ConnectorConfig
		if c.digest == "" || stored.Unmarshal(c.spec, &cfg) != nil {
			continue
		}
		if name, ref := connectorhost.SplitRef(cfg.GetConnector()); ref == "" {
			out.Warnings = append(out.Warnings, &apiv1.PlanWarning{Message: fmt.Sprintf(
				"%s %q names connector %s without a version, so applying it again may pin a newer one; %s@MAJOR keeps to one major version", c.kind, c.ref, name, name)})
		}
	}
	if !known {
		out.Notes = append(out.Notes, fmt.Sprintf("the control plane doesn't know destination %q's capabilities, so only the runner checks delivery, before each sync", dst))
		return out, nil
	}
	switch {
	case cat == nil:
		out.Notes = append(out.Notes, fmt.Sprintf("source %q hasn't been discovered, so the plan checks only the delivery settings (openetl discover %s)", src, src))
	case row.SourceVersion != p.v.src.Version:
		out.Notes = append(out.Notes, fmt.Sprintf("source %q was last discovered with another config, and the plan uses that catalog (openetl discover %s)", src, src))
	}
	streams, problems, warnings := plan.PipelineSQL(p.v.spec, cat, caps, answer)
	out.Streams, out.Warnings = streams, append(out.Warnings, warnings...)
	for _, e := range problems {
		out.Problems = append(out.Problems, e.Error())
	}
	return out, nil
}

func (s *Server) GetPipelinePlan(ctx context.Context, req *connect.Request[apiv1.GetPipelinePlanRequest]) (*connect.Response[apiv1.GetPipelinePlanResponse], error) {
	_, p, err := s.getPipeline(ctx, req.Msg.GetName())
	if err != nil {
		return nil, err
	}
	out, err := s.planAt(ctx, req.Msg.GetName(), p.ID, p.Version)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&apiv1.GetPipelinePlanResponse{Plan: out}), nil
}

// planAt plans the pipeline name's version, current or not.
func (s *Server) planAt(ctx context.Context, name string, id uuid.UUID, version string) (*apiv1.PipelinePlan, error) {
	row, err := s.Store.GetSyncSpec(ctx, db.GetSyncSpecParams{OrgID: s.Tenant.Org, PipelineID: id, Version: version})
	if err != nil {
		return nil, err
	}
	v, err := pinsOf(row)
	if err != nil {
		return nil, err
	}
	return s.plan(ctx, s.Store.Queries, &planned{id: id, name: name, version: version, v: &pinned{
		spec:      v.Spec,
		dataPlane: row.DataPlaneID,
		src:       db.Source{ID: row.SourceID, Version: row.SourceVersion, Spec: row.SourceSpec, ConnectorDigest: row.SourceConnector},
		dst:       db.Destination{Spec: row.DestinationSpec, ConnectorDigest: row.DestinationConnector},
	}})
}

// refuse fails if the plan of a pipeline the Apply creates or changes has
// problems.
func refuse(ch *changes, plans []*apiv1.PipelinePlan) error {
	var lines []string
	for i, p := range ch.pipelines {
		if p.action == apiv1.ApplyAction_APPLY_ACTION_UNCHANGED {
			continue
		}
		for _, problem := range plans[i].GetProblems() {
			lines = append(lines, p.name+": "+problem)
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fail(apiv1.ErrorReason_PLAN_FAILED, "the plan fails, so nothing was applied:\n%s", strings.Join(lines, "\n"))
}

// planWorkers is how many workers the job's attempts run on, as far as the
// spec, the destination and the catalog say, with a warning for why a job
// that asks for workers runs on one pod, and for each stream an attempt
// reads on one worker. What the plan can't check, the attempt's coordinator
// does, which places the attempt again on one pod if it must.
func planWorkers(sp *apiv1.PipelineSpec, cat *apiv1.Catalog, answer *sqlplan.Answer, caps destination.Capabilities, known, engine bool, out *apiv1.PipelinePlan) int {
	asked := int(sp.GetResources().GetWorkers())
	if asked <= 1 {
		return 0
	}
	if !known {
		out.Notes = append(out.Notes, fmt.Sprintf("resources.workers asks for %d workers, and the control plane doesn't know the destination's capabilities, so each attempt's coordinator checks that it can run on them, and runs it on one pod if not", asked))
		return asked
	}
	workers, why, oneWorker := plan.Workers(sp, cat, caps, engine, answer)
	if why != "" {
		out.Warnings = append(out.Warnings, &apiv1.PlanWarning{Message: onePodWarning(asked, why)})
		return 0
	}
	if cat == nil {
		out.Notes = append(out.Notes, "the source hasn't been discovered, so the plan can't say which streams an attempt reads on one worker")
	}
	out.Warnings = append(out.Warnings, oneWorker...)
	return workers
}

func onePodWarning(asked int, why string) string {
	return fmt.Sprintf("resources.workers asks for %d workers, and the job runs on one pod: %s", asked, why)
}
