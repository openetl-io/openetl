package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/orchestration"
	"github.com/openetl-io/openetl/internal/orchestration/contract"
	"github.com/openetl-io/openetl/internal/plan"
	"github.com/openetl-io/openetl/internal/sqlplan"
	"github.com/openetl-io/openetl/internal/store/db"
	"github.com/openetl-io/openetl/internal/store/stored"
	"github.com/openetl-io/openetl/internal/streamschema"
)

// SQLPlanner is implemented by ops.Ops.
type SQLPlanner interface {
	PlanSQL(ctx context.Context, in contract.PlanSQLInput) (sqlplan.Answer, error)
}

// planSQL plans the pipeline's transform.sql on a runner of its data plane,
// against the source's catalog and the pipeline's schema history, and adds
// what that gave to the plan: the transform's plan, its errors as problems,
// and its notes. It returns nil where the statements have errors, or
// couldn't be planned, which a note says.
func (s *Server) planSQL(ctx context.Context, q *db.Queries, p *planned, cat *apiv1.Catalog, out *apiv1.PipelinePlan) (*sqlplan.Answer, error) {
	if p.v.spec.GetTransform().GetSql() == nil {
		return nil, s.withoutSQL(ctx, q, p, cat, out)
	}
	if cat == nil {
		out.Notes = append(out.Notes, fmt.Sprintf("transform.sql wasn't planned: source %q hasn't been discovered, so its streams' schemas aren't known", p.v.spec.GetSource().GetRef()))
		return nil, nil
	}
	out.Notes = append(out.Notes, plan.EventTimes(p.v.spec, cat)...)
	history, err := s.inputSchemas(ctx, q, p.id)
	if err != nil {
		return nil, err
	}
	if p.applied, err = s.appliedSQLPlan(ctx, q, p); err != nil {
		return nil, err
	}
	if p.read, p.held, err = s.lastCheckpoint(ctx, q, p); err != nil {
		return nil, err
	}
	return s.planSQLWith(ctx, p, cat, history, out)
}

// withoutSQL is planSQL for a version without transform.sql: it keeps no
// operator, so it drops every one the current version keeps or dropped, and
// the plan notes each whose state the next sync drops.
func (s *Server) withoutSQL(ctx context.Context, q *db.Queries, p *planned, cat *apiv1.Catalog, out *apiv1.PipelinePlan) error {
	applied, err := s.appliedSQLPlan(ctx, q, p)
	if err != nil {
		return err
	}
	if len(applied.GetOperators()) == 0 && len(applied.GetDropped()) == 0 {
		return nil
	}
	_, held, err := s.lastCheckpoint(ctx, q, p)
	if err != nil {
		return err
	}
	_, _, notes := plan.Operators(p.v.spec, cat, &sqlplan.Answer{}, applied, nil, held)
	out.Notes = append(append(out.Notes, notes...), plan.CarriedNotes(applied, held)...)
	p.sqlPlan = plan.SQLPlan(&sqlplan.Answer{}, applied)
	return nil
}

// planSQLWith is planSQL given the streams' schemas from the pipeline's
// schema history.
func (s *Server) planSQLWith(ctx context.Context, p *planned, cat *apiv1.Catalog, history map[string][]sqlplan.Column, out *apiv1.PipelinePlan) (*sqlplan.Answer, error) {
	spec := p.v.spec
	notPlanned := func(format string, args ...any) {
		out.Notes = append(out.Notes, "transform.sql wasn't planned: "+fmt.Sprintf(format, args...))
	}
	req, unknown := plan.SQLRequest(spec, cat, history)
	if len(unknown) > 0 {
		notPlanned("the schemas of streams %s aren't known: the source declares no columns for them, and no sync has read them yet", strings.Join(unknown, ", "))
		return nil, nil
	}
	if s.Planner == nil {
		notPlanned("this server can't send it to a runner")
		return nil, nil
	}
	answer, err := s.Planner.PlanSQL(ctx, contract.PlanSQLInput{OrgID: s.Tenant.Org.String(), DataPlane: p.v.dataPlane, Request: req})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		f, ok := errors.AsType[*orchestration.Failure](err)
		switch {
		case ok && f.Code == contract.NoRunner:
			notPlanned("no runner of data plane %q took it within %s", p.v.dataPlane, contract.PlanPickup)
		case ok:
			// The request is the catalog's and the history's, not the
			// user's, so its failure is ours: apply and plan print it.
			notPlanned("a runner of data plane %q failed to plan it: %s: %s", p.v.dataPlane, f.Code, f.Message)
			out.Warnings = append(out.Warnings, &apiv1.PlanWarning{Message: fmt.Sprintf(
				"OpenETL failed to plan transform.sql, so nothing checked its statements; the fault is OpenETL's, not theirs: "+
					"a runner of data plane %q failed: %s: %s. The sync plans them when it starts, and fails with CONFIG_INVALID if they have errors.",
				p.v.dataPlane, f.Code, f.Message)})
		default:
			s.log().Error("planning transform.sql failed", "pipeline", p.name, "err", err)
			notPlanned("sending it to a runner of data plane %q failed: %v", p.v.dataPlane, err)
		}
		return nil, nil
	}
	for _, e := range answer.Errors {
		out.Problems = append(out.Problems, e.Error())
	}
	for _, n := range answer.Notes {
		out.Notes = append(out.Notes, "transform.sql:"+n.At.String()+": "+n.Message)
	}
	if len(answer.Errors) > 0 {
		return nil, nil
	}
	out.Transform = plan.Transform(spec, cat, &answer)
	ops, warnings, notes := plan.Operators(spec, cat, &answer, p.applied, p.read, p.held)
	out.Transform.Operators = ops
	out.Warnings, out.Notes = append(out.Warnings, warnings...), append(out.Notes, notes...)
	p.sqlPlan = plan.SQLPlan(&answer, p.applied)
	return &answer, nil
}

// appliedSQLPlan is what planning transform.sql gave the pipeline's current
// version, which a plan's stateful operators are compared with: the version
// before the one planned, or for a pipeline's plan, its own. It's empty for
// a new pipeline, and nil where the version has none.
func (s *Server) appliedSQLPlan(ctx context.Context, q *db.Queries, p *planned) (*apiv1.SqlPlan, error) {
	version := p.prev
	if version == "" {
		if p.action == apiv1.ApplyAction_APPLY_ACTION_CREATED {
			return &apiv1.SqlPlan{}, nil
		}
		version = p.version
	}
	row, err := q.GetSyncSpec(ctx, db.GetSyncSpecParams{OrgID: s.Tenant.Org, PipelineID: p.id, Version: version})
	if err != nil {
		return nil, err
	}
	return sqlPlanOf(row.SqlPlan)
}

// lastCheckpoint is what the pipeline's newest mirrored checkpoint says:
// the streams it has read, and the stateful operators whose state it names,
// which is nil where the checkpoint was mirrored before they were. A
// pipeline without one has read nothing and holds no state.
func (s *Server) lastCheckpoint(ctx context.Context, q *db.Queries, p *planned) (read, held map[string]bool, err error) {
	if p.action == apiv1.ApplyAction_APPLY_ACTION_CREATED {
		return nil, map[string]bool{}, nil
	}
	row, err := q.LatestCheckpointState(ctx, db.LatestCheckpointStateParams{OrgID: s.Tenant.Org, PipelineID: p.id})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, map[string]bool{}, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var streams []mirroredStream
	if err := json.Unmarshal(row.Streams, &streams); err != nil {
		return nil, nil, err
	}
	read = map[string]bool{}
	for _, st := range streams {
		read[st.Name] = true
	}
	if row.Operators != nil {
		held = map[string]bool{}
		for _, op := range row.Operators {
			held[op] = true
		}
	}
	return read, held, nil
}

// metadataColumns are the columns the engine adds to a stream. A source's
// column of one of these names is renamed, and keeps its own as its source
// name.
var metadataColumns = []string{"_openetl_id", "_openetl_op", "_openetl_seq", "_openetl_synced_at", "_openetl_deleted", "_openetl_unchanged", "_openetl_held"}

// inputSchemas are the schemas of the pipeline's source streams in its
// schema history, by stream: each one's in the newest mirrored checkpoint,
// or its newest version where that checkpoint doesn't name it.
func (s *Server) inputSchemas(ctx context.Context, q *db.Queries, pipeline uuid.UUID) (map[string][]sqlplan.Column, error) {
	rows, err := q.LatestStreamSchemas(ctx, db.LatestStreamSchemasParams{OrgID: s.Tenant.Org, PipelineID: pipeline})
	if err != nil {
		return nil, err
	}
	out := map[string][]sqlplan.Column{}
	for _, r := range rows {
		if out[r.Stream], err = inputColumns(r.Columns); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// inputColumns are a recorded schema's columns, as a statement reads them:
// under the source's names, without the metadata columns.
func inputColumns(raw []byte) ([]sqlplan.Column, error) {
	var cols []streamschema.Column
	if err := json.Unmarshal(raw, &cols); err != nil {
		return nil, err
	}
	var out []sqlplan.Column
	for _, c := range cols {
		if c.Source == "" && slices.Contains(metadataColumns, c.Name) {
			continue
		}
		out = append(out, sqlplan.Column{Name: cmp.Or(c.Source, c.Name), Type: c.Type})
	}
	return out, nil
}

// storeSQLPlan keeps what planning a new version's transform.sql gave with
// the version. A version that has one keeps it.
func (s *Server) storeSQLPlan(ctx context.Context, q *db.Queries, p *planned) error {
	if p.sqlPlan == nil || p.action == apiv1.ApplyAction_APPLY_ACTION_UNCHANGED {
		return nil
	}
	b, err := protojson.Marshal(p.sqlPlan)
	if err != nil {
		return err
	}
	return q.SetPipelineVersionSQLPlan(ctx, db.SetPipelineVersionSQLPlanParams{OrgID: s.Tenant.Org, PipelineID: p.id, Version: p.version, SqlPlan: b})
}

// sqlPlanOf is a version's stored SqlPlan; nil if it has none.
func sqlPlanOf(raw []byte) (*apiv1.SqlPlan, error) {
	if raw == nil {
		return nil, nil
	}
	out := &apiv1.SqlPlan{}
	return out, stored.Unmarshal(raw, out)
}
