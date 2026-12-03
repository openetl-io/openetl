package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	dataplanev1 "github.com/openetl-io/openetl/gen/openetl/dataplane/v1"
	"github.com/openetl-io/openetl/internal/connectorhost"
	"github.com/openetl-io/openetl/internal/connectorhost/external"
	"github.com/openetl-io/openetl/internal/oci"
	"github.com/openetl-io/openetl/internal/pkgcatalog"
	"github.com/openetl-io/openetl/internal/platform/ints"
	"github.com/openetl-io/openetl/internal/spec"
	"github.com/openetl-io/openetl/internal/store/db"
	"github.com/openetl-io/openetl/sdk/go/configschema"
)

// PackageOptions are how the control plane reaches registries and GitHub,
// through Server.Downloads.
type PackageOptions struct {
	// Registry hosts reached over plain HTTP, besides loopback ones.
	PlainHTTP []string
	// Empty: GitHub's.
	GitHubAPI string
	// Where official packages come from; empty: the official registry
	// namespace and repository.
	Official []string
}

// catalog is the org's catalog, reached through q.
func (s *Server) catalog(q *db.Queries) (*pkgcatalog.Catalog, error) {
	if s.Downloads == nil {
		return nil, fail(apiv1.ErrorReason_SERVER_NOT_CONFIGURED, "this server doesn't reach registries or GitHub")
	}
	return &pkgcatalog.Catalog{
		Queries: q, Org: s.Tenant.Org, Secrets: s.Secrets, HTTP: s.Downloads,
		GitHubAPI: s.Packages.GitHubAPI, PlainHTTP: s.Packages.PlainHTTP, Official: s.Packages.Official,
		Logger: s.log().With("component", "catalog"),
	}, nil
}

func sourceName(name string) string { return "connectorSources/" + name }

func (s *Server) applyConnectorSource(ctx context.Context, q *db.Queries, doc *spec.Document, ch *changes) (*apiv1.AppliedResource, error) {
	sp := doc.ConnectorSource
	res := &apiv1.AppliedResource{Kind: doc.Kind, Name: sourceName(doc.Name)}
	if sp.GetSecret() != "" {
		ws, secret, _ := strings.Cut(strings.TrimPrefix(sp.GetSecret(), "workspaces/"), "/secrets/")
		wsID, err := s.workspace(ctx, q, ws)
		if err != nil {
			return nil, err
		}
		r, err := q.GetSecret(ctx, db.GetSecretParams{OrgID: s.Tenant.Org, WorkspaceID: wsID, Name: secret})
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return nil, fail(apiv1.ErrorReason_REFERENCE_NOT_FOUND, "secret %s doesn't exist; set it with openetl secret set", sp.GetSecret())
		case err != nil:
			return nil, err
		case r.Ref != nil:
			return nil, fail(apiv1.ErrorReason_INVALID_DOCUMENT, "secret %s is a reference that runners read, and the control plane lists sources with it, so it must hold its value", sp.GetSecret())
		}
	}
	cur, err := q.GetConnectorSource(ctx, db.GetConnectorSourceParams{OrgID: s.Tenant.Org, Name: doc.Name})
	switch {
	case err == nil && cur.Url == sp.GetUrl() && cur.Username == sp.GetUsername() && cur.Secret == sp.GetSecret():
		res.Action = apiv1.ApplyAction_APPLY_ACTION_UNCHANGED
		return res, nil
	case err == nil && cur.Official && cur.Url != sp.GetUrl():
		return nil, fail(apiv1.ErrorReason_INVALID_DOCUMENT, "%s is the official connectors' source, whose URL doesn't change; delete it to stop listing them", res.Name)
	case err != nil && !errors.Is(err, pgx.ErrNoRows):
		return nil, err
	}
	created, err := q.UpsertConnectorSource(ctx, db.UpsertConnectorSourceParams{
		OrgID: s.Tenant.Org, Name: doc.Name, Url: sp.GetUrl(), Username: sp.GetUsername(), Secret: sp.GetSecret(),
	})
	if err != nil {
		return nil, err
	}
	res.Action = apiv1.ApplyAction_APPLY_ACTION_UPDATED
	if created {
		res.Action = apiv1.ApplyAction_APPLY_ACTION_CREATED
	}
	ch.listSources = append(ch.listSources, doc.Name)
	return res, nil
}

// ListNewSources lists the connected sources into the catalog, so that names,
// the ones just connected or changed, show before the next refresh. It logs
// a failure, unless ctx was canceled.
func (s *Server) ListNewSources(ctx context.Context, names []string) {
	if len(names) == 0 || s.Downloads == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	c, err := s.catalog(s.Store.Queries)
	if err != nil {
		return
	}
	if _, err := c.Refresh(ctx); err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		s.log().Warn("listing connector sources failed", "sources", names, "err", err)
	}
}

// listSourcesSoon lists sources an apply connected or changed, in the
// background.
func (s *Server) listSourcesSoon(names []string) {
	if len(names) > 0 {
		go s.ListNewSources(context.Background(), names)
	}
}

func (s *Server) ListConnectorSources(ctx context.Context, req *connect.Request[apiv1.ListConnectorSourcesRequest]) (*connect.Response[apiv1.ListConnectorSourcesResponse], error) {
	after, n, err := page(req.Msg.GetPageSize(), req.Msg.GetPageToken())
	if err != nil {
		return nil, err
	}
	rows, err := s.Store.ListConnectorSourcesPage(ctx, db.ListConnectorSourcesPageParams{OrgID: s.Tenant.Org, After: after, MaxRows: n})
	if err != nil {
		return nil, err
	}
	res := &apiv1.ListConnectorSourcesResponse{}
	if len(rows) == int(n) {
		rows = rows[:n-1]
		res.NextPageToken = nextToken(rows[len(rows)-1].Name)
	}
	all := make([]db.ListConnectorSourcesRow, len(rows))
	for i, r := range rows {
		all[i] = db.ListConnectorSourcesRow(r)
	}
	res.Sources = connectorSourcesOut(all)
	return connect.NewResponse(res), nil
}

// connectorSources is every connector source of the org.
func (s *Server) connectorSources(ctx context.Context) ([]*apiv1.ConnectorSource, error) {
	rows, err := s.Store.ListConnectorSources(ctx, s.Tenant.Org)
	if err != nil {
		return nil, err
	}
	return connectorSourcesOut(rows), nil
}

func connectorSourcesOut(rows []db.ListConnectorSourcesRow) []*apiv1.ConnectorSource {
	out := make([]*apiv1.ConnectorSource, len(rows))
	for i, r := range rows {
		cs := &apiv1.ConnectorSource{
			Name: sourceName(r.Name), Official: r.Official, Error: r.Error, Packages: r.Packages,
			Spec: &apiv1.ConnectorSourceSpec{Url: r.Url, Username: r.Username, Secret: r.Secret},
		}
		if r.RefreshTime != nil {
			cs.RefreshTime = timestamppb.New(*r.RefreshTime)
		}
		if r.ErrorTime != nil {
			cs.ErrorTime = timestamppb.New(*r.ErrorTime)
		}
		out[i] = cs
	}
	return out
}

func (s *Server) DeleteConnectorSource(ctx context.Context, req *connect.Request[apiv1.DeleteConnectorSourceRequest]) (*connect.Response[apiv1.DeleteConnectorSourceResponse], error) {
	name, ok := strings.CutPrefix(req.Msg.GetName(), "connectorSources/")
	if !ok || !spec.ValidName(name) {
		return nil, fail(apiv1.ErrorReason_INVALID_NAME, "name %q isn't connectorSources/{source}", req.Msg.GetName())
	}
	audit(ctx).touched(req.Msg.GetName())
	n, err := s.Store.DeleteConnectorSource(ctx, db.DeleteConnectorSourceParams{OrgID: s.Tenant.Org, Name: name})
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, notFound("%s doesn't exist", req.Msg.GetName())
	}
	return connect.NewResponse(&apiv1.DeleteConnectorSourceResponse{}), nil
}

func (s *Server) RefreshCatalog(ctx context.Context, _ *connect.Request[apiv1.RefreshCatalogRequest]) (*connect.Response[apiv1.RefreshCatalogResponse], error) {
	c, err := s.catalog(s.Store.Queries)
	if err != nil {
		return nil, err
	}
	if _, err := c.Refresh(ctx); err != nil {
		return nil, err
	}
	sources, err := s.connectorSources(ctx)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&apiv1.RefreshCatalogResponse{Sources: sources}), nil
}

func catalogPackage(r db.GetCatalogPackageRow) *apiv1.CatalogPackage {
	owner, _ := spec.SplitName(r.Package)
	p := &apiv1.CatalogPackage{
		Name: "catalog/" + r.Source + "/" + r.Package, Source: sourceName(r.Source), Package: r.Package, Title: r.Title,
		Version: r.Version, Author: r.Author, Description: r.Description, License: r.License, Repository: r.Repository,
		Docs: r.Docs, Roles: r.Roles, Tags: r.Tags, Reference: r.Reference,
		Official: r.OfficialSource && owner == spec.OfficialOwner, Impostor: !r.OfficialSource && owner == spec.OfficialOwner,
	}
	if r.LogoDigest != nil {
		p.Logo = pkgcatalog.LogoPath(*r.LogoDigest)
	}
	for _, v := range r.Applied {
		if p.AppliedVersion == "" || oci.Newer(v, p.AppliedVersion) {
			p.AppliedVersion = v
		}
	}
	p.UpdateAvailable = p.AppliedVersion != "" && spec.CompareVersions(p.Version, p.AppliedVersion) > 0
	return p
}

// ListCatalog lists the connected sources' packages, by package and then
// source, and then the manual ones, by package. A page token is
// "c PACKAGE SOURCE" after a source's package, and "m PACKAGE" after a
// manual one, or "m " before the first.
func (s *Server) ListCatalog(ctx context.Context, req *connect.Request[apiv1.ListCatalogRequest]) (*connect.Response[apiv1.ListCatalogResponse], error) {
	after, n, err := page(req.Msg.GetPageSize(), req.Msg.GetPageToken())
	if err != nil {
		return nil, err
	}
	phase, key, _ := strings.Cut(after, " ")
	out := &apiv1.ListCatalogResponse{}
	switch phase {
	case "", "c":
		pkg, source, ok := strings.Cut(key, " ")
		if phase == "c" && !ok {
			return nil, badPageToken()
		}
		rows, err := s.Store.ListCatalog(ctx, db.ListCatalogParams{OrgID: s.Tenant.Org, AfterPackage: pkg, AfterSource: source, MaxRows: n})
		if err != nil {
			return nil, err
		}
		if len(rows) == int(n) {
			rows = rows[:n-1]
			last := rows[len(rows)-1]
			out.NextPageToken = nextToken("c " + last.Package + " " + last.Source)
		}
		for _, r := range rows {
			out.Packages = append(out.Packages, catalogPackage(db.GetCatalogPackageRow(r)))
		}
		if out.NextPageToken != "" {
			return connect.NewResponse(out), nil
		}
		key = ""
	case "m":
	default:
		return nil, badPageToken()
	}
	left := n - ints.Int32(len(out.Packages))
	manual, err := s.manualPackages(ctx, key, nil, left)
	if err != nil {
		return nil, err
	}
	if len(manual) == int(left) {
		manual = manual[:left-1]
		if len(manual) > 0 {
			key = manual[len(manual)-1].GetPackage()
		}
		out.NextPageToken = nextToken("m " + key)
	}
	out.Packages = append(out.Packages, manual...)
	return connect.NewResponse(out), nil
}

// manualSource stands for the source in the name of a package no connected
// source lists. No source can have this name.
const manualSource = "-"

// manualPackages are the packages the org has applied that no connected
// source lists, each at its highest applied version, sorted by name: the
// first limit after after, or only one if it's set.
func (s *Server) manualPackages(ctx context.Context, after string, only *string, limit int32) ([]*apiv1.CatalogPackage, error) {
	rows, err := s.Store.ListManualConnectorVersions(ctx, db.ListManualConnectorVersionsParams{OrgID: s.Tenant.Org, After: after, Only: only, MaxNames: limit})
	if err != nil {
		return nil, err
	}
	var out []*apiv1.CatalogPackage
	highest := map[string]int{}
	for _, r := range rows {
		i, seen := highest[r.Name]
		if seen && !oci.Newer(r.Version, out[i].GetVersion()) {
			continue
		}
		_, short := spec.SplitName(r.Name)
		p := &apiv1.CatalogPackage{
			Name: "catalog/" + manualSource + "/" + r.Name, Package: r.Name, Title: cmp.Or(r.Title, short), Version: r.Version, Author: r.Author,
			Description: r.Description, License: r.License, Repository: r.Repository, Docs: r.Docs, Roles: r.Roles, Tags: r.Tags,
			AppliedVersion: r.Version, Manual: true,
		}
		if r.LogoDigest != nil {
			p.Logo = pkgcatalog.LogoPath(*r.LogoDigest)
		}
		if seen {
			out[i] = p
			continue
		}
		highest[r.Name] = len(out)
		out = append(out, p)
	}
	return out, nil
}

// manualCatalogPackage is a manual package with its roles' config fields,
// from what the org applied.
func (s *Server) manualCatalogPackage(ctx context.Context, name string) (*connect.Response[apiv1.GetCatalogPackageResponse], error) {
	manual, err := s.manualPackages(ctx, "", &name, 1)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(manual, func(p *apiv1.CatalogPackage) bool { return p.GetPackage() == name })
	if i < 0 {
		return nil, notFound("catalog/%s/%s isn't in the catalog", manualSource, name)
	}
	out := &apiv1.GetCatalogPackageResponse{Package: manual[i]}
	roles, err := s.Store.ListVersionRoles(ctx, db.ListVersionRolesParams{OrgID: s.Tenant.Org, Name: name, Version: manual[i].GetVersion()})
	if err != nil {
		return nil, err
	}
	for _, r := range roles {
		a, err := s.Store.GetArtifact(ctx, db.GetArtifactParams{OrgID: s.Tenant.Org, Digest: r.Digest})
		if err != nil {
			return nil, err
		}
		v, err := connectorhost.ParseVersion(a.Content)
		if err != nil {
			return nil, fmt.Errorf("%s %s's %s: %w", name, manual[i].GetVersion(), r.Role, err)
		}
		role := configForm(v.Roles[r.Role].Role)
		role.Role = r.Role
		out.Roles = append(out.Roles, role)
	}
	return connect.NewResponse(out), nil
}

func (s *Server) GetCatalogPackage(ctx context.Context, req *connect.Request[apiv1.GetCatalogPackageRequest]) (*connect.Response[apiv1.GetCatalogPackageResponse], error) {
	parts := strings.Split(req.Msg.GetName(), "/")
	if len(parts) != 4 || parts[0] != "catalog" || (parts[1] != manualSource && !spec.ValidName(parts[1])) || !spec.ValidPackageName(parts[2]+"/"+parts[3]) {
		return nil, fail(apiv1.ErrorReason_INVALID_NAME, "name %q isn't catalog/{source}/{owner}/{name}", req.Msg.GetName())
	}
	if parts[1] == manualSource {
		return s.manualCatalogPackage(ctx, parts[2]+"/"+parts[3])
	}
	r, err := s.Store.GetCatalogPackage(ctx, db.GetCatalogPackageParams{OrgID: s.Tenant.Org, Source: parts[1], Package: parts[2] + "/" + parts[3]})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, notFound("%s isn't in the catalog", req.Msg.GetName())
	}
	if err != nil {
		return nil, err
	}
	out := &apiv1.GetCatalogPackageResponse{Package: catalogPackage(r)}
	c, err := s.catalog(s.Store.Queries)
	if err != nil {
		return nil, err
	}
	doc, err := c.Descriptor(ctx, r)
	if err != nil {
		return nil, fail(apiv1.ErrorReason_REGISTRY_UNAVAILABLE, "%s's descriptor: %w", r.Reference, err)
	}
	for _, role := range doc.Descriptor.Kinds() {
		r := configForm(doc.Descriptor.Roles[role])
		r.Role = role
		out.Roles = append(out.Roles, r)
	}
	return connect.NewResponse(out), nil
}

// configForm is a role's config form, from its JSON Schema: its top-level
// fields, in the schema's order, and its groups.
func configForm(r *spec.Role) *apiv1.CatalogRole {
	schema := r.Spec.GetConfigSchema()
	if r.Manifest != nil {
		var m struct {
			Config json.RawMessage `json:"config"`
		}
		if json.Unmarshal(r.Manifest, &m) != nil {
			return &apiv1.CatalogRole{}
		}
		schema = m.Config
	}
	form, err := configschema.ReadForm(schema)
	if err != nil {
		return &apiv1.CatalogRole{}
	}
	secret := map[string]bool{}
	if paths, err := external.SecretProperties(schema); err == nil {
		for _, p := range paths {
			secret[p] = true
		}
	}
	out := &apiv1.CatalogRole{Config: configFields(form.Fields, secret)}
	for _, g := range form.Groups {
		out.Groups = append(out.Groups, &apiv1.ConfigGroup{Id: g.ID, Title: g.Title, Description: g.Description})
	}
	return out
}

func configFields(fs []configschema.Field, secret map[string]bool) []*apiv1.ConfigField {
	var out []*apiv1.ConfigField
	for _, f := range fs {
		c := &apiv1.ConfigField{
			Name: f.Name, Path: f.Path, Type: f.Type, Title: f.Title, Description: f.Description, Required: f.Required,
			Secret: f.Secret || secret[f.Path], Default: string(f.Default), Group: f.Group, Advanced: f.Advanced, Deprecated: f.Deprecated,
			Format: f.Format, Minimum: f.Minimum, Maximum: f.Maximum, Pattern: f.Pattern, Items: f.Items,
			Fields: configFields(f.Fields, secret),
		}
		for _, o := range f.Options {
			c.Options = append(c.Options, &apiv1.ConfigOption{Value: string(o.Value), Title: o.Title, Description: o.Description})
		}
		for _, w := range f.When {
			cond := &apiv1.ConfigCondition{Field: w.Field}
			for _, v := range w.Values {
				cond.Values = append(cond.Values, string(v))
			}
			c.When = append(c.When, cond)
		}
		for _, e := range f.Examples {
			c.Examples = append(c.Examples, string(e))
		}
		out = append(out, c)
	}
	return out
}

// serveLogo serves a logo artifact by digest, to anyone: a third party's
// image, sandboxed so an SVG opened directly runs nothing.
func (s *Server) serveLogo(w http.ResponseWriter, r *http.Request) {
	digest := r.PathValue("digest")
	if !strings.HasPrefix(digest, "sha256:") || len(digest) != len("sha256:")+64 {
		http.NotFound(w, r)
		return
	}
	l, err := s.Store.GetLogo(r.Context(), db.GetLogoParams{OrgID: s.Tenant.Org, Digest: digest})
	if err != nil {
		http.NotFound(w, r)
		return
	}
	h := w.Header()
	h.Set("Content-Type", l.MediaType)
	h.Set("Content-Security-Policy", "sandbox; default-src 'none'; style-src 'unsafe-inline'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Cross-Origin-Resource-Policy", "same-origin")
	h.Set("Cache-Control", "public, max-age=31536000, immutable")
	_, _ = w.Write(l.Content)
}

func (s *Server) GetFetchCredential(ctx context.Context, req *connect.Request[dataplanev1.GetFetchCredentialRequest]) (*connect.Response[dataplanev1.GetFetchCredentialResponse], error) {
	u := req.Msg.GetUrl()
	if !strings.HasPrefix(u, oci.Scheme) && !strings.HasPrefix(u, "https://github.com/") {
		return nil, invalid("url %q isn't an oci:// or https://github.com/ URL", u)
	}
	c := &pkgcatalog.Catalog{Queries: s.Store.Queries, Org: s.Tenant.Org, Secrets: s.Secrets}
	cred, err := c.Credential(ctx, u)
	if err != nil {
		return nil, apiError(apiv1.ErrorReason_FETCH_CREDENTIAL_UNAVAILABLE, nil, err)
	}
	if cred.Source != "" {
		audit(ctx).touched(sourceName(cred.Source))
	}
	return connect.NewResponse(&dataplanev1.GetFetchCredentialResponse{Source: cred.Source, Username: cred.Username, Password: cred.Password}), nil
}
