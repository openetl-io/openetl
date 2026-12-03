// Package pkgref fetches the connector version a reference names:
// oci://REGISTRY/REPOSITORY[:VERSION] or @sha256:…, or
// github.com/OWNER/REPO[/PACKAGE][@VERSION]. The API resolves them for Apply,
// and the CLI for the commands that run a connector.
package pkgref

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/openetl-io/openetl/internal/github"
	"github.com/openetl-io/openetl/internal/oci"
	"github.com/openetl-io/openetl/internal/spec"
)

// OfficialURL is where the official connectors are published.
const OfficialURL = "oci://ghcr.io/openetl-io/openetl-connectors"

// OfficialRepository is the official connectors' GitHub repository.
const OfficialRepository = "https://github.com/openetl-io/openetl-connectors"

// Is reports whether s is a reference rather than a path.
func Is(s string) bool {
	return strings.HasPrefix(s, oci.Scheme) || strings.HasPrefix(s, "github.com/")
}

// Covers reports whether a source's URL covers url: url is it, or below it.
func Covers(source, url string) bool {
	return url == source || strings.HasPrefix(url, source+"/") || strings.HasPrefix(url, source+":") || strings.HasPrefix(url, source+"@")
}

// Resolved is a connector version a reference names.
type Resolved struct {
	// The descriptor, YAML or JSON.
	Content []byte
	// The manifest's oci:// URL by digest, or the release's page.
	Provenance string
}

// Resolver fetches what references name.
type Resolver struct {
	OCI *oci.Client
	// A client for repository's releases, an https://github.com/OWNER/REPO.
	GitHub func(ctx context.Context, repository string) (*github.Client, error)
	// Where official packages may come from. Empty: OfficialURL and
	// OfficialRepository.
	Official []string
	// The name of the connected source that covers location, an
	// unversioned reference's Location; empty when none does. Nil: every
	// reference names its version.
	Source func(ctx context.Context, location string) (string, error)
	// What an unversioned reference's version has to run on: one of its
	// roles' requirements met, and read whole. Zero: any version does.
	Platform spec.Platform
}

// Resolve fetches the connector version reference names. A reference
// without a version takes the newest version that the connected source
// covering it offers, as Newest orders them, of those that parse and that
// Platform can use; it tries at most MaxTried. A package under the reserved
// openetl owner must come from where the official packages are published.
func (r Resolver) Resolve(ctx context.Context, reference string) (*Resolved, error) {
	if !Unversioned(reference) {
		out, where, err := r.fetch(ctx, reference)
		if err != nil {
			return nil, err
		}
		if _, err := r.check(reference, where, out.Content); err != nil {
			return nil, err
		}
		return out, nil
	}
	versions, source, err := r.versions(ctx, reference)
	if err != nil {
		return nil, err
	}
	var skipped []string
	for _, v := range versions[:min(len(versions), MaxTried)] {
		at := WithVersion(reference, v)
		out, where, err := r.fetch(ctx, at)
		if err != nil {
			return nil, err
		}
		doc, err := r.check(at, where, out.Content)
		if err == nil {
			why := r.usable(doc)
			if why == "" {
				return out, nil
			}
			err = errors.New(why)
		}
		skipped = append(skipped, fmt.Sprintf("%s: %v", v, err))
	}
	return nil, fmt.Errorf("%s names no version, and of the versions connector source %s offers, none this openetl can use was among the newest %d: %s",
		reference, source, MaxTried, strings.Join(skipped, "; "))
}

// MaxTried is how many of a package's newest versions an unversioned
// reference tries.
const MaxTried = 10

// usable is why r.Platform can't use any of doc's roles, or "".
func (r Resolver) usable(doc *spec.Document) string {
	if r.Platform.Release == "" {
		return ""
	}
	var why string
	for _, name := range doc.Descriptor.Kinds() {
		role := doc.Descriptor.Roles[name]
		reason := r.Platform.Unmet(role.Requires, "this openetl")
		if reason == "" && role.Unsupported != nil {
			reason = role.Unsupported.Error()
		}
		if reason == "" {
			return ""
		}
		why = cmp.Or(why, fmt.Sprintf("its %s: %s", name, reason))
	}
	return why
}

// fetch downloads the descriptor a versioned reference names, and says
// where from.
func (r Resolver) fetch(ctx context.Context, reference string) (*Resolved, string, error) {
	var out *Resolved
	var where string
	switch {
	case strings.HasPrefix(reference, oci.Scheme):
		ref, err := oci.Parse(reference)
		if err != nil {
			return nil, "", err
		}
		p, err := r.OCI.Pull(ctx, ref)
		if err != nil {
			return nil, "", err
		}
		where = ref.Repo().String()
		out = &Resolved{Content: p.Descriptor, Provenance: ref.Repo().At(p.Manifest.Descriptor.Digest.String()).String()}
	case strings.HasPrefix(reference, "github.com/"):
		ref, ok := github.ParseRef(reference)
		if !ok {
			return nil, "", fmt.Errorf("%q isn't github.com/OWNER/REPO[/PACKAGE][@VERSION]", reference)
		}
		gh, err := r.GitHub(ctx, ref.Repository())
		if err != nil {
			return nil, "", err
		}
		rel, err := gh.ReleaseByTag(ctx, ref.Owner, ref.Repo, ref.Tag())
		if err != nil {
			return nil, "", err
		}
		a, err := descriptorAsset(rel, ref.Package)
		if err != nil {
			return nil, "", fmt.Errorf("%s: %w", reference, err)
		}
		var buf bytes.Buffer
		if err := gh.Download(ctx, a, &buf, oci.MaxManifest); err != nil {
			return nil, "", err
		}
		where = ref.Repository()
		out = &Resolved{Content: buf.Bytes(), Provenance: rel.HTMLURL}
	default:
		return nil, "", fmt.Errorf("%q isn't an oci:// or github.com/ reference", reference)
	}
	return out, where, nil
}

// check parses the descriptor fetched from where.
func (r Resolver) check(reference, where string, content []byte) (*spec.Document, error) {
	doc, err := spec.Parse(content)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", reference, err)
	}
	if doc.Kind != spec.KindConnector {
		return nil, fmt.Errorf("%s is a %s, not a Connector", reference, doc.Kind)
	}
	if owner, _ := spec.SplitName(doc.Name); owner == spec.OfficialOwner && !r.official(where) {
		return nil, fmt.Errorf("%s names %s, and the %s owner is reserved for the official connectors, which aren't published there", reference, doc.Name, spec.OfficialOwner)
	}
	return doc, nil
}

// releasePages bounds a GitHub repository's listing: 1,000 releases.
const releasePages = 10

// ErrNoVersion is Newest's error when no version is a candidate.
var ErrNoVersion = errors.New("no version to choose")

// Newest orders the versions a reference without one tries, among a
// package's versions: its stable versions, highest first by semantic-version
// order, or its prereleases when none is stable. Strings that aren't semantic
// versions are left out.
func Newest(versions []string) ([]string, error) {
	var stable, pre []string
	for _, v := range versions {
		switch {
		case !spec.ValidVersion(v):
		case spec.Prerelease(v):
			pre = append(pre, v)
		default:
			stable = append(stable, v)
		}
	}
	if len(stable) == 0 {
		stable = pre
	}
	if len(stable) == 0 {
		return nil, ErrNoVersion
	}
	slices.SortFunc(stable, func(a, b string) int { return spec.CompareVersions(b, a) })
	return slices.Compact(stable), nil
}

// Unversioned reports whether reference names a package without a version:
// oci://REGISTRY/REPOSITORY, or github.com/OWNER/REPO[/PACKAGE].
func Unversioned(reference string) bool {
	if r, err := oci.Parse(reference); err == nil {
		return r.Reference() == ""
	}
	r, ok := github.ParsePackageRef(reference)
	return ok && r.Version == ""
}

// Location is where an unversioned reference's package is published: its
// oci:// repository, or its https://github.com/OWNER/REPO.
func Location(reference string) string {
	if r, err := oci.Parse(reference); err == nil {
		return r.Repo().String()
	}
	r, _ := github.ParsePackageRef(reference)
	return r.Repository()
}

// versions are the versions an unversioned reference tries, newest first,
// of those the connected source covering it offers, and the source's name.
func (r Resolver) versions(ctx context.Context, reference string) ([]string, string, error) {
	add := "@VERSION"
	if strings.HasPrefix(reference, oci.Scheme) {
		add = ":VERSION or @sha256:…"
	}
	if r.Source == nil {
		return nil, "", fmt.Errorf("%s names no version: add %s", reference, add)
	}
	source, err := r.Source(ctx, Location(reference))
	if err != nil {
		return nil, "", err
	}
	if source == "" {
		return nil, "", fmt.Errorf("%s names no version, and no connected source covers it: add %s, or connect its registry namespace or repository with a ConnectorSource", reference, add)
	}
	versions, err := r.Versions(ctx, reference)
	if err != nil {
		return nil, "", err
	}
	ordered, err := Newest(versions)
	if errors.Is(err, ErrNoVersion) {
		return nil, "", fmt.Errorf("%s names no version, and connector source %s offers none of it", reference, source)
	}
	return ordered, source, err
}

// WithVersion is an unversioned reference at version.
func WithVersion(reference, version string) string {
	if r, err := oci.Parse(reference); err == nil {
		return r.At(version).String()
	}
	r, _ := github.ParsePackageRef(reference)
	r.Version = version
	return r.String()
}

// Versions lists the versions of the package an unversioned reference
// names: its repository's tags that are semantic versions, or the
// releases whose tags are the package's and that have its descriptor.
func (r Resolver) Versions(ctx context.Context, reference string) ([]string, error) {
	if ref, err := oci.Parse(reference); err == nil {
		tags, err := r.OCI.Tags(ctx, ref.Repo())
		if oci.NotFound(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return slices.DeleteFunc(tags, func(t string) bool { return !spec.ValidVersion(t) }), nil
	}
	ref, ok := github.ParsePackageRef(reference)
	if !ok {
		return nil, fmt.Errorf("%q isn't oci://REGISTRY/REPOSITORY or github.com/OWNER/REPO[/PACKAGE]", reference)
	}
	gh, err := r.GitHub(ctx, ref.Repository())
	if err != nil {
		return nil, err
	}
	releases, err := gh.Releases(ctx, ref.Owner, ref.Repo, releasePages)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, rel := range releases {
		v, ok := strings.CutPrefix(rel.TagName, ref.TagPrefix())
		if !ok || rel.Draft || !spec.ValidVersion(v) {
			continue
		}
		if _, err := descriptorAsset(&rel, ref.Package); err == nil {
			out = append(out, v)
		}
	}
	return out, nil
}

// official reports whether url is one official packages may come from.
func (r Resolver) official(url string) bool {
	official := r.Official
	if len(official) == 0 {
		official = []string{OfficialURL, OfficialRepository}
	}
	for _, o := range official {
		if Covers(o, url) {
			return true
		}
	}
	return false
}

// descriptorAsset is a release's descriptor: PACKAGE.connector.yaml, or its
// one *.connector.yaml when pkg is empty.
func descriptorAsset(rel *github.Release, pkg string) (github.Asset, error) {
	if pkg != "" {
		if a, ok := rel.Asset(pkg + ".connector.yaml"); ok {
			return a, nil
		}
		return github.Asset{}, fmt.Errorf("release %s has no %s.connector.yaml", rel.TagName, pkg)
	}
	var found []github.Asset
	for _, a := range rel.Assets {
		if strings.HasSuffix(a.Name, ".connector.yaml") {
			found = append(found, a)
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return github.Asset{}, fmt.Errorf("release %s has no *.connector.yaml", rel.TagName)
	}
	return github.Asset{}, fmt.Errorf("release %s has %d descriptors; name the package, github.com/OWNER/REPO/PACKAGE@VERSION", rel.TagName, len(found))
}
