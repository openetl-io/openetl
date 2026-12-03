package connectorhost

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openetl-io/openetl/internal/netguard"
	"github.com/openetl-io/openetl/internal/platform/errs"
	"github.com/openetl-io/openetl/internal/spec"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

func testDescriptor(bins map[string]spec.Binary) *spec.Descriptor {
	return &spec.Descriptor{Roles: map[string]*spec.Role{spec.RoleSource: {Binaries: bins, Spec: &protocolv1.SpecResponse{
		ProtocolVersion: "v1",
		Kind:            protocolv1.ConnectorKind_CONNECTOR_KIND_SOURCE,
		Egress:          &protocolv1.Egress{Tier: protocolv1.EgressTier_EGRESS_TIER_RAW},
		ConfigSchema:    []byte(`{"type": "object", "required": ["dsn"], "properties": {"dsn": {"type": "string", "x-secret": true}}}`),
		Source:          &protocolv1.SourceCapabilities{},
	}}}}
}

var testInfo = spec.Info{Repository: "https://example.com/pg"}

func TestParseVersion(t *testing.T) {
	m, err := ParseVersion([]byte(acme))
	if err != nil {
		t.Fatal(err)
	}
	if r := m.Roles["source"]; r == nil || len(m.Roles) != 1 || !m.OneRole || m.Name != "openetl/acme" || m.Version != "0.1.0" || r.Manifest == nil || Runnable(r.Role) != "" || m.Digest != Digest([]byte(acme)) {
		t.Fatalf("manifest version = %+v", m)
	}
	pinned := map[string]spec.Binary{"linux/amd64": {URL: "https://example.com/source-pg", Digest: "sha256:" + strings.Repeat("0", 64)}}
	info := spec.Info{Author: "Example", Logo: "https://example.com/pg.svg", ReleaseTag: "source-pg/v1.0.0", Repository: "https://example.com/pg"}
	b, err := spec.EncodeDescriptor("pg", "1.0.0", info, testDescriptor(pinned))
	if err != nil {
		t.Fatal(err)
	}
	d, err := ParseVersion(b)
	if err != nil {
		t.Fatal(err)
	}
	if r := d.Roles["source"]; r == nil || len(d.Roles) != 1 || d.OneRole || d.Name != "openetl/pg" || r.Spec == nil || !reflect.DeepEqual(d.Info, info) {
		t.Fatalf("descriptor version = %+v", d)
	}
	unpinned, _ := spec.EncodeDescriptor("pg", "1.0.0", testInfo, testDescriptor(map[string]spec.Binary{"linux/amd64": {URL: "https://example.com/source-pg"}}))
	if _, err := ParseVersion(unpinned); err == nil || !strings.Contains(err.Error(), "no digest") {
		t.Errorf("a descriptor with a binary unpinned: %v", err)
	}

	env := Env{}.With(m, "source").With(d, "source")
	if _, err := NewSource("pg", []byte(`{"dsn": "postgres://x"}`), env); err != nil {
		t.Errorf("a valid config: %v", err)
	}
	if _, err := NewSource("pg", []byte(`{}`), env); errs.CodeOf(err) != errs.ConfigInvalid {
		t.Errorf("a config without its dsn: %v", err)
	}
	if _, err := NewSource("acme", []byte(`{"base_url": "https://x", "api_key": "k"}`), env); err != nil {
		t.Errorf("the manifest: %v", err)
	}
	if _, err := NewDestination("pg", nil, env); err == nil || !strings.Contains(err.Error(), "unknown destination") {
		t.Errorf("a source descriptor as a destination: %v", err)
	}
	if _, err := NewSource("other", nil, env); err == nil || !strings.Contains(err.Error(), "acme, faker, pg") {
		t.Errorf("unknown source: %v", err)
	}

	builtin, _ := spec.EncodeDescriptor("faker", "1.0.0", testInfo, testDescriptor(pinned))
	if _, err := ParseVersion(builtin); err == nil {
		t.Error("a version of a built-in connector parsed")
	}
	if _, err := ParseVersion([]byte("apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: s}\nspec: {connector: faker}\n")); err == nil {
		t.Error("a Source parsed as a connector version")
	}
}

func TestFetcher(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	body := []byte("#!/bin/sh\n")
	var downloads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		if r.URL.Path != "/source-pg" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	client := (&netguard.Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}).Client()

	d := testDescriptor(map[string]spec.Binary{Platform(): {URL: srv.URL + "/source-pg"}, "plan9/386": {URL: srv.URL + "/missing"}})
	if err := PinBinaries(ctx, client, d); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("pinning a binary that isn't there: %v", err)
	}
	delete(d.Roles["source"].Binaries, "plan9/386")
	if err := PinBinaries(ctx, client, d); err != nil {
		t.Fatal(err)
	}
	if got := d.Roles["source"].Binaries[Platform()].Digest; got != Digest(body) {
		t.Fatalf("pinned digest %s, want %s", got, Digest(body))
	}
	content, err := spec.EncodeDescriptor("pg", "1.0.0", testInfo, d)
	if err != nil {
		t.Fatal(err)
	}
	digest := Digest(content)
	fetches := 0
	f := &Fetcher{
		Artifact: func(_ context.Context, d string) ([]byte, error) {
			fetches++
			if d != digest {
				return nil, errors.New("no such artifact")
			}
			return content, nil
		},
		Client: client,
		Cache:  filepath.Join(tmp, "cache"),
	}
	downloads.Store(0)
	v, err := f.Fetch(ctx, digest, "source")
	if err != nil {
		t.Fatal(err)
	}
	exe := v.Roles["source"].Executable
	if filepath.Base(exe) != "source-pg" || !strings.HasPrefix(exe, f.Cache) {
		t.Errorf("executable %s", exe)
	}
	if fi, err := os.Stat(exe); err != nil || fi.Mode().Perm()&0o100 == 0 {
		t.Errorf("the executable: %v, %v", fi, err)
	}
	if _, err := f.Fetch(ctx, digest, "destination"); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "no destination role") {
		t.Errorf("a role the package hasn't: %v", err)
	}
	if _, err := f.Fetch(ctx, digest, "source"); err != nil || fetches != 1 || downloads.Load() != 1 {
		t.Errorf("a second fetch: %v, %d fetches from the API, %d downloads", err, fetches, downloads.Load())
	}

	// A binary that isn't what its digest says fails, and isn't cached.
	body = []byte("something else")
	wrong := testDescriptor(map[string]spec.Binary{Platform(): {URL: srv.URL + "/source-pg", Digest: "sha256:" + strings.Repeat("1", 64)}})
	otherContent, _ := spec.EncodeDescriptor("pg", "1.0.1", testInfo, wrong)
	f.Artifact = func(context.Context, string) ([]byte, error) { return otherContent, nil }
	if _, err := f.Fetch(ctx, Digest(otherContent), "source"); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "has digest") {
		t.Errorf("a binary with another digest: %v", err)
	}
	if _, err := os.Stat(filepath.Join(f.Cache, "executables", "sha256-"+strings.Repeat("1", 64))); !os.IsNotExist(err) {
		t.Errorf("a binary with another digest was cached: %v", err)
	}
	elsewhere := testDescriptor(map[string]spec.Binary{"plan9/386": {URL: srv.URL + "/source-pg", Digest: Digest(body)}})
	elsewhereContent, _ := spec.EncodeDescriptor("pg", "1.0.2", testInfo, elsewhere)
	f.Artifact = func(context.Context, string) ([]byte, error) { return elsewhereContent, nil }
	if _, err := f.Fetch(ctx, Digest(elsewhereContent), "source"); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "no binary for") {
		t.Errorf("no binary for this platform: %v", err)
	}
	image := testDescriptor(nil)
	image.Roles["source"].Image = &spec.Image{Ref: "ghcr.io/acme/pg", Digest: "sha256:" + strings.Repeat("2", 64), Platforms: []string{"linux/amd64"}}
	imageContent, _ := spec.EncodeDescriptor("pg", "1.0.3", testInfo, image)
	f.Artifact = func(context.Context, string) ([]byte, error) { return imageContent, nil }
	if _, err := f.Fetch(ctx, Digest(imageContent), "source"); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "no container launcher") {
		t.Errorf("an image-only role: %v", err)
	}
	newer := testDescriptor(map[string]spec.Binary{Platform(): {URL: srv.URL + "/source-pg", Digest: Digest(body)}})
	newer.Roles["source"].Spec.RequiredFeatures = []string{"from-the-future"}
	newerContent, _ := spec.EncodeDescriptor("pg", "1.0.4", testInfo, newer)
	f.Artifact = func(context.Context, string) ([]byte, error) { return newerContent, nil }
	if _, err := f.Fetch(ctx, Digest(newerContent), "source"); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), "from-the-future") {
		t.Errorf("a role needing a feature the runner hasn't: %v", err)
	}
	f.Artifact = func(context.Context, string) ([]byte, error) {
		fetches++
		return content, nil
	}

	// A cached artifact that doesn't match its digest is fetched again.
	cached := filepath.Join(f.Cache, "artifacts", "sha256-"+strings.TrimPrefix(digest, "sha256:"))
	if err := os.WriteFile(cached, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Fetch(ctx, digest, "source"); err != nil || fetches != 2 {
		t.Errorf("after the cache was damaged: %v, %d fetches", err, fetches)
	}

	f.Artifact = func(context.Context, string) ([]byte, error) { return []byte("other"), nil }
	other := Digest([]byte("something else"))
	if _, err := f.Fetch(ctx, other, "source"); err == nil || !strings.Contains(err.Error(), "another digest") {
		t.Errorf("an artifact with another digest: %v", err)
	}
	if _, err := f.Fetch(ctx, "sha256:../../x", "source"); errs.CodeOf(err) != errs.ConfigInvalid {
		t.Errorf("a digest that isn't one: %v", err)
	}
}

// Two names of one binary, as roles sharing an executable have, are cached
// side by side under its digest.
func TestExecutableUnderTwoNames(t *testing.T) {
	body := []byte("#!/bin/sh\n")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
	defer srv.Close()
	f := &Fetcher{Client: (&netguard.Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}).Client(), Cache: t.TempDir()}
	for _, name := range []string{"full-source", "full-destination", "full-source"} {
		exe, err := f.Executable(t.Context(), spec.Binary{URL: srv.URL + "/" + name, Digest: Digest(body)}, name)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if b, err := os.ReadFile(exe); err != nil || filepath.Base(exe) != name || string(b) != string(body) {
			t.Errorf("%s: %s, %q, %v", name, exe, b, err)
		}
	}
}

// laterPackage is a package as a later version might publish it: keys this
// version doesn't know, a role it doesn't know, and DEST for the destination
// role.
const laterPackage = `apiVersion: openetl.io/v1alpha2
kind: Connector
later: {a: 1}
metadata: {name: acme/later, version: 2.0.0, repository: https://example.com/later, later: x}
spec:
  later: 1
  roles:
    source:
      requires: {protocol: v1, later: x}
      runtime:
        later: {}
        binaries:
          PLATFORM: {url: https://example.com/source, digest: "sha256:1111111111111111111111111111111111111111111111111111111111111111", later: x}
      egress: {tier: raw, later: x}
      config: {type: object}
      later: true
    destination:
DEST
    transform:
      requires: {platform: 9.0.0, protocol: v3}
      shape: {of: a later role}
`

func laterVersion(t *testing.T, dest string) (*Version, error) {
	t.Helper()
	doc := strings.Replace(strings.Replace(laterPackage, "PLATFORM", Platform(), 1), "DEST\n", dest, 1)
	return ParseVersion([]byte(doc))
}

// A version a later release published loads: its known roles run on this
// one, and a role it can't use says why where it's used.
func TestParseVersionOfALaterPackage(t *testing.T) {
	v, err := laterVersion(t, `      requires: {protocol: v1}
      runtime: {binaries: {linux/amd64: {url: https://example.com/d, digest: "sha256:2222222222222222222222222222222222222222222222222222222222222222"}}}
      egress: {tier: raw}
      config: {type: object}
      capabilities: {class: lakehouse}
`)
	if err != nil {
		t.Fatal(err)
	}
	if src := v.Roles[spec.RoleSource]; src == nil || Runnable(src.Role) != "" || v.Usable(spec.RoleSource) != nil {
		t.Errorf("the source: %+v, %s", src, Runnable(src.Role))
	}
	if err := v.Usable(spec.RoleDestination); errs.CodeOf(err) != errs.ConfigInvalid || !strings.Contains(err.Error(), `acme/later 2.0.0's destination can't be used here: capabilities: class "lakehouse" is unknown to this version of openetl`) {
		t.Errorf("the destination: %v", err)
	}
	if why := Runnable(v.Roles[spec.RoleDestination].Role); !strings.Contains(why, `class "lakehouse"`) {
		t.Errorf("the destination runs: %q", why)
	}
	if why := Runnable(v.Roles["transform"].Role); why != "it speaks protocol v3, and this runner speaks v1" {
		t.Errorf("the transform role runs: %q", why)
	}
	env := Env{}.With(v, spec.RoleSource)
	if _, err := NewSource("acme/later", []byte(`{}`), env); err != nil {
		t.Errorf("the source's config: %v", err)
	}

	// A role that needs what this build doesn't offer isn't read further.
	if v, err = laterVersion(t, "      requires: {protocol: v1, features: [later]}\n      runtime: {}\n"); err != nil {
		t.Fatal(err)
	}
	if err := v.Usable(spec.RoleDestination); err == nil || !strings.Contains(err.Error(), "can't be used here: it needs the feature later, which this openetl doesn't have") {
		t.Errorf("a destination for a later release: %v", err)
	}
	// One that needs nothing more is read whole, as ever.
	if _, err = laterVersion(t, "      requires: {protocol: v1}\n      runtime: {}\n"); err == nil || !strings.Contains(err.Error(), "roles.destination: runtime needs binaries") {
		t.Errorf("a destination that doesn't read: %v", err)
	}
}
