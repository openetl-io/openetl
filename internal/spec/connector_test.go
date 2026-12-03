package spec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

const descriptor = `
apiVersion: openetl.io/v1alpha2
kind: Connector
metadata:
  name: postgres
  version: 0.1.0
  author: Example
  repository: https://github.com/example/postgres
  logo: https://example.com/postgres.svg
  release: {tag: destination-postgres/v0.1.0, url: https://example.com/releases/destination-postgres/v0.1.0}
spec:
  roles:
    destination:
      requires: {protocol: v1}
      runtime:
        binaries:
          linux/amd64: {url: https://example.com/destination-postgres_linux_amd64, digest: sha256:0000000000000000000000000000000000000000000000000000000000000000}
          darwin/arm64: {url: https://example.com/destination-postgres_darwin_arm64}
      egress: {tier: raw}
      capabilities:
        class: stage_and_apply
        scopes: [pipeline, stream]
        dedupeAtApply: true
        defaultCommitInterval: 10s
        maxCommitInterval: 7m
        maxIdentifierLength: 63
        writeModes: [append, overwrite, merge]
        holds: {byKey: true, byId: true, last: true, guarded: true}
        delivery: streamed
        maxWriterLanes: 16
        laneCommits: true
      config:
        type: object
        required: [dsn]
        properties:
          dsn: {type: string, x-secret: true}
`

func TestParseDescriptor(t *testing.T) {
	doc, err := Parse([]byte(descriptor))
	if err != nil {
		t.Fatal(err)
	}
	if doc.Kind != KindConnector || doc.Name != "openetl/postgres" || doc.Version != "0.1.0" {
		t.Fatalf("doc = %+v", doc)
	}
	wantInfo := Info{Author: "Example", Repository: "https://github.com/example/postgres", Logo: "https://example.com/postgres.svg", ReleaseTag: "destination-postgres/v0.1.0", ReleaseURL: "https://example.com/releases/destination-postgres/v0.1.0"}
	if !reflect.DeepEqual(doc.Info, wantInfo) {
		t.Errorf("info = %+v", doc.Info)
	}
	if k := doc.Descriptor.Kinds(); len(k) != 1 || k[0] != RoleDestination {
		t.Fatalf("roles %v", k)
	}
	role := doc.Descriptor.Roles[RoleDestination]
	if u := doc.Descriptor.Unpinned(); len(u) != 1 || u[0] != "destination/darwin/arm64" || role.Binaries["linux/amd64"].Digest == "" {
		t.Errorf("binaries %v, unpinned %v", role.Binaries, u)
	}
	want := &protocolv1.SpecResponse{
		ProtocolVersion: "v1",
		Kind:            protocolv1.ConnectorKind_CONNECTOR_KIND_DESTINATION,
		Egress:          &protocolv1.Egress{Tier: protocolv1.EgressTier_EGRESS_TIER_RAW},
		ConfigSchema:    []byte(`{"properties":{"dsn":{"type":"string","x-secret":true}},"required":["dsn"],"type":"object"}`),
		Destination: &protocolv1.DestinationCapabilities{
			SinkClass:             protocolv1.SinkClass_SINK_CLASS_STAGE_AND_APPLY,
			Scopes:                []protocolv1.CommitScope{protocolv1.CommitScope_COMMIT_SCOPE_PIPELINE, protocolv1.CommitScope_COMMIT_SCOPE_STREAM},
			DedupeAtApply:         true,
			DefaultCommitInterval: durationpb.New(10 * time.Second),
			MaxCommitInterval:     durationpb.New(7 * time.Minute),
			MaxIdentifierLength:   63,
			WriteModes:            []protocolv1.WriteMode{protocolv1.WriteMode_WRITE_MODE_APPEND, protocolv1.WriteMode_WRITE_MODE_OVERWRITE, protocolv1.WriteMode_WRITE_MODE_MERGE},
			Holds:                 &protocolv1.HoldCapabilities{ByKey: true, ById: true, Last: true, Guarded: true},
			Delivery:              protocolv1.Delivery_DELIVERY_STREAMED,
			MaxWriterLanes:        16,
			LaneCommits:           true,
		},
	}
	if !proto.Equal(role.Spec, want) {
		t.Errorf("spec = %v\nwant %v", role.Spec, want)
	}

	// It's written out as it reads back.
	info := doc.Info
	y, err := MarshalDescriptor(doc.Name, doc.Version, info, doc.Descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(y), "apiVersion: "+APIVersionConnector+"\n") {
		t.Errorf("written as:\n%s", y)
	}
	again, err := Parse(y)
	if err != nil {
		t.Fatalf("%v\n%s", err, y)
	}
	if !proto.Equal(again.Descriptor.Roles[RoleDestination].Spec, want) || !reflect.DeepEqual(again.Descriptor.Roles[RoleDestination].Binaries, role.Binaries) || !reflect.DeepEqual(again.Info, info) {
		t.Errorf("round trip gave %v, %+v", again.Descriptor, again.Info)
	}
	a, err := EncodeDescriptor(doc.Name, doc.Version, info, doc.Descriptor)
	if err != nil {
		t.Fatal(err)
	}
	b, err := EncodeDescriptor(again.Name, again.Version, again.Info, again.Descriptor)
	if err != nil || !bytes.Equal(a, b) {
		t.Errorf("encodings differ:\n%s\n%s", a, b)
	}
	if fromJSON, err := Parse(a); err != nil || !proto.Equal(fromJSON.Descriptor.Roles[RoleDestination].Spec, want) {
		t.Errorf("the JSON encoding parses to %v, %v", fromJSON, err)
	}
	// What package writes, applied, is stored as the same canonical JSON.
	if c, err := EncodeVersion(again); err != nil || !bytes.Equal(c, a) {
		t.Errorf("as applied:\n%s\nas encoded:\n%s", c, a)
	}

	if d := SameSpec(want, want); d != "" {
		t.Errorf("a spec differs from itself: %s", d)
	}
	reordered := proto.Clone(want).(*protocolv1.SpecResponse)
	reordered.ConfigSchema = []byte(`{"type": "object", "required": ["dsn"], "properties": {"dsn": {"x-secret": true, "type": "string"}}}`)
	if d := SameSpec(reordered, want); d != "" {
		t.Errorf("reordered keys differ: %s", d)
	}
	raw := proto.Clone(want).(*protocolv1.SpecResponse)
	raw.Egress.Tier = protocolv1.EgressTier_EGRESS_TIER_HOST
	if d := SameSpec(raw, want); !strings.Contains(d, `"tier":"host"`) {
		t.Errorf("another tier: %q", d)
	}
	schema := proto.Clone(want).(*protocolv1.SpecResponse)
	schema.ConfigSchema = []byte(`{"type":"object"}`)
	if d := SameSpec(schema, want); d != "config schema" {
		t.Errorf("another schema: %q", d)
	}
	features := proto.Clone(want).(*protocolv1.SpecResponse)
	features.RequiredFeatures = []string{"staged-v2"}
	if d := SameSpec(features, want); !strings.Contains(d, "staged-v2") {
		t.Errorf("another required feature: %q", d)
	}
}

// pkgDescriptor has every field v1alpha2 names.
const pkgDescriptor = `
apiVersion: openetl.io/v1alpha2
kind: Connector
metadata:
  name: acme/salesforce
  version: 1.2.0
  description: Salesforce objects, incrementally and through the Bulk API
  license: Apache-2.0
  repository: https://github.com/acme/openetl-salesforce
  docs: https://github.com/acme/openetl-salesforce#readme
  logo: https://example.com/salesforce.svg
  author: Acme
  tags: [crm, saas]
  release: {tag: v1.2.0, url: https://github.com/acme/openetl-salesforce/releases/tag/v1.2.0}
spec:
  roles:
    source:
      requires: {protocol: v1, features: [staged-v2], platform: 0.1.0}
      runtime:
        binaries:
          linux/amd64: {url: https://example.com/source_linux_amd64, digest: "sha256:1111111111111111111111111111111111111111111111111111111111111111", attestation: https://example.com/att}
        image:
          ref: ghcr.io/acme/salesforce-source
          digest: "sha256:2222222222222222222222222222222222222222222222222222222222222222"
          platforms: [linux/amd64, linux/arm64]
          command: [/connector, serve]
          attestation: https://example.com/image-att
      resources: {cpu: "1", memory: 512Mi, disk: 1Gi}
      state: {version: 2, reads: 1}
      egress: {tier: proxy, allow: [login.salesforce.com]}
      acknowledges: true
      config: {type: object, properties: {auth: {type: object, properties: {client_secret: {type: string, x-secret: true}}}}}
    destination:
      requires: {protocol: v1}
      runtime:
        image: {ref: ghcr.io/acme/salesforce-destination, digest: "sha256:3333333333333333333333333333333333333333333333333333333333333333", platforms: [linux/amd64]}
      egress: {tier: host}
      setup: true
      capabilities: {class: deliver_and_ack, writeModes: [append, merge]}
      config: {type: object}
`

func TestParsePackage(t *testing.T) {
	doc, err := Parse([]byte(pkgDescriptor))
	if err != nil {
		t.Fatal(err)
	}
	wantInfo := Info{
		Description: "Salesforce objects, incrementally and through the Bulk API", License: "Apache-2.0",
		Repository: "https://github.com/acme/openetl-salesforce", Docs: "https://github.com/acme/openetl-salesforce#readme",
		Logo: "https://example.com/salesforce.svg", Author: "Acme", Tags: []string{"crm", "saas"},
		ReleaseTag: "v1.2.0", ReleaseURL: "https://github.com/acme/openetl-salesforce/releases/tag/v1.2.0",
	}
	if doc.Name != "acme/salesforce" || !reflect.DeepEqual(doc.Info, wantInfo) {
		t.Errorf("name %s, info %+v", doc.Name, doc.Info)
	}
	src, dst := doc.Descriptor.Roles[RoleSource], doc.Descriptor.Roles[RoleDestination]
	if src == nil || dst == nil {
		t.Fatalf("roles %v", doc.Descriptor.Kinds())
	}
	if src.Requires.Platform != "0.1.0" || !slices.Equal(src.Spec.GetRequiredFeatures(), []string{"staged-v2"}) || src.Spec.GetProtocolVersion() != "v1" ||
		src.Resources != (Resources{CPU: "1", Memory: "512Mi", Disk: "1Gi"}) || *src.State != (State{Version: 2, Reads: 1}) ||
		src.Image.Ref != "ghcr.io/acme/salesforce-source" || !slices.Equal(src.Image.Command, []string{"/connector", "serve"}) ||
		src.Binaries["linux/amd64"].Attestation != "https://example.com/att" || !src.Spec.GetSource().GetAcknowledges() {
		t.Errorf("source role %+v", src)
	}
	if dst.Binaries != nil || dst.Image == nil || !dst.Spec.GetSetup() || dst.Spec.GetDestination().GetSinkClass() != protocolv1.SinkClass_SINK_CLASS_DELIVER_AND_ACK {
		t.Errorf("destination role %+v", dst)
	}
	a, err := EncodeDescriptor(doc.Name, doc.Version, doc.Info, doc.Descriptor)
	if err != nil {
		t.Fatal(err)
	}
	again, err := Parse(a)
	if err != nil {
		t.Fatalf("%v\n%s", err, a)
	}
	b, err := EncodeDescriptor(again.Name, again.Version, again.Info, again.Descriptor)
	if err != nil || !bytes.Equal(a, b) {
		t.Errorf("the round trip changed it:\n%s\n%s", a, b)
	}
	for _, field := range []string{"attestation", "platforms", "command", "resources", "state", "requires", "features", "platform", "description", "license", "repository", "docs", "tags"} {
		if !strings.Contains(string(a), `"`+field+`"`) {
			t.Errorf("the encoding has no %s: %s", field, a)
		}
	}

	manifest, err := Parse([]byte(strings.Replace(pkgDescriptor[:strings.Index(pkgDescriptor, "    source:")], "acme/salesforce", "acme/api", 1) +
		"    source:\n      runtime:\n        manifest: {config: {type: object}, http: {base_url: https://example.com}, streams: []}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if m := manifest.Descriptor.Roles[RoleSource]; m.Spec != nil || !strings.Contains(string(m.Manifest), "base_url") {
		t.Errorf("a manifest role: %+v", m)
	}
}

// only is pkgDescriptor with one role.
func only(role string) string {
	return pkgDescriptor[:strings.Index(pkgDescriptor, "    source:")] + role
}

// badPackages are descriptors Parse refuses.
var badPackages = map[string]string{
	"no repository":     strings.Replace(pkgDescriptor, "  repository: https://github.com/acme/openetl-salesforce\n", "", 1),
	"no roles":          pkgDescriptor[:strings.Index(pkgDescriptor, "  roles:")] + "  roles: {}\n",
	"another role":      strings.Replace(pkgDescriptor, "    destination:", "    sink:", 1),
	"no runtime":        only("    source:\n      requires: {protocol: v1}\n      runtime: {}\n      egress: {tier: host}\n      config: {}\n"),
	"image tag":         strings.Replace(pkgDescriptor, "ref: ghcr.io/acme/salesforce-source", "ref: ghcr.io/acme/salesforce-source:1.2.0", 1),
	"image digest":      strings.Replace(pkgDescriptor, `digest: "sha256:2222`, `digest: "sha256:22`, 1),
	"image platforms":   strings.Replace(pkgDescriptor, "platforms: [linux/amd64, linux/arm64]", "platforms: []", 1),
	"cpu":               strings.Replace(pkgDescriptor, `cpu: "1"`, `cpu: one`, 1),
	"memory":            strings.Replace(pkgDescriptor, "memory: 512Mi", "memory: 512MiB", 1),
	"state reads":       strings.Replace(pkgDescriptor, "state: {version: 2, reads: 1}", "state: {version: 2, reads: 3}", 1),
	"feature":           strings.Replace(pkgDescriptor, "features: [staged-v2]", "features: [Staged]", 1),
	"platform":          strings.Replace(pkgDescriptor, "platform: 0.1.0", "platform: latest", 1),
	"protocol":          strings.Replace(pkgDescriptor, "requires: {protocol: v1}", "requires: {protocol: v2}", 1),
	"no protocol":       strings.Replace(pkgDescriptor, "requires: {protocol: v1}\n", "", 1),
	"tags":              strings.Replace(pkgDescriptor, "tags: [crm, saas]", "tags: [CRM]", 1),
	"license":           strings.Replace(pkgDescriptor, "license: Apache-2.0", "license: 'Apache 2.0, or MIT; \"see\" LICENSE'", 1),
	"docs":              strings.Replace(pkgDescriptor, "docs: https://github", "docs: http://github", 1),
	"manifest dest":     strings.Replace(pkgDescriptor, "      runtime:\n        image: {ref: ghcr.io/acme/salesforce-destination", "      runtime:\n        manifest: {a: 1}\n        image: {ref: ghcr.io/acme/salesforce-destination", 1),
	"manifest and spec": only("    source:\n      runtime:\n        manifest: {a: 1}\n      egress: {tier: host}\n"),
	"unknown field":     pkgDescriptor + "      heal: true\n",
	"v1alpha2 source":   "apiVersion: openetl.io/v1alpha2\nkind: Source\nmetadata: {name: s}\nspec: {connector: faker}\n",
	"bad owner":         strings.Replace(pkgDescriptor, "name: acme/salesforce", "name: Acme/salesforce", 1),
	"two slashes":       strings.Replace(pkgDescriptor, "name: acme/salesforce", "name: acme/x/salesforce", 1),
}

func TestParsePackageErrors(t *testing.T) {
	for name, doc := range badPackages {
		if _, err := ParseStrict([]byte(doc)); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}

// A role whose config schema is empty keeps it through encoding.
func TestEmptyConfigSchema(t *testing.T) {
	d := &Descriptor{Roles: map[string]*Role{RoleSource: {Binaries: map[string]Binary{"linux/amd64": {URL: "https://example.com/x"}}, Spec: &protocolv1.SpecResponse{
		ProtocolVersion: "v1", Kind: protocolv1.ConnectorKind_CONNECTOR_KIND_SOURCE, Egress: &protocolv1.Egress{Tier: protocolv1.EgressTier_EGRESS_TIER_HOST}, Source: &protocolv1.SourceCapabilities{},
	}}}}
	for _, encode := range []func(string, string, Info, *Descriptor) ([]byte, error){EncodeDescriptor, MarshalDescriptor} {
		b, err := encode("x", "1.0.0", Info{Repository: "https://example.com/x"}, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseStrict(b); err != nil {
			t.Errorf("%v\n%s", err, b)
		}
	}
}

func TestPackageNames(t *testing.T) {
	if FullName("postgres") != "openetl/postgres" || FullName("acme/x") != "acme/x" {
		t.Error("full names")
	}
	if o, n := SplitName("postgres"); o != "openetl" || n != "postgres" {
		t.Errorf("split %s %s", o, n)
	}
	if !ValidPackageName("acme/x") || !ValidPackageName("x") || ValidPackageName("acme/") || ValidPackageName("/x") || ValidPackageName("a/b/c") {
		t.Error("valid names")
	}
}

func TestParseDeclarativeSource(t *testing.T) {
	doc, err := Parse([]byte("apiVersion: openetl.io/v1alpha1\nkind: DeclarativeSource\nmetadata: {version: 1.0.0, name: acme}\nspec: {b: 1, a: [x]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"apiVersion":"openetl.io/v1alpha1","kind":"DeclarativeSource","metadata":{"name":"acme","version":"1.0.0"},"spec":{"a":["x"],"b":1}}`
	if doc.Name != "openetl/acme" || doc.Version != "1.0.0" || string(doc.Manifest) != want {
		t.Errorf("doc = %+v, manifest %s", doc, doc.Manifest)
	}
	doc, err = Parse([]byte("apiVersion: openetl.io/v1alpha1\nkind: DeclarativeSource\nmetadata: {version: 1.0.0, name: acme, author: Acme, logo: 'https://acme.example/logo.png'}\nspec: {}\n"))
	if err != nil || !reflect.DeepEqual(doc.Info, Info{Author: "Acme", Logo: "https://acme.example/logo.png"}) {
		t.Errorf("a manifest's info: %+v, %v", doc, err)
	}
}

// Documents that ParseStrict refuses: Parse refuses those too, but for a
// role it can't read, which it keeps, and keys it doesn't know.
func TestParseConnectorErrors(t *testing.T) {
	const (
		refused = iota
		unsupported
		unknown
		taken
	)
	for name, c := range map[string]struct {
		doc   string
		parse int
	}{
		"no version":         {strings.Replace(descriptor, "  version: 0.1.0\n", "", 1), refused},
		"bad version":        {strings.Replace(descriptor, "  version: 0.1.0\n", "  version: v0.1\n", 1), refused},
		"workspace":          {strings.Replace(descriptor, "  version: 0.1.0\n", "  version: 0.1.0\n  workspace: default\n", 1), refused},
		"v1alpha1":           {strings.Replace(descriptor, "v1alpha2", "v1alpha1", 1), refused},
		"no binaries":        {descriptor[:strings.Index(descriptor, "      runtime:")] + "      runtime: {}\n" + descriptor[strings.Index(descriptor, "      egress:"):], unsupported},
		"platform":           {strings.Replace(descriptor, "darwin/arm64:", "darwin-arm64:", 1), unsupported},
		"binary url":         {strings.Replace(descriptor, "https://example.com/destination-postgres_darwin_arm64", "file:///tmp/x", 1), unsupported},
		"binary digest":      {strings.Replace(descriptor, "sha256:0000", "md5:0000", 1), unsupported},
		"logo over http":     {strings.Replace(descriptor, "logo: https://", "logo: http://", 1), refused},
		"release url":        {strings.Replace(descriptor, "url: https://example.com/releases", "url: ftp://example.com/releases", 1), refused},
		"release tag":        {strings.Replace(descriptor, "tag: destination-postgres/v0.1.0", "tag: 'a tag'", 1), refused},
		"no repository":      {strings.Replace(descriptor, "  repository: https://github.com/example/postgres\n", "", 1), refused},
		"author on sources":  {"apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: s, author: me}\nspec: {connector: faker}\n", refused},
		"protocol":           {strings.Replace(descriptor, "protocol: v1", "protocol: v2", 1), unknown},
		"no protocol":        {strings.Replace(descriptor, "      requires: {protocol: v1}\n", "", 1), unsupported},
		"role":               {strings.Replace(descriptor, "    destination:", "    sink:", 1), unknown},
		"tier":               {strings.Replace(descriptor, "{tier: raw}", "{tier: any}", 1), unknown},
		"class":              {strings.Replace(descriptor, "class: stage_and_apply", "class: lakehouse", 1), unknown},
		"write modes":        {strings.Replace(descriptor, "writeModes: [append, overwrite, merge]", "writeModes: [upsert]", 1), unknown},
		"a write mode":       {strings.Replace(descriptor, "writeModes: [append, overwrite, merge]", "writeModes: [append, upsert]", 1), taken},
		"no capabilities":    {descriptor[:strings.Index(descriptor, "      capabilities:")] + descriptor[strings.Index(descriptor, "      config:"):], unsupported},
		"source with caps":   {strings.Replace(descriptor, "    destination:", "    source:", 1), unsupported},
		"acknowledges":       {strings.Replace(descriptor, "egress: {tier: raw}", "egress: {tier: raw}\n      acknowledges: true", 1), unsupported},
		"no config":          {descriptor[:strings.Index(descriptor, "      config:")], unsupported},
		"a role's key":       {descriptor + "      heal: true\n", taken},
		"a spec key":         {strings.Replace(descriptor, "spec:\n", "spec:\n  later: 1\n", 1), taken},
		"bad features":       {strings.Replace(descriptor, "requires: {protocol: v1}", "requires: {protocol: v1, features: [Staged]}", 1), refused},
		"bad platform":       {strings.Replace(descriptor, "requires: {protocol: v1}", "requires: {protocol: v1, platform: latest}", 1), refused},
		"version on sources": {"apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: s, version: 1.0.0}\nspec: {connector: faker}\n", refused},
		"manifest version":   {"apiVersion: openetl.io/v1alpha1\nkind: DeclarativeSource\nmetadata: {name: acme}\nspec: {}\n", refused},
		"a source's key":     {"apiVersion: openetl.io/v1alpha1\nkind: Source\nmetadata: {name: s}\nspec: {connector: faker, later: 1}\n", refused},
	} {
		if _, err := ParseStrict([]byte(c.doc)); err == nil {
			t.Errorf("%s: ParseStrict took it", name)
		}
		doc, err := Parse([]byte(c.doc))
		if c.parse == refused {
			if err == nil {
				t.Errorf("%s: Parse took it", name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var why []error
		for _, r := range doc.Descriptor.Roles {
			if r.Unsupported != nil {
				why = append(why, r.Unsupported)
			}
		}
		switch {
		case c.parse == taken && len(why) > 0,
			c.parse != taken && len(why) != 1,
			c.parse == unknown && !errors.Is(why[0], ErrUnknown),
			c.parse == unsupported && errors.Is(why[0], ErrUnknown):
			t.Errorf("%s: roles can't be used for %v", name, why)
		}
	}
}

// Versions that differ only by build metadata compare equal, so nothing could
// tell which of them is the latest.
func TestConnectorVersionsCarryNoBuildMetadata(t *testing.T) {
	manifest := "apiVersion: openetl.io/v1alpha1\nkind: DeclarativeSource\nmetadata: {name: acme, version: %s}\nspec: {}\n"
	for name, doc := range map[string]string{
		"descriptor": strings.Replace(descriptor, "  version: 0.1.0\n", "  version: 0.1.0+build.5\n", 1),
		"manifest":   fmt.Sprintf(manifest, "1.0.0+build.5"),
	} {
		if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), "build metadata") {
			t.Errorf("%s: %v, want it refused for its build metadata", name, err)
		}
	}
	if _, err := Parse(fmt.Appendf(nil, manifest, "1.0.0-rc.1")); err != nil {
		t.Errorf("a pre-release: %v", err)
	}
}

func TestCompareVersions(t *testing.T) {
	if CompareVersions("0.10.0", "0.9.1") <= 0 || CompareVersions("1.0.0-rc.1", "1.0.0") >= 0 || CompareVersions("1.0.0", "1.0.0") != 0 {
		t.Error("semver order")
	}
	if !Prerelease("1.0.0-rc.1") || Prerelease("1.0.0") {
		t.Error("prerelease")
	}
}

func TestDescriptorNumbers(t *testing.T) {
	spec := &protocolv1.SpecResponse{
		ProtocolVersion: "v1", Kind: protocolv1.ConnectorKind_CONNECTOR_KIND_SOURCE,
		Egress:       &protocolv1.Egress{Tier: protocolv1.EgressTier_EGRESS_TIER_HOST},
		ConfigSchema: []byte(`{"properties": {"n": {"default": 4194304}, "f": {"default": 0.5}, "e": {"default": 4.194304e6}}}`),
		Source:       &protocolv1.SourceCapabilities{},
	}
	d := &Descriptor{Roles: map[string]*Role{RoleSource: {Binaries: map[string]Binary{"linux/amd64": {URL: "https://example.com/y"}}, Spec: spec}}}
	y, err := MarshalDescriptor("x", "1.0.0", Info{Repository: "https://example.com/x"}, d)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(y), "default: 4194304\n") || !strings.Contains(string(y), "default: 0.5\n") {
		t.Errorf("numbers:\n%s", y)
	}
	doc, err := Parse(y)
	if err != nil {
		t.Fatal(err)
	}
	if diff := SameSpec(spec, doc.Descriptor.Roles[RoleSource].Spec); diff != "" {
		t.Errorf("the connector's spec and its descriptor's differ: %s", diff)
	}
}

// The published schema takes what Parse takes, and refuses what it refuses,
// but for the rules a schema can't say.
func TestDescriptorSchema(t *testing.T) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(DescriptorSchema()))
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("connector.schema.json", doc); err != nil {
		t.Fatal(err)
	}
	sch, err := c.Compile("connector.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	validate := func(y string) error {
		var v any
		if err := yaml.Unmarshal([]byte(y), &v); err != nil {
			return err
		}
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(b))
		if err != nil {
			return err
		}
		return sch.Validate(inst)
	}
	parsed, err := Parse([]byte(pkgDescriptor))
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := EncodeDescriptor(parsed.Name, parsed.Version, parsed.Info, parsed.Descriptor)
	if err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]string{
		"the example":  pkgDescriptor,
		"its encoding": string(encoded),
		"a manifest":   only("    source:\n      requires: {platform: 0.1.0}\n      runtime:\n        manifest: {config: {type: object}, http: {base_url: https://example.com}, streams: []}\n"),
		"binaries":     only("    source:\n      requires: {protocol: v1}\n      runtime:\n        binaries:\n          linux/amd64: {url: \"http://127.0.0.1:8000/x\"}\n      egress: {tier: raw}\n      config: {}\n"),
	} {
		if _, err := ParseStrict([]byte(d)); err != nil {
			t.Fatalf("%s doesn't parse: %v", name, err)
		}
		if err := validate(d); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, d := range badPackages {
		if name == "state reads" {
			continue
		}
		if err := validate(d); err == nil {
			t.Errorf("%s: the schema takes it", name)
		}
	}
	for name, d := range map[string]string{
		"capabilities on a source":    strings.Replace(pkgDescriptor, "      acknowledges: true", "      acknowledges: true\n      capabilities: {class: deliver_and_ack}", 1),
		"no capabilities":             strings.Replace(pkgDescriptor, "      capabilities: {class: deliver_and_ack, writeModes: [append, merge]}\n", "", 1),
		"a duration":                  strings.Replace(pkgDescriptor, "{class: deliver_and_ack, writeModes", "{class: deliver_and_ack, minCommitInterval: 1 second, writeModes", 1),
		"a protocol for a manifest":   only("    source:\n      requires: {protocol: v1}\n      runtime:\n        manifest: {a: 1}\n"),
		"no egress for a binary":      only("    source:\n      requires: {protocol: v1}\n      runtime:\n        binaries:\n          linux/amd64: {url: https://example.com/x}\n      config: {}\n"),
		"an empty argument":           strings.Replace(pkgDescriptor, `command: [/connector, serve]`, `command: [/connector, ""]`, 1),
		"an unpinned binary's digest": strings.Replace(pkgDescriptor, `digest: "sha256:1111`, `digest: "sha1:1111`, 1),
	} {
		if _, err := ParseStrict([]byte(d)); err == nil {
			t.Errorf("%s: parsed", name)
		}
		if err := validate(d); err == nil {
			t.Errorf("%s: the schema takes it", name)
		}
	}
}

// later is pkgDescriptor as a later version might write it: a key this
// version doesn't know at each level, and a role it doesn't know.
var later = map[string][2]string{
	"top level":    {"kind: Connector\n", "kind: Connector\nlater: {a: 1}\n"},
	"metadata":     {"  version: 1.2.0\n", "  version: 1.2.0\n  later: x\n"},
	"release":      {"release: {tag: v1.2.0,", "release: {later: x, tag: v1.2.0,"},
	"spec":         {"spec:\n", "spec:\n  later: [1]\n"},
	"roles":        {"  roles:\n", "  roles:\n    later:\n      requires: {platform: 9.0.0, protocol: v3, later: x}\n      shape: {of: a later role}\n"},
	"role":         {"      acknowledges: true\n", "      acknowledges: true\n      later: true\n"},
	"requires":     {"requires: {protocol: v1, features", "requires: {later: 1, protocol: v1, features"},
	"runtime":      {"      runtime:\n        binaries:", "      runtime:\n        later: {}\n        binaries:"},
	"binary":       {"attestation: https://example.com/att}", "attestation: https://example.com/att, later: x}"},
	"image":        {"          command: [/connector, serve]\n", "          command: [/connector, serve]\n          later: x\n"},
	"resources":    {"resources: {cpu: \"1\",", "resources: {later: 2, cpu: \"1\","},
	"state":        {"state: {version: 2, reads: 1}", "state: {version: 2, reads: 1, later: 3}"},
	"egress":       {"egress: {tier: proxy,", "egress: {later: x, tier: proxy,"},
	"capabilities": {"capabilities: {class: deliver_and_ack,", "capabilities: {later: x, class: deliver_and_ack,"},
}

// Parse reads a descriptor a later version wrote as this version can: it
// skips the keys it doesn't know, and keeps the roles it can't use with the
// reason, as a later version would read them, while ParseStrict, as the
// tools that build and publish packages do, refuses each.
func TestParseReadsWhatALaterVersionWrote(t *testing.T) {
	plain, err := Parse([]byte(pkgDescriptor))
	if err != nil {
		t.Fatal(err)
	}
	all := pkgDescriptor
	for name, c := range later {
		if !strings.Contains(pkgDescriptor, c[0]) {
			t.Fatalf("%s: %q isn't in the descriptor", name, c[0])
		}
		one := strings.Replace(pkgDescriptor, c[0], c[1], 1)
		if _, err := ParseStrict([]byte(one)); err == nil {
			t.Errorf("%s: ParseStrict took it", name)
		}
		all = strings.Replace(all, c[0], c[1], 1)
	}
	doc, err := Parse([]byte(all))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(doc.Info, plain.Info) || doc.Name != plain.Name || doc.Version != plain.Version {
		t.Errorf("metadata %+v", doc)
	}
	if k := doc.Descriptor.Kinds(); !slices.Equal(k, []string{RoleDestination, "later", RoleSource}) {
		t.Errorf("roles %v", k)
	}
	for _, role := range []string{RoleSource, RoleDestination} {
		got, want := doc.Descriptor.Roles[role], plain.Descriptor.Roles[role]
		if got.Unsupported != nil || !proto.Equal(got.Spec, want.Spec) || !reflect.DeepEqual(got.Binaries, want.Binaries) || !reflect.DeepEqual(got.Image, want.Image) ||
			got.Resources != want.Resources || !reflect.DeepEqual(got.State, want.State) || !reflect.DeepEqual(got.Requires, want.Requires) {
			t.Errorf("the %s role: %+v\nwant %+v", role, got, want)
		}
	}
	r := doc.Descriptor.Roles["later"]
	if !errors.Is(r.Unsupported, ErrUnknown) || r.Requires.Platform != "9.0.0" || r.Requires.Protocol != "v3" || r.Spec != nil {
		t.Errorf("the later role: %+v", r)
	}
	if why := (Platform{Release: "0.2.0", Protocol: "v1"}).Unmet(r.Requires, "this runner"); why != "it needs openetl 9.0.0 or later, and this runner is 0.2.0" {
		t.Errorf("the later role on 0.2.0: %s", why)
	}

	// Stored, it keeps what this version doesn't know, for a later one.
	b, err := EncodeVersion(doc)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"later":{"a":1}`, `"shape":{"of":"a later role"}`, `"capabilities":{"class":"deliver_and_ack","later":"x","writeModes":["append","merge"]}`, `"name":"acme/salesforce"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("encoded without %s: %s", want, b)
		}
	}
	again, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := EncodeVersion(again); err != nil || !bytes.Equal(b, c) {
		t.Errorf("encoded again:\n%s\n%s", b, c)
	}
	if _, err := EncodeDescriptor(doc.Name, doc.Version, doc.Info, doc.Descriptor); err == nil {
		t.Error("a role it can't use was written out")
	}
}

// A role whose value this version doesn't know is kept, to fail where it's
// used, and the package's other roles read as ever.
func TestParseKeepsARoleWithAValueItDoesNotKnow(t *testing.T) {
	doc, err := Parse([]byte(strings.Replace(pkgDescriptor, "capabilities: {class: deliver_and_ack,", "capabilities: {class: lakehouse,", 1)))
	if err != nil {
		t.Fatal(err)
	}
	dst := doc.Descriptor.Roles[RoleDestination]
	if !errors.Is(dst.Unsupported, ErrUnknown) || !strings.Contains(dst.Unsupported.Error(), `class "lakehouse" is unknown to this version of openetl`) {
		t.Errorf("the destination: %v", dst.Unsupported)
	}
	if src := doc.Descriptor.Roles[RoleSource]; src.Unsupported != nil || src.Spec == nil {
		t.Errorf("the source: %+v", src)
	}
	// A list keeps the values it knows.
	doc, err = Parse([]byte(strings.Replace(pkgDescriptor, "writeModes: [append, merge]", "writeModes: [append, upsert, merge]", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if dst := doc.Descriptor.Roles[RoleDestination]; dst.Unsupported != nil ||
		!slices.Equal(dst.Spec.GetDestination().GetWriteModes(), []protocolv1.WriteMode{protocolv1.WriteMode_WRITE_MODE_APPEND, protocolv1.WriteMode_WRITE_MODE_MERGE}) {
		t.Errorf("the destination: %+v", dst)
	}
}

func TestPlatformUnmet(t *testing.T) {
	p := Platform{Release: "0.3.0", Protocol: "v1", Features: []string{"staged-v2"}}
	for _, c := range []struct {
		r    Requires
		want string
	}{
		{Requires{}, ""},
		{Requires{Protocol: "v1", Features: []string{"staged-v2"}, Platform: "0.3.0"}, ""},
		{Requires{Platform: "0.3.1"}, "it needs openetl 0.3.1 or later, and this runner is 0.3.0"},
		{Requires{Protocol: "v2"}, "it speaks protocol v2, and this runner speaks v1"},
		{Requires{Protocol: "v1", Features: []string{"later"}}, "it needs the feature later, which this runner doesn't have"},
	} {
		if got := p.Unmet(c.r, "this runner"); got != c.want {
			t.Errorf("%+v: %q, want %q", c.r, got, c.want)
		}
	}
	if got := (Platform{Release: "dev", Protocol: "v1"}).Unmet(Requires{Platform: "9.0.0"}, "this runner"); got != "" {
		t.Errorf("dev: %s", got)
	}
}

// A connector built with a later SDK says more in its spec than this
// version knows: fields, and values of repeated enums. Its spec is still its
// descriptor's when everything this version knows is the same.
func TestSameSpecComparesWhatItKnows(t *testing.T) {
	doc, err := Parse([]byte(descriptor))
	if err != nil {
		t.Fatal(err)
	}
	want := doc.Descriptor.Roles[RoleDestination].Spec
	got := proto.CloneOf(want)
	got.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 999, protowire.BytesType), "later"))
	got.Destination.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 999, protowire.VarintType), 1))
	got.Destination.WriteModes = append(got.Destination.WriteModes, protocolv1.WriteMode(99))
	got.Destination.Scopes = append([]protocolv1.CommitScope{protocolv1.CommitScope(99)}, got.Destination.Scopes...)
	if d := SameSpec(got, want); d != "" {
		t.Errorf("a later spec differs: %s", d)
	}
	if len(got.ProtoReflect().GetUnknown()) == 0 || len(got.Destination.WriteModes) != 4 {
		t.Error("SameSpec changed its argument")
	}
	got.Destination.MaxWriterLanes = 1
	if d := SameSpec(got, want); !strings.Contains(d, "maxWriterLanes") {
		t.Errorf("another lane count: %q", d)
	}
}
