package api

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/platform/wiretest"
	"github.com/openetl-io/openetl/internal/spec"
	"github.com/openetl-io/openetl/internal/store/db"
)

// versionDocs are documents of every kind digest versions, with every kind
// of field: defaults the parser fills in, optional fields set and unset,
// maps and nested lists.
var versionDocs = map[string]string{
	"pipeline-minimal": `
kind: Pipeline
spec:
  schedule: {every: 1h}
  source: {ref: src}
  destination: {ref: dst}
`,
	"pipeline-scheduled": `
kind: Pipeline
spec:
  mode: scheduled
  dataPlane: east
  schedule: {cron: "0 */6 * * *", jitter: 5m}
  source:
    ref: src
    streams:
      - name: public.orders
        sync: incremental
        cursor: updated_at
        timestamps: nanosecond
        require: effectively_once
        collapse: true
        unfitValues: hold
        heldValue: "n/a"
        groups: [[street, city]]
        typeChanges: allow
        volatileColumns: [synced_at, etag]
        columns:
          total: {type: string}
          notes: {held: null}
      - name: public.customers
        sync: full_refresh
  destination:
    ref: dst
    write: merge
    namespace: shop
    tables: {public.orders: orders, public.customers: customers}
    naming: source
    deletes: soft
    typeChanges: refuse
  schemaPolicy: allow_columns
  delivery:
    require: exactly_once
    commit: {interval: 30s, maxBytes: 64MiB}
  types: {infinity: clamp}
  heal: {mode: suggest}
  quarantine: {retention: 168h}
  resources: {size: m, finishWithin: 2h, pool: big}
`,
	"pipeline-post-sync": `
kind: Pipeline
spec:
  schedule: {every: 24h}
  source: {ref: src}
  destination: {ref: dst, namespace: raw}
  postSync:
    - dbt: {project: marts}
    - dbt: {project: marts, command: test, select: "tag:daily", exclude: staging, schema: marts}
    - spark:
        cluster: batch
        code:
          jar: https://artifacts.example.com/report-1.0.jar
          sha256: "0000000000000000000000000000000000000000000000000000000000000000"
          class: com.example.Report
        args: [--day, yesterday]
        conf: {spark.executor.memory: 4g, spark.executor.cores: "2"}
  sparkAccess:
    keys:
      accessKeyId: {secret: aws-key-id}
      secretAccessKey: {secret: aws-secret}
`,
	"pipeline-sql": `
kind: Pipeline
spec:
  schedule: {every: 15m}
  source:
    ref: src
    streams:
      - name: events
        eventTime: at
        watermark: {delay: 10s, lateness: 1m}
        dedupe: {retention: 1h}
  destination: {ref: dst}
  transform:
    passthrough: none
    sql: |
      INSERT INTO recent SELECT id, at FROM events;
`,
	"pipeline-continuous": `
kind: Pipeline
spec:
  mode: continuous
  source:
    ref: src
    streams:
      - {name: orders, sync: cdc}
  destination: {ref: dst, write: append}
  resources:
    size: {cpu: 2, memory: 4Gi}
    workers: 4
`,
	"pipeline-spark": `
kind: Pipeline
spec:
  schedule: {every: 1h}
  source: {ref: src, streams: [{name: orders}]}
  destination: {ref: dst}
  transform:
    spark:
      cluster: emr
      code:
        python: s3://code/transform.py
        sha256: "1111111111111111111111111111111111111111111111111111111111111111"
      conf: {spark.sql.shuffle.partitions: "8"}
      outputs:
        - {name: daily, primaryKey: [day], write: merge, require: exactly_once}
  sparkAccess: {emrRole: "arn:aws:iam::123456789012:role/spark"}
`,
	"source": `
kind: Source
spec:
  connector: postgres
  config:
    dsn: {secret: pg-dsn}
    schema: public
    tables: [orders, customers]
    slot: {name: openetl, temporary: false, lag: 5}
  aws: {role: "arn:aws:iam::123456789012:role/reader", externalId: ext}
`,
	"destination": `
kind: Destination
spec:
  connector: iceberg
  config:
    catalog: {type: glue, warehouse: "s3://lake/warehouse"}
    partitionBy: [day]
`,
	"spark-cluster": `
kind: SparkCluster
spec:
  submit:
    master: spark://spark-master:7077
    conf: {spark.eventLog.enabled: "true"}
    ui: http://spark-master:8080
`,
	"flink-cluster": `
kind: FlinkCluster
spec:
  rest: {url: "http://flink-jobmanager:8081"}
`,
	"webhook": `
kind: Webhook
spec:
  url: https://hooks.example.com/openetl
  events: [sync.failed, "incident.*"]
  pipelines: [orders]
  secrets: [hook-key]
`,
}

// A pipeline's version is a digest of its spec as the API parses it, and so
// are a source's, a destination's, a Spark or Flink cluster's and a
// webhook's: a spec applied again gets the same version, and nothing runs
// again. A change to the parser, or to protobuf's deterministic encoding,
// that gave one of these documents another version would give every
// pipeline of its kind a new version on its next apply.
// OPENETL_UPDATE_GOLDEN=1 rewrites the file, for a change meant to change
// every stored version.
func TestVersionsStayTheSame(t *testing.T) {
	got := map[string]string{}
	for name, body := range versionDocs {
		doc, err := spec.Parse([]byte("apiVersion: openetl.io/v1alpha1\nmetadata: {name: " + strings.SplitN(name, "-", 2)[0] + "}\n" + strings.TrimPrefix(body, "\n")))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var v string
		switch doc.Kind {
		case spec.KindPipeline:
			p := &pinned{
				spec: doc.Pipeline, dataPlane: "default",
				src: db.Source{ID: uuid.MustParse("0193a4e2-0000-7000-8000-000000000001"), Version: "source-version"},
				dst: db.Destination{ID: uuid.MustParse("0193a4e2-0000-7000-8000-000000000002"), Version: "destination-version"},
				dbt: map[string]string{}, spark: map[string]string{}, flink: map[string]string{},
			}
			for _, s := range doc.Pipeline.GetPostSync() {
				if d := s.GetDbt(); d != nil {
					p.dbt[d.GetProject()] = "sha256:dbt-bundle"
				}
				if sp := s.GetSpark(); sp != nil {
					p.spark[sp.GetCluster()] = "spark-cluster-version"
				}
			}
			if sp := doc.Pipeline.GetTransform().GetSpark(); sp != nil {
				p.spark[sp.GetCluster()] = "spark-cluster-version"
			}
			v, err = p.version()
		case spec.KindSource, spec.KindDestination:
			v, err = digest(doc.Connector, "sha256:connector-package")
		case spec.KindSparkCluster:
			v, err = digest(doc.SparkCluster)
		case spec.KindFlinkCluster:
			v, err = digest(doc.FlinkCluster)
		case spec.KindWebhook:
			v, err = digest(doc.Webhook)
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got[name] = v
	}
	got["catalog"] = catalogVersion(t)
	wiretest.Golden(t, "testdata/wire/versions.json", got)
}

// catalogVersion is a discovered catalog's digest, source_catalogs' key.
func catalogVersion(t *testing.T) string {
	t.Helper()
	d, err := catalogDigest(&apiv1.Catalog{Streams: []*apiv1.CatalogStream{
		{
			Name: "public.orders", PrimaryKey: []string{"id"}, CursorField: "updated_at", Replay: apiv1.Replay_REPLAY_EXACT, SplitsByKey: true,
			SyncModes: []apiv1.SyncMode{apiv1.SyncMode_SYNC_MODE_FULL_REFRESH, apiv1.SyncMode_SYNC_MODE_INCREMENTAL},
			Columns: []*apiv1.CatalogColumn{
				{Name: "id", Type: "int64"},
				{Name: "total", Type: "decimal(12, 2)", Nullable: true},
				{Name: "doc", Type: "extension<arrow.json>", Nullable: true},
			},
		},
		{Name: "public.customers"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return d
}
