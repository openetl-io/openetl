---
title: Reference
description: Where to look up every resource, command, setting, API, event and schema, and the source in the code each one comes from.
---

This section links to the resource, command, setting and protocol references for this commit. Each entry identifies its documentation page, command help or source file. Source files define the behavior described by the documentation.

## Resource documents

Everything you apply with `openetl apply` is a YAML or JSON document with an `apiVersion`, a `kind`, `metadata` and a `spec`:

```yaml
apiVersion: openetl.io/v1alpha1
kind: Source
metadata:
  name: faker
spec:
  connector: faker
  config:
    seed: 42
```

- A file can hold several documents, separated by `---`.
- `metadata.name` is lowercase letters, digits and hyphens, at most 63 characters, starting and ending with a letter or digit.
- `metadata.workspace` is optional. A document without one goes to the workspace `openetl apply --workspace` names, `default` unless it says.
- Fields a kind doesn't have are refused.
- In `spec`, enums are lowercase (`merge`), durations are Go durations (`15m`), and sizes have units (`256MB`).

| Kind | apiVersion | Belongs to | What it defines |
|---|---|---|---|
| `Source` | `openetl.io/v1alpha1` | A workspace | A system data comes from: its connector, and that connector's config |
| `Destination` | `openetl.io/v1alpha1` | A workspace | A system data goes to: its connector, and that connector's config |
| `Pipeline` | `openetl.io/v1alpha1` | A workspace | What to copy from a source to a destination, when, and how |
| `DbtProject` | `openetl.io/v1alpha1` | A workspace | A dbt project's files, for steps that run after a sync |
| `Webhook` | `openetl.io/v1alpha1` | A workspace | Where a workspace's platform events go |
| `SparkCluster` | `openetl.io/v1alpha1` | A workspace | Where Spark applications run |
| `FlinkCluster` | `openetl.io/v1alpha1` | A workspace | Where Flink jobs run |
| `Connector` | `openetl.io/v1alpha2` | The org | A version of an external connector package: its descriptor |
| `DeclarativeSource` | `openetl.io/v1alpha1` | The org | A version of a declarative source: its manifest |
| `ConnectorSource` | `openetl.io/v1alpha1` | The org | An OCI registry namespace or a GitHub repository whose connector packages the catalog lists |

`Connector` and `DeclarativeSource` also require `metadata.version`. Use a semantic version such as `1.2.0`, without build metadata (`+…`). Their names can include an owner, such as `acme/billing`.

[Pipeline](./specs/pipeline.md), [Source](./specs/source.md) and [Destination](./specs/destination.md) list every field of those kinds' documents. The fields of each `spec` are defined by the messages in [`proto/openetl/api/v1`](../../proto/openetl/api/v1), whose comments describe them, and read from YAML by [`internal/spec`](../../internal/spec). The [examples](../../examples) are working documents of each common kind. A `Connector` descriptor's fields are in [Connector descriptor](./connector-descriptor.md), and a `DeclarativeSource` manifest's in [Declarative source manifest](./manifest.md).

[Choose and manage connectors](../pipelines/connectors.md) covers package installation and version selection. [Connector source](./specs/connector-source.md) lists the fields for adding a public or private package catalog.

[SQL transforms](./sql.md) lists what a pipeline's `transform.sql` can say: its statements, names, types, operators and functions, and what the engine refuses.

[Webhook](./specs/webhook.md), [dbt project](./specs/dbt-project.md), [Spark cluster](./specs/spark-cluster.md) and [Flink cluster](./specs/flink-cluster.md) complete the resource references. Each field table separates required fields, conditional requirements and defaults.

## The openetl CLI

`openetl` is the command-line client of the API. [Install the CLI](../get-started/install.md) shows how to install it. Run `openetl` for its commands, and `openetl COMMAND -h` for a command's flags.

| Command | What it does |
|---|---|
| `version` | Prints the CLI's version, such as `{{version}}` |
| `apply -f FILE` | Creates or updates the resources in `FILE`, of any kind in the table above |
| `plan -f FILE` | Shows what `apply` would change, and how each pipeline would sync |
| `pause NAME` | Stops a pipeline's scheduled syncs |
| `resume NAME` | Starts a pipeline's scheduled syncs again |
| `sync NAME` | Starts a sync of a pipeline now |
| `reset NAME` | Reads streams from the start on the next sync or run; repeat `--stream STREAM` to select streams |
| `rewind --yes NAME` | Allows recovery from the previous checkpoint, potentially delivering its epoch again |
| `overrides NAME`, `overrides remove NAME FIELD` | Lists paused streams and heal overrides, or removes an override |
| `rescale --size SIZE NAME` | Sizes a pipeline's jobs until its next version, which restarts a running job at a checkpoint; `auto` gives the spec back its say |
| `syncs NAME` | Lists a pipeline's syncs, newest first |
| `versions NAME` | Lists a pipeline's versions, newest first |
| `logs NAME` | Prints a sync's log; `-f` follows a running one |
| `check source NAME`, `check destination NAME` | Checks that a source's or destination's connection works, on a runner, and prints what its connector checked, item by item |
| `preflight NAME` | Checks that a pipeline would run: both connections, then both connectors for the streams it reads and writes; then prints its plan |
| `discover NAME` | Lists a source's streams and columns |
| `connector …` | Packages, publishes, validates, applies, runs and tests connectors; see below |
| `secret set`, `list`, `delete` | Stores the secrets that configs name |
| `principal create`, `list`, `delete`, `disable`, `enable`, `grant`, `revoke`, `password-link`, `sign-out` | Manages users and service accounts, their roles, and users' passwords and sessions |
| `whoami` | Shows who the API key is, and what it may do |
| `key create`, `list`, `delete` | Manages principals' API keys |
| `dataplane list`, `token` | Lists data planes, and manages their runner tokens |
| `audit list` | Lists who changed what, and who read secrets |
| `webhook list`, `deliveries`, `test`, `disable`, `enable`, `delete` | Manages the webhooks platform events go to |
| `incident list`, `get`, `resolve` | Shows what's wrong with pipelines, and what OpenETL did about it |
| `holds NAME` | Lists the columns and cells a pipeline holds back |
| `holds release NAME STREAM COLUMN`, `holds discard NAME STREAM COLUMN` | Patches a hold's values in, or drops them; `release --new-version` patches them into `COLUMN__v2` |
| `quarantine NAME` | Lists the files of rows a pipeline quarantined, newest first, and their rows by cause |
| `quarantine show NAME PATH` | Prints a quarantine file's first lines, which a runner of the pipeline's data plane reads |

`openetl connector` has commands of its own:

| Command | What it does |
|---|---|
| `package` | Builds each directory's `openetl-connector.yaml` for every platform, and writes its executables and descriptor, for a release |
| `publish oci://REGISTRY/NAMESPACE` | Pushes what `package` wrote to an OCI registry, and lists it in the namespace's index |
| `validate` | Checks each directory's `openetl-connector.yaml` without building, or with `--artifact`, a package version in a registry |
| `apply` | Applies connector versions: descriptors and manifests in a file, or `oci://REGISTRY/REPOSITORY[:VERSION]` and `github.com/OWNER/REPO[/PACKAGE][@VERSION]` references. A reference without a version applies the newest version that the connected source covering it offers and that the server can run: the highest stable version, or the highest prerelease if there is no stable one. It fails if no connected source covers the reference. See [Choose and manage connectors](../pipelines/connectors.md#list-and-install-packages) |
| `catalog` | Lists the packages of the connected connector sources, with the reference to apply each by |
| `spec TARGET` | Prints a connector's spec |
| `check --config FILE TARGET` | Checks that a connector reaches its upstream with a config, and prints its items; `--format json` prints the connector's answer in the connector protocol's shape. It exits as [`openetl check`](./pipeline-cli.md#exit-status-of-checks-and-preflights) does |
| `discover --config FILE TARGET` | Lists a source's streams and columns |
| `read --config FILE TARGET` | Reads a source's records into a table, JSON lines or Parquet |
| `test --config FILE TARGET` | Runs the conformance kit's checks against a source or destination |
| `schema file`, `descriptor`, `manifest` | Prints the JSON Schema of `openetl-connector.yaml`, a descriptor or a manifest |

`TARGET` is an executable, a descriptor, a manifest, or a package version by reference: `oci://REGISTRY/REPOSITORY:VERSION` or `github.com/OWNER/REPO[/PACKAGE]@VERSION`.

Commands that call the API use these connection settings:

| Setting | Flag | Environment variable | Default |
|---|---|---|---|
| API URL | `--api-url` | `OPENETL_API_URL` | `http://localhost:8080` |
| API key file | `--api-key-file` | `OPENETL_API_KEY_FILE` | `.openetl/admin.key` |

`OPENETL_API_KEY` supplies the key directly and takes precedence over the key file. The key is sent in the `Authorization: Bearer KEY` header.

When the API refuses a call, the command prints the error after `openetl:`, and ends it with the error's reason in parentheses:

```text
openetl: failed_precondition: principals/owner is the org's last owner; make another owner first (LAST_OWNER)
```

[API errors](./api-errors.md) lists the reasons. A script can match the reason, which does not change, and not the message, which does.

The commands and their help are in [`cmd/openetl`](../../cmd/openetl).

[Pipeline CLI commands](./pipeline-cli.md) lists the arguments, flags and defaults for applying, inspecting and operating pipelines. [Manage connection secrets](../self-host/secrets.md) covers stored values and cloud-secret references.

## openetld

`openetld` runs OpenETL's server side, in one of these roles:

| Role | What it runs |
|---|---|
| `server` | The API, and the console when `--web` names its files |
| `orchestrator` | Workflows, and the placement of jobs on runners |
| `runner` | A data plane's attempts, which it takes from the API |
| `dev` | The server, an orchestrator and a runner in one process; logs are text and sign-in is off unless flags say otherwise |

`openetld bootstrap-key` gives the admin service account a new owner key, in `--bootstrap-key-file`, for when every owner key is lost.

Settings have flag and environment variable forms. For example, `--database-url` corresponds to `OPENETL_DATABASE_URL`. A flag overrides the environment variable, which overrides the default. Each role accepts all settings but uses only those relevant to that role. `openetld ROLE -h` lists settings, variables and defaults. The runner token can also use `OPENETL_RUNNER_TOKEN`, which has no corresponding flag.

[openetld settings](./openetld.md) lists every setting with its flag, variable and default, and the `OTEL_*` variables that set up traces and metrics.

## The API

`openetld server` serves the API on its listen address over Connect, gRPC, gRPC-Web and REST. Calls carry an API key as `Authorization: Bearer KEY`; the console signs in with a session instead.

| Path | What it serves |
|---|---|
| `GET /openapi.yaml` | The REST API's OpenAPI 3 description |
| `/v1/…` | The REST API |
| `GET /healthz` | `ok` while the server is up |

The services, their methods and their messages are defined in [`proto/openetl/api/v1`](../../proto/openetl/api/v1). The OpenAPI description is generated from them into [`internal/api/openapi.yaml`](../../internal/api/openapi.yaml), and the server serves that file.

## Roles

A principal's roles are bound on the org, which covers every workspace, or on one workspace. Each role may do what the roles above it may, and more:

| Role | Bound on | Adds |
|---|---|---|
| `viewer` | The org or a workspace | Reads every resource but the audit log, syncs' logs and incidents included. No role reads secrets' values. |
| `operator` | The org or a workspace | Pauses, resumes, syncs and rescales pipelines; checks and discovers sources and destinations; disables, enables and tests webhooks; resolves incidents; refreshes the connector catalog |
| `editor` | The org or a workspace | Applies sources, destinations, pipelines, dbt projects, webhooks, and Spark and Flink clusters, and deletes them; releases and discards holds; reads quarantined records; sets and deletes secrets |
| `admin` | The org only | Applies connector versions and connector sources; manages principals, their keys and their roles below owner; manages runner tokens; reads the audit log; signs users out and resets their passwords |
| `owner` | The org only | Grants and revokes owner, and manages owners and their keys |

Each API method's role is in [`internal/api/authz.go`](../../internal/api/authz.go).

## JSON Schemas

`openetl connector schema` prints three JSON Schemas, for editors and checks:

| Command | Schema of | File |
|---|---|---|
| `openetl connector schema file` | A package's `openetl-connector.yaml` | [`internal/connectorpkg/openetl-connector.schema.json`](../../internal/connectorpkg/openetl-connector.schema.json) |
| `openetl connector schema descriptor` | A `Connector` descriptor | [`internal/spec/connector.schema.json`](../../internal/spec/connector.schema.json) |
| `openetl connector schema manifest` | A `DeclarativeSource` manifest | [`internal/declarative/manifest.schema.json`](../../internal/declarative/manifest.schema.json) |

Their fields are listed in [openetl-connector.yaml](./connector-file.md), [Connector descriptor](./connector-descriptor.md) and [Declarative source manifest](./manifest.md).

## Platform events

OpenETL records these events, and [webhooks](../../examples/webhook.yaml) deliver them:

| Type | |
|---|---|
| `sync.started`, `sync.succeeded`, `sync.failed`, `sync.stopped` | A sync's progress |
| `pipeline.created`, `pipeline.updated`, `pipeline.deleted` | A pipeline's changes |
| `pipeline.paused`, `pipeline.resumed`, `pipeline.rescaled` | A pipeline paused, resumed or rescaled |
| `stream.paused`, `stream.resumed` | One of a pipeline's streams paused or resumed on its own; `data.stream` names it, and `data.incident` the incident whose playbook paused it |
| `stream.quarantined` | A committed epoch quarantined some of a stream's rows: `data.files` names the [quarantine files](./quarantine-files.md), with their rows by cause |
| `pipeline.overridden` | Heal set an override of a field of the pipeline's spec, or someone removed one: `data.field`, and `data.value` as JSON, empty once it's removed |
| `pipeline.reset` | A pipeline's streams are to be read again from the start: `data.streams`, or every stream when it's left out |
| `pipeline.lagging`, `pipeline.recovered` | A continuous pipeline fell behind its source, or caught up |
| `pipeline.teardown_failed` | What a deleted pipeline's connector kept for it couldn't be removed after 7 days of trying |
| `schema.changed`, `schema.blocked` | A stream's schema changed, or a change was stopped |
| `incident.opened`, `incident.escalated`, `incident.resolved` | An incident's progress |
| `webhook.test` | Sent to one webhook when it's tested, such as by `openetl webhook test` |

[Platform events](./events.md) lists every field of each type's `data`, from the JSON Schema in [`internal/events/event.schema.json`](../../internal/events/event.schema.json).

## Quarantine files

[Quarantine files](./quarantine-files.md) gives where OpenETL keeps a pipeline's quarantined rows, the fields of each line and the codes that say why. It also gives how long OpenETL keeps the files.

## The connector protocol

External connectors implement the protocol in [`proto/openetl/connector/v1`](../../proto/openetl/connector/v1). It defines source and destination operations, host services and error types. The [Go SDK](../../sdk/go) implements this protocol. [Build a connector](../build-connectors/index.md) explains the contracts and development workflow.

## Built-in connectors

[Built-in connectors](./built-in-connectors.md) has every config field of `faker`, `stdout` and `parquet`. Other connectors define their own config references and release them with their code. The official connectors' references are in [openetl-connectors](https://github.com/openetl-io/openetl-connectors).
