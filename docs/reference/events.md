---
title: Platform events
description: Every platform event's type, and every field of its data.
---

The body of a webhook's delivery of one platform event, laid out as Standard Webhooks says. Resources are named as the API names them, such as `workspaces/default/pipelines/shop`.

[Webhooks](../integrate/index.md#events-and-webhooks) deliver the events you choose, each as one `POST` with this JSON body. `type` says which section below applies to `data`.

Every event's JSON follows these rules:

- Field names are in lowerCamelCase. A field that is not required is left out when it is empty, false or zero.
- Resources are named by their API resource names, such as `workspaces/default/pipelines/shop`.
- Times are RFC 3339 strings, in fields whose names end in `Time`. The top-level `timestamp` is the only other time, named as Standard Webhooks names it.
- Durations are numbers of seconds, in fields whose names end in `Seconds`.
- Counts, sizes and other integers are JSON numbers, such as `rows` and `memoryBytes`.
- A value from a fixed list is a lowercase word, or lowercase words joined by `_`, such as `warning` or `crash_loop`. An error's taxonomy code is in uppercase, such as `SCHEMA_DRIFT`.
- `details` maps names to strings.

OpenETL adds event types, fields and values to these lists. A receiver must ignore fields it does not know. It must also accept an event whose `type`, or a field's value, it does not know, such as a new `severity`. Answer such an event with a `2xx` status, or its delivery fails and is retried.

This page is generated from [`internal/events/event.schema.json`](../../internal/events/event.schema.json). The schema allows fields it doesn't list, so ignore any you don't know.

## Top-level fields

| Field | Type | Required | Description |
|---|---|---|---|
| `id` | string | Yes | The event's ID, unique among events, which the delivery's `webhook-id` header carries too. Every delivery of the event, retries included, has the same ID. |
| `type` | string | Yes | What happened: one of the types the sections below describe. Accept an event whose type you don't know. |
| `timestamp` | string | Yes | When the event was recorded, in RFC 3339. |
| `data` | object | Yes | The event's details. What it holds depends on `type`, as the sections below say. |

### When `type` is `sync.started`

A sync, or a continuous pipeline's run, started.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`sync`](#sync) | Yes | The sync. |

### When `type` is `sync.succeeded`

A sync, or a continuous pipeline's run, ended without an error.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`sync`](#sync) | Yes | The sync. |

### When `type` is `sync.failed`

A sync, or a continuous pipeline's run, failed. `error` says why, and `code` is the error's code if it has one.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`sync`](#sync) | Yes | The sync. |

### When `type` is `sync.stopped`

A sync, or a continuous pipeline's run, was stopped before it ended.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`sync`](#sync) | Yes | The sync. |

### When `type` is `pipeline.created`

A pipeline was applied for the first time.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline's first version, with `provenance`. |

### When `type` is `pipeline.updated`

A new version of a pipeline was applied.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The new version, with `previousVersion` and `provenance`. |

### When `type` is `pipeline.deleted`

A pipeline was deleted.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, and its last version. |

### When `type` is `pipeline.teardown_failed`

What a deleted pipeline's connector or Flink cluster kept for it couldn't be removed after 7 days of trying, and is left for someone to remove.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, with `connector` and `error`. |

### When `type` is `pipeline.paused`

A pipeline was paused, by someone or by a playbook.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, with its `version` if someone paused it, or the `incident` if a playbook did. |

### When `type` is `pipeline.resumed`

A pipeline was resumed.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, and its version. |

### When `type` is `pipeline.lagging`

A continuous pipeline's read fell further behind its source than its threshold.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`lag`](#lag) | Yes | How far behind it is. |

### When `type` is `pipeline.recovered`

A continuous pipeline that was lagging caught up, to within half its threshold.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`lag`](#lag) | Yes | How far behind it is now, and since when it had been lagging. |

### When `type` is `pipeline.rescaled`

A pipeline's jobs were rescaled, through the API or by the job loop. A running job stops at a checkpoint and starts again at the new size.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`rescale`](#rescale) | Yes | The rescale. |

### When `type` is `pipeline.overridden`

Heal set an override of a field of the pipeline's spec, or someone removed one.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, with `field` and `value`, and the `incident` if a playbook set it. |

### When `type` is `stream.paused`

One of a pipeline's streams was paused on its own, by someone or by a playbook.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, with `stream`, and the `incident` if a playbook paused it. |

### When `type` is `stream.resumed`

One of a pipeline's streams was resumed.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline, with `stream`. |

### When `type` is `stream.quarantined`

A committed epoch quarantined some of a stream's rows: it set them aside in files in the data plane's object storage instead of writing them. Each file is sent once, in the event of the epoch that committed it.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`quarantine`](#quarantine) | Yes | The stream, the epoch and its files. |

### When `type` is `pipeline.reset`

A pipeline's streams are to be read again from the start.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`pipeline`](#pipeline) | Yes | The pipeline and its version, with `streams`, or none for every stream. |

### When `type` is `schema.changed`

A stream's schema has a new version.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`schemaChange`](#schemachange) | Yes | The new schema, and how it differs from the one before. |

### When `type` is `schema.blocked`

A sync or run failed because of a schema change it can't take. It comes with that sync's `sync.failed`.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`sync`](#sync) | Yes | The sync, with its `error`, and `code` `SCHEMA_DRIFT`. |

### When `type` is `incident.opened`

An incident opened.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`incident`](#incident) | Yes | The incident. |

### When `type` is `incident.escalated`

An open incident became critical.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`incident`](#incident) | Yes | The incident. |

### When `type` is `incident.resolved`

An incident was resolved.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`incident`](#incident) | Yes | The incident, with `resolveTime` and `resolution`. |

### When `type` is `webhook.test`

Sent to one webhook when it's tested, such as by `openetl webhook test`.

| Field | Type | Required | Description |
|---|---|---|---|
| `data` | [`webhookTest`](#webhooktest) | Yes | The webhook. |

## Types

Fields above refer to these types by name.

### `sync`

A sync, or a continuous pipeline's run.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. |
| `sync` | string | Yes | The sync's resource name. |
| `version` | string | Yes | The version of the pipeline it ran. |
| `continuous` | boolean | Yes | Whether it's a continuous pipeline's run, not a scheduled sync. |
| `startTime` | string | Yes | When it started, in RFC 3339. |
| `endTime` | string | No | When it ended, in RFC 3339. Left out until it has. |
| `error` | string | No | What it failed with. Left out if it didn't. |
| `code` | string | No | The error's code, such as `SCHEMA_DRIFT`. Left out if it has none. |

### `pipeline`

A pipeline, and what changed about it.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. In `pipeline.teardown_failed`, the deleted pipeline's. |
| `version` | string | No | The pipeline's version. |
| `previousVersion` | string | No | The version this one replaces. |
| `provenance` | string | No | Where the version came from, such as `cli:shop.yaml#3`. |
| `incident` | string | No | The resource name of the incident a playbook paused the pipeline or stream, or overrode its spec, for. |
| `stream` | string | No | The stream paused or resumed. |
| `connector` | string | No | The resource name of the source, destination or Flink cluster a failed teardown was for. |
| `error` | string | No | What the teardown last failed with. |
| `field` | string | No | The field of the spec that's overridden. |
| `value` | any JSON value | No | The override's value, as the spec would write it: a number for `source.rate_limit_scale`, and a duration string, such as `"2h"`, for `schedule.every`. Left out once it's removed. |
| `streams` | array of string | No | The streams a reset reads again. Left out for every stream. |

### `lag`

How far a continuous pipeline's read is behind its source.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. |
| `sync` | string | Yes | The run's resource name. |
| `lagSeconds` | number | Yes | How far behind the read is, in seconds. |
| `thresholdSeconds` | number | Yes | How far behind counts as lagging, in seconds. |
| `sinceTime` | string | Yes | When it started lagging, in RFC 3339. |
| `stream` | string | No | The stream furthest behind. Left out for the whole read. |

### `rescale`

A pipeline's jobs rescaled.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. |
| `version` | string | Yes | The pipeline's version. |
| `by` | string | Yes | What rescaled it: `api` or `autoscaler`. |
| `size` | [object](#rescalesize) | No | The size the API set. Left out when the job loop rescaled it, or the API gave the spec back its say. The CPU and memory a job gets, as the API's `JobSize` has them. |
| `lanes` | integer | No | The lanes the job loop set. |
| `fromLanes` | integer | No | The lanes of the job it rescaled. |

### `rescale.size`

The size the API set. Left out when the job loop rescaled it, or the API gave the spec back its say. The CPU and memory a job gets, as the API's `JobSize` has them.

| Field | Type | Required | Description |
|---|---|---|---|
| `preset` | string | No | The preset the size is: `xs`, `s`, `m`, `l` or `xl`. Left out for a size that isn't one. |
| `cpuMillis` | integer | Yes | CPU, in thousandths of a vCPU. |
| `memoryBytes` | integer | Yes | Memory, in bytes. |

### `quarantine`

What a committed epoch quarantined of one stream, or of one of a transform's outputs. It names files and counts their rows, and never holds a row's values.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. |
| `sync` | string | No | The resource name of the sync, or the continuous pipeline's run, that committed the epoch. |
| `stream` | string | Yes | The stream, or the transform's output, whose rows were quarantined. |
| `output` | boolean | No | Whether the stream is one of a transform's outputs. |
| `generation` | integer | Yes | The generation of the checkpoint that committed the epoch. |
| `epoch` | integer | Yes | The epoch. |
| `rows` | integer | Yes | How many rows the epoch quarantined, in all its files. |
| `files` | array of [object](#quarantinefiles) | Yes | The epoch's quarantine files of the stream. |

### `quarantine.files[]`

One quarantine file: JSON lines, one per row, in the format the quarantine files reference describes.

| Field | Type | Required | Description |
|---|---|---|---|
| `path` | string | Yes | The file's path below the pipeline's `_quarantine/` directory, such as `3/17/orders/part-00000.jsonl`. |
| `url` | string | Yes | Where the file is in the data plane's object storage. |
| `rows` | integer | Yes | How many rows it holds. |
| `causes` | array of [object](#quarantinefilescauses) | Yes | Its rows by cause, the most first. |

### `quarantine.files[].causes[]`

How many of a file's rows were quarantined for one cause.

| Field | Type | Required | Description |
|---|---|---|---|
| `code` | string | Yes | What was wrong, as the file's lines name it: `json`, `object`, `type`, `range`, `precision`, `nan`, `statement`, `unsent`, `late`, `event_time` or `aggregate`. |
| `column` | string | No | The column that caused it. Left out where no one column did. |
| `notHeld` | string | No | Where the stream holds values that do not fit (`unfitValues: hold`), why these rows' values could not be held: `key`, `cursor`, `destination`, `not_null`, `held_value`, `record` or `transform`. Left out otherwise. |
| `rows` | integer | Yes | How many rows. |

### `schemaChange`

A stream's new schema.

| Field | Type | Required | Description |
|---|---|---|---|
| `pipeline` | string | Yes | The pipeline's resource name. |
| `stream` | string | Yes | The stream. |
| `output` | boolean | No | Whether the stream is one of a transform's outputs. |
| `version` | integer | Yes | The schema's version. |
| `table` | string | Yes | The table it's written to. |
| `columns` | array of [object](#schemachangecolumns) | Yes | Every column of the new schema. |
| `added` | array of string | No | The names of the columns added. |
| `removed` | array of string | No | The names of the columns removed. |
| `changed` | array of string | No | The names of the columns whose type or nullability changed. |

### `schemaChange.columns[]`

A column of a stream's schema.

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | string | Yes | The column's name. |
| `type` | string | Yes | The column's type. |
| `nullable` | boolean | Yes | Whether it can be null. |

### `incident`

An incident.

| Field | Type | Required | Description |
|---|---|---|---|
| `incident` | string | Yes | The incident's resource name. |
| `pipeline` | string | Yes | The pipeline's resource name. |
| `stream` | string | No | The stream it's about. Left out for the whole pipeline. |
| `class` | string | Yes | What kind of incident it is, such as `auth` or `crash_loop`. |
| `code` | string | No | The error's code, if it came from one. |
| `severity` | string | Yes | How serious it is: `warning` or `critical`. |
| `summary` | string | Yes | One line about it. |
| `message` | string | Yes | What happened. |
| `nextSteps` | string | No | What to do about it. |
| `fingerprint` | string | Yes | What identifies the fault across pipelines. |
| `occurrences` | integer | Yes | How many times it has happened. |
| `details` | map of names to string | No | More about it, by name. |
| `sync` | string | No | The resource name of the sync it came from. |
| `firstSeenTime` | string | Yes | When it first happened, in RFC 3339. |
| `lastSeenTime` | string | Yes | When it last happened, in RFC 3339. |
| `resolveTime` | string | No | When it was resolved, in RFC 3339. Left out until it is. |
| `resolution` | string | No | How it was resolved. |

### `webhookTest`

A test delivery.

| Field | Type | Required | Description |
|---|---|---|---|
| `webhook` | string | Yes | The webhook's resource name. |
