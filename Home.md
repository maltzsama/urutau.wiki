# Urutau — issue burn-down report

**Date:** 2026-09-23
**Scope:** close every open issue except the three explicitly out of scope
([#40](https://github.com/maltzsama/urutau/issues/40),
[#116](https://github.com/maltzsama/urutau/issues/116),
[#134](https://github.com/maltzsama/urutau/issues/134)) and
[#337](https://github.com/maltzsama/urutau/issues/337) (deferred on request).

Work was shipped in reviewable batches: sync `main` → branch → implementation
and tests (unit + end-to-end) → pull request → Sourcery and CI green → merge →
next batch. Every batch was verified against a real stack (MySQL binlog →
Iceberg via Polaris/RustFS, read back through Trino), not just unit tests.

## Shipped

| Batch | Issues | PR |
| --- | --- | --- |
| Live re-partitioning (runtime worker scaling) | #312 | [#342](https://github.com/maltzsama/urutau/pull/342) |
| KEDA autoscaling for worker StatefulSets | #298 | [#344](https://github.com/maltzsama/urutau/pull/344) |
| Helm chart hardening | #339 #340 #341 | [#346](https://github.com/maltzsama/urutau/pull/346) |
| Dashboard routing and state-publish cost | #336 #338 | [#347](https://github.com/maltzsama/urutau/pull/347) |
| History / eventlog correctness | #329 #332 #333 #334 #335 | [#348](https://github.com/maltzsama/urutau/pull/348) |
| History performance | #330 #331 | [#349](https://github.com/maltzsama/urutau/pull/349) |
| Coordinator pump under re-slice | #343 | [#352](https://github.com/maltzsama/urutau/pull/352) |
| Documentation refresh | #345 | [#353](https://github.com/maltzsama/urutau/pull/353) |

## What changed

### Runtime re-partitioning (#312) — PR #342

A running coordinator can re-slice a table across a different number of
workers without a restart: new owners are registered so their Hello is
accepted the moment a pod starts, the table's input is paused so its drain
converges under continuous load, the routing snapshot is swapped atomically,
and removed owners are drained and retired. A batch never spans a flip.

### KEDA autoscaling (#298) — PR #344

Each table's workers run as one StatefulSet whose pod ordinals are the
derived worker-group names (DNS-sanitized). With
`--keda-prometheus-address`, the operator renders one `ScaledObject` per
table that sets `workers.max`, driven by
`urutau_coordinator_pending_batches` (the table's outstanding batches) rather
than lag. The coordinator never writes replicas — it follows
`spec.replicas`, so KEDA (or a manual `kubectl scale`) is the only writer.

### Helm chart (#339, #340, #341) — PR #346

- CRD carries `helm.sh/resource-policy: keep`, so `helm uninstall` no longer
  deletes every `CDCPipeline`.
- The webhook renders only when enabled, and the render fails loudly when
  cert-manager is off and no `caBundle` is supplied (instead of shipping a
  webhook that blocks all writes).
- Standard scheduling knobs (`imagePullSecrets`, `nodeSelector`,
  `tolerations`, `affinity`, `topologySpreadConstraints`, `podAnnotations`,
  `priorityClassName`), an optional PodDisruptionBudget, and a metrics
  Service/ServiceMonitor; the operator RBAC was synced with the code.

### Dashboard (#336, #338) — PR #347

The per-worker route now reads the name from the path correctly, and
`PublishState` no longer rebuilds the full coordinator snapshot when there
are no SSE subscribers (with a re-check to close the race).

### History server correctness (#329, #332, #333, #334, #335) — PR #348

The eventlog trail records a per-event sequence number, a dropped-event
marker, and a run-sealed marker; the API surfaces a trail's completeness
(`sealed`, `emitted`, `dropped`, `missing`) and the SPA flags an incomplete
run instead of rendering it as clean. Unknown runs return 404 (not 500),
invalid segments return 400, the SPA escapes values with `textContent`, and
`parseEvents` is pre-sized and reuses its map.

### History performance (#330, #331) — PR #349

Sealed runs' decoded trails are cached in an LRU (`--retained-runs`, default
32), so paging no longer re-downloads S3, and concurrent cache misses are
deduplicated with `singleflight`.

### Coordinator pump under re-slice (#343) — PR #352

A re-slice pauses one table so its drain can converge, but the pump used to
park on that table's next batch — so every other table's batches stalled
behind it in the shared reader channel for the whole drain. The paused
table's batches are now **buffered** and flushed, in order, after the flip,
while the pump keeps routing every other table.

The fix is proven two ways:

- a deterministic unit test (`TestPumpDoesNotParkOnPausedTable`) that hangs
  on the pre-fix code;
- an end-to-end test with **three** tables writing continuously while one is
  re-sliced out (1→3) and back in (3→1), asserting the live layout after
  each flip, that a fresh key lands under the new layout, and that all three
  tables converge exactly — no loss, no duplicate.

### Documentation (#345) — PR #353

An audit of the docs against the code, fixing what had drifted: the missing
coordinator flow-budget flags, the operator's KEDA flags, and the worker's
`--maintenance` flag in the CLI reference; the (false) instruction to pass
`--metrics-addr` to the collapsed `urutau run` — the dashboard is a
coordinator feature; the re-slice description in the distributed guide (a
paused table no longer stalls the others, and KEDA scales on backlog, not
lag); the missing `urutau_coordinator_pending_batches` metric; KEDA
autoscaling in the Kubernetes guide; `incremental` mode in the roadmap; a
broken anchor; and the README's version, release link, and `/docs/sources`
route. The docs build passes with `onBrokenLinks: 'throw'`.

## Verification

- `go test -race ./...` and the architecture import test pass.
- End-to-end runs against the in-cluster minikube stack (MySQL, RustFS,
  Polaris, Trino) for the re-slice scenarios, including a three-table
  scale-out/scale-in run repeated for stability.
- The docs site builds with no broken links or anchors.
- CI (lint, test, cross-platform builds) and Sourcery are green on every
  merged PR.

## Still open

- [#337](https://github.com/maltzsama/urutau/issues/337) — deferred on
  request (dashboard authentication).
- [#350](https://github.com/maltzsama/urutau/issues/350),
  [#351](https://github.com/maltzsama/urutau/issues/351) — opened after the
  burn-down started; not part of this scope.
- [#40](https://github.com/maltzsama/urutau/issues/40),
  [#116](https://github.com/maltzsama/urutau/issues/116),
  [#134](https://github.com/maltzsama/urutau/issues/134) — explicitly out of
  scope.
