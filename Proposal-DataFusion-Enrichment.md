# Proposal: DataFusion enrichment through a transform plugin

**Status:** idea / design proposal. Not scheduled, not accepted.
**Date:** 2026-09-25
**Scope:** in-stream enrichment of CDC batches with joins more complex than today's broadcast lookup, possibly spread across several processes.

The engine stays Go-only. A second language comes in only through the plugin seam, which is already language-agnostic: Arrow Flight over a local socket ([plugin contract](https://maltzsama.github.io/urutau/docs/reference/plugin-contract)). This page proposes a third plugin role, `transform`, and a first plugin for it written in Rust on top of [Apache DataFusion](https://datafusion.apache.org/). The worker calls it at the same point in the pipeline where the built-in enrich stage runs today.

---

## 1. Where enrichment stands today

`internal/enrich` is a columnar broadcast hash join against small reference tables ([Enrichment](https://maltzsama.github.io/urutau/docs/reference/enrichment), [Enrich internals](https://maltzsama.github.io/urutau/docs/architecture/enrich-internals)):

- Each reference is a SQL query over a plain connection. It is read **whole** into a worker-local typed Arrow table plus a `key → row` index, and re-read in full every `refresh` (default 5m). The swap is atomic.
- One join key pair per reference (`on: {customer_id: id}`). Composite keys are listed as "a future need".
- `joinType`: `left`, `inner`, `left semi`, `left anti`. Deletes bypass the join.
- References are independent. Reference A cannot be joined to reference B, and there are no expressions, aggregations or computed columns.
- A reference is capped by `maxRows` (default 5,000,000). The code states the boundary explicitly: *"the reference is small by contract, and if it stops being small the answer is a different tool, not a cache."*
- It runs inside the worker's batcher, after the schema-drift check and before the window side effects and collapse (`internal/worker/worker.go`, `runBatcher`), behind a one-method seam:

  ```go
  type Enricher interface {
      EnrichBatch(ctx context.Context, b *dataplane.Batch, primaryKey []string) (*dataplane.Batch, error)
  }
  ```

- arrow-go has no `index_in` / `if_else` kernel, so the gather step is a hand-written Go loop (the only `//allow:rowloop` in the executor).

This design is right for its target: a few small dimension tables looked up by one key. This proposal keeps it as the default and does not replace it.

## 2. What it cannot do

Needs we can reasonably expect from users, none of which fit the broadcast model:

| Need | Example |
|---|---|
| Composite join keys | `ON e.tenant_id = c.tenant_id AND e.customer_id = c.id` |
| Chained references | order → customer → region (`c.region_id = r.id`) |
| Expressions and computed columns | `CASE WHEN c.tier = 'gold' THEN e.amount * 0.9 END`, `date_trunc`, string functions |
| Aggregated references | "customer's lifetime order count" as a precomputed `GROUP BY` over a reference |
| Lakehouse-native references | dimension tables already in Iceberg or Parquet on S3, not in a SQL database |
| Large references | tens or hundreds of millions of rows, where holding a full copy in every worker is not viable |
| Range and temporal joins | `e.ts BETWEEN p.valid_from AND p.valid_to` (price or FX rate valid at event time) |

The Go enrich could grow some of these (composite keys are cheap and worth doing regardless). Building a SQL planner, an expression engine, Parquet/Iceberg readers and a spilling join in Go is the "different tool" the code comment refers to. DataFusion is that tool, and it already speaks Arrow natively.

## 3. Constraints

1. **No second language in the engine.** No cgo, no FFI, no embedded Rust. The plugin is a separate binary and the engine never links it.
2. **The contract is the product.** The engine only knows the `transform` contract. A DataFusion plugin, a DuckDB plugin, or a Go plugin written by a user must all be possible against the same contract. DataFusion is the first implementation and the motivating one, but not a dependency.
3. **The engine's guarantees do not move.** Position, ordering, collapse and upsert semantics are owned by the engine and must be impossible for a plugin to break, not just documented as "don't".
4. **Opt-in and isolated.** A pipeline without a transform plugin pays nothing. The built-in enrich stays the default.
5. **Same failure model as today.** A failing batch is retried or goes terminal (there is no DLQ in v1). A plugin that dies is restarted the way source and sink plugins are.

## 4. Proposal overview

```
                       worker (Go)                                   plugin (Rust, DataFusion)
 ┌───────────────────────────────────────────────────────┐     ┌──────────────────────────────────┐
 │ ingest → drift check → [ transform ] → window marks   │     │ DoExchange stream per table       │
 │                          │      ▲      → collapse      │     │  ┌────────────────────────────┐  │
 │                          │      │      → commit        │     │  │ events MemTable (per batch) │  │
 │         split: deletes ──┼──────┼──────────► bypass    │     │  │ + registered references     │  │
 │         upserts + __row ─┴─► Flight ──────────────────────►│  │ + cached physical plan      │  │
 │                                 │                       │     │  └────────────────────────────┘  │
 │         take(original, __row) ◄─┴── __row + new columns ◄────│  output: __row + enrich cols     │
 └───────────────────────────────────────────────────────┘     └──────────────────────────────────┘
```

- A new `pluginEnricher` implements the existing `Enricher` interface. The worker does not change beyond selecting it.
- For each batch, the worker sends the plugin **only what it needs**: the non-delete rows, the columns the query references, and a synthetic row id `__row`.
- The plugin returns **only** `__row` plus the new columns. The worker rebuilds the output from the **original** batch with a `take` on `__row` and appends the returned columns.

The row-id protocol (§6) is the core of the design. Because the engine keeps the original columns and only accepts new ones, a plugin has no way to rewrite `__op`, `__pos`, `__commit_ts`, the primary key or any source column. Violations of row rules are detected mechanically on every batch.

## 5. The `transform` role (contract extension)

Additive to the existing contract. `protocolVersion` goes to 2; a v1 plugin keeps working as source/sink.

### 5.1 Lifecycle

Same as the existing contract (§2 of the plugin contract): spawned with `URUTAU_STAGE=transform`, readiness line on stdout, bearer handshake, `urutau.heartbeat` every 2s, anti-orphan watchdog, `urutau.shutdown`.

### 5.2 RPC map

| RPC | Purpose |
|---|---|
| `DoAction urutau.transform.prepare` | Per table, at boot. Request: table name, input Arrow schema (event columns the query may reference, plus `__row`), the user's transform config. Response: the **output schema**: `__row` plus the added columns, with names, types and nullability. The plugin plans the query here and fails if it cannot. |
| `DoExchange` | One long-lived bidirectional stream per table. Urutau writes a batch and the plugin writes back exactly one response batch for it, correlated by `app_metadata` (a monotonic `seq`). Batches are processed strictly in order. |
| `DoAction urutau.status` | As today, plus per-reference state: `loading` / `hot` / `stale`, row count, last refresh, last error. |
| `DoAction urutau.transform.refresh` | Optional. Forces a reference reload (operator tooling). |

`DoExchange` over a unix socket keeps one Arrow IPC stream per table open. There is no per-batch connection setup, and the schema message is sent once.

### 5.3 Output schema is fixed at boot

The sink table is created (`EnsureTable`) before the first batch flows, so the added columns must be known at boot. This is the same problem the wildcard `select: ["*"]` solves today with a synchronous first load.

- `prepare` returns the output schema. The engine appends it to the table's resolved schema before `EnsureTable`.
- A response batch whose schema differs from what `prepare` declared is a **terminal schema-drift error**, with the same wording and behaviour as a source-side drift.
- In distributed mode the coordinator owns DDL, so the coordinator also spawns the plugin once at boot, calls `prepare`, and shuts it down. That is one extra plugin start per boot, the same kind of disclosed cost as today's second wildcard query.

## 6. Row-id protocol and the invariants it enforces

The engine adds `__row: uint32` (0..n-1, in batch order) to the request batch. Each response must satisfy:

| Rule | Why | How the engine checks it |
|---|---|---|
| `__row` values are **strictly increasing** | Collapse is last-wins by in-batch order; reordering changes results | one pass over the returned `__row` |
| **No duplicates** (at most one output row per input row) | A 1:N join would emit the same primary key twice and corrupt the upsert collapse | implied by strictly increasing |
| Output ⊆ input | A transform can drop rows (inner/semi/anti) but never invent them | `__row < n` |
| Only `__row` + declared columns | The plugin cannot touch source columns or the metadata tail | schema compare against `prepare` |

A violation fails the batch with an error that names the rule, the table and the first offending `__row`.

**1:N references.** When a reference can match many rows (a customer's addresses), the query must aggregate to one row per event, for example `array_agg(...)` into a `List` column or `first_value` with an explicit order. The contract enforces this, so the plugin has to decide how to collapse. The DataFusion plugin additionally rejects duplicate join keys at reference load when the user declares a reference `unique: true`, matching today's duplicate-key rejection.

**Deletes.** Delete rows are never sent. The worker splits them out, and they rejoin in their original order with NULLs in the added columns. This keeps today's rule that "a delete always survives every join type", and an upsert delete often carries only the key anyway.

**Snapshot and window rows.** Snapshot-chunk rows and live rows go through the same path. The window dedup (`markBatchSideEffects`) runs **after** the transform, as it does today, so it sees the final key set.

## 7. Spec grammar (sketch)

The `enrich[]` list gets a second kind of item, mutually exclusive with `source:`:

```yaml
tables:
  - source: shop.orders
    target: silver.orders
    primaryKey: [id]
    writeMode: upsert
    enrich:
      - plugin: datafusion           # resolved like source/sink plugins
        onColdStart: drop            # same grammar as today
        timeout: 5s                  # per batch; exceeding it fails the batch
        config:                      # opaque to the engine, validated by the plugin in prepare
          references:
            customers:
              format: mysql
              uri: mysql://repl:replpass@db:3306/shop
              query: SELECT id, tenant_id, tier, region_id FROM customers
              refresh: 5m
              unique: [tenant_id, id]
            regions:
              format: iceberg
              catalog: {uri: http://polaris:8181/api/catalog, warehouse: quickstart_catalog}
              table: dim.regions
              refresh: 1h
            fx:
              format: parquet
              uri: s3://ref/fx_rates/*.parquet
              refresh: 15m
          query: |
            SELECT
              e.__row,
              c.tier                           AS customer_tier,
              r.name                           AS region_name,
              e.amount * fx.rate               AS amount_eur
            FROM events e
            LEFT JOIN customers c ON c.tenant_id = e.tenant_id AND c.id = e.customer_id
            LEFT JOIN regions   r ON r.id = c.region_id
            LEFT JOIN fx          ON fx.currency = e.currency
                                 AND e.created_at >= fx.valid_from
                                 AND e.created_at <  fx.valid_to
```

- `events` is the incoming batch, registered by the plugin as an in-memory table for each exchange.
- The query must select `e.__row`. Everything else it selects becomes an added column.
- A `WHERE` clause or an `INNER JOIN` drops rows, which is the equivalent of today's `inner` / `left semi` / `left anti`.
- The existing built-in `enrich[]` items and a plugin item can coexist on the same table. They run in declaration order.

## 8. The DataFusion plugin

### 8.1 Components

| Piece | Choice |
|---|---|
| Flight server | `arrow-flight` crate (tonic) |
| Query engine | `datafusion` `SessionContext`, one per table |
| References | `TableProvider`s: in-memory `MemTable` for loaded snapshots; the Parquet/object-store listing table; `iceberg-datafusion` for Iceberg (read path only, which iceberg-rust handles well); SQL databases through [`datafusion-table-providers`](https://github.com/datafusion-contrib/datafusion-table-providers) or a plain load into a `MemTable` |
| Memory | a DataFusion `MemoryPool` sized from the plugin config, so exceeding the budget is an explicit error instead of an OOM kill |

### 8.2 Per-batch cost

Worker batches are small (default `maxRows` 1000, `maxInterval` 2s), so parsing and optimising SQL on every batch would dominate. The plugin:

1. plans the query once in `prepare` against a placeholder `events` table with the declared schema;
2. for each batch, swaps the placeholder's data and re-executes the **cached physical plan**;
3. keeps reference hash tables built across batches where the operator allows it, or pre-builds them as indexed `MemTable`s at load.

Point 3 needs measuring: whether DataFusion can reuse a join's build side across executions without rebuilding it is the main performance question of this design.

### 8.3 Refresh and point-in-time semantics

The same model as today. Each reference is re-read on `refresh` and swapped atomically between batches, so a batch never sees two images of one reference. Enriched columns stay **point-in-time**: a replay after a crash may enrich with a newer image. Source columns and positions stay deterministic. The docs already state this for the built-in enrich, and it applies here unchanged.

## 9. Scaling out

"Distributed" here means several levels with different costs. They are listed in the order we would build them.

### Level 0: broadcast per worker (the MVP)

Each worker spawns its own plugin, and each plugin loads every reference. This is today's model with a richer engine. It scales with the number of partitions (`workers.number`), and each worker holds a full copy of the references. The limit is reference size multiplied by worker count.

### Level 1: key-lookup mode (large references without loading them)

For large references stored in columnar form (Iceberg, Parquet), the plugin does not load the reference at all. For each batch:

1. collect the distinct join keys in the batch;
2. scan the reference with those keys as a filter, which lets DataFusion prune Parquet row groups by statistics and bloom filters, and Iceberg files by partition and metrics;
3. join the batch against the (small) result.

This adds latency per batch but keeps memory flat, and it works for references far larger than RAM when they are sorted, partitioned or bloom-indexed on the join key. An LRU cache of recent keys absorbs hot keys. Reference freshness becomes "whatever the last Iceberg snapshot has", which is a better story than a periodic full re-read.

### Level 2: sharded reference service

For references too large to broadcast and too hot to look up per batch, the plugin can run as a **shared service** (its own Deployment) instead of a per-worker subprocess:

- N plugin replicas each hold one hash shard of the reference, sharded by join key;
- the worker hash-partitions each batch by join key, sends each slice to its shard over `DoExchange`, and reassembles the responses by `__row`;
- the engine's ownership model does not change. Rows stay owned by the worker that owns their primary key, and only the lookup is distributed.

This needs two contract additions: a remote endpoint (TCP with mTLS instead of a local socket, reusing `internal/grpctls`), and a key-partitioning declaration in `prepare` (the shard key expression and shard count). A scatter/gather hop per batch is the cost.

Re-partitioning Urutau's own workers by the join key (a true shuffle join) is **not** proposed. Workers are partitioned by primary key because that is what makes the upsert collapse correct, and routing by any other key would break that.

### Level 3: Ballista (evaluate, do not depend on)

[DataFusion Ballista](https://datafusion.apache.org/blog/output/2026/07/12/datafusion-ballista-54.0.0/) runs DataFusion plans across a cluster. It could back Level 2 without writing the sharding ourselves. It releases in step with DataFusion, but its community is small, and Level 2 does not need it. Treat it as an implementation option for the shared service, never as something the contract assumes.

### Memory limits to keep in mind

DataFusion's `HashJoinExec` fails the query today when its build side exceeds the memory budget. Spilling hash join is an open epic behind an off-by-default flag ([apache/datafusion#24768](https://github.com/apache/datafusion/issues/24768)). Until it lands, Level 0 has the same "reference must fit" rule as the Go enrich, only with a much higher ceiling, and Levels 1 and 2 are the real answer for large references.

## 10. Failure handling

| Failure | Behaviour |
|---|---|
| `prepare` fails (bad SQL, unplannable query, output schema rejected) | Pipeline boot fails, naming the table, the reference and the plugin's message |
| Reference not loaded yet | `onColdStart`, the same grammar as today: `drop` drops the batch; `buffer` and `pass` let every row through with NULL added columns (the plugin answers with `__row` for every row) |
| Batch exceeds `timeout` | Batch fails. It is retried within the worker's existing retry budget and then goes terminal. There is no DLQ in v1 |
| Invariant violation (§6) | Terminal. It indicates a plugin bug, and retrying will not fix it |
| Plugin process dies | The worker restarts it (the same supervision as source/sink plugins), calls `prepare` again, and replays the in-flight batch. Enrichment is a pure function of batch and reference image, so replaying is safe |
| Reference refresh fails | Keep serving the last good image. Status reports `stale` with the error. Optionally a `maxStaleness` option makes it terminal |

Nothing in this path touches positions. A batch's position only advances when the sink commits, as today.

## 11. Security and operations

- Reference credentials live in the plugin config file, which the engine already writes with mode `0600` for other plugins. They never appear in logs, and error messages never quote reference values, the same rule as today's duplicate-key message.
- Packaging: the plugin binary ships in the worker image, or as a sidecar image for Level 2. The operator gets a `plugins:` image list per pipeline.
- Metrics: per-table batch latency in the transform, rows dropped, rows returned, reference state and size. They are exposed through `urutau.status` and re-exported by the worker's Prometheus endpoint.

## 12. What this is not

- **Not stream-stream joins.** Joining two CDC streams needs keyed state, watermarks and retractions (an order joined to a customer that later changes). That is a streaming engine's job (Flink, RisingWave, Arroyo). Every reference here is a point-in-time snapshot or a lookup.
- **Not a general transform framework**, at least not first. The same role could filter or compute columns without joins, and nothing in the contract prevents it, but the target use case is enrichment.
- **Not a replacement for downstream modelling.** Many joins belong in the lakehouse (dbt, Trino, Spark) after landing. Enriching in the stream is only worth its cost when the enriched columns must be available at ingest.

## 13. Alternatives considered

| Alternative | Why not (or not yet) |
|---|---|
| Extend the Go enrich (composite keys, chaining, expressions) | Composite keys: yes, independently of this proposal. The rest means writing a query engine in Go |
| Embed DataFusion via cgo/FFI | Breaks the single-language engine and pure-Go builds; one crash takes down the worker |
| DuckDB as the plugin engine | A valid second implementation of the same contract. The C/C++ dependency makes it harder to ship than a static Rust binary |
| Enrich in the sink (Iceberg `MERGE`, ClickHouse dictionaries) | Sink-specific. Only ClickHouse has a good native answer (dictionaries), and it does not cover Iceberg |
| A separate stream processor between source and sink | Contradicts the project's premise of one process with no extra broker or relay |

## 14. Phased plan

| Phase | Deliverable | Exit criteria |
|---|---|---|
| P0: contract | `transform` role, `prepare` + `DoExchange`, row-id protocol, `pluginEnricher` in the worker, a Go **identity** plugin used as the conformance fixture | Invariant checks tested with a deliberately broken plugin (reorders, duplicates, touches a source column); e2e with the identity plugin passes in both modes |
| P1: DataFusion MVP (Level 0) | Rust plugin: MemTable references from SQL and Parquet, one SQL query, cached plan, refresh | Enrichment results equal the built-in enrich on the existing enrich e2e cases; per-batch overhead measured against the built-in path |
| P2: Iceberg and lookup mode (Level 1) | `iceberg-datafusion` references, key-filtered scans, LRU cache | A reference 10× larger than the worker memory limit enriches correctly without OOM |
| P3: sharded service (Level 2) | Remote endpoint with mTLS, shard declaration, scatter/gather in the worker | Throughput and correctness under a worker scale event and a shard restart |
| P4: evaluate Ballista | Spike only | Written decision |

## 15. Open questions

1. **Plan reuse:** can a cached DataFusion physical plan be re-executed with new input data while keeping the join build side in memory? If not, the plugin needs its own pre-indexed reference representation, and much of DataFusion's value for Level 0 goes away.
2. **Batch size:** the worker's batches are sized for sink commits, not for a query engine. Should the transform see coalesced batches, or would that add latency the sink does not want?
3. **Coordinator `prepare`:** starting the plugin in the coordinator only to learn the output schema is clumsy. An alternative is a schema declared in the spec and verified by the plugin, at the cost of a more verbose spec.
4. **Temporal joins and replay:** a range join on `created_at` against versioned rates is deterministic under replay when the reference is append-only and versioned. Should the spec let a reference declare itself versioned, so the "point-in-time" warning can be lifted for those columns?
5. **Order of multiple enrich items:** should built-in and plugin items be freely interleaved, or should plugin items always run last?

## References

- [Enrichment (user reference)](https://maltzsama.github.io/urutau/docs/reference/enrichment)
- [Enrich internals](https://maltzsama.github.io/urutau/docs/architecture/enrich-internals)
- [Plugin contract](https://maltzsama.github.io/urutau/docs/reference/plugin-contract)
- [Apache DataFusion](https://datafusion.apache.org/)
- [DataFusion: spilling hash join epic (#24768)](https://github.com/apache/datafusion/issues/24768)
- [DataFusion Ballista 54.0.0 release](https://datafusion.apache.org/blog/output/2026/07/12/datafusion-ballista-54.0.0/)
- [datafusion-table-providers](https://github.com/datafusion-contrib/datafusion-table-providers)
