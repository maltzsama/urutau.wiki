# Proposal: a DataFusion transform plugin

**Status:** design proposal. Not scheduled, not accepted.
**Date:** 2026-09-25

## TL;DR

arrow-go gives Urutau columnar data but almost no columnar **compute**. Its function registry has 85 entries: arithmetic, comparisons, boolean logic, cast, filter/take, `is_in`, sort, `unique` and temporal rounding. It has no string functions, regex, date extraction or formatting, conditionals, hashing, JSON, list/struct functions or grouped aggregation. As a result, Urutau today cannot compute a single derived column, evaluates row filters one row at a time through `map[string]any`, and hand-writes row loops where a kernel is missing.

[Apache DataFusion](https://datafusion.apache.org/) is a vectorized query engine on arrow-rs with hundreds of SQL functions, a full join and aggregation engine, and user-defined functions. This proposal adds it **as a plugin, never inside the engine**: a new `transform` plugin role on the existing Arrow Flight contract. For each batch, the worker hands the plugin the rows. The plugin runs one declared SQL `SELECT` over them (derived columns, filters, joins against references) and returns only the new columns. The engine keeps every guarantee it has today, and a plugin has no way to break them.

Joins are one thing this enables, not the reason for it. A simple key lookup is already covered by the built-in enrich, and nobody should add DataFusion for that. The reason is the function library.

---

## 1. The gap, measured

### 1.1 What arrow-go v18.7.0 can compute

Dumped from `compute.GetFunctionRegistry().GetFunctionNames()` against the version in `go.mod`, 85 functions in total:

| Category | Functions |
|---|---|
| Arithmetic | `add` `subtract`/`sub` `multiply` `divide` `negate` `abs` `sign` `power` `sqrt` `ln` `log2` `log10` `log1p` `logb` `sin` `cos` `tan` `asin` `acos` `atan` `atan2` (+ `_unchecked` variants) |
| Rounding | `round` `round_to_multiple` `ceil` `floor` `trunc` |
| Temporal | `round_temporal` `ceil_temporal` `floor_temporal`: nothing else |
| Bitwise | `bit_wise_and` `bit_wise_or` `bit_wise_xor` `bit_wise_not` `shift_left` `shift_right` |
| Comparison | `equal` `not_equal` `greater` `greater_equal` `less` `less_equal` |
| Boolean | `and` `or` `xor` `not` `and_not` (+ Kleene variants) |
| Null / NaN | `is_null` `is_not_null` `is_nan` |
| Selection | `filter` `take` `array_filter` `array_take` |
| Set / hash | `is_in` `unique` |
| Sort | `sort` `sort_indices` |
| Other | `cast` `run_end_encode` `run_end_decode` |

### 1.2 What is missing

| Missing | Examples of what users need |
|---|---|
| **Strings** | `lower`, `upper`, `trim`, `substr`, `split_part`, `concat_ws`, `lpad`, `replace`, `starts_with`, `length` |
| **Regex** | `regexp_like`, `regexp_replace`, `regexp_match` |
| **Dates and times** | `date_trunc`, `date_part`/`extract`, `to_timestamp`, `to_char`, `make_date`, interval arithmetic, time-zone conversion |
| **Conditionals** | `CASE`, `coalesce`, `nullif`, `greatest`, `least`, `if_else` |
| **Lookup** | `index_in` (the reason `internal/enrich` hand-writes its gather loop) |
| **Hashing** | `md5`, `sha256`, `digest`, needed for pseudonymisation and surrogate keys |
| **JSON** | extracting typed fields from a JSON/JSONB column |
| **Nested types** | struct field access, list length/contains/element, map lookup |
| **Aggregation** | any grouped aggregate (`sum`, `count`, `min`, `max`, `array_agg`) and window functions |
| **Integer math** | `mod`, `gcd`, integer division |
| **Joins** | beyond `is_in` membership: composite keys, range predicates, multi-way joins |

### 1.3 What that costs Urutau today

- **No computed columns.** The spec can rename (`as`), cast (`cast`), project (`columnFilter`) and enrich by key. It cannot express `lower(email)`, `date_trunc('day', created_at)` or `sha256(cpf)`. Every such need is pushed downstream, into a second job that re-reads the table.
- **Row-at-a-time filters.** `tables[].filter` is compiled with `expr-lang` and evaluated per row over `map[string]any` (`internal/source/mysql/filter_expr.go:29`, `internal/source/postgres/reader.go:99`). That is the opposite of the columnar hot path the rest of the engine is built around.
- **Hand-written row loops where kernels are missing.** They are marked `//allow:rowloop` in the code: the enrich gather (*"arrow-go v18.7.0 has no index_in"*, `internal/enrich/columnar.go:213,375`) and collapse's grouping (*"hash grouping, no kernel gives the row-index map"*, `internal/dataplane/collapse.go:79`).
- **Enrichment limited to what could be hand-coded**: one key, independent references, no expressions.

The engine-internal loops (collapse, key encoding) stay in Go; they are part of the engine's guarantees. This proposal is about the **user-declared** logic, where the missing library is the whole problem.

## 2. What DataFusion brings

- **The SQL function library**, vectorized over Arrow arrays: string, regex, date/time, conditional, math, hashing (`md5`, `sha224`…`sha512`, `digest`), nested types (`get_field`, `named_struct`, `array_*`, `map_*`), `arrow_cast`/`arrow_typeof`. JSON functions through the [`datafusion-functions-json`](https://github.com/datafusion-contrib/datafusion-functions-json) extension.
- **A real planner and executor**: projection and filter pushdown, expression simplification, a join engine (hash, sort-merge and nested-loop; all join types; composite and range predicates), aggregation and window functions.
- **Readers for where references live**: Parquet on object storage, Iceberg through `iceberg-datafusion` (the read path, which iceberg-rust handles well), and SQL databases through [`datafusion-table-providers`](https://github.com/datafusion-contrib/datafusion-table-providers).
- **Extension points**: Rust UDFs, UDAFs and table providers, so a pipeline-specific function is a plugin rebuild, not an engine change.
- **Arrow in, Arrow out** with no conversion. Batches cross the Flight socket as Arrow IPC and land in DataFusion as-is.

## 3. Constraints

1. **The engine stays Go.** No cgo, no FFI, no embedded Rust. DataFusion lives in a separate plugin binary.
2. **The contract is the product.** The engine only knows the `transform` contract. DataFusion is the first and motivating implementation; DuckDB, or a Go plugin, must be possible against the same contract.
3. **Engine guarantees are enforced, not requested.** Position, in-batch order, primary key, metadata columns and collapse semantics must be impossible for a plugin to alter.
4. **Opt-in.** A pipeline without a transform pays nothing, and the built-in enrich stays.
5. **Same failure model.** Retry, then terminal; there is no DLQ in v1. A dead plugin is restarted like source and sink plugins.

## 4. Where it runs

The transform runs in the worker's batcher at the point where the built-in enrich runs today: after the schema-drift check, before the window side effects and collapse. It sits behind the existing seam:

```go
type Enricher interface {
    EnrichBatch(ctx context.Context, b *dataplane.Batch, primaryKey []string) (*dataplane.Batch, error)
}
```

A `pluginTransform` implements it; the worker does not change beyond selecting it.

```mermaid
flowchart LR
    subgraph W["worker (Go)"]
        I[ingest] --> D[schema-drift check]
        D --> S{split by __op}
        S -- deletes --> M[merge by __row]
        S -- "upserts + __row" --> C[Flight client]
        C --> T["take(original, __row)<br/>+ append new columns"]
        T --> M
        M --> X[window marks] --> K[collapse] --> O[commit]
    end
    subgraph P["transform plugin (Rust)"]
        E["events (MemTable per batch)"] --> Q["cached physical plan<br/>SELECT __row, derived cols<br/>FROM events JOIN refs WHERE ..."]
        R[(references)] --> Q
    end
    C -- "Arrow IPC · DoExchange" --> E
    Q -- "__row + new columns" --> C
```

## 5. The `transform` contract (extension of the plugin contract)

Additive; `protocolVersion` goes to 2. Lifecycle is unchanged (§2 of the [plugin contract](https://maltzsama.github.io/urutau/docs/reference/plugin-contract)): spawned with `URUTAU_STAGE=transform`, readiness line, bearer handshake, heartbeat, anti-orphan watchdog, `urutau.shutdown`.

| RPC | Purpose |
|---|---|
| `DoAction urutau.transform.prepare` | At boot, per table. Request: table name, input Arrow schema (event columns + `__row`), the user's transform config. Response: the **output schema**, meaning `__row` plus every added column with name, type and nullability. The plugin parses, plans and optimises the query here and fails if it cannot. |
| `DoExchange` | One long-lived bidirectional stream per table. Urutau writes one batch and the plugin writes back exactly one response, correlated by a monotonic `seq` in `app_metadata`, strictly in order. |
| `DoAction urutau.status` | As today, plus per-reference state: `loading` / `hot` / `stale`, rows, last refresh, last error. |
| `DoAction urutau.transform.refresh` | Optional: force a reference reload. |

```mermaid
sequenceDiagram
    participant C as coordinator / worker (Go)
    participant P as transform plugin (Rust)
    C->>P: spawn (URUTAU_STAGE=transform) + Handshake
    C->>P: DoAction transform.prepare(table, input schema, config)
    Note over P: parse · plan · optimise · load references
    P-->>C: output schema (__row + added columns)
    Note over C: append to resolved schema → EnsureTable
    loop every batch
        C->>P: DoExchange write(batch seq=n: upserts + __row)
        P-->>C: DoExchange read(seq=n: __row + added columns)
        Note over C: check invariants · take · merge deletes
    end
    loop every 2s
        C->>P: DoAction urutau.heartbeat
    end
```

### 5.1 Output schema is fixed at boot

`EnsureTable` runs before the first batch, so added columns must be known at boot. `prepare` returns them. A response whose schema differs from the one declared is a **terminal schema-drift error**, with the same wording as source-side drift. In distributed mode the coordinator owns DDL, so it spawns the plugin once at boot for `prepare` and then shuts it down. That is the same kind of disclosed cost as today's synchronous wildcard load.

## 6. The row-id protocol: guarantees the plugin cannot break

The worker adds `__row: uint32` (0..n-1, batch order) to the request and sends **only the columns the query references**. The plugin returns **only** `__row` plus the columns it computes. The worker rebuilds the output from the **original** batch with a `take` on `__row` and appends the returned columns. Source columns, the primary key and the metadata tail (`__op`, `__pos`, `__commit_ts`, `__ingest_ts`, `__snapshot`, `__phase`) never make the round trip, so they cannot be altered.

| Rule | Why | Check (every batch) |
|---|---|---|
| `__row` strictly increasing | collapse is last-wins by in-batch order | one pass |
| at most one output row per input row | a fan-out would emit one primary key twice and corrupt the upsert collapse | implied by the rule above |
| output ⊆ input | a transform may drop rows, never invent them | `__row < n` |
| only `__row` + declared columns | the plugin never touches source or metadata columns | schema compare with `prepare` |

A violation is terminal, with an error naming the rule, the table and the first offending `__row`. It is a plugin bug, so retrying will not help.

**Fan-out (1:N).** A lookup that can match many rows must aggregate to one row per event (`array_agg` into a `List`, or `first_value` with an explicit order). The contract forces the query to say which.

**Deletes** are never sent. They rejoin at their original position with NULLs in the added columns. This keeps the existing rule that a delete survives every enrichment.

**Dropped rows follow the source filter's rule.** The existing `filter` already defines this: *a row that leaves the filter produces a delete, so an upsert target drops the stale row*. The transform does the same. On an upsert table, the worker turns every upsert row the plugin dropped into a delete for that key. On an append table, dropping requires the same `filterImmutable` declaration the source filter requires. The engine applies this rule, because it knows exactly which `__row`s were dropped, and the plugin does not have to know it.

## 7. What it enables (spec sketch)

The table gets a `transform` block, the SQL runs over `events` (the incoming batch), and the selected `e.__row` is mandatory:

```yaml
tables:
  - source: shop.orders
    target: silver.orders
    primaryKey: [id]
    writeMode: upsert
    transform:
      plugin: datafusion
      timeout: 5s
      config:                          # opaque to the engine; validated by the plugin in prepare
        references:                    # optional
          fx:
            format: parquet
            uri: s3://ref/fx_rates/*.parquet
            refresh: 15m
        query: |
          SELECT
            e.__row,
            lower(trim(e.email))                                   AS email_norm,
            encode(sha256(concat('s4lt', e.cpf)), 'hex')           AS cpf_hash,
            regexp_replace(e.phone, '[^0-9]', '', 'g')             AS phone_digits,
            date_trunc('day', e.created_at)                        AS created_day,
            CASE WHEN e.amount >= 1000 THEN 'high' ELSE 'std' END  AS amount_band,
            json_get_str(e.payload, 'utm', 'source')               AS utm_source,
            e.amount * fx.rate                                     AS amount_eur
          FROM events e
          LEFT JOIN fx ON fx.currency = e.currency
                      AND e.created_at >= fx.valid_from
                      AND e.created_at <  fx.valid_to
          WHERE e.status <> 'test'
```

Every line of that query uses something arrow-go does not have: string normalisation, hashing for pseudonymisation, regex cleanup, date truncation, conditionals, JSON extraction, and a range (temporal) join. The `WHERE` drops test orders, which the worker turns into deletes on this upsert table (§6).

More use cases:

| Use case | How |
|---|---|
| PII masking / pseudonymisation before data lands | `sha256`, `regexp_replace`, `overlay`, `left`/`right` |
| Typed columns from JSON payloads (Postgres `jsonb`, Kafka messages) | JSON functions, `arrow_cast` |
| Partition and clustering columns derived at ingest | `date_trunc`, `date_part`, `substr` |
| Surrogate or composite keys | `concat_ws` + `digest` |
| Flattening nested structs | `get_field`, `named_struct`, list functions |
| Enrichment beyond one key | composite keys, chained references, aggregated references (`GROUP BY` over a reference) |
| Custom logic | Rust UDFs compiled into the plugin |

The source-side `filter` stays where it is: it runs before rows enter the pipeline, and the snapshot pushes it down into SQL. Replacing its `expr-lang` evaluation is a separate question (§13).

## 8. The DataFusion plugin

| Piece | Choice |
|---|---|
| Flight server | `arrow-flight` (tonic) |
| Engine | one `SessionContext` per table |
| References | `MemTable` for loaded snapshots; Parquet/object-store listing tables; `iceberg-datafusion`; `datafusion-table-providers` or a plain load into a `MemTable` for SQL databases |
| Memory | a bounded DataFusion `MemoryPool` from config, so exceeding the budget is an explicit error, not an OOM kill |

**Per-batch cost.** Worker batches are small (default 1000 rows or 2s). Planning SQL per batch would dominate, so the plugin plans once in `prepare` against a placeholder `events` table and re-executes the **cached physical plan** with new data for each batch. For queries with joins, whether the build side of a join can be kept across executions is the main performance question (§12).

**References** refresh on `refresh` and swap atomically between batches. Enriched columns stay **point-in-time**: a replay may see a newer image. Pure expressions over the event (everything in §7 except the `fx` join) are deterministic under replay.

## 9. Scaling out (for queries with references)

Pure-expression transforms scale with the worker count automatically: each worker's plugin sees only that worker's rows. Only references need a strategy.

| Level | Model | Limit |
|---|---|---|
| 0 | every worker's plugin loads every reference (broadcast) | reference size × worker count |
| 1 | key-lookup mode: for each batch, scan the reference (Iceberg/Parquet) filtered by the batch's distinct keys, with statistics, bloom-filter and partition pruning, plus an LRU cache | latency per batch |
| 2 | shared plugin service: N replicas each hold a hash shard of the reference; the worker scatters each batch by join key and gathers by `__row` | one network hop per batch |
| 3 | [Ballista](https://datafusion.apache.org/blog/output/2026/07/12/datafusion-ballista-54.0.0/) as the backend of level 2 | evaluate only; small community |

```mermaid
flowchart LR
    subgraph WK["worker (owns its PK range)"]
        B[batch + __row] --> H{hash by join key}
        G["gather by __row<br/>+ invariant checks"]
    end
    H -- slice 0 --> S0["plugin shard 0<br/>reference keys ≡ 0 mod N"]
    H -- slice 1 --> S1["plugin shard 1<br/>reference keys ≡ 1 mod N"]
    H -- slice N-1 --> SN["plugin shard N-1"]
    S0 --> G
    S1 --> G
    SN --> G
```

Level 2 needs a remote endpoint (TCP + mTLS via `internal/grpctls` instead of a local socket) and a shard declaration in `prepare`. Urutau's workers stay partitioned by **primary key**: re-routing them by join key would break upsert ownership, so only the lookup is distributed.

DataFusion's hash join currently fails the query when its build side exceeds the memory budget. Spilling is an open epic behind an off-by-default flag ([apache/datafusion#24768](https://github.com/apache/datafusion/issues/24768)). Until it lands, level 0 has the same "must fit" rule as the built-in enrich, with a higher ceiling, and levels 1 and 2 are the answer for large references.

## 10. Failure handling

| Failure | Behaviour |
|---|---|
| `prepare` fails (bad SQL, unknown function, type error, output schema rejected) | boot fails, naming the table and the plugin's message |
| reference not loaded yet | `onColdStart`, as today: `drop` drops the batch; `buffer`/`pass` return NULL reference columns (expression columns are still computed) |
| batch exceeds `timeout` | batch fails; retried within the worker's budget, then terminal |
| invariant violation (§6) | terminal (plugin bug) |
| plugin process dies | restarted, `prepare` re-run, in-flight batch replayed; the transform is a pure function of batch and reference image, so replay is safe |
| reference refresh fails | keep the last good image, report `stale`; optional `maxStaleness` makes it terminal |

Positions never pass through the plugin; they advance only on sink commit.

## 11. What this is not

- **Not for simple lookups.** One key against a small table is the built-in enrich, in Go, with no extra process.
- **Not stream-stream joins.** Joining two CDC streams needs keyed state, watermarks and retractions; that is Flink, RisingWave or Arroyo.
- **Not a way to reshape rows.** No fan-out, no reordering, no new rows. The row-id protocol forbids it by construction.
- **Not a replacement for downstream modelling.** Heavy modelling still belongs in dbt/Trino/Spark after landing. The transform is for logic that must hold at ingest: masking, normalisation, derived partition columns.

## 12. Alternatives considered

| Alternative | Verdict |
|---|---|
| Implement the missing kernels in Go (strings, regex, temporal, hashing, JSON, conditionals, joins) | This means writing a query engine in Go. Upstream arrow-go may add some kernels, but not a planner |
| Embed DataFusion via cgo/FFI | Breaks the Go-only engine and pure-Go builds; a crash takes the worker down |
| Evaluate expressions with `expr-lang` per row | What filters do today; row-at-a-time, `map[string]any`, no joins |
| DuckDB as the plugin engine | Valid second implementation of the same contract; the C++ dependency makes it harder to ship than a static Rust binary |
| Compute in the sink (Iceberg `MERGE`, ClickHouse materialized views) | Sink-specific; Iceberg has no ingest-time compute |

## 13. Phased plan

| Phase | Deliverable | Exit criteria |
|---|---|---|
| P0: contract | `transform` role, `prepare` + `DoExchange`, row-id protocol, dropped-row→delete rule, `pluginTransform` in the worker, a Go identity plugin as conformance fixture | invariant checks proven with a deliberately broken plugin (reorders, duplicates, touches a source column); e2e with the identity plugin in both modes |
| P1: DataFusion, expressions only | Rust plugin: cached plan, full scalar function library, JSON functions, `WHERE` | the §7 query minus the join runs end to end; per-batch overhead measured against no transform |
| P2: references (level 0) | `MemTable` references from SQL/Parquet/Iceberg, refresh, joins | results match the built-in enrich on its e2e cases; composite and range joins covered |
| P3: key-lookup mode (level 1) | key-filtered Iceberg/Parquet scans, LRU cache | a reference 10× the worker memory limit enriches without OOM |
| P4: sharded service (level 2) | remote endpoint + mTLS, shard declaration, scatter/gather | correct under a worker scale event and a shard restart |

## 14. Open questions

1. **Plan reuse across batches:** does re-executing a cached physical plan keep a join's build side, or rebuild it every batch? Answering this gates P2.
2. **Batch size:** worker batches are sized for sink commits. Should the transform see coalesced batches, and at what latency cost?
3. **Coordinator `prepare`:** starting the plugin in the coordinator only to learn the output schema is clumsy. The alternative is a schema declared in the spec and verified by the plugin, at the cost of a more verbose spec.
4. **Source-side filters:** once the plugin exists, should `tables[].filter` be able to delegate its evaluation to it (vectorized) while keeping its pushdown into snapshot SQL?
5. **Deterministic references:** a versioned, append-only reference (FX rates with `valid_from`/`valid_to`) makes a temporal join replay-deterministic. Should the spec let a reference declare that, lifting the point-in-time warning for its columns?

## References

- arrow-go compute registry: `compute.GetFunctionRegistry().GetFunctionNames()` at `github.com/apache/arrow-go/v18 v18.7.0`
- [Apache DataFusion](https://datafusion.apache.org/) · [scalar functions reference](https://datafusion.apache.org/user-guide/sql/scalar_functions.html)
- [datafusion-functions-json](https://github.com/datafusion-contrib/datafusion-functions-json) · [datafusion-table-providers](https://github.com/datafusion-contrib/datafusion-table-providers)
- [DataFusion spilling hash join epic (#24768)](https://github.com/apache/datafusion/issues/24768) · [Ballista 54.0.0](https://datafusion.apache.org/blog/output/2026/07/12/datafusion-ballista-54.0.0/)
- Urutau: [Enrichment](https://maltzsama.github.io/urutau/docs/reference/enrichment) · [Enrich internals](https://maltzsama.github.io/urutau/docs/architecture/enrich-internals) · [Plugin contract](https://maltzsama.github.io/urutau/docs/reference/plugin-contract) · [Pipeline spec: filter](https://maltzsama.github.io/urutau/docs/reference/pipeline-spec)
