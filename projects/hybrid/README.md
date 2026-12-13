# hybrid — Real-Time Order Enrichment (Lambda Architecture)

An e-commerce order pipeline where **orders arrive as a live Kafka stream**
but need enrichment from **reference dimensions (customers, products) that
are only ever updated by batch**. Two Gold tables coexist on purpose — one
streaming, one batch — computing the *same* metrics from two different
freshness/accuracy trade-offs. That coexistence is what "Lambda
architecture" means in practice, and this project is built to let you watch
it happen rather than just read about it.

```
                    BATCH (Ducta's `type: batch`, `ducta start`)
seed_data/customers.csv ─→ Bronze ─→ Silver.customers ─┐
seed_data/products.csv  ─→ Bronze ─→ Silver.products  ─┤ (static side of the join,
                                                         │  re-read fresh every micro-batch)
                                                         ▼
Redpanda ─→ Bronze ─────→ Silver.orders_enriched ───┬──→ Gold: sales_realtime_by_segment
 (orders-  orders_stream   (stream-static JOIN:      │      (STREAMING, 5-min sliding window,
  events    (Delta,         parse + dedup + attach   │       speed layer — fast, approximate)
  topic)    raw envelope)   customer_segment/         │
                            product_category)         └──→ Gold: sales_daily_reconciled
                                                              (BATCH, re-reads the same Delta
                                                               table, exact daily grain —
                                                               batch layer — slow, exact)

                    STREAMING (Ducta's `type: streaming`, `ducta stream run`)
```

This is the third demo in the series. `batch/` shows declarative JDBC
ingestion + PySpark transforms + ML gates. `streaming/` shows a pure
Structured Streaming Medallion pipeline over Kafka. This one shows what
happens when a single Silver table is written by streaming and read by
*both* a streaming query and a batch job — the actual mechanic behind a
Lambda architecture, not just the diagram of one.

## How the project is configured

Three kinds of file, as in every format-2 Ducta project:

- `ducta.yaml` — settings (Spark connectors, streaming, quality) and what each
  environment changes; the dimension checks, as **quality profiles**, are in
  `quality/profiles.yaml`;
- `catalog/<layer>.yaml` — the batch datasets, one file per layer: CSV seeds,
  Delta dimensions, and the streaming Silver table re-read as a batch snapshot.
  Format, overwrite mode and the empty-dataset contract are not repeated on each
  dataset: they come from `defaults.catalog` in `ducta.yaml`, by glob;
- `pipelines/<name>.yaml` — one file per pipeline. Stream nodes declare their
  Kafka/Delta I/O inline under `stream:`; what they all share (append mode,
  `mergeSchema`, the 10-second trigger) is written once under `defaults.stream`.

`ducta config validate --env <env>` checks all of it — schema, references,
every node function — before anything runs. To see what a value resolved to and
where it came from:

```bash
ducta config show --env prod                       # the project as prod sees it
ducta config explain settings.max_parallel_nodes --env prod
ducta config diff dev prod                         # every value that differs
```

## Why customers/products are CSV, not JDBC

Ducta's declarative `kind: ingest` (`ducta/core/execution/ingestion.py`,
`IngestionExecutor`) is **JDBC-only** — it always issues
`spark.read.format("jdbc")`. There's no no-code path for flat files. So
Bronze here (`bronze.ingest_customers` / `bronze.ingest_products` in
`pipelines/bronze.dimensions.yaml`) is a regular `run: module:function` node —
but the *reading* is still fully declarative: `catalog/seed.yaml` points straight at
`seed_data/*.csv` and Ducta's `CSVReader` loads them before either function
runs. The Python side (`src/dimensions.py`) is a thin pass-through, the same
shape as the streaming project's Bronze. CSV keeps the whole batch side
runnable with zero infrastructure, which is the point of a demo dimension
table.

## The `type: hybrid` pipeline — and the direction that does *not* work

This project is named for the Lambda architecture, and its two Gold tables are
produced by a **batch** pipeline and a **streaming** pipeline that never depend
on each other. That is deliberate, and `pipelines/gold.batch_reconciliation.yaml` explains why:

> a streaming pipeline never reaches a "completed" state for a batch pipeline to
> depend on

That is true, and it is a statement about the **pipeline** level. Ducta has a
fourth pipeline type where the opposite direction *is* supported, inside a single
pipeline:

```bash
ducta start --env dev --pipeline orders.hybrid_enrichment
```

`orders.hybrid_enrichment` is `type: hybrid`. Ducta runs its batch nodes to
completion first — through the full batch engine, with parallelism, retries and
quality gates — mirrors their outcome, and only then starts the streaming
queries. So a **streaming node may depend on a batch node**:

```yaml
hybrid_orders_enriched_from_files:
  kind: stream
  after: [hybrid.clean_customers, hybrid.clean_products]   # batch nodes
```

A node belongs to one pipeline, so `orders.hybrid_enrichment` runs its own
batch phase (`hybrid.*` nodes, the same functions as the Lambda dimensions)
and writes its own tables under `data/lake/<env>/hybrid/`. Both check the
dimensions with the same quality profiles from `quality/profiles.yaml`.

`ducta stream plan --pipeline orders.hybrid_enrichment --env dev` shows the split without
starting Spark: the batch phase on one line, then the stream node with its source, sink and
checkpoint.

By the time that query starts, the dimensions it joins against are guaranteed to
exist, because this run wrote them. If the batch phase fails, or a quality gate
blocks it, the streaming phase never starts at all.

```
BATCH PHASE (runs to completion)              STREAMING PHASE (starts after)
seed_data/customers.csv ─→ Bronze ─→ Silver.customers ─┐
seed_data/products.csv  ─→ Bronze ─→ Silver.products  ─┤ stream-static join
                                                        ▼
        seed_data/orders_events/*.json ─→ Gold: orders_hybrid_enriched
```

**It runs with no Docker and no broker.** The orders arrive as JSON files from
`seed_data/orders_events/` rather than Kafka, because what this pipeline
demonstrates is the batch→streaming handoff, not the transport. Verified: 12
seed orders in, 12 enriched rows out, every one carrying the `customer_segment`
and `product_category` its own run's batch phase produced.

The node's trigger is `available_now`, so the query drains what is there and the
command returns by itself instead of running forever.

**Each micro-batch is checked before it is written.** The stream node carries a
`quality:` block — no order without its `customer_segment` and `product_category` — with a
gate. A batch with an order the dimensions cannot enrich is diverted whole to
`data/lake/dev/quarantine/orders.hybrid_enrichment/hybrid_orders_enriched_from_files`
instead of reaching the table, and every batch's verdict is kept in
`data/lake/dev/quality/orders.hybrid_enrichment/hybrid_orders_enriched_from_files/history.json`.
Verified: four micro-batches of three orders, `gate_action: pass` on each. Its checkpoint
is `data/lake/dev/_ckpt/orders.hybrid_enrichment/hybrid_orders_enriched_from_files`;
`ducta stream reset --pipeline orders.hybrid_enrichment --env dev` removes it, so the next
run reprocesses the 12 orders — and appends them again: the sink is append-only, so delete
`data/lake/dev/gold/orders_hybrid_enriched` too if you want 12 rows rather than 24.

## What you need

| | |
|---|---|
| Python | 3.11–3.15 (verified on 3.14; on 3.15 too, the Kafka stream with `stream plan` only) |
| Ducta | `pip install -r requirements.txt` (Ducta 0.4.0 or later: `output: silver.orders.enriched` — a stream naming a catalog dataset — is new in 0.4.0) — verified on PySpark 4.2 |
| Docker | for Redpanda + the event generator |
| Java | 17 or 21 |

The Kafka and Delta connectors are downloaded from Maven on first run, and `ducta.yaml` names
neither: Ducta gives the local session the builds for the installed PySpark
(`spark-sql-kafka-0-10_2.13:4.2.0` and `delta-spark_4.2_2.13` on PySpark 4.2, the `_2.12` ones
on 3.5). A connector pinned for another Scala is what used to break this demo: on PySpark 4 a
`_2.12` jar resolved and then failed on the first read with `NoClassDefFoundError:
scala/Serializable`.

## Run it

### 1. Generate the seed data (once)

```bash
python scripts/generate_seed_data.py
```

Deterministic (seed 42): 300 customers (`customer_id` 1–300, segments
VIP/regular/nuevo, a few intentional duplicate rows with a later
`signup_date` "correction" for Silver's dedup to resolve) and 150 products
(`product_id` 1–150, 10 categories). `config.yml`'s event generator targets
exactly these ID ranges — that's what makes the enrichment join match
instead of coming back empty. The same script writes the 12 order events
(`seed_data/orders_events/orders_01..04.json`, three per file) that
`orders.hybrid_enrichment` streams from files; `make hybrid-demo` from the
repository root generates them first if they are missing.

### 2. Run the batch dimension pipelines

```bash
ducta start --env dev --pipeline bronze.dimensions
ducta start --env dev --pipeline silver.dimensions
```

`silver.dimensions` declares `depends_on: [bronze.dimensions]`, so running
it alone re-runs Bronze first on a clean checkout. Verified: both complete
with `ALL PASSED` quality reports; `silver.dimensions.customers` lands at
300 distinct rows (303 raw rows, 3 deduped by latest `signup_date`),
`silver.dimensions.products` at 150.

### 3. Start Redpanda and the order generator

```bash
docker compose --profile streaming up -d
docker exec hybrid-redpanda-1 rpk topic consume orders-events --num 3 --offset start
```

(`hybrid-redpanda-1` is `<folder>-redpanda-1`: the compose file sets no container name, so it
follows the name of the folder this project is in. The `streaming` project publishes the same
ports: only one of the two can be up at a time.)

Two containers: **redpanda** (Kafka-compatible broker, `localhost:9092`) and
**connect** (Redpanda Connect running `config.yml`, one order event/second
into `orders-events`). Verified: `rpk topic consume` returns well-formed JSON
like `{"customer_id":262,"product_id":91,"quantity":1,"unit_price":61.18,...}`
with IDs inside the seeded ranges.

### 4. Run the streaming pipeline

First see what it will do — each node's source, sink, trigger and checkpoint — without
starting Spark or touching Kafka:

```bash
ducta stream plan --pipeline orders.realtime_stream --env dev
```

Then run it:

```bash
ducta stream run --pipeline orders.realtime_stream --env dev
```

The command stays in the foreground while the three queries run and prints a table of
them every so often; Ctrl-C stops them and prints what each one did.

**Stopping with Ctrl-C.** Each query is stopped with Spark's `stop()`, which interrupts the
micro-batch that is in flight. Spark may then log `InterruptedException` / "Job cancelled"
errors with Java stack traces, and the closing summary can show that node as `failed` even
though you stopped it. The interrupted batch is not committed: the checkpoint makes the next
run redo it, so nothing is half-written.

Verified end to end (real run, dev, PySpark 4.2, 4½ minutes): `silver.orders.enriched`
filled within seconds of the generator starting and reached 245 rows, with
**zero nulls** in `customer_segment`/`product_category` across every row.
`gold.sales_realtime_by_segment` took about a minute to show its first row
in this run — see "Tuning: `maxFilesPerTrigger`" below for why that number
isn't fixed, and "What the two Gold tables demonstrate" for what its 61
accumulated rows looked like next to the batch table. Every gold micro-batch passed its
checks (`gate_action: pass` in `history.json`, nothing quarantined).

### 5. Run the batch reconciliation

Any time after step 4 has produced some data (it doesn't need to still be
running — it reads a Delta snapshot):

```bash
ducta start --env dev --pipeline gold.batch_reconciliation
```

Compare `data/lake/dev/gold/sales/daily_reconciled` (batch, exact) against
`data/lake/dev/gold/sales_realtime_by_segment` (streaming, windowed) for the
same day/segment/category — see "What the two Gold tables demonstrate"
below for what to expect.

## The stream-static join — the mechanism that makes this "hybrid"

`silver_orders_enriched` (`pipelines/orders.realtime_stream.yaml`, transform
`enrich_orders_stream_static_join` in `src/streaming_orders.py`) is the node
that matters. It:

1. Parses the JSON order payload out of Bronze's raw Kafka envelope.
2. Applies `.withWatermark("event_time", "30 seconds")` **before**
   `dropDuplicates(["order_id", "event_time"])` — required ordering so Spark
   can bound and evict dedup state.
3. Reads `silver.dimensions.customers` / `silver.dimensions.products` — two Delta tables written
   entirely by the **batch** pipelines above — with a plain
   `spark.read.format("delta").load(...)` inside the function body, then
   `.join(F.broadcast(...), ...)`.

That third step is the actual hybrid mechanism, and its behavior is real
Spark semantics, not a Ducta feature: a static DataFrame joined against a
streaming one is a **stream-static join**, and Spark reopens the static side
fresh **at the start of every micro-batch** (see Spark's Structured
Streaming Programming Guide, "Stream-static Joins"). Concretely: re-running
`silver.dimensions` with corrected customer/product data is picked up by the
already-running stream on its very next trigger — no restart required. The
cost is one small Delta read per micro-batch; both dimension tables are a
few hundred rows, broadcast-joined, effectively free.

Ducta's part is the wiring: the node names its static side in the catalog,

```yaml
lookups:
  customers: silver.dimensions.customers
  products: silver.dimensions.products
```

and the transform (`fn(df, params)`) gets `params["customers"]` as the dataset's
format and path, which `ducta.stream.read_lookup` reads on every call. Because the
tables are named, `ducta check` knows this stream reads what `silver.dimensions`
writes, and `ducta stream plan` lists them (`looks up silver.dimensions.customers`).

## What each layer does

### Bronze

- `bronze.dimensions.customers` / `.products` — CSV → Delta, no transform.
- `bronze_ingest_orders_stream` — Kafka → Delta, raw envelope
  (`key`/`value`/`topic`/`partition`/`offset`/`timestamp`), untouched. Trigger:
  every 10s.

### Silver

- `silver.dimensions.customers` — dedup by latest `signup_date` (window
  function over `customer_id`), validates `segment ∈ {VIP, regular, nuevo}`.
- `silver.dimensions.products` — dedup, lowercases `category`, drops
  non-positive `base_price`.
- `silver_orders_enriched` — the stream-static join described above.
  Verified output columns: `order_id, customer_id, product_id, quantity,
  unit_price, order_amount, event_time, order_date, channel, payment_method,
  customer_segment, customer_country, product_category, product_name` — zero
  nulls in `customer_segment`/`product_category` because the generator's
  customer_id/product_id ranges are, by construction, exactly the seed
  ranges.

### Gold — the Lambda pair

- `gold_sales_realtime_by_segment` (**speed layer**, streaming) — 5-minute
  sliding window (recomputed every 1 minute) over `silver.orders.enriched`,
  grouped by `customer_segment` + `product_category`. Watermark: `event_time`,
  1-minute delay. Output columns: `window_start, window_end,
  customer_segment, product_category, revenue, order_count, avg_basket`.
  **Prioritizes availability over exactness** — an order later than the
  watermark past its window's close is simply excluded from that window.

  Like the `streaming` project's Gold, **this is slow to produce its first row,
  and that's correct**: append-mode windowed aggregation only emits a window
  once the watermark has passed its end, so its first rows appear after one to
  three minutes (window end, plus this node's 1-minute watermark, plus its 15-second
  trigger) even though Bronze/Silver fill immediately.

- `gold.sales.daily_reconciled` (**batch layer**, `ducta start`) — rereads
  `silver.orders.enriched` as a **plain batch snapshot** (`catalog/silver.yaml`
  declares it `format: delta`, not `delta_stream` — the same physical
  table, read a different way) and recomputes the identical
  revenue/order_count/avg_basket grouping at **daily** grain, with no
  windowing, no watermark, and no late-data cutoff. Whatever the speed layer
  missed is included here.

### What the two Gold tables demonstrate

Verified with a real run of 4½ minutes: `silver.orders.enriched` had **245** rows
(the ground truth for the whole run). `gold.sales.daily_reconciled` (batch) summed to
exactly **245** in `order_count` — every enriched order, counted once, because a plain
`groupBy` with no windowing has nothing to exclude. `gold.sales_realtime_by_segment`
(streaming), summed across its 61 sliding-window rows, came to **195** — and that number
answers a different question in two ways at once:

- **It counts an order several times.** Each order lands in every 5-minute window whose
  `[start, start+5min)` contains its `event_time`: at a 1-minute slide, up to five.
- **It leaves recent orders out.** In `append` mode a window is written only once the
  watermark has passed its end, so the last minutes of the run were still in open windows
  when the stream stopped.

Over a short run the second effect wins (195 < 245); over a longer one the first does (an
earlier, longer run of this demo summed to 820 for 384 orders, 2.1×). Neither is a bug.

This is the concrete Lambda-architecture lesson: **the two tables are not
different estimates of the same number** — the speed layer's rows are
answering "what does the last few minutes of activity look like, sliced
finely, right now," and deliberately let one order count toward several
overlapping windows so a dashboard's most recent window is never empty.
The batch layer answers "exactly how many orders and how much revenue,
period" — one row per order, no overlap, no watermark cutoff. Don't sum
the speed layer's windows expecting the batch layer's total; that's the
mistake this demo is built to make visible.

## Tuning: `maxFilesPerTrigger` and backpressure

The `streaming` project's nodes used to cap `maxFilesPerTrigger = "1"` on every
`delta_stream` input, and this project copied that verbatim at first — with
a bad result (the `streaming` project had the same problem and uses `"1000"` too now): with the generator at 1 event/second and a three-hop chain
(Bronze → Silver → Gold, each its own streaming query), Silver committed
new small files faster than a downstream reader capped at 1 file/trigger
could ever drain them. Confirmed by direct observation: 26 straight
micro-batches, 13+ minutes, `numOutputRows: 0` in every one of Gold's Delta
commits, while Silver's file count kept climbing — not "still warming up,"
a backlog that provably never shrinks under that cap, because Gold's
consumption rate (1 file / 15s trigger) was structurally slower than
Silver's production rate. No amount of additional waiting would have fixed
it.

The fix: raise `maxFilesPerTrigger` to `"1000"` (`silver_orders_enriched` sets it;
`gold_sales_realtime_by_segment`, which reads `silver.orders.enriched` by name, gets Ducta's
default for a Delta stream, also 1000) so each trigger drains whatever is actually available
instead of an arbitrary fixed count.
Rerun from a clean checkpoint and Gold started emitting real windows within
about a minute. The general lesson: `maxFilesPerTrigger` has to be sized
against your own generator's throughput and chain depth, not copied from a
different demo with a different event rate — a cap that's too tight doesn't
just slow things down, it can put a streaming aggregation in a state that
never catches up.

## Known Ducta findings (verified against the source and against the running demo)

Building this surfaced five real, source-verified behaviors. The fifth was found
here and is now fixed upstream — the other four are current behavior, not bugs:

1. **A batch dataset's location comes from its name.** A dataset named
   `schema.sub_folder.table_name` with no `path` is written *and* read at
   `<paths.output>/<env>/<schema>/<sub_folder>/<table_name>`, so the catalog
   declares no paths for them. `silver.orders.enriched` is the exception: the
   stream writes it to `silver/orders_enriched`, so its `path` says so. Both stream
   nodes name it (`output:` / `input: silver.orders.enriched`) rather than repeating
   that path, so Ducta knows the stream writes what the batch layer reads.
2. **Placeholders are expanded only under keys literally named `path`,
   `checkpoint_location` or `filepath`.** A transform parameter such as
   `params.customers_path` would reach the function as the literal text
   `${paths.output}/...`. This project no longer writes dimension paths at all:
   `lookups` names the datasets and Ducta fills in their (expanded) paths.
3. **A streaming node's declarative `streaming.watermark` applies to the raw
   input DataFrame, before its `function.key` transform ever runs**
   (`ducta/stream/query_manager.py: _load_streaming_input` applies the
   watermark, then hands off to `_apply_transformations`). `silver_orders_enriched`'s
   raw input is Bronze's Kafka envelope, which has no `event_time` column —
   only `enrich_orders_stream_static_join` creates one, by parsing JSON. This
   node therefore applies its own `.withWatermark("event_time", ...)` in
   Python, after parsing (mirroring the `streaming` project's
   `clean_silver_events`), and does *not* declare `streaming.watermark`. `gold_sales_realtime_by_segment`'s declarative watermark is correct
   as written, because its raw input (`silver.orders.enriched`) already has
   `event_time` as a real column.
4. **A stream node's `quality:` runs on every micro-batch.** `gold_sales_realtime_by_segment`
   checks each batch (revenue not negative, no row without its segment or category) before
   it reaches the table. A batch that fails its gate goes whole to
   `data/lake/dev/quarantine/orders.realtime_stream/gold_sales_realtime_by_segment`, and every
   batch's result is in `data/lake/dev/quality/orders.realtime_stream/gold_sales_realtime_by_segment/history.json`
   (`gate_action: pass | block`). An earlier version of this README said stream nodes
   were never checked; that has not been true since Ducta 0.3.0.
5. **(Fixed upstream, found here) A streaming node's checkpoint never actually
   resumed**: every run appended a fresh id to the checkpoint path and reprocessed the
   source, so re-running `orders.hybrid_enrichment` duplicated its Gold rows. The path
   is deterministic now — `<checkpoint_location>/<pipeline>/<node>` (`ducta stream plan`
   prints each one) — and a re-run resumes: 12 seed orders stay 12 rows however often it runs.

## Environments

| Env | Behaviour |
|---|---|
| `base` | Two parallel batch nodes, one streaming pipeline at a time |
| `dev` | Serial batch execution, DEBUG logging |
| `sandbox` | Up to 2 streaming pipelines |
| `prod` | 4 parallel batch nodes, up to 3 streaming pipelines |

Each is a short block under `environments:` in `ducta.yaml` stating only what
differs from the base settings.

## Layout

```
ducta.yaml                     Spark session (UTC), streaming and quality
                               settings, environments
quality/profiles.yaml          The dimension check profiles, shared by the pipelines
catalog/                       Batch datasets, one file per layer:
  seed.yaml                      the dimension CSVs
  bronze.yaml / silver.yaml      Delta dimensions, and the streaming Silver table
                                 re-read as batch
  gold.yaml                      the batch-layer reconciliation table
  hybrid.yaml                    the hybrid pipeline's own copy of the dimensions
pipelines/
  bronze.dimensions.yaml       CSV → Delta dimensions
  silver.dimensions.yaml       Dedup + checks (profiles)
  orders.realtime_stream.yaml  Speed layer: Kafka → Bronze → Silver join → Gold window
  gold.batch_reconciliation.yaml  Batch layer: exact daily recompute
  orders.hybrid_enrichment.yaml   type: hybrid — batch phase, then streaming phase
config.yml                     Redpanda Connect order generator (not Ducta config)
docker-compose.yml             Redpanda broker + generator
seed_data/                     customers.csv, products.csv, orders_events/*.json
scripts/
  generate_seed_data.py        Deterministic seed generator (seed=42)
requirements.txt               Ducta
src/
  dimensions.py                Bronze pass-through + Silver cleaning (batch)
  streaming_orders.py          Bronze pass-through, the stream-static join,
                               and the speed-layer window (streaming)
  hybrid_orders.py             The hybrid pipeline's enrichment transform
  gold_batch.py                The batch-layer reconciliation
```

`data/` appears when you run something and is gitignored; `.ducta/schema/` (the
JSON Schemas your editor uses for completion and inline errors) is committed.
Refresh it with `ducta config schema --out .`.
