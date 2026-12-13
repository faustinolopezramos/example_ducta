# streaming — real-time fraud scoring on a Kafka → Delta lakehouse

A Structured Streaming Medallion pipeline: e-commerce events land from Kafka,
get parsed and typed, then scored for fraud over a **5-minute sliding window**
with `HIGH`/`MEDIUM`/`LOW` classification.

This is the most self-contained demo — Docker generates its own event stream, so
there is no external service to sign up for and no data to download.

```
Redpanda Connect ─→ Kafka topic ─→ Bronze ────→ Silver ─────→ Gold
 (event generator)  ecommerce-      raw Kafka    parsed JSON   5-min windowed
                    events          envelope     typed cols    fraud scoring
                                    (Delta)      (Delta)       (Delta)
```

## What you need

| | |
|---|---|
| Python | 3.11–3.15 (verified on 3.14; on 3.15 `stream plan` only) |
| Ducta | `pip install -r requirements.txt` (Ducta 0.4.0 or later) — verified with 0.4.0 on PySpark 4.2 |
| Docker | for Redpanda + the event generator |
| Java | 17 or 21 |

The Kafka and Delta connectors are downloaded from Maven on first run — the
first start takes a minute longer and needs network. Ducta picks the builds for the
installed PySpark (see *Connectors* below).

## Run it

### 1. Start the broker and the event generator

```bash
docker compose --profile streaming up -d
```

Two containers come up:

- **redpanda** — a Kafka-compatible broker on `localhost:9092`
- **connect** — Redpanda Connect running `config.yml`, which synthesises one
  e-commerce event every 2 seconds into the `ecommerce-events` topic

Confirm events are flowing:

```bash
docker exec streaming-redpanda rpk topic consume ecommerce-events --num 3 --offset start
```

### 2. Run the pipeline

See what it will do first — each node's source, sink, trigger and checkpoint — without
starting Spark or touching Kafka:

```bash
ducta stream plan --pipeline redpanda_fraud_lakehouse_stream --env dev
```

Then run it:

```bash
ducta stream run --pipeline redpanda_fraud_lakehouse_stream --env dev
```

The command stays in the foreground while the three queries run and prints a table of
them every so often (the `ROWS/s` column is the rate each query *processed* its last batch
at, not how fast events arrive: the generator emits one every two seconds). Ctrl-C stops them
and prints what each one did.

**Stopping with Ctrl-C.** Each query is stopped with Spark's `stop()`, which interrupts the
micro-batch that is in flight. Spark may then log `InterruptedException` / "Job cancelled"
errors with Java stack traces, and the closing summary can show that node as `failed` even
though you stopped it. The interrupted batch is not committed: the checkpoint makes the next
run redo it, so nothing is half-written.

### 3. Watch the layers fill

```bash
find data/lake/dev/bronze/fraud_events   -name '*.parquet' -not -path '*_delta_log*' | wc -l
find data/lake/dev/silver/fraud_events_clean -name '*.parquet' -not -path '*_delta_log*' | wc -l
find data/lake/dev/gold/fraud_predictions   -name '*.parquet' -not -path '*_delta_log*' | wc -l
```

Exclude `_delta_log` — that directory holds Delta's transaction log, including
`*.checkpoint.parquet` files that look like data but are not.

### 4. Check the predictions

Ducta checks every gold micro-batch before it reaches the table (the node's `quality:` in
`pipelines/redpanda_fraud_lakehouse_stream.yaml`: score not negative, no prediction without
its user, event or risk level). Each batch's result is in
`data/lake/dev/quality/redpanda_fraud_lakehouse_stream/gold_fraud_predictions/history.json`
(`gate_action: pass | block`); a batch that fails goes whole to
`data/lake/dev/quarantine/redpanda_fraud_lakehouse_stream/gold_fraud_predictions` instead:

```bash
cat data/lake/dev/quality/redpanda_fraud_lakehouse_stream/gold_fraud_predictions/history.json
```

The gold table only has rows once a window and its 30-second watermark have closed, so
give the stream two or three minutes first.

Verified (real run, dev, PySpark 4.2, 4½ minutes): Bronze 132 events, Silver 127, Gold 63
scored windows (37 `HIGH`, 12 `MEDIUM`, 14 `LOW`), every gold batch `pass`, nothing
quarantined. The log says once that Spark could not cache gold's micro-batch: Spark cannot
cache a batch of this aggregation (its `max(struct(...))`), so Ducta checks and writes it
uncached — slower, same result.

### 5. Tear down

```bash
docker compose --profile streaming down
```

The `hybrid` project publishes the same ports (9092, 8082, 29092, 4195): only one of the two
can be up at a time.

## What each layer does

### Bronze — `bronze_ingest_redpanda`

Reads the Kafka topic and writes the **raw envelope** to Delta, untouched:
`key`, `value`, `topic`, `partition`, `offset`, `timestamp`, `timestampType`. The JSON payload is
still an unparsed binary blob here. That is the point of Bronze: it is the record
of exactly what the broker delivered, before any interpretation.

Trigger: every 10 seconds, `maxOffsetsPerTrigger: 100`.

### Silver — `silver_clean_events`

Parses the JSON out of `value` into typed columns — `event_id`, `user_id`,
`amount` (double), `country`, `payment_method`, `event_type`, `event_time`
(timestamp), `device_type`, `session_id` — drops nulls, and partitions the
output by `year`/`month`/`day` of `event_time` in UTC (`ducta.yaml` sets the Spark session's
time zone to UTC, so the partition does not depend on the machine).

### Gold — `gold_fraud_predictions`

The interesting one. Over a **5-minute sliding window** watermarked on
`event_time`, it computes per-user velocity features (`user_tx_count_5m`,
`user_total_amount_5m`) from the user's **purchases**, flags refunds and high-risk
countries, and combines amount, velocity and country into a `score` —
`amount / amount_threshold`, times `1 + 0.2 × purchases + 0.5 × high-risk country` —
that it buckets into `risk_level` ∈ `HIGH` / `MEDIUM` / `LOW`.

Only purchases are transactions. Views and refunds carry an amount too, but a view moves
no money and a refund returns it, so neither adds to the velocity, the amount or the
score, and a window with no purchase in it is not written at all.

The two flags look at **every event of the window**: `is_refund` is 1 if any of the
user's events in it is a refund, and `is_high_risk_country` if any comes from a listed
country. The other columns (`amount`, `country`, `event_type`…) describe the window's
**largest purchase**, so a row can show `country = US` and still carry
`is_high_risk_country = 1` because of another event from MX beside it.

The window slides every minute, so one purchase is counted in up to five overlapping
windows, and the table has a row for each: count rows per user and window, not per
purchase.

A real scored row looks like this:

| user_id | amount | country | user_tx_count_5m | score | risk_level |
|---|---|---|---|---|---|
| user_33 | 348.64 | GB | 1 | 2.789 | HIGH |

**Gold produces its first row a little later, and that is correct.** A windowed
aggregation in `append` mode only emits a window once the watermark has passed its
end. The earliest window holding the first event ends within a minute of it, and the
watermark adds 30 seconds, so the first rows appear after one to two minutes; Bronze
and Silver fill immediately.

Silver and Gold read their input with `maxFilesPerTrigger: "1000"`, not `"1"`. Each
Silver commit writes several files, so a 1-file cap made Gold read slower than the chain
wrote: in one run Silver had reached version 101 while Gold had read only up to 20, and
92 of Gold's 100 commits wrote no rows. Size the cap against the files your upstream
writes per trigger, not the events.

## The generator

`config.yml` is a Redpanda Connect mapping, and its shape is deliberate — the
downstream logic only demonstrates anything if the data exercises it:

- **~40 distinct users**, so several events per user land inside a 5-minute
  window and `user_tx_count_5m` actually varies.
- **High-risk countries mixed in** (`MX`, `NG`, `RU` alongside `US`, `DE`, `GB`…)
  so `is_high_risk_country` fires.
- **`refund` and `view` among the event types**: refunds feed Gold's `is_refund` flag,
  and neither counts as a purchase.
- **Amounts in [5.00, 500.00]**, keyed by `user_id` so per-user ordering holds
  within a partition.

Change the shape of the data by editing the `mapping` block; the pipeline picks
it up on the next run.

## Connectors

`ducta.yaml` names no connector. Every node here reads or writes Kafka or Delta, and Ducta
gives the local Spark session the jars built for the installed PySpark:
`spark-sql-kafka-0-10_2.13:4.2.0` and `delta-spark_4.2_2.13` on PySpark 4.2, their `_2.12`
builds on 3.5. The run's log shows the coordinates it resolved.

That is what used to break this demo: a connector built for another Scala (a `_2.12` jar on
PySpark 4, which is Scala 2.13) resolves and downloads, then fails on the first read with
`NoClassDefFoundError: scala/Serializable`. A `spark.jars.packages` of your own in
`settings.spark_config` is added to Ducta's; your own Kafka or Delta coordinate (a mirror,
another build) replaces Ducta's.

## Streaming input format: `delta_stream`

Silver and Gold read their upstream Delta table as a stream, spelled
**`delta_stream`** here:

```yaml
silver_clean_events:
  kind: stream
  stream:
    input: {format: delta_stream, path: "${paths.output}/${env}/bronze/fraud_events"}
```

Since Ducta 0.3.0 an input may also be written `format: delta`: it is an alias of
`delta_stream` (the same `DeltaStreamingReader`). Older versions accepted only
`delta_stream` and failed a `delta` input at start-up with `UNSUPPORTED_FORMAT` —
Silver and Gold never started while Bronze kept running, which looked like a data
problem rather than a config one. Outputs are `format: delta`.

## Checkpoints

`defaults.stream` sets one `checkpoint_location`, `data/lake/<env>/checkpoints`, and Ducta keeps
each node's under `<pipeline>/<node>` in it:
`data/lake/dev/checkpoints/redpanda_fraud_lakehouse_stream/gold_fraud_predictions`
(`ducta stream plan` prints each one). The next run resumes where the last one stopped;
`ducta stream reset --pipeline redpanda_fraud_lakehouse_stream --env dev` starts every node
from the beginning (it shows what it removes and asks first).

Silver (deduplication) and Gold (the window) keep state, and Spark fixes the number of state
partitions in the checkpoint on the first run. `defaults.stream` sets it,
`shuffle_partitions: 4`, instead of inheriting twice the cores of whichever laptop ran first;
size it to production before a real first run.

## Environments

`ducta.yaml` holds the base settings; `environments:` states only what `dev`,
`sandbox` and `prod` change (logging, parallelism, how many streaming
pipelines may run at once). `dev` is the one to use locally. Data and
checkpoints go to `data/lake/<env>/`, so environments never share state.

## Layout

```
ducta.yaml                   Spark session (UTC), streaming settings, environments
catalog.yaml                 Empty: no batch node reads these tables, so the stream nodes
                             declare their I/O inline
pipelines/
  redpanda_fraud_lakehouse_stream.yaml   The three nodes: I/O, triggers, windows.
                                         `defaults.stream` holds what all three share
                                         (append mode, mergeSchema, 10-second trigger,
                                         checkpoint folder, state partitions)
requirements.txt             Ducta
docker-compose.yml           Redpanda broker + Redpanda Connect generator
config.yml                   The synthetic event generator's mapping (not Ducta config)
src/
  streaming_fraud_realtime.py   The three transformation functions
```

`ducta config validate --env dev` checks the pipeline — including that every
transform module imports — without starting Spark. `ducta config explain` shows
where a value comes from (for example a node's trigger, which is inherited from
`defaults.stream`), and `ducta config show --pipeline redpanda_fraud_lakehouse_stream`
prints the three nodes fully written out. `data/` appears when you run something and
is gitignored; `.ducta/schema/` (editor completion and inline errors) is committed,
and `ducta config schema --out .` refreshes it.
