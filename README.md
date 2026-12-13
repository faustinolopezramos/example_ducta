# demo_ducta — four Ducta projects, and the order to show them in

Working demonstrations of [Ducta](https://github.com/faustinolopezramos/ducta),
each one exercising a different pipeline type against real data. Every project
here has been run end to end; the READMEs record what actually happened, not
what the configuration intends.

## Which one to run

| Project | Pipeline types | Runs with no infrastructure? | Needs |
|---|---|---|---|
| [`batch`](projects/batch) | `batch`, `ml` | no | Docker (its own SQL Server) and two public CSV files to download; `xgboost` |
| [`detect_fraud`](projects/detect_fraud) | `batch`, `ml` | **yes**, once `creditcard.csv` is downloaded | `creditcard.csv` (144 MB, Kaggle, not in this repository); `xgboost` |
| [`hybrid`](projects/hybrid) | `hybrid`, `batch`, `streaming` | **yes**, for `orders.hybrid_enrichment` | Docker + Redpanda for the Kafka pipelines |
| [`streaming`](projects/streaming) | `streaming` | no | Docker + Redpanda |

`hybrid` has a path that runs on a laptop with nothing installed but Ducta and
a JVM — the one to fall back on if a database or broker fails on stage. `detect_fraud`
needs no server either, only its dataset (see its README).

## Cold start, in one command each

```bash
# Medallion + quality gates over 395 students and 907 education-cost rows
# (needs its SQL Server loaded first: projects/batch/README.md, "Run it")
cd projects/batch && ducta start --env dev --pipeline golden.transformation

# type: hybrid — a batch phase that feeds a streaming phase in one execution
cd projects/hybrid && ducta start --env dev --pipeline orders.hybrid_enrichment

# Medallion + a temporal-split XGBoost over 284 807 card transactions (needs creditcard.csv)
cd projects/detect_fraud && ducta start --env dev --pipeline ml.fraud_detection
```

`streaming` and `hybrid` both publish Redpanda on ports 9092, 8082 and 29092 (and
Redpanda Connect on 4195): bring one down (`docker compose --profile streaming down`)
before starting the other.

Each run writes a certificate under `<data dir>/<env>/.ducta/runs/<run-id>/`.
List and verify them from the project directory:

```bash
ducta certify list
ducta certify verify --run-id <id>        # a unique prefix of the id is enough
```

## Before presenting

```bash
make validate     # every project, every environment, without starting Spark
make hybrid-demo  # the one pipeline that runs end to end with no infrastructure
```

`ducta config validate` checks the files against the schema, every reference between
them, dependency cycles, that each node's `inputs` keys are real parameters of its
function, and imports every node function — all without starting Spark. Run
`make hybrid-demo` once ahead of time so the Spark connectors (Kafka, Delta) are
already downloaded when you present. `make` alone lists the targets.

## Install

Once, in a fresh environment (Python 3.11–3.15, and a JDK 17 or 21 for Spark):

```bash
# 1. An environment of its own: a venv, or conda
python -m venv .venv && source .venv/bin/activate      # or: conda create -n demo python=3.13 && conda activate demo

# 2. Ducta 0.4.0. Until it is on PyPI, from a checkout of Ducta:
pip install "/path/to/ducta[all]"

# 3. What each project needs (Ducta, plus XGBoost for batch and detect_fraud)
pip install -r projects/batch/requirements.txt         # and the same for the project you run

# 4. macOS only, for XGBoost (batch, detect_fraud): the OpenMP library, which pip cannot install
brew install libomp                                    # or, in a conda environment: conda install -c conda-forge llvm-openmp
```

Then, in the project's directory, `ducta check -e dev` before the first run: it imports every
node function, so a missing package or library is reported there, in a second, and not halfway
through a pipeline.

These projects need Ducta 0.4.0 or later: `hybrid` connects its streams to the catalog by dataset
name (`output: silver.orders.enriched`), which 0.4.0 introduced. Verified end to end on Python
3.14 with PySpark 4.2 and Java 21, from a clean copy of this repository; on Python 3.15 (pandas 3)
too, except the Kafka streams, whose `stream plan` was checked.

There is no PySpark pin and no connector coordinate to keep in step with it: a fresh environment
gets PySpark 4.2, and Ducta gives each local session the Kafka and Delta jars built for the
PySpark it finds (Scala 2.13 for Spark 4, 2.12 for 3.5). The same projects run on PySpark 3.5;
on a Java 21 with PySpark 3.5, also set
`spark.sql.execution.arrow.pyspark.enabled: "false"` in `settings.spark_config` (Spark 3.5's
bundled Arrow cannot run on that JDK; PySpark 4's can).

## How the projects are configured

All four use Ducta's format-2 project layout (see *Install* above). The files that exist grow with the
project, and each one has a single job:

```
ducta.yaml              settings, `defaults`, and only what each environment changes
catalog/<layer>.yaml    every dataset, once, one file per layer   (batch, hybrid)
quality/profiles.yaml   reusable quality profiles                  (hybrid)
pipelines/<name>.yaml   one file per pipeline: its nodes, their inputs, outputs and checks
.ducta/schema/          JSON Schemas: editor completion and inline errors
```

A dataset states only what is its own. Format, write mode and the empty-dataset
contract are the same for every dataset of a layer, so they are written once under
`defaults.catalog` in `ducta.yaml`, by glob (`"bronze.*"`). The same goes for what
every stream node of a pipeline shares (`defaults.stream`).

Unknown keys are errors reported with file and line, so a typo cannot silently
change a run. When a value is not what you expected, follow it instead of
searching the files:

```bash
cd projects/hybrid
ducta config show --env prod                          # the project as prod resolves it
ducta config explain settings.max_parallel_nodes --env prod   # which file and line set it
ducta config diff dev prod                            # every value that differs
ducta config schema --out .                           # refresh .ducta/schema/ after upgrading Ducta
```

## What each project is for

**`batch`** — the substantial one. Declarative JDBC ingestion (`kind: ingest`,
no Python), PySpark transformations, quality gates that block on real defects,
dataset contracts, three XGBoost models with baseline gates, experiment
tracking, run certificates, and one table of every training run
(`ml.run_leaderboard`, kept in the format the catalog says).

**`detect_fraud`** — a Medallion over the public credit-card fraud dataset and one XGBoost
model with a *temporal* split, a baseline gate (it must beat a logistic regression, not only a
constant) and a confidence interval on the test score. It runs in about 45 seconds the first time and 20 after that, and shows
what an ML pipeline looks like when the target is 0.17 % of the rows.

**`streaming`** — a pure Structured Streaming Medallion over Kafka, with fraud
scoring on a 5-minute sliding window. Self-contained apart from Docker: the
compose file brings up a broker *and* an event generator, so there is nothing to
sign up for and no data to download.

**`hybrid`** — two things at once. A Lambda architecture, where one Silver table
is written by a stream and read by both a streaming query and a batch job; and a
`type: hybrid` pipeline, where a batch phase and a streaming phase run in a
single execution and a streaming node depends on batch nodes. Its README
explains which cross-type dependency directions Ducta supports and why.

## Layout

```
projects/
  batch/        medallion + ML over SQL Server
  detect_fraud/ medallion + temporal-split XGBoost over a CSV (no server)
  streaming/    Kafka -> Delta lakehouse, fraud scoring
  hybrid/       Lambda architecture + a type: hybrid pipeline
```
