# batch — Medallion + ML on SQL Server

A full Medallion pipeline over a real database: **Bronze → Silver → Gold → three
XGBoost models**, with quality gates between every layer and a hash-sealed run
certificate for each execution (signed too, if you set `evidence_level: signed`
and `DUCTA_CERTIFICATE_KEY`).

This is the demo to run first. Every one of its seven pipelines completes, and it
exercises most of what Ducta does: declarative JDBC ingestion, Python
transformations, data-quality checks with blocking gates, ML training with
baseline gates, experiment tracking, and run certificates.

```
dbo.student ─┐                                    ┌─→ ml.student_performance  (regression, R²=0.82)
             ├─→ Bronze ─→ Silver ─→ Gold ────────┼─→ ml.student_risk         (classification, AUC=0.71)
dbo.education_costs ─┘      clean     features    └─→ ml.country_classifier   (classification, AUC=0.83 on unseen countries)
```

## What you need

| | | Needed for |
|---|---|---|
| Python | 3.11–3.15 (verified on 3.14 and 3.15) | everything |
| Ducta | `pip install -r requirements.txt` (Ducta 0.4.0 or later, and `xgboost`) — verified with 0.4.0 on PySpark 4.2 | everything |
| Java | 17 or 21 — see [Java and PySpark](#a-note-on-java-and-pyspark) | everything |
| `xgboost` | in `requirements.txt`; on macOS also the OpenMP library: `brew install libomp`, or in a conda environment `conda install -c conda-forge llvm-openmp` | the three `ml.*` pipelines |
| Docker | runs the SQL Server that Bronze reads (`docker-compose.yml`) | everything — Bronze reads it |
| Source data | two public CSV files, downloaded into `source_data/` (see below) | everything |

`xgboost` is not a Ducta dependency; the ML nodes in `src/ml.py` import it directly.

## Run it

### 1. Start SQL Server and load the source tables

Set the password first. Ducta connects with it, and `docker-compose.yml` starts SQL Server
with it as `sa`'s:

```bash
cp .env.example .env        # then change DUCTA_CONNECT_PASSWORD in .env
```

SQL Server refuses a weak password: 8 or more characters, with three of upper case, lower
case, digits and symbols.

Download the two datasets into `source_data/`. `source_data/README.md` gives each link, and
the file name each one must have:

- `student-mat.csv`: UCI *Student Performance*. The download holds `student.zip`, which holds this file (395 rows).
- `International_Education_Costs.csv`: Kaggle *Cost of International Education* (907 rows).

Then start the server and load them:

```bash
docker compose up -d                 # SQL Server 2022 on localhost:1433 (healthy after ~30 s)
python scripts/load_sources.py       # creates the `education` database and its two tables
```

The script checks each file's columns and row count before it loads anything, and prints
`Loaded into database 'education': dbo.student 395 rows, dbo.education_costs 907 rows`.
Running it again replaces both tables. On Apple silicon the SQL Server image runs under
emulation: it works, and starts a little slower. If port 1433 is taken, start it with
`SQLSERVER_PORT=14330 docker compose up -d` and set `port: 14330` in `sources.yaml`.

`sources.yaml` declares the connection. The credentials are not in it: Ducta reads them
from `.env` or the environment, using the connection name as the prefix (`ducta_connect` →
`DUCTA_CONNECT_USER`, `DUCTA_CONNECT_PASSWORD`).

`sources.yaml` also sets `url_params: {trustServerCertificate: "true"}`. SQL Server 2022
in Docker presents a self-signed certificate, and without it Bronze fails with
`failed the TLS check (certificate not trusted…)`. The setting encrypts the connection but
does not verify who answers, so it is for a local dev server. Against a real one, delete it
and install the server's CA in the Java truststore.

`docker compose down` stops the server and keeps the data in its volume. `docker compose
down -v` deletes that too.

### 2. Run the layers

```bash
ducta start --env dev --pipeline ml.student_performance --reuse-upstream
ducta start --env dev --pipeline ml.student_risk --reuse-upstream
ducta start --env dev --pipeline ml.country_classifier --reuse-upstream
```

Each pipeline declares `depends_on`, so the first command walks the whole chain from
Bronze (`bronze.ingestion` → `silver.clean` → `golden.transformation`) before it trains.
Without `--reuse-upstream` every command would re-run that chain — Bronze would read
SQL Server three times. With it, the next two print `Reusing materialized
'bronze.ingestion'` (and Silver, and Gold) and train on the tables already written: the
same metrics, about 17 s instead of 21 s for `ml.student_risk` on this laptop.

A layer is re-run anyway when its configuration or its code in `src/` changed since its
tables were written; the log says which. What reuse cannot see is SQL Server itself: a
database has no modification time to compare, so after the source tables change, run
`ducta start --env dev --pipeline bronze.ingestion` (or pass `--rerun-all`).

To try other hyperparameters without editing `hyperparams.yaml`, pin some of them: the
rest are still searched.

```bash
ducta start --env dev --pipeline ml.student_performance --hyperparams '{"max_depth": 4}'
```

### 3. Compare every run in one table

`ml.run_leaderboard` trains nothing. It joins the tracked runs with the model each
one registered and its run certificate, and writes one row per run to
`uc.runs.leaderboard`:

```bash
ducta start --env dev --pipeline ml.run_leaderboard   # run it after the ml.* pipelines
```

The row holds the run's hyperparameters (`param_*`, the winning ones from the search),
its final metrics (`metric_*`), `model_name` / `model_version`, `code_hash`, `split_applied`
and `certificate_id`. The format it is kept in — parquet, Delta, CSV or JSON — is the
`format:` of `uc.runs.leaderboard` in `catalog/uc.yaml`: change that line and run it again.
The three models measure different things, so there is no single column to rank on: sort
by the `metric_*` of the model you care about (`metric_test_auc`, `metric_test_r2`…). The same
table is in ducta-server's web app (`pip install ducta-server`), and `ducta experiment list --env dev` /
`ducta experiment runs --env dev <experiment-id>` list the runs in the terminal (`--env`
is what points them at this project's `mlops_path`).

### 4. Prove what happened

```bash
ducta certify list
ducta certify verify --run-id <run-id>
```

A run certificate is a hash-sealed record of one execution: which nodes ran,
their outcome, input/output fingerprints, every quality verdict, and the
environment. `verify` recomputes the hash and tells you whether the file was
altered.

## What the source tables look like

Bronze reads two tables with no Python at all — `kind: ingest` in
`pipelines/bronze.ingestion.yaml` hands the read to Ducta's `IngestionExecutor`, which
resolves the JDBC connection, downloads and verifies the driver, and writes the
declared output:

| Table | Rows | Content |
|---|---|---|
| `dbo.student` | 395 | UCI *Student Performance* schema — demographics, study habits, absences, three period grades G1/G2/G3 |
| `dbo.education_costs` | 907 | International study costs — country, university, programme, level, tuition, rent, visa, insurance |

### The JDBC driver is pinned by hash

Ducta refuses to download a driver JAR it cannot verify, so `sources.yaml`
carries the SHA-256 of `mssql-jdbc-9.4.1.jre11.jar`. That means the driver
loaded into your Spark JVM is the exact reviewed artifact; a swapped or tampered
JAR fails the check instead of executing.

If you change the driver version, change the hash with it. You can obtain it the
same way this one was verified:

```bash
URL=https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/9.4.1.jre11/mssql-jdbc-9.4.1.jre11.jar
curl -fsSL -o d.jar "$URL"
shasum -a 1 d.jar | cut -d' ' -f1     # must equal `curl -fsSL $URL.sha1`
shasum -a 256 d.jar | cut -d' ' -f1   # this is the value to paste
```

`driver: {allow_unverified_driver_download: true}` skips the check. Keep that for
a private mirror whose hash genuinely is not known in advance.

## The quality gates are the point

Every layer declares checks that assert what the transformation must have
*achieved*, not what the source happened to contain — that is what makes them
able to fail. `gate: {max_errors: 0}` blocks a node whose checks error. Every
intermediate dataset also carries a contract (`empty_dataset`, set once for each
layer under `defaults.catalog` in `ducta.yaml`) checked before any node reads it.

| Layer | Checks |
|---|---|
| Silver | row floors; `G3` in 0–20; no nulls in the ML target and its inputs; yes/no columns folded to exactly `yes`/`no`/`unknown`; one row per programme |
| Gold | `entity_id` and `university_id` uniqueness; flags in 0–1; no nulls in derived cost totals |
| ML | non-empty; no nulls in the target; `min_pass_rate` and `score_threshold` on the gate |

### Conflicting source records, resolved in Silver

The source genuinely has duplicates: 907 rows carry only **892 distinct**
`(Country, University, Program, Level)` keys — 15 programmes are listed twice at
different costs (e.g. the same PhD at 33,000 and 34,000). They are not identical
rows, so `dropDuplicates()` keeps both. Silver now keeps **one row per programme**
(`University, Program, Country, City, Level`), averaging what the source says, and
checks it (`duplicates` at `0.0`); Gold's `entity_id` includes `City` and is checked
at `0.0` too. 907 source rows become 894 programmes.

## The ML models, and why the scores are not higher

All three targets are derived in the Gold layer, which makes target leakage very
easy to introduce and very hard to notice. All three feature sets exclude the
columns that *define* their target:

**`ml.student_performance`** — predicts the final grade `G3`.
Excludes `Performance_Score` and `Grade_Avg`, both computed from `G3` itself.
Keeps `G1`/`G2`: earlier-period grades are genuinely prior information, so using
them is forecasting, not leakage.
→ **R² = 0.816, RMSE = 1.89, MAE = 1.23**

**`ml.student_risk`** — early warning on `At_Risk`.
Gold defines the label as `failures >= 2 OR Dalc >= 3 OR Walc >= 3 OR absences >= 10`,
so all four of those are excluded. What remains is context: study habits, family
background, social patterns, earlier grades.
→ **AUC-ROC = 0.713, F1 = 0.659**

**`ml.country_classifier`** — predicts `High_Cost_Country`.
Gold defines it as `Total_Program_Cost > p75`, and `Total_Program_Cost` is
arithmetic on tuition, rent, insurance, duration and visa fee. Every cost
component is excluded; what remains is the cost-of-living index, exchange rate,
programme length (which does multiply tuition and rent in that formula, though dropping
it barely moves the score) and degree level.
→ **AUC-ROC = 0.998, F1 = 0.959** on the held-out rows, and
**AUC-ROC = 0.834 on countries the model has not seen**

Read the first figure with care. The cost-of-living index and the exchange rate are
constant within a city and a country, so together they identify the place, and 63 of the
71 countries have a single value of the target. The held-out rows of a random split mostly
come from places the model has already seen, so 0.998 largely measures how well it
recognises them. The second figure is the node's own metric,
`auc_roc_unseen_countries`: 5-fold cross-validation with every country held out in turn,
logged with the run. It is the one to quote for a destination that is not in the data.

The other two models carry no such caveat: a leaky version of any of the three would
score near 1.00 and collapse in production, and these are the figures of versions that
exclude what defines their target.

**One split, declared once.** Each pipeline file declares its `split:` (method,
`stratify_col`, `test_size`, seed), and `ducta.mlrun.train_with_search` applies it through
`split_dataframe` — no second copy of those values in Python, and the run certificate can
prove this is the split that ran. (If the node cannot see a declared split, it raises
instead of falling back to a plain random one, which would quietly drop the
stratification.) The same call reads the search space from `hyperparams.yaml`, evaluates
on the held-out rows only, applies the baseline gate below, logs the metrics and
registers the model; what is left in each `train_*` node is its own encoding and its
estimator.

**Which rows trained the model.** Each `uc.*.result` table holds every row with its
prediction and a `Dataset_Split` column, `train` or `test`. A score taken over the whole
table includes rows the model has memorised; filter on `Dataset_Split = 'test'` to get the
held-out one — the figures above are computed on exactly those rows (79, 80 and 180 of
395, 395 and 894).

**How much to trust the third decimal.** On 395 students a different holdout moves the
scores. When the nodes moved from scikit-learn's own split to Ducta's, the same models
went from R² 0.833 to 0.825, AUC 0.686 to 0.722 and 0.982 to 0.980; moving to
`train_with_search`, whose seed is the node's own rather than the project's, they went
to R² 0.815 and AUC 0.693 (and, for the country model, 0.981 on the 907 rows of that
time), with F1 from 0.675 to 0.692; on PySpark 4.2 and scikit-learn 1.10 the same
configuration gives R² 0.816 and AUC 0.713, with F1 0.659. The same goes for the data itself: when Silver began to
keep one row per programme (907 to 894 rows), the country model's held-out AUC went from
0.981 to 0.998 and its F1 from 0.869 to 0.959 without any change to the model. A swing of
that size (up to ~0.03 AUC, ~0.02 F1, and more for a different set of rows) is noise
between holdouts, not a better or worse model; read the scores as "well above the baseline", not as precise figures.
The runs are reproducible: the same configuration gives the same numbers every time.

### Baseline gates

Each model must beat a trivial predictor or training aborts before the model
reaches the registry. The metric is chosen per task, and that choice matters:

- **Regression** gates on MAE against the mean predictor.
- **Both classifiers** gate on **AUC-ROC against 0.50**, not F1 — with a required
  margin of 0.05 (risk) and 0.15 (country).

F1 is the obvious choice and the wrong one for both, in opposite directions.
`At_Risk` is 53% positive *and the majority class is the positive one*, so
"flag every student" scores F1 ≈ 0.70 — above this model's 0.659, despite that
predictor being useless. `High_Cost_Country` is only 26% positive, so the
trivial predictor never predicts positive at all and `baseline_f1 = 0.0000` —
a bar every model clears. AUC measures ranking quality, which is what a risk
score is actually used for, and it can be failed in both cases.

F1, precision and recall stay in the metrics and land in the run certificate, so
the weak fixed-threshold behaviour remains visible rather than being dropped.

## Environments

`ducta.yaml` holds the base settings and, under `environments:`, only what each
environment changes:

| Env | Behaviour |
|---|---|
| `base` | The settings as written: MLOps tracking on, fingerprinting on |
| `dev` | Serial execution, DEBUG logging, fingerprinting off — fast iteration. MLOps tracking stays on: the `ml.*` pipelines register their models through it |
| `sandbox` | Two nodes in parallel — validation of MLOps and quality before prod |
| `prod` | Four nodes in parallel; MLOps is required (a run aborts if it cannot track) |

Outputs go to `data/<env>/…`, so environments never overwrite each other.

## A note on Java and PySpark

The ML nodes hand Spark tables to pandas with `toPandas()`, which uses Arrow. A fresh
`pip install -r requirements.txt` brings PySpark 4.2, whose Arrow runs on Java 17 and 21 alike,
so `ducta.yaml` leaves Arrow on.

On PySpark 3.5 with a JDK 21 the bundled Arrow dies inside `toPandas()` with
`sun.misc.Unsafe or java.nio.DirectByteBuffer.<init>(long, int) not available`, and no
`--add-opens` flag helps. There, add `spark.sql.execution.arrow.pyspark.enabled: "false"` under
`settings.spark_config`: the non-Arrow path is slower but correct, and at these row counts the
difference is invisible. (Do not carry that setting to PySpark 4: there `toPandas()` without
Arrow fails on timestamp columns.)

## Known Ducta issues

None open. One thing worth knowing when you inspect results: `ducta quality report`
and `ducta quality trend` take `--pipeline` (the pipeline file name, for example
`--pipeline golden.transformation`) whenever `--env` points at a real project. Without
it they look in the standalone `_adhoc` bucket and say "No quality reports found" for
data that is on disk. `-d` is the name of the quality node, which is not always the
dataset's name in the catalog:

```bash
ducta quality report -d golden.transformation_student --env dev --pipeline golden.transformation
```

The names are the folders under `data/dev/quality/<pipeline>/`.

## Layout

```
ducta.yaml                  Project settings and per-environment differences
catalog/                    Every dataset, once, one file per layer
  bronze.yaml  silver.yaml  golden.yaml  uc.yaml
                            (format and the empty-dataset contract come from
                             `defaults.catalog` in ducta.yaml, by glob)
sources.yaml                JDBC connection + pinned driver hash
docker-compose.yml          The SQL Server that Bronze reads
scripts/load_sources.py     Loads the two downloaded CSVs into it
source_data/                Where the CSVs go (README.md says where to get them)
requirements.txt            Ducta, plus xgboost
hyperparams.yaml            Grids for GridSearchCV, one per ML pipeline
pipelines/
  bronze.ingestion.yaml     Declarative JDBC ingestion (kind: ingest)
  silver.clean.yaml         Cleaning, with the checks it must pass
  golden.transformation.yaml
  ml.student_performance.yaml
  ml.student_risk.yaml
  ml.country_classifier.yaml
  ml.run_leaderboard.yaml   One table of every training run (writes uc.runs.leaderboard)
src/
  silver.py                 Cleaning, typing, deduplication
  golden.py                 Derived metrics, the ML targets and the per-university summary
  ml.py                     Feature assembly and the three training nodes; the split,
                            search, baseline gate and registration are train_with_search.
                            Also build_run_leaderboard, which only reads the tracked runs
```

`ducta config validate --env <env>` checks every file, every reference and
every node function in one go; `ducta config explain` and `ducta config show`
tell you where a value comes from and what the project resolves to. `data/`,
`logs/` and `lib/jdbc/` appear when you run something and are gitignored;
`.ducta/schema/` (editor completion and inline errors) is committed, and
`ducta config schema --out .` refreshes it. `lib/jdbc/` is where Ducta puts the
driver JAR it downloads and verifies against the hash in `sources.yaml` — there
is nothing to install by hand.
