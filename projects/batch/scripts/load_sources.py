"""Load the two source tables into the demo's SQL Server: `python scripts/load_sources.py`.

Run it from the project directory after `docker compose up -d`, with the two CSV files in
source_data/ (source_data/README.md says where to download them). It creates the
`education` database, (re)creates dbo.student and dbo.education_costs, and loads them.
Running it again replaces both tables with the files' contents.

Only the standard library: the files are checked here (columns and row counts), and the
SQL runs through `sqlcmd` inside the container, so nothing else is installed.
"""

from __future__ import annotations

import csv
import subprocess
import sys
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
SOURCE = PROJECT / "source_data"
DATABASE = "education"

# table -> (file, rows, [(column, SQL type)]). The rows are what the README's results were
# computed on: a file with a different count is another version of the dataset.
TABLES = {
    "student": (
        "student-mat.csv",
        395,
        [
            ("school", "VARCHAR(10)"),
            ("sex", "VARCHAR(10)"),
            ("age", "INT"),
            ("address", "VARCHAR(10)"),
            ("famsize", "VARCHAR(10)"),
            ("Pstatus", "VARCHAR(10)"),
            ("Medu", "INT"),
            ("Fedu", "INT"),
            ("Mjob", "VARCHAR(20)"),
            ("Fjob", "VARCHAR(20)"),
            ("reason", "VARCHAR(20)"),
            ("guardian", "VARCHAR(20)"),
            ("traveltime", "INT"),
            ("studytime", "INT"),
            ("failures", "INT"),
            ("schoolsup", "VARCHAR(10)"),
            ("famsup", "VARCHAR(10)"),
            ("paid", "VARCHAR(10)"),
            ("activities", "VARCHAR(10)"),
            ("nursery", "VARCHAR(10)"),
            ("higher", "VARCHAR(10)"),
            ("internet", "VARCHAR(10)"),
            ("romantic", "VARCHAR(10)"),
            ("famrel", "INT"),
            ("freetime", "INT"),
            ("goout", "INT"),
            ("Dalc", "INT"),
            ("Walc", "INT"),
            ("health", "INT"),
            ("absences", "INT"),
            ("G1", "INT"),
            ("G2", "INT"),
            ("G3", "INT"),
        ],
    ),
    "education_costs": (
        "International_Education_Costs.csv",
        907,
        [
            ("Country", "NVARCHAR(100)"),
            ("City", "NVARCHAR(100)"),
            ("University", "NVARCHAR(200)"),
            ("Program", "NVARCHAR(200)"),
            ("Level", "NVARCHAR(50)"),
            ("Duration_Years", "FLOAT"),
            ("Tuition_USD", "INT"),
            ("Living_Cost_Index", "FLOAT"),
            ("Rent_USD", "INT"),
            ("Visa_Fee_USD", "INT"),
            ("Insurance_USD", "INT"),
            ("Exchange_Rate", "FLOAT"),
        ],
    ),
}

SQLCMD = ["/opt/mssql-tools18/bin/sqlcmd", "-C", "-S", "localhost", "-U", "sa", "-b"]


def fail(message: str) -> None:
    print(f"error: {message}", file=sys.stderr)
    sys.exit(1)


def read(table: str) -> list[list[str]]:
    name, expected_rows, columns = TABLES[table]
    path = SOURCE / name
    if not path.is_file():
        fail(f"{path.relative_to(PROJECT)} is missing: download it first (source_data/README.md)")
    text = path.read_text(encoding="utf-8-sig")
    delimiter = ";" if text.split("\n", 1)[0].count(";") > 1 else ","
    rows = [r for r in csv.reader(text.splitlines(), delimiter=delimiter) if r]
    header, rows = [h.strip() for h in rows[0]], rows[1:]
    wanted = [c for c, _ in columns]
    if header != wanted:
        fail(f"{name}: expected the columns {wanted}, found {header}")
    if len(rows) != expected_rows:
        fail(
            f"{name}: expected {expected_rows} rows, found {len(rows)} — another version of the dataset?"
        )
    return rows


def literal(value: str, sql_type: str) -> str:
    value = value.strip()
    if value == "":
        return "NULL"
    if sql_type in ("INT", "FLOAT"):
        float(value)  # raises on a non-number: better here than as a SQL error
        return value
    return "N'" + value.replace("'", "''") + "'"


def script(data: dict[str, list[list[str]]]) -> str:
    lines = [
        "SET NOCOUNT ON;",
        f"IF DB_ID('{DATABASE}') IS NULL CREATE DATABASE {DATABASE};",
        "GO",
        f"USE {DATABASE};",
        "GO",
    ]
    for table, rows in data.items():
        columns = TABLES[table][2]
        lines.append(f"DROP TABLE IF EXISTS dbo.{table};")
        lines.append(
            f"CREATE TABLE dbo.{table} (" + ", ".join(f"[{c}] {t}" for c, t in columns) + ");"
        )
        for start in range(0, len(rows), 500):  # SQL Server takes at most 1000 rows per VALUES
            values = ",\n".join(
                "(" + ", ".join(literal(v, t) for v, (_, t) in zip(row, columns)) + ")"
                for row in rows[start : start + 500]
            )
            lines.append(f"INSERT INTO dbo.{table} VALUES\n{values};")
        lines.append("GO")
    lines.append(
        "SELECT 'student', COUNT(*) FROM dbo.student "
        "UNION ALL SELECT 'education_costs', COUNT(*) FROM dbo.education_costs;"
    )
    return "\n".join(lines) + "\n"


def sqlcmd(sql: str, *extra: str) -> subprocess.CompletedProcess:
    # The password stays in the container: sqlcmd reads it from SQLCMDPASSWORD, set there
    # from the MSSQL_SA_PASSWORD that docker-compose.yml took from .env.
    command = 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" exec "$@"'
    return subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "sqlserver",
            "sh",
            "-c",
            command,
            "sh",
            *SQLCMD,
            *extra,
        ],
        cwd=PROJECT,
        input=sql,
        text=True,
        capture_output=True,
    )


def wait_for_server(seconds: int = 120) -> None:
    deadline = time.monotonic() + seconds
    while True:
        done = sqlcmd("", "-Q", "SELECT 1")
        if done.returncode == 0:
            return
        if time.monotonic() > deadline:
            fail(
                "SQL Server did not answer. Is it running (`docker compose up -d`, then "
                "`docker compose ps`)?\n" + (done.stderr or done.stdout).strip()
            )
        time.sleep(3)


def main() -> None:
    data = {table: read(table) for table in TABLES}
    wait_for_server()
    done = sqlcmd(script(data), "-h", "-1", "-W")
    if done.returncode != 0:
        fail("loading failed:\n" + (done.stderr or done.stdout).strip())
    counts = dict(
        line.split()
        for line in done.stdout.splitlines()
        if line.split()[:1] in (["student"], ["education_costs"])
    )
    print(
        f"Loaded into database '{DATABASE}': "
        + ", ".join(f"dbo.{t} {n} rows" for t, n in counts.items())
    )


if __name__ == "__main__":
    main()
