# Databricks notebook source
# MAGIC %md
# MAGIC # RQ1.2.3 member access check
# MAGIC
# MAGIC **Every team member runs this notebook once, from their own login, on serverless compute.**
# MAGIC It proves that each member can (1) start Spark in the shared workspace, (2) read every
# MAGIC project table in both catalogs, (3) read the shared Volume, (4) see the Alpaca secret scope,
# MAGIC and (5) write to shared storage. Each run appends one row to a shared log table, and the last
# MAGIC cell shows all members' runs together.
# MAGIC
# MAGIC **Evidence to save:** screenshot cells 3 and 7 (your own results) and, once everyone has run it,
# MAGIC cell 8 (all four members). Add them to `docs/environment_checkpoint.md`.

# COMMAND ----------

# Settings. Change only if your catalog or schema names differ.
SCHEMAS = [
    "workspace.profitable",         # full FNSPID ingest (01_ingest.py)
    "dataset.source_data",          # bronze (02_historical_sources)
    "dataset.cleaned_data",         # silver (03_multisource_features)
    "dataset.features_and_predictions",  # gold
]
VOLUME_PATH = "/Volumes/dataset/source_data/project_files"
SECRET_SCOPE = "tradingcs483"
LOG_TABLE = "dataset.source_data.member_access_log"

# COMMAND ----------

# 1. Who is running, and on what.
import datetime, platform, json
from pyspark.sql import functions as F

user = spark.sql("SELECT current_user() AS u").first()["u"]
run_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
spark_version = spark.version
print(f"user:          {user}")
print(f"run at:        {run_at}")
print(f"spark version: {spark_version}")
print(f"python:        {platform.python_version()}")

# COMMAND ----------

# 2. Distributed Spark test: 10M rows over 8 partitions, checked against the closed form sum.
n = 10_000_000
df = spark.range(0, n, numPartitions=8)
got = df.agg(F.sum("id").alias("s"), F.count("*").alias("c")).first()
assert got["c"] == n and got["s"] == n * (n - 1) // 2, got
spark_ok = True
print(f"spark test passed: {got['c']:,} rows, sum {got['s']:,}, 8 partitions")

# COMMAND ----------

# 3. Read every table in every project schema: row count, column count, and one sample row.
results = []
for schema in SCHEMAS:
    try:
        tables = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {schema}").collect()
                  if not r["isTemporary"]]
    except Exception as e:
        results.append((schema, "(schema)", None, None, "FAIL", str(e).splitlines()[0][:200]))
        continue
    for t in sorted(tables):
        name = f"{schema}.{t}"
        if name == LOG_TABLE:
            continue
        try:
            tdf = spark.table(name)
            rows = tdf.count()
            tdf.limit(1).collect()  # actually reads data files, not just metadata
            results.append((schema, t, rows, len(tdf.columns), "OK", ""))
        except Exception as e:
            results.append((schema, t, None, None, "FAIL", str(e).splitlines()[0][:200]))

reads = spark.createDataFrame(
    results, "schema string, table string, row_count long, columns int, status string, error string")
display(reads)
n_ok = sum(r[4] == "OK" for r in results)
n_fail = sum(r[4] == "FAIL" for r in results)
total_rows = sum(r[2] or 0 for r in results)
print(f"{n_ok} tables read OK, {n_fail} failed, {total_rows:,} rows total")

# COMMAND ----------

# 4. Shared Volume: list project files.
try:
    files = dbutils.fs.ls(VOLUME_PATH)
    volume_ok = True
    print(f"volume OK: {len(files)} entries in {VOLUME_PATH}")
    for f in files[:15]:
        print("  ", f.name)
except Exception as e:
    volume_ok = False
    print("volume FAIL:", str(e).splitlines()[0])

# COMMAND ----------

# 5. Secret scope: list key names only. Values are never printed.
try:
    keys = [s.key for s in dbutils.secrets.list(SECRET_SCOPE)]
    secrets_ok = len(keys) > 0
    print(f"secret scope '{SECRET_SCOPE}' OK: {len(keys)} keys visible")
except Exception as e:
    secrets_ok = False
    print("secret scope FAIL:", str(e).splitlines()[0])

# COMMAND ----------

# 6. Write test: append this run to the shared log table.
row = spark.createDataFrame([(
    user, run_at, spark_version, spark_ok, n_ok, n_fail, total_rows, volume_ok, secrets_ok,
    json.dumps([r[0] + "." + r[1] for r in results if r[4] == "FAIL"]),
)], "user string, run_at string, spark_version string, spark_ok boolean, tables_ok int, "
    "tables_failed int, rows_read long, volume_ok boolean, secrets_ok boolean, failed_tables string")
try:
    row.write.mode("append").saveAsTable(LOG_TABLE)
    write_ok = True
    print(f"write OK: appended to {LOG_TABLE}")
except Exception as e:
    write_ok = False
    print("write FAIL:", str(e).splitlines()[0])

# COMMAND ----------

# 7. Summary for this member. Screenshot this cell.
checks = {
    "Spark distributed test": spark_ok,
    f"Read all project tables ({n_ok} tables, {total_rows:,} rows)": n_fail == 0 and n_ok > 0,
    "Read shared Volume": volume_ok,
    "See Alpaca secret scope": secrets_ok,
    "Write to shared catalog": write_ok,
}
print(f"{user}  |  {run_at}  |  Spark {spark_version}\n")
for k, v in checks.items():
    print(("PASS  " if v else "FAIL  ") + k)
print("\nALL CHECKS PASSED" if all(checks.values()) else "\nSOME CHECKS FAILED, see cells above")

# COMMAND ----------

# 8. All members' runs, latest per user. Screenshot this once all four have run.
display(spark.sql(f"""
    SELECT user, run_at, spark_version, spark_ok, tables_ok, tables_failed, rows_read,
           volume_ok, secrets_ok
    FROM (SELECT *, row_number() OVER (PARTITION BY user ORDER BY run_at DESC) AS rn FROM {LOG_TABLE})
    WHERE rn = 1
    ORDER BY user
"""))
