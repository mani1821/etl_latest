# Databricks notebook source
# SQL Server-to-SQL Server parity test, with configs/sqlserver_test.yaml
#   1. setup  2. passwords  3. params  4. connection check  5. validation  6. report  7. failed checks
# Fill the <...> placeholders in the YAML first. Do NOT commit this notebook with real passwords in it.

# COMMAND ----------

# 1. setup: the repo folder is the parent of notebooks/
import os
import sys

ROOT = os.path.dirname(os.getcwd())
sys.path.insert(0, ROOT)
import etl_parity
from etl_parity import run_parity
from etl_parity.config import load_config
from etl_parity.readers import make_reader

YAML = f"{ROOT}/configs/sqlserver_test.yaml"
ENV = "sqlserver"
print("etl_parity", etl_parity.__version__, "from", os.path.dirname(etl_parity.__file__))

# COMMAND ----------

# 2. passwords: read by password_env: SRC_DB_PWD / TGT_DB_PWD in the YAML
os.environ["SRC_DB_PWD"] = "<SOURCE_PASSWORD>"
os.environ["TGT_DB_PWD"] = "<TARGET_PASSWORD>"

# COMMAND ----------

# 3. values for ${...} placeholders in the YAML (e.g. incremental watermarks); {} if none
PARAMS = {
    # "WM_FROM": "2026-12-13 00:00:00",
    # "WM_TO":   "2026-12-14 00:00:00",
}

# COMMAND ----------

# 4. connection check: login, columns and row count of every table, both sides
cfg = load_config(YAML, ENV)
for side, conn in (("SOURCE", cfg.source), ("TARGET", cfg.target)):
    reader = make_reader(spark, conn)
    for t in cfg.tables:
        table = t["name"] if side == "SOURCE" else (t.get("target_name") or t["name"])
        try:
            cols = reader.columns(table)
            n = reader.count(table, None)
            print(f"OK    {side}: {reader.fq(table)}: {n:,} rows, {len(cols)} columns")
        except Exception as e:
            print(f"FAIL  {side}: {conn.user} @ {conn.url}\n      {table}: {str(e).splitlines()[0][:300]}")

# COMMAND ----------

# 5. validation (one run id)
run = run_parity(YAML, env=ENV, params=PARAMS, send_email=False)
print("run id:", run.run_id)

# COMMAND ----------

# 6. report
displayHTML(run.report_html)

# COMMAND ----------

# 7. every check that did not pass, and example rows
s = cfg.settings
display(spark.sql(f"""
    SELECT table_name, validation, check_name, status, src_value, tgt_value, detail
    FROM {s.results_table}
    WHERE run_id = '{run.run_id}' AND status NOT IN ('PASS', 'INFO')
    ORDER BY table_name, validation, check_name"""))
display(spark.sql(f"""
    SELECT table_name, validation, kind, key, `column`, src_value, tgt_value
    FROM {s.mismatch_table}
    WHERE run_id = '{run.run_id}'
    LIMIT 200"""))
