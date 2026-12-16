# Databricks notebook source
# SQL Server-to-SQL Server parity test, with configs/sqlserver_test.yaml
#   1. setup  2. connections (from a query)  3. params  4. connection check  5. validation  6. report  7. failed checks
# Fill the <...> placeholders in the YAML first. Do NOT commit this notebook with real passwords in it.

# COMMAND ----------

# 1. setup: the repo folder is the parent of notebooks/
import os
import sys

ROOT = os.path.dirname(os.getcwd())
sys.path.insert(0, ROOT)
import etl_parity
from etl_parity import connections_from, run_parity
from etl_parity.config import load_config
from etl_parity.readers import make_reader
from etl_parity.runner import error_text

YAML = f"{ROOT}/configs/sqlserver_test.yaml"
ENV = "sqlserver"
print("etl_parity", etl_parity.__version__, "from", os.path.dirname(etl_parity.__file__))

# COMMAND ----------

# 2. connections from a query: ONE row with src_* and tgt_* columns, e.g.
#      src_host, src_db_name, src_username, src_pwd, [src_port, src_schema, src_url]
#    host may be a named instance (SERVER\INSTANCE); db_name may be left out, then give the database in the
#    schema: src_schema = 'STG_DPI.dbo' (tables are read as [STG_DPI].[dbo].[<table>])
#      tgt_host, tgt_db_name, tgt_username, tgt_pwd, [tgt_port, tgt_schema, tgt_url]
#    (alias your columns to these names; anything given here wins over the YAML)
#    Do not display() this DataFrame: it holds the passwords.
CONNECTIONS = connections_from(spark.sql("""
    SELECT <src host col>     AS src_host,
           <src db col>       AS src_db_name,
           <src user col>     AS src_username,
           <src password col> AS src_pwd,
           <tgt host col>     AS tgt_host,
           <tgt db col>       AS tgt_db_name,
           <tgt user col>     AS tgt_username,
           <tgt password col> AS tgt_pwd
    FROM <catalog>.<schema>.<connection table>
    WHERE <the row for this pair>
"""))
print({side: {k: v for k, v in c.items() if k != "password"} for side, c in CONNECTIONS.items()})

# COMMAND ----------

# 3. values for ${...} placeholders in the YAML (e.g. incremental watermarks); {} if none
PARAMS = {
    # "WM_FROM": "2026-12-13 00:00:00",
    # "WM_TO":   "2026-12-14 00:00:00",
}

# COMMAND ----------

# 4. connection check: login, columns and row count of every table, both sides
cfg = load_config(YAML, ENV, CONNECTIONS)
for side, conn in (("SOURCE", cfg.source), ("TARGET", cfg.target)):
    reader = make_reader(spark, conn)
    for t in cfg.tables:
        table = t["name"] if side == "SOURCE" else (t.get("target_name") or t["name"])
        try:
            cols = reader.columns(table)
            n = reader.count(table, None)
            print(f"OK    {side}: {reader.fq(table)}: {n:,} rows, {len(cols)} columns")
        except Exception as e:
            print(f"FAIL  {side}: {conn.user} @ {conn.url}\n      {table}: {error_text(e)}")

# COMMAND ----------

# 5. validation (one run id)
run = run_parity(YAML, env=ENV, params=PARAMS, connections=CONNECTIONS, send_email=False)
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
