"""
Configuration: the YAML file, environments, ${PARAM} placeholders and the per-table spec.

The YAML says WHAT to compare; nothing in here touches data.
"""
from __future__ import annotations

import os
import string
from dataclasses import dataclass, field, fields
from typing import Optional

import yaml


# --------------------------------------------------------------------------- connections
def sqlserver_url(host: str, port=None, database: Optional[str] = None) -> str:
    """JDBC url for SQL Server. host may be a named instance, SERVER\\INSTANCE: then the instance's port is found by
    the server (no port unless given). database is optional: without it the login's default database is used, and
    the tables need a database in their schema (schema: STG_DPI.dbo)."""
    host = str(host).strip()
    if "\\" in host:
        url = f"jdbc:sqlserver://;serverName={host}" + (f";portNumber={int(port)}" if port else "")
    else:
        url = f"jdbc:sqlserver://{host}:{int(port) if port else 1433}"
    if database:
        url += f";databaseName={str(database).strip()}"
    return url + ";encrypt=true;trustServerCertificate=true"


@dataclass
class Connection:
    """
    One side of the comparison.
      type: oracle     -> url, user, schema, password | password_env | password_secret
      type: sqlserver  -> url (jdbc:sqlserver://host:1433;databaseName=...), user, schema (default dbo), password...
      type: table   -> name: a template such as "it_bronze_dev.test_only.{table}_src"
    """
    type: str = "oracle"
    # oracle / sqlserver: url, or host + database (+ port) and the url is built
    url: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None                # SQL Server database name / Oracle service name
    user: Optional[str] = None
    schema: Optional[str] = None
    password: Optional[str] = None
    password_env: Optional[str] = None            # environment variable holding the password
    password_secret: Optional[dict] = None        # Databricks secret: {scope: ..., key: ...}
    fetchsize: int = 10_000
    properties: dict = field(default_factory=dict)  # extra JDBC properties (wallet, TLS, Kerberos, ...)
    # table (Databricks / Spark catalog)
    name: Optional[str] = None

    def __post_init__(self):
        self.type = self.type.lower()
        if self.type in ("mssql", "sql_server"):
            self.type = "sqlserver"
        if not self.url and self.host:            # build the JDBC url from host (+ database)
            if self.type == "sqlserver":
                self.url = sqlserver_url(self.host, self.port, self.database)
            elif not self.database:
                raise ValueError(f"{self.type} connection with host needs database (service name)")
            elif self.type == "oracle":
                self.url = f"jdbc:oracle:thin:@//{self.host}:{self.port or 1521}/{self.database}"
        if self.type in ("oracle", "sqlserver"):
            missing = [f for f in (("url", "user", "schema") if self.type == "oracle" else ("url", "user"))
                       if not getattr(self, f)]
            if missing:
                raise ValueError(f"{self.type} connection needs {missing}")
        elif self.type == "table":
            if not self.name or "{table}" not in self.name:
                raise ValueError('table connection needs name with a {table} placeholder, '
                                 'e.g. "it_bronze_dev.test_only.{table}_src"')
        else:
            raise ValueError(f"connection type must be 'oracle', 'sqlserver' or 'table', got {self.type!r}")

    def secret(self, spark=None) -> Optional[str]:
        if self.password:
            return self.password
        if self.password_env:
            return os.environ[self.password_env]
        if self.password_secret:
            from pyspark.dbutils import DBUtils          # only available on Databricks
            return DBUtils(spark).secrets.get(self.password_secret["scope"], self.password_secret["key"])
        return None


# --------------------------------------------------------------------------- settings
TS_UNITS = {"year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond", "microsecond"}


@dataclass
class Settings:
    sample_threshold_rows: int = 500_000      # tables with more rows than this are sampled
    sample_pct: float = 10.0                  # sample this % of the rows ...
    max_sample_rows: int = 100_000            # ... but at most this many rows per side
    sample_seed: int = 42                     # same seed = same sample on every run
    read_partitions: int = 16                 # parallel slices for full reads from Oracle
    count_tolerance_pct: float = 0.0          # allowed row-count difference in %
    row_mismatch_tolerance_pct: float = 0.0   # % of matched rows allowed to differ in value
    mismatch_sample_limit: int = 50           # example bad rows kept per table per problem
    parallel_tables: int = 1                  # tables validated at the same time (threads in one Spark session)
    report_path: Optional[str] = None         # folder for the HTML run report (parity_<run_id>.html), e.g. /Workspace/...
    email: Optional[dict] = None              # e-mail the report: {to, send_on, smtp_server, smtp_port, sender, ...}
    ts_truncate: Optional[str] = None         # every table: ignore timestamp differences below this unit
                                              #   (second | minute | ...); a table's ts_truncate overrides it
    # incremental tolerances (a table's incremental block can override each one); within tolerance = WARN, not FAIL
    delta_count_tolerance_pct: float = 0.0    # |source delta rows - target delta rows| / source delta rows
    delta_key_tolerance_pct: float = 0.0      # (missed + extra keys) / source delta keys
    delta_value_tolerance_pct: Optional[float] = None   # differing rows / matched rows (default: row_mismatch_tolerance_pct)
    profiles: bool = True                     # column profiles (nulls, distinct, lengths, ...); false = skip them
    # column distributions (text, date, timestamp columns)
    distributions: bool = True                # compare value distributions of text / date / timestamp columns
    distribution_max_categories: int = 1000   # text columns with up to this many distinct values: counts per value;
                                              #   more distinct values: counts per text length
    distribution_tolerance_pct: float = 0.0   # a bucket's count may differ by this % of the bucket
    distribution_tolerance_rows: int = 0      # ... or by this many rows (a bucket passes within EITHER limit)
    keyless_method: str = "fingerprint"       # big tables without keys: fingerprint (every row) | sample (v2 behaviour)
    fingerprint_buckets: int = 0              # whole-table fingerprints: number of buckets (0 = auto: ~2,000 rows each,
                                              #   between 1,000 and 100,000 buckets)
    max_detail_rows: int = 1_000_000          # rows (per side) of differing buckets compared row by row; beyond that the
                                              #   remaining differing buckets are only counted
    # row counts: live = COUNT(*) on source and target; counts = the stored source count (counts= DataFrame / counts_query)
    #   against the live target count (FULL tables: whole table; DELTA tables: the delta window); a table without a
    #   stored count falls back to live
    row_count_source: str = "live"
    counts_query: Optional[str] = None        # SQL giving table_name, row_count (used when no counts= DataFrame is passed)
    counts_columns: Optional[dict] = None     # column names in it, default {table_name: table_name, row_count: row_count}
    # schema: type differences in these pairs are WARN, not FAIL (base type names, any length, either direction)
    schema_type_warn: list = field(default_factory=lambda: [["char", "varchar"], ["char", "varchar2"],
                                                            ["char", "string"], ["nchar", "nvarchar2"]])
    results_table: Optional[str] = None       # e.g. it_bronze_dev.test_only.parity_results
    mismatch_table: Optional[str] = None      # e.g. it_bronze_dev.test_only.parity_mismatches

    def __post_init__(self):
        if not self.results_table or not self.mismatch_table:
            raise ValueError("settings need results_table and mismatch_table "
                             "(e.g. it_bronze_dev.test_only.parity_results / parity_mismatches)")
        if str(self.row_count_source).lower() not in ("live", "counts"):
            raise ValueError("row_count_source must be 'live' or 'counts'")
        self.row_count_source = str(self.row_count_source).lower()
        if not all(isinstance(p, (list, tuple)) and len(p) == 2 for p in (self.schema_type_warn or [])):
            raise ValueError("schema_type_warn must be a list of type pairs, e.g. [[char, varchar]]")
        if self.keyless_method not in ("fingerprint", "sample"):
            raise ValueError("keyless_method must be 'fingerprint' or 'sample'")
        if self.ts_truncate is not None and str(self.ts_truncate).lower() not in TS_UNITS:
            raise ValueError(f"settings.ts_truncate must be one of {sorted(TS_UNITS)}, got {self.ts_truncate!r}")
        from .notify import check_email_cfg
        check_email_cfg(self.email)
        if self.parallel_tables < 1:
            raise ValueError("parallel_tables must be 1 or more")
        if not 0 < self.sample_pct <= 100:
            raise ValueError("sample_pct must be between 0 and 100")


# --------------------------------------------------------------------------- tables
@dataclass
class Incremental:
    source_delta: str                         # condition: rows the source (existing) ETL run inserted/updated
    target_delta: str                         # condition: rows the target (new) ETL run inserted/updated
    delta_only: bool = False                  # true = only the incremental checks (+ schema)
    count_tolerance_pct: Optional[float] = None   # delta row counts may differ by this % (default: settings)
    key_tolerance_pct: Optional[float] = None     # missed + extra delta keys up to this % of the source delta keys
    value_tolerance_pct: Optional[float] = None   # delta rows with different values up to this % of matched rows


HISTORY_CHECKS = ("versions_per_id", "latest_version", "redundant_versions", "run_activity")


@dataclass
class History:
    """History table (every version of a record kept): grain = id + version."""
    id: list                                  # business id column(s), e.g. [CIRCUIT_DESIGN_ID]
    version: str                              # version column, e.g. LAST_MODIFIED_DATE (latest = highest)
    hash: Optional[str] = None                # row hash column, e.g. MD5_CHECK_SUM (latest_version / redundant_versions)
    tolerance_pct: float = 0.0                # IDs allowed to differ (versions_per_id, latest_version), % of source IDs
    checks: list = field(default_factory=lambda: list(HISTORY_CHECKS))

    def __post_init__(self):
        self.id = [str(c).upper() for c in ([self.id] if isinstance(self.id, str) else (self.id or []))]
        if not self.id or not self.version:
            raise ValueError("history needs id and version")
        self.version = str(self.version).upper()
        self.hash = str(self.hash).upper() if self.hash else None
        self.checks = [str(c).lower() for c in ([self.checks] if isinstance(self.checks, str) else self.checks)]
        bad = [c for c in self.checks if c not in HISTORY_CHECKS]
        if bad:
            raise ValueError(f"history.checks: unknown {bad}; allowed: {list(HISTORY_CHECKS)}")


@dataclass
class TableSpec:
    name: str
    keys: list = field(default_factory=list)   # empty = no grain: whole-row comparison
    exclude_cols: list = field(default_factory=list)
    filter: Optional[str] = None              # same condition on both sides
    num_tolerance: float = 0.0                # numbers may differ by up to this much
    ts_truncate: Optional[str] = None         # "second", "minute", ...; null = settings.ts_truncate; "none" = off
    force_full: bool = False                  # never sample this table
    target_name: Optional[str] = None         # table name on the target side, if different
    row_mismatch_tolerance_pct: Optional[float] = None   # overrides the global setting
    incremental: Optional[Incremental] = None
    history: Optional[History] = None         # history-table checks (see History)
    distribution_tolerance_pct: Optional[float] = None   # overrides the setting for this table
    distribution_tolerance_rows: Optional[int] = None    # overrides the setting for this table
    profiles: Optional[bool] = None                      # this table only (None = settings.profiles)
    distributions: Optional[bool] = None                 # this table only (None = settings.distributions)
    # every global tolerance can be set per table under the same name (None = the setting)
    count_tolerance_pct: Optional[float] = None          # row_count, missing_keys / extra_keys
    delta_count_tolerance_pct: Optional[float] = None    # delta_row_count (incremental.count_tolerance_pct wins)
    delta_key_tolerance_pct: Optional[float] = None      # delta_keys (incremental.key_tolerance_pct wins)
    delta_value_tolerance_pct: Optional[float] = None    # delta_values (incremental.value_tolerance_pct wins)

    def __post_init__(self):
        self.name = self.name.upper()
        self.target_name = (self.target_name or self.name).upper()
        self.keys = [k.upper() for k in (self.keys or [])]
        self.exclude_cols = [c.upper() for c in self.exclude_cols]
        if self.ts_truncate is not None and str(self.ts_truncate).lower() not in TS_UNITS | {"none"}:
            raise ValueError(f"{self.name}: ts_truncate must be one of {sorted(TS_UNITS)} or none, got {self.ts_truncate!r}")
        overlap = set(self.keys) & set(self.exclude_cols)
        if overlap:
            raise ValueError(f"{self.name}: key columns cannot be excluded: {sorted(overlap)}")


# --------------------------------------------------------------------------- loading
def fill_params(text: Optional[str], params: dict, where: str) -> Optional[str]:
    """Replace ${NAME} placeholders (run windows, batch ids) with values from params or env vars."""
    if text is None:
        return None
    try:
        return string.Template(text).substitute(params)
    except KeyError as e:
        raise ValueError(f"{where} uses ${{{e.args[0]}}} but no value was given: pass it in params "
                         f"(or --param {e.args[0]}=...) or set an environment variable") from None


def pick_env(value, env: Optional[str], where: str):
    """A setting is one value for every environment, or {env_name: value, ...}."""
    if isinstance(value, dict):
        if env not in value:
            raise ValueError(f"{where} has no value for environment {env!r} (has: {sorted(value)})")
        return value[env]
    return value


def _check_keys(cls, d: dict, where: str):
    allowed = {f.name for f in fields(cls)}
    unknown = set(d) - allowed
    if unknown:
        raise ValueError(f"{where}: unknown setting(s) {sorted(unknown)}; allowed: {sorted(allowed)}")


def build_spec(tcfg: dict, params: dict, env: Optional[str]) -> TableSpec:
    tcfg = dict(tcfg)
    tcfg.pop("envs", None)
    label = str(tcfg.get("name", "?"))
    if "scd2" in tcfg:
        raise ValueError(f"{label}: scd2 checks are not part of this version yet; remove the scd2 block")
    _check_keys(TableSpec, tcfg, f"table {label}")
    tcfg["filter"] = fill_params(pick_env(tcfg.get("filter"), env, f"{label}.filter"), params, f"{label}.filter")
    if tcfg.get("incremental"):
        inc = dict(tcfg["incremental"])
        _check_keys(Incremental, inc, f"table {label}.incremental")
        for k in ("source_delta", "target_delta"):
            where = f"{label}.incremental.{k}"
            inc[k] = pick_env(inc.get(k), env, where)
            if not inc[k]:
                raise ValueError(f"{label}.incremental needs {k}")
            inc[k] = fill_params(inc[k], params, where)
        tcfg["incremental"] = Incremental(**inc)
    if tcfg.get("history"):
        h = dict(tcfg["history"])
        _check_keys(History, h, f"table {label}.history")
        tcfg["history"] = History(**h)
    return TableSpec(**tcfg)


@dataclass
class RunConfig:
    env: Optional[str]
    source: Connection
    target: Connection
    settings: Settings
    tables: list          # raw table dicts; turned into TableSpec one by one so one bad entry fails one table
    table_source: Optional[dict] = None   # tables from queries instead of `tables:` (see table_source.py)
    overrides: Optional[dict] = None      # per-table options on top of table_source ('*' = every table)


CONNECTION_ALIASES = {"username": "user", "user_name": "user", "pwd": "password", "db_name": "database",
                      "dbname": "database", "database_name": "database", "service": "database",
                      "service_name": "database", "hostname": "host", "server": "host", "jdbc_url": "url"}


def connection_dict(values: dict) -> dict:
    """Connection options from any mapping (e.g. a query row): lower-case names, common aliases
    (username, pwd, db_name, service_name, jdbc_url, ...) mapped, empty values dropped."""
    out = {}
    for k, v in (values or {}).items():
        if v is None or (isinstance(v, str) and not v.strip()):
            continue
        k = str(k).strip().lower()
        out[CONNECTION_ALIASES.get(k, k)] = v.strip() if isinstance(v, str) else v
    return out


def connections_from(data, source_prefix: str = "src_", target_prefix: str = "tgt_") -> dict:
    """
    {"source": {...}, "target": {...}} for run_parity(connections=...) from ONE row with prefixed columns, e.g. a
    query returning src_host, src_db_name, src_username, src_pwd, tgt_host, ... (a DataFrame, a Row or a dict).
    Column names are not case-sensitive; aliases as in connection_dict.
    """
    if hasattr(data, "first"):                    # a Spark DataFrame
        rows = data.limit(2).collect()
        if len(rows) != 1:
            raise ValueError(f"connections_from needs exactly one row, the query returned {len(rows) or 'no'} rows")
        data = rows[0]
    row = data.asDict() if hasattr(data, "asDict") else dict(data)
    out = {"source": {}, "target": {}}
    for k, v in row.items():
        kl = str(k).lower()
        for side, pre in (("source", source_prefix.lower()), ("target", target_prefix.lower())):
            if kl.startswith(pre):
                out[side][kl[len(pre):]] = v
    if not out["source"] or not out["target"]:
        raise ValueError(f"no {source_prefix}* / {target_prefix}* columns found in {list(row)}")
    return {side: connection_dict(d) for side, d in out.items()}


def load_config(path: str, env: Optional[str] = None, connections: Optional[dict] = None) -> RunConfig:
    """connections: {"source": {...}, "target": {...}} merged over the YAML's connections (e.g. host, database, user,
    password from a query in the notebook): values given here win."""
    with open(path) as fh:
        cfg = yaml.safe_load(fh) or {}
    settings = dict(cfg.get("settings") or {})
    envs = cfg.get("environments")
    if envs:
        env = env or cfg.get("default_env")
        if not env:
            raise ValueError(f"choose an environment ({', '.join(envs)}) or set default_env in the config")
        if env not in envs:
            raise ValueError(f"unknown environment {env!r}; the config defines: {', '.join(envs)}")
        e = envs[env] or {}
        src, tgt = e.get("source"), e.get("target")
        settings.update(e.get("settings") or {})
    else:
        if env:
            raise ValueError(f"environment {env!r} given, but the config has no 'environments:' block")
        src, tgt = cfg.get("source"), cfg.get("target")
    if connections:
        unknown = set(connections) - {"source", "target"}
        if unknown:
            raise ValueError(f"connections: use the keys source and target, not {sorted(unknown)}")
        src = {**connection_dict(src or {}), **connection_dict(connections.get("source") or {})}
        tgt = {**connection_dict(tgt or {}), **connection_dict(connections.get("target") or {})}
    if not (src and tgt):
        raise ValueError(f"config needs a source and a target connection{f' for environment {env}' if env else ''}")
    _check_keys(Settings, settings, "settings")
    for side, c in (("source", src), ("target", tgt)):
        _check_keys(Connection, c, f"{side} connection")
    source, target = Connection(**src), Connection(**tgt)
    if source.type != target.type:
        raise ValueError("source and target must be the same type (both oracle or both table)")
    tables = [t for t in (cfg.get("tables") or [])
              if not (env and t.get("envs") and env not in t["envs"])]
    ts, overrides = cfg.get("table_source"), cfg.get("overrides")
    if ts:
        from .table_source import check
        check(ts)
        if tables:
            raise ValueError("use either table_source (tables from queries) or a tables: list, not both")
    if overrides is not None and not isinstance(overrides, dict):
        raise ValueError("overrides must be a block: TABLE_NAME: {option: value, ...}")
    return RunConfig(env, source, target, Settings(**settings), tables, ts, overrides)
