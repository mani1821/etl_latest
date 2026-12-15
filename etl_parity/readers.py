"""
Readers: how to get metadata, counts and rows from one side.

    OracleReader   Oracle over JDBC. Oracle only serves rows (and a COUNT / metadata);
                   every comparison happens in Spark.
    SqlServerReader Microsoft SQL Server over JDBC, the same way.
    TableReader    Databricks / Spark catalog tables (e.g. it_bronze_dev.test_only.fact_sales_src).

Both expose the same methods, so the rest of the framework does not care which one it gets:
    columns(table)                                   -> [ColumnInfo]
    count(table, where)                              -> int
    read(table, cols, where, n_rows)                 -> DataFrame   (whole table / filtered)
    sample(table, cols, where, n_rows, fraction, seed) -> DataFrame (random rows)
    lookup(table, cols, where, keys, keys_df, n_rows)  -> (DataFrame, note)  (rows with these keys)
Column names are always returned in UPPER case.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from decimal import Decimal
from functools import reduce
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Connection

IN_LIST_MAX = 1000            # Oracle allows at most 1000 values in one IN (...) list
LISTS_PER_LOOKUP_QUERY = 5    # indexed lookups: 5 lists = 5000 keys per query (one Spark task each)


@dataclass
class ColumnInfo:
    name: str          # upper case
    type: str          # display type, e.g. NUMBER(10,2), VARCHAR2(50), decimal(10,2), string
    nullable: bool


def _and(*conds: Optional[str]) -> str:
    conds = [f"({c})" for c in conds if c]
    return " AND ".join(conds) if conds else "1=1"


# =========================================================================== Databricks / Spark tables
class TableReader:
    def __init__(self, spark: SparkSession, conn: Connection):
        self.spark, self.conn = spark, conn

    def fq(self, table: str) -> str:
        return self.conn.name.format(table=table.lower())

    def _df(self, table: str) -> DataFrame:
        df = self.spark.table(self.fq(table))
        return df.toDF(*[c.upper() for c in df.columns])

    def _base(self, table: str, where: Optional[str]) -> DataFrame:
        df = self._df(table)
        return df.where(where) if where else df

    def columns(self, table: str) -> list[ColumnInfo]:
        parts = self.fq(table).split(".")
        if len(parts) == 3:                     # Unity Catalog: exact types + nullability
            cat, sch, tbl = parts
            try:
                rows = self.spark.sql(
                    f"SELECT column_name, full_data_type, is_nullable FROM `{cat}`.information_schema.columns "
                    f"WHERE lower(table_schema) = '{sch.lower()}' AND lower(table_name) = '{tbl.lower()}' "
                    f"ORDER BY ordinal_position").collect()
                if rows:
                    return [ColumnInfo(r[0].upper(), r[1].lower(), str(r[2]).upper() in ("YES", "TRUE"))
                            for r in rows]
            except Exception:
                pass                            # no information_schema access -> fall back to the DataFrame schema
        return [ColumnInfo(f.name, f.dataType.simpleString(), f.nullable) for f in self._df(table).schema.fields]

    def count(self, table: str, where: Optional[str]) -> int:
        return self._base(table, where).count()

    def read(self, table, cols, where, n_rows=None) -> DataFrame:
        return self._base(table, where).select(*cols)

    def sample(self, table, cols, where, n_rows, fraction, seed, keys=None, ts_truncate=None) -> DataFrame:
        """
        fraction of the rows. With keys: chosen by a hash of the (normalised) key, so the SAME rows come back every
        time the sample is computed - df.sample() can return other rows when Spark recomputes it (no cache on
        serverless, cache evicted under memory pressure, e.g. with parallel tables), and then sampled keys that were
        never looked up on the other side would show as missing / extra.
        """
        base = self._base(table, where)
        if not keys:
            return base.sample(False, fraction, seed).select(*cols)
        from .checks import with_norm_keys
        b, nk = with_norm_keys(base, keys, ts_truncate)
        scale = 1_000_000
        pick = F.pmod(F.xxhash64(F.lit(int(seed)), *[F.col(c) for c in nk]), F.lit(scale)) < F.lit(int(round(fraction * scale)))
        return b.where(pick).select(*cols)

    def lookup(self, table, cols, where, keys, keys_df, n_rows=None, ts_truncate=None):
        """Rows of `table` whose key matches a key of keys_df, compared NORMALISED (trimmed text, ts_truncate, ...),
        exactly as the row comparison does - a raw join would miss 'A ' vs 'A' and report the row as missing."""
        from .checks import with_norm_keys
        wanted, nk = with_norm_keys(keys_df.select(*keys), keys, ts_truncate)
        wanted = wanted.select(*nk).dropna().distinct()
        base, nk2 = with_norm_keys(self._base(table, where), keys, ts_truncate)
        rows = base.join(F.broadcast(wanted), nk2, "left_semi").select(*cols)
        return rows, "key join (normalised keys)"

    def describe_lookup(self, table, keys) -> str:
        return "key join"


# =========================================================================== Oracle
class OracleReader:
    def __init__(self, spark: SparkSession, conn: Connection, read_partitions: int = 16):
        self.spark, self.conn, self.parts = spark, conn, read_partitions
        self._types: dict[str, dict[str, str]] = {}
        self._index: dict[str, Optional[str]] = {}

    # ---- plumbing
    def _props(self) -> dict:
        p = {"driver": "oracle.jdbc.OracleDriver", "fetchsize": str(self.conn.fetchsize), "user": self.conn.user}
        pwd = self.conn.secret(self.spark)
        if pwd:
            p["password"] = pwd
        p.update({k: str(v) for k, v in self.conn.properties.items()})
        return p

    def fq(self, table: str) -> str:
        return f"{self.conn.schema}.{table}".upper()

    def _sql(self, sql: str) -> DataFrame:
        """One JDBC query = one Spark partition."""
        return self.spark.read.jdbc(self.conn.url, f"({sql}) q", properties=self._props())

    def _union(self, sqls: list[str]) -> DataFrame:
        """Several JDBC queries read in parallel (one Spark task each)."""
        return reduce(DataFrame.unionByName, [self._sql(s) for s in sqls])

    # ---- metadata
    def columns(self, table: str) -> list[ColumnInfo]:
        rows = self._sql(f"""
            SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH, CHAR_LENGTH, DATA_PRECISION, DATA_SCALE, NULLABLE
            FROM ALL_TAB_COLUMNS
            WHERE OWNER = '{self.conn.schema.upper()}' AND TABLE_NAME = '{table.upper()}'
            ORDER BY COLUMN_ID""").collect()
        if not rows:
            raise ValueError(f"{self.fq(table)} not found or no access")
        out = []
        for r in rows:
            t = r.DATA_TYPE
            if t in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR"):
                t = f"{t}({int(r.CHAR_LENGTH or r.DATA_LENGTH)})"
            elif t == "NUMBER" and r.DATA_PRECISION is not None:
                t = f"NUMBER({int(r.DATA_PRECISION)},{int(r.DATA_SCALE or 0)})"
            out.append(ColumnInfo(r.COLUMN_NAME.upper(), t, r.NULLABLE == "Y"))
        self._types[table.upper()] = {c.name: c.type for c in out}
        return out

    def count(self, table: str, where: Optional[str]) -> int:
        return int(self._sql(f"SELECT COUNT(*) AS CNT FROM {self.fq(table)} WHERE {_and(where)}").first()["CNT"])

    def key_index(self, table: str, keys: list[str]) -> Optional[str]:
        """Name of a usable index whose leading column is one of the key columns, else None."""
        t = table.upper()
        if t not in self._index:
            try:
                rows = self._sql(f"""
                    SELECT ic.INDEX_NAME, ic.COLUMN_NAME
                    FROM ALL_IND_COLUMNS ic
                    JOIN ALL_INDEXES i ON i.OWNER = ic.INDEX_OWNER AND i.INDEX_NAME = ic.INDEX_NAME
                    WHERE ic.TABLE_OWNER = '{self.conn.schema.upper()}' AND ic.TABLE_NAME = '{t}'
                      AND ic.COLUMN_POSITION = 1 AND i.STATUS IN ('VALID', 'N/A')""").collect()
                self._index[t] = next((r.INDEX_NAME for r in rows if r.COLUMN_NAME.upper() in keys), None)
            except Exception:
                self._index[t] = None            # no access to the dictionary views -> treat as not indexed
        return self._index[t]

    def describe_lookup(self, table, keys) -> str:
        idx = self.key_index(table, keys)
        return f"index lookup ({idx})" if idx else "single pass (no index on the key)"

    # ---- parallel full reads: ROWID ranges, so the slices together read the table once
    def _rowid_slices(self, table: str, n_rows: Optional[int]) -> list[Optional[str]]:
        k = self.parts
        if k <= 1 or not n_rows or n_rows < 50_000:
            return [None]
        pct = min(99.0, max(0.000001, 100.0 * k * 200 / n_rows))     # ~200 sampled ROWIDs per slice
        try:
            bounds = [r[0] for r in self._sql(f"""
                SELECT ROWIDTOCHAR(MIN(R)) AS LO FROM (
                    SELECT R, NTILE({k}) OVER (ORDER BY R) AS NT
                    FROM (SELECT ROWID AS R FROM {self.fq(table)} SAMPLE BLOCK ({pct:.6f})))
                GROUP BY NT ORDER BY NT""").collect()]
        except Exception:
            return [None]                         # e.g. index-organized table: read in one piece
        if len(bounds) < 2:
            return [None]
        rid = lambda b: f"CHARTOROWID('{b}')"
        conds = [f"ROWID < {rid(bounds[1])}"]
        conds += [f"ROWID >= {rid(bounds[i])} AND ROWID < {rid(bounds[i + 1])}" for i in range(1, len(bounds) - 1)]
        conds += [f"ROWID >= {rid(bounds[-1])}"]
        return conds

    def read(self, table, cols, where, n_rows=None) -> DataFrame:
        sel = ", ".join(cols)
        return self._union([f"SELECT {sel} FROM {self.fq(table)} WHERE {_and(where, s)}"
                            for s in self._rowid_slices(table, n_rows)])

    # ---- sampling: Oracle reads only the sampled blocks
    def sample(self, table, cols, where, n_rows, fraction, seed, keys=None, ts_truncate=None) -> DataFrame:
        pct = fraction * 100
        if pct >= 99.999999:
            return self.read(table, cols, where, n_rows)
        return self._sql(f"SELECT {', '.join(cols)} FROM {self.fq(table)} "
                         f"SAMPLE BLOCK ({max(pct, 0.000001):.6f}) SEED ({int(seed)}) WHERE {_and(where)}")

    # ---- key-hash sample (Oracle on both sides): the same keys on both sides, no lookups
    HASH_BUCKETS = 1_000_000

    def key_text(self, table: str, keys: list[str]) -> str:
        """The key as one text, equal on both sides for equal keys whatever the column types
        (NUMBER(9,0) = NUMBER, CHAR = VARCHAR2 after TRIM, DATE = TIMESTAMP to the second). Dates are hashed to the
        second: keys that differ only below a second land in the same bucket, which is harmless (the bucket only
        decides which keys are compared, never whether they match)."""
        types = self._types.get(table.upper()) or {c.name: c.type for c in self.columns(table)}
        parts = []
        for k in keys:
            t = (types.get(k.upper()) or "").upper()
            if t.startswith(("NUMBER", "FLOAT", "BINARY_", "INTEGER")):
                e = f"TO_CHAR({k}, 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')"     # '.' whatever the DB's settings
            elif t.startswith("DATE") or t.startswith("TIMESTAMP"):
                e = f"TO_CHAR({k}, 'YYYY-MM-DD HH24:MI:SS')"
            else:
                e = f"TRIM({k})"
            parts.append(f"NVL({e}, '<NULL>')")
        return " || '|' || ".join(parts)

    def hash_sample(self, table, cols, where, keys, cut: int, n_rows=None) -> DataFrame:
        """Rows whose key hash is below cut (of HASH_BUCKETS): filtered inside Oracle, read in parallel slices."""
        cond = f"ORA_HASH({self.key_text(table, keys)}, {self.HASH_BUCKETS - 1}) < {int(cut)}"
        return self.read(table, cols, _and(where, cond), n_rows)

    # ---- lookup: fetch exactly the given keys
    def _literal(self, v, oracle_type: str) -> str:
        t = (oracle_type or "").upper()
        if isinstance(v, (dt.datetime, dt.date)) and t == "DATE":
            v = v if isinstance(v, dt.datetime) else dt.datetime.combine(v, dt.time())
            return f"TO_DATE('{v:%Y-%m-%d %H:%M:%S}', 'YYYY-MM-DD HH24:MI:SS')"
        if isinstance(v, dt.datetime):
            return f"TO_TIMESTAMP('{v:%Y-%m-%d %H:%M:%S.%f}', 'YYYY-MM-DD HH24:MI:SS.FF6')"
        if isinstance(v, dt.date):
            return f"DATE '{v:%Y-%m-%d}'"
        if isinstance(v, bool):
            return "1" if v else "0"
        if isinstance(v, Decimal):
            return format(v, "f")
        if isinstance(v, (int, float)):
            return repr(v)
        return "'" + str(v).replace("'", "''") + "'"

    def key_in_lists(self, table: str, keys: list[str], rows) -> list[str]:
        """IN conditions of at most 1000 keys each, e.g. (ORDER_ID, LINE) IN ((1,1),(1,2),...)."""
        types = self._types.get(table.upper()) or {c.name: c.type for c in self.columns(table)}
        lits = []
        for r in rows:
            vals = [self._literal(r[k], types.get(k, "")) for k in keys]
            lits.append(vals[0] if len(keys) == 1 else "(" + ", ".join(vals) + ")")
        col = keys[0] if len(keys) == 1 else "(" + ", ".join(keys) + ")"
        return [f"{col} IN ({', '.join(lits[i:i + IN_LIST_MAX])})" for i in range(0, len(lits), IN_LIST_MAX)]

    def lookup(self, table, cols, where, keys, keys_df, n_rows=None, ts_truncate=None):
        rows = keys_df.select(*keys).dropna().distinct().collect()
        sel, src = ", ".join(cols), self.fq(table)
        if not rows:
            return self._sql(f"SELECT {sel} FROM {src} WHERE 1 = 0"), "no keys"
        lists = self.key_in_lists(table, keys, rows)
        idx = self.key_index(table, keys)
        if idx:     # index: many small queries, each touching only its keys
            groups = [lists[i:i + LISTS_PER_LOOKUP_QUERY] for i in range(0, len(lists), LISTS_PER_LOOKUP_QUERY)]
            sqls = [f"SELECT {sel} FROM {src} WHERE {_and(where, ' OR '.join(g))}" for g in groups]
            return self._union(sqls), f"index lookup ({idx}), {len(rows):,} keys in {len(sqls)} queries"
        # no index: one pass over the table (ROWID slices), every slice filters on the full key list
        cond = " OR ".join(lists)
        sqls = [f"SELECT {sel} FROM {src} WHERE {_and(where, s, cond)}" for s in self._rowid_slices(table, n_rows)]
        return self._union(sqls), f"single pass (no index on the key), {len(rows):,} keys"


# =========================================================================== SQL Server
SQLSERVER_INT_TYPES = ("int", "bigint", "smallint", "tinyint")
SQLSERVER_NUM_TYPES = SQLSERVER_INT_TYPES + ("decimal", "numeric", "money", "smallmoney", "float", "real", "bit")
SQLSERVER_TS_TYPES = ("datetime", "datetime2", "smalldatetime", "datetimeoffset")


class SqlServerReader:
    """
    Microsoft SQL Server over JDBC (driver com.microsoft.sqlserver.jdbc.SQLServerDriver, part of Databricks Runtime).
    Like OracleReader: SQL Server only serves rows (and counts / metadata); every comparison happens in Spark.
      parallel full reads   ranges of the first integer column (MIN / MAX), one Spark task per range
      key-hash sample       HASHBYTES('MD5', <key text>) inside SQL Server: the same keys on both sides
      lookups               (only with a Databricks / Oracle other side) batches of key conditions
    """
    HASH_BUCKETS = 1_000_000

    def __init__(self, spark: SparkSession, conn: Connection, read_partitions: int = 16):
        self.spark, self.conn, self.parts = spark, conn, read_partitions
        self._types: dict[str, dict[str, str]] = {}
        self._orig: dict[str, str] = {}          # UPPER name -> name as stored (case-sensitive collations)

    # ---- plumbing
    def _props(self) -> dict:
        p = {"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver", "fetchsize": str(self.conn.fetchsize),
             "user": self.conn.user}
        pwd = self.conn.secret(self.spark)
        if pwd:
            p["password"] = pwd
        p.update({k: str(v) for k, v in self.conn.properties.items()})
        return p

    def _db_schema(self) -> tuple:
        """(database or None, schema). schema: dbo, or STG_DPI.dbo for a table in another database than the
        connection's (e.g. a url / login on master)."""
        sch = (self.conn.schema or "dbo").strip().replace("[", "").replace("]", "")
        if "." in sch:
            db, sch = sch.rsplit(".", 1)
            return db, sch or "dbo"
        return None, sch

    def _schema(self) -> str:
        return self._db_schema()[1]

    def fq(self, table: str) -> str:
        db, sch = self._db_schema()
        return (f"[{db}]." if db else "") + f"[{sch}].[{table}]"

    def q(self, col: str) -> str:
        return f"[{self._orig.get(col.upper(), col)}]"

    def _sel(self, cols) -> str:
        return ", ".join(f"{self.q(c)} AS [{c.upper()}]" for c in cols)      # names come back upper case

    def _sql(self, sql: str) -> DataFrame:
        """One JDBC query = one Spark partition."""
        df = self.spark.read.jdbc(self.conn.url, f"({sql}) q", properties=self._props())
        return df.toDF(*[c.upper() for c in df.columns])

    def _union(self, sqls: list[str]) -> DataFrame:
        return reduce(DataFrame.unionByName, [self._sql(s) for s in sqls])

    # ---- metadata
    def columns(self, table: str) -> list[ColumnInfo]:
        rows = self._sql(f"""
            SELECT COLUMN_NAME AS COLUMN_NAME, DATA_TYPE AS DATA_TYPE, CHARACTER_MAXIMUM_LENGTH AS CHAR_LENGTH,
                   NUMERIC_PRECISION AS NUM_PRECISION, NUMERIC_SCALE AS NUM_SCALE, IS_NULLABLE AS NULLABLE,
                   ORDINAL_POSITION AS POS
            FROM {(f"[{self._db_schema()[0]}]." if self._db_schema()[0] else "")}INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = '{self._schema()}' AND TABLE_NAME = '{table}'""").orderBy("POS").collect()
        if not rows:
            raise ValueError(f"{self.fq(table)} not found or no access")
        out = []
        for r in rows:
            t = str(r.DATA_TYPE).lower()
            if t in ("char", "varchar", "nchar", "nvarchar", "binary", "varbinary"):
                n = r.CHAR_LENGTH
                t = f"{t}({'max' if n is not None and int(n) < 0 else int(n or 0)})"
            elif t in ("decimal", "numeric"):
                t = f"{t}({int(r.NUM_PRECISION)},{int(r.NUM_SCALE or 0)})"
            out.append(ColumnInfo(str(r.COLUMN_NAME).upper(), t, str(r.NULLABLE).upper() == "YES"))
            self._orig[str(r.COLUMN_NAME).upper()] = str(r.COLUMN_NAME)
        self._types[table.upper()] = {c.name: c.type for c in out}
        return out

    def _type(self, table: str, col: str) -> str:
        types = self._types.get(table.upper()) or {c.name: c.type for c in self.columns(table)}
        return (types.get(col.upper()) or "").split("(")[0]

    def count(self, table: str, where: Optional[str]) -> int:
        return int(self._sql(f"SELECT COUNT_BIG(*) AS CNT FROM {self.fq(table)} WHERE {_and(where)}").first()["CNT"])

    def describe_lookup(self, table, keys) -> str:
        return "batched key lookup"

    # ---- parallel full reads: ranges of an integer column (each range = one query, one Spark task)
    def _slices(self, table: str, cols, where, n_rows: Optional[int]) -> list[Optional[str]]:
        k = self.parts
        if k <= 1 or not n_rows or n_rows < 50_000:
            return [None]
        col = next((c for c in cols if self._type(table, c) in SQLSERVER_INT_TYPES), None)
        if not col:
            return [None]
        r = self._sql(f"SELECT MIN({self.q(col)}) AS LO, MAX({self.q(col)}) AS HI FROM {self.fq(table)} "
                      f"WHERE {_and(where)}").first()
        if r["LO"] is None:
            return [None]
        lo, hi = int(r["LO"]), int(r["HI"])
        if hi - lo < k:
            return [None]
        step = (hi - lo + 1) // k + 1
        c = self.q(col)
        bounds = [lo + i * step for i in range(k)] + [hi + 1]
        conds = [f"{c} >= {bounds[i]} AND {c} < {bounds[i + 1]}" for i in range(k)]
        return conds + [f"{c} IS NULL"]

    def read(self, table, cols, where, n_rows=None) -> DataFrame:
        sel = self._sel(cols)
        return self._union([f"SELECT {sel} FROM {self.fq(table)} WHERE {_and(where, s)}"
                            for s in self._slices(table, cols, where, n_rows)])

    # ---- key-hash sample: the same keys on both sides, no lookups
    def key_text(self, table: str, keys: list[str]) -> str:
        """The key as one NVARCHAR text, equal for equal keys whatever the column types (int = decimal(9,0),
        char = varchar after trimming, date = datetime to the second)."""
        parts = []
        for k in keys:
            t, c = self._type(table, k), self.q(k)
            if t in SQLSERVER_NUM_TYPES:
                e = f"CAST(CAST({c} AS DECIMAL(38,10)) AS NVARCHAR(60))"
            elif t == "date":
                e = f"CONVERT(NVARCHAR(10), {c}, 120) + N' 00:00:00'"
            elif t in SQLSERVER_TS_TYPES:
                e = f"CONVERT(NVARCHAR(19), {c}, 120)"
            else:
                e = f"NULLIF(LTRIM(RTRIM(CAST({c} AS NVARCHAR(4000)))), N'')"
            parts.append(f"ISNULL({e}, N'<NULL>')")
        return " + N'|' + ".join(parts)

    def _bucket(self, table: str, keys: list[str]) -> str:
        """0 .. HASH_BUCKETS-1 from the first 4 bytes of the MD5 of the key text (unsigned)."""
        return (f"(CAST(SUBSTRING(HASHBYTES('MD5', {self.key_text(table, keys)}), 1, 4) AS BIGINT) "
                f"% {self.HASH_BUCKETS})")

    def hash_sample(self, table, cols, where, keys, cut: int, n_rows=None) -> DataFrame:
        return self.read(table, cols, _and(where, f"{self._bucket(table, keys)} < {int(cut)}"), n_rows)

    def sample(self, table, cols, where, n_rows, fraction, seed, keys=None, ts_truncate=None) -> DataFrame:
        cut = max(1, int(round(fraction * self.HASH_BUCKETS)))
        if keys:
            return self.hash_sample(table, cols, where, keys, cut, n_rows)
        return self.read(table, cols, _and(where, f"{self._bucket(table, cols)} < {cut}"), n_rows)

    # ---- lookup (other side not SQL Server): batches of key conditions
    def _literal(self, v, sql_type: str) -> str:
        if isinstance(v, dt.datetime):
            return f"CAST('{v:%Y-%m-%d %H:%M:%S.%f}' AS DATETIME2)"
        if isinstance(v, dt.date):
            return f"CAST('{v:%Y-%m-%d}' AS DATE)"
        if isinstance(v, bool):
            return "1" if v else "0"
        if isinstance(v, Decimal):
            return format(v, "f")
        if isinstance(v, (int, float)):
            return repr(v)
        return "N'" + str(v).replace("'", "''") + "'"

    def lookup(self, table, cols, where, keys, keys_df, n_rows=None, ts_truncate=None):
        rows = keys_df.select(*keys).dropna().distinct().collect()
        sel, src = self._sel(cols), self.fq(table)
        if not rows:
            return self._sql(f"SELECT {sel} FROM {src} WHERE 1 = 0"), "no keys"
        if len(keys) == 1:
            k = self.q(keys[0])
            conds = [f"{k} IN ({', '.join(self._literal(r[keys[0]], '') for r in rows[i:i + IN_LIST_MAX])})"
                     for i in range(0, len(rows), IN_LIST_MAX)]
        else:                                   # no tuple IN in SQL Server: OR of AND conditions, 200 keys a query
            conds = [" OR ".join("(" + " AND ".join(f"{self.q(k)} = {self._literal(r[k], '')}" for k in keys) + ")"
                                 for r in rows[i:i + 200]) for i in range(0, len(rows), 200)]
        sqls = [f"SELECT {sel} FROM {src} WHERE {_and(where, c)}" for c in conds]
        return self._union(sqls), f"batched key lookup, {len(rows):,} keys in {len(sqls)} queries"


def make_reader(spark: SparkSession, conn: Connection, read_partitions: int = 16):
    if conn.type == "oracle":
        return OracleReader(spark, conn, read_partitions)
    if conn.type == "sqlserver":
        return SqlServerReader(spark, conn, read_partitions)
    return TableReader(spark, conn)
