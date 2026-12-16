"""
The flow for each table — read this file first to understand the framework.

    1. schema           columns + types (from Oracle ALL_TAB_COLUMNS / Unity Catalog information_schema)
    2. row_count        exact COUNT(*) on both sides
    3. row_hash         every row (<= sample_threshold_rows) or a sample-and-lookup sample:
                        null keys, duplicate keys, missing / extra keys, row hash, differing columns
    4. column_profiles  per column: nulls, distinct, min / max / sum, text length
    4b. column_distributions  text / date / timestamp columns: row counts per value / length / day / hour
    5. incremental      (tables with an incremental block) rows written by this load run:
                        delta row count, delta keys, delta values
"""
from __future__ import annotations

import argparse
import datetime
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .checks import (RowSetResult, compare_distributions, distribution_rows, compare_profiles, compare_rows, compare_rowsets, compare_schema, key_json,
                     normalize, try_cache, try_unpersist)
from .config import Settings, TableSpec, build_spec, load_config
from .readers import make_reader
from .results import Recorder
from .sampling import keyless_fingerprint_rows, keyless_rows, rows_to_compare


@dataclass
class ParityRun:
    run_id: str
    summary: DataFrame      # one row per table per validation (flat)
    summary_nested: DataFrame   # one row per table; validations and failed checks nested inside
    results: DataFrame      # one row per check
    failed: bool            # any FAIL or ERROR
    report_html: str = ""   # the full run report (displayHTML(run.report_html) in a notebook)
    email_html: str = ""    # the short e-mail version (summary, PASS / FAIL table, link to the job run)
    report_text: str = ""
    report_file: Optional[str] = None   # where the HTML report was written (settings.report_path)
    email_sent: bool = False
    email_error: Optional[str] = None
    label: str = ""                     # run name in combined reports (default: YAML file name)
    results_table: Optional[str] = None
    mismatch_table: Optional[str] = None


def _diff_cols(per_column: dict, limit: int = 6) -> str:
    items = [f"{c}({n:,})" for c, n in list(per_column.items())[:limit]]
    return ", ".join(items) + (", ..." if len(per_column) > limit else "")


class TableValidator:
    def __init__(self, src, tgt, settings: Settings, rec: Recorder, counts: Optional[dict] = None):
        self.src, self.tgt, self.s, self.rec = src, tgt, settings, rec
        self.counts = counts                     # {TABLE: stored source count} when row_count_source = counts

    def stored_count(self, spec: TableSpec):
        """Stored source count of this table (row_count_source = counts), else None = compare live counts."""
        if self.counts is None:
            return None
        return self.counts.get(spec.name)

    @staticmethod
    def _base_type(t: str) -> str:
        return str(t).lower().split("(")[0].strip()

    def _type_warn(self, src_type: str, tgt_type: str) -> bool:
        a, b = self._base_type(src_type), self._base_type(tgt_type)
        return any({a, b} == {str(x).lower(), str(y).lower()} for x, y in (self.s.schema_type_warn or []))

    def tol(self, spec: TableSpec, name: str):
        """A tolerance: the table's own value if set, else the global setting of the same name."""
        v = getattr(spec, name, None)
        return v if v is not None else getattr(self.s, name)

    def _on(self, spec: TableSpec, name: str) -> bool:
        """profiles / distributions switched on for this table (table option, else the setting)."""
        v = getattr(spec, name, None)
        return bool(getattr(self.s, name) if v is None else v)

    def row_tolerance(self, spec: TableSpec) -> float:
        return spec.row_mismatch_tolerance_pct if spec.row_mismatch_tolerance_pct is not None \
            else self.s.row_mismatch_tolerance_pct

    # ------------------------------------------------------------------ entry point
    def run(self, spec: TableSpec):
        # timestamp truncation: the table's own value, else the settings value; "none" switches it off for a table
        ts = spec.ts_truncate if spec.ts_truncate is not None else self.s.ts_truncate
        spec.ts_truncate = None if ts is None or str(ts).lower() == "none" else str(ts).lower()
        cols, non_keys = self.check_schema(spec)
        keyed = bool(spec.keys)                 # no keys = no grain: whole-row comparison instead
        if not (spec.incremental and spec.incremental.delta_only):
            n_src, n_tgt = self.check_row_count(spec)
            if keyed:
                self.check_rows(spec, cols, non_keys, n_src, n_tgt)
            else:
                self.check_rows_keyless(spec, cols, n_src, n_tgt)
        if spec.incremental:
            if keyed:
                self.check_incremental(spec, cols, non_keys)
            else:
                self.check_incremental_keyless(spec, cols)
        if spec.history:
            self.check_history(spec)

    # ------------------------------------------------------------------ history tables
    def check_history(self, spec: TableSpec):
        """Version checks of a history table, over the whole table (see history.py)."""
        from .history import compare, per_id
        t, V, h = spec.name, "history", spec.history
        on = set(h.checks)
        if not h.hash:
            on -= {"redundant_versions"}
        inc = spec.incremental if "run_activity" in on else None
        if "run_activity" in on and not inc:
            self.rec.rec(t, V, "run_activity", "SKIP", detail="needs an incremental block (the run window)")
            on.discard("run_activity")
        src = per_id(self.src, spec.name, h, spec.filter, inc.source_delta if inc else None, spec.ts_truncate)
        tgt = per_id(self.tgt, spec.target_name, h, spec.filter, inc.target_delta if inc else None, spec.ts_truncate)
        cmp_ = try_cache(compare(src, tgt))
        try:
            g = cmp_.agg(
                F.count("s_n").alias("ids_s"), F.count("t_n").alias("ids_t"),
                F.coalesce(F.sum("s_n"), F.lit(0)).alias("rows_s"), F.coalesce(F.sum("t_n"), F.lit(0)).alias("rows_t"),
                F.sum(F.when(~F.col("s_n").eqNullSafe(F.col("t_n")), 1).otherwise(0)).alias("n_diff"),
                F.sum(F.when(~F.col("s_last_ver").eqNullSafe(F.col("t_last_ver")) |
                             ~F.col("s_last_hsh").eqNullSafe(F.col("t_last_hsh")), 1).otherwise(0)).alias("last_diff"),
                *[F.coalesce(F.sum(f"{p}_{c}"), F.lit(0)).alias(f"{p}_{c}")
                  for p in ("s", "t") for c in ("redundant", "new_ids", "new_versions", "older_versions")],
            ).first()
            ids_s, ids_t, tol = g["ids_s"], g["ids_t"], h.tolerance_pct
            ids_note = f"{ids_s:,} vs {ids_t:,} ids, {g['rows_s']:,} vs {g['rows_t']:,} versions"
            hid = F.to_json(F.struct(F.col("hid").alias("id"))).alias("key")

            if "versions_per_id" in on:
                n, pct = g["n_diff"] or 0, (g["n_diff"] or 0) / max(ids_s, 1) * 100
                self.rec.rec(t, V, "versions_per_id", self._within(n, pct, tol), ids_s, ids_t,
                             f"{n:,} of {ids_s:,} source ids have a different number of versions (or exist on one "
                             f"side only) = {pct:.4f}% (tolerance {tol}%); {ids_note}")
                if n:
                    self.rec.mismatches(t, V, "versions_per_id", cmp_.where(~F.col("s_n").eqNullSafe(F.col("t_n")))
                                        .select(hid, F.col("s_n").alias("src_value"), F.col("t_n").alias("tgt_value")))

            if "latest_version" in on:
                n, pct = g["last_diff"] or 0, (g["last_diff"] or 0) / max(ids_s, 1) * 100
                what = "latest version" + (" or its hash" if h.hash else "")
                self.rec.rec(t, V, "latest_version", self._within(n, pct, tol), ids_s, ids_t,
                             f"{n:,} of {ids_s:,} source ids have a different {what} = {pct:.4f}% (tolerance {tol}%)")
                if n:
                    val = lambda p: F.concat_ws(" | ", F.col(f"{p}_last_ver"), F.col(f"{p}_last_hsh"))
                    self.rec.mismatches(t, V, "latest_version", cmp_.where(
                        ~F.col("s_last_ver").eqNullSafe(F.col("t_last_ver")) |
                        ~F.col("s_last_hsh").eqNullSafe(F.col("t_last_hsh")))
                        .select(hid, F.lit("version | hash").alias("column"),
                                val("s").alias("src_value"), val("t").alias("tgt_value")))

            if "redundant_versions" in on:
                rs, rt = g["s_redundant"], g["t_redundant"]
                status = ("PASS" if rt == rs == 0 else "FAIL" if rt > rs else "WARN")
                why = ("" if status == "PASS" else
                       "target has more versions without a real change than the source" if rt > rs else
                       "same number on both sides (inherited from the source)" if rt == rs else
                       "target has fewer than the source")
                self.rec.rec(t, V, "redundant_versions", status, rs, rt,
                             f"consecutive versions of an id with the same {h.hash}: {rs:,} vs {rt:,}"
                             + (f"; {why}" if why else ""))
                if rs or rt:
                    self.rec.mismatches(t, V, "redundant_versions", cmp_.where(
                        (F.coalesce("s_redundant", F.lit(0)) > 0) | (F.coalesce("t_redundant", F.lit(0)) > 0))
                        .orderBy(F.desc(F.coalesce("t_redundant", F.lit(0))))
                        .select(hid, F.col("s_redundant").alias("src_value"), F.col("t_redundant").alias("tgt_value")))

            if "run_activity" in on:
                ctol = self._delta_tol(spec, "count_tolerance_pct")
                parts = []
                for c, check, label in (("new_ids", "run_new_ids", "rows of ids whose every version is in the run (new ids)"),
                                        ("new_versions", "run_new_versions", "new versions of existing ids"),
                                        ("older_versions", "run_older_versions",
                                         "older versions touched (in-place updates of history / late versions)")):
                    a, b = g[f"s_{c}"], g[f"t_{c}"]
                    pct = abs(a - b) / max(a, 1) * 100
                    self.rec.rec(t, V, check, self._within(abs(a - b), pct, ctol), a, b,
                                 f"{label}: {a:,} vs {b:,}, diff {pct:.4f}% (tolerance {ctol}%) | "
                                 f"source: {inc.source_delta} | target: {inc.target_delta}")
                    parts.append(f"{c.replace('_', ' ')} {a:,}/{b:,}")
                self.rec.note(t, V, f"{ids_note}; run: " + ", ".join(parts))
            else:
                self.rec.note(t, V, ids_note)
        finally:
            try_unpersist(cmp_)

    # ------------------------------------------------------------------ 1. schema
    def check_schema(self, spec: TableSpec):
        t, excl, V = spec.name, set(spec.exclude_cols), "schema"
        sc, tc = self.src.columns(spec.name), self.tgt.columns(spec.target_name)
        r = compare_schema(sc, tc, excl)
        ok_cols = not r.only_src and not r.only_tgt
        self.rec.rec(t, V, "columns", "PASS" if ok_cols else "FAIL", r.n_src, r.n_tgt,
                     f"only_in_src={r.only_src} only_in_tgt={r.only_tgt}")
        nullable = f"; nullable differs (info): {r.nullable_diffs}" if r.nullable_diffs else ""
        st, gt = {c.name: c.type for c in sc}, {c.name: c.type for c in tc}
        hard = [d for d in r.type_diffs if not self._type_warn(st[d.split(" ", 1)[0]], gt[d.split(" ", 1)[0]])]
        soft = [d for d in r.type_diffs if d not in hard]
        detail = "; ".join(hard)
        if soft:
            detail += ("; " if hard else "") + "allowed (schema_type_warn, WARN): " + "; ".join(soft)
        self.rec.rec(t, V, "types", "FAIL" if hard else "WARN" if soft else "PASS", detail=detail + nullable)
        parts = []
        if not ok_cols:
            parts.append(f"only_in_src={r.only_src} only_in_tgt={r.only_tgt}")
        if r.type_diffs:
            parts.append("; ".join(r.type_diffs))
        self.rec.note(t, V, "; ".join(parts) if parts else f"columns {r.n_src} = {r.n_tgt}, types match")

        tgt_names = {c.name for c in tc}
        cols = [c.name for c in sc if c.name not in excl and c.name in tgt_names]
        missing_keys = [k for k in spec.keys if k not in cols]
        if missing_keys:
            raise ValueError(f"key column(s) {missing_keys} not found on both sides")
        return cols, [c for c in cols if c not in spec.keys]

    # ------------------------------------------------------------------ 2. row count
    def check_row_count(self, spec: TableSpec):
        t = spec.name
        n_src, n_tgt = self.src.count(spec.name, spec.filter), self.tgt.count(spec.target_name, spec.filter)
        stored = self.stored_count(spec)
        base = n_src if stored is None else stored  # counts mode: stored source count vs live target count
        diff_pct = abs(base - n_tgt) / max(base, 1) * 100
        tol = self.tol(spec, "count_tolerance_pct")
        how = "" if self.counts is None else (
            f"; source count from the counts table (live source count {n_src:,})" if stored is not None
            else "; not in the counts table: live source count used")
        self.rec.rec(t, "row_count", "row_count", self._within(abs(base - n_tgt), diff_pct, tol), base, n_tgt,
                     f"diff_pct={diff_pct:.4f}, count tolerance {tol}%{how}")
        d = n_tgt - base
        self.rec.note(t, "row_count", f"{base:,} vs {n_tgt:,}" + (f" ({d:+,})" if d else "")
                      + (" (source: counts table)" if stored is not None else ""))
        return n_src, n_tgt                      # live counts: sampling / rows compared

    # ------------------------------------------------------------------ 3 + 4. rows and profiles
    def check_rows(self, spec: TableSpec, cols, non_keys, n_src: int, n_tgt: int):
        t, V = spec.name, "row_hash"
        rows = rows_to_compare(self.src, self.tgt, spec, cols, self.s, spec.filter, spec.filter,
                               n_src, n_tgt, cache=try_cache)
        scope = rows.scope
        if rows.notes:
            self.rec.rec(t, V, "sampling", "INFO", detail=" | ".join(rows.notes), scope=scope)
        src_df = try_cache(normalize(rows.src, spec.ts_truncate))
        tgt_df = try_cache(normalize(rows.tgt, spec.ts_truncate))
        try:
            r = compare_rows(src_df, tgt_df, spec.keys, non_keys, spec.num_tolerance)
            rec = lambda check, ok, src=None, tgt=None, detail="", status=None: self.rec.rec(
                t, V, check, status or ("PASS" if ok else "FAIL"), src, tgt, detail, scope)
            rec("src_null_keys", r.src_null_keys == 0, r.src_null_keys, detail=f"{r.src_null_keys} rows with a NULL key")
            rec("tgt_null_keys", r.tgt_null_keys == 0, tgt=r.tgt_null_keys, detail=f"{r.tgt_null_keys} rows with a NULL key")
            dup_note = " (left out of the value comparison)" if r.dup_excluded else ""
            rec("src_duplicate_keys", r.src_dup_keys == 0, r.src_dup_keys, detail=f"{r.src_dup_keys} keys with more than one row{dup_note}")
            rec("tgt_duplicate_keys", r.tgt_dup_keys == 0, tgt=r.tgt_dup_keys, detail=f"{r.tgt_dup_keys} keys with more than one row{dup_note}")
            self._dup_mismatches(t, V, spec.keys, r)
            # missing / extra keys: same tolerance as the row count (count_tolerance_pct), within = WARN
            ctol, est = self.tol(spec, "count_tolerance_pct"), ", estimated from the sample" if scope == "sample" else ""
            mpct, xpct = r.missing / max(r.src_keys, 1) * 100, r.extra / max(r.tgt_keys, 1) * 100
            rec("missing_keys", None, r.missing, status=self._within(r.missing, mpct, ctol),
                detail=f"{r.missing:,} of {r.src_keys:,} source keys not in target ({mpct:.4f}%{est}), "
                       f"count tolerance {ctol}%")
            rec("extra_keys", None, tgt=r.extra, status=self._within(r.extra, xpct, ctol),
                detail=f"{r.extra:,} of {r.tgt_keys:,} target keys not in source ({xpct:.4f}%{est}), "
                       f"count tolerance {ctol}%")
            if r.missing:
                self.rec.mismatches(t, V, "missing_in_target", r.missing_df.select(key_json(spec.keys).alias("key")))
            if r.extra:
                self.rec.mismatches(t, V, "extra_in_target", r.extra_df.select(key_json(spec.keys).alias("key")))
            ok = self._hash_checks(t, V, scope, r, spec, kind="value_mismatch")
            self._rows_compared(t, V, scope, r.src_rows, r.tgt_rows, n_src, n_tgt)

            note = self._scope_text(scope, r.src_rows, r.tgt_rows) + ": "
            if r.src_null_keys or r.tgt_null_keys:
                note += f"NULL keys {r.src_null_keys} / {r.tgt_null_keys}; "
            note += f"{r.missing:,} missing, {r.extra:,} extra; "
            if r.dup_excluded:
                note += f"{r.dup_excluded:,} duplicated key(s) left out of the value comparison; "
            if r.differing:
                note += f"{r.differing:,} of {r.matched:,} row{'s' if r.matched != 1 else ''} differ: {_diff_cols(r.per_column)}"
                note += " (within row tolerance)" if ok else ""
            else:
                note += f"{r.matched:,} matched rows identical"
            self.rec.note(t, V, note)

            # 4. column profiles: non-key columns, rows whose key exists on both sides
            #    (missing / extra rows are already reported above; here we compare value distributions)
            if not (self._on(spec, "profiles") or self._on(spec, "distributions")):
                return
            common = src_df.select(*spec.keys).distinct().join(tgt_df.select(*spec.keys).distinct(), spec.keys)
            if r.dup_keys_df is not None:                # same rows as the value comparison
                common = common.join(r.dup_keys_df, spec.keys, "left_anti")
            src_p, tgt_p = src_df.join(common, spec.keys, "left_semi"), tgt_df.join(common, spec.keys, "left_semi")
            if self._on(spec, "profiles"):
                diffs = compare_profiles(src_p, tgt_p, non_keys, spec.num_tolerance, r.within_tolerance)
                bad_status = "WARN" if self.row_tolerance(spec) > 0 else "FAIL"
                for c, d in diffs.items():
                    self.rec.rec(t, "column_profiles", f"profile:{c}", bad_status if d else "PASS",
                                 detail="; ".join(d), scope=scope)
                bad = {c: d for c, d in diffs.items() if d}
                self.rec.note(t, "column_profiles", "; ".join(f"{c} {d[0]}" + (" ..." if len(d) > 1 else "")
                                                              for c, d in list(bad.items())[:4])
                              + (f"; +{len(bad) - 4} more columns" if len(bad) > 4 else ""))
            self._record_distributions(spec, scope, src_p, tgt_p, non_keys)
        finally:
            try_unpersist(src_df, tgt_df)

    def _rows_compared(self, t, V, scope, n_cmp_s, n_cmp_t, n_tab_s, n_tab_t, check="rows_compared", extra=""):
        """INFO row: how many rows were compared (src_value / tgt_value) out of how many in the table / delta."""
        if "sample" in scope:
            how = (f"sample: {n_cmp_s / max(n_tab_s, 1) * 100:.2f}% of {n_tab_s:,} source rows, "
                   f"{n_cmp_t / max(n_tab_t, 1) * 100:.2f}% of {n_tab_t:,} target rows")
        elif "fingerprint" in scope:
            how = "all rows, via bucket fingerprints"
        else:
            how = "all rows"
        self.rec.rec(t, V, check, "INFO", n_cmp_s, n_cmp_t,
                     f"{n_cmp_s:,} source rows vs {n_cmp_t:,} target rows compared ({how}){extra}", scope)

    @staticmethod
    def _scope_text(scope, n_s, n_t):
        return f"{'sample' if 'sample' in scope else 'all'} {n_s:,} vs {n_t:,} rows"

    def _dup_mismatches(self, t, V, keys, r):
        """Example duplicated keys (with their number of rows) for the mismatch table."""
        for side, n, df in (("src", r.src_dup_keys, r.src_dup_df), ("tgt", r.tgt_dup_keys, r.tgt_dup_df)):
            if n:
                self.rec.mismatches(t, V, f"duplicate_key_{side}", df.orderBy(F.desc("count")).select(
                    key_json(keys).alias("key"), F.col("count").cast("string").alias(f"{side}_value")))

    def _hash_checks(self, t, V, scope, r, spec, kind: str, check: str = "hash_match",
                     tol: Optional[float] = None, warn_within: bool = False) -> bool:
        """hash_match + one column_diff check per differing column. Returns True if within tolerance.
        tol: % of matched rows allowed to differ (default: the table's row tolerance);
        warn_within: a non-zero difference within tolerance is WARN instead of PASS."""
        tol = self.row_tolerance(spec) if tol is None else tol
        if r.matched == 0:                       # nothing on both sides: a PASS would mean nothing
            self.rec.rec(t, V, check, "WARN", 0, 0, "no rows exist on both sides to compare values "
                         "(check missing / extra keys and the filters)", scope)
            return True
        pct = r.differing / max(r.matched, 1) * 100
        ok = pct <= tol
        dup = f"; {r.dup_excluded:,} duplicated key(s) left out" if r.dup_excluded else ""
        status = "FAIL" if not ok else ("WARN" if r.differing else "PASS")      # differences within tolerance = WARN
        self.rec.rec(t, V, check, status, r.matched - r.differing, r.matched,
                     f"{r.differing:,} of {r.matched:,} matched rows differ ({pct:.4f}%), row tolerance {tol}%{dup}"
                     + (f"; columns: {_diff_cols(r.per_column, 20)}" if r.per_column else ""), scope)
        if check == "hash_match":
            # each column on its own: % of matched rows that differ in this column vs the same row tolerance
            for c, n in r.per_column.items():
                cpct = n / r.matched * 100
                self.rec.rec(t, V, f"column_diff:{c}", "WARN" if cpct <= tol else "FAIL", r.matched - n, r.matched,
                             f"{n:,} of {r.matched:,} matched rows differ in {c} ({cpct:.4f}%), row tolerance {tol}%",
                             scope)
        if r.differing:
            self.rec.mismatches(t, V, kind, r.diff_df)
        return ok

    # ------------------------------------------------------------------ 4b. column distributions
    def _record_distributions(self, spec: TableSpec, scope, src, tgt, cols, rows_from: Optional[tuple] = None):
        """distribution:<COL> per text / date / timestamp column: row counts per value / length / day / month / hour.
        rows_from (tables without keys): (source rows, target rows) to take example whole rows from for every failing
        column - kind distribution_rows in the mismatch table."""
        if not self._on(spec, "distributions"):
            return
        t, V = spec.name, "column_distributions"
        tol = spec.distribution_tolerance_pct if spec.distribution_tolerance_pct is not None \
            else self.s.distribution_tolerance_pct
        rows_tol = spec.distribution_tolerance_rows if spec.distribution_tolerance_rows is not None \
            else self.s.distribution_tolerance_rows
        res, mism = compare_distributions(src, tgt, cols, self.s.distribution_max_categories, tol, rows_tol)
        limit = f"{tol}% or {rows_tol:,} rows" if rows_tol else f"{tol}%"
        if not res:
            return
        specs = res.pop("__specs__", [])
        bad = {}
        for c, d in res.items():
            kinds = ", ".join(f"{k} ({n:,} buckets)" for k, n in d["kinds"].items())
            fmt = lambda xs: "; ".join(f"{k} {b}: {s_:,} vs {t_:,}" for k, b, s_, t_ in xs)
            within = f"; {d['n_within']:,} more within tolerance" if d["n_within"] else ""
            if d["n_diff"]:
                bad[c] = d["diff"][0] if d["diff"] else ("?", "?", 0, 0)
                self.rec.rec(t, V, f"distribution:{c}", "FAIL", d["n_diff"], sum(d["kinds"].values()),
                             f"{d['n_diff']:,} bucket(s) differ beyond {limit}{within} - by {kinds}: {fmt(d['diff'])}", scope)
            elif d["n_within"]:                          # differences, all within tolerance: WARN, not a silent PASS
                self.rec.rec(t, V, f"distribution:{c}", "WARN", d["n_within"], sum(d["kinds"].values()),
                             f"{d['n_within']:,} bucket(s) differ, all within {limit} - by {kinds}: {fmt(d['within'])}", scope)
            else:
                self.rec.rec(t, V, f"distribution:{c}", "PASS", detail=f"identical by {kinds}", scope=scope)
        if bad:
            self.rec.mismatches(t, V, "distribution", mism)
        if bad and rows_from is not None:            # no keys: the whole rows behind each failing column
            rs, rt = rows_from
            for c in bad:
                buckets = res[c].get("bad_buckets") or []
                if not buckets:
                    continue
                try:
                    s_only, t_only = distribution_rows(rs, rt, cols, c, specs, buckets)
                    self.rec.mismatches(t, V, "distribution_rows", s_only)
                    self.rec.mismatches(t, V, "distribution_rows", t_only)
                except Exception as e:               # examples only: never fail the table for them
                    self.rec.rec(t, V, f"distribution_rows:{c}", "INFO", detail=f"example rows not collected: "
                                 f"{type(e).__name__}: {str(e).splitlines()[0][:200]}", scope=scope)
        self.rec.note(t, V, "; ".join(f"{c} {k} {b}: {s_:,} vs {t_:,}" for c, (k, b, s_, t_) in list(bad.items())[:4])
                      + (f"; +{len(bad) - 4} more columns" if len(bad) > 4 else ""))

    # ------------------------------------------------------------------ 5. incremental
    def _delta_tol(self, spec: TableSpec, name: str) -> float:
        """Incremental tolerance: the table's incremental block, else the setting (values: else row tolerance)."""
        v = getattr(spec.incremental, name)
        if v is not None:
            return v
        if name == "count_tolerance_pct":
            return self.tol(spec, "delta_count_tolerance_pct")
        if name == "key_tolerance_pct":
            return self.tol(spec, "delta_key_tolerance_pct")
        v = self.tol(spec, "delta_value_tolerance_pct")     # table, else setting, else the row tolerance
        return v if v is not None else self.row_tolerance(spec)

    @staticmethod
    def _within(diff: int, pct: float, tol: float) -> str:
        return "PASS" if diff == 0 else ("WARN" if pct <= tol else "FAIL")

    def _delta_count(self, t, V, spec, n_s, n_t, sw, tw):
        tol = self._delta_tol(spec, "count_tolerance_pct")
        stored = self.stored_count(spec)
        how = "" if self.counts is None else (
            f" | source count from the counts table (live source delta {n_s:,})" if stored is not None
            else " | not in the counts table: live source delta count used")
        n_s = n_s if stored is None else stored
        pct = abs(n_s - n_t) / max(n_s, 1) * 100
        self.rec.rec(t, V, "delta_row_count", self._within(abs(n_s - n_t), pct, tol), n_s, n_t,
                     f"rows written by this run, diff {pct:.4f}% (tolerance {tol}%) | source: {sw} | target: {tw}"
                     + how)

    def check_incremental(self, spec: TableSpec, cols, non_keys):
        t, V, inc, keys = spec.name, "incremental", spec.incremental, spec.keys
        sw, tw = inc.source_delta, inc.target_delta
        n_s, n_t = self.src.count(spec.name, sw), self.tgt.count(spec.target_name, tw)
        if n_s == 0 and n_t == 0 and self.stored_count(spec):
            self._delta_count(t, V, spec, n_s, n_t, sw, tw)
            self.rec.note(t, V, "both live deltas empty; stored source count is not")
            return
        if n_s == 0 and n_t == 0:
            self.rec.rec(t, V, "delta_row_count", "WARN", 0, 0, "both deltas are empty: check the delta conditions")
            self.rec.note(t, V, "both deltas empty: check the delta conditions / run window")
            return
        self._delta_count(t, V, spec, n_s, n_t, sw, tw)

        # delta keys: every key each run touched (key columns only)
        # keys normalised like the row comparison ('A ' = 'A', ts_truncate), or representation-only differences
        # would show as missed / extra keys
        ks = normalize(self.src.read(spec.name, keys, sw, n_s), spec.ts_truncate).dropna().distinct()
        kt = normalize(self.tgt.read(spec.target_name, keys, tw, n_t), spec.ts_truncate).dropna().distinct()
        missed, extra = ks.join(kt, keys, "left_anti"), kt.join(ks, keys, "left_anti")
        n_missed, n_extra = missed.count(), extra.count()
        ktol = self._delta_tol(spec, "key_tolerance_pct")
        n_ks = ks.count()
        kpct = (n_missed + n_extra) / max(n_ks, 1) * 100
        self.rec.rec(t, V, "delta_keys", self._within(n_missed + n_extra, kpct, ktol), n_missed, n_extra,
                     f"{n_missed:,} key(s) in the source delta but not in the target delta (src_value), "
                     f"{n_extra:,} key(s) in the target delta but not in the source delta (tgt_value); "
                     f"{n_missed + n_extra:,} of {n_ks:,} source delta keys = {kpct:.4f}% (tolerance {ktol}%)")
        if n_missed:
            self.rec.mismatches(t, V, "delta_missing_in_target", missed.select(key_json(keys).alias("key")))
        if n_extra:
            self.rec.mismatches(t, V, "delta_extra_in_target", extra.select(key_json(keys).alias("key")))

        # delta values: rows both runs touched (sampled if the delta is big)
        rows = rows_to_compare(self.src, self.tgt, spec, cols, self.s, sw, tw, n_s, n_t, delta=True, cache=try_cache)
        if rows.notes:
            self.rec.rec(t, V, "delta_sampling", "INFO", detail=" | ".join(rows.notes), scope=rows.scope)
        src_df = try_cache(normalize(rows.src, spec.ts_truncate))
        tgt_df = try_cache(normalize(rows.tgt, spec.ts_truncate))
        try:
            r = compare_rows(src_df, tgt_df, keys, non_keys, spec.num_tolerance, compare_keys=False)
            ok = self._hash_checks(t, V, rows.scope, r, spec, kind="delta_value_mismatch", check="delta_values",
                                   tol=self._delta_tol(spec, "value_tolerance_pct"), warn_within=True)
            self._rows_compared(t, V, rows.scope, r.src_rows, r.tgt_rows, n_s, n_t, check="delta_rows_compared")
        finally:
            try_unpersist(src_df, tgt_df)
        note = (f"delta {n_s:,} vs {n_t:,}; keys: {n_missed:,} only in source delta, {n_extra:,} only in target delta; "
                f"values on the {r.matched:,} key(s) in both deltas"
                + (" (sample)" if "sample" in rows.scope else "") + ": ")
        if r.dup_excluded:
            note += f"{r.dup_excluded:,} duplicated delta key(s) left out; "
        if r.differing:
            note += f"{r.differing:,} row{'s differ' if r.differing != 1 else ' differs'}: {_diff_cols(r.per_column)}" + (" (within row tolerance)" if ok else "")
        else:
            note += "values match"
        self.rec.note(t, V, note)


    # ------------------------------------------------------------------ 3 + 4 without keys
    def _rowset_status(self, spec, r, tol: Optional[float] = None) -> tuple:
        """(status for a non-zero count, pct): FAIL, or WARN when the tolerance (default: row tolerance) covers it."""
        tol = self.row_tolerance(spec) if tol is None else tol
        pct = r.differing / max(r.src_rows, r.tgt_rows, 1) * 100
        return ("WARN" if r.differing and pct <= tol else "FAIL"), pct

    def _keyless_compare(self, spec: TableSpec, cols, src_where, tgt_where, n_src: int, n_tgt: int, delta: bool):
        """
        Whole-row comparison for a table (or delta) without keys.
          small, or keyless_method = sample : rows compared directly (all rows / row-hash bucket sample)
          big (default)                      : whole-table bucket fingerprints, then row detail for differing buckets
        Returns (RowSetResult, scope, mode_text, src_all, tgt_all, fingerprint_info or None).
        """
        big = not spec.force_full and max(n_src, n_tgt) > self.s.sample_threshold_rows
        base = "delta_" if delta else ""
        if not big or self.s.keyless_method == "sample":
            a, b, scope, notes = keyless_rows(self.src, self.tgt, spec, cols, self.s, src_where, tgt_where,
                                              n_src, n_tgt, delta=delta, cache=try_cache)
            mode = "no keys: rows matched by all compared columns" + (" | " + " | ".join(notes) if notes else "")
            return compare_rowsets(a, b, cols), scope, mode, a, b, None

        a, b, da, db, fp = keyless_fingerprint_rows(self.src, self.tgt, spec, cols, self.s, src_where, tgt_where,
                                                     n_src, n_tgt)
        if da is None:                                   # every bucket identical: nothing to detail
            r = RowSetResult(src_rows=n_src, tgt_rows=n_tgt, matched=min(n_src, n_tgt))
        else:
            da, db = try_cache(da), try_cache(db)
            r = compare_rowsets(da, db, cols)
            fp["detail_src"], fp["detail_tgt"] = da, db      # rows of the differing buckets (distribution rows)
        mode = (f"no keys: whole-table fingerprints of every row in {fp['buckets']:,} buckets: "
                f"{fp['used'] - fp['differing']:,} identical, {fp['differing']:,} differ; row detail from "
                f"{fp['detailed']:,} bucket(s), {fp['detail_rows']:,} rows" + ("" if fp["complete"] else
                f" (max_detail_rows={self.s.max_detail_rows:,}: row counts cover only those buckets)"))
        return r, base + "fingerprint", mode, a, b, fp

    def check_rows_keyless(self, spec: TableSpec, cols, n_src: int, n_tgt: int):
        """No keys: rows are matched by ALL compared columns (whole-row multiset comparison)."""
        t, V = spec.name, "row_hash"
        r, scope, mode, src_df, tgt_df, fp = self._keyless_compare(spec, cols, spec.filter, spec.filter,
                                                                     n_src, n_tgt, delta=False)
        self.rec.rec(t, V, "comparison_mode", "INFO", scope=scope, detail=mode)
        try:
            bad, pct = self._rowset_status(spec, r)
            st = lambda n: "PASS" if n == 0 else bad
            if fp:
                self.rec.rec(t, V, "bucket_fingerprints", "PASS" if not fp["differing"] else bad,
                             fp["differing"], fp["used"],
                             f"{fp['differing']:,} of {fp['used']:,} buckets differ (every row of the table checked)", scope)
            part = "" if not fp or fp["complete"] else f" (in {fp['detailed']} of {fp['differing']} differing buckets)"
            self.rec.rec(t, V, "rows_only_in_src", st(r.only_src), r.only_src, None,
                         f"{r.only_src:,} rows in source with no identical row in target{part}", scope)
            self.rec.rec(t, V, "rows_only_in_tgt", st(r.only_tgt), None, r.only_tgt,
                         f"{r.only_tgt:,} rows in target with no identical row in source{part}", scope)
            self.rec.rec(t, V, "row_copy_counts", st(r.copy_diff_rows), r.copy_src_rows, r.copy_tgt_rows,
                         f"{r.copy_diff_values:,} distinct row(s) on both sides but a different number of times: "
                         f"src_value = their copies in source ({r.copy_src_rows:,}), tgt_value = their copies in "
                         f"target ({r.copy_tgt_rows:,}), difference {r.copy_diff_rows:,} rows{part}", scope)
            if fp:
                self._rows_compared(t, V, scope, n_src, n_tgt, n_src, n_tgt,
                                    extra=f"; {fp['detail_rows']:,} rows of the differing buckets compared row by row")
            else:
                self._rows_compared(t, V, scope, r.src_rows, r.tgt_rows, n_src, n_tgt)
            self.rec.mismatches(t, V, "rows_only_in_src", r.only_src_df)
            self.rec.mismatches(t, V, "rows_only_in_tgt", r.only_tgt_df)
            self.rec.mismatches(t, V, "row_copy_count", r.copies_df)
            if fp:
                note = (f"no keys, all {n_src:,} vs {n_tgt:,} rows via fingerprints: "
                        f"{fp['differing']:,} of {fp['used']:,} buckets differ; ")
            else:
                note = f"no keys, {self._scope_text(scope, r.src_rows, r.tgt_rows)}: "
            if r.differing:
                note += (f"{r.only_src:,} only in source, {r.only_tgt:,} only in target, "
                         f"{r.copy_diff_values:,} with different copy counts ({r.copy_src_rows:,} vs "
                         f"{r.copy_tgt_rows:,} copies){part}")
                note += " (within row tolerance)" if bad == "WARN" else ""
            else:
                note += f"all {max(r.matched, 0):,} rows identical"
            self.rec.note(t, V, note)

            # 4. column profiles over all compared rows (no pairing possible without keys)
            if self._on(spec, "profiles"):
                diffs = compare_profiles(src_df, tgt_df, cols, spec.num_tolerance)
                bad_status = "WARN" if self.row_tolerance(spec) > 0 else "FAIL"
                for c, d in diffs.items():
                    self.rec.rec(t, "column_profiles", f"profile:{c}", bad_status if d else "PASS",
                                 detail="; ".join(d), scope=scope)
                bad_cols = {c: d for c, d in diffs.items() if d}
                self.rec.note(t, "column_profiles", "; ".join(f"{c} {d[0]}" + (" ..." if len(d) > 1 else "")
                                                              for c, d in list(bad_cols.items())[:4])
                              + (f"; +{len(bad_cols) - 4} more columns" if len(bad_cols) > 4 else ""))
            rows_from = (fp["detail_src"], fp["detail_tgt"]) if fp and fp.get("detail_src") is not None else \
                (src_df, tgt_df)
            self._record_distributions(spec, scope, src_df, tgt_df, cols, rows_from=rows_from)
        finally:
            try_unpersist(src_df, tgt_df)

    def check_incremental_keyless(self, spec: TableSpec, cols):
        """No keys: delta row count, then the delta rows compared as whole rows."""
        t, V, inc = spec.name, "incremental", spec.incremental
        sw, tw = inc.source_delta, inc.target_delta
        n_s, n_t = self.src.count(spec.name, sw), self.tgt.count(spec.target_name, tw)
        if n_s == 0 and n_t == 0 and self.stored_count(spec):
            self._delta_count(t, V, spec, n_s, n_t, sw, tw)
            self.rec.note(t, V, "both live deltas empty; stored source count is not")
            return
        if n_s == 0 and n_t == 0:
            self.rec.rec(t, V, "delta_row_count", "WARN", 0, 0, "both deltas are empty: check the delta conditions")
            self.rec.note(t, V, "both deltas empty: check the delta conditions / run window")
            return
        self._delta_count(t, V, spec, n_s, n_t, sw, tw)
        r, scope, mode, src_df, tgt_df, fp = self._keyless_compare(spec, cols, sw, tw, n_s, n_t, delta=True)
        if fp or scope.endswith("sample"):
            self.rec.rec(t, V, "delta_comparison_mode", "INFO", detail=mode, scope=scope)
        try:
            bad, pct = self._rowset_status(spec, r, self._delta_tol(spec, "value_tolerance_pct"))
            part = "" if not fp or fp["complete"] else f" (in {fp['detailed']} of {fp['differing']} differing buckets)"
            self.rec.rec(t, V, "delta_rows", "PASS" if not r.differing else bad, r.only_src, r.only_tgt,
                         f"rows written by one run with no identical row from the other: {r.only_src:,} source only, "
                         f"{r.only_tgt:,} target only, {r.copy_diff_values:,} with different copy counts{part}", scope)
            if fp:
                self._rows_compared(t, V, scope, n_s, n_t, n_s, n_t, check="delta_rows_compared",
                                    extra=f"; {fp['detail_rows']:,} rows of the differing buckets compared row by row")
            else:
                self._rows_compared(t, V, scope, r.src_rows, r.tgt_rows, n_s, n_t, check="delta_rows_compared")
            self.rec.mismatches(t, V, "delta_rows_only_in_src", r.only_src_df)
            self.rec.mismatches(t, V, "delta_rows_only_in_tgt", r.only_tgt_df)
        finally:
            try_unpersist(src_df, tgt_df)
        self.rec.note(t, V, f"delta {n_s:,} vs {n_t:,} (no keys); " +
                      ("rows identical" if not r.differing else
                       f"{r.only_src:,} rows only in source run, {r.only_tgt:,} only in target run{part}"))


# ====================================================================== public entry points
def error_text(e: BaseException, limit: int = 1000) -> str:
    """A readable error: for Java errors (Py4JJavaError ...) the root cause, e.g.
    'SQLServerException: Login failed for user ...', instead of 'An error occurred while calling o563.jdbc'."""
    text = str(e) or ""
    if "Py4J" in type(e).__name__ or "An error occurred while calling" in text:
        jx = getattr(e, "java_exception", None)
        causes = []
        try:                                         # walk the Java cause chain: the last one is the root
            while jx is not None and len(causes) < 10:
                causes.append(f"{jx.getClass().getSimpleName()}: {jx.getMessage()}")
                nxt = jx.getCause()
                jx = None if nxt is None or nxt == jx else nxt
        except Exception:
            pass
        if not causes:                               # no Java object: take 'Caused by' / '...Exception:' lines
            lines = [l.strip() for l in text.splitlines()
                     if l.strip().startswith("Caused by") or ("Exception:" in l and not l.strip().startswith("at "))]
            causes = [re.sub(r"^(?:Caused by:\s*|:\s*)", "", l) for l in lines]
            causes = [re.sub(r"^(?:[a-z0-9_]+\.)+([A-Z]\w*(?:Exception|Error)\b)", r"\1", c) for c in causes]
        if causes:
            root = causes[-1]
            first = causes[0] if causes[0] != root else ""
            return (root + (f"  (via {first.split(':')[0]})" if first else ""))[:limit]
    first = text.splitlines()[0] if text else ""
    return f"{type(e).__name__}: {first}"[:limit]


def run_parity(config: str, env: Optional[str] = None, tables: Optional[list] = None,
               params: Optional[dict] = None, raise_on_fail: bool = False,
               spark: Optional[SparkSession] = None, summary_style: str = "tree",
               parallel_tables: Optional[int] = None, email_to: Optional[str] = None,
               report_path: Optional[str] = None, send_email: bool = True, label: Optional[str] = None,
               load_type: Optional[str] = None, table_list=None, counts=None,
               connections: Optional[dict] = None) -> ParityRun:
    """
    Validate the tables in `config` for environment `env`.

        run = run_parity("/Workspace/Shared/etl_parity/configs/tables.yaml", env="databricks",
                         tables=["FACT_SALES"], params={"SRC_BATCH_ID": "101"})
        display(run.summary)

    params fill ${NAME} placeholders in filters / delta conditions (environment variables work too).
    raise_on_fail=True raises an error when any check FAILs or ERRORs (useful in jobs).
    summary_style: "tree" (per table, nested; default) or "table" (one flat line per table per validation).
    parallel_tables: tables validated at the same time (default: settings.parallel_tables, 1 = one by one).
    email_to: e-mail the run report to these addresses (comma-separated); overrides settings.email.to.
    report_path: folder for the HTML report file; overrides settings.report_path.
    send_email: False = build the report but do not e-mail it (e.g. when send_report() mails one combined report
                for several runs afterwards).
    label: name of this run in reports (default: the YAML file name, e.g. icd_full; with load_type: icd_dpi full).
    load_type: only with table_source in the YAML: "full" / "incremental" = only the tables of that load type
               (None = every table of the table list).
    table_list: the tables to validate as a Spark DataFrame built in the notebook (columns table_name,
                watermark_from, water_mark_to, load_type, incremental_column, key_list); the YAML then gives only
                settings, table_source options (column names, exclude_cols, ...) and overrides.
    connections: {"source": {...}, "target": {...}} connection options merged over the YAML's (they win), e.g. from
                 a query: connections_from(spark.sql("SELECT src_host, src_db_name, src_username, src_pwd, tgt_..."))
    counts: stored source row counts (DataFrame or SQL: table_name, row_count), used when
            settings.row_count_source = counts (default: settings.counts_query); FULL tables compare it with the
            target's COUNT(*), DELTA tables with the target's delta window count.
    """
    started = time.time()
    spark = spark or SparkSession.getActiveSession() or SparkSession.builder.appName("etl_parity").getOrCreate()
    cfg = load_config(config, env, connections)
    s = cfg.settings
    values = {**os.environ, **{k: str(v) for k, v in (params or {}).items()}}
    src = make_reader(spark, cfg.source, s.read_partitions)
    tgt = make_reader(spark, cfg.target, s.read_partitions)
    rec = Recorder(spark, s.results_table, s.mismatch_table, cfg.env, s.mismatch_sample_limit)
    only = {x.upper() for x in tables} if tables else None
    validator = TableValidator(src, tgt, s, rec, _load_counts(spark, s, counts))
    if table_list is not None or cfg.table_source:   # tables, load types, watermarks and keys from a query / DataFrame
        from .table_source import build_tables, describe
        if table_list is not None and cfg.tables:
            print(f"table_list given: the {len(cfg.tables)} table(s) of the YAML's tables: list are ignored")
        listed, skipped = build_tables(spark, cfg.table_source, cfg.overrides, load_type, only, table_list)
        print(describe(listed, skipped, load_type), flush=True)
        for name, why in skipped:                # not validated: shown as ERROR so the e-mail does not hide it
            rec.rec(name, "run", "table_source", "ERROR", detail=why)
            rec.note(name, "run", f"not validated: {why}"[:200])
        todo = listed
    else:
        if load_type:
            raise ValueError("load_type= needs table_list= or table_source in the YAML")
        todo = [t for t in cfg.tables if not only or str(t.get("name", "?")).upper() in only]
    if not todo and not ((table_list is not None or cfg.table_source) and skipped):
        raise ValueError("no table to validate" + (f" for load_type={load_type!r}" if load_type else "")
                         + (f" among {sorted(only)}" if only else ""))
    workers = max(1, min(parallel_tables or s.parallel_tables, len(todo) or 1))

    def one(tcfg):
        name, t0 = str(tcfg.get("name", "?")).upper(), time.time()
        print(f"validating {name} ...", flush=True)
        try:
            validator.run(build_spec(tcfg, values, cfg.env))
        except Exception as e:                     # one bad table must not stop the others
            msg = error_text(e)
            rec.rec(name, "run", "run", "ERROR", detail=msg)
            rec.note(name, "run", msg[:200])
        if workers > 1:
            print(f"  done {name} ({time.time() - t0:,.0f}s)", flush=True)

    if workers == 1:
        for tcfg in todo:
            one(tcfg)
    else:
        print(f"{len(todo)} tables, {workers} at a time", flush=True)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="parity") as pool:
            list(pool.map(one, todo))

    from .notify import _label
    kind = ("full" if str(load_type).upper().startswith("F") else "incremental") if load_type else None
    rec.meta = dict(config=config + (f"#{kind}" if kind else ""), load_type=kind,
                    label=label or (_label(config) + (f" {kind}" if kind else "")),
                    duration=round(time.time() - started, 1))
    results = rec.save()
    rec.print_summary(summary_style)
    summary = rec.summary_df()
    failed = any(r["status"] in ("FAIL", "ERROR") for r in rec.summary_rows())
    run = ParityRun(rec.run_id, summary, rec.nested_df(), results, failed, label=rec.meta["label"],
                    results_table=s.results_table, mismatch_table=s.mismatch_table)
    _report(run, rec, s, email_to if send_email else None, report_path, send_email)
    if raise_on_fail and failed:
        raise RuntimeError(f"ETL parity run {rec.run_id} has failures; see {s.results_table}")
    return run


def _load_counts(spark, s, counts) -> Optional[dict]:
    """{TABLE: count} from the counts DataFrame / query when row_count_source = counts, else None."""
    if s.row_count_source != "counts":
        if counts is not None:
            print("counts= given but settings.row_count_source is 'live': live counts compared")
        return None
    src = counts if counts is not None else s.counts_query
    if src is None:
        raise ValueError("row_count_source = counts needs run_parity(..., counts=<DataFrame>) or settings.counts_query")
    df = src if hasattr(src, "collect") else spark.sql(src)
    names = {"table_name": "table_name", "row_count": "row_count", **(s.counts_columns or {})}
    lower = {c.lower(): c for c in df.columns}
    miss = [names[k] for k in ("table_name", "row_count") if str(names[k]).lower() not in lower]
    if miss:
        raise ValueError(f"counts has no column(s) {miss}; it returns {df.columns} (set settings.counts_columns)")
    tcol, ccol = lower[str(names["table_name"]).lower()], lower[str(names["row_count"]).lower()]
    out = {}
    for r in df.select(tcol, ccol).collect():
        name = str(r[0] or "").strip().split(".")[-1].upper()
        if name and r[1] is not None:
            out[name] = int(r[1])
    print(f"row counts: stored source counts for {len(out)} table(s) (others: live count)")
    return out


def _report(run: ParityRun, rec, s, email_to: Optional[str], report_path: Optional[str], send: bool = True):
    """HTML / text report on the ParityRun; optionally written to a file and e-mailed. Never fails the run."""
    from . import notify
    rep = notify.build_report([rec])
    title, intro = (s.email or {}).get("subject"), (s.email or {}).get("description")
    run.report_html, run.report_text = notify.to_html(rep, title=title, intro=intro), notify.to_text(rep, title=title, intro=intro)
    run.report_file, run.email_sent, run.email_error, run.email_html = _deliver(
        rep, run.report_html, run.report_text, report_path or s.report_path, s.email if send else None, email_to)


def _deliver(rep, html_text, text, folder, email_cfg, email_to):
    """
    Write the full report file and / or e-mail the short version (summary + PASS / FAIL table + link to the job run
    whose notebook output shows the full report). Returns (file, sent, error, email_html); never raises.
    """
    from . import notify
    path, sent, err = None, False, None
    if folder:
        try:
            path = notify.write_report(html_text, folder, rep["runs"][0]["run_id"] if len(rep["runs"]) == 1
                                       else "_".join(r["run_id"] for r in rep["runs"]))
            print(f"report: {path}")
        except Exception as e:
            print(f"report not written to {folder}: {type(e).__name__}: {e}")
    cfg = dict(email_cfg or {})
    if email_to:
        cfg["to"] = email_to
    link = cfg.get("report_link") or notify.job_run_link()
    title, intro = cfg.get("subject"), cfg.get("description")
    dash = cfg.get("dashboard_link")
    email_html = notify.to_html(rep, email=True, link=link, title=title, intro=intro, dashboard=dash)
    email_text = notify.to_text(rep, email=True, link=link, title=title, intro=intro, dashboard=dash)
    if cfg.get("to") and notify.should_send(cfg, rep):
        try:
            notify.send_email(cfg, notify.subject(rep, cfg.get("subject_prefix", "[ETL parity]"), cfg.get("subject")),
                              email_text, email_html)
            sent = True
            print(f"e-mail sent to {cfg['to']}")
        except Exception as e:                   # a mail problem must not hide the validation result
            err = f"{type(e).__name__}: {e}"
            print(f"e-mail NOT sent: {err}")
    return path, sent, err, email_html


@dataclass
class ParityReport:
    subject: str
    report_html: str
    report_text: str
    run_ids: list
    overall: str                        # PASS | FAIL | ERROR over all runs
    report_file: Optional[str] = None
    email_sent: bool = False
    email_error: Optional[str] = None
    email_html: str = ""                # the short e-mail version


def _latest_runs(spark, results_table: str, configs: list, since_hours: float) -> list:
    """Latest run id per YAML (matched on the config path saved in the run_info row) within since_hours."""
    import json as _json
    from pyspark.sql import functions as F
    from .results import RUN_ROW
    cutoff = datetime.datetime.now() - datetime.timedelta(hours=since_hours)
    rows = (spark.table(results_table).where((F.col("table_name") == RUN_ROW) & (F.col("run_ts") >= F.lit(cutoff)))
            .select("run_id", "run_ts", "detail").orderBy(F.desc("run_ts")).collect())
    found = []
    for cfg in configs:
        want = os.path.normpath(str(cfg))
        hit = None
        for r in rows:
            try:
                meta = _json.loads(r["detail"] or "{}")
            except ValueError:
                continue
            if os.path.normpath(str(meta.get("config", ""))) == want:
                hit = r["run_id"]
                break
        if not hit:                              # same file given by another path (relative / absolute): match the name
            for r in rows:
                try:
                    meta = _json.loads(r["detail"] or "{}")
                except ValueError:
                    continue
                if os.path.basename(str(meta.get("config", ""))) == os.path.basename(want):
                    hit = r["run_id"]
                    break
        print(f"latest run of {os.path.basename(want)}: {hit or f'none in the last {since_hours:g}h (skipped)'}")
        if hit:
            found.append(hit)
    return found


def send_report(runs=None, config: Optional[str] = None, email_to: Optional[str] = None,
                report_path: Optional[str] = None, send_on: Optional[str] = None,
                spark: Optional[SparkSession] = None, latest: Optional[list] = None,
                since_hours: float = 24) -> ParityReport:
    """
    ONE report (and e-mail) for one or several finished runs, e.g. a full-load YAML and an incremental YAML:

        full  = run_parity(full_yaml,  env="databricks", send_email=False)
        delta = run_parity(delta_yaml, env="databricks", send_email=False)
        send_report([full, delta], config=full_yaml)

    runs     ParityRun objects and / or run_id strings; None / "" entries are skipped (a run that did not happen),
             so the same call works when only one of the YAMLs was run.
    latest   instead of run ids: YAML paths; for each, the latest run of that YAML in the last `since_hours`
             hours is taken from the results table (a YAML without such a run is skipped):
                 send_report(latest=[full_yaml, delta_yaml], config=full_yaml)
             one table_source YAML run per load type: send_report(latest=[f"{yaml}#full", f"{yaml}#incremental"])
    config   YAML whose settings give results_table / mismatch_table / email / report_path (needed for run_id strings;
             with ParityRun objects only for the e-mail settings). email_to / report_path / send_on override them.
    The runs are read back from the results table, so this also works in a later job task than the runs themselves.
    """
    from . import notify
    from .results import Recorder
    spark = spark or SparkSession.getActiveSession() or SparkSession.builder.appName("etl_parity").getOrCreate()
    s = load_config(config or (str(latest[0]).split("#")[0] if latest else None)).settings if (config or latest) else None
    items = [r for r in (runs if isinstance(runs, (list, tuple)) else [runs]) if r]
    if latest:
        if not s:
            raise ValueError("send_report(latest=...): pass config=<yaml> with results_table")
        items += _latest_runs(spark, s.results_table, latest, since_hours)
    if not items:
        raise ValueError("send_report: no runs found (no run ids given, or no run of these YAMLs in the time window)")
    recs = []
    for r in items:
        run_id = r.run_id if isinstance(r, ParityRun) else str(r).strip()
        rt = (r.results_table if isinstance(r, ParityRun) else None) or (s.results_table if s else None)
        mt = (r.mismatch_table if isinstance(r, ParityRun) else None) or (s.mismatch_table if s else None)
        if not rt:
            raise ValueError(f"send_report: results table unknown for run {run_id}: pass config=<yaml>")
        recs.append(Recorder.load(spark, rt, mt or "-", run_id))
    rep = notify.build_report(recs)
    cfg = dict((s.email if s else None) or {})
    html_text = notify.to_html(rep, title=cfg.get("subject"), intro=cfg.get("description"))
    text = notify.to_text(rep, title=cfg.get("subject"), intro=cfg.get("description"))
    if send_on:
        cfg["send_on"] = send_on
    path, sent, err, email_html = _deliver(rep, html_text, text, report_path or (s.report_path if s else None),
                                           cfg, email_to)
    return ParityReport(notify.subject(rep, cfg.get("subject_prefix", "[ETL parity]"), cfg.get("subject")), html_text, text,
                        [r["run_id"] for r in rep["runs"]], rep["overall"], path, sent, err, email_html)


def main(argv=None):
    """Command line / job entry point: exit code 1 when any check FAILs or ERRORs."""
    ap = argparse.ArgumentParser(description="ETL migration parity validation")
    ap.add_argument("config", help="path to the YAML config")
    ap.add_argument("--env", help="environment from the config (default: default_env)")
    ap.add_argument("--tables", help="comma-separated subset of tables")
    ap.add_argument("--email-to", help="e-mail the run report to these addresses (comma-separated)")
    ap.add_argument("--load-type", help="table_source YAMLs: full | incremental (default: every table)")
    ap.add_argument("--parallel", type=int, help="tables validated at the same time (default: settings)")
    ap.add_argument("--param", action="append", default=[], metavar="NAME=VALUE",
                    help="value for a ${NAME} placeholder (repeatable)")
    a = ap.parse_args(argv)
    params = {}
    for p in a.param:
        k, sep, v = p.partition("=")
        if not sep:
            ap.error(f"--param must be NAME=VALUE, got {p!r}")
        params[k] = v
    run = run_parity(a.config, a.env, a.tables.split(",") if a.tables else None, params, parallel_tables=a.parallel,
                     email_to=a.email_to, load_type=a.load_type)
    raise SystemExit(1 if run.failed else 0)
