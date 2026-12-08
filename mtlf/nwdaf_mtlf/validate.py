# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Validation report: for every target with enough history, its data quality (quality.py, the
rules horizon-limited training applies), the backtest of Holt-Winters (fitted on all but the last
day) against the seasonal-naive baseline on the last day, per horizon bucket, the active
registry model's parameters on the same day, and the horizon-limited decision training would take
(train.decide_horizon: served horizon, confirmation, out-of-sample coverage). With --rolling, the
rolling-origin evaluation against the seasonal-naive and the AnLF's baselines (rolling.py); with
--candidates, also the series that are not training targets (NF CPU and memory, UPF slice usage,
AMF registered UEs per slice), reported only. Prints JSON. A report never promotes anything.

    python -m nwdaf_mtlf.validate --mongo-url-file /etc/nwdaf/mongodb/url --registry /data/registry
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys

import numpy as np

from . import data, evaluate, quality, rolling, train


def _num(v):
    return None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), 4)


def _clean(v):
    """JSON-safe: non-finite numbers as null, tuples as lists, numpy scalars as numbers."""
    if isinstance(v, dict):
        return {str(k): _clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_clean(x) for x in v]
    if isinstance(v, (bool, np.bool_)):
        return bool(v)
    if isinstance(v, (int, np.integer)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        return _num(float(v))
    return v


# Unit and meaning of the --candidates series. They are project-specific, validation-only and
# not a 3GPP output: NF_LOAD's nfCpuUsage / nfMemoryUsage (TS 29.520 NfLoadLevelInformation) are
# percent of assigned resources, which needs an operator-declared budget (analytics.nfLoad.assigned);
# none is configured, and the pods declare no requests or limits.
CANDIDATE_SEMANTICS = {
    "cpu_cores_mean": ("cores", "absolute pod CPU (metrics.k8s.io, ~15 s rate windows, 30 s polls, minute mean); "
                       "project-specific, not NF_LOAD nfCpuUsage"),
    "memory_bytes_mean": ("bytes", "absolute pod memory (metrics.k8s.io working set, minute mean); "
                          "project-specific, not NF_LOAD nfMemoryUsage"),
    "dl_bytes": ("bytes per minute", "UPF slice downlink volume (Nupf usage reports); project-specific"),
    "ul_bytes": ("bytes per minute", "UPF slice uplink volume (Nupf usage reports); project-specific"),
    "registered_ues": ("UEs", "AMF registered UEs per slice (core KPI); duplicates the slice_ues target"),
}


def candidates(db) -> list:
    """Series reported with --candidates, not trained: they have no 3GPP output the AnLF serves
    (NF_LOAD's nfCpuUsage/nfMemoryUsage are percent of an operator-declared budget; absolute
    cores and bytes are not on the wire), or duplicate a target."""
    coll = db[data.COLLECTION]
    out = []
    for nt in sorted(coll.distinct("subject.nfType", {"series": "nf_resource"})):
        for v in ("cpu_cores_mean", "memory_bytes_mean"):
            out.append(data.Target(f"CANDIDATE/nf_resource/{nt}/{v}", "NF_LOAD", "nf_resource", {"nfType": nt}, v))
    for snssai in sorted(coll.distinct("subject.snssai", {"series": "upf_usage"})):
        for v in ("dl_bytes", "ul_bytes"):
            out.append(data.Target(f"CANDIDATE/upf_usage/{snssai}/{v}", "", "upf_usage", {"snssai": snssai}, v))
    for snssai in sorted(coll.distinct("subject.snssai", {"series": "core_slice_kpi", "subject.nfType": "AMF"})):
        out.append(data.Target(f"CANDIDATE/core_slice_kpi/AMF/{snssai}/registered_ues", "", "core_slice_kpi",
                               {"snssai": snssai, "nfType": "AMF"}, "registered_ues"))
    return out


def report(db, registry, now: dt.datetime | None = None, days: int = 35, since: dt.datetime | None = None,
           with_rolling: bool = False, with_candidates: bool = False) -> dict:
    now = now or dt.datetime.now(dt.timezone.utc)
    end = now.replace(second=0, microsecond=0) - dt.timedelta(minutes=2)
    start = end - dt.timedelta(days=days)
    if since and since > start:
        start = since.replace(second=0, microsecond=0)
    active = registry.active() if registry else {}
    if start >= end:
        return {"generatedAt": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "targets": [], "note": "since is after the end of the history"}
    out = {"generatedAt": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "targets": []}
    for t in data.targets(db) + (candidates(db) if with_candidates else []):
        docs = data.fetch(db, t, start, end, subject=True)
        y = data.grid(docs, t.value, start, end, train.STEP)
        known = int(np.sum(~np.isnan(y)))
        row = {"key": t.key, "knownBins": known, "candidate": t.key.startswith("CANDIDATE/")}
        if row["candidate"]:
            unit, meaning = CANDIDATE_SEMANTICS[t.value]
            row.update(unit=unit, semantics=meaning, use="validation only: not trained, not served")
        first = int(np.argmax(~np.isnan(y))) if known else len(y)
        y = y[first:]
        s0 = start + dt.timedelta(minutes=first)
        qual = quality.assess(y, quality.doc_faults(docs, t.value), t.clip_min, train.HL_MIN_BINS, train.HL_MIN_KNOWN)
        row["quality"] = {"status": qual.status, "reasons": qual.reasons, "stats": qual.stats}
        if qual.eligible or qual.stats.get("bins", 0) >= train.HL_MIN_BINS:
            d = train.decide_horizon(y, s0, end, t, qual=qual)
            m = d["meta"]
            row["horizonLimited"] = {k: m.get(k) for k in (
                "servedHorizonSteps", "maxHorizonSeconds", "confirmationMase", "confirmationPoints", "servedMase",
                "coverage80", "coverage80Points", "coverage80Kind", "selectionMaseBuckets", "maseBuckets",
                "residualsWidened")}
            row["horizonLimited"].update(wouldPromote=d["ok"], reason=d["reason"] or "passes the horizon-limited gate")
        if with_rolling and (qual.eligible or row["candidate"]) and len(y) > 2 * train.SEASON + 360:
            row["rolling"] = rolling.evaluate_target(y, s0, clip=(t.clip_min, t.clip_max), margin=train.SERVE_MARGIN)
        days_avail = len(y) // train.SEASON
        if days_avail < train.MIN_DAYS or known < (train.MIN_DAYS - 1) * train.SEASON:
            row["status"] = f"not enough history ({known} known bins, {train.MIN_DAYS} days needed)"
            out["targets"].append(_clean(row))
            continue
        y = y[-days_avail * train.SEASON:]
        s = end - dt.timedelta(minutes=len(y))
        ev, params = evaluate.evaluate(y, s, train.STEP, train.SEASON, train.HOLDOUT, clip_min=t.clip_min,
                                       clip_max=t.clip_max)
        row.update(status="evaluated", params=list(params), maseUpTo1h=_num(ev.mase), maseAll=_num(ev.mase_all),
                   mae=_num(ev.mae), naiveMae=_num(ev.naive_mae), coverage80=_num(ev.coverage80), points=ev.points,
                   maseBuckets={str(k): _num(v) for k, v in ev.mase_buckets.items()},
                   beatsBaseline=ev.passes())
        if t.key in active and active[t.key].get("algorithm") == "gbt-quantile":
            row["active"] = {"modelId": active[t.key].get("modelId"), "algorithm": "gbt-quantile",
                             "note": "its stored trees were fitted on this holdout: not backtested here"}
        elif t.key in active and active[t.key].get("params"):
            aev, _ = evaluate.evaluate(y, s, train.STEP, train.SEASON, train.HOLDOUT, params=active[t.key]["params"],
                                     clip_min=t.clip_min, clip_max=t.clip_max)
            row["active"] = {"modelId": active[t.key].get("modelId"), "maseAll": _num(aev.mase_all),
                             "servedHorizonSteps": active[t.key].get("servedHorizonSteps") or train.SEASON,
                             "maseBuckets": {str(k): _num(v) for k, v in aev.mase_buckets.items()}}
        out["targets"].append(_clean(row))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mongo-url-file", required=True)
    p.add_argument("--database", default="nwdaf")
    p.add_argument("--registry")
    p.add_argument("--since", help="ignore the history before this UTC time (ISO 8601)")
    p.add_argument("--rolling", action="store_true", help="add the rolling-origin evaluation (slow: minutes)")
    p.add_argument("--candidates", action="store_true", help="also report the series that are not training targets")
    p.add_argument("--allow-broad-db-credentials", action="store_true",
                   help="accept a MongoDB credential broader than find on <database>.agg_series (development only)")
    a = p.parse_args()
    import pymongo

    from .registry import Registry
    db = pymongo.MongoClient(open(a.mongo_url_file).read().strip(), tz_aware=True)[a.database]
    try:
        _status, msg = data.check_least_privilege(db, allow_broad=a.allow_broad_db_credentials)
    except data.BroadCredentials as e:
        raise SystemExit(f"refusing to read the history: {e}") from e
    print(msg, file=sys.stderr)
    print(json.dumps(report(db, Registry(a.registry) if a.registry else None, since=train.parse_since(a.since),
                            with_rolling=a.rolling, with_candidates=a.candidates), indent=1))


if __name__ == "__main__":
    main()
