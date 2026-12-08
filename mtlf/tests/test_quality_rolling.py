# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Data-quality eligibility (quality.py) and the rolling-origin evaluation (rolling.py). Synthetic
series only."""
import datetime as dt
import json
import math

import numpy as np
import pytest

from nwdaf_mtlf import data, quality, registry, rolling, train


@pytest.fixture(autouse=True)
def _auto_promote(monkeypatch):
    """These tests exercise the promotion mechanism itself, so they run with automatic promotion
    on; its default (off) is tested in tests/test_lifecycle.py."""
    monkeypatch.setattr(train, "AUTO_PROMOTE", True)

START = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)
DAY = 1440


def daily(days=5, noise=1.0, seed=1):
    rng = np.random.default_rng(seed)
    i = np.arange(days * DAY)
    return 30 - 20 * np.cos(2 * np.pi * ((i % DAY) / 60) / 24) + rng.normal(0, noise, len(i))


def assess(y, **kw):
    return quality.assess(y, kw.pop("faults", None), kw.pop("clip_min", 0.0), train.HL_MIN_BINS, train.HL_MIN_KNOWN)


# --- quality ------------------------------------------------------------------------------------

def test_a_healthy_series_is_eligible():
    q = assess(daily())
    assert q.status == quality.ELIGIBLE and q.reasons == [] and q.stats["knownShare"] == 1.0


def test_structure_is_ineligible_with_its_reason():
    n = 5 * DAY
    assert assess(np.zeros(n)).reason().startswith("constant zero")
    assert assess(np.full(n, 7.0)).reason().startswith("constant 7")
    binary = np.zeros(n)
    binary[::97] = 1
    q = assess(binary)
    assert q.status == quality.INELIGIBLE and q.reason().startswith("two-valued (0/1)")
    flat = np.zeros(n)
    flat[:20] = [1, 2] * 10
    assert assess(flat).reason().startswith("near-flat")


def test_a_stable_series_the_baseline_predicts_is_not_forecast():
    # A repeating daily schedule of 1,440 different values: varied, but yesterday is exact.
    y = np.tile(np.arange(DAY, dtype=float), 5)
    q = assess(y)
    assert q.status == quality.INELIGIBLE and "baseline exact on 100.0%" in q.reason()
    assert q.stats["baselineExactShare"] == 1.0


def test_data_faults():
    y = daily()
    y[100] = -3
    q = assess(y, faults={"duplicates": 2, "nonFinite": 1, "withoutValue": 0})
    assert q.status == quality.INELIGIBLE
    assert "2 duplicate documents" in q.reason() and "1 non-finite" in q.reason() and "1 values below 0" in q.reason()
    # A quantity that may be negative (clip_min None) is not a fault.
    assert assess(daily() - 100, clip_min=None).status == quality.ELIGIBLE


def test_waiting_for_data_is_observe_not_a_rejection():
    y = daily()
    short = y[:4 * DAY]
    assert assess(short).status == quality.OBSERVE
    holey = y.copy()
    holey[-500:-400] = np.nan  # a 100-bin gap in the last two days
    q = assess(holey)
    assert q.status == quality.OBSERVE and "a gap of 100 bins" in q.reason()
    stale = y.copy()
    stale[-30:] = np.nan
    assert "no data for the last 30 bins" in assess(stale).reason()
    sparse = y.copy()
    sparse[: int(0.2 * len(y))] = np.nan
    assert "of the bins known" in assess(sparse).reason()
    # Single-bin gaps, as the UPF usage series has, are fine.
    gappy = y.copy()
    gappy[::15] = np.nan
    assert assess(gappy).status == quality.ELIGIBLE


def test_doc_faults():
    s = {"nfType": "AMF", "nfInstanceId": "a"}
    docs = [{"start": START, "subject": s, "values": {"v": 1.0}},
            {"start": START, "subject": dict(reversed(list(s.items()))), "values": {"v": 2.0}},  # same subject
            {"start": START, "subject": {"nfType": "AMF", "nfInstanceId": "b"}, "values": {"v": float("inf")}},
            {"start": START, "subject": s, "values": {}}]
    assert quality.doc_faults(docs, "v") == {"duplicates": 2, "nonFinite": 1, "withoutValue": 1}


def test_horizon_training_records_ineligible_but_not_waiting(tmp_path):
    reg = registry.Registry(str(tmp_path))
    t = data.Target("NF_LOAD/AUSF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AUSF"}, "load_mean", 0.0, 100.0)
    y = np.zeros(5 * DAY)
    assert train.train_target_horizon(y, START, START + dt.timedelta(minutes=len(y)), t, reg, qual=assess(y)) is None
    rej = json.loads((tmp_path / "index.json").read_text())["keys"][t.key]["lastRejected"]
    assert rej["reason"].startswith("ineligible: constant zero") and rej["quality"] == "ineligible"
    reg2 = registry.Registry(str(tmp_path / "w"))
    short = daily()[:4 * DAY]
    assert train.train_target_horizon(short, START, START + dt.timedelta(minutes=len(short)), t, reg2,
                                      qual=assess(short)) is None
    assert not (tmp_path / "w" / "index.json").exists()  # observe: nothing recorded


def test_served_seconds_and_ordered_residuals():
    assert train.served_seconds(15) == 13 * 60 and train.served_seconds(1440) == 86400
    r, n = train.ordered([{"maxHorizonSteps": 5, "q10": 0.5, "q90": 2.0}, {"maxHorizonSteps": 15, "q10": -1, "q90": 1}])
    assert n == 1 and r[0]["q10"] == 0.0 and r[0]["q90"] == 2.0 and r[1] == {"maxHorizonSteps": 15, "q10": -1, "q90": 1}


# --- rolling ------------------------------------------------------------------------------------

def test_go_baseline_rule():
    m = 10
    y = np.arange(40, dtype=float)
    y[25] = np.nan
    # Target 35 from origin 30: y[25] unknown, so the value two seasons back, y[15].
    assert rolling.go_baseline(y, 30, 35, m) == (15.0, True)
    # Target 31 from origin 30: y[21] is known.
    assert rolling.go_baseline(y, 30, 31, m) == (21.0, True)
    # No seasonal value: the mean of the last `recent` known bins before the origin.
    v, seasonal = rolling.go_baseline(y, 5, 8, m, recent=3)
    assert not seasonal and v == np.mean([2.0, 3.0, 4.0])


def test_rolling_uses_only_the_past():
    y = daily(days=4)
    r = rolling.backtest(y, START, every=60, max_h=60)
    # Changing everything at and after an origin leaves that origin's forecasts unchanged.
    o = int(r["o"][len(r["o"]) // 2])
    y2 = y.copy()
    y2[o:] += 50
    r2 = rolling.backtest(y2, START, every=60, max_h=60)
    a, b = r["o"] == o, r2["o"] == o
    assert np.array_equal(r["f"][a], r2["f"][b]) and np.array_equal(r["gb"][a], r2["gb"][b])
    assert np.array_equal(r["sn"][a], r2["sn"][b])
    rolling.intervals(r)
    rolling.intervals(r2)
    assert np.array_equal(r["q10"][a], r2["q10"][b], equal_nan=True)
    assert rolling.rolling_horizon(r)[o] == rolling.rolling_horizon(r2)[o]


def test_rolling_summary_on_a_daily_series():
    y = daily(days=4)
    s = rolling.evaluate_target(y, START, clip=(0.0, None), every=30, max_h=60)
    hw, sn = s["holt-winters"], s["seasonal-naive"]
    # Holt-Winters beats the seasonal-naive baseline on a smooth daily series with noise.
    assert hw["5"]["mase"] < 1 and sn["5"]["mase"] == 1.0
    lo, hi = hw["5"]["maseCI90"]
    assert lo <= hw["5"]["mase"] <= hi
    # Gaussian noise, quantiles of the past day: the coverage is near the nominal 80 %.
    assert 0.65 < hw["15"]["coverage80"] < 0.95 and hw["15"]["width"] > 0
    assert s["targets"]["missingShare"] == 0 and s["rollingHorizon"]["origins"] > 0


def test_strategies_a_and_b():
    m = 1440
    # Hand-built points: one origin, horizon H 15 (served 13), 60-bin period.
    h = np.arange(1, 61, dtype=float)
    r = {"m": m, "o": np.zeros(60), "h": h, "v": np.full(60, 10.0), "f": np.full(60, 10.0), "gb": np.full(60, 13.0),
         "missing": {0: (0, 60)}}
    s = rolling.strategies(r, {0: 15}, margin=2, windows=(10, 60))
    assert s["10"]["maeA"] == 0 and s["10"]["modelServedA"] == 1
    # 60 bins: A answers with the baseline (error 3), B mixes 13 model bins in.
    assert s["60"]["maeA"] == 3 and math.isclose(s["60"]["maeB"], 3 * 47 / 60) and s["60"]["boundaryStep"] == 3


# --- validate -----------------------------------------------------------------------------------

def test_validation_report_quality_horizon_rolling_candidates():
    from nwdaf_mtlf import validate
    y = daily(days=5, noise=1.0)
    now = START + dt.timedelta(minutes=len(y) + 2)
    load = [{"start": START + dt.timedelta(minutes=i), "subject": {"nfType": "AMF"},
             "values": {"load_mean": 0.0, "load_max": 0.0}} for i in range(len(y))]
    cpu = [{"start": START + dt.timedelta(minutes=i), "subject": {"nfType": "AMF"},
            "values": {"cpu_cores_mean": float(v) / 1000}} for i, v in enumerate(y)]
    sess = [{"start": START + dt.timedelta(minutes=i), "subject": {"snssai": "1-010203"},
             "values": {"sessions_mean": float(v)}} for i, v in enumerate(y)]
    by = {"nf_load": load, "nf_resource": cpu, "slice_sessions": sess}

    class Coll:
        def distinct(self, field, q):
            docs = by.get(q["series"], [])
            k = field.split(".", 1)[1]
            return sorted({d["subject"][k] for d in docs if k in d["subject"]})

        def find(self, q, proj):
            lo, hi = q["start"]["$gte"], q["start"]["$lt"]
            return [d for d in by.get(q["series"], []) if lo <= d["start"] < hi]
    r = validate.report({data.COLLECTION: Coll()}, None, now=now, with_rolling=True, with_candidates=True)
    rows = {t["key"]: t for t in r["targets"]}
    z = rows["NF_LOAD/AMF/load_mean"]
    assert z["quality"]["status"] == "ineligible" and z["quality"]["reasons"][0].startswith("constant zero")
    assert z["horizonLimited"]["wouldPromote"] is False and "rolling" not in z
    s = rows["NSI_LOAD_LEVEL/1-010203/sessions_mean"]
    assert s["quality"]["status"] == "eligible" and s["horizonLimited"]["servedHorizonSteps"] == 1440
    assert s["horizonLimited"]["wouldPromote"] is True
    roll = s["rolling"]
    assert roll["holt-winters"]["5"]["mase"] < 1 and roll["targets"]["missingShare"] == 0
    c = rows["CANDIDATE/nf_resource/AMF/cpu_cores_mean"]
    assert c["candidate"] and c["quality"]["status"] == "eligible" and "rolling" in c
    assert c["unit"] == "cores" and "not NF_LOAD" in c["semantics"] and c["use"].startswith("validation only")
    assert "unit" not in s  # production targets carry no candidate label
    json.dumps(r, allow_nan=False)  # strict JSON: no NaN or Infinity


def test_persistence_reference():
    y = daily(days=4)
    r = rolling.backtest(y, START, every=60, max_h=5)
    o = int(r["o"][0])
    assert np.all(r["pe"][r["o"] == o] == y[o - 1])
    s = rolling.summarise(dict(r, q10=np.full(len(r["o"]), np.nan), q90=np.full(len(r["o"]), np.nan),
                               bucket=np.array([rolling.bucket_of(int(x)) for x in r["h"]])))
    assert "mase" in s["persistence"]["5"] and "coverage80" not in s["persistence"]["5"]


def test_origins_cover_every_phase_and_are_counted():
    from nwdaf_mtlf import evaluate, horizon
    y = daily(days=4)
    ev, _ = evaluate.evaluate(y, START, 60, DAY, DAY, origin_every=train.HL_ORIGIN_EVERY, clip_min=0.0)
    # 13-bin origins over a day: every minute of a 15-minute cycle is an origin's phase.
    assert len({o % 15 for o in range(0, DAY, train.HL_ORIGIN_EVERY)}) == 15
    assert len({o % 15 for o in range(0, DAY, 60)}) == 1
    assert ev.bucket_origins[5] == len(range(0, DAY, train.HL_ORIGIN_EVERY))
    assert min(ev.bucket_origins.values()) >= train.HL_MIN_ORIGINS
    # A bucket with fewer origins than the minimum is not evidence, whatever its MASE.
    full = horizon.select(ev, train.HL_MIN_ORIGINS)
    assert full == 1440
    ev.bucket_origins = {**ev.bucket_origins, 15: train.HL_MIN_ORIGINS - 1}
    assert horizon.select(ev, train.HL_MIN_ORIGINS) == 5


def test_rolling_origins_cover_every_phase_of_a_15_minute_cycle():
    y = daily(days=4)
    r = rolling.backtest(y, START, max_h=5)
    phases = {(int(START.timestamp()) // 60 + int(o)) % 15 for o in np.unique(r["o"])}
    assert phases == set(range(15)) and r["every"] == 13


def test_interval_score_penalises_width_and_misses():
    v = np.array([5.0, 5.0, 5.0])
    # Inside: the width only. Below by 1: width + 10. A wider interval covering it scores worse
    # than a narrow one that covers it too.
    assert list(rolling.interval_score(v, np.array([4.0, 6.0, 0.0]), np.array([6.0, 8.0, 10.0]))) == [2.0, 12.0, 10.0]


def test_mean_reference_on_white_noise():
    # Noise around a level: the trailing mean beats the seasonal-naive baseline by about 1/sqrt(2),
    # so a model's MASE near 0.7 there shows no more than the level.
    rng = np.random.default_rng(3)
    y = 5 + rng.normal(0, 1, 4 * DAY)
    r = rolling.backtest(y, START, max_h=15)
    o = int(r["o"][0])
    assert math.isclose(r["md"][r["o"] == o][0], float(np.mean(y[o - DAY:o])))
    s = rolling.summarise(dict(r, q10=np.full(len(r["o"]), np.nan), q90=np.full(len(r["o"]), np.nan),
                               bucket=np.array([rolling.bucket_of(int(x)) for x in r["h"]])))
    assert 0.65 < s["mean-1d"]["15"]["mase"] < 0.78


def test_forward_test_selects_on_the_past_only():
    y = daily(days=4)
    d = 3 * DAY
    a = rolling.forward(y, START, d, max_h=15)
    # The forecasts after the decision do not depend on anything at or after it being used to
    # select the parameters: changing the data before the decision changes them, changing a
    # value after an origin does not change that origin's forecasts.
    r1 = rolling.backtest(y, START, min_train=d, refit_every=10 ** 9, max_h=15)
    y2 = y.copy()
    y2[d + 100:] += 40
    r2 = rolling.backtest(y2, START, min_train=d, refit_every=10 ** 9, max_h=15)
    first = r1["o"] == r1["o"].min()
    assert np.array_equal(r1["f"][first], r2["f"][r2["o"] == r2["o"].min()])
    assert a["decision"] == (START + dt.timedelta(days=3)).isoformat() and a["holt-winters"]["5"]["origins"] > 0


def test_windows_are_disjoint():
    y = daily(days=4)
    r = rolling.backtest(y, START, max_h=15)
    rolling.intervals(r)
    mid = int(np.median(r["o"]))
    w = rolling.windows(r, [int(r["o"].min()), mid, int(r["o"].max()) + 1])
    assert len(w) == 2 and w[0]["targets"]["origins"] + w[1]["targets"]["origins"] == len(np.unique(r["o"]))


def test_peaks():
    y = daily(days=4)
    r = rolling.backtest(y, START, max_h=60)
    rolling.intervals(r)
    p = rolling.peaks(r, window=60)
    # Every scored origin has the full window; the seasonal-naive ratio is 1 by definition.
    assert p["origins"] > 0 and p["seasonal-naive"]["peakMaeRatio"] == 1.0
    assert 0 <= p["holt-winters"]["within5pct"] <= 1 and 0 <= p["peakUnderHwUpper"] <= 1
    # The trailing mean is flat: it misses the daily peak far more than a seasonal method.
    assert p["mean-1d"]["peakMae"] > p["holt-winters"]["peakMae"]
