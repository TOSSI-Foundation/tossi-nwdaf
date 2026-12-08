# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Horizon-limited serving (nwdaf_mtlf/horizon.py, train.train_target_horizon). Synthetic series
only: a daily schedule of two-hour blocks plus an autocorrelated deviation, the shape of a slice
series with scheduled traffic blocks (Holt-Winters much better than the seasonal-naive baseline
at minutes ahead, worse at hours ahead)."""
import datetime as dt
import json
import math

import numpy as np
import pytest

from nwdaf_mtlf import data, evaluate, horizon, registry, train


@pytest.fixture(autouse=True)
def _auto_promote(monkeypatch):
    """These tests exercise the promotion mechanism itself, so they run with automatic promotion
    on; its default (off) is tested in tests/test_lifecycle.py."""
    monkeypatch.setattr(train, "AUTO_PROMOTE", True)
    # The served-horizon mechanism itself (horizon-limited serving stays disabled): without the
    # strict gate, which every path passes (tests/test_lifecycle.py).
    monkeypatch.setattr(train, "STRICT_GATE", False)

START = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)
KEY = "NSI_LOAD_LEVEL/1-010203/sessions_mean"


def target():
    return data.Target(KEY, "NSI_LOAD_LEVEL", "slice_sessions", {"snssai": "1-010203"}, "sessions_mean")


def blocks(days=5, seed=1, kind="ar"):
    rng = np.random.default_rng(seed)
    n = days * 1440
    m = np.arange(n) % 1440
    base = np.where((m // 120) % 2 == 0, 30.0, 10.0)
    if kind == "ar":
        e = np.zeros(n)
        for k in range(1, n):
            e[k] = 0.97 * e[k - 1] + rng.normal(0, 1.5)
        return base + e
    # The level of each block jitters from day to day.
    return base + rng.normal(0, 4, (days, 12)).repeat(120, axis=1).reshape(-1) + rng.normal(0, 0.5, n)


def end_of(y, start=START):
    return start + dt.timedelta(minutes=len(y))


def test_serves_the_horizon_where_it_beat_the_baseline(tmp_path):
    y = blocks()
    t = target()
    # The full-horizon gate refuses it: worse than the baseline at hours ahead.
    assert train.train_target(y, START, end_of(y), t, registry.Registry(str(tmp_path / "full"))) is None
    reg = registry.Registry(str(tmp_path / "hl"))
    e = train.train_target(y, START, end_of(y), t, reg, horizon_limited=True)
    assert e is not None and e["evaluation"] == "horizon-limited" and e["servedHorizonSteps"] == 15
    assert e["confirmationMase"] < 1 and e["confirmationPoints"] >= 200 and e["servedMase"] < 1
    # Origins every 13 bins, at least the minimum in every served bucket on both days.
    assert e["originEvery"] == train.HL_ORIGIN_EVERY
    assert all(e[k][b] >= train.HL_MIN_ORIGINS for k in ("selectionOrigins", "confirmationOrigins") for b in ("5", "15"))
    assert e["selectedOnTo"] == (end_of(y) - dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert e["coverage80Kind"].startswith("out-of-sample") and 0 < e["coverage80"] <= 1
    # The coverage is that of the selection day's quantiles on the holdout day, not of the holdout
    # day's own quantiles (in sample, about 0.8 by construction).
    every = train.HL_ORIGIN_EVERY
    ev_sel, _ = evaluate.evaluate(y[:-1440], START, 60, 1440, 1440, origin_every=every, clip_min=0.0)
    ev, _ = evaluate.evaluate(y, START, 60, 1440, 1440, origin_every=every, clip_min=0.0)
    oos, n = evaluate.coverage(ev, evaluate.residual_quantiles(ev_sel.errors, 15), 15, 0.0)
    ins, _ = evaluate.coverage(ev, evaluate.residual_quantiles(ev.errors, 15), 15, 0.0)
    assert e["coverage80"] == oos and e["coverage80Points"] == n and oos != ins
    a = json.loads(reg.artefact(e["sha256"]))
    # The schema is unchanged: the horizon is the existing field the AnLF honours.
    assert a["schema"] == 1 and a["maxHorizonSeconds"] == (15 - train.SERVE_MARGIN) * 60
    assert a["residuals"] and all(r["maxHorizonSteps"] <= 15 and r["q10"] <= r["q90"] for r in a["residuals"])
    assert reg.active()[KEY]["servedHorizonSteps"] == 15


def test_selection_never_reads_the_holdout_day(tmp_path):
    y = blocks()
    # The holdout day replaced by an exact copy of the day before: the baseline is exact on it.
    y2 = y.copy()
    y2[-1440:] = y2[-2880:-1440]
    reg = registry.Registry(str(tmp_path))
    assert train.train_target(y2, START, end_of(y2), target(), reg, horizon_limited=True) is None
    rej = json.loads((tmp_path / "index.json").read_text())["keys"][KEY]["lastRejected"]
    # The horizon chosen and the selection day's scores are those of the untouched series ...
    e = train.train_target(y, START, end_of(y), target(), registry.Registry(str(tmp_path / "x")), horizon_limited=True)
    assert rej["servedHorizonSteps"] == e["servedHorizonSteps"] == 15
    assert rej["selectionMaseBuckets"] == e["selectionMaseBuckets"]
    # ... and the holdout alone decides: not confirmed.
    assert rej["reason"].startswith("not confirmed on the holdout day up to 15 bins")


def test_a_failed_confirmation_is_not_cut_shorter(tmp_path):
    y = blocks(seed=2, kind="jitter")
    reg = registry.Registry(str(tmp_path))
    assert train.train_target(y, START, end_of(y), target(), reg, horizon_limited=True) is None
    rej = json.loads((tmp_path / "index.json").read_text())["keys"][KEY]["lastRejected"]
    assert rej["servedHorizonSteps"] == 360 and rej["reason"].startswith("not confirmed on the holdout day up to 360")
    assert reg.active() == {}


def test_flat_series_is_not_evaluable(tmp_path):
    y = np.zeros(5 * 1440)
    reg = registry.Registry(str(tmp_path))
    assert train.train_target(y, START, end_of(y), target(), reg, horizon_limited=True) is None
    rej = json.loads((tmp_path / "index.json").read_text())["keys"][KEY]["lastRejected"]
    assert rej["reason"] == "not evaluable: the seasonal-naive baseline is exact on the selection day"


def test_needs_a_selection_and_a_holdout_day(tmp_path):
    y = blocks(days=4)
    end = end_of(y)
    reg = registry.Registry(str(tmp_path))
    assert train.train_target(y, START, end, target(), reg, horizon_limited=True) is None
    assert train.ready_at(y, end) is None  # enough for the full-horizon gate
    assert train.ready_at(y, end, horizon_limited=True) == end + dt.timedelta(minutes=1 + 3)
    assert train.HL_MIN_BINS == 4 * 1440 + 1


def test_a_model_better_at_every_horizon_serves_the_day(tmp_path):
    rng = np.random.default_rng(1)
    i = np.arange(5 * 1440)
    y = 30 - 20 * np.cos(2 * np.pi * ((i % 1440) / 60) / 24) + rng.normal(0, 1.0, len(i))
    reg = registry.Registry(str(tmp_path))
    e = train.train_target(y, START, end_of(y), target(), reg, horizon_limited=True)
    assert e is not None and e["servedHorizonSteps"] == 1440
    assert json.loads(reg.artefact(e["sha256"]))["maxHorizonSeconds"] == 86400


def test_active_model_compared_and_retired_by_its_served_horizon(tmp_path):
    y6 = blocks(days=6)
    reg = registry.Registry(str(tmp_path))
    first = train.train_target(y6[:5 * 1440], START, end_of(y6[:5 * 1440]), target(), reg, horizon_limited=True)
    assert first is not None and first["servedHorizonSteps"] == 15
    # A day later: the active model is backtested on the new holdout up to its own horizon and
    # compared with the candidate by the served MASE.
    second = train.train_target(y6, START, end_of(y6), target(), reg, horizon_limited=True)
    idx = json.loads((tmp_path / "index.json").read_text())["keys"][KEY]
    rec = second if second is not None else idx["lastRejected"]
    assert rec["activeServedHorizonSteps"] == 15 and math.isfinite(rec["activeServedMase"])
    # A last day the baseline predicts exactly: the active model no longer beats it up to its
    # horizon and is retired; nothing replaces it.
    y7 = np.concatenate([y6, y6[-1440:]])
    active_h = reg.active()[KEY]["servedHorizonSteps"]  # the first model, or the second if it won
    assert train.train_target(y7, START, end_of(y7), target(), reg, horizon_limited=True) is None
    idx = json.loads((tmp_path / "index.json").read_text())["keys"][KEY]
    assert "active" not in idx and idx["lastRetired"]["servedHorizonSteps"] == active_h


# --- horizon.py on evaluations ----------------------------------------------------------------

def ev_of(sums):
    return evaluate.Evaluation(mase=math.nan, mae=math.nan, naive_mae=math.nan, coverage80=math.nan, points=0,
                               residuals=[], bucket_sums=sums)


def test_select_needs_every_bucket_on_its_own():
    # Cumulative MASE up to 360 is (1 + 3 + 6 + 110) / (5 + 6 + 10 + 100) < 1, but the 360 bucket
    # alone is 1.1: the model is served up to 60 bins only.
    ev = ev_of({5: [1, 5, 50], 15: [3, 6, 100], 60: [6, 10, 400], 360: [110, 100, 5000], 1440: [10, 100, 9000]})
    assert horizon.cumulative_mase(ev, 360)[0] < 1
    assert horizon.select(ev) == 60
    ok, m, n = horizon.confirm(ev, 60)
    assert ok and n == 550 and math.isclose(m, 10 / 21)
    assert not horizon.confirm(ev, 360)[0]
    assert not horizon.confirm(ev, 15)[0]  # 150 points < 200
    # Served: the model's errors up to 60 bins, the baseline's beyond.
    assert math.isclose(horizon.served_mase(ev, 60), (10 + 100 + 100) / 221)


def test_select_none_and_flat():
    assert horizon.select(ev_of({5: [6, 5, 50], 15: [1, 5, 100]})) is None
    assert horizon.select(ev_of({5: [0, 0, 50]})) is None  # exact baseline: no evidence
    assert horizon.select(ev_of({})) is None


def test_served_mase_over_the_day_is_the_all_horizon_mase():
    ev, _ = evaluate.evaluate(blocks(days=4), START, 60, 1440, 1440, clip_min=0.0)
    assert math.isclose(horizon.served_mase(ev, 1440), ev.mase_all, rel_tol=1e-12)
    # The coverage helper agrees with the evaluation's own when every bucket has its quantiles.
    assert math.isclose(evaluate.coverage(ev, ev.residuals, 1440, 0.0)[0], ev.coverage80, rel_tol=1e-12)


def test_coverage_uses_the_last_quantiles_beyond_them_as_go_does():
    ev = ev_of({})
    ev.pairs = {5: [(10.0, 10.0)], 15: [(10.0, 13.0)]}
    res = [{"maxHorizonSteps": 5, "q10": -1.0, "q90": 1.0}]
    # Horizon 15 has no quantiles of its own: the 5-bin ones apply (10 is outside 13 +- 1).
    assert evaluate.coverage(ev, res, 15) == (0.5, 2)
