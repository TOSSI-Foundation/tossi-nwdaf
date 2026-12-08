# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Backtest, promotion gate and residual quantiles of a Holt-Winters model.

The model is fitted on the history before the holdout; from forecast origins every
origin_every bins in the holdout it forecasts up to max_h bins ahead without updates (as the
AnLF does between models), and its errors are compared with those of the seasonal-naive
baseline on the same points (MASE < 1: better than the baseline). The 10 % and 90 % error
quantiles per horizon bucket become the artefact's residuals, which give the AnLF its intervals.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import math

import numpy as np

from . import hw

BUCKETS = (5, 15, 60, 360, 1440)  # horizons in bins (1 bin = 1 minute)


@dataclasses.dataclass
class Evaluation:
    mase: float  # model MAE / seasonal-naive MAE, horizons up to 60 bins
    mae: float
    naive_mae: float
    coverage80: float  # share of holdout values inside [q10, q90] (in-sample of the holdout)
    points: int
    residuals: list  # [{"maxHorizonSteps", "q10", "q90"}]
    # MASE over every horizon the AnLF serves (up to max_h), and per horizon bucket.
    mase_all: float = math.nan
    mase_buckets: dict = dataclasses.field(default_factory=dict)
    # Per horizon bucket b: [sum of the served model's absolute errors, sum of the seasonal-naive
    # baseline's, points] over the points where both are known (the terms of mase_buckets), for
    # MASE over several buckets (horizon-limited serving, horizon.py).
    bucket_sums: dict = dataclasses.field(default_factory=dict)
    # Per horizon bucket: the signed errors (value - unclipped forecast) and the (value, unclipped
    # forecast) pairs, for interval quantiles and their coverage (Holt-Winters only).
    errors: dict = dataclasses.field(default_factory=dict)
    pairs: dict = dataclasses.field(default_factory=dict)
    # Per horizon bucket: [values inside the served interval, values] (quantile models only).
    bucket_inside: dict = dataclasses.field(default_factory=dict)
    # Per horizon bucket: the number of forecast origins with points in it (the unit of evidence:
    # the points of one origin are strongly correlated).
    bucket_origins: dict = dataclasses.field(default_factory=dict)

    def passes(self, min_points: int = 200) -> bool:
        """Better than the seasonal-naive baseline both at short horizons and over all served
        horizons."""
        return (self.points >= min_points and math.isfinite(self.mase) and self.mase < 1.0
                and math.isfinite(self.mase_all) and self.mase_all < 1.0)


def clip(v, lo=None, hi=None):
    """As the AnLF serves a forecast: clipped to the target's range (analytics/forecast clip)."""
    return np.clip(v, -np.inf if lo is None else lo, np.inf if hi is None else hi)


def _mase(model_abs, naive_abs) -> float:
    if not model_abs:
        return math.nan
    mae, nmae = float(np.mean(model_abs)), float(np.mean(naive_abs))
    if nmae == 0:
        # The baseline is exact on these points (a flat series): no model can be shown better,
        # and 0/0 is no evidence. Undefined, so the gate (finite MASE < 1) refuses.
        return math.nan if mae == 0 else math.inf
    return mae / nmae


def evaluate(y: np.ndarray, start: dt.datetime, step: int, m: int, holdout: int,
             origin_every: int = 60, max_h: int = 1440, params=None, clip_min=None,
             clip_max=None) -> tuple[Evaluation, tuple]:
    """y: the whole history; the last holdout bins are held out. Returns the evaluation and the
    parameters fitted on the training part. With params, those parameters are evaluated instead
    of fitted ones (the active model's, to compare it with a candidate on the same data). The
    forecasts are scored as the AnLF serves them: clipped to [clip_min, clip_max], the interval
    being the clipped forecast-plus-residual-quantile (the quantiles are of the unclipped errors)."""
    if len(y) < 2 * m + holdout + 1:
        raise ValueError("not enough history for the backtest")
    train = y[:-holdout]
    if params is None:
        params, state, _ = hw.fit(train, start, step, m)
    else:
        params = tuple(params)
        state, _, _ = hw.run(params, hw.initial_state(train, start, step, m), train, start, step, m)
    t_train_end = int(state.time.timestamp())
    errs = {b: [] for b in BUCKETS}
    pairs = {b: [] for b in BUCKETS}  # (value, unclipped forecast), for the served coverage
    model_abs, naive_abs = [], []
    all_model, all_naive = [], []
    b_model = {b: [] for b in BUCKETS}
    b_naive = {b: [] for b in BUCKETS}
    b_origins = {b: set() for b in BUCKETS}
    for o in range(0, holdout, origin_every):
        # State at the origin: filter the holdout bins before it.
        if o:
            st, _, _ = hw.run(params, state, y[len(train):len(train) + o],
                              state.time, step, m)
        else:
            st = state
        horizon = min(max_h, holdout - o)
        idx = np.arange(len(train) + o, len(train) + o + horizon)
        targets = [t_train_end + (o + k) * step for k in range(horizon)]
        f = hw.forecast(params, st, targets, step, m)
        for k, i in enumerate(idx):
            v = y[i]
            if math.isnan(v):
                continue
            e = v - f[k]
            served = float(clip(f[k], clip_min, clip_max))
            h = k + 1
            for b in BUCKETS:
                if h <= b:
                    errs[b].append(e)
                    pairs[b].append((v, f[k]))
                    break
            # The seasonal-naive forecast of bin i is y[i - m], known at the origin for h <= m.
            if h <= m and i - m >= 0 and not math.isnan(y[i - m]):
                se = abs(v - served)
                all_model.append(se)
                all_naive.append(abs(v - y[i - m]))
                bb = next(b for b in BUCKETS if h <= b)
                b_model[bb].append(se)
                b_naive[bb].append(abs(v - y[i - m]))
                b_origins[bb].add(o)
                if h <= 60:
                    model_abs.append(se)
                    naive_abs.append(abs(v - y[i - m]))
    residuals = residual_quantiles(errs)
    all_e = np.concatenate([np.asarray(v) for v in errs.values() if v]) if any(errs.values()) else np.asarray([])
    inside = 0
    for b in BUCKETS:
        r = next((x for x in residuals if x["maxHorizonSteps"] >= b), None)
        if r is None:
            continue
        if not pairs[b]:
            continue
        v, f = np.asarray(pairs[b]).T
        lo, hi = clip(f + r["q10"], clip_min, clip_max), clip(f + r["q90"], clip_min, clip_max)
        inside += int(np.sum((v >= lo) & (v <= hi)))
    mae = float(np.mean(model_abs)) if model_abs else math.nan
    nmae = float(np.mean(naive_abs)) if naive_abs else math.nan
    mase = _mase(model_abs, naive_abs)
    ev = Evaluation(mase=mase, mae=mae, naive_mae=nmae,
                    coverage80=(inside / len(all_e)) if len(all_e) else math.nan,
                    points=len(model_abs), residuals=residuals, mase_all=_mase(all_model, all_naive),
                    mase_buckets={b: _mase(b_model[b], b_naive[b]) for b in BUCKETS if b_model[b]},
                    bucket_sums=_sums(b_model, b_naive), errors={b: list(v) for b, v in errs.items() if v},
                    pairs={b: list(v) for b, v in pairs.items() if v},
                    bucket_origins={b: len(v) for b, v in b_origins.items() if v})
    return ev, params


def _sums(b_model: dict, b_naive: dict) -> dict:
    return {b: [float(np.sum(b_model[b])), float(np.sum(b_naive[b])), len(b_model[b])] for b in BUCKETS if b_model[b]}


def residual_quantiles(errors: dict, upto: int | None = None) -> list:
    """The 10 % and 90 % error quantiles per horizon bucket (at least 20 errors), as the artefact
    stores them (Artefact.Residuals in analytics/forecast)."""
    out = []
    for b in BUCKETS:
        if upto is not None and b > upto:
            break
        e = np.asarray(errors.get(b, []), dtype=float)
        if len(e) >= 20:
            out.append({"maxHorizonSteps": b, "q10": float(np.quantile(e, 0.1)), "q90": float(np.quantile(e, 0.9))})
    return out


def coverage(ev: Evaluation, residuals: list, upto: int, clip_min=None, clip_max=None) -> tuple[float, int]:
    """Share of ev's values at horizons up to upto inside the interval the AnLF would serve with
    these residuals (forecast + q10 .. forecast + q90, clipped): the bucket's own quantiles, or, as
    the Go evaluator does, the last ones when no bucket reaches that far. (coverage, values)."""
    if not residuals:
        return math.nan, 0
    inside = n = 0
    for b in BUCKETS:
        if b > upto:
            break
        if not ev.pairs.get(b):
            continue
        r = next((x for x in residuals if x["maxHorizonSteps"] >= b), residuals[-1])
        v, f = np.asarray(ev.pairs[b], dtype=float).T
        lo, hi = clip(f + r["q10"], clip_min, clip_max), clip(f + r["q90"], clip_min, clip_max)
        inside += int(np.sum((v >= lo) & (v <= hi)))
        n += len(v)
    return (inside / n if n else math.nan), n
