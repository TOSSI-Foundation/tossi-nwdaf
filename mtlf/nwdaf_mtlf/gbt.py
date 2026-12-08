# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Gradient-boosted quantile trees, in numpy, saved as plain data.

One ensemble per quantile (0.1, 0.5, 0.9), each fitted to the pinball loss: every round fits a
regression tree (depth DEPTH, at least MIN_LEAF samples a leaf) to the loss's negative gradient
(q - 1[y < F]) by squared error, then sets each leaf to the q-quantile of the residuals y - F of
its samples (as gradient boosting with the quantile loss does), and adds it scaled by RATE.
Prediction: init + RATE * sum of the leaves reached.

Features of a target bin t forecast from an origin o (the index of the first unknown bin: the
history is y[:o]; t = o is horizon 1, h = t - o + 1 <= SEASON so that the one-day lag is known):

  0 minuteOfDay      (t / step) mod SEASON
  1 lag1d            y[t - SEASON]
  2 lag2d            y[t - 2 SEASON]; missing: lag1d
  3 lag1dWindowMean  mean of the known y[t - SEASON - W .. t - SEASON + W] before o; none: lag1d
  4 levelDelta       mean(y[o - L .. o)) - mean(y[o - L - SEASON .. o - SEASON)); missing: 0
  5 horizonSteps     h

A target whose lag1d is missing cannot be predicted (the AnLF answers with its baseline). The
artefact (schema 2, algorithm "gbt-quantile") holds the trees as arrays; the Go evaluator
(analytics/forecast/gbt.go) reproduces the predictions (mtlf/tools/golden_gbt.py).
"""

from __future__ import annotations

import math

import numpy as np

ALGORITHM = "gbt-quantile"
FEATURES = ("minuteOfDay", "lag1d", "lag2d", "lag1dWindowMean", "levelDelta", "horizonSteps")
QUANTILES = (0.1, 0.5, 0.9)
SEASON = 1440
WINDOW = 15  # half-width of the lag-1d window, bins
LEVEL = 60  # bins of the level delta
HORIZONS = (1, 5, 15, 30, 60, 120, 240, 360, 720, 1080, 1440)  # training horizons, bins
ORIGIN_EVERY = 30
ROUNDS, RATE, DEPTH, MIN_LEAF = 150, 0.05, 3, 30


def _mean_known(v: np.ndarray) -> float:
    """Mean of the known values, summed left to right as the Go evaluator does (np.mean sums
    pairwise, which differs in the last bits and could put a feature on the other side of a
    split threshold)."""
    s, n = 0.0, 0
    for x in v.tolist():
        if not math.isnan(x):
            s += x
            n += 1
    return s / n if n else math.nan


def features(y: np.ndarray, phase0: int, o: int, t: int) -> list[float] | None:
    """Features of bin index t from origin o (indices into y, y[i] the bin of phase (phase0 + i)
    mod SEASON); None when lag1d is missing or the target is out of reach."""
    h = t - o + 1
    if h < 1 or h > SEASON or t - SEASON < 0:
        return None
    lag1 = y[t - SEASON]
    if math.isnan(lag1):
        return None
    lag2 = y[t - 2 * SEASON] if t - 2 * SEASON >= 0 else math.nan
    if math.isnan(lag2):
        lag2 = lag1
    lo, hi = max(0, t - SEASON - WINDOW), min(o, t - SEASON + WINDOW + 1)
    win = _mean_known(y[lo:hi])
    if math.isnan(win):
        win = lag1
    delta = math.nan
    if o - LEVEL - SEASON >= 0:
        delta = _mean_known(y[o - LEVEL:o]) - _mean_known(y[o - LEVEL - SEASON:o - SEASON])
    if math.isnan(delta):
        delta = 0.0
    return [float((phase0 + t) % SEASON), float(lag1), float(lag2), float(win), float(delta), float(h)]


def samples(y: np.ndarray, phase0: int, end: int, horizons=HORIZONS, every=ORIGIN_EVERY):
    """Training samples from origins every `every` bins whose targets lie before end."""
    X, Y = [], []
    for o in range(SEASON + LEVEL, end, every):
        for h in horizons:
            t = o + h - 1
            if t >= end or math.isnan(y[t]):
                continue
            f = features(y, phase0, o, t)
            if f is not None:
                X.append(f)
                Y.append(y[t])
    return np.asarray(X, dtype=float).reshape(-1, len(FEATURES)), np.asarray(Y, dtype=float)


def _fit_tree(X: np.ndarray, g: np.ndarray, depth: int, min_leaf: int):
    """A regression tree on g by squared error; nodes as parallel lists, leaves with the indices
    of their samples (for the quantile leaf values)."""
    feat, thr, left, right, members = [], [], [], [], []

    def node(idx: np.ndarray, d: int) -> int:
        i = len(feat)
        feat.append(-1)
        thr.append(0.0)
        left.append(-1)
        right.append(-1)
        members.append(idx)
        if d >= depth or len(idx) < 2 * min_leaf:
            return i
        gi = g[idx]
        total, n = gi.sum(), len(idx)
        best = (0.0, -1, 0.0)  # (gain, feature, threshold)
        for f in range(X.shape[1]):
            xs = X[idx, f]
            order = np.argsort(xs, kind="stable")
            xs, gs = xs[order], gi[order]
            csum = np.cumsum(gs)
            k = np.arange(1, n)  # left sizes
            ok = (k >= min_leaf) & (n - k >= min_leaf) & (xs[1:] > xs[:-1])
            if not ok.any():
                continue
            ls = csum[:-1]
            gain = ls ** 2 / k + (total - ls) ** 2 / (n - k) - total ** 2 / n
            gain = np.where(ok, gain, -np.inf)
            j = int(np.argmax(gain))
            if gain[j] > best[0] + 1e-12:
                best = (float(gain[j]), f, float((xs[j] + xs[j + 1]) / 2))
        if best[1] < 0:
            return i
        f, t = best[1], best[2]
        go_left = X[idx, f] <= t
        feat[i], thr[i] = f, t
        members[i] = None
        left[i] = node(idx[go_left], d + 1)
        right[i] = node(idx[~go_left], d + 1)
        return i

    node(np.arange(len(g)), 0)
    return feat, thr, left, right, members


def predict_tree(tree: dict, X: np.ndarray) -> np.ndarray:
    """The leaf value each row reaches (x[feature] <= threshold goes left)."""
    feat, thr = np.asarray(tree["feature"]), np.asarray(tree["threshold"], dtype=float)
    left, right, value = np.asarray(tree["left"]), np.asarray(tree["right"]), np.asarray(tree["value"], dtype=float)
    i = np.zeros(len(X), dtype=int)
    rows = np.arange(len(X))
    while True:
        inner = left[i] >= 0
        if not inner.any():
            return value[i]
        f = np.where(inner, feat[i], 0)
        go = X[rows, f] <= thr[i]
        i = np.where(inner, np.where(go, left[i], right[i]), i)


def fit_quantile(X: np.ndarray, Y: np.ndarray, q: float, rounds=ROUNDS, rate=RATE, depth=DEPTH, min_leaf=MIN_LEAF) -> dict:
    init = float(np.quantile(Y, q))
    F = np.full(len(Y), init)
    trees = []
    for _ in range(rounds):
        g = np.where(Y < F, q - 1.0, q)  # negative gradient of the pinball loss
        feat, thr, left, right, members = _fit_tree(X, g, depth, min_leaf)
        value = [0.0] * len(feat)
        for i, m in enumerate(members):
            if m is not None and len(m):
                value[i] = float(np.quantile(Y[m] - F[m], q))
        tree = {"feature": feat, "threshold": thr, "left": left, "right": right, "value": value}
        F = F + rate * predict_tree(tree, X)
        trees.append(tree)
    return {"q": q, "init": init, "learningRate": rate, "trees": trees}


def fit(X: np.ndarray, Y: np.ndarray, **kw) -> list[dict]:
    if len(Y) < 4 * MIN_LEAF:
        raise ValueError("not enough training samples")
    return [fit_quantile(X, Y, q, **kw) for q in QUANTILES]


def predict(model: list[dict], X: np.ndarray) -> np.ndarray:
    """Predictions [n, 3] (q10, q50, q90), sorted per row so that the quantiles do not cross."""
    out = np.column_stack([m["init"] + m["learningRate"] * sum(predict_tree(t, X) for t in m["trees"]) for m in model])
    return np.sort(out, axis=1)


def from_artefact(a: dict) -> list[dict]:
    """The model of a schema-2 artefact (to backtest an active model on new data)."""
    return [{"q": q["q"], "init": q["init"], "learningRate": q["learningRate"], "trees": q["trees"]} for q in a["quantiles"]]


def evaluate(y: np.ndarray, phase0: int, holdout: int, origin_every: int = 60, max_h: int = SEASON, model=None,
             clip_min=None, clip_max=None, **kw):
    """Backtest as evaluate.evaluate does for Holt-Winters: fitted on the bins before the last
    holdout bins (or the given model, not refitted); from origins every origin_every bins in the holdout, every bin up to max_h ahead
    is predicted from the history before the origin and compared with the seasonal-naive forecast
    y[t - SEASON] on the same points; the predictions are scored as the AnLF serves them (clipped to
    [clip_min, clip_max]). Returns (Evaluation, model)."""
    from .evaluate import BUCKETS, Evaluation, _mase, _sums, clip
    n = len(y)
    if n < 2 * SEASON + holdout + 1:
        raise ValueError("not enough history for the backtest")
    if model is None:
        X, Y = samples(y, phase0, n - holdout)
        model = fit(X, Y, **kw)
    rows, meta = [], []
    for o in range(n - holdout, n, origin_every):
        for t in range(o, min(n, o + max_h)):
            if math.isnan(y[t]):
                continue
            f = features(y, phase0, o, t)
            if f is not None:
                rows.append(f)
                meta.append((t, t - o + 1))
    if not rows:
        raise ValueError("nothing to backtest")
    P = clip(predict(model, np.asarray(rows)), clip_min, clip_max)
    model_abs, naive_abs, all_model, all_naive = [], [], [], []
    b_model = {b: [] for b in BUCKETS}
    b_naive = {b: [] for b in BUCKETS}
    inside = 0
    b_inside = {b: [0, 0] for b in BUCKETS}
    b_origins = {b: set() for b in BUCKETS}
    for (t, h), (lo, mid, hi) in zip(meta, P):
        v = y[t]
        inside += int(lo <= v <= hi)
        bi = b_inside[next(b for b in BUCKETS if h <= b)]
        bi[0] += int(lo <= v <= hi)
        bi[1] += 1
        nv = y[t - SEASON]
        if math.isnan(nv):
            continue
        e, ne = abs(v - mid), abs(v - nv)
        all_model.append(e)
        all_naive.append(ne)
        b = next(b for b in BUCKETS if h <= b)
        b_model[b].append(e)
        b_naive[b].append(ne)
        b_origins[b].add(t - h + 1)
        if h <= 60:
            model_abs.append(e)
            naive_abs.append(ne)
    mae = float(np.mean(model_abs)) if model_abs else math.nan
    nmae = float(np.mean(naive_abs)) if naive_abs else math.nan
    ev = Evaluation(mase=_mase(model_abs, naive_abs), mae=mae, naive_mae=nmae, coverage80=inside / len(meta),
                    points=len(model_abs), residuals=[], mase_all=_mase(all_model, all_naive),
                    mase_buckets={b: _mase(b_model[b], b_naive[b]) for b in BUCKETS if b_model[b]},
                    bucket_sums=_sums(b_model, b_naive), bucket_inside={b: v for b, v in b_inside.items() if v[1]},
                    bucket_origins={b: len(v) for b, v in b_origins.items() if v})
    return ev, model
