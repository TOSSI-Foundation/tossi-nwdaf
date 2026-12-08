# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Dependency-aware promotion checks, after the backtest gate.

1 Uncertainty of the MASE. The holdout's points are not independent: the points of one forecast
  origin share its state, and consecutive minutes are autocorrelated. The unit of evidence is the
  forecast origin (one per ORIGIN_EVERY bins). The model's and the seasonal-naive baseline's
  absolute errors are summed per origin and resampled TOGETHER, origin by origin (a paired block
  bootstrap: both see the same resampled periods), B times with a fixed seed; the MASE upper bound
  is the 97.5 % quantile of sum(model) / sum(naive). A candidate passes only if it is below 1 (the
  baseline-parity point) for horizons up to 1 h and for all horizons.

2 Accuracy as the AnLF judges it (analytics/accuracy, AccuracyInfo-style): a prediction for a
  period is correct when the period's observed mean lies inside the mean of the bins' served
  10 %..90 % bounds. The bounds use quantiles from the SELECTION day's backtest (out of sample;
  the artefact's own quantiles come from the holdout and would be in-sample). Periods of
  WINDOW_BINS bins at the offsets OFFSETS after every origin; the periods of one offset do not
  overlap (origins are ORIGIN_EVERY >= WINDOW_BINS apart), so they are counted as independent
  only within an offset, and the Wilson LOWER bound over them must reach the AnLF's local
  deactivation threshold (prediction.disableBelow, default 50 %): a model the AnLF would disable
  on the holdout is not promoted. Periods at different offsets overlap in time; using the lowest
  of the per-offset lower bounds avoids pooling them.

3 Intervals against the baseline's: on the same periods, the
  interval score (alpha 0.2: width plus 10x the miss) of the candidate's served bounds and of the
  seasonal-naive baseline's (the AnLF's baseline: the value a season before, its interval the
  10/90 % quantiles of its seasonal errors before the holdout), summed per origin and compared by
  the same paired origin-block bootstrap: the 95 % upper bound of the ratio must be below 1. A
  candidate whose intervals are only wider, without being better than the baseline's, is refused;
  the AnLF's monitoring uses the same paired score (accuracy.Assess).

Fails safe: when a check cannot be computed (too little history for the selection day, no
period with enough known bins), the candidate is not promoted.
"""

from __future__ import annotations

import dataclasses
import math

import numpy as np

from . import evaluate, hw

ORIGIN_EVERY = 60
BOOT = 2000
SEED = 20261128
OFFSETS = (5, 60, 360)   # minutes after the origin, as a typical prediction probe asks
# The probe's 15-minute periods: the AnLF reads and predicts every bin the period touches, the
# bin of its end included (analytics/accuracy observed, analytics/forecast bins): 16 bins.
WINDOW_BINS = 16
ANLF_DISABLE_BELOW = 50   # default only; train passes the configured value
Z = 1.959964


def wilson(n: int, k: int) -> tuple[float, float]:
    """The 95 % Wilson score interval of k/n; (0, 1) without data."""
    if n <= 0:
        return 0.0, 1.0
    p, z2 = k / n, Z * Z
    centre, half = p + z2 / (2 * n), Z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n))
    return max(0.0, (centre - half) / (1 + z2 / n)), min(1.0, (centre + half) / (1 + z2 / n))


@dataclasses.dataclass
class Result:
    ok: bool
    reason: str
    stats: dict


def _forecasts(y, start, step, m, holdout, params):
    """Per origin: (offset in the holdout, unclipped forecast for the rest of the holdout, up to m)."""
    train = y[:-holdout]
    state, _, _ = hw.run(params, hw.initial_state(train, start, step, m), train, start, step, m)
    t_end = int(state.time.timestamp())
    out = []
    for o in range(0, holdout, ORIGIN_EVERY):
        st = state if o == 0 else hw.run(params, state, y[len(train):len(train) + o], state.time, step, m)[0]
        horizon = min(m, holdout - o)
        f = np.asarray(hw.forecast(params, st, [t_end + (o + k) * step for k in range(horizon)], step, m), dtype=float)
        out.append((o, f))
    return out


def origin_sums(y, fc, m, holdout, clip) -> np.ndarray:
    """Per origin: [model abs errors <= 60 bins, naive's, model all horizons, naive's] where both known."""
    base = len(y) - holdout
    rows = []
    for o, f in fc:
        s = [0.0, 0.0, 0.0, 0.0]
        for k, fk in enumerate(f):
            i = base + o + k
            v, nv = y[i], y[i - m]
            if math.isnan(v) or math.isnan(nv):
                continue
            me, ne = abs(v - float(evaluate.clip(fk, *clip))), abs(v - nv)
            s[2] += me
            s[3] += ne
            if k < 60:
                s[0] += me
                s[1] += ne
        rows.append(s)
    return np.asarray(rows, dtype=float)


def mase_upper(sums: np.ndarray, model_col: int, naive_col: int, boot: int = BOOT, seed: int = SEED) -> float:
    """97.5 % quantile of the paired origin-block bootstrap of sum(model)/sum(naive) (the MASE as
    train computes it: a ratio of mean absolute errors over the same points); inf when a
    resample has no naive error (an exact baseline is no evidence for the model)."""
    rng = np.random.default_rng(seed)
    n = len(sums)
    if n == 0:
        return math.inf
    idx = rng.integers(0, n, size=(boot, n))
    num, den = sums[idx, model_col].sum(axis=1), sums[idx, naive_col].sum(axis=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        r = np.where(den > 0, num / den, np.inf)
    return float(np.quantile(r, 0.975, method="higher"))  # an actual resample: inf stays inf (no inf - inf)


def _quantile_for(residuals, h):
    r = residuals[-1]
    for x in residuals:
        if h <= x["maxHorizonSteps"]:
            return x
    return r


def anlf_judgements(y, fc, holdout, residuals, clip) -> dict:
    """Per offset: (judged, correct) of the AnLF's judgement of WINDOW_BINS-bin periods."""
    base = len(y) - holdout
    out = {}
    for off in OFFSETS:
        n = k = 0
        for o, f in fc:
            lo_i, hi_i = off, off + WINDOW_BINS
            if hi_i > len(f):
                continue
            vals = y[base + o + lo_i: base + o + hi_i]
            known = vals[~np.isnan(vals)]
            if len(known) < 0.5 * WINDOW_BINS:  # the AnLF's minCoverage
                continue
            los, his = [], []
            for j in range(lo_i, hi_i):
                q = _quantile_for(residuals, j + 1)
                los.append(float(evaluate.clip(f[j] + q["q10"], *clip)))
                his.append(float(evaluate.clip(f[j] + q["q90"], *clip)))
            obs = float(np.mean(known))
            n += 1
            k += int(np.mean(los) <= obs <= np.mean(his))
        out[off] = (n, k)
    return out


def interval_score(y, lo, hi, a=0.2):
    return (hi - lo) + (2 / a) * max(lo - y, 0.0) + (2 / a) * max(y - hi, 0.0)


def paired_interval_scores(y, fc, m, holdout, residuals, clip) -> np.ndarray:
    """Per origin: [sum of the candidate's interval scores, the baseline's] over the periods of
    every offset where both are defined."""
    base = len(y) - holdout
    train = y[:base]
    se = train[m:] - train[:-m]
    se = se[~np.isnan(se)]
    bq10, bq90 = (float(np.quantile(se, 0.1)), float(np.quantile(se, 0.9))) if len(se) >= 30 else (0.0, 0.0)
    rows = []
    for o, f in fc:
        s = [0.0, 0.0]
        for off in OFFSETS:
            if off + WINDOW_BINS > len(f):
                continue
            idx = np.arange(base + o + off, base + o + off + WINDOW_BINS)
            vals, naive = y[idx], y[idx - m]
            known = vals[~np.isnan(vals)]
            if len(known) < 0.5 * WINDOW_BINS or np.isnan(naive).any():
                continue
            obs = float(np.mean(known))
            lo = np.mean([float(evaluate.clip(f[j] + _quantile_for(residuals, j + 1)["q10"], *clip))
                          for j in range(off, off + WINDOW_BINS)])
            hi = np.mean([float(evaluate.clip(f[j] + _quantile_for(residuals, j + 1)["q90"], *clip))
                          for j in range(off, off + WINDOW_BINS)])
            blo, bhi = float(np.mean(naive + bq10)), float(np.mean(naive + bq90))
            s[0] += interval_score(obs, lo, hi)
            s[1] += interval_score(obs, blo, bhi)
        rows.append(s)
    return np.asarray(rows, dtype=float)


def check(y, start, step, m, holdout, params, clip, disable_below: int = ANLF_DISABLE_BELOW,
          served_residuals: list | None = None) -> Result:
    """Both checks for a Holt-Winters candidate with params fitted on y[:-holdout]. The AnLF-metric
    check is made with the out-of-sample quantiles and, when given, with the quantiles the
    artefact will serve (served_residuals); the worse of the two decides."""
    stats: dict = {}
    fc = _forecasts(y, start, step, m, holdout, params)
    sums = origin_sums(y, fc, m, holdout, clip)
    up1, upall = mase_upper(sums, 0, 1), mase_upper(sums, 2, 3)
    stats.update(maseUpper=up1, maseAllUpper=upall, origins=len(sums))
    if not (up1 < 1 and upall < 1):
        return Result(False, f"not better than the seasonal-naive baseline with 95 % confidence (MASE upper bounds "
                             f"{up1:.3f} up to 1 h, {upall:.3f} all horizons, over {len(sums)} origins)", stats)
    try:
        sel, _ = evaluate.evaluate(y[:-holdout], start, step, m, holdout, clip_min=clip[0], clip_max=clip[1])
    except ValueError as exc:
        return Result(False, f"no out-of-sample interval check: {exc}", stats)
    if not sel.residuals:
        return Result(False, "no out-of-sample interval check: no quantiles on the selection day", stats)
    for name, res in (("out-of-sample", sel.residuals), ("served", served_residuals)):
        if res is None:
            continue
        if not res:
            return Result(False, f"no {name} interval check: no quantiles", stats)
        judged = anlf_judgements(y, fc, holdout, res, clip)
        lows = {off: wilson(n, k)[0] for off, (n, k) in judged.items() if n > 0}
        stats[f"anlfJudged_{name}"] = {str(o): list(v) for o, v in judged.items()}
        stats[f"anlfLower_{name}"] = {str(o): round(v, 4) for o, v in lows.items()}
        if not lows:
            return Result(False, f"no {name} interval check: no period with enough known bins", stats)
        worst = min(lows, key=lows.get)
        if lows[worst] * 100 < disable_below:
            n, k = judged[worst]
            return Result(False, f"the AnLF would disable it ({name} quantiles): {k} of {n} periods {worst} min ahead "
                                 f"correct as the AnLF judges them (95 % lower bound {100 * lows[worst]:.0f} % < "
                                 f"{disable_below} %)", stats)
    served = served_residuals if served_residuals else sel.residuals
    isums = paired_interval_scores(y, fc, m, holdout, served, clip)
    is_up = mase_upper(isums, 0, 1) if len(isums) else math.inf
    stats["intervalScoreRatioUpper"] = is_up
    if not is_up < 1:
        return Result(False, f"its intervals are not better than the baseline's with 95 % confidence (interval score "
                             f"ratio upper bound {is_up:.3f}, over {len(isums)} origins)", stats)
    return Result(True, "", stats)
