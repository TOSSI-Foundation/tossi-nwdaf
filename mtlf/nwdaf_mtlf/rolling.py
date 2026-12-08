# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Rolling-origin evaluation of Holt-Winters against the baselines (validate.py; evidence only,
never a promotion gate: training keeps its selection and holdout days).

Every `every` bins (horizon.ORIGIN_EVERY, coprime with the 15- and 60-minute traffic cycles, so
the origins cover every phase of them) from `min_train` on, an origin o forecasts the bins o .. o + max_h - 1 from the
history y[:o] only:

  holt-winters    parameters selected (hw.fit) on the history before the last refit point
                  (every `refit_every` bins, at most o), the state filtered up to o;
  seasonal-naive  y[t - season] (as evaluate.py; known at o for horizons up to a season);
  go-baseline     the AnLF's baseline (analytics/forecast SeasonalNaive): the most recent of
                  y[t - k season], k = 1..7, known at o; otherwise the mean of the last 60 known
                  bins (persistence, no interval);
  persistence     the last known value before o (a reference, served nowhere: whether a model
                  adds anything beyond "the next minutes equal now");
  mean-1d         the mean of the known bins of the day before o (a reference, served nowhere:
                  on a series that is noise around a level, any smoother beats the seasonal-naive
                  baseline, whose error on white noise is sqrt(2) times the mean's; a model must
                  beat this too to show more than the level).

Intervals, all out of sample:
  holt-winters    the 10 % and 90 % quantiles, per horizon bucket, of the errors of earlier
                  origins whose targets lie in the day before o (at least 20 errors);
  baselines       the 10 % and 90 % quantiles of y(t) - y(t - season) over the lookback before o
                  (at least 30), as the Go baseline computes them.

Rolling horizon selection: at every origin, horizon.select on the bucket errors of the targets
in the day before o (each bucket at least min_origins origins): the horizon-limited rule
applied with past data only, so the served horizon can be scored on the origin itself.

Metrics per method and horizon bucket: points, origins, missing targets, MAE, MASE against the
seasonal-naive baseline, pinball loss of p10 / p50 / p90 (p50 the point forecast), and for the
interval [p10, p90]: its interval score (Gneiting and Raftery 2007, central 80 %: width plus
2/0.2 times each miss's distance; lower is better, a proper score), its mean width and its
coverage. Coverage is calibration only, never accuracy on its own: a wide enough interval
covers everything. (The AnLF's AccuracyInfo counts a prediction correct when the observed mean
lies inside its interval, an implementation choice TS 23.288 clause 5C.1 NOTE 3 allows; it is
reported here as coverage, next to the scores that penalise width.) Uncertainty: a moving-block bootstrap over the origins in blocks of
`block` bins (points of nearby origins and horizons are correlated; a block is the unit of
evidence), 5 % and 95 % percentiles.
"""

from __future__ import annotations

import datetime as dt
import math

import numpy as np

from . import horizon, hw
from .evaluate import BUCKETS, Evaluation

QUANTILES = (0.1, 0.5, 0.9)
METHODS = ("holt-winters", "seasonal-naive", "go-baseline", "persistence", "mean-1d")


def bucket_of(h: int) -> int:
    return next((b for b in BUCKETS if h <= b), BUCKETS[-1])


def go_baseline(y: np.ndarray, o: int, t: int, m: int, max_seasons: int = 7, recent: int = 60) -> tuple[float, bool]:
    """The Go SeasonalNaive forecast of bin t from y[:o]: (value, seasonal). seasonal False: the
    persistence fallback (no interval)."""
    for k in range(1, max_seasons + 1):
        i = t - k * m
        if i < 0:
            break
        if i < o and not math.isnan(y[i]):
            return float(y[i]), True
    s, n = 0.0, 0
    for i in range(o - 1, -1, -1):
        if n >= recent:
            break
        if not math.isnan(y[i]):
            s, n = s + y[i], n + 1
    return (s / n if n else math.nan), False


def seasonal_quantiles(y: np.ndarray, o: int, m: int, lookback: int) -> tuple[float, float] | None:
    """10 % and 90 % quantiles of y(t) - y(t - m) over the lookback before o (at least 30), the
    Go baseline's interval offsets (linear interpolation, as numpy's default and the Go quantile)."""
    a = y[max(0, o - lookback):o]
    if len(a) <= m:
        return None
    d = a[m:] - a[:-m]
    d = d[~np.isnan(d)]
    if len(d) < 30:
        return None
    return float(np.quantile(d, 0.1)), float(np.quantile(d, 0.9))


def _clip(v, lo, hi):
    return np.clip(v, -np.inf if lo is None else lo, np.inf if hi is None else hi)


def backtest(y: np.ndarray, start: dt.datetime, step: int = 60, m: int = 1440, every: int = horizon.ORIGIN_EVERY,
             max_h: int = 360,
             min_train: int | None = None, refit_every: int | None = None, clip=(None, None),
             lookback: int = 8 * 1440) -> dict:
    """The forecasts of every origin (numpy arrays, one entry per known target bin): o, h, v
    (value), f (Holt-Winters, clipped), fraw (unclipped), sn, gb (baselines), gbs (gb seasonal),
    bq10/bq90 (baseline interval offsets, NaN without), and per origin the missing targets."""
    min_train = 2 * m + 360 if min_train is None else min_train
    refit_every = m if refit_every is None else refit_every
    n = len(y)
    t0 = int(start.timestamp())
    cols = {k: [] for k in ("o", "h", "v", "f", "fraw", "sn", "gb", "gbs", "bq10", "bq90", "pe", "md")}
    missing = {}
    params = state = None
    state_idx = refit_idx = -1
    for o in range(min_train, n, every):
        rp = min_train + ((o - min_train) // refit_every) * refit_every
        if rp != refit_idx:
            params, state, _ = hw.fit(y[:rp], start, step, m)
            refit_idx = state_idx = rp
        if o > state_idx:
            state, _, _ = hw.run(params, state, y[state_idx:o], start + dt.timedelta(seconds=step * state_idx), step, m)
            state_idx = o
        horizon_n = min(max_h, n - o)
        targets = [t0 + (o + k) * step for k in range(horizon_n)]
        fraw = hw.forecast(params, state, targets, step, m)
        f = _clip(fraw, *clip)
        bq = seasonal_quantiles(y, o, m, lookback)
        known_before = np.flatnonzero(~np.isnan(y[:o]))
        last = float(y[known_before[-1]]) if len(known_before) else math.nan
        day = y[max(0, o - m):o]
        mean_day = float(np.nanmean(day)) if np.any(~np.isnan(day)) else math.nan
        miss = 0
        for k in range(horizon_n):
            i = o + k
            if math.isnan(y[i]):
                miss += 1
                continue
            h = k + 1
            gb, gbs = go_baseline(y, o, i, m)
            cols["o"].append(o)
            cols["h"].append(h)
            cols["v"].append(y[i])
            cols["f"].append(f[k])
            cols["fraw"].append(fraw[k])
            cols["sn"].append(y[i - m] if h <= m and i - m >= 0 else math.nan)
            cols["gb"].append(gb)
            cols["gbs"].append(gbs)
            cols["bq10"].append(bq[0] if bq and gbs else math.nan)
            cols["bq90"].append(bq[1] if bq and gbs else math.nan)
            cols["pe"].append(last)
            cols["md"].append(mean_day)
        missing[o] = (miss, horizon_n)
    out = {k: np.asarray(v, dtype=float) for k, v in cols.items()}
    out["missing"] = missing
    out["every"], out["m"], out["start"], out["step"], out["clip"] = every, m, start, step, clip
    out["n"] = n
    return out


def intervals(r: dict, window: int | None = None, min_errors: int = 20) -> None:
    """Add the out-of-sample Holt-Winters interval offsets (q10, q90) of every point: from the
    errors of earlier points of the same bucket whose targets lie in [o - window, o)."""
    window = r["m"] if window is None else window
    o, h, e = r["o"], r["h"], r["v"] - r["fraw"]
    t = o + h - 1
    bk = np.array([bucket_of(int(x)) for x in h])
    q10 = np.full(len(o), np.nan)
    q90 = np.full(len(o), np.nan)
    for oo in np.unique(o):
        here = o == oo
        past = (t < oo) & (t >= oo - window)
        for b in BUCKETS:
            sel = here & (bk == b)
            if not sel.any():
                continue
            pe = e[past & (bk == b)]
            if len(pe) >= min_errors:
                q10[sel], q90[sel] = np.quantile(pe, 0.1), np.quantile(pe, 0.9)
    r["q10"], r["q90"], r["bucket"] = q10, q90, bk


def rolling_horizon(r: dict, window: int | None = None, min_origins: int = 12) -> dict:
    """origin -> the served horizon horizon.select gives on the errors of the targets in the day
    before it (buckets with at least min_origins origins), or None."""
    window = r["m"] if window is None else window
    o, h = r["o"], r["h"]
    t = o + h - 1
    bk = r["bucket"]
    me, ne = np.abs(r["v"] - r["f"]), np.abs(r["v"] - r["sn"])
    ok = ~np.isnan(ne)
    out = {}
    for oo in np.unique(o):
        past = ok & (t < oo) & (t >= oo - window)
        sums = {}
        for b in BUCKETS:
            sel = past & (bk == b)
            if len(np.unique(o[sel])) >= min_origins:
                sums[b] = [float(me[sel].sum()), float(ne[sel].sum()), int(sel.sum())]
        ev = Evaluation(mase=math.nan, mae=math.nan, naive_mae=math.nan, coverage80=math.nan, points=0, residuals=[],
                        bucket_sums=sums)
        out[int(oo)] = horizon.select(ev)
    return out


def interval_score(v: np.ndarray, lo: np.ndarray, hi: np.ndarray, alpha: float = 0.2) -> np.ndarray:
    """The interval score of the central (1 - alpha) interval [lo, hi] (lower is better)."""
    return (hi - lo) + (2 / alpha) * (lo - v) * (v < lo) + (2 / alpha) * (v - hi) * (v > hi)


def pinball(v: np.ndarray, q: np.ndarray, tau: float) -> np.ndarray:
    d = v - q
    return np.maximum(tau * d, (tau - 1) * d)


def _method(r: dict, name: str):
    """(point, lo, hi) of a method, clipped as the AnLF serves them; lo/hi NaN without an interval."""
    lo_c, hi_c = r["clip"]
    if name == "holt-winters":
        p = r["f"]
        return p, _clip(r["fraw"] + r["q10"], lo_c, hi_c), _clip(r["fraw"] + r["q90"], lo_c, hi_c)
    if name in ("persistence", "mean-1d"):
        nan = np.full(len(r["pe"]), np.nan)
        return (r["pe"] if name == "persistence" else r["md"]), nan, nan
    p = r["sn"] if name == "seasonal-naive" else r["gb"]
    return p, p + r["bq10"], p + r["bq90"]


def _block_ids(o: np.ndarray, block: int) -> np.ndarray:
    return (o // block).astype(int)


def _boot(stat, blocks: np.ndarray, sel: np.ndarray, rng, reps: int = 400):
    """5 % and 95 % percentiles of stat(mask) over a block bootstrap of the selected points."""
    ids = np.unique(blocks[sel])
    if len(ids) < 2:
        return math.nan, math.nan
    vals = []
    index = {b: np.flatnonzero(sel & (blocks == b)) for b in ids}
    for _ in range(reps):
        pick = rng.choice(ids, size=len(ids), replace=True)
        idx = np.concatenate([index[b] for b in pick])
        v = stat(idx)
        if math.isfinite(v):
            vals.append(v)
    if not vals:
        return math.nan, math.nan
    return float(np.percentile(vals, 5)), float(np.percentile(vals, 95))


def summarise(r: dict, block: int = 120, seed: int = 1) -> dict:
    """Metrics per method and bucket (see the module docstring)."""
    rng = np.random.default_rng(seed)
    blocks = _block_ids(r["o"], block)
    v, sn = r["v"], r["sn"]
    has_sn = ~np.isnan(sn)
    out = {}
    for name in METHODS:
        p, lo, hi = _method(r, name)
        rows = {}
        for b in BUCKETS:
            sel = r["bucket"] == b
            if not sel.any():
                continue
            both = sel & has_sn & ~np.isnan(p)
            iv = sel & ~np.isnan(lo) & ~np.isnan(hi)
            row = {"points": int(sel.sum()), "origins": int(len(np.unique(r["o"][sel]))),
                   "blocks": int(len(np.unique(blocks[sel])))}
            if both.any():
                ae, ne = np.abs(v - p), np.abs(v - sn)
                row["mae"] = float(np.mean(ae[both]))
                row["mase"] = float(ae[both].sum() / ne[both].sum()) if ne[both].sum() > 0 else math.nan

                def mase_of(idx, ae=ae, ne=ne):
                    d = ne[idx].sum()
                    return float(ae[idx].sum() / d) if d > 0 else math.nan
                row["maseCI90"] = _boot(mase_of, blocks, both, rng)
                row["pinball50"] = float(np.mean(pinball(v[both], p[both], 0.5)))
            if iv.any():
                inside = (v >= lo) & (v <= hi)
                row["intervalPoints"] = int(iv.sum())
                row["coverage80"] = float(np.mean(inside[iv]))
                row["coverage80CI90"] = _boot(lambda idx, inside=inside: float(np.mean(inside[idx])), blocks, iv, rng)
                row["width"] = float(np.mean((hi - lo)[iv]))
                isc = interval_score(v, lo, hi)
                row["intervalScore80"] = float(np.mean(isc[iv]))
                row["intervalScore80CI90"] = _boot(lambda idx, isc=isc: float(np.mean(isc[idx])), blocks, iv, rng)
                row["pinball10"] = float(np.mean(pinball(v[iv], lo[iv], 0.1)))
                row["pinball90"] = float(np.mean(pinball(v[iv], hi[iv], 0.9)))
            rows[str(b)] = row
        out[name] = rows
    miss = sum(x[0] for x in r["missing"].values())
    tot = sum(x[1] for x in r["missing"].values())
    out["targets"] = {"origins": len(r["missing"]), "missingTargets": miss, "targetBins": tot,
                      "missingShare": (miss / tot) if tot else math.nan}
    return out


def strategies(r: dict, sel_h: dict, margin: int, windows=(15, 60, 360), min_known: float = 0.9) -> dict:
    """The served window mean under the two Go strategies, for periods [now, now + W) starting at
    every origin with a selected horizon H (served up to H - margin bins; a full day: all):
      A  the model for the whole period when it ends within the served horizon, else the baseline;
      B  the model for the bins within it and the baseline for the rest.
    Errors of the period mean (what the AnLF summarises) against the observed mean, and the step
    between the model's last served bin and the baseline's next one (the discontinuity of B)."""
    m = r["m"]
    o, h = r["o"], r["h"]
    out = {}
    for w in windows:
        ea, eb, eg, used, jumps, steps = [], [], [], 0, [], []
        for oo, hh in sel_h.items():
            if hh is None:
                continue
            served = hh if hh >= m else hh - margin
            here = (o == oo) & (h <= w)
            if r["missing"].get(oo, (0, 0))[1] < w:
                continue  # the period runs past the end of the history
            if here.sum() < min_known * w:
                continue
            hv, v, f, gb = h[here], r["v"][here], r["f"][here], r["gb"][here]
            truth = float(np.mean(v))
            a = float(np.mean(f)) if w <= served else float(np.mean(gb))
            mix = np.where(hv <= served, f, gb)
            ea.append(abs(a - truth))
            eb.append(abs(float(np.mean(mix)) - truth))
            eg.append(abs(float(np.mean(gb)) - truth))
            used += int(w <= served)
            if w > served:
                last, nxt = (hv == served), (hv == served + 1)
                if last.any() and nxt.any():
                    jumps.append(abs(float(gb[nxt][0]) - float(f[last][0])))
            if len(v) > 1:
                steps.append(float(np.mean(np.abs(np.diff(v)))))
        if ea:
            out[str(w)] = {"periods": len(ea), "modelServedA": used, "maeA": float(np.mean(ea)),
                           "maeB": float(np.mean(eb)), "maeBaseline": float(np.mean(eg)),
                           "boundaryStep": float(np.mean(jumps)) if jumps else math.nan,
                           "dataStep": float(np.mean(steps)) if steps else math.nan}
    return out


def evaluate_target(y: np.ndarray, start: dt.datetime, clip=(None, None), margin: int = 2, **kw) -> dict:
    """The whole rolling evaluation of one series: summary, rolling horizons, strategies."""
    r = backtest(y, start, clip=clip, **kw)
    if not len(r["o"]):
        return {"status": "no origins: the history is shorter than the training minimum"}
    intervals(r)
    sel = rolling_horizon(r)
    s = summarise(r)
    hs = [x for x in sel.values()]
    s["rollingHorizon"] = {"origins": len(hs), "none": sum(x is None for x in hs),
                           **{str(b): sum(x == b for x in hs) for b in BUCKETS}}
    # The served horizon scored on the origin itself (each origin's own selection, past data only).
    me, ne = np.abs(r["v"] - r["f"]), np.abs(r["v"] - r["sn"])
    servedm, servedn = 0.0, 0.0
    for oo, hh in sel.items():
        if hh is None:
            continue
        here = (r["o"] == oo) & (r["h"] <= hh) & ~np.isnan(ne)
        servedm, servedn = servedm + me[here].sum(), servedn + ne[here].sum()
    s["rollingServedMase"] = (servedm / servedn) if servedn else math.nan
    s["strategies"] = strategies(r, sel, margin)
    s["window"] = {"from": (start + dt.timedelta(seconds=r["step"] * int(r["o"].min()))).isoformat(),
                   "to": (start + dt.timedelta(seconds=r["step"] * r["n"])).isoformat()}
    return s


def subset(r: dict, keep: np.ndarray) -> dict:
    """The points of r selected by keep (a boolean mask over the points), with the per-origin
    missing counts of the origins kept."""
    out = dict(r)
    for k, v in r.items():
        if isinstance(v, np.ndarray) and len(v) == len(keep):
            out[k] = v[keep]
    origins = set(int(o) for o in np.unique(r["o"][keep]))
    out["missing"] = {o: x for o, x in r["missing"].items() if o in origins}
    return out


def windows(r: dict, edges: list) -> list:
    """Summaries of the origins in [edges[i], edges[i+1]) (bin indices): disjoint evaluation
    windows of one rolling evaluation (intervals and r["bucket"] must be set)."""
    out = []
    for a, b in zip(edges[:-1], edges[1:]):
        keep = (r["o"] >= a) & (r["o"] < b)
        if keep.any():
            out.append({"fromBin": int(a), "toBin": int(b), **summarise(subset(r, keep))})
    return out


def forward(y: np.ndarray, start: dt.datetime, decision: int, clip=(None, None), **kw) -> dict:
    """A forward test: the model's parameters are selected on y[:decision] only (one fit, never
    refitted), its state is filtered online, and only the origins at or after decision are scored:
    data no selection has seen. The intervals use the errors of earlier scored origins, as in
    backtest (the first day after decision therefore has fewer of them)."""
    r = backtest(y, start, min_train=decision, refit_every=10 ** 9, clip=clip, **kw)
    if not len(r["o"]):
        return {"status": "no origins after the decision time"}
    intervals(r)
    s = summarise(r)
    s["decision"] = (start + dt.timedelta(seconds=r["step"] * decision)).isoformat()
    s["window"] = {"from": s["decision"], "to": (start + dt.timedelta(seconds=r["step"] * r["n"])).isoformat()}
    return s


def peaks(r: dict, window: int = 360, methods=("holt-winters", "seasonal-naive", "go-baseline", "persistence",
                                                 "mean-1d")) -> dict:
    """Peak forecasts: for every origin with the whole next `window` bins known, the observed
    maximum of the period against each method's predicted maximum (its point forecasts' max), and
    whether the observed peak lies within the Holt-Winters interval's upper bound at that bin. MAE
    of the peak, its ratio to the seasonal-naive one, and the share of origins where a method's
    peak is within 5 % of the observed one. A model that only follows the average daily shape
    underestimates peaks; this measures it."""
    o, h = r["o"], r["h"]
    pts = {m: _method(r, m)[0] for m in methods}
    hi = r["fraw"] + r.get("q90", np.full(len(o), np.nan))
    rows = {m: [] for m in methods}
    covered = []
    for oo in np.unique(o):
        here = (o == oo) & (h <= window)
        if r["missing"].get(int(oo), (0, 0))[1] < window or here.sum() < window:
            continue  # the period is not fully observed
        v = r["v"][here]
        peak = float(np.max(v))
        for m in methods:
            f = pts[m][here]
            if np.all(np.isnan(f)):
                continue
            rows[m].append((abs(float(np.nanmax(f)) - peak), abs(float(np.nanmax(f)) - peak) <= 0.05 * abs(peak)))
        i = int(np.argmax(v))
        if not np.isnan(hi[here][i]):
            covered.append(bool(v[i] <= hi[here][i]))
    base = np.mean([e for e, _ in rows.get("seasonal-naive", [])]) if rows.get("seasonal-naive") else math.nan
    out = {"window": window, "origins": len(covered) if covered else max((len(x) for x in rows.values()), default=0)}
    for m, x in rows.items():
        if x:
            mae = float(np.mean([e for e, _ in x]))
            out[m] = {"peakMae": mae, "peakMaeRatio": mae / base if base else math.nan,
                      "within5pct": float(np.mean([w for _, w in x])), "origins": len(x)}
    out["peakUnderHwUpper"] = float(np.mean(covered)) if covered else math.nan
    return out
