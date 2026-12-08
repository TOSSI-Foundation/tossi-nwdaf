# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""One training run: for every target with enough history, fit a Holt-Winters model, backtest it
against the seasonal-naive baseline on the last day, and promote it to the registry if it beats
the baseline (MASE < 1 at horizons up to 1 h and over all served horizons, with enough points)
and, when a model is active, beats the active model too: the active model's parameters are run
over the same history and backtested on the same day, and the candidate replaces it only with a
strictly lower all-horizon MASE. Candidates that fail are recorded, not served.

    python -m nwdaf_mtlf.train --mongo-url-file /etc/nwdaf/mongodb/url --registry /data/registry
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import math

import numpy as np

from . import artefact, data, evaluate, gate, gbt, horizon, hw, quality
from .evaluate import BUCKETS

log = logging.getLogger("mtlf.train")

STEP = 60
SEASON = 1440  # one day of one-minute bins
HOLDOUT = 1440
# Whole days of history needed (the history is trimmed to whole days): two seasons initialise
# Holt-Winters, at least one more bin of one-step errors selects its parameters (evaluate needs
# 2 * SEASON + HOLDOUT + 1 bins), and HOLDOUT is the backtest. In whole days that is 4: two to
# initialise, one to select the parameters on, one held out. 3 days could never be backtested.
MIN_DAYS = 2 + 1 + HOLDOUT // SEASON
MAX_HORIZON_S = 24 * 3600


# GBT: also train gradient-boosted quantile trees and serve them where they beat Holt-Winters
# (server --gbt); off by default.
GBT = False
# AUTO_PROMOTE: a candidate that passes every gate becomes the active (served) version. Off by
# default (server --auto-promote): the backtest gate alone can promote models of a 0/1 series
# (such as NF_LOAD of a lightly loaded AMF); with it off, a passing candidate is only recorded
# ("validated", lastRejected with status validated) and the AnLF keeps answering with its
# baseline. Retirements still happen (the safe direction).
AUTO_PROMOTE = False
# STRICT_GATE: a Holt-Winters candidate that passes the backtest gate must also pass gate.check
# (the paired origin-block bootstrap MASE upper bound < 1, and the AnLF's own accuracy judgement
# on the holdout with out-of-sample quantiles at least the AnLF's deactivation threshold).
STRICT_GATE = True
# The NWDAF's analytics.prediction.disableBelow (server --anlf-disable-below; default 50): the
# strict gate refuses a model the AnLF would disable on the holdout.
ANLF_DISABLE_BELOW = 50

# HORIZON_LIMITED: serve a model only up to the horizon where it beat the seasonal-naive baseline
# out of sample, chosen on the day before the holdout and confirmed on the holdout (horizon.py);
# the AnLF answers longer periods with the baseline. Off by default (server --horizon-limited).
# It needs one more day of history: two days initialise Holt-Winters, at least one bin selects its
# parameters, then the selection day and the holdout day.
HORIZON_LIMITED = False
HL_MIN_BINS = 2 * SEASON + 2 * HOLDOUT + 1
HL_MIN_KNOWN = 2 * SEASON + HOLDOUT
# Backtest origins of horizon-limited training: every 13 bins, coprime with the traffic's 15- and
# 60-minute cycles so that every phase is scored (horizon.py), and at least HL_MIN_ORIGINS of
# them in every bucket a model is served in (a day gives about 110; 30 is the usual floor for a
# mean of correlated blocks to be read as roughly normal; the 6-24 h bucket keeps about 80).
HL_ORIGIN_EVERY = horizon.ORIGIN_EVERY
HL_MIN_ORIGINS = 30


def _active_eval(y, start, phase0, active, gev=None, clip=(0.0, None), origin_every: int = 60):
    """Backtest the active model on the new holdout: Holt-Winters by its parameters, a GBT by its
    configuration (the fixed hyperparameters of gbt.py) refitted on the bins before the holdout.
    A GBT's stored trees are not used: they were fitted on all the history up to its promotion,
    which overlaps the new holdout, and would score themselves on data they were trained on.
    The refit is deterministic, so it is the candidate GBT's evaluation (gev) when there is one."""
    if active.get("algorithm") == gbt.ALGORITHM:
        if gev is not None:
            return gev
        aev, _ = gbt.evaluate(y, phase0, HOLDOUT, origin_every=origin_every, clip_min=clip[0], clip_max=clip[1])
        return aev
    if active.get("params"):
        aev, _ = evaluate.evaluate(y, start, STEP, SEASON, HOLDOUT, origin_every=origin_every, params=active["params"],
                                   clip_min=clip[0],
                                   clip_max=clip[1])
        return aev
    return None


def train_target(y: np.ndarray, start: dt.datetime, end: dt.datetime, t: data.Target, registry, min_points=200,
                 use_gbt: bool | None = None, horizon_limited: bool | None = None, qual: quality.Quality | None = None,
                 auto_promote: bool | None = None):
    """Train one target over y (bins from start to end); returns the promoted entry or None.
    qual: the target's quality.assess; a target that is not eligible gets no new model, and an
    active model of an ineligible one is retired. auto_promote (default AUTO_PROMOTE): without
    it a passing candidate is recorded as validated, not promoted."""
    use_gbt = GBT if use_gbt is None else use_gbt
    if (HORIZON_LIMITED if horizon_limited is None else horizon_limited):
        return train_target_horizon(y, start, end, t, registry, min_points, use_gbt)
    if qual is not None and not qual.eligible:
        if qual.status == quality.INELIGIBLE:
            active = registry.active().get(t.key)
            if active and registry.retire(t.key, active.get("modelUniqueId"), dict(
                    reason="target ineligible: " + qual.reason(), quality=qual.status)):
                log.warning("%s: active %s retired: target ineligible (%s)", t.key, active.get("modelId"), qual.reason())
        registry.reject(t.key, {"modelId": "", "reason": f"{qual.status}: {qual.reason()}", "quality": qual.status,
                                "qualityStats": qual.stats})
        log.info("%s: %s, no model trained (%s)", t.key, qual.status, qual.reason())
        return None
    known = int(np.sum(~np.isnan(y)))
    if len(y) < MIN_DAYS * SEASON or known < (MIN_DAYS - 1) * SEASON:
        log.info("%s: %d known bins, not enough history", t.key, known)
        return None
    # Train on full days ending at end, so that the seasons are aligned.
    days = len(y) // SEASON
    y = y[-days * SEASON:]
    start = end - dt.timedelta(seconds=STEP * len(y))
    phase0 = int(start.timestamp() // STEP) % SEASON
    clip = (t.clip_min, t.clip_max)  # scored as served (analytics/forecast clips)
    holdout_start = end - dt.timedelta(seconds=STEP * HOLDOUT)
    ev, params = evaluate.evaluate(y, start, STEP, SEASON, HOLDOUT, clip_min=clip[0], clip_max=clip[1])
    meta = {"modelId": "", "algorithm": artefact.ALGORITHM, "mase": ev.mase, "maseAll": ev.mase_all, "mae": ev.mae,
            "naiveMae": ev.naive_mae, "coverage80": ev.coverage80,
            # Holt-Winters' interval quantiles come from the holdout errors themselves: its coverage
            # is in-sample, not evidence of calibration; gbt's is out of sample.
            "coverage80Kind": "in-sample", "points": ev.points, "params": list(params),
            "maseBuckets": {str(k): v for k, v in ev.mase_buckets.items()},
            # The end of the data the parameters were selected on (the backtest's training part).
            "selectedOnTo": artefact.rfc3339(holdout_start)}
    algo, cand, gev = artefact.ALGORITHM, ev, None
    if use_gbt:
        try:
            gev, _ = gbt.evaluate(y, phase0, HOLDOUT, clip_min=clip[0], clip_max=clip[1])
        except ValueError as exc:
            gev = None
            log.info("%s: gbt not evaluated: %s", t.key, exc)
        if gev is not None:
            meta.update(gbtMase=gev.mase, gbtMaseAll=gev.mase_all, gbtCoverage80=gev.coverage80, gbtPoints=gev.points,
                        hwMaseAll=ev.mase_all)
            log.info("%s: holt-winters MASE %.3f (all %.3f), gbt MASE %.3f (all %.3f, coverage80 %.2f)", t.key,
                     ev.mase, ev.mase_all, gev.mase, gev.mase_all, gev.coverage80)
            # Served only where it beats Holt-Winters on the same holdout (and passes the gate).
            if gev.passes(min_points) and gev.mase_all < ev.mase_all:
                algo, cand = gbt.ALGORITHM, gev
                meta.update(algorithm=algo, mase=gev.mase, maseAll=gev.mase_all, mae=gev.mae, naiveMae=gev.naive_mae,
                            coverage80=gev.coverage80, coverage80Kind="out-of-sample", points=gev.points, params=None,
                            maseBuckets={str(k): v for k, v in gev.mase_buckets.items()})
    active = registry.active().get(t.key)
    aev = None
    if active and active.get("algorithm") != gbt.ALGORITHM and active.get("selectedOnTo") and \
            parse_since(active["selectedOnTo"]) > holdout_start:
        # Its parameters were selected on bins of this holdout (a registry from a later run, or
        # the clock went back): no valid out-of-sample comparison, so nothing replaces it now.
        log.warning("%s: active %s was selected on data up to %s, after this holdout's start %s: kept, not compared",
                    t.key, active.get("modelId"), active["selectedOnTo"], artefact.rfc3339(holdout_start))
        registry.reject(t.key, dict(meta, reason="the active model was selected on this holdout: no valid comparison"))
        return None
    if active:
        # The active model is held to the same gate on the new holdout: one that no longer beats
        # the seasonal-naive baseline is retired (the AnLF then answers with the baseline). Too
        # few holdout points is no evidence either way: the model stays.
        try:
            aev = _active_eval(y, start, phase0, active, gev, clip)
        except ValueError as exc:  # e.g. a GBT with too few samples: no evidence either way
            log.info("%s: active %s not evaluated: %s", t.key, active.get("modelId"), exc)
            aev = None
        if aev is not None:
            meta["activeMase"], meta["activeMaseAll"] = aev.mase, aev.mase_all
            if aev.points >= min_points and not aev.passes(min_points):
                # As for a candidate: an exact baseline (0/0, MASE undefined) is no evidence that
                # the model is better, so it is not kept as if it were.
                why = ("not evaluable: the seasonal-naive baseline is exact on the holdout" if aev.naive_mae == 0
                       else "no longer better than the seasonal-naive baseline")
                if registry.retire(t.key, active.get("modelUniqueId"), dict(
                        reason=why, mase=aev.mase,
                        maseAll=aev.mase_all, points=aev.points)):
                    log.warning("%s: active %s retired (MASE %.3f, all horizons %.3f, over %d points)", t.key,
                                active.get("modelId"), aev.mase, aev.mase_all, aev.points)
                aev = None
    if not cand.passes(min_points):
        log.info("%s: rejected (MASE %.3f, all horizons %.3f, over %d points)", t.key, cand.mase, cand.mase_all, cand.points)
        flat = cand.naive_mae == 0 and cand.points >= min_points
        registry.reject(t.key, dict(meta, reason="not evaluable: the seasonal-naive baseline is exact on the holdout"
                                    if flat else "not better than the seasonal-naive baseline"))
        return None
    if aev is not None and not (cand.mase_all < aev.mase_all):
        log.info("%s: active %s kept (all-horizon MASE %.3f, candidate %.3f)", t.key, active.get("modelId"),
                 aev.mase_all, cand.mase_all)
        registry.reject(t.key, dict(meta, reason="not better than the active model"))
        return None
    rel = _release(t, y, start, registry, algo, params, ev.residuals, clip, meta, auto_promote)
    if rel == VALIDATED:
        _promote(t, y, start, end, phase0, registry, algo, params, ev.residuals, MAX_HORIZON_S, meta, stage=True)
        return None
    if not rel:
        return None
    entry = _promote(t, y, start, end, phase0, registry, algo, params, ev.residuals, MAX_HORIZON_S, meta)
    log.info("%s: promoted %s (%s, MASE %.3f, all horizons %.3f, sha256 %s)", t.key, entry["modelId"], algo, cand.mase,
             cand.mase_all, entry["sha256"][:12])
    return entry


# _release's answer for a candidate that passed every gate while automatic promotion is off: its
# artefact is staged (registry.stage), for shadow evaluation at the AnLF and an operator decision.
VALIDATED = "validated"


def _release(t: data.Target, y, start, registry, algo, params, served_residuals, clip, meta: dict,
             auto_promote: bool | None):
    """The last decision before any promotion (every training path calls it): the strict gate
    (Holt-Winters only: an algorithm it cannot check is refused), then AUTO_PROMOTE. A refused or
    merely validated candidate is recorded; returns whether to promote."""
    if STRICT_GATE:
        if algo != artefact.ALGORITHM:
            registry.reject(t.key, dict(meta, reason=f"the strict gate cannot check {algo}: not promoted"))
            log.info("%s: %s refused: the strict gate checks Holt-Winters only", t.key, algo)
            return False
        g = gate.check(y, start, STEP, SEASON, HOLDOUT, params, clip, disable_below=ANLF_DISABLE_BELOW,
                       served_residuals=served_residuals)
        meta.update(strictGate=g.stats)
        if not g.ok:
            registry.reject(t.key, dict(meta, reason=g.reason))
            log.info("%s: rejected by the strict gate: %s", t.key, g.reason)
            return False
    if not (AUTO_PROMOTE if auto_promote is None else auto_promote):
        registry.reject(t.key, dict(meta, status="validated", reason="validated: passes the promotion gates; staged, not "
                                    "promoted (automatic promotion is disabled; operator: nwdaf_mtlf.promote)"))
        log.info("%s: validated and staged, not promoted: automatic promotion is disabled", t.key)
        return VALIDATED
    return True


def _promote(t: data.Target, y, start, end, phase0, registry, algo, params, residuals, max_horizon_s: int,
             meta: dict, stage: bool = False) -> dict:
    """Build the artefact of the chosen model over the whole history and make it the active
    version of the target's key; with stage, only store it as the key's validated candidate."""
    stamp = end.strftime('%Y%m%dT%H%MZ')
    if algo == gbt.ALGORITHM:
        # Refitted on all the history with the backtested configuration.
        X, Y = gbt.samples(y, phase0, len(y))
        model = gbt.fit(X, Y)
        model_id = f"{t.key}/gbt/{stamp}"
        a = artefact.build_gbt(model_id, t.analytics_id, t.key, STEP, model, max_horizon_s, t.clip_min, t.clip_max,
                               start, end, int(np.sum(~np.isnan(y))))
    else:
        # Final state: the parameters of the backtest, run over the whole history.
        init = hw.initial_state(y, start, STEP, SEASON)
        state, _, _ = hw.run(params, init, y, start, STEP, SEASON)
        model_id = f"{t.key}/hw/{stamp}"
        a = artefact.build(model_id, t.analytics_id, t.key, STEP, SEASON, params, state, residuals, max_horizon_s,
                           t.clip_min, t.clip_max, start, end, int(np.sum(~np.isnan(y))))
    b, sha = artefact.encode(a)
    meta["modelId"] = model_id
    full = dict(meta, analyticsId=t.analytics_id, subject=t.subject, value=t.value)
    if stage:
        return registry.stage(t.key, b, sha, full)
    return registry.promote(t.key, b, sha, full)


# The AnLF's history ends at the current minute (bins are written 10 s after they end), and its
# validity period [now, now + maxHorizonSeconds] overlaps one bin more than its length: it reaches
# up to 2 bins past the horizon validated here (the bins are counted from the end of the data).
# A horizon-limited artefact therefore declares SERVE_MARGIN bins less than the validated horizon.
# A model validated for the whole day keeps the full day (as the default path, whose last bin the
# predictor fills from the baseline for a GBT).
SERVE_MARGIN = 2


def served_seconds(h: int) -> int:
    """maxHorizonSeconds of an artefact validated up to h bins."""
    return MAX_HORIZON_S if h >= SEASON else (h - SERVE_MARGIN) * STEP


def ordered(residuals: list) -> tuple[list, int]:
    """The residual quantiles with q10 <= 0 <= q90, so that the served interval contains the
    point forecast (p10 <= p50 <= p90). A biased model's quantiles can both lie on one side; they
    are widened to 0, never narrowed (the coverage can only grow). Returns them and the number
    widened."""
    out, n = [], 0
    for r in residuals:
        q10, q90 = min(r["q10"], 0.0), max(r["q90"], 0.0)
        n += int(q10 != r["q10"] or q90 != r["q90"])
        out.append(dict(r, q10=q10, q90=q90))
    return out, n


def decide_horizon(y: np.ndarray, start: dt.datetime, end: dt.datetime, t: data.Target, min_points: int = 200,
                   qual=None) -> dict:
    """The horizon-limited decision for one target, shared by training and validate.py: quality,
    served horizon chosen on the selection day, confirmed on the holdout day, out-of-sample
    interval coverage. Returns {"ok", "h", "reason", "meta", "params", "residuals", "ev", "ev_sel"};
    ev and ev_sel are None when the target was not backtested."""
    out = {"ok": False, "h": None, "reason": "", "meta": {"evaluation": "horizon-limited"}, "params": None,
           "residuals": [], "ev": None, "ev_sel": None}
    known = int(np.sum(~np.isnan(y)))
    if qual is not None:
        out["meta"].update(quality=qual.status, qualityStats=qual.stats)
        if not qual.eligible:
            out["reason"] = f"{qual.status}: {qual.reason()}"
            return out
    if len(y) < HL_MIN_BINS or known < HL_MIN_KNOWN:
        out["reason"] = f"observe: {known} known bins, not enough history for a selection and a holdout day"
        return out
    clip = (t.clip_min, t.clip_max)
    holdout_start = end - dt.timedelta(seconds=STEP * HOLDOUT)
    # Selection fold: the day before the holdout, the model fitted on the history before it.
    ev_sel, _ = evaluate.evaluate(y[:-HOLDOUT], start, STEP, SEASON, HOLDOUT, origin_every=HL_ORIGIN_EVERY,
                                  clip_min=clip[0], clip_max=clip[1])
    # Confirmation fold: the holdout day, the model fitted on the history before it.
    ev, params = evaluate.evaluate(y, start, STEP, SEASON, HOLDOUT, origin_every=HL_ORIGIN_EVERY, clip_min=clip[0],
                                   clip_max=clip[1])
    h = horizon.select(ev_sel, HL_MIN_ORIGINS)
    meta = dict(out["meta"], modelId="", algorithm=artefact.ALGORITHM, mase=ev.mase, maseAll=ev.mase_all, mae=ev.mae,
                naiveMae=ev.naive_mae, points=ev.points, params=list(params),
                maseBuckets={str(k): v for k, v in ev.mase_buckets.items()},
                selectionMaseBuckets={str(k): v for k, v in ev_sel.mase_buckets.items()},
                servedHorizonSteps=h, selectedOnTo=artefact.rfc3339(holdout_start), originEvery=HL_ORIGIN_EVERY,
                selectionOrigins={str(k): v for k, v in ev_sel.bucket_origins.items()},
                confirmationOrigins={str(k): v for k, v in ev.bucket_origins.items()})
    out.update(meta=meta, params=params, ev=ev, ev_sel=ev_sel, h=h)
    if h is None:
        out["reason"] = ("not evaluable: the seasonal-naive baseline is exact on the selection day" if ev_sel.naive_mae == 0
                         else "not better than the seasonal-naive baseline at any horizon on the selection day")
        return out
    ok, conf_mase, conf_n = horizon.confirm(ev, h, min_points, HL_MIN_ORIGINS)
    # Interval: the selection day's quantiles, checked on the holdout day (out of sample); the
    # artefact serves the quantiles of both days' errors, ordered around the point forecast.
    cov, cov_n = evaluate.coverage(ev, evaluate.residual_quantiles(ev_sel.errors, h), h, *clip)
    pooled = {b: ev_sel.errors.get(b, []) + ev.errors.get(b, []) for b in BUCKETS}
    residuals, widened = ordered(evaluate.residual_quantiles(pooled, h))
    meta.update(confirmationMase=conf_mase, confirmationPoints=conf_n, servedMase=horizon.served_mase(ev, h),
                coverage80=cov, coverage80Points=cov_n, residualsWidened=widened,
                coverage80Kind="out-of-sample: the selection day's quantiles on the holdout day",
                maxHorizonSeconds=served_seconds(h))
    out.update(ok=ok, residuals=residuals)
    if not ok:
        out["reason"] = f"not confirmed on the holdout day up to {h} bins (MASE {conf_mase:.3f}, {conf_n} points)"
    return out


def train_target_horizon(y: np.ndarray, start: dt.datetime, end: dt.datetime, t: data.Target, registry,
                         min_points: int = 200, use_gbt: bool = False, qual=None):
    """Horizon-limited training of one target (horizon.py): Holt-Winters served up to the horizon
    chosen on the selection day and confirmed on the holdout day. With use_gbt, a GBT that passes
    the full-horizon gate competes on the served MASE. qual: the target's quality.assess. Returns
    the promoted entry or None."""
    d = decide_horizon(y, start, end, t, min_points, qual)
    meta, h, ok, params, residuals = d["meta"], d["h"], d["ok"], d["params"], d["residuals"]
    if d["ev"] is None:
        # Not backtested: a data fault or structure is recorded; waiting for data is not.
        log.info("%s: %s", t.key, d["reason"])
        if not d["reason"].startswith("observe"):
            registry.reject(t.key, dict(meta, reason=d["reason"]))
        return None
    phase0 = int(start.timestamp() // STEP) % SEASON
    clip = (t.clip_min, t.clip_max)
    holdout_start = end - dt.timedelta(seconds=STEP * HOLDOUT)
    algo, served, cand_h = artefact.ALGORITHM, meta.get("servedMase", math.nan), h
    gev = None
    if use_gbt:
        try:
            gev, _ = gbt.evaluate(y, phase0, HOLDOUT, origin_every=HL_ORIGIN_EVERY, clip_min=clip[0], clip_max=clip[1])
        except ValueError as exc:
            log.info("%s: gbt not evaluated: %s", t.key, exc)
        if gev is not None:
            meta.update(gbtMase=gev.mase, gbtMaseAll=gev.mase_all, gbtCoverage80=gev.coverage80, gbtPoints=gev.points)
            # Full horizon only: its served MASE is its all-horizon MASE.
            if gev.passes(min_points) and (not ok or gev.mase_all < served):
                algo, ok, served, cand_h = gbt.ALGORITHM, True, gev.mase_all, SEASON
                meta.update(algorithm=algo, servedHorizonSteps=SEASON, servedMase=gev.mase_all, params=None,
                            maxHorizonSeconds=MAX_HORIZON_S,
                            coverage80=gev.coverage80, coverage80Kind="out-of-sample")
    active = registry.active().get(t.key)
    if active and active.get("algorithm") != gbt.ALGORITHM and active.get("selectedOnTo") and \
            parse_since(active["selectedOnTo"]) > holdout_start:
        log.warning("%s: active %s was selected on data up to %s, after this holdout's start %s: kept, not compared",
                    t.key, active.get("modelId"), active["selectedOnTo"], artefact.rfc3339(holdout_start))
        registry.reject(t.key, dict(meta, reason="the active model was selected on this holdout: no valid comparison"))
        return None
    a_served = None
    if active:
        a_h = active.get("servedHorizonSteps") or SEASON
        try:
            aev = _active_eval(y, start, phase0, active, gev, clip, HL_ORIGIN_EVERY)
        except ValueError as exc:
            log.info("%s: active %s not evaluated: %s", t.key, active.get("modelId"), exc)
            aev = None
        if aev is not None:
            a_ok, a_mase, a_n = horizon.confirm(aev, a_h, min_points, HL_MIN_ORIGINS)
            meta.update(activeServedHorizonSteps=a_h, activeMase=a_mase, activeServedMase=horizon.served_mase(aev, a_h))
            if a_n >= min_points and not a_ok:
                if registry.retire(t.key, active.get("modelUniqueId"), dict(
                        reason="no longer better than the seasonal-naive baseline up to its served horizon",
                        mase=a_mase, points=a_n, servedHorizonSteps=a_h)):
                    log.warning("%s: active %s retired (MASE %.3f up to %d bins, over %d points)", t.key,
                                active.get("modelId"), a_mase, a_h, a_n)
            else:
                # Still better than the baseline, or too few points to tell: the candidate must
                # beat it to replace it.
                a_served = meta["activeServedMase"]
    if not ok:
        log.info("%s: rejected: %s", t.key, d["reason"])
        registry.reject(t.key, dict(meta, reason=d["reason"]))
        return None
    if a_served is not None and not (served < a_served):
        log.info("%s: active %s kept (served MASE %.3f, candidate %.3f)", t.key, active.get("modelId"), a_served, served)
        registry.reject(t.key, dict(meta, reason="not better than the active model"))
        return None
    rel = _release(t, y, start, registry, algo, params, residuals, clip, meta, None)
    if rel == VALIDATED:
        _promote(t, y, start, end, phase0, registry, algo, params, residuals, served_seconds(cand_h), meta, stage=True)
        return None
    if not rel:
        return None
    entry = _promote(t, y, start, end, phase0, registry, algo, params, residuals, served_seconds(cand_h), meta)
    log.info("%s: promoted %s (%s, served up to %d bins, served MASE %.3f, sha256 %s)", t.key, entry["modelId"], algo,
             cand_h, served, entry["sha256"][:12])
    return entry


def ready_at(y: np.ndarray, end: dt.datetime, horizon_limited: bool = False) -> dt.datetime | None:
    """None when y (bins up to end) is long enough to train on; otherwise the earliest run time at
    which it can be: a run at time T reads the bins up to T - 2 min, and every minute adds at most
    one bin (a lower bound: gaps delay it, and the next run then tells again)."""
    known = int(np.sum(~np.isnan(y)))
    if horizon_limited:
        missing = max(HL_MIN_BINS - len(y), HL_MIN_KNOWN - known)
    else:
        missing = max(MIN_DAYS * SEASON - len(y), (MIN_DAYS - 1) * SEASON - known)
    if missing <= 0:
        return None
    return end + dt.timedelta(seconds=STEP * missing) + dt.timedelta(minutes=3)


def run_once(db, registry, now: dt.datetime | None = None, days: int = 35, since: dt.datetime | None = None,
             keys: set | None = None, ready: list | None = None) -> list:
    """since: ignore the history before it (a period whose data does not reflect the network,
    e.g. an outage). keys: train these model keys only (accuracy-triggered retraining).
    ready: gets, for every target whose history is still too short, the time it can be trained."""
    now = now or dt.datetime.now(dt.timezone.utc)
    end = now.replace(second=0, microsecond=0) - dt.timedelta(minutes=2)  # buckets already written
    start = end - dt.timedelta(days=days)
    if since and since > start:
        start = since.replace(second=0, microsecond=0)
    if start >= end:  # since is still ahead: nothing to train on yet
        return []
    promoted = []
    for t in data.targets(db):
        if keys is not None and t.key not in keys:
            continue
        qual = None
        # Both paths read the documents with their subjects: the quality check needs them.
        docs = data.fetch(db, t, start, end, subject=True)
        y = data.grid(docs, t.value, start, end, STEP)
        # Skip the leading part with no data at all.
        first = np.argmax(~np.isnan(y)) if np.any(~np.isnan(y)) else len(y)
        y, s = y[first:], start + dt.timedelta(seconds=STEP * int(first))
        if len(y) == 0:
            continue
        if ready is not None and (r := ready_at(y, end, HORIZON_LIMITED)) is not None:
            ready.append(r)
        try:
            if HORIZON_LIMITED:
                qual = quality.assess(y, quality.doc_faults(docs, t.value), t.clip_min, HL_MIN_BINS, HL_MIN_KNOWN)
                e = train_target_horizon(y, s, end, t, registry, use_gbt=GBT, qual=qual)
            else:
                qual = quality.assess(y, quality.doc_faults(docs, t.value), t.clip_min, MIN_DAYS * SEASON,
                                      (MIN_DAYS - 1) * SEASON)
                e = train_target(y, s, end, t, registry, qual=qual)
        except (ValueError, FloatingPointError) as exc:
            log.warning("%s: %s", t.key, exc)
            continue
        if e:
            promoted.append((t, e))
    return promoted


def parse_since(v: str | None) -> dt.datetime | None:
    if not v:
        return None
    t = dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mongo-url-file", required=True)
    p.add_argument("--database", default="nwdaf")
    p.add_argument("--registry", required=True)
    p.add_argument("--history-since", help="ignore the history before this UTC time (ISO 8601)")
    p.add_argument("--allow-broad-db-credentials", action="store_true",
                   help="accept a MongoDB credential broader than find on <database>.agg_series (development only)")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    import pymongo

    from .registry import Registry
    url = open(args.mongo_url_file).read().strip()
    db = pymongo.MongoClient(url, tz_aware=True)[args.database]
    from . import data
    try:
        status, msg = data.check_least_privilege(db, allow_broad=args.allow_broad_db_credentials)
    except data.BroadCredentials as e:
        raise SystemExit(f"refusing to train: {e}") from e
    (log.info if status == "restricted" else log.warning)("%s", msg)
    run_once(db, Registry(args.registry), since=parse_since(args.history_since))


if __name__ == "__main__":
    main()
