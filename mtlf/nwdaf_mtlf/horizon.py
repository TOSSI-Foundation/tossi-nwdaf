# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Horizon-limited serving (off by default; server --horizon-limited).

A model is served only up to the horizon where it was shown, out of sample, to beat the
seasonal-naive baseline. Beyond it the AnLF answers with the baseline: a period that ends after
the artefact's maxHorizonSeconds is predicted by the baseline as a whole (analytics/forecast
Predictor), so the 24 h prediction contract is kept.

The full-horizon gate (Evaluation.passes) asks one model to beat the baseline both up to 1 h and
over every horizon up to a day. A model that is much better at minutes ahead and worse at hours
ahead is then refused everywhere.

Two chronological folds; no value is used both to choose and to judge:

  selection fold    the day before the last (the model fitted on the history before it). The
                    served horizon H is the longest bucket b such that the model's MASE is < 1
                    in every horizon bucket up to b, each on its own.
  confirmation fold the last day (the model fitted on the history before it, as train.evaluate
                    does). The MASE must be < 1 in every bucket up to H, with at least
                    min_points points up to H. A model that fails at H is rejected, not cut
                    shorter: choosing a shorter H on this fold would tune on the holdout.

Origins every ORIGIN_EVERY = 13 bins (train.HL_ORIGIN_EVERY), at least MIN_ORIGINS per bucket. 13 is
coprime with the 15- and 60-minute cycles of the traffic: origins every 60 bins all fall on one
phase of a 15-minute cycle. Slice series that change every 15 minutes would then be judged at
one phase only, chosen by the minute training ran, although a model's short-horizon MASE can vary
strongly with the phase. The origins of one bucket, not its points, are the evidence (the points
of an origin are correlated): a pooled minimum of points could let a short bucket stand on a few
origins.

Each bucket on its own, not the MASE over all horizons up to b: the AnLF serves the model for any
period that ends within H, also one that starts hours ahead, so the model must be the better one at
each horizon it serves. Cheap short horizons must not carry a bucket where it is worse.

Intervals: the 10 % and 90 % error quantiles per bucket come from the selection fold's errors.
Their coverage is measured on the confirmation fold (out of sample). The artefact serves the
quantiles of both folds' errors (two days).

Served MASE: over all horizons up to a day, the model's errors up to H and the baseline's beyond
(what a consumer gets). Candidates and the active model are compared by it; for H = a day it is
the all-horizon MASE (Evaluation.mase_all).
"""

from __future__ import annotations

import math

from .evaluate import BUCKETS, Evaluation

# Spacing of backtest origins, in bins, for horizon-limited training and the rolling evaluation:
# coprime with the traffic's 15- and 60-minute cycles, so that the origins fall on every phase of
# them (a spacing of 15 or 60 puts every origin on one phase).
ORIGIN_EVERY = 13


def _ratio(model: float, naive: float, n: int) -> float:
    if n == 0:
        return math.nan
    if naive == 0:
        # The baseline is exact (a flat series): no evidence that a model is better (as _mase).
        return math.nan if model == 0 else math.inf
    return model / naive


def cumulative_mase(ev: Evaluation, upto: int) -> tuple[float, int]:
    """MASE over the horizons up to upto (bins), and its number of points."""
    sm = sn = 0.0
    n = 0
    for b in BUCKETS:
        if b > upto:
            break
        s = ev.bucket_sums.get(b)
        if s:
            sm, sn, n = sm + s[0], sn + s[1], n + s[2]
    return _ratio(sm, sn, n), n


def _buckets_beat(ev: Evaluation, upto: int, min_origins: int = 0) -> bool:
    """Whether the MASE of every bucket <= upto, each on its own, is finite and < 1 (and every
    such bucket has points from at least min_origins forecast origins)."""
    for b in BUCKETS:
        if b > upto:
            break
        s = ev.bucket_sums.get(b)
        if not s or ev.bucket_origins.get(b, 0) < min_origins:
            return False
        m = _ratio(*s)
        if not (math.isfinite(m) and m < 1):
            return False
    return True


def select(ev: Evaluation, min_origins: int = 0) -> int | None:
    """The served horizon chosen on the selection fold (bins), or None when the model does not
    beat the baseline even at the shortest bucket."""
    best = None
    for b in BUCKETS:
        if not _buckets_beat(ev, b, min_origins):
            break
        best = b
    return best


def confirm(ev: Evaluation, upto: int, min_points: int = 200, min_origins: int = 0) -> tuple[bool, float, int]:
    """(confirmed, MASE up to upto, points up to upto) on the confirmation fold."""
    m, n = cumulative_mase(ev, upto)
    return (n >= min_points and _buckets_beat(ev, upto, min_origins)), m, n


def served_mase(ev: Evaluation, upto: int) -> float:
    """MASE over every horizon of the evaluation, the model serving up to upto and the baseline
    beyond (the baseline's error ratio there is 1)."""
    sm = sn = 0.0
    n = 0
    for b, (model, naive, k) in ev.bucket_sums.items():
        sn += naive
        sm += model if b <= upto else naive
        n += k
    return _ratio(sm, sn, n)
