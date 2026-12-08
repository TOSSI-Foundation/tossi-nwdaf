# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Data-quality eligibility of a training target (horizon-limited training and validate.py).

A target is classified, from its stored documents and their one-minute grid, as:

  eligible     worth a forecasting model: the backtest then decides whether one is served;
  ineligible   a data fault, or a series no continuous forecasting model can improve on;
  observe      not decidable yet: too short, too incomplete or no recent data. Training waits.

Nothing is filled or interpolated: missing bins stay missing (the backtest skips them), and the
AnLF's seasonal-naive baseline keeps answering every target that has no model.

Data faults (ineligible):
  duplicate     two documents for the same bin and the same full subject. The aggregator writes
                a bin once per subject; data.grid would silently average a duplicate.
  non-finite    a value that is not a finite number.
  negative      a negative value of a non-negative quantity (the target's clip_min is 0): a
                counter reset or a collector fault. Resets are handled where counters are read
                (corekpi); a negative per-minute aggregate is not a measurement.

Structure (ineligible; the baseline keeps answering):
  constant zero, constant  a single value: the seasonal-naive baseline is exact.
  two-valued    at most two distinct values (e.g. an NF_LOAD series of 0 and 1): a state or event
                series. Its analytics is a probability or an event rate, not a continuous
                forecast, whose interval and MASE are meaningless on it.
  near-flat     one value in at least NEAR_FLAT_SHARE of the known bins.
  baseline exact  the seasonal-naive forecast equals the value in at least BASELINE_EXACT_SHARE
                of the last day's bins: a naturally stable series the baseline already predicts;
                a model's MASE there is 0/0 or dominated by a few bins.

Readiness (observe):
  short         fewer bins than the training procedure needs (min_bins, min_known).
  incomplete    fewer than MIN_KNOWN_SHARE of the bins known.
  gap           a gap longer than MAX_RECENT_GAP bins in the last RECENT_BINS bins (the days
                the selection and the holdout are scored on).
  stale         the last known bin more than MAX_STALE bins before the end: the series stopped.

Thresholds, from the history of a test deployment (every target the MTLF reads):
  healthy series are 100 % known with single-bin gaps; the UPF usage series is 93.3 % known, in
  about 400 gaps of 1-2 bins (Nupf report cadence); NF_LOAD is 75-87 % known because of one gap
  of up to 1,485 bins (a day without load in the NRF profiles). MIN_KNOWN_SHARE 0.9 keeps the
  first and holds the last. A one-hour gap removes a whole 60-bin origin interval of the backtest
  (origins every 60 bins): MAX_RECENT_GAP is 60. The history is written 10 s after a bin ends, and
  the nf_load bins up to a minute later (series.DefaultNRFLag): MAX_STALE 10 bins leaves room for
  both. NEAR_FLAT_SHARE and BASELINE_EXACT_SHARE 0.99: with a 1,440-bin holdout, fewer than 15
  bins would carry the whole comparison.
"""

from __future__ import annotations

import collections
import dataclasses
import math

import numpy as np

ELIGIBLE, INELIGIBLE, OBSERVE = "eligible", "ineligible", "observe"

MIN_KNOWN_SHARE = 0.9
RECENT_BINS = 2 * 1440
MAX_RECENT_GAP = 60
MAX_STALE = 10
NEAR_FLAT_SHARE = 0.99
BASELINE_EXACT_SHARE = 0.99
SEASON = 1440


@dataclasses.dataclass
class Quality:
    status: str
    reasons: list
    stats: dict

    @property
    def eligible(self) -> bool:
        return self.status == ELIGIBLE

    def reason(self) -> str:
        return "; ".join(self.reasons)


def doc_faults(docs, value: str) -> dict:
    """Counts of the document-level faults: duplicates (same bin, same full subject), non-finite
    values, documents without the value."""
    seen = collections.Counter()
    nonfinite = novalue = 0
    for d in docs:
        seen[(d["start"], tuple(sorted((d.get("subject") or {}).items())))] += 1
        v = (d.get("values") or {}).get(value)
        if v is None:
            novalue += 1
        elif not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v):
            nonfinite += 1
    return {"duplicates": sum(c - 1 for c in seen.values() if c > 1), "nonFinite": nonfinite, "withoutValue": novalue}


def _gaps(known: np.ndarray) -> list:
    """Lengths of the runs of missing bins, the trailing run last (0 when the series ends known)."""
    runs, r = [], 0
    for k in known:
        if k:
            if r:
                runs.append(r)
            r = 0
        else:
            r += 1
    return runs + [r]


def assess(y: np.ndarray, faults: dict | None = None, clip_min: float | None = 0.0, min_bins: int = 0,
           min_known: int = 0, season: int = SEASON) -> Quality:
    """Classify y (one-minute bins up to the end of the history, NaN missing; non-finite values in
    faults, not in y). faults: doc_faults of the documents y was built from."""
    faults = faults or {}
    known = np.isfinite(y)  # an infinite bin (a non-finite value) is counted in faults, not as data
    kn = y[known]
    n, k = len(y), int(known.sum())
    gaps = _gaps(known)
    trailing = gaps[-1]
    recent_gaps = _gaps(known[-RECENT_BINS:])
    st = {"bins": n, "knownBins": k, "knownShare": round(k / n, 4) if n else 0.0,
          "longestGap": max(gaps[:-1] + [trailing]) if n else 0, "longestRecentGap": max(recent_gaps) if n else 0,
          "staleBins": trailing, "distinct": int(len(np.unique(kn))) if k else 0, **faults}
    bad, structure, wait = [], [], []
    if faults.get("duplicates"):
        bad.append(f"{faults['duplicates']} duplicate documents for a bin and subject")
    if faults.get("nonFinite"):
        bad.append(f"{faults['nonFinite']} non-finite values")
    if clip_min is not None and k and (neg := int(np.sum(kn < clip_min))):
        bad.append(f"{neg} values below {clip_min:g}: a counter reset or a collector fault")
        st["belowMin"] = neg
    if k:
        values, counts = np.unique(kn, return_counts=True)
        mode_share = float(counts.max() / k)
        st["modeShare"] = round(mode_share, 4)
        if len(values) == 1:
            structure.append("constant zero: nothing to forecast" if values[0] == 0
                             else f"constant {values[0]:g}: the seasonal-naive baseline is exact")
        elif len(values) == 2:
            structure.append(f"two-valued ({values[0]:g}/{values[1]:g}): a state series, for an event or "
                             "probability analytics, not a continuous forecast")
        elif mode_share >= NEAR_FLAT_SHARE:
            structure.append(f"near-flat: one value in {mode_share:.1%} of the known bins")
        else:
            last = y[-season:]
            prev = y[-2 * season:-season] if n >= 2 * season else np.full(0, np.nan)
            if len(prev) == len(last):
                both = ~np.isnan(last) & ~np.isnan(prev)
                if both.any():
                    exact = float(np.mean(last[both] == prev[both]))
                    st["baselineExactShare"] = round(exact, 4)
                    if exact >= BASELINE_EXACT_SHARE:
                        structure.append(f"baseline exact on {exact:.1%} of the last day: the seasonal-naive "
                                         "baseline already predicts it")
    if n < min_bins or k < min_known:
        wait.append(f"{k} known of {n} bins, {min_bins} bins and {min_known} known needed")
    if n and k / n < MIN_KNOWN_SHARE:
        wait.append(f"{k / n:.1%} of the bins known (< {MIN_KNOWN_SHARE:.0%})")
    if n and st["longestRecentGap"] > MAX_RECENT_GAP:
        wait.append(f"a gap of {st['longestRecentGap']} bins in the last {RECENT_BINS} (> {MAX_RECENT_GAP})")
    if trailing > MAX_STALE:
        wait.append(f"no data for the last {trailing} bins (> {MAX_STALE}): the series stopped")
    if bad or structure:
        return Quality(INELIGIBLE, bad + structure + wait, st)
    if wait:
        return Quality(OBSERVE, wait, st)
    return Quality(ELIGIBLE, [], st)
