# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Holt-Winters additive models (ETS(A,A,A)) with the exact equations of the Go evaluator.

The Go AnLF evaluates the artefacts this module writes (analytics/forecast/models.go):

    l_t = a (y_t - s_{t-m}) + (1 - a)(l_{t-1} + b_{t-1})
    b_t = b (l_t - l_{t-1}) + (1 - b) b_{t-1}
    s_t = g (y_t - l_t) + (1 - g) s_{t-m}
    yhat_{t+h} = l_t + h b_t + s_{t+h-m}

A missing observation (NaN) advances the state without an update: l_t = l_{t-1} + b_{t-1}.
The seasonal index of a bin starting at t is (unix(t) // step) % m, the same in both languages.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import itertools
import math

import numpy as np

ALPHAS = (0.02, 0.05, 0.1, 0.2, 0.35, 0.5)
BETAS = (0.0, 0.005, 0.02)
GAMMAS = (0.02, 0.05, 0.1, 0.2, 0.35)


@dataclasses.dataclass
class State:
    level: float
    trend: float
    seasonal: np.ndarray  # by phase, length m
    time: dt.datetime  # end of the last bin included


def phase(start_unix: int, step: int, m: int) -> int:
    return (start_unix // step) % m


def initial_state(y: np.ndarray, start: dt.datetime, step: int, m: int) -> State:
    """Level and trend from the first two seasons, seasonal deviations by phase (NaN-aware)."""
    if len(y) < 2 * m:
        raise ValueError("at least two seasons of data are needed")
    s1, s2 = y[:m], y[m:2 * m]
    l1, l2 = np.nanmean(s1), np.nanmean(s2)
    if math.isnan(l1) or math.isnan(l2):
        raise ValueError("a season without data")
    seasonal = np.zeros(m)
    t0 = int(start.timestamp())
    first = np.vstack([s1 - l1, s2 - l2])
    dev = np.nanmean(first, axis=0)
    dev = np.where(np.isnan(dev), 0.0, dev)
    for i in range(m):
        seasonal[phase(t0 + i * step, step, m)] = dev[i]
    # State before the first bin, so that filtering the whole series starts from bin 0.
    return State(level=float(l1), trend=float((l2 - l1) / m), seasonal=seasonal, time=start)


def run(params, state: State, y: np.ndarray, start: dt.datetime, step: int, m: int, sse_from: int = 0):
    """Filter y (bins from start) from state; returns the new state and the one-step SSE."""
    a, b, g = params
    level, trend = state.level, state.trend
    seasonal = state.seasonal.copy()
    t0 = int(start.timestamp())
    sse, n = 0.0, 0
    for i, v in enumerate(y):
        p = phase(t0 + i * step, step, m)
        if math.isnan(v):
            level += trend
            continue
        if i >= sse_from:
            e = v - (level + trend + seasonal[p])
            sse += e * e
            n += 1
        prev = level
        level = a * (v - seasonal[p]) + (1 - a) * (level + trend)
        trend = b * (level - prev) + (1 - b) * trend
        seasonal[p] = g * (v - level) + (1 - g) * seasonal[p]
    end = start + dt.timedelta(seconds=step * len(y))
    return State(level, trend, seasonal, end), sse, n


def forecast(params, state: State, targets_unix, step: int, m: int) -> np.ndarray:
    """Forecast the bins starting at targets_unix (>= state.time)."""
    t = int(state.time.timestamp())
    out = []
    for target in targets_unix:
        h = max(1, (target - t) // step + 1)
        out.append(state.level + h * state.trend + state.seasonal[phase(target, step, m)])
    return np.asarray(out)


def fit(y: np.ndarray, start: dt.datetime, step: int, m: int):
    """Grid search of (alpha, beta, gamma) minimising the one-step SSE after the two
    initialisation seasons. Returns (params, final state, rmse)."""
    init = initial_state(y, start, step, m)
    best = None
    for params in itertools.product(ALPHAS, BETAS, GAMMAS):
        st, sse, n = run(params, init, y, start, step, m, sse_from=2 * m)
        if n == 0:
            continue
        if best is None or sse < best[2]:
            best = (params, st, sse, n)
    if best is None:
        raise ValueError("no observations after the initialisation seasons")
    params, st, sse, n = best
    return params, st, math.sqrt(sse / n)
