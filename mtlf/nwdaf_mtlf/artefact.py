# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The model artefact (schema 1) the Go AnLF evaluates (analytics/forecast Artefact)."""

from __future__ import annotations

import datetime as dt
import hashlib
import json

ALGORITHM = "holt-winters-additive"


def rfc3339(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build(model_id: str, analytics_id: str, key: str, step: int, m: int, params, state, residuals,
          max_horizon_s: int, clip_min=None, clip_max=None, trained_from=None, trained_to=None, samples=0) -> dict:
    a = {
        "schema": 1,
        "modelId": model_id,
        "analyticsId": analytics_id,
        "key": key,
        "algorithm": ALGORITHM,
        "stepSeconds": step,
        "seasonSteps": m,
        "params": {"alpha": params[0], "beta": params[1], "gamma": params[2]},
        "state": {"time": rfc3339(state.time), "level": float(state.level), "trend": float(state.trend),
                  "seasonal": [float(v) for v in state.seasonal]},
        "residuals": residuals,
        "maxHorizonSeconds": max_horizon_s,
    }
    if clip_min is not None:
        a["clipMin"] = clip_min
    if clip_max is not None:
        a["clipMax"] = clip_max
    if trained_from is not None:
        a["trainedFrom"] = rfc3339(trained_from)
    if trained_to is not None:
        a["trainedTo"] = rfc3339(trained_to)
    if samples:
        a["samples"] = samples
    return a


def encode(a: dict) -> tuple[bytes, str]:
    """The artefact bytes and their SHA-256 (hex): the artefact is served under its digest, so
    the AnLF can verify what it fetched."""
    b = json.dumps(a, separators=(",", ":"), sort_keys=True).encode()
    return b, hashlib.sha256(b).hexdigest()


def build_gbt(model_id: str, analytics_id: str, key: str, step: int, model: list, max_horizon_s: int,
              clip_min=None, clip_max=None, trained_from=None, trained_to=None, samples=0) -> dict:
    """Schema 2: gradient-boosted quantile trees (gbt.py), evaluated by analytics/forecast/gbt.go."""
    from . import gbt
    a = {
        "schema": 2,
        "modelId": model_id,
        "analyticsId": analytics_id,
        "key": key,
        "algorithm": gbt.ALGORITHM,
        "stepSeconds": step,
        "seasonSteps": gbt.SEASON,
        "features": list(gbt.FEATURES),
        "windowHalfSteps": gbt.WINDOW,
        "levelSteps": gbt.LEVEL,
        "quantiles": [{"q": m["q"], "init": m["init"], "learningRate": m["learningRate"],
                       "trees": [{k: list(t[k]) for k in ("feature", "threshold", "left", "right", "value")} for t in m["trees"]]}
                      for m in model],
        "maxHorizonSeconds": max_horizon_s,
    }
    if clip_min is not None:
        a["clipMin"] = clip_min
    if clip_max is not None:
        a["clipMax"] = clip_max
    if trained_from is not None:
        a["trainedFrom"] = rfc3339(trained_from)
    if trained_to is not None:
        a["trainedTo"] = rfc3339(trained_to)
    if samples:
        a["samples"] = samples
    return a
