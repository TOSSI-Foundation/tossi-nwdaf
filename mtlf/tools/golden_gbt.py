#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Write analytics/forecast/testdata/golden_gbt.json: a gbt-quantile model fitted here, a history
ending at the forecast origin, targets, and the clipped q10/q50/q90 this implementation predicts.
The Go test (gbt_test.go) must reproduce them, and refuse the target whose one-day lag is missing:
the cross-language contract of the schema-2 artefact."""

import datetime as dt
import json
import math
import pathlib
import sys

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from nwdaf_mtlf import artefact, gbt  # noqa: E402

STEP, M = 60, gbt.SEASON
start = dt.datetime(2026, 11, 1, 0, 17, tzinfo=dt.timezone.utc)  # phase 17: not on a day boundary
phase0 = int(start.timestamp() // STEP) % M
rng = np.random.default_rng(11)
n = 3 * M + 400
i = np.arange(n)
y = 30 - 20 * np.cos(2 * np.pi * ((i + phase0) % M) / M) + 0.001 * i + rng.normal(0, 2, n)
y[[5, 900, 2000, 2001, n - 3]] = np.nan
miss = n + 700 - 1 - M  # the one-day lag of the refused target (horizon 700)
y[miss] = np.nan
X, Y = gbt.samples(y, phase0, n)
model = gbt.fit(X, Y, rounds=40)
a = artefact.build_gbt("golden-gbt-1", "NSI_LOAD_LEVEL", "NSI_LOAD_LEVEL/1-010203/sessions_mean", STEP, model, 86400,
                       clip_min=0.0, clip_max=45.0)
hs = (1, 2, 17, 60, 61, 333, 1000, 1440)
rows = [gbt.features(y, phase0, n, n + h - 1) for h in hs]
assert all(r is not None for r in rows) and gbt.features(y, phase0, n, n + 700 - 1) is None
P = np.clip(gbt.predict(model, np.asarray(rows)), 0.0, 45.0)
t_of = lambda k: artefact.rfc3339(start + dt.timedelta(minutes=k))  # noqa: E731
out = {
    "artefact": a,
    "history": {"start": artefact.rfc3339(start), "stepSeconds": STEP,
                "values": [None if math.isnan(v) else float(v) for v in y.tolist()]},
    "targets": [t_of(n + h - 1) for h in hs],
    "expected": {"lo": P[:, 0].tolist(), "mean": P[:, 1].tolist(), "hi": P[:, 2].tolist()},
    "refused": t_of(n + 700 - 1),
}
dst = pathlib.Path(__file__).resolve().parents[2] / "analytics/forecast/testdata/golden_gbt.json"
dst.write_text(json.dumps(out, separators=(",", ":")) + "\n")
print(dst, len(Y), "samples", P[:, 1].round(3).tolist())
