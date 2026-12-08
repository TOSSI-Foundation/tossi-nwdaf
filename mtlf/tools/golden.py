#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Write analytics/forecast/testdata/golden_hw.json: a model fitted here, a continuation of its
history and the forecasts this implementation makes. The Go test (golden_test.go) must reproduce
them: the cross-language contract of the model artefact."""

import datetime as dt
import json
import math
import pathlib
import sys

import numpy as np

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from nwdaf_mtlf import artefact, hw  # noqa: E402

STEP, M = 60, 1440
start = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)
rng = np.random.default_rng(7)


def value(i):
    t = start + dt.timedelta(minutes=i)
    h = t.hour + t.minute / 60
    return 30 - 20 * math.cos(2 * math.pi * h / 24) + 0.002 * i + rng.normal(0, 1.5)


n_train, n_more = 3 * M, 180
y = np.array([value(i) for i in range(n_train + n_more)])
y[100] = np.nan
y[n_train + 30] = np.nan  # a missing bin in the continuation too
params, state, _ = hw.fit(y[:n_train], start, STEP, M)
a = artefact.build("golden-1", "NF_LOAD", "NF_LOAD/AMF/load_mean", STEP, M, params, state,
                   [{"maxHorizonSteps": 60, "q10": -2.0, "q90": 2.0}], 86400)
cont = y[n_train:]
st, _, _ = hw.run(params, state, cont, state.time, STEP, M)
t_end = int(st.time.timestamp())
targets = [t_end + k * STEP for k in (0, 1, 59, 600)]
expected = hw.forecast(params, st, targets, STEP, M).tolist()
out = {
    "artefact": a,
    "history": {"start": artefact.rfc3339(state.time), "stepSeconds": STEP,
                "values": [None if math.isnan(v) else v for v in cont.tolist()]},
    "targets": [artefact.rfc3339(dt.datetime.fromtimestamp(t, dt.timezone.utc)) for t in targets],
    "expected": expected,
}
dst = pathlib.Path(__file__).resolve().parents[2] / "analytics/forecast/testdata/golden_hw.json"
dst.write_text(json.dumps(out, indent=1) + "\n")
print(dst, params, expected)
