# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The MTLF's database access is read-only and limited to nwdaf.agg_series (find and distinct;
MongoDB authorises distinct by the find action), so a role with only the find action on that
collection suffices. A recording stand-in for the database records every call training (both
modes) and validation make."""
import datetime as dt

import numpy as np
import pytest

from nwdaf_mtlf import data, registry, train, validate


@pytest.fixture(autouse=True)
def _auto_promote(monkeypatch):
    """These tests exercise the promotion mechanism itself, so they run with automatic promotion
    on; its default (off) is tested in tests/test_lifecycle.py."""
    monkeypatch.setattr(train, "AUTO_PROMOTE", True)

START = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)


class Recorder:
    def __init__(self, docs):
        self.calls, self.docs = [], docs

    def __getitem__(self, name):
        rec = self

        class Coll:
            def __getattr__(self, method):
                def call(*args, **kw):
                    rec.calls.append((name, method))
                    if method == "distinct":
                        field, q = args[0], args[1]
                        k = field.split(".", 1)[1]
                        return sorted({d["subject"][k] for d in rec.docs.get(q["series"], []) if k in d["subject"]})
                    if method == "find":
                        q = args[0]
                        lo, hi = q["start"]["$gte"], q["start"]["$lt"]
                        return [d for d in rec.docs.get(q["series"], []) if lo <= d["start"] < hi]
                    raise AssertionError(f"unexpected database call {name}.{method}")
                return call
        return Coll()


def test_only_find_and_distinct_on_agg_series(tmp_path, monkeypatch):
    i = np.arange(5 * 1440)
    y = 30 - 20 * np.cos(2 * np.pi * ((i % 1440) / 60) / 24) + np.random.default_rng(1).normal(0, 1, len(i))
    docs = {"slice_sessions": [{"start": START + dt.timedelta(minutes=int(k)), "subject": {"snssai": "1-010203"},
                                "values": {"sessions_mean": float(v)}} for k, v in zip(i, y)],
            "nf_resource": [{"start": START + dt.timedelta(minutes=int(k)), "subject": {"nfType": "PCF"},
                             "values": {"cpu_cores_mean": float(v) / 1000}} for k, v in zip(i, y)]}
    db = Recorder(docs)
    now = START + dt.timedelta(minutes=len(y) + 2)
    train.run_once(db, registry.Registry(str(tmp_path / "a")), now=now)
    monkeypatch.setattr(train, "HORIZON_LIMITED", True)
    train.run_once(db, registry.Registry(str(tmp_path / "b")), now=now)
    monkeypatch.setattr(train, "HORIZON_LIMITED", False)
    validate.report(db, None, now=now, with_candidates=True)
    assert db.calls and set(db.calls) == {(data.COLLECTION, "distinct"), (data.COLLECTION, "find")}
