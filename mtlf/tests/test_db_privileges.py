# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The MTLF's least-privilege check of its MongoDB credential (data.check_least_privilege): only
find on <database>.agg_series is accepted; the NWDAF's own readWrite user, root, an extra action
or another collection is refused unless explicitly allowed; it reads no data."""

import datetime as dt
import threading

import pymongo
import pytest

from nwdaf_mtlf import data, server

AGG = {"db": "nwdaf", "collection": "agg_series"}


class StatusDB:
    """A database whose connectionStatus reports the given users and privileges; any data access
    fails the test (the check must read none)."""

    def __init__(self, users, privileges, name="nwdaf"):
        self.name = name
        self.users, self.privileges = users, privileges
        self.commands = []

    def command(self, name, **kw):
        self.commands.append((name, kw))
        assert name == "connectionStatus" and kw == {"showPrivileges": True}
        return {"authInfo": {"authenticatedUsers": self.users, "authenticatedUserPrivileges": self.privileges}, "ok": 1}

    def __getitem__(self, name):
        raise AssertionError(f"data read from {name}")


MTLF_USER = [{"user": "nwdaf-mtlf", "db": "nwdaf"}]
RESTRICTED = [{"resource": AGG, "actions": ["find"]}]
# What MongoDB reports for the NWDAF's user (built-in readWrite on database nwdaf), abridged.
NWDAF_READWRITE = [
    {"resource": {"db": "nwdaf", "collection": ""}, "actions": ["find", "insert", "remove", "update", "createIndex"]},
    {"resource": {"db": "nwdaf", "collection": "system.js"}, "actions": ["find", "insert", "remove", "update"]},
]
ROOT = [{"resource": {"anyResource": True}, "actions": ["anyAction"]}, {"resource": {"cluster": True}, "actions": ["shutdown"]}]


def test_restricted_credential_accepted():
    db = StatusDB(MTLF_USER, RESTRICTED)
    status, msg = data.check_least_privilege(db)
    assert status == "restricted" and "nwdaf-mtlf@nwdaf" in msg and "nwdaf.agg_series" in msg
    assert db.commands == [("connectionStatus", {"showPrivileges": True})]


@pytest.mark.parametrize("users,privileges,why", [
    ([{"user": "nwdaf", "db": "nwdaf"}], NWDAF_READWRITE, "the NWDAF's readWrite user"),
    ([{"user": "root", "db": "admin"}], ROOT, "root"),
    (MTLF_USER, [{"resource": AGG, "actions": ["find", "insert"]}], "an extra action on agg_series"),
    (MTLF_USER, RESTRICTED + [{"resource": {"db": "nwdaf", "collection": "prediction_accuracy"}, "actions": ["find"]}],
     "another collection"),
    (MTLF_USER, [{"resource": {"db": "nwdaf", "collection": ""}, "actions": ["find"]}], "the whole database"),
])
def test_broad_credential_refused(users, privileges, why):
    with pytest.raises(data.BroadCredentials, match="grants more than find on nwdaf.agg_series"):
        data.check_least_privilege(StatusDB(users, privileges))
    status, msg = data.check_least_privilege(StatusDB(users, privileges), allow_broad=True)
    assert status == "broad-allowed" and "--allow-broad-db-credentials" in msg, why


def test_privilege_on_another_database_name_refused():
    # The role grants nwdaf.agg_series, but the MTLF reads database nwdaf_test: not its grant.
    with pytest.raises(data.BroadCredentials):
        data.check_least_privilege(StatusDB(MTLF_USER, RESTRICTED, name="nwdaf_test"))


def test_unauthenticated_server():
    status, msg = data.check_least_privilege(StatusDB([], []))
    assert status == "unauthenticated" and "does not apply" in msg


class FakeClient:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def __getitem__(self, name):
        return self.db


def test_startup_refuses_the_nwdaf_credential(monkeypatch):
    monkeypatch.setattr(pymongo, "MongoClient", lambda *a, **kw: FakeClient(StatusDB([{"user": "nwdaf", "db": "nwdaf"}],
                                                                                      NWDAF_READWRITE)))
    with pytest.raises(SystemExit, match="refusing to start"):
        server.startup_privilege_check("mongodb://example.invalid/nwdaf", "nwdaf", allow_broad=False)
    server.startup_privilege_check("mongodb://example.invalid/nwdaf", "nwdaf", allow_broad=True)  # no exit


def test_startup_with_mongodb_unreachable_is_not_fatal():
    # Nothing listens there: a short server-selection timeout, a warning, and the MTLF starts.
    server.startup_privilege_check("mongodb://127.0.0.1:1/?directConnection=true", "nwdaf", allow_broad=False,
                                   timeout_ms=200)


class FakeRegistry:
    def active(self):
        return {}


class FakeService:
    monitor = None
    registry = FakeRegistry()

    def notify(self, keys):
        raise AssertionError("nothing to notify")

    def revoke(self, gone):
        raise AssertionError("nothing to revoke")


def test_training_skipped_with_a_broad_credential(monkeypatch):
    from nwdaf_mtlf import train
    runs = []
    monkeypatch.setattr(train, "run_once", lambda *a, **kw: runs.append(1) or [])
    stop = threading.Event()
    db = StatusDB([{"user": "nwdaf", "db": "nwdaf"}], NWDAF_READWRITE)
    t = threading.Thread(target=server.train_loop, args=(FakeService(), db, dt.timedelta(hours=6), stop))
    t.start()
    for _ in range(100):
        if db.commands:
            break
        threading.Event().wait(0.02)
    stop.set()
    t.join(5)
    assert db.commands and runs == [], "a training run started with the NWDAF's credential"
    # With the restricted credential the run happens.
    stop2 = threading.Event()
    ok = StatusDB(MTLF_USER, RESTRICTED)
    t = threading.Thread(target=server.train_loop, args=(FakeService(), ok, dt.timedelta(hours=6), stop2))
    t.start()
    for _ in range(100):
        if runs:
            break
        threading.Event().wait(0.02)
    stop2.set()
    t.join(5)
    assert runs == [1]
