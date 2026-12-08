# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Model lifecycle safety: automatic promotion off by default, the data-quality gate on the
default training path, the validity lease and the revocation of a retired model."""

import datetime as dt
import http.server
import json
import threading

import numpy as np

from nwdaf_mtlf import data, quality, registry, server, train

START = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)
AMF = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)


def daily(days, seed=1):
    rng = np.random.default_rng(seed)
    t = np.arange(days * 1440)
    return 50 + 20 * np.sin(2 * np.pi * t / 1440) + rng.normal(0, 1.0, len(t))


def zero_one(days, seed=2):
    """Shaped like the NF_LOAD/AMF/load_mean of a lightly loaded AMF: integer load percent, 0 in
    about 98 % of the bins, 1 in the others (synthetic data)."""
    rng = np.random.default_rng(seed)
    return (rng.random(days * 1440) < 0.02).astype(float)


def end_of(y):
    return START + dt.timedelta(minutes=len(y))


def test_automatic_promotion_is_off_by_default(tmp_path):
    assert train.AUTO_PROMOTE is False
    reg = registry.Registry(str(tmp_path))
    y = daily(5)
    assert train.train_target(y, START, end_of(y), AMF, reg) is None
    assert reg.active() == {}
    rec = json.loads((tmp_path / "index.json").read_text())["keys"][AMF.key]["lastRejected"]
    assert rec["status"] == "validated" and rec["mase"] < 1 and "automatic promotion is disabled" in rec["reason"]
    # The same candidate is promoted only when promotion is asked for.
    assert train.train_target(y, START, end_of(y), AMF, reg, auto_promote=True) is not None


def test_a_zero_one_series_is_ineligible_and_its_active_model_retired(tmp_path):
    y = zero_one(6)
    q = quality.assess(y, {}, 0.0, train.MIN_DAYS * train.SEASON, (train.MIN_DAYS - 1) * train.SEASON)
    assert q.status == quality.INELIGIBLE and "two-valued" in q.reason()
    reg = registry.Registry(str(tmp_path))
    # A model promoted earlier, without the data-quality gate: retired by the next run.
    e = reg.promote(AMF.key, b"{}", "c" * 64, {"modelId": "m-old"})
    assert train.train_target(y, START, end_of(y), AMF, reg, qual=q, auto_promote=True) is None
    assert reg.active() == {}
    k = json.loads((tmp_path / "index.json").read_text())["keys"][AMF.key]
    assert k["lastRetired"]["modelUniqueId"] == e["modelUniqueId"] and "ineligible" in k["lastRetired"]["reason"]
    assert k["lastRejected"]["quality"] == quality.INELIGIBLE


class FakeDB:
    """agg_series with find (projection ignored) and distinct, as run_once reads it."""

    def __init__(self, docs):
        self.docs = docs

    def __getitem__(self, name):
        return self

    def distinct(self, field, q):
        if q.get("series") != "nf_load" or field != "subject.nfType":
            return []
        return sorted({d["subject"]["nfType"] for d in self.docs})

    def find(self, q, proj=None):
        out = []
        for d in self.docs:
            if d["series"] != q["series"] or not (q["start"]["$gte"] <= d["start"] < q["start"]["$lt"]):
                continue
            if any(d["subject"].get(k.split(".", 1)[1]) != v for k, v in q.items() if k.startswith("subject.")):
                continue
            out.append(d)
        return out


def test_run_once_applies_the_quality_gate_on_the_default_path(tmp_path):
    now = START + dt.timedelta(days=6, minutes=2)
    y = zero_one(6)
    docs = [{"series": "nf_load", "subject": {"nfType": "AMF", "nfInstanceId": "i1"},
             "start": START + dt.timedelta(minutes=i), "values": {"load_mean": float(v), "load_max": float(v)}}
            for i, v in enumerate(y)]
    reg = registry.Registry(str(tmp_path))
    assert train.run_once(FakeDB(docs), reg, now=now, since=START) == []
    keys = json.loads((tmp_path / "index.json").read_text())["keys"]
    assert {k: v["lastRejected"]["quality"] for k, v in keys.items()} == {
        "NF_LOAD/AMF/load_mean": "ineligible", "NF_LOAD/AMF/load_max": "ineligible"}


class Collect(http.server.BaseHTTPRequestHandler):
    posts = []

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        Collect.posts.append(json.loads(self.rfile.read(n)))
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *a):
        pass


def parse(t):
    return dt.datetime.strptime(t, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


def test_offered_models_carry_a_lease_and_retired_ones_are_revoked(tmp_path):
    httpd = http.server.HTTPServer(("127.0.0.1", 0), Collect)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    Collect.posts = []
    reg = registry.Registry(str(tmp_path))
    svc = server.Service(reg, "http://nwdaf-mtlf:8080")
    e = reg.promote(AMF.key, b"{}", "d" * 64, {"modelId": "m1"})
    body = {"mLEventSubscs": [{"mLEvent": "NF_LOAD", "mLEventFilter": {"nfTypes": ["AMF"]}}],
            "notifUri": f"http://127.0.0.1:{httpd.server_port}/cb"}
    status, resp, _ = svc.create(body)
    assert status == 201
    vp = resp["mLEventNotifs"][0]["validityPeriod"]
    now = dt.datetime.now(dt.timezone.utc)
    assert vp["startTime"] == e["promotedAt"]
    assert abs(parse(vp["stopTime"]) - (now + server.LEASE)) < dt.timedelta(seconds=5)
    # Retired: notified once more, the same artefact and modelUniqueId, validity ended at once.
    assert reg.retire(AMF.key, e["modelUniqueId"], {"reason": "x"})
    at = dt.datetime.now(dt.timezone.utc)
    svc.revoke({AMF.key: e}, at)
    n = Collect.posts[-1]["eventNotifs"][0]
    assert n["modelUniqueId"] == e["modelUniqueId"] and n["mLFileAddr"]["mLModelUrl"].endswith("d" * 64 + ".json")
    assert parse(n["validityPeriod"]["stopTime"]) <= at
    # No longer offered by a new subscription.
    _, resp, _ = svc.create(body)
    assert "mLEventNotifs" not in resp
    svc.revoke({})  # nothing retired: nothing sent
    assert len(Collect.posts) == 1
    httpd.shutdown()


# --- Nnwdaf_MLModelMonitor_Register / _Deregister ------------------------------------------------

CONSUMER = "5a1c0b5e-1d2c-4f3a-9b8e-7d6c5b4a3f21"


def test_registrations_create_dedupe_persist_and_delete(tmp_path):
    from nwdaf_mtlf import registrations
    r = registrations.Registrations(tmp_path, "http://nwdaf-mtlf:8080")
    s, body, h = r.create({"consumerId": CONSUMER, "modelId": 7})
    assert s == 201 and body["modelId"] == 7 and h["location"].startswith("http://nwdaf-mtlf:8080" + registrations.PATH + "/")
    s2, _, h2 = r.create({"consumerId": CONSUMER, "modelId": 7})  # a retry, or the AnLF after a restart
    assert s2 == 201 and h2["location"] == h["location"] and len(r.regs) == 1
    s3, _, h3 = r.create({"consumerSetId": "set-a", "modelId": 7})  # another consumer: its own
    assert s3 == 201 and h3["location"] != h["location"]
    assert registrations.Registrations(tmp_path, "http://x").models() == {7}  # survives a restart
    rid = h["location"].rsplit("/", 1)[1]
    assert r.delete(rid) == 204 and r.delete(rid) == 404
    for bad in ({"modelId": 7}, {"consumerId": CONSUMER, "consumerSetId": "s", "modelId": 7},
                {"consumerId": "not-a-uuid", "modelId": 7}, {"consumerId": CONSUMER, "modelId": -1},
                {"consumerId": CONSUMER, "modelId": True}, {"consumerId": CONSUMER, "modelId": 7, "tgtUe": {"anyUe": True}},
                {"consumerId": CONSUMER, "modelId": 7, "modelAccuInd": True}, []):
        assert r.create(bad)[0] == 400, bad


def test_registration_routes_and_the_monitor_follows_the_registrations(tmp_path):
    from nwdaf_mtlf import monitor, registrations
    reg = registry.Registry(str(tmp_path))
    regs = registrations.Registrations(reg.root, "http://nwdaf-mtlf:8080")
    mon = monitor.Monitor(reg, "http://anlf.example:29520", "http://nwdaf-mtlf:8080", registrations=regs)
    svc = server.Service(reg, "http://nwdaf-mtlf:8080", monitor=mon, registrations=regs)
    a = reg.promote(AMF.key, b"{}", "e" * 64, {"modelId": "m1"})
    reg.promote("NF_LOAD/SMF/load_mean", b"{}", "f" * 64, {"modelId": "m2"})
    assert mon.active_ids() == {}  # active but not registered: not monitored (clause 6.2E.3.3 step 0)
    s, body, h = svc.route("POST", registrations.PATH, json.dumps({"consumerId": CONSUMER, "modelId": a["modelUniqueId"]}).encode())
    assert s == 201 and "location" in h
    assert mon.active_ids() == {a["modelUniqueId"]: AMF.key}
    rid = h["location"].rsplit("/", 1)[1]
    assert svc.route("DELETE", registrations.PATH + "/" + rid, b"")[0] == 204
    assert svc.route("DELETE", registrations.PATH + "/" + rid, b"")[0] == 404
    assert svc.route("POST", registrations.PATH, b"{")[0] == 400
    assert mon.active_ids() == {}
    # Without registrations (--monitor-unregistered): every active model.
    assert len(monitor.Monitor(reg, "http://anlf.example:29520", "http://nwdaf-mtlf:8080").active_ids()) == 2


# --- the strict gate (gate.py) --------------------------------------------------------------------

def test_wilson_bounds():
    from nwdaf_mtlf import gate
    lo, hi = gate.wilson(30, 3)
    assert abs(lo - 0.0346) < 1e-3 and abs(hi - 0.2562) < 1e-3
    assert gate.wilson(0, 0) == (0.0, 1.0)


def test_paired_bootstrap_at_parity_and_better():
    from nwdaf_mtlf import gate
    rng = np.random.default_rng(3)
    naive = rng.uniform(1, 2, size=(24, 1))
    same = np.hstack([naive, naive, naive, naive])
    assert abs(gate.mase_upper(same, 0, 1) - 1.0) < 1e-9  # paired: a model equal to the baseline is at 1 exactly
    better = np.hstack([0.5 * naive, naive, 0.5 * naive, naive])
    assert gate.mase_upper(better, 0, 1) < 1
    zero = np.zeros((24, 4))
    assert gate.mase_upper(zero, 0, 1) == float("inf")  # an exact baseline is no evidence


def _fit(y):
    t_end = START + dt.timedelta(minutes=len(y))
    from nwdaf_mtlf import evaluate
    ev, params = evaluate.evaluate(y, START, 60, 1440, 1440, clip_min=0.0, clip_max=100.0)
    return ev, params, t_end


def test_strict_gate_passes_a_daily_series_and_refuses_a_zero_one_series():
    from nwdaf_mtlf import gate
    y = daily(6)
    ev, params, _ = _fit(y)
    r = gate.check(y, START, 60, 1440, 1440, params, (0.0, 100.0))
    assert r.ok, r.reason
    assert r.stats["maseUpper"] < 1 and min(r.stats["anlfLower_out-of-sample"].values()) >= 0.5
    z = zero_one(6)
    ev, params, _ = _fit(z)
    r = gate.check(z, START, 60, 1440, 1440, params, (0.0, 100.0))
    assert not r.ok, r.stats  # even where the quality gate were bypassed


def test_strict_gate_fails_safe_without_a_selection_day():
    from nwdaf_mtlf import gate
    y = daily(4)
    ev, params, _ = _fit(y)
    r = gate.check(y, START, 60, 1440, 1440, params, (0.0, 100.0))
    assert not r.ok and "out-of-sample" in r.reason


def test_revocation_only_to_registered_consumers(tmp_path):
    """An older NWDAF ignores validityPeriod and would install a revoked model again: the MTLF
    revokes only on the subscriptions of consumers that registered (notifCorreId = consumerId)."""
    from nwdaf_mtlf import registrations
    httpd = http.server.HTTPServer(("127.0.0.1", 0), Collect)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    Collect.posts = []
    reg = registry.Registry(str(tmp_path))
    regs = registrations.Registrations(reg.root, "http://nwdaf-mtlf:8080")
    svc = server.Service(reg, "http://nwdaf-mtlf:8080", registrations=regs)
    e = reg.promote(AMF.key, b"{}", "9" * 64, {"modelId": "m1"})
    cb = f"http://127.0.0.1:{httpd.server_port}/cb"
    sub = {"mLEventSubscs": [{"mLEvent": "NF_LOAD", "mLEventFilter": {"nfTypes": ["AMF"]}}], "notifUri": cb}
    svc.create(dict(sub, notifCorreId=CONSUMER))            # this project's NWDAF
    svc.create(dict(sub, notifCorreId="6b2d1c4e-0000-4000-8000-000000000001"))  # an older one, never registers
    svc.create(dict(sub))                                     # no notifCorreId
    reg.retire(AMF.key, e["modelUniqueId"], {"reason": "x"})
    svc.revoke({AMF.key: e})
    assert Collect.posts == []  # nobody registered: nobody is told
    s_, _, h = regs.create({"consumerId": CONSUMER, "modelId": e["modelUniqueId"]})
    svc.revoke({AMF.key: e})
    assert len(Collect.posts) == 1  # only the registered consumer's subscription
    # The retired model's registration is pruned with the revocation; a duplicate revocation
    # still reaches the consumer, also after an MTLF restart (who registered is kept).
    assert regs.models() == set() and regs.delete(h["location"].rsplit("/", 1)[1]) == 404
    svc2 = server.Service(reg, "http://nwdaf-mtlf:8080", registrations=registrations.Registrations(reg.root, "http://x"))
    svc2.revoke({AMF.key: e})
    assert len(Collect.posts) == 2
    httpd.shutdown()


# --- the release decision on every training path --------------------------------------------------

def test_every_training_path_goes_through_the_release_decision(tmp_path, monkeypatch):
    """The horizon-limited path and other algorithms are subject to AUTO_PROMOTE and the strict
    gate too: train_target_horizon does not promote directly, and the strict gate does not skip
    GBT."""
    calls = []
    monkeypatch.setattr(train, "_promote", lambda *a, **k: calls.append(a) or {"modelId": "x", "sha256": "0" * 64})
    reg = registry.Registry(str(tmp_path))
    meta = {"modelId": ""}
    y = daily(6)
    # AUTO_PROMOTE off: nothing promoted, whatever the algorithm.
    assert not train._release(AMF, y, START, reg, "holt-winters-additive", (0.1, 0.0, 0.1), [], (0.0, 100.0), dict(meta), None)
    # The strict gate refuses an algorithm it cannot check, even with promotion on.
    assert not train._release(AMF, y, START, reg, "gbt-quantile", None, [], (0.0, 100.0), dict(meta), True)
    k = json.loads((tmp_path / "index.json").read_text())["keys"][AMF.key]["lastRejected"]
    assert "cannot check gbt-quantile" in k["reason"]
    # The horizon-limited path calls the same decision (source check: no direct _promote
    # without _release before it).
    import inspect
    src = inspect.getsource(train.train_target_horizon)
    assert src.index("_release(") < src.index("_promote(")
    assert calls == []


def test_registrations_of_inactive_models_are_pruned(tmp_path):
    from nwdaf_mtlf import registrations
    r = registrations.Registrations(tmp_path, "http://x")
    r.create({"consumerId": CONSUMER, "modelId": 1})
    r.create({"consumerId": CONSUMER, "modelId": 2})
    assert r.prune({2}) == 1 and r.models() == {2}
    assert r.consumers() == {CONSUMER}  # who registered is kept
    assert registrations.Registrations(tmp_path, "http://x").models() == {2}


def test_revocation_is_an_empty_validity_period():
    e = {"modelUniqueId": 3, "sha256": "a" * 64, "promotedAt": "2026-11-27T23:59:14Z"}
    n = server.model_notif(AMF.key, e, "http://nwdaf-mtlf:8080", revoked=True)
    assert n["validityPeriod"] == {"startTime": "2026-11-27T23:59:14Z", "stopTime": "2026-11-27T23:59:14Z"}
    live = server.model_notif(AMF.key, e, "http://nwdaf-mtlf:8080")
    assert parse(live["validityPeriod"]["stopTime"]) > parse(live["validityPeriod"]["startTime"])


def test_validated_candidate_is_staged_and_promoted_only_by_the_operator(tmp_path, capsys):
    from nwdaf_mtlf import promote
    reg = registry.Registry(str(tmp_path))
    y = daily(6)
    assert train.train_target(y, START, end_of(y), AMF, reg) is None  # strict gate passes, promotion off
    k = json.loads((tmp_path / "index.json").read_text())["keys"][AMF.key]
    v = k["validated"]
    assert reg.active() == {} and reg.artefact(v["sha256"]) is not None  # staged and servable, not active
    svc = server.Service(reg, "http://nwdaf-mtlf:8080")
    status, body, _ = svc.route("GET", f"/models/{v['sha256']}.json", b"")
    assert status == 200 and json.loads(body)["key"] == AMF.key
    assert promote.main(["--registry", str(tmp_path), "--key", AMF.key, "--sha", "0" * 64, "--by", "ops-1"]) == 1
    assert promote.main(["--registry", str(tmp_path), "--key", AMF.key, "--sha", v["sha256"], "--by", "ops-1"]) == 0
    e = reg.active()[AMF.key]
    assert e["sha256"] == v["sha256"] and e["promotedBy"] == "ops-1" and e["modelUniqueId"] == 1
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["promotedBy"] == "ops-1"
