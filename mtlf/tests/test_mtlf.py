# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
import datetime as dt
import hashlib
import http.server
import json
import math
import threading
import urllib.error
import urllib.request

import numpy as np
import pytest

from nwdaf_mtlf import data, hw, registry, server, train


@pytest.fixture(autouse=True)
def _auto_promote(monkeypatch):
    """These tests exercise the promotion mechanism itself, so they run with automatic promotion
    on; its default (off) is tested in tests/test_lifecycle.py."""
    monkeypatch.setattr(train, "AUTO_PROMOTE", True)

START = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)


def series(days, noise=1.0, seed=1):
    rng = np.random.default_rng(seed)
    n = days * 1440
    i = np.arange(n)
    h = (i % 1440) / 60
    return 30 - 20 * np.cos(2 * np.pi * h / 24) + rng.normal(0, noise, n)


def test_train_promotes_a_daily_series(tmp_path):
    reg = registry.Registry(str(tmp_path))
    y = series(5)
    end = START + dt.timedelta(minutes=len(y))
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    entry = train.train_target(y, START, end, t, reg)
    assert entry is not None and entry["mase"] < 1
    b = reg.artefact(entry["sha256"])
    assert hashlib.sha256(b).hexdigest() == entry["sha256"]
    a = json.loads(b)
    assert a["key"] == t.key and a["algorithm"] == "holt-winters-additive" and len(a["state"]["seasonal"]) == 1440
    assert a["state"]["time"] == end.strftime("%Y-%m-%dT%H:%M:%SZ") and a["residuals"]
    assert reg.active()[t.key]["modelUniqueId"] == 1


def test_not_enough_history(tmp_path):
    reg = registry.Registry(str(tmp_path))
    y = series(2)
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean")
    assert train.train_target(y, START, START + dt.timedelta(minutes=len(y)), t, reg) is None
    assert reg.active() == {}


def test_missing_bins_follow_the_go_rule():
    y = series(3)
    y[2000:2010] = np.nan
    st0 = hw.initial_state(y, START, 60, 1440)
    st, _, _ = hw.run((0.2, 0.0, 0.1), st0, y, START, 60, 1440)
    assert math.isfinite(st.level) and st.time == START + dt.timedelta(minutes=len(y))


def test_grid_averages_subjects():
    docs = [{"start": START, "values": {"v": 10}}, {"start": START, "values": {"v": 20}},
            {"start": START + dt.timedelta(minutes=2), "values": {"v": 5}}]
    y = data.grid(docs, "v", START, START + dt.timedelta(minutes=3), 60)
    assert y[0] == 15 and math.isnan(y[1]) and y[2] == 5


class Capture(http.server.BaseHTTPRequestHandler):
    got = []

    def do_POST(self):
        Capture.got.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(204)
        self.end_headers()

    def log_message(self, *a):
        pass


def test_provisioning(tmp_path):
    reg = registry.Registry(str(tmp_path))
    for key in ("NF_LOAD/AMF/load_mean", "NF_LOAD/SMF/load_mean", "NSI_LOAD_LEVEL/1-010203/sessions_mean"):
        reg.promote(key, b"{}", hashlib.sha256(key.encode()).hexdigest(), {"modelId": key})
    httpd = http.server.HTTPServer(("127.0.0.1", 0), Capture)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    svc = server.Service(reg, "http://mtlf.example:8080")
    body = {"mLEventSubscs": [{"mLEvent": "NF_LOAD", "mLEventFilter": {"nfTypes": ["AMF"]}},
                              {"mLEvent": "NSI_LOAD_LEVEL", "mLEventFilter": {"nsiIdInfos": [{"snssai": {"sst": 1, "sd": "010203"}}]}}],
            "notifUri": f"http://127.0.0.1:{httpd.server_port}/notify", "notifCorreId": "c1"}
    status, resp, headers = svc.create(body)
    assert status == 201 and headers["location"].startswith("http://mtlf.example:8080/nnwdaf-mlmodelprovision/v1/subscriptions/")
    keys = {(n["event"], n["useCaseCxt"], json.dumps(n["mLEventFilter"], sort_keys=True)) for n in resp["mLEventNotifs"]}
    assert keys == {("NF_LOAD", "load_mean", '{"nfTypes": ["AMF"]}'),
                    ("NSI_LOAD_LEVEL", "sessions_mean", '{"nsiIdInfos": [{"snssai": {"sd": "010203", "sst": 1}}]}')}
    assert all(n["mLFileAddr"]["mLModelUrl"].startswith("http://mtlf.example:8080/models/") for n in resp["mLEventNotifs"])
    status, _, _ = svc.create({"mLEventSubscs": [{"mLEvent": "UE_MOBILITY", "mLEventFilter": {}}], "notifUri": "x"})
    assert status == 400
    svc.notify({"NF_LOAD/AMF/load_mean", "NF_LOAD/SMF/load_mean"})
    assert len(Capture.got) == 1
    n = Capture.got[0]
    assert n["subscriptionId"] == headers["location"].rsplit("/", 1)[1]
    assert [e["mLEventFilter"] for e in n["eventNotifs"]] == [{"nfTypes": ["AMF"]}] and n["eventNotifs"][0]["notifCorreId"] == "c1"
    st, b, _ = svc.route("GET", "/models/" + hashlib.sha256(b"NF_LOAD/AMF/load_mean").hexdigest() + ".json", b"")
    assert st == 200 and b == b"{}"
    st, _, _ = svc.route("GET", "/models/../index.json", b"")
    assert st == 404
    httpd.shutdown()


def test_network_performance_models(tmp_path):
    reg = registry.Registry(str(tmp_path))
    for key in ("NETWORK_PERFORMANCE/001-01-000001/ues_mean", "NETWORK_PERFORMANCE/001-01-000002/ues_mean"):
        reg.promote(key, b"{}", hashlib.sha256(key.encode()).hexdigest(), {"modelId": key})
    svc = server.Service(reg, "http://mtlf.example:8080")
    area = {"tais": [{"plmnId": {"mcc": "001", "mnc": "01"}, "tac": "000001"}]}
    status, resp, _ = svc.create({"mLEventSubscs": [{"mLEvent": "NETWORK_PERFORMANCE", "mLEventFilter": {"networkArea": area}}],
                                  "notifUri": "http://x/y"})
    assert status == 201 and len(resp["mLEventNotifs"]) == 1
    n = resp["mLEventNotifs"][0]
    assert n["event"] == "NETWORK_PERFORMANCE" and n["useCaseCxt"] == "ues_mean" and n["mLEventFilter"] == {"networkArea": area}


def test_ta_targets():
    class Coll:
        def distinct(self, field, q):
            return {"subject.tai": ["001-01-000001"]}.get(field, []) if q["series"] == "ta_ues" else []
    ts = data.targets({data.COLLECTION: Coll()})
    assert [t.key for t in ts] == ["NETWORK_PERFORMANCE/001-01-000001/ues_mean"] and ts[0].subject == {"tai": "001-01-000001"}


def test_retraining_never_replaces_a_better_model(tmp_path, monkeypatch):
    """A retrain on the same data (an equal candidate) keeps the active model; a candidate worse
    than the active one on the new holdout is rejected; only a strictly better one replaces it."""
    reg = registry.Registry(str(tmp_path))
    y = series(5)
    end = START + dt.timedelta(minutes=len(y))
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    first = train.train_target(y, START, end, t, reg)
    assert first is not None and first["maseAll"] < 1
    assert train.train_target(y, START, end, t, reg) is None  # equal: no churn
    idx = json.loads((tmp_path / "index.json").read_text())["keys"][t.key]
    assert idx["active"]["modelUniqueId"] == first["modelUniqueId"]
    assert idx["lastRejected"]["reason"] == "not better than the active model"

    real = train.evaluate.evaluate

    def scored(cand, act):
        def fake(*a, params=None, **k):
            ev, p = real(*a, params=params, **k)
            ev.mase_all = act if params is not None else cand
            return ev, p
        return fake
    monkeypatch.setattr(train.evaluate, "evaluate", scored(0.6, 0.5))  # weaker candidate
    assert train.train_target(y, START, end, t, reg) is None
    assert reg.active()[t.key]["modelUniqueId"] == first["modelUniqueId"]
    monkeypatch.setattr(train.evaluate, "evaluate", scored(0.4, 0.5))  # better candidate
    better = train.train_target(y, START, end, t, reg)
    assert better is not None and reg.active()[t.key]["modelUniqueId"] == better["modelUniqueId"] != first["modelUniqueId"]


def test_gate_covers_all_served_horizons():
    """A model that beats the baseline in the first hour but not over the day is not promoted."""
    from nwdaf_mtlf import evaluate
    ev = evaluate.Evaluation(mase=0.5, mae=1, naive_mae=2, coverage80=0.8, points=500, residuals=[], mase_all=1.2)
    assert not ev.passes()
    ev.mase_all = 0.9
    assert ev.passes()


def test_subscriptions_survive_a_restart_and_expire(tmp_path):
    reg = registry.Registry(str(tmp_path))
    reg.promote("NF_LOAD/AMF/load_mean", b"{}", hashlib.sha256(b"a").hexdigest(), {"modelId": "a"})
    later = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    past = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = {"mLEventSubscs": [{"mLEvent": "NF_LOAD", "mLEventFilter": {"nfTypes": ["AMF"]}}], "notifUri": "http://x/y"}
    svc = server.Service(reg, "http://mtlf:8080")
    _, _, h = svc.create(dict(body, eventReq={"monDur": later}))
    sid = h["location"].rsplit("/", 1)[1]
    svc.create(dict(body, eventReq={"monDur": past}))  # already over: dropped at the next prune
    svc.create(body)  # no monDur: kept
    restarted = server.Service(registry.Registry(str(tmp_path)), "http://mtlf:8080")
    assert sid in restarted.subs and len(restarted.subs) == 2
    assert restarted.delete(sid) == 204 and sid not in server.Service(registry.Registry(str(tmp_path)), "http://mtlf:8080").subs


def test_validation_report():
    """The report backtests targets with 3 days and names the others."""
    from nwdaf_mtlf import validate
    y = series(4, noise=2.0)
    now = START + dt.timedelta(minutes=len(y) + 2)
    docs = [{"start": START + dt.timedelta(minutes=i), "values": {"load_mean": float(v), "load_max": float(v) + 5}}
            for i, v in enumerate(y)]

    class Coll:
        def distinct(self, field, q):
            return ["AMF"] if (field, q["series"]) == ("subject.nfType", "nf_load") else []

        def find(self, q, proj):
            return docs if q["series"] == "nf_load" else []
    r = validate.report({data.COLLECTION: Coll()}, None, now=now)
    rows = {t["key"]: t for t in r["targets"]}
    m = rows["NF_LOAD/AMF/load_mean"]
    assert m["status"] == "evaluated" and m["maseAll"] < 1 and m["beatsBaseline"] and set(m["maseBuckets"]) >= {"5", "60", "1440"}


def test_since_excludes_earlier_history():
    """With since, the history before it is not used: 4 days of data, 2 of them after since, is
    not enough to evaluate."""
    from nwdaf_mtlf import validate
    y = series(4, noise=2.0)
    now = START + dt.timedelta(minutes=len(y) + 2)
    docs = [{"start": START + dt.timedelta(minutes=i), "values": {"load_mean": float(v)}} for i, v in enumerate(y)]

    class Coll:
        def distinct(self, field, q):
            return ["AMF"] if (field, q["series"]) == ("subject.nfType", "nf_load") else []

        def find(self, q, proj):
            lo = q["start"]["$gte"]
            return [d for d in docs if d["start"] >= lo] if q["series"] == "nf_load" else []
    db = {data.COLLECTION: Coll()}
    assert {t["key"]: t for t in validate.report(db, None, now=now)["targets"]}["NF_LOAD/AMF/load_mean"]["status"] == "evaluated"
    late = validate.report(db, None, now=now, since=START + dt.timedelta(days=2))
    assert {t["key"]: t for t in late["targets"]}["NF_LOAD/AMF/load_mean"]["status"].startswith("not enough history")
    assert train.parse_since("2026-11-13T18:00:00Z") == dt.datetime(2026, 11, 13, 18, tzinfo=dt.timezone.utc)


def test_since_in_the_future_trains_nothing(tmp_path):
    """A history bound still ahead (just set for a new collection) yields no run, not an error."""
    from nwdaf_mtlf import validate

    class Coll:
        def distinct(self, field, q):
            return ["AMF"] if (field, q["series"]) == ("subject.nfType", "nf_load") else []

        def find(self, q, proj):
            return []
    db = {data.COLLECTION: Coll()}
    now = START + dt.timedelta(days=1)
    assert train.run_once(db, registry.Registry(str(tmp_path)), now=now, since=now + dt.timedelta(minutes=5)) == []
    assert validate.report(db, None, now=now, since=now + dt.timedelta(minutes=5))["targets"] == []
    assert len(data.grid([], "load_mean", now, now - dt.timedelta(minutes=3), 60)) == 0


def shifted(days, seed, minutes):
    """series() with the daily pattern moved later by minutes (a changed traffic pattern)."""
    rng = np.random.default_rng(seed)
    i = np.arange(days * 1440)
    h = ((i + minutes) % 1440) / 60
    return 30 - 20 * np.cos(2 * np.pi * h / 24) + rng.normal(0, 1.0, len(i))


AMF = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
AMF_BODY = {"mLEventSubscs": [{"mLEvent": "NF_LOAD", "mLEventFilter": {"nfTypes": ["AMF"]}}], "notifUri": "http://x/y"}


def offered(svc):
    status, resp, _ = svc.create(AMF_BODY)
    assert status == 201
    return [n["modelUniqueId"] for n in resp.get("mLEventNotifs", [])]


def test_degraded_active_model_is_retired_and_recovers(tmp_path):
    """The daily pattern moves 6 h later. The active model no longer beats the
    seasonal-naive baseline on the new holdout and is retired (not offered: the AnLF answers with
    the baseline), although the candidate also fails the gate. Once the new pattern has enough
    history, a candidate passes and is promoted with a higher modelUniqueId."""
    reg = registry.Registry(str(tmp_path))
    svc = server.Service(reg, "http://mtlf:8080")
    end = START + dt.timedelta(days=5)
    first = train.train_target(series(5), START, end, AMF, reg)
    assert first is not None and offered(svc) == [first["modelUniqueId"]]
    # A valid active model keeps working: a retrain on data of the same pattern keeps it.
    assert train.train_target(series(5), START, end, AMF, reg) is None
    assert reg.active()[AMF.key]["modelUniqueId"] == first["modelUniqueId"]
    # The pattern changes for the last two days.
    y = np.concatenate([series(3, seed=2), shifted(2, 3, 360)])
    assert train.train_target(y, START, end, AMF, reg) is None
    idx = json.loads((tmp_path / "index.json").read_text())["keys"][AMF.key]
    assert "active" not in idx and AMF.key not in reg.active()
    assert idx["lastRetired"]["modelUniqueId"] == first["modelUniqueId"]
    assert idx["lastRetired"]["reason"] == "no longer better than the seasonal-naive baseline"
    assert idx["lastRetired"]["mase"] >= 1.0
    assert idx["lastRejected"]["reason"] == "not better than the seasonal-naive baseline"  # the candidate failed too
    assert [v["modelUniqueId"] for v in idx["versions"]] == [first["modelUniqueId"]]  # kept for inspection
    assert offered(svc) == []  # no longer offered
    # The artefact stays fetchable (an AnLF may still be fetching it); only the offer is withdrawn.
    st, _, _ = svc.route("GET", f"/models/{first['sha256']}.json", b"")
    assert st == 200
    # Recovery: five days of the new pattern give a candidate that passes.
    back = train.train_target(shifted(5, 4, 360), START, end, AMF, reg)
    assert back is not None and back["modelUniqueId"] > first["modelUniqueId"]
    assert offered(svc) == [back["modelUniqueId"]]


def test_retirement_needs_evidence(tmp_path):
    """A holdout with too few known points is no evidence: the active model is not retired."""
    reg = registry.Registry(str(tmp_path))
    end = START + dt.timedelta(days=5)
    first = train.train_target(series(5), START, end, AMF, reg)
    y = np.concatenate([series(3, seed=2), shifted(2, 3, 360)])
    y[-1440:-100] = np.nan  # 100 known points in the last day
    assert train.train_target(y, START, end, AMF, reg) is None
    assert reg.active()[AMF.key]["modelUniqueId"] == first["modelUniqueId"]


def test_retire_only_the_named_version(tmp_path):
    """retire names the version it evaluated: a version promoted meanwhile is not retired, and a
    write is atomic (the index stays valid JSON with the earlier versions)."""
    reg = registry.Registry(str(tmp_path))
    a = reg.promote(AMF.key, b"{}", hashlib.sha256(b"a").hexdigest(), {"modelId": "a"})
    b = reg.promote(AMF.key, b"{}", hashlib.sha256(b"b").hexdigest(), {"modelId": "b"})
    assert not reg.retire(AMF.key, a["modelUniqueId"], {"reason": "x"})
    assert reg.active()[AMF.key]["modelId"] == "b"
    assert reg.retire(AMF.key, b["modelUniqueId"], {"reason": "x"})
    assert not reg.retire(AMF.key, b["modelUniqueId"], {"reason": "x"})  # already retired
    assert not reg.retire("NF_LOAD/SMF/load_mean", 1, {"reason": "x"})
    idx = json.loads((tmp_path / "index.json").read_text())
    assert AMF.key not in registry.Registry(str(tmp_path)).active() and len(idx["keys"][AMF.key]["versions"]) == 2
    assert not list((tmp_path).glob(".tmp-*"))


# --- accuracy-triggered retraining (Nnwdaf_MLModelMonitor) ---------------------------------------

class FakeAnLF(http.server.BaseHTTPRequestHandler):
    """Nnwdaf_MLModelMonitor subscriptions at an AnLF; `gone` makes the next PUT answer 404."""
    calls = []
    gone = False
    loc_host = "127.0.0.1"  # the authority of the Location (the AnLF's registered address)
    delete_code = 204

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n)) if n else None

    def do_POST(self):
        FakeAnLF.calls.append(("POST", self.path, self._body()))
        self.send_response(201)
        self.send_header("Location", f"http://{FakeAnLF.loc_host}:{self.server.server_port}{self.path}/s{len(FakeAnLF.calls)}")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_PUT(self):
        FakeAnLF.calls.append(("PUT", self.path, self._body()))
        # Reset before answering: the client may set gone again as soon as it has the answer.
        code, FakeAnLF.gone = (404 if FakeAnLF.gone else 200), False
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_DELETE(self):
        FakeAnLF.calls.append(("DELETE", self.path, None))
        self.send_response(FakeAnLF.delete_code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *a):
        pass


def test_monitoring_subscription_follows_the_active_models(tmp_path):
    from nwdaf_mtlf import monitor
    reg = registry.Registry(str(tmp_path))
    httpd = http.server.HTTPServer(("127.0.0.1", 0), FakeAnLF)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    FakeAnLF.calls = []
    mon = monitor.Monitor(reg, f"http://127.0.0.1:{httpd.server_port}", "http://nwdaf-mtlf:8080", threshold=60)
    mon.sync()
    assert FakeAnLF.calls == []  # no active model: nothing to monitor
    e = reg.promote("NF_LOAD/AMF/load_mean", b"{}", "a" * 64, {"modelId": "m1"})
    mon.sync()
    method, path, body = FakeAnLF.calls[-1]
    assert (method, path) == ("POST", "/nnwdaf-mlmodelmonitor/v1/subscriptions")
    end = dt.datetime.strptime(body["eventReportReq"].pop("monDur"), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    assert abs((end - dt.datetime.now(dt.timezone.utc)) - dt.timedelta(hours=1)) < dt.timedelta(seconds=5)  # the lease
    assert body == {"modelIds": [e["modelUniqueId"]], "notificationUri": "http://nwdaf-mtlf:8080/mlmodelmonitor-notify",
                    "notifCorrId": "mtlf-accuracy", "modelMetric": "ACCURACY", "accuThreshold": 60,
                    "eventReportReq": {"repPeriod": 600}}
    mon.sync()
    assert FakeAnLF.calls[-1][0] == "PUT"
    FakeAnLF.gone = True  # the AnLF restarted
    mon.sync()
    assert [c[0] for c in FakeAnLF.calls[-2:]] == ["PUT", "POST"]
    reg.retire("NF_LOAD/AMF/load_mean", e["modelUniqueId"], {"reason": "test"})
    mon.sync()
    assert FakeAnLF.calls[-1][0] == "DELETE" and mon.location is None
    httpd.shutdown()


def _fake_anlf():
    httpd = http.server.HTTPServer(("127.0.0.1", 0), FakeAnLF)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    FakeAnLF.calls, FakeAnLF.gone, FakeAnLF.loc_host, FakeAnLF.delete_code = [], False, "127.0.0.1", 204
    return httpd


def test_monitoring_subscription_survives_an_mtlf_restart(tmp_path):
    """An MTLF restart renews the subscription it made (its Location is kept next to the registry)
    instead of creating a second one that would stay at the AnLF; the kept Location is used only
    with the AnLF root it was made at; it may name another authority than the configured root
    (the AnLF's registered address); a 404 to the DELETE means it is gone already."""
    from nwdaf_mtlf import monitor
    httpd = _fake_anlf()
    root = f"http://127.0.0.1:{httpd.server_port}"
    reg = registry.Registry(str(tmp_path))
    reg.promote("NF_LOAD/AMF/load_mean", b"{}", "a" * 64, {"modelId": "m1"})
    FakeAnLF.loc_host = "localhost"  # not the configured 127.0.0.1
    first = monitor.Monitor(reg, root, "http://mtlf")
    first.sync()
    assert [c[0] for c in FakeAnLF.calls] == ["POST"] and first.location.startswith("http://localhost:")
    again = monitor.Monitor(reg, root, "http://mtlf")  # the restarted MTLF
    assert again.location == first.location
    again.sync()
    assert [c[0] for c in FakeAnLF.calls] == ["POST", "PUT"]
    # Another AnLF configured: the kept Location is not used there.
    other = monitor.Monitor(reg, f"http://localhost:{httpd.server_port}", "http://mtlf")
    assert other.location is None
    # A state file that is not JSON: subscribe anew.
    (tmp_path / monitor.STATE_FILE).write_text("{")
    assert monitor.Monitor(reg, root, "http://mtlf").location is None
    # A 201 without a subscription Location is not kept.
    for bad in ("/relative/s1", "http://h/other/s1", "http://h/nnwdaf-mlmodelmonitor/v1/subscriptions/", None):
        assert not monitor.Monitor._valid(bad)
    # No active model: DELETE; a 404 (gone already) also ends it, and the state file goes.
    again.sync()
    reg.retire("NF_LOAD/AMF/load_mean", reg.active()["NF_LOAD/AMF/load_mean"]["modelUniqueId"], {"reason": "test"})
    FakeAnLF.delete_code = 404
    again.sync()
    assert FakeAnLF.calls[-1][0] == "DELETE" and again.location is None
    assert not (tmp_path / monitor.STATE_FILE).exists()
    n = len(FakeAnLF.calls)
    again.sync()
    assert len(FakeAnLF.calls) == n  # not deleted again and again
    httpd.shutdown()


def test_no_redirects():
    """The MTLF's own requests do not follow a redirect (e.g. from https to http elsewhere)."""
    from nwdaf_mtlf import monitor

    class Redirect(http.server.BaseHTTPRequestHandler):
        hits = []

        def do_POST(self):
            Redirect.hits.append(self.path)
            self.send_response(302 if self.path == "/a" else 204)
            self.send_header("Location", "/b")
            self.send_header("Content-Length", "0")
            self.end_headers()
        do_GET = do_POST

        def log_message(self, *a):
            pass
    httpd = http.server.HTTPServer(("127.0.0.1", 0), Redirect)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    req = urllib.request.Request(f"http://127.0.0.1:{httpd.server_port}/a", data=b"{}", method="POST")
    with pytest.raises(urllib.error.HTTPError) as e:
        monitor.urlopen(req, timeout=5)
    assert e.value.code == 302 and Redirect.hits == ["/a"]
    httpd.shutdown()


def test_low_accuracy_asks_for_retraining(tmp_path):
    from nwdaf_mtlf import monitor
    reg = registry.Registry(str(tmp_path))
    a = reg.promote("NF_LOAD/AMF/load_mean", b"{}", "a" * 64, {"modelId": "m1"})
    b = reg.promote("NSI_LOAD_LEVEL/1-010203/sessions_mean", b"{}", "b" * 64, {"modelId": "m2"})
    mon = monitor.Monitor(reg, "http://anlf", "http://mtlf", threshold=60)
    svc = server.Service(reg, "http://mtlf", monitor=mon)
    note = {"notifCorrId": "mtlf-accuracy", "accuMeetInd": False, "modelAccuInfos": [
        {"modelId": a["modelUniqueId"], "mlModelAcc": 40, "inferenceNum": 50},
        {"modelId": b["modelUniqueId"], "mlModelAcc": 90, "inferenceNum": 50},
        {"modelId": 999, "mlModelAcc": 10}]}  # not an active model of this MTLF
    st, _, _ = svc.route("POST", "/mlmodelmonitor-notify", json.dumps(note).encode())
    assert st == 204 and mon.wake.is_set() and mon.take() == {"NF_LOAD/AMF/load_mean"}
    # Within min_gap the same key is not asked again.
    mon.wake.clear()
    assert svc.route("POST", "/mlmodelmonitor-notify", json.dumps(note).encode())[0] == 204
    assert not mon.wake.is_set() and mon.take() == set()
    later = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=2)
    assert mon.notified(note, now=later) == (204, None) and mon.take() == {"NF_LOAD/AMF/load_mean"}
    assert svc.route("POST", "/mlmodelmonitor-notify", b'{"notifCorrId": "other"}')[0] == 400
    # Without a monitor the route does not exist.
    assert server.Service(reg, "http://mtlf").route("POST", "/mlmodelmonitor-notify", b"{}")[0] == 404


def test_run_once_trains_the_named_keys_only(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(train, "train_target", lambda y, s, e, t, reg, **kw: calls.append(t.key))

    class Coll:
        def distinct(self, field, q):
            return ["AMF", "SMF"] if (field, q["series"]) == ("subject.nfType", "nf_load") else []

        def find(self, q, proj):
            return [{"start": START, "values": {"load_mean": 1.0, "load_max": 1.0}}]
    db = {data.COLLECTION: Coll()}
    now = START + dt.timedelta(days=1)
    train.run_once(db, registry.Registry(str(tmp_path)), now=now, keys={"NF_LOAD/SMF/load_max"})
    assert calls == ["NF_LOAD/SMF/load_max"]


# --- gradient-boosted quantile trees --------------------------------------------------------------

def test_gbt_features_and_round_trip():
    from nwdaf_mtlf import artefact, gbt
    y = series(3, noise=1.0)
    n = len(y)
    assert gbt.features(y, 0, n, n) is not None  # first future bin: horizon 1
    assert gbt.features(y, 0, n, n + gbt.SEASON) is None  # beyond a day: the one-day lag is unknown
    y2 = y.copy()
    y2[n - gbt.SEASON] = np.nan
    assert gbt.features(y2, 0, n, n) is None  # missing one-day lag
    X, Y = gbt.samples(y, 0, n)
    model = gbt.fit(X, Y, rounds=20)
    P = gbt.predict(model, X[:50])
    assert np.all(P[:, 0] <= P[:, 1]) and np.all(P[:, 1] <= P[:, 2])
    a = artefact.build_gbt("m", "NF_LOAD", "NF_LOAD/AMF/load_mean", 60, model, 86400)
    b, _ = artefact.encode(a)
    again = gbt.from_artefact(json.loads(b))
    assert np.array_equal(gbt.predict(again, X[:50]), P)  # plain data, no pickle: same predictions


def _fake_eval(mase_all):
    from nwdaf_mtlf.evaluate import Evaluation
    return Evaluation(mase=mase_all, mae=1.0, naive_mae=2.0, coverage80=0.8, points=1000, residuals=[], mase_all=mase_all)


def test_gbt_served_only_where_it_beats_holt_winters(tmp_path, monkeypatch):
    from nwdaf_mtlf import gbt
    # The choice between the two algorithms, on 4 days: the strict gate's out-of-sample check
    # needs 5 (test_minimum_history_boundary) and is off here; GBT itself stays disabled.
    monkeypatch.setattr(train, "STRICT_GATE", False)
    y = series(4, noise=1.0)
    end = START + dt.timedelta(minutes=len(y))
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    real = gbt.evaluate
    # Worse than Holt-Winters: Holt-Winters is promoted.
    monkeypatch.setattr(gbt, "evaluate", lambda *a, **k: (_fake_eval(5.0), None) if k.get("model") is None else real(*a, **k))
    reg = registry.Registry(str(tmp_path / "a"))
    e = train.train_target(y, START, end, t, reg, use_gbt=True)
    assert e and e["algorithm"] == "holt-winters-additive" and e["gbtMaseAll"] == 5.0
    # Better: the gbt model is refitted on all the history and served as a schema-2 artefact.
    monkeypatch.setattr(gbt, "evaluate", lambda *a, **k: (_fake_eval(0.01), None) if k.get("model") is None else real(*a, **k))
    reg = registry.Registry(str(tmp_path / "b"))
    e = train.train_target(y, START, end, t, reg, use_gbt=True)
    assert e and e["algorithm"] == "gbt-quantile" and e["modelId"].startswith("NF_LOAD/AMF/load_mean/gbt/")
    a = json.loads(reg.artefact(e["sha256"]))
    assert a["schema"] == 2 and a["algorithm"] == "gbt-quantile" and len(a["quantiles"]) == 3
    # The active gbt model is backtested by its configuration refitted before the holdout, never
    # by its stored trees (fitted on the new holdout too): the same evaluation as the candidate,
    # which is not strictly better and does not replace it.
    calls = []
    monkeypatch.setattr(gbt, "evaluate", lambda *a, **k: (calls.append(k.get("model")), (_fake_eval(0.01), None))[1])
    assert train.train_target(y, START, end, t, reg, use_gbt=True) is None
    assert reg.active()[t.key]["modelUniqueId"] == e["modelUniqueId"]
    assert calls == [None]
    # --gbt off: a Holt-Winters candidate must still beat the active gbt (refitted); not here.
    calls.clear()
    assert train.train_target(y, START, end, t, reg, use_gbt=False) is None
    assert calls == [None] and reg.active()[t.key]["modelUniqueId"] == e["modelUniqueId"]
    # A refitted gbt that no longer beats the baseline is retired; Holt-Winters is promoted.
    monkeypatch.setattr(gbt, "evaluate", lambda *a, **k: (_fake_eval(5.0), None))
    e2 = train.train_target(y, START, end, t, reg, use_gbt=True)
    assert e2 and e2["algorithm"] == "holt-winters-additive"
    assert reg.active()[t.key]["modelUniqueId"] == e2["modelUniqueId"]


def test_minimum_history_boundary(tmp_path, monkeypatch):
    """The backtest needs 2 seasons (initialisation) + 1 bin (parameter selection) + the holdout;
    after trimming to whole days, 4 days. One bin less is refused cleanly (no exception). The
    strict gate's out-of-sample check needs a whole backtest before the holdout: 5 days; with 4 it
    refuses (fails safe)."""
    from nwdaf_mtlf import evaluate
    m, H = 1440, train.HOLDOUT
    y = series(5, noise=0.5)
    with pytest.raises(ValueError):
        evaluate.evaluate(y[:2 * m + H], START, 60, m, H)
    ev, _ = evaluate.evaluate(y[:2 * m + H + 1], START, 60, m, H)
    assert ev.points > 0
    assert train.MIN_DAYS == 4
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    # 3 days and a bit (trimmed to 3 days), a day less one bin, 4 days.
    monkeypatch.setattr(train, "STRICT_GATE", False)
    for n, trains in ((3 * m + 3, False), (4 * m - 1, False), (4 * m, True)):
        yy = y[:n]
        end = START + dt.timedelta(minutes=n)
        e = train.train_target(yy, START, end, t, registry.Registry(str(tmp_path / str(n))))
        assert bool(e) == trains, n
    monkeypatch.setattr(train, "STRICT_GATE", True)
    for n, trains in ((4 * m, False), (5 * m, True)):
        reg = registry.Registry(str(tmp_path / f"strict-{n}"))
        e = train.train_target(y[:n], START, START + dt.timedelta(minutes=n), t, reg)
        assert bool(e) == trains, n
        if not trains:
            k = json.loads((tmp_path / f"strict-{n}" / "index.json").read_text())["keys"][t.key]["lastRejected"]
            assert "out-of-sample" in k["reason"], k["reason"]


def test_holt_winters_parameters_never_see_the_holdout(tmp_path):
    """The parameters are selected on the bins before the holdout only, so an active model's
    parameters (selected before its own, earlier, holdout) never saw a later run's holdout. A
    registry model selected on data after this holdout's start is not compared (kept)."""
    from nwdaf_mtlf import evaluate
    y = series(5, noise=1.0)
    _, p1 = evaluate.evaluate(y, START, 60, 1440, train.HOLDOUT)
    y2 = y.copy()
    y2[-train.HOLDOUT:] = y2[-train.HOLDOUT:][::-1] * 3 + 50  # any holdout
    _, p2 = evaluate.evaluate(y2, START, 60, 1440, train.HOLDOUT)
    assert p1 == p2
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    reg = registry.Registry(str(tmp_path))
    end = START + dt.timedelta(minutes=len(y))
    e = train.train_target(y, START, end, t, reg)
    assert e and e["selectedOnTo"] == (end - dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    # A run ending earlier than the active model's training: kept, not compared.
    earlier = y[:-60]
    assert train.train_target(earlier, START, end - dt.timedelta(hours=1), t, reg) is None
    assert reg.active()[t.key]["modelUniqueId"] == e["modelUniqueId"]
    assert "selected on this holdout" in reg._read()["keys"][t.key]["lastRejected"]["reason"]


def test_backtests_score_clipped_forecasts():
    """Both backtests score what the AnLF serves: forecasts clipped to the target's range."""
    from nwdaf_mtlf import evaluate, gbt
    y = np.clip(series(4, noise=3.0) - 25, 0, None)  # often at the floor: unclipped forecasts go below 0
    hev, _ = evaluate.evaluate(y, START, 60, 1440, train.HOLDOUT)
    hcl, _ = evaluate.evaluate(y, START, 60, 1440, train.HOLDOUT, clip_min=0.0)
    assert hcl.mae <= hev.mae and hcl.points == hev.points
    gev, model = gbt.evaluate(y, 0, train.HOLDOUT, rounds=10)
    gcl, _ = gbt.evaluate(y, 0, train.HOLDOUT, model=model, clip_min=0.0)
    assert gcl.mae <= gev.mae and gcl.points == gev.points


def test_flat_series_is_not_evaluable(tmp_path):
    """A flat series: the seasonal-naive baseline is exact, MASE is 0/0. That is no evidence that
    a model is better, so nothing is promoted."""
    from nwdaf_mtlf import evaluate, gbt
    y = np.full(5 * 1440, 0.25)
    ev, _ = evaluate.evaluate(y, START, 60, 1440, train.HOLDOUT)
    assert math.isnan(ev.mase) and math.isnan(ev.mase_all) and not ev.passes()
    gev, _ = gbt.evaluate(y, 0, train.HOLDOUT, rounds=5)
    assert math.isnan(gev.mase_all) and not gev.passes()
    t = data.Target("NF_LOAD/UPF/load_mean", "NF_LOAD", "nf_load", {"nfType": "UPF"}, "load_mean", 0.0, 100.0)
    reg = registry.Registry(str(tmp_path))
    assert train.train_target(y, START, START + dt.timedelta(minutes=len(y)), t, reg, use_gbt=True) is None
    assert reg._read()["keys"][t.key]["lastRejected"]["reason"].startswith("not evaluable")
    # An active model whose series has become flat: the same rule, so it is retired as not
    # evaluable (the baseline, exact here, answers), and no candidate replaces it.
    varied = series(5, noise=1.0)
    e = train.train_target(varied, START, START + dt.timedelta(minutes=len(varied)), t, reg)
    assert e and reg.active()[t.key]["modelUniqueId"] == e["modelUniqueId"]
    later = START + dt.timedelta(minutes=len(varied) + 1440)
    flat_again = np.concatenate([varied[1440:], np.full(1440, 0.25)])
    flat_again[-3 * 1440:] = 0.25  # the last three days flat: holdout and the day before
    assert train.train_target(flat_again, START + dt.timedelta(days=1), later, t, reg) is None
    k = reg._read()["keys"][t.key]
    assert "active" not in k and k["lastRetired"]["reason"].startswith("not evaluable")


def test_gbt_and_holt_winters_backtest_the_same_points():
    """The comparison is on identical targets: the same origins, horizons and held-out bins (a
    bin counts when it and its one-day lag are known), so their MASE are comparable."""
    from nwdaf_mtlf import evaluate, gbt
    y = series(4, noise=1.0)
    rng = np.random.default_rng(5)
    y[rng.choice(len(y), 300, replace=False)] = np.nan
    hev, _ = evaluate.evaluate(y, START, 60, gbt.SEASON, train.HOLDOUT)
    gev, _ = gbt.evaluate(y, 0, train.HOLDOUT, rounds=5)
    assert hev.points == gev.points > 0
    assert set(hev.mase_buckets) == set(gev.mase_buckets)


def test_gbt_artefact_horizon_is_a_day(tmp_path, monkeypatch):
    # GBT stays disabled; the strict gate refuses it (it checks Holt-Winters only): off here.
    monkeypatch.setattr(train, "STRICT_GATE", False)
    from nwdaf_mtlf import gbt
    y = series(4, noise=1.0)
    end = START + dt.timedelta(minutes=len(y))
    t = data.Target("NF_LOAD/AMF/load_mean", "NF_LOAD", "nf_load", {"nfType": "AMF"}, "load_mean", 0.0, 100.0)
    monkeypatch.setattr(gbt, "evaluate", lambda *a, **k: (_fake_eval(0.01), None))
    reg = registry.Registry(str(tmp_path))
    e = train.train_target(y, START, end, t, reg, use_gbt=True)
    assert json.loads(reg.artefact(e["sha256"]))["maxHorizonSeconds"] == 86400  # the 1,441st bin: gbt.go fills it


def test_training_is_scheduled_by_data_readiness():
    """A target whose history is too short tells when it can be trained (each minute adds at most
    one bin; a run at T reads up to T - 2 min); the next full run is then, not a fixed cycle later."""
    end = START + dt.timedelta(days=3, minutes=10)
    y = series(4)[:3 * 1440 + 10]  # 3 days and 10 bins, all known
    r = train.ready_at(y, end)
    assert r == end + dt.timedelta(minutes=1440 - 10 + 3)
    assert train.ready_at(series(4), end) is None
    gappy = series(4)
    gappy[: 2 * 1440] = np.nan  # long enough, but only 2 days known
    assert train.ready_at(gappy, end) == end + dt.timedelta(minutes=1440 + 3)
    now = end + dt.timedelta(minutes=2)
    every = dt.timedelta(hours=6)
    assert server.next_full_run(now, every, []) == now + every
    assert server.next_full_run(now, every, [r]) == now + every  # ready after the 6 h run
    soon = now + dt.timedelta(minutes=30)
    assert server.next_full_run(now, every, [soon, r]) == soon
    assert server.next_full_run(now, every, [now - dt.timedelta(minutes=1)]) == now + every


def test_run_once_reports_readiness(tmp_path):
    class Coll:
        def distinct(self, field, q):
            return ["AMF"] if (field, q["series"]) == ("subject.nfType", "nf_load") else []

        def find(self, q, proj):
            out, t = [], q["start"]["$gte"]
            while t < q["start"]["$lt"]:
                out.append({"start": t, "values": {"load_mean": 1.0 + (t.minute % 7), "load_max": 2.0}})
                t += dt.timedelta(minutes=1)
            return out
    db = {data.COLLECTION: Coll()}
    now = START + dt.timedelta(days=2)
    ready = []
    assert train.run_once(db, registry.Registry(str(tmp_path)), now=now, since=START, ready=ready) == []
    end = now - dt.timedelta(minutes=2)
    assert len(ready) == 2 and all(r == end + dt.timedelta(minutes=2 * 1440 + 2 + 3) for r in ready)
