#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""ML lifecycle integration runs (SIMULATED: generated history, never production data) of the NWDAF (AnLF)
and MTLF images, in containers on a private Docker network: MongoDB 8.0.13 (replica set), the real
TossiCore NRF (rel-3.1.2, by digest), the NWDAF with test/compose/nwdafcfg-ml.yaml and the MTLF.
Every image must already be in the local Docker store; ports on loopback only. Everything goes
through the real interfaces (MLModelProvision, MLModelMonitor, AnalyticsInfo); nothing calls
internal functions.

Scenarios:
  basic  train on 8 days, gate, provision, install, infer (model and baseline), MLModelMonitor
         notification, MTLF down -> the installed model stays.
  drift  as basic, then a deterministic drift (noise sd 1 -> 15 from a time set after the model
         is installed): accuracy falls, the NWDAF notifies "not met", the MTLF retrains the key
         with its normal gates, and the NWDAF ends up with the replacement only if it was
         promoted, else with the previous model.
  gbt    --gbt in this isolated MTLF only: a workload designed for the GBT features (daily
         pattern + autocorrelated bursts + noise, from a fixed origin and seed). The MTLF
         backtests Holt-Winters and GBT on the same holdout, and its strict promotion gate checks
         Holt-Winters only, so a GBT candidate is refused and never served. Checked: the backtest,
         the gate's decision, that no GBT model is promoted (also after an MTLF restart), that the
         NWDAF predicts with what was promoted (a Holt-Winters model that passed, else the
         seasonal-naive baseline), and the 24 h period. The NWDAF's GBT inference itself is
         checked against golden files by the Go tests (analytics/forecast).

Needs Docker, the mongo:8.0.13 and TossiCore NRF images, the NWDAF and MTLF images, and a Python
with mtlf/requirements.txt (MTLF_PY, as for make mtlf-test). Results and container logs go to
<output dir>:

    ML_NWDAF_IMAGE=... ML_MTLF_IMAGE=... $MTLF_PY -I test/compose/ml_lifecycle.py <output dir> [basic|drift|gbt]
"""

import datetime as dt
import json
import math
import os
import pathlib
import random
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import numpy as np
import pymongo

REPO = pathlib.Path(__file__).resolve().parents[2]
NRF_IMAGE = "ghcr.io/omec-project/5gc-nrf@sha256:b8896e2f07b3ded63ed5e275563e7d4d82941501c5b20c828f31c10612929620"  # rel-3.1.2
SERVICES = ("mongo", "nrf", "nwdaf", "mtlf")
SLICE, SHORT = "1-010203", "1-000002"
KEY = f"NSI_LOAD_LEVEL/{SLICE}/sessions_mean"
SHORT_KEY = f"NSI_LOAD_LEVEL/{SHORT}/sessions_mean"
GBT_EVAL_SEED = 20261125  # fixed in advance; the design was checked on seed 101 only
GBT_ORIGIN = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)  # the workload's minute 0
OFFSET = {"basic": 0, "drift": 10, "gbt": 20}


class Env:
    """One scenario's containers, network, ports and registry volume."""

    def __init__(self, scenario, out):
        self.s, self.out = scenario, out
        self.net = f"nwdaf-ml-{scenario}"
        o = OFFSET[scenario]
        self.mongo_port, self.nwdaf_port, self.mtlf_port = 27517 + o, 29620 + o, 28080 + o
        self.mongo = f"mongodb://127.0.0.1:{self.mongo_port}/?directConnection=true"
        self.results = []

    # --- containers ------------------------------------------------------------------------
    def docker(self, *args, check_rc=True):
        r = subprocess.run(["docker"] + list(args), capture_output=True, text=True)
        if check_rc and r.returncode != 0:
            raise RuntimeError(f"docker {args[:3]}: {r.stderr[-2000:]}")
        return r.stdout + r.stderr

    def run(self, service, image, *cmd, opts=()):
        self.docker("run", "-d", "--name", f"{self.net}-{service}", "--network", self.net, "--network-alias", service,
                    *opts, image, *cmd)

    def logs(self, service):
        return self.docker("logs", f"{self.net}-{service}", check_rc=False)

    def up(self):
        self.down()
        self.docker("network", "create", self.net)
        self.run("mongo", "mongo:8.0.13", "mongod", "--replSet", "rs0", "--bind_ip_all", "--port", "27017",
                 opts=("-p", f"127.0.0.1:{self.mongo_port}:27017"))
        init = "try { quit(rs.status().ok ? 0 : 1) } catch (e) { rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'mongo:27017'}]}); quit(1) }"
        if not wait(lambda: subprocess.run(["docker", "exec", f"{self.net}-mongo", "mongosh", "--quiet", "--eval", init],
                                           capture_output=True).returncode == 0, 120, every=3):
            raise RuntimeError("MongoDB replica set not ready")
        self.run("nrf", NRF_IMAGE, "nrf", "--cfg", "/opt/nrfcfg.yaml",
                 opts=("-v", f"{REPO}/test/compose/nrfcfg.yaml:/opt/nrfcfg.yaml:ro"))
        self.run("nwdaf", os.environ["ML_NWDAF_IMAGE"], "nwdaf", "-cfg", "/opt/nwdafcfg.yaml",
                 opts=("-e", "NF_ID=5f150000-0000-4000-8000-0000000000f1", "-p", f"127.0.0.1:{self.nwdaf_port}:29520",
                       "--network-alias", "nwdaf.ml.test",  # registerIPv4 must be a dotted FQDN (TS 29.571)
                       "-v", f"{REPO}/test/compose/nwdafcfg-ml.yaml:/opt/nwdafcfg.yaml:ro"))
        if not wait(lambda: "ML model provisioning" in self.logs("nwdaf"), 120, every=3):
            raise RuntimeError("NWDAF did not start: " + self.logs("nwdaf")[-1500:])
        # The registry survives an MTLF restart (a volume, owned by the MTLF's user).
        self.docker("run", "--rm", "--user", "0", "-v", f"{self.net}-registry:/data/registry", "--entrypoint", "chown",
                    os.environ["ML_MTLF_IMAGE"], "10001:10001", "/data/registry")
        (self.out / "mtlf-mongo-url").write_text("mongodb://mongo:27017/?replicaSet=rs0\n")

    def start_mtlf(self, gbt=False):
        self.docker("rm", "-f", f"{self.net}-mtlf", check_rc=False)
        args = ["python", "-m", "nwdaf_mtlf.server", "--registry", "/data/registry", "--base-url", "http://mtlf:8080",
                "--bind", "0.0.0.0:8080", "--mongo-url-file", "/etc/mtlf/url", "--database", "nwdaf",
                "--train-every", "6h", "--anlf-api-root", "http://nwdaf.ml.test:29520", "--accuracy-threshold", "50",
                # Promotion is a manual operator step by default; the scenarios promote what passes every
                # gate (the strict gate included) automatically, as --auto-promote does in a deployment.
                "--auto-promote"]
        if gbt:
            args.append("--gbt")  # this isolated MTLF only; the default MTLF runs without it
        self.run("mtlf", os.environ["ML_MTLF_IMAGE"], *args,
                 opts=("-v", f"{self.out / 'mtlf-mongo-url'}:/etc/mtlf/url:ro", "-v", f"{self.net}-registry:/data/registry",
                       "-p", f"127.0.0.1:{self.mtlf_port}:8080"))

    def save_logs(self, suffix=""):
        for s in SERVICES:
            (self.out / f"{s}{suffix}.log").write_text(self.logs(s))

    def down(self):
        self.docker("rm", "-f", *[f"{self.net}-{s}" for s in SERVICES], check_rc=False)
        self.docker("volume", "rm", f"{self.net}-registry", check_rc=False)
        self.docker("network", "rm", self.net, check_rc=False)

    # --- checks and APIs -------------------------------------------------------------------
    def check(self, name, ok, detail=""):
        self.results.append({"check": name, "pass": bool(ok), "detail": str(detail)[:500]})
        print(("PASS " if ok else "FAIL ") + name + (f": {detail}" if detail else ""), flush=True)
        return ok

    def get(self, start, end, slice_):
        q = {"event-id": "NSI_LOAD_LEVEL", "ana-req": json.dumps({"startTs": z(start), "endTs": z(end)}),
             "event-filter": json.dumps({"nsiIdInfos": [{"snssai": snssai(slice_)}]})}
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.nwdaf_port}/nnwdaf-analyticsinfo/v1/analytics?"
                                        + urllib.parse.urlencode(q), timeout=30) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def db(self):
        return pymongo.MongoClient(self.mongo, tz_aware=True)["nwdaf"]

    def pending_models(self, key, after):
        """The models of the predictions of key made after `after` (the pending predictions are
        written at the NWDAF's next evaluation tick, every minute, not when it answers)."""
        def models():
            m = {d["model"] for d in self.db()["prediction_pending"].find({"key": key, "made": {"$gt": after}})}
            return m or None
        return wait(models, 150, every=5) or set()

    def outcomes(self, model):
        """(evaluated, correct) of a model's predictions, from the NWDAF's accuracy store."""
        n = c = 0
        for d in self.db()["prediction_accuracy"].find({"model": model}):
            for o in d.get("outcomes", []):
                n += 1
                c += int(bool(o.get("c")))
        return n, c


def z(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def snssai(s):
    sst, sd = s.split("-")
    return {"sst": int(sst), "sd": sd}


def minute(t):
    return t.replace(second=0, microsecond=0)


def now_min():
    return minute(dt.datetime.now(dt.timezone.utc))


def wait(cond, timeout, every=5):
    end = time.time() + timeout
    while time.time() < end:
        v = cond()
        if v:
            return v
        time.sleep(every)
    return None


def doc(slice_, start, value):
    key = "snssai=" + slice_
    return {"_id": f"slice_sessions|{key}|{int(start.timestamp() * 1000)}", "series": "slice_sessions", "key": key,
            "subject": {"snssai": slice_}, "start": start, "intervalSec": 60,
            "values": {"sessions_mean": value, "sessions_min": value, "sessions_max": value, "sessions_last": value,
                       "sessions_count": 6.0, "capacity": 100.0, "inconsistent_samples": 0.0}}


def put(coll, docs):
    for i in range(0, len(docs), 2000):
        coll.bulk_write([pymongo.ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs[i:i + 2000]])


# --- workloads (deterministic per minute) ------------------------------------------------------
def daily(m, seed, sd=1.0):
    """Daily pattern 10..50 and white noise of minute index m (minutes since the epoch)."""
    rng = random.Random(seed * 1_000_003 + m)
    return max(0.0, 30 - 20 * math.cos(2 * math.pi * (m % 1440) / 1440) + rng.gauss(0, sd))


def bursts(first, n, seed):
    """GBT workload over minutes first..first+n: daily pattern + AR(1) bursts (about 1 h
    correlation, sd 8) + white noise (sd 1); a sequence, so computed once for the whole run."""
    rng = np.random.default_rng(seed)
    i = np.arange(first, first + n)
    base = 30 - 20 * np.cos(2 * np.pi * (i % 1440) / 1440)
    phi = math.exp(-1 / 60)
    innov = rng.normal(0, 8 * math.sqrt(1 - phi ** 2), n)
    b = np.zeros(n)
    for k in range(1, n):
        b[k] = phi * b[k - 1] + innov[k]
    return np.clip(base + b + rng.normal(0, 1, n), 0, None)


class Feeder:
    """Writes every finished minute of the slices (the ground truth the NWDAF reads)."""

    def __init__(self, coll, value):
        self.coll, self.value, self.stop = coll, value, threading.Event()
        threading.Thread(target=self.loop, daemon=True).start()

    def loop(self):
        while not self.stop.wait(5):
            m = now_min() - dt.timedelta(minutes=1)
            put(self.coll, [doc(s, m, v) for s, v in self.value(m).items()])


def seed_history(env, value, days):
    """History up to now from value(minute) -> {slice: value}, days per slice."""
    coll = env.db()["agg_series"]
    now = now_min()
    docs = []
    for s, d in days.items():
        first = now - dt.timedelta(days=d)
        for i in range(d * 1440):
            m = first + dt.timedelta(minutes=i)
            docs.append(doc(s, m, value(m)[s]))
    put(coll, docs)
    n = coll.count_documents({"series": "slice_sessions"})
    env.check("history seeded (simulated)", n == sum(days.values()) * 1440, f"{n} minutes up to {now:%H:%M}Z")
    return coll


def train_and_install(env, algo="holt-winters"):
    trained = wait(lambda: re.search(rf"promoted ({re.escape(KEY)}/\S+) \({algo}", env.logs("mtlf")), 900)
    model = trained.group(1) if trained else None
    env.check(f"MTLF trained, gated and promoted a {algo} model", model, model or env.logs("mtlf")[-1500:])
    env.check("NWDAF installed the provisioned model",
              model and wait(lambda: f"{KEY} now uses {model}" in env.logs("nwdaf"), 180))
    return model


# --- scenarios ------------------------------------------------------------------------------
def scenario_basic(env, drift=False):
    noise = {"start": None}

    def value(m):
        sd = 15.0 if noise["start"] and m >= noise["start"] else 1.0
        return {SLICE: daily(int(m.timestamp() // 60), 1, sd), SHORT: daily(int(m.timestamp() // 60), 2)}
    env.up()
    # 8 days: training keeps whole days, and the strict gate needs more than 4 (two initialise
    # Holt-Winters, one selects, one is held out); 8 leaves a margin for the minutes between the
    # seeding and the training. The short slice keeps 2 days: it must stay below the minimum.
    coll = seed_history(env, value, {SLICE: 8, SHORT: 2})
    feeder = Feeder(coll, value)
    env.start_mtlf()
    model = train_and_install(env)
    # The MTLF waits for more data ("observe") instead of training a slice below the minimum.
    short = re.search(rf"{re.escape(SHORT_KEY)}: observe, no model trained[^\n]*", env.logs("mtlf"))
    env.check("MTLF: the 2-day slice has not enough history", short, short.group(0) if short else "")
    t0 = now_min()
    for k in range(1, 7):  # one-minute periods: distinct bins, evaluated one by one
        st, body = env.get(t0 + dt.timedelta(minutes=k), t0 + dt.timedelta(minutes=k + 1), SLICE)
        if k == 1:
            env.check("NSI prediction answered", st == 200, f"{st} {(body.get('nsiLoadLevelInfos') or [{}])[0]}")
    st, _ = env.get(t0 + dt.timedelta(minutes=2), t0 + dt.timedelta(hours=24), SLICE)
    env.check("24 h period answered", st == 200, st)
    env.get(t0 + dt.timedelta(minutes=1), t0 + dt.timedelta(minutes=2), SHORT)
    m = env.pending_models(KEY, t0 - dt.timedelta(minutes=1))
    env.check("predictions of the slice made by the provisioned model", m == {model}, m)
    m = env.pending_models(SHORT_KEY, t0 - dt.timedelta(minutes=1))
    env.check("predictions of the short slice made by the baseline", m == {"seasonal-naive"}, m)
    # The MTLF subscribes for the models the NWDAF has registered at its next monitoring sync, every
    # 600 s by default (a registration does not wake it), so the wait covers one full period.
    env.check("MTLF subscribed to Nnwdaf_MLModelMonitor at the NWDAF",
              wait(lambda: "ML model monitoring: subscription" in env.logs("nwdaf"), 720, every=10))
    if drift:
        return scenario_drift(env, coll, model, t0, noise, feeder)
    met = wait(lambda: re.search(r"ML model monitoring: notified \S+ of \d+ models \(accuracy met: \w+\)", env.logs("nwdaf")),
               1200, every=15)
    env.check("NWDAF notified the MTLF of the model's accuracy", met, met.group(0) if met else "")
    n, c = env.outcomes(model)
    env.check("predictions of the model evaluated against the fed minutes", n >= 5, f"{n} evaluated, {c} correct")
    env.check("no notification failed", "ML model monitoring: notify" not in env.logs("nwdaf"))
    env.docker("stop", f"{env.net}-mtlf")
    t1 = now_min()
    st, _ = env.get(t1 + dt.timedelta(minutes=30), t1 + dt.timedelta(minutes=31), SLICE)
    m = env.pending_models(KEY, t1 - dt.timedelta(minutes=1))
    env.check("MTLF down: the NWDAF keeps the installed model", st == 200 and m == {model}, f"{st} {m}")
    feeder.stop.set()


def scenario_drift(env, coll, model, t0, noise, feeder):
    # Drift from t0+8 min: after the six one-minute periods above (t0+1..t0+7) have ended.
    start = t0 + dt.timedelta(minutes=8)
    noise["start"] = start
    print(f"drift: noise sd 1 -> 15 from {start:%H:%M}Z", flush=True)
    for k in range(20):  # 20 distinct one-minute periods inside the drift
        env.get(start + dt.timedelta(minutes=k), start + dt.timedelta(minutes=k + 1), SLICE)
    pre_n, pre_c = 0, 0

    def before():
        nonlocal pre_n, pre_c
        pre_n, pre_c = env.outcomes(model)
        return pre_n >= 6
    wait(before, 900, every=10)
    env.check("before the drift: the model's predictions evaluated", pre_n >= 6, f"{pre_n} evaluated, {pre_c} correct")
    notmet = wait(lambda: re.search(r"ML model monitoring: notified \S+ of \d+ models \(accuracy met: false\)",
                                    env.logs("nwdaf")), 2400, every=15)
    n, c = env.outcomes(model)
    env.check("after the drift: accuracy deteriorated", n > pre_n and c / n < pre_c / max(pre_n, 1),
              f"{pre_c}/{pre_n} -> {c}/{n} correct")
    env.check("NWDAF evaluated the monitoring condition and notified 'not met'", notmet, notmet.group(0) if notmet else "")
    # The MTLF's line (monitor.py): "<key>: accuracy N% < 50% (M inferences in the interval): retraining".
    retrain = wait(lambda: re.search(rf"{re.escape(KEY)}: accuracy (\d+)% < 50% \(\S+ inferences in the interval\): retraining",
                                     env.logs("mtlf")), 300, every=5)
    env.check("MTLF received the notification and started retraining the key", retrain, retrain.group(0) if retrain else "")
    after = env.logs("mtlf")[retrain.end():] if retrain else ""
    decision = wait(lambda: re.search(rf"{re.escape(KEY)}: (promoted (\S+)|active \S+ kept|rejected)[^\n]*",
                                      env.logs("mtlf")[retrain.end():] if retrain else ""), 900, every=5)
    env.check("the retraining went through the normal gates", decision, decision.group(0) if decision else after[-800:])
    t2 = now_min()
    if decision and decision.group(2):  # promoted: the replacement must be installed and used
        new = decision.group(2)
        env.check("the replacement (it passed the gates) installed", wait(lambda: f"{KEY} now uses {new}" in env.logs("nwdaf"), 180))
        env.get(t2 + dt.timedelta(minutes=30), t2 + dt.timedelta(minutes=31), SLICE)
        m = env.pending_models(KEY, t2 - dt.timedelta(minutes=1))
        env.check("predictions now made by the replacement", m == {new}, m)
    elif decision:  # not promoted: the previous model stays
        env.get(t2 + dt.timedelta(minutes=30), t2 + dt.timedelta(minutes=31), SLICE)
        m = env.pending_models(KEY, t2 - dt.timedelta(minutes=1))
        env.check("candidate not promoted: the previous model stays installed and used", m == {model}, m)
    env.check("no notification failed", "ML model monitoring: notify" not in env.logs("nwdaf"))
    feeder.stop.set()


def scenario_gbt(env):
    # Anchored at a fixed origin: a minute has the same value whenever the test runs (the
    # MTLF's holdout, the last day, still depends on when it runs).
    first_m = int(GBT_ORIGIN.timestamp() // 60)
    end_m = int(now_min().timestamp() // 60) + 6 * 60  # and 6 h of feeding
    if end_m - first_m < 8 * 1440:
        raise RuntimeError("the GBT workload origin must be at least 7 days before now")
    series = bursts(first_m, end_m - first_m, GBT_EVAL_SEED)

    def value(m):
        v = float(series[int(m.timestamp() // 60) - first_m])
        return {SLICE: v, SHORT: v}
    env.up()
    coll = seed_history(env, value, {SLICE: 7, SHORT: 7})
    feeder = Feeder(coll, value)
    env.start_mtlf(gbt=True)
    gate = wait(lambda: re.search(rf"{re.escape(KEY)}: holt-winters MASE \S+ \(all (\S+)\), gbt MASE \S+ \(all (\S+),[^\n]*",
                                  env.logs("mtlf")), 900, every=5)
    env.check("MTLF backtested Holt-Winters and GBT on the same holdout", gate, gate.group(0) if gate else env.logs("mtlf")[-1500:])
    decision_re = (rf"{re.escape(KEY)}: (promoted (\S+) \((holt-winters[^,]*|gbt-quantile)"
                   rf"|gbt-quantile refused: the strict gate checks Holt-Winters only|rejected)[^\n]*")
    decision = wait(lambda: re.search(decision_re, env.logs("mtlf")), 900, every=5)
    env.check("MTLF decided on the candidate (promoted, refused or rejected)", decision,
              decision.group(0) if decision else env.logs("mtlf")[-1500:])
    env.check("strict gate: no GBT model promoted (it checks Holt-Winters only)",
              decision and not re.search(rf"{re.escape(KEY)}: promoted \S+ \(gbt-quantile", env.logs("mtlf")),
              decision.group(0) if decision else "")
    model = decision.group(2) if decision and decision.group(3) and decision.group(3).startswith("holt-winters") else None
    if model:
        env.check("NWDAF installed the promoted Holt-Winters model",
                  wait(lambda: f"{KEY} now uses {model}" in env.logs("nwdaf"), 180), model)
    expected = {model} if model else {"seasonal-naive"}
    t0 = now_min()
    for k in range(1, 7):
        env.get(t0 + dt.timedelta(minutes=k), t0 + dt.timedelta(minutes=k + 1), SLICE)
    st, _ = env.get(t0 + dt.timedelta(minutes=2), t0 + dt.timedelta(hours=24), SLICE)
    env.check("24 h period answered", st == 200, st)
    m = env.pending_models(KEY, t0 - dt.timedelta(minutes=1))
    env.check("predictions made by what was promoted (" + (model or "nothing: the seasonal-naive baseline") + ")",
              m == expected, m)
    # After an MTLF restart it trains again with --gbt: still no GBT model may be promoted, and
    # the NWDAF keeps predicting with the same model (or the baseline).
    env.save_logs("-phase1")
    env.start_mtlf(gbt=True)
    again = wait(lambda: re.search(rf"{re.escape(KEY)}: (active \S+ kept|promoted (\S+) \(([^,]+)|gbt-quantile refused: "
                                   rf"the strict gate checks Holt-Winters only|rejected)[^\n]*", env.logs("mtlf")), 900, every=5)
    env.check("restart: the MTLF decided again, and no GBT model was promoted",
              again and not re.search(rf"{re.escape(KEY)}: promoted \S+ \(gbt-quantile", env.logs("mtlf")),
              again.group(0) if again else env.logs("mtlf")[-800:])
    if again and again.group(2):  # a new Holt-Winters model passed every gate: it replaces the old one
        model = again.group(2)
        expected = {model}
        env.check("restart: the new Holt-Winters model installed", wait(lambda: f"{KEY} now uses {model}" in env.logs("nwdaf"), 180), model)
    t3 = now_min()
    env.get(t3 + dt.timedelta(minutes=40), t3 + dt.timedelta(minutes=41), SLICE)
    m = wait(lambda: {d["model"] for d in env.db()["prediction_pending"].find(
        {"key": KEY, "validStart": t3 + dt.timedelta(minutes=40)})} or None, 150)
    env.check("after the restart the NWDAF predicts with " + (model or "the baseline"), m == expected, m)
    env.check("no notification failed", "ML model monitoring: notify" not in env.logs("nwdaf"))
    feeder.stop.set()


def main():
    out = pathlib.Path(sys.argv[1]).resolve()  # docker -v needs an absolute path
    scenario = sys.argv[2] if len(sys.argv) > 2 else "basic"
    out.mkdir(parents=True, exist_ok=True)
    env = Env(scenario, out)
    print("scenario", scenario, "images:", os.environ["ML_NWDAF_IMAGE"], os.environ["ML_MTLF_IMAGE"], flush=True)
    try:
        if scenario == "gbt":
            scenario_gbt(env)
        else:
            scenario_basic(env, drift=scenario == "drift")
    finally:
        env.save_logs()
        env.down()
        (out / "results.json").write_text(json.dumps(env.results, indent=1))
    failed = [r["check"] for r in env.results if not r["pass"]]
    print(f"{len(env.results) - len(failed)}/{len(env.results)} checks passed" + (f"; failed: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
