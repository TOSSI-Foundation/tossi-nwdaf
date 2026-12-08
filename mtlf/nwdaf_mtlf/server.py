# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The MTLF service: Nnwdaf_MLModelProvision (TS 29.520 clause 5.5; Rel-18 YAML
TS29520_Nnwdaf_MLModelProvision.yaml 1.1.4) over the registry, and the artefacts it names.

  POST   /nnwdaf-mlmodelprovision/v1/subscriptions            201, mLEventNotifs: current models
  PUT    /nnwdaf-mlmodelprovision/v1/subscriptions/{id}       200
  DELETE /nnwdaf-mlmodelprovision/v1/subscriptions/{id}       204
  GET    /models/{sha256}.json                                 the artefact (mLModelUrl)

A subscription asks for models by mLEvent (NF_LOAD, NSI_LOAD_LEVEL, NETWORK_PERFORMANCE) and
mLEventFilter (nfTypes; nsiIdInfos or snssais; networkArea.tais). One MLEventNotif describes one
model: event, mLEventFilter naming its NF type, S-NSSAI or TAI, useCaseCxt naming the value it
predicts (load_mean, load_max, sessions_mean, ues_mean: implementation-defined, as TS 23.288
clause 6.2A.2 NOTE 1 allows), modelUniqueId and
mLFileAddr.mLModelUrl. After each training run, subscribers are notified of the new models with
NwdafMLModelProvNotif (eventNotifs, subscriptionId).

Lifecycle: every offered model carries validityPeriod (TS 23.288
V18.13.0 clause 6.2A.2: "time period when the provided ML Model Information applies", determined
by the MTLF) from its promotion to LEASE ahead; the AnLF renews it with each resubscription and
stops using a model whose period has ended. A model retired by a training run is notified once
more with its validityPeriod ended at the retirement: the AnLF drops it at once (a revocation; a
project interpretation of the standard attribute: TS 29.520 has no withdrawal operation). If that
notification is lost, the lease ends the model at the latest LEASE after the last renewal.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import ssl
import threading
import urllib.request
import uuid

from . import registrations
from .monitor import urlopen

log = logging.getLogger("mtlf.server")

API = "/nnwdaf-mlmodelprovision/v1"
# Twice the AnLF's resubscription period (30 min, mlmodel.Options.Resubscribe), as the AnLF's own
# subscription lasts two periods: one failed resubscription does not end a model.
LEASE = dt.timedelta(hours=1)
EVENTS = ("NF_LOAD", "NSI_LOAD_LEVEL", "NETWORK_PERFORMANCE")


def problem(status: int, cause: str, detail: str, param: str | None = None) -> tuple[int, dict]:
    body = {"status": status, "cause": cause, "detail": detail}
    if param:
        body["invalidParams"] = [{"param": param, "reason": detail}]
    return status, body


def snssai_key(s: dict) -> str:
    sd = s.get("sd")
    return f"{s['sst']}-{sd.lower()}" if sd else str(s["sst"])


def tai_key(t: dict) -> str:
    return f"{t['plmnId']['mcc']}-{t['plmnId']['mnc']}-{t['tac'].lower()}"


def parse_tai(key: str) -> dict:
    mcc, mnc, tac = key.split("-")
    return {"plmnId": {"mcc": mcc, "mnc": mnc}, "tac": tac}


def filter_subjects(event: str, flt: dict) -> set | None:
    """The NF types, slice keys or TAI keys an mLEventFilter names; None: all."""
    if event == "NF_LOAD":
        return set(flt["nfTypes"]) if flt.get("nfTypes") else None
    if event == "NETWORK_PERFORMANCE":
        tais = (flt.get("networkArea") or {}).get("tais") or []
        return {tai_key(t) for t in tais} if tais else None
    slices = [n["snssai"] for n in flt.get("nsiIdInfos", []) if "snssai" in n] + list(flt.get("snssais", []))
    return {snssai_key(s) for s in slices} if slices else None


def rfc3339(t: dt.datetime) -> str:
    return t.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def model_notif(key: str, entry: dict, base_url: str, until: dt.datetime | None = None, revoked: bool = False) -> dict:
    """One MLEventNotif; validityPeriod from the promotion to until (default now + LEASE); revoked:
    an empty validityPeriod (stopTime = startTime = the promotion), which no clock difference
    between the MTLF and the AnLF can turn into a valid period."""
    event, subject, value = key.split("/", 2)
    if event == "NF_LOAD":
        flt = {"nfTypes": [subject]}
    elif event == "NETWORK_PERFORMANCE":
        flt = {"networkArea": {"tais": [parse_tai(subject)]}}
    else:
        flt = {"nsiIdInfos": [{"snssai": parse_snssai(subject)}]}
    return {
        "event": event,
        "mLEventFilter": flt,
        "useCaseCxt": value,
        "modelUniqueId": entry["modelUniqueId"],
        "mLFileAddr": {"mLModelUrl": f"{base_url}/models/{entry['sha256']}.json"},
        "validityPeriod": _validity(entry, until, revoked),
    }


def _validity(entry: dict, until: dt.datetime | None, revoked: bool) -> dict:
    start = entry.get("promotedAt") or rfc3339(dt.datetime.now(dt.timezone.utc))
    if revoked:
        return {"startTime": start, "stopTime": start}
    return {"startTime": start, "stopTime": rfc3339(until or dt.datetime.now(dt.timezone.utc) + LEASE)}


def parse_snssai(key: str) -> dict:
    sst, _, sd = key.partition("-")
    s = {"sst": int(sst)}
    if sd:
        s["sd"] = sd
    return s


def expired(body: dict, now: dt.datetime | None = None) -> bool:
    """Whether the subscription's eventReq.monDur (TS 29.523 ReportingInformation) has passed."""
    mon = (body.get("eventReq") or {}).get("monDur")
    if not mon:
        return False
    try:
        end = dt.datetime.fromisoformat(mon.replace("Z", "+00:00"))
    except ValueError:
        return False
    return end <= (now or dt.datetime.now(dt.timezone.utc))


class Service:
    """Subscriptions are kept in subscriptions.json next to the registry (when the registry has a
    root), so that they survive a restart: the AnLF keeps being notified with the same
    subscription ID."""

    def __init__(self, registry, base_url: str, notify_ca: str | None = None, monitor=None,
                 health_port: int | None = None, registrations=None):
        self.registry = registry
        self.registrations = registrations  # registrations.Registrations (MLModelMonitor_Register), or None
        # A request that arrives on this local port (--health-bind) gets /healthz only.
        self.health_port = health_port
        self.monitor = monitor  # monitor.Monitor, or None
        self.base_url = base_url.rstrip("/")
        self._lock = threading.Lock()
        self._ctx = ssl.create_default_context(cafile=notify_ca) if notify_ca else None
        root = getattr(registry, "root", None)
        self._subs_path = (root / "subscriptions.json") if root is not None else None
        self.subs: dict[str, dict] = self._load()

    def _load(self) -> dict:
        if self._subs_path is None:
            return {}
        try:
            subs = json.loads(self._subs_path.read_text())
        except FileNotFoundError:
            return {}
        except ValueError:
            log.warning("%s is not JSON: subscriptions start empty", self._subs_path)
            return {}
        good = {sid: b for sid, b in subs.items() if isinstance(b, dict) and self.check(b) is None and not expired(b)}
        log.info("%d subscriptions restored", len(good))
        return good

    def _save(self):
        """Persist self.subs (self._lock held)."""
        if self._subs_path is None:
            return
        self.registry._write_atomic(self._subs_path, json.dumps(self.subs).encode())

    # --- subscriptions -------------------------------------------------------------------
    def check(self, body) -> tuple[int, dict] | None:
        if not isinstance(body, dict):
            return problem(400, "INVALID_MSG_FORMAT", "the body is not a JSON object")
        if not body.get("mLEventSubscs"):
            return problem(400, "MANDATORY_IE_MISSING", "mLEventSubscs is required", "/mLEventSubscs")
        if not body.get("notifUri"):
            return problem(400, "MANDATORY_IE_MISSING", "notifUri is required", "/notifUri")
        for i, s in enumerate(body["mLEventSubscs"]):
            if s.get("mLEvent") not in EVENTS:
                return problem(400, "INVALID_MSG_FORMAT", f"mLEvent must be one of {EVENTS}", f"/mLEventSubscs/{i}/mLEvent")
            if not isinstance(s.get("mLEventFilter"), dict):
                return problem(400, "MANDATORY_IE_MISSING", "mLEventFilter is required", f"/mLEventSubscs/{i}/mLEventFilter")
        return None

    def matching(self, body: dict, keys=None, entries: dict | None = None, until: dt.datetime | None = None,
                 revoked: bool = False) -> list[dict]:
        """The notifications of the models (default: the active ones) the subscription asks for."""
        active = self.registry.active() if entries is None else entries
        out = []
        for key, entry in sorted(active.items()):
            if keys is not None and key not in keys:
                continue
            event, subject, _ = key.split("/", 2)
            for s in body["mLEventSubscs"]:
                if s["mLEvent"] != event:
                    continue
                subjects = filter_subjects(event, s["mLEventFilter"])
                if subjects is None or subject in subjects:
                    out.append(model_notif(key, entry, self.base_url, until, revoked))
                    break
        return out

    def create(self, body) -> tuple[int, dict, dict]:
        bad = self.check(body)
        if bad:
            return bad[0], bad[1], {}
        self.prune()
        sid = str(uuid.uuid4())
        with self._lock:
            self.subs[sid] = body
            self._save()
        resp = dict(body)
        notifs = self.matching(body)
        if notifs:
            resp["mLEventNotifs"] = notifs
        return 201, resp, {"location": f"{self.base_url}{API}/subscriptions/{sid}"}

    def update(self, sid: str, body) -> tuple[int, dict]:
        with self._lock:
            if sid not in self.subs:
                return problem(404, "SUBSCRIPTION_NOT_FOUND", "no such subscription")
        bad = self.check(body)
        if bad:
            return bad
        with self._lock:
            self.subs[sid] = body
            self._save()
        return 200, body

    def delete(self, sid: str) -> int:
        with self._lock:
            if self.subs.pop(sid, None) is None:
                return 404
            self._save()
            return 204

    # --- notifications -------------------------------------------------------------------
    def prune(self):
        """Drop the subscriptions whose monDur has passed."""
        with self._lock:
            gone = [sid for sid, b in self.subs.items() if expired(b)]
            for sid in gone:
                del self.subs[sid]
            if gone:
                self._save()
                log.info("%d expired subscriptions dropped", len(gone))

    def revoke(self, retired: dict, at: dt.datetime | None = None):
        """Tell the subscribers that the retired models (key -> registry entry) no longer apply:
        each is notified once more with an empty validityPeriod (stopTime = startTime, see
        model_notif); `at` is kept for callers and not needed. Registrations of models no longer
        active are pruned afterwards.
        With registrations, only the subscriptions of consumers that registered (their
        notifCorreId is a registered consumerId: this project's NWDAF, which honours the validity
        period) are told: an older NWDAF ignores validityPeriod and would install the retired
        model again from such a notification; it learns of the retirement from its next
        subscription's answer."""
        if not retired:
            return
        only = self.registrations.consumers() if self.registrations is not None else None
        self.notify(set(retired), entries=retired, only=only, revoked=True)
        if self.registrations is not None:
            self.registrations.prune({e.get("modelUniqueId") for e in self.registry.active().values()})

    def notify(self, keys: set, entries: dict | None = None, until: dt.datetime | None = None,
               only: set | None = None, revoked: bool = False):
        """Tell every subscriber of the new models among keys (NwdafMLModelProvNotif); with
        entries (and until), of those models instead of the active ones; with only, just the
        subscriptions whose notifCorreId is in it."""
        self.prune()
        with self._lock:
            subs = dict(self.subs)
        skipped = 0
        for sid, body in subs.items():
            if only is not None and body.get("notifCorreId") not in only:
                skipped += 1
                continue
            notifs = self.matching(body, keys, entries, until, revoked)
            if not notifs:
                continue
            for n in notifs:
                if body.get("notifCorreId"):
                    n["notifCorreId"] = body["notifCorreId"]
            payload = json.dumps({"eventNotifs": notifs, "subscriptionId": sid}).encode()
            req = urllib.request.Request(body["notifUri"], data=payload, method="POST",
                                         headers={"Content-Type": "application/json"})
            try:
                with urlopen(req, timeout=10, context=self._ctx) as r:
                    log.info("notified %s of %d models: %s", sid, len(notifs), r.status)
            except Exception as e:  # a consumer that cannot be reached gets the models at its next subscribe
                log.warning("notify %s at %s failed: %s", sid, body["notifUri"], e)
        if skipped:
            log.info("%d subscriptions of unregistered consumers not notified (they learn it at their next subscribe)", skipped)

    # --- ASGI ----------------------------------------------------------------------------
    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                m = await receive()
                if m["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif m["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        body = b""
        while True:
            m = await receive()
            body += m.get("body", b"")
            if not m.get("more_body"):
                break
        if self.health_port is not None and (scope.get("server") or (None, None))[1] == self.health_port \
                and scope["path"] != "/healthz":
            status, payload = problem(404, "RESOURCE_NOT_FOUND", "no such resource")
            headers = {}
        else:
            status, payload, headers = self.route(scope["method"], scope["path"], body)
        hdrs = [(k.encode(), v.encode()) for k, v in headers.items()]
        if payload is None:
            await send({"type": "http.response.start", "status": status, "headers": hdrs})
            await send({"type": "http.response.body", "body": b""})
            return
        if isinstance(payload, bytes):
            data, ctype = payload, "application/json"
        else:
            data = json.dumps(payload).encode()
            ctype = "application/problem+json" if status >= 400 else "application/json"
        hdrs.append((b"content-type", ctype.encode()))
        await send({"type": "http.response.start", "status": status, "headers": hdrs})
        await send({"type": "http.response.body", "body": data})

    def route(self, method: str, path: str, raw: bytes):
        if path.startswith("/models/") and path.endswith(".json") and method == "GET":
            b = self.registry.artefact(path[len("/models/"):-len(".json")])
            return (200, b, {}) if b is not None else (404, *problem(404, "RESOURCE_NOT_FOUND", "no such model")[1:], {})
        if path == API + "/subscriptions" and method == "POST":
            try:
                body = json.loads(raw)
            except ValueError:
                s, b = problem(400, "INVALID_MSG_FORMAT", "the body is not JSON")
                return s, b, {}
            return self.create(body)
        if path.startswith(API + "/subscriptions/"):
            sid = path[len(API + "/subscriptions/"):]
            if method == "DELETE":
                s = self.delete(sid)
                return (s, None, {}) if s == 204 else (s, problem(404, "SUBSCRIPTION_NOT_FOUND", "no such subscription")[1], {})
            if method == "PUT":
                try:
                    body = json.loads(raw)
                except ValueError:
                    s, b = problem(400, "INVALID_MSG_FORMAT", "the body is not JSON")
                    return s, b, {}
                s, b = self.update(sid, body)
                return s, b, {}
        if self.monitor is not None and path == "/mlmodelmonitor-notify" and method == "POST":
            try:
                body = json.loads(raw)
            except ValueError:
                s, b = problem(400, "INVALID_MSG_FORMAT", "the body is not JSON")
                return s, b, {}
            s, b = self.monitor.notified(body)
            return s, b, {}
        if self.registrations is not None and path.startswith(registrations.PATH):
            if path == registrations.PATH and method == "POST":
                try:
                    body = json.loads(raw)
                except ValueError:
                    s, b = problem(400, "INVALID_MSG_FORMAT", "the body is not JSON")
                    return s, b, {}
                return self.registrations.create(body)
            rid = path[len(registrations.PATH) + 1:]
            if path.startswith(registrations.PATH + "/") and rid and "/" not in rid and method == "DELETE":
                s = self.registrations.delete(rid)
                return (s, None, {}) if s == 204 else (s, problem(404, "RESOURCE_NOT_FOUND", "no such registration")[1], {})
        if path == "/healthz":
            return 200, {"status": "ok"}, {}
        s, b = problem(404, "RESOURCE_NOT_FOUND", "no such resource")
        return s, b, {}


def next_full_run(now: dt.datetime, every: dt.timedelta, ready: list) -> dt.datetime:
    """The next full training run: after `every`, or earlier, when a target whose history was too
    short becomes long enough (data readiness, not a fixed clock)."""
    nxt = now + every
    later = [r for r in ready if r > now]
    return min([nxt] + later)


def startup_privilege_check(url: str, database: str, allow_broad: bool, timeout_ms: int = 10000):
    """Refuses to start (SystemExit) with a MongoDB credential broader than find on agg_series
    (e.g. the NWDAF's own). MongoDB unreachable at startup is not fatal (the MTLF serves its
    models without it): the check then runs before every training run (train_loop)."""
    import pymongo
    import pymongo.errors

    from . import data
    try:
        with pymongo.MongoClient(url, serverSelectionTimeoutMS=timeout_ms) as client:
            status, msg = data.check_least_privilege(client[database], allow_broad=allow_broad)
    except data.BroadCredentials as e:
        raise SystemExit(f"refusing to start: {e}") from e
    except pymongo.errors.PyMongoError as e:
        log.warning("MongoDB credential not checked at startup (%s): it is checked before every training run",
                    type(e).__name__)
        return
    (log.info if status == "restricted" else log.warning)("%s", msg)


def train_loop(service: Service, db, every: dt.timedelta, stop: threading.Event, since: dt.datetime | None = None,
               allow_broad_db: bool = False):
    """A full training run every `every`; between them, runs for the keys the accuracy monitor
    asks for (accuracy-triggered retraining). Before each run the MongoDB credential is checked
    (data.check_least_privilege): a credential broader than find on agg_series skips the run, so
    no data is read with it."""
    from . import data, train
    mon = service.monitor
    next_full = dt.datetime.now(dt.timezone.utc)
    while not stop.is_set():
        now = dt.datetime.now(dt.timezone.utc)
        keys = None if now >= next_full else (mon.take() if mon else set())
        if keys is None or keys:
            ready = []
            before = service.registry.active()
            try:
                data.check_least_privilege(db, allow_broad=allow_broad_db)
                promoted = train.run_once(db, service.registry, since=since, keys=keys, ready=ready)
                if promoted:
                    service.notify({t.key for t, _ in promoted})
            except Exception:
                log.exception("training run failed")
            # Revoke every version that stopped being active in this run (retired, or replaced:
            # the replacement's own notification may be lost), also after a failed run.
            after = service.registry.active()
            gone = {k: e for k, e in before.items() if (after.get(k) or {}).get("sha256") != e.get("sha256")}
            if gone:
                log.info("revoking %d models no longer active: %s", len(gone), ", ".join(sorted(gone)))
                service.revoke(gone)
            if keys is None:
                next_full = next_full_run(now, every, ready)
                if next_full < now + every:
                    log.info("next training run at %s: a target's history is long enough then",
                             next_full.strftime("%Y-%m-%dT%H:%M:%SZ"))
        if mon:
            mon.sync()
            wait = min(every.total_seconds(), mon.period)
            mon.wake.wait(max(1.0, min(wait, (next_full - dt.datetime.now(dt.timezone.utc)).total_seconds())))
            mon.wake.clear()
        else:
            stop.wait(max(1.0, (next_full - dt.datetime.now(dt.timezone.utc)).total_seconds()))


def main():
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--registry", required=True)
    p.add_argument("--base-url", required=True, help="the URL consumers reach this MTLF at (mLModelUrl prefix)")
    p.add_argument("--bind", default="0.0.0.0:8080")
    p.add_argument("--mongo-url-file")
    p.add_argument("--allow-broad-db-credentials", action="store_true",
                   help="accept a MongoDB credential that grants more than find on <database>.agg_series "
                        "(development only; the deployment uses the MTLF's own user, deploy/mtlf/mongodb)")
    p.add_argument("--database", default="nwdaf")
    p.add_argument("--train-every", default="6h")
    p.add_argument("--notify-ca", help="CA bundle to verify the AnLF callbacks (https)")
    p.add_argument("--history-since", help="train on the history from this UTC time only (ISO 8601)")
    p.add_argument("--anlf-api-root", help="the AnLF (NWDAF) to monitor the models' accuracy at (Nnwdaf_MLModelMonitor)")
    p.add_argument("--gbt", action="store_true",
                   help="also train gradient-boosted quantile trees; served where they beat Holt-Winters")
    p.add_argument("--horizon-limited", action="store_true",
                   help="serve a model only up to the horizon where it beat the seasonal-naive baseline on the day "
                        "before the holdout, confirmed on the holdout (the AnLF answers beyond it with the baseline; "
                        "needs an AnLF that honours maxHorizonSeconds that way)")
    p.add_argument("--tls-cert", help="serve HTTPS with this certificate chain (PEM); with --tls-key")
    p.add_argument("--tls-key", help="the private key of --tls-cert (PEM)")
    p.add_argument("--tls-client-ca", help="also require client certificates signed by this CA (mutual TLS); "
                   "the AnLF must then present one")
    p.add_argument("--health-bind", help="also serve /healthz (and nothing else) over plain HTTP here, e.g. "
                   "0.0.0.0:8081, for the kubelet probes: with --tls-client-ca kubelet cannot pass an HTTPS probe")
    p.add_argument("--monitor-unregistered", action="store_true",
                   help="monitor every active model at --anlf-api-root, registered or not (the behaviour before "
                        "Nnwdaf_MLModelMonitor_Register was served)")
    p.add_argument("--auto-promote", action="store_true",
                   help="promote a candidate that passes every gate (off by default: passing candidates are only "
                        "recorded as validated and the AnLF answers with its baseline)")
    p.add_argument("--anlf-disable-below", type=int, default=50,
                   help="the NWDAF's analytics.prediction.disableBelow: the strict promotion gate refuses a model "
                        "the AnLF would disable on the holdout (keep the two equal)")
    p.add_argument("--accuracy-threshold", type=int, default=50,
                   help="retrain a model whose accuracy (percent of correct predictions) falls below this")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from hypercorn.asyncio import serve

    from .registry import Registry
    reg = Registry(args.registry)
    from . import train as _t
    _t.AUTO_PROMOTE = args.auto_promote
    _t.ANLF_DISABLE_BELOW = args.anlf_disable_below
    if args.gbt or args.horizon_limited:
        from . import train as _train
        _train.GBT = _train.GBT or args.gbt
        _train.HORIZON_LIMITED = args.horizon_limited
    regs = registrations.Registrations(reg.root, args.base_url)
    mon = None
    if args.anlf_api_root:
        from .monitor import Monitor
        mon = Monitor(reg, args.anlf_api_root, args.base_url, args.accuracy_threshold, args.notify_ca,
                      registrations=None if args.monitor_unregistered else regs)
    cfg = server_config(args.bind, args.tls_cert, args.tls_key, args.tls_client_ca, args.base_url, args.health_bind)
    svc = Service(reg, args.base_url, args.notify_ca, mon, health_port=_port(args.health_bind) if args.health_bind else None,
                  registrations=regs)
    stop = threading.Event()
    if args.mongo_url_file:
        import pymongo
        url = open(args.mongo_url_file).read().strip()
        db = pymongo.MongoClient(url, tz_aware=True)[args.database]
        startup_privilege_check(url, args.database, args.allow_broad_db_credentials)
        unit = {"h": 3600, "m": 60}[args.train_every[-1]]
        every = dt.timedelta(seconds=int(args.train_every[:-1]) * unit)
        from .train import parse_since
        threading.Thread(target=train_loop, args=(svc, db, every, stop, parse_since(args.history_since)),
                         kwargs={"allow_broad_db": args.allow_broad_db_credentials}, daemon=True).start()
    asyncio.run(serve(svc, cfg))


def _port(bind: str) -> int:
    host, sep, port = bind.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise SystemExit(f"not host:port: {bind}")
    return int(port)


def _config_class():
    from hypercorn.config import Config

    class _Config(Config):
        """Hypercorn's TLS context (TLS >= 1.2, ECDHE+AESGCM) with the options its
        create_ssl_context clears again: no renegotiation, the server's cipher order."""

        def create_ssl_context(self):
            ctx = super().create_ssl_context()
            if ctx is not None:
                ctx.options |= ssl.OP_NO_RENEGOTIATION | ssl.OP_CIPHER_SERVER_PREFERENCE
            return ctx
    return _Config


def server_config(bind: str, cert: str | None = None, key: str | None = None, client_ca: str | None = None,
                  base_url: str = "", health_bind: str | None = None):
    """The Hypercorn configuration: plain HTTP (the default), or HTTPS with a server
    certificate, optionally requiring client certificates. The AnLF authenticates the MTLF by the
    certificate (its sbiClient.caFile) and pins every artefact by the SHA-256 in its URL; over plain
    HTTP the model URLs and digests in the provisioning responses are unauthenticated.
    health_bind adds a plain-HTTP listener on the same event loop for the kubelet probes; Service
    answers only /healthz there (its health_port), so a probe still needs the application to
    answer, which a tcpSocket probe would not."""
    if bool(cert) != bool(key):
        raise SystemExit("--tls-cert and --tls-key go together")
    if client_ca and not cert:
        raise SystemExit("--tls-client-ca needs --tls-cert and --tls-key")
    if cert and base_url and not base_url.startswith("https://"):
        raise SystemExit("with TLS, --base-url must be https:// (it prefixes the model URLs)")
    cfg = _config_class()()
    cfg.bind = [bind]
    if health_bind:
        if _port(health_bind) == _port(bind):
            raise SystemExit("--health-bind needs a port of its own")
        # Hypercorn binds insecure_bind only next to TLS sockets; without TLS, bind is plain.
        if cert:
            cfg.insecure_bind = [health_bind]
        else:
            cfg.bind = [bind, health_bind]
    cfg.accesslog = None
    if cert:
        # Fail at startup, not at the first handshake: the certificate and key must load and
        # match, and the client CA must hold at least one certificate (this context only checks
        # them; Hypercorn builds its own from the same files, _Config). Hypercorn reads these
        # files once, when it starts: a renewed certificate (e.g. a rotated Secret) takes effect
        # at the next restart (tests/test_tls.py test_rotation_needs_a_restart). Any client
        # certificate the client CA signed is accepted (Hypercorn 0.17 gives the application no
        # peer certificate to check a name on): the client CA must issue to the AnLF only.
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        try:
            ctx.load_cert_chain(cert, key)
            if client_ca:
                ctx.load_verify_locations(client_ca)
                if not ctx.get_ca_certs():
                    raise ssl.SSLError(f"no CA certificate in {client_ca}")
        except (OSError, ssl.SSLError) as e:
            raise SystemExit(f"TLS configuration: {e}") from e
        cfg.certfile, cfg.keyfile = cert, key
        if client_ca:
            cfg.ca_certs, cfg.verify_mode = client_ca, ssl.CERT_REQUIRED
    return cfg


if __name__ == "__main__":
    main()
