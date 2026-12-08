# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Accuracy-triggered retraining through Nnwdaf_MLModelMonitor (TS 29.520).

The MTLF subscribes at the AnLF (the NWDAF that uses its models) to the accuracy of its active
models, by modelUniqueId (MLModelMonitorSub: modelIds, notificationUri, notifCorrId,
modelMetric ACCURACY, accuThreshold, eventReportReq.repPeriod and monDur). The AnLF keeps
subscriptions in memory: the MTLF renews it with PUT at every sync and subscribes again after a
404; it deletes it when no model is active.

Restarts. The subscription's Location is kept in monitor.json next to the registry, so that an
MTLF restart renews the same subscription instead of creating a second one (the first would stay
at the AnLF, notifying, until the AnLF restarts; the AnLF accepts a bounded number). Each
POST/PUT also sets eventReportReq.monDur to now + `lease` (TS 29.523 ReportingInformation: the
end of the monitoring): the AnLF ends a subscription that is no longer renewed, also when the
registry volume, and with it the Location, is lost. A kept Location is used only with the AnLF
root it was created at.

A notification (MLModelMonitorNotify) whose mlModelAcc of an active model is below the threshold
asks for that key to be retrained early, at most once per `min_gap` for a key; the usual
training run then decides (candidate promoted, active kept, or retired when it no longer beats
the seasonal-naive baseline). Only the keys named are retrained.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import pathlib
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("mtlf.monitor")

API = "/nnwdaf-mlmodelmonitor/v1"
NOTIFY_PATH = "/mlmodelmonitor-notify"
CORR_ID = "mtlf-accuracy"
STATE_FILE = "monitor.json"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # a 3xx is answered as an error: never follow it (e.g. from https to http)


def urlopen(req, timeout: float, context: ssl.SSLContext | None = None):
    """urllib.request.urlopen without redirects: the MTLF's requests (monitoring subscription,
    model notifications) go only to the URI they were addressed to."""
    return urllib.request.build_opener(_NoRedirect, urllib.request.HTTPSHandler(context=context)).open(req, timeout=timeout)


def _interval(info: dict) -> str:
    w = info.get("monitorInterval") or {}
    return f"{w.get('startTime', '?')}..{w.get('stopTime', '?')}"


class Monitor:
    def __init__(self, registry, anlf_root: str, base_url: str, threshold: int = 50, ca: str | None = None,
                 period: int = 600, min_gap: dt.timedelta = dt.timedelta(hours=1),
                 lease: dt.timedelta = dt.timedelta(hours=1), registrations=None):
        self.registry = registry
        # registrations.Registrations: monitor only the active models an AnLF registered (TS 23.288
        # clause 6.2E.3.3 step 0); None: every active model.
        self.registrations = registrations
        self.anlf = anlf_root.rstrip("/") + API
        self.notify_uri = base_url.rstrip("/") + NOTIFY_PATH
        self.threshold, self.period, self.min_gap, self.lease = threshold, period, min_gap, lease
        self._ctx = ssl.create_default_context(cafile=ca) if ca else None
        self._lock = threading.Lock()
        root = getattr(registry, "root", None)
        self._state_path = pathlib.Path(root) / STATE_FILE if root is not None else None
        self.location: str | None = self._load()
        self.pending: set[str] = set()  # keys to retrain
        self.last: dict[str, dt.datetime] = {}  # key -> last triggered
        self.wake = threading.Event()

    @staticmethod
    def _valid(loc) -> bool:
        """Whether loc is the URI of an Individual NWDAF ML model monitoring Subscription. Its
        authority is the AnLF's own (its registered address), which need not be the one this MTLF
        was configured with (e.g. a service name and its cluster FQDN)."""
        if not isinstance(loc, str):
            return False
        u = urllib.parse.urlsplit(loc)
        head, _, sid = u.path.rpartition("/")
        return u.scheme in ("http", "https") and bool(u.netloc) and head.endswith(API + "/subscriptions") and bool(sid)

    def _load(self) -> str | None:
        if self._state_path is None:
            return None
        try:
            st = json.loads(self._state_path.read_text())
        except FileNotFoundError:
            return None
        except ValueError:
            log.warning("%s is not JSON: subscribing anew", self._state_path)
            return None
        if not isinstance(st, dict) or st.get("anlf") != self.anlf or not self._valid(st.get("location")):
            return None  # subscribed at another AnLF (configuration changed), or nothing
        loc = st["location"]
        log.info("monitoring subscription restored: %s", loc)
        return loc

    def _set_location(self, loc: str | None):
        self.location = loc
        if self._state_path is None:
            return
        try:
            if loc is None:
                self._state_path.unlink(missing_ok=True)
            else:
                self.registry._write_atomic(self._state_path, json.dumps({"anlf": self.anlf, "location": loc}).encode())
        except OSError as e:  # the lease ends a subscription whose Location was lost
            log.warning("%s: %s", self._state_path, e)

    def body(self, ids: list[int], now: dt.datetime | None = None) -> dict:
        now = now or dt.datetime.now(dt.timezone.utc)
        end = (now + self.lease).astimezone(dt.timezone.utc).replace(microsecond=0)
        return {"modelIds": ids, "notificationUri": self.notify_uri, "notifCorrId": CORR_ID, "modelMetric": "ACCURACY",
                "accuThreshold": self.threshold,
                "eventReportReq": {"repPeriod": self.period, "monDur": end.strftime("%Y-%m-%dT%H:%M:%SZ")}}

    def active_ids(self) -> dict[int, str]:
        """modelUniqueId -> key of the active models."""
        reg = self.registrations.models() if self.registrations is not None else None
        return {e["modelUniqueId"]: k for k, e in self.registry.active().items()
                if e.get("modelUniqueId") and (reg is None or e["modelUniqueId"] in reg)}

    def _call(self, method: str, url: str, body: dict | None = None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
        with urlopen(req, timeout=10, context=self._ctx) as r:
            return r.status, r.headers.get("Location")

    def sync(self):
        """Create, renew or delete the subscription for the active models."""
        ids = sorted(self.active_ids())
        try:
            if not ids:
                if self.location:
                    try:
                        self._call("DELETE", self.location)
                    except urllib.error.HTTPError as e:
                        if e.code != 404:  # 404: already gone (AnLF restart, monDur reached)
                            raise
                    log.info("monitoring subscription deleted: no active model")
                    self._set_location(None)
                return
            if self.location:
                try:
                    self._call("PUT", self.location, self.body(ids))
                    return
                except urllib.error.HTTPError as e:
                    if e.code != 404:
                        raise
                    log.info("monitoring subscription gone at the AnLF (restart or monDur): subscribing again")
                    self._set_location(None)
            _, loc = self._call("POST", self.anlf + "/subscriptions", self.body(ids))
            if not self._valid(loc):
                raise ValueError(f"201 without a subscription Location: {loc!r}")
            self._set_location(loc)
            log.info("monitoring the accuracy of %d models at %s", len(ids), loc)
        except Exception as e:  # the AnLF may be down: try again at the next sync
            log.warning("monitoring subscription at %s: %s", self.anlf, e)

    def notified(self, body: dict, now: dt.datetime | None = None) -> tuple[int, dict | None]:
        """Handle MLModelMonitorNotify: 204, or 400 with a problem."""
        if not isinstance(body, dict) or body.get("notifCorrId") != CORR_ID:
            return 400, {"status": 400, "cause": "INVALID_MSG_FORMAT", "detail": "unknown notifCorrId"}
        now = now or dt.datetime.now(dt.timezone.utc)
        ids = self.active_ids()
        due = []
        for info in body.get("modelAccuInfos") or []:
            key = ids.get(info.get("modelId"))
            acc = info.get("mlModelAcc")
            if key is None or not isinstance(acc, int):
                continue
            log.info("%s: accuracy of %s %d%% (AnLF; %s inferences in the interval %s)", key, info.get("modelId"), acc,
                     info.get("inferenceNum", "?"), _interval(info))
            if acc >= self.threshold:
                continue
            with self._lock:
                if key in self.last and now - self.last[key] < self.min_gap:
                    continue
                self.last[key] = now
                self.pending.add(key)
            due.append((key, acc, info.get("inferenceNum")))
        for key, acc, n in due:
            log.warning("%s: accuracy %d%% < %d%% (%s inferences in the interval): retraining", key, acc, self.threshold,
                        "?" if n is None else n)
        if due:
            self.wake.set()
        return 204, None

    def take(self) -> set[str]:
        with self._lock:
            keys, self.pending = self.pending, set()
        return keys
