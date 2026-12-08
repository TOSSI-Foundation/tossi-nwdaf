# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Nnwdaf_MLModelMonitor_Register and _Deregister at the NWDAF containing MTLF (TS 29.520 clause
4.7.2.2 and 4.7.2.3; Rel-18 YAML TS29520_Nnwdaf_MLModelMonitor.yaml 1.0.2, MLModelMonitorReg;
TS 23.288 V18.13.0 clause 6.2E.3.2):

  POST   /nnwdaf-mlmodelmonitor/v1/registrations          201, Location .../registrations/{id}
  DELETE /nnwdaf-mlmodelmonitor/v1/registrations/{id}     204, or 404

An NWDAF containing AnLF registers when it starts using a model (modelId: its modelUniqueId,
consumerId: its NF instance ID, or consumerSetId) and deregisters when it stops. The MTLF then
monitors (clause 6.2E.3.3 step 0: subscribes to the accuracy at the AnLF for) the active models
that are registered; that subscription is the Monitor's, with a lifecycle of its own.

Kept in registrations.json next to the registry (atomic writes), so they survive a restart.
Local rules (not TS 29.520 requirements): a registration of the same consumer and model as an
existing one is answered with that one (201, the same Location), so a consumer that registers
again after a restart, or retries, does not create duplicates; modelAccuInd (analytics transfer)
and tgtUe (UE targets; privacy rule: aggregates only) are refused, not ignored; at most MAX
registrations.
"""

from __future__ import annotations

import json
import os
import pathlib
import tempfile
import threading
import uuid

API = "/nnwdaf-mlmodelmonitor/v1"
PATH = API + "/registrations"
FILE = "registrations.json"
# The consumerIds that ever registered (they speak Nnwdaf_MLModelMonitor_Register, and this
# project's NWDAF also honours validityPeriod): Service.revoke tells only them.
CONSUMERS_FILE = "registered-consumers.json"
MAX = 1024


def _problem(status: int, cause: str, detail: str, param: str | None = None) -> tuple[int, dict]:
    p = {"status": status, "cause": cause, "detail": detail}
    if param:
        p["invalidParams"] = [{"param": param, "reason": detail}]
    return status, p


def _uuid(v) -> bool:
    try:
        return isinstance(v, str) and str(uuid.UUID(v)) == v.lower()
    except ValueError:
        return False


class Registrations:
    def __init__(self, root: str | os.PathLike | None, base_url: str):
        self.base = base_url.rstrip("/")
        self._path = pathlib.Path(root) / FILE if root is not None else None
        self._cpath = pathlib.Path(root) / CONSUMERS_FILE if root is not None else None
        self._lock = threading.Lock()
        self.regs: dict[str, dict] = self._load()
        self.seen: set[str] = self._load_seen() | {r["consumerId"] for r in self.regs.values() if r.get("consumerId")}

    def _load(self) -> dict:
        if self._path is None:
            return {}
        try:
            d = json.loads(self._path.read_text())
        except (OSError, ValueError):
            return {}
        return {k: v for k, v in d.items() if isinstance(v, dict) and isinstance(v.get("modelId"), int)} \
            if isinstance(d, dict) else {}

    def _load_seen(self) -> set:
        if self._cpath is None:
            return set()
        try:
            d = json.loads(self._cpath.read_text())
        except (OSError, ValueError):
            return set()
        return {c for c in d if isinstance(c, str)} if isinstance(d, list) else set()

    @staticmethod
    def _write(path: pathlib.Path, data):
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        with os.fdopen(fd, "w") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def _save(self):
        if self._path is None:
            return
        self._write(self._path, self.regs)
        self._write(self._cpath, sorted(self.seen))

    def location(self, rid: str) -> str:
        return f"{self.base}{PATH}/{rid}"

    @staticmethod
    def check(body) -> tuple[int, dict] | None:
        if not isinstance(body, dict):
            return _problem(400, "INVALID_MSG_FORMAT", "the body is not an MLModelMonitorReg")
        mid = body.get("modelId")
        if not isinstance(mid, int) or isinstance(mid, bool) or mid < 0:
            return _problem(400, "MANDATORY_IE_INCORRECT", "modelId must be a Uinteger", "modelId")
        if ("consumerId" in body) == ("consumerSetId" in body):
            return _problem(400, "MANDATORY_IE_INCORRECT", "exactly one of consumerId and consumerSetId", "consumerId")
        if "consumerId" in body and not _uuid(body["consumerId"]):
            return _problem(400, "MANDATORY_IE_INCORRECT", "consumerId must be an NfInstanceId (UUID)", "consumerId")
        if "consumerSetId" in body and not (isinstance(body["consumerSetId"], str) and body["consumerSetId"]):
            return _problem(400, "MANDATORY_IE_INCORRECT", "consumerSetId must be an NfSetId", "consumerSetId")
        for attr in ("modelAccuInd", "tgtUe"):
            if body.get(attr):
                return _problem(400, "OPTIONAL_IE_INCORRECT", f"{attr} is not supported", attr)
        return None

    @staticmethod
    def _consumer(b: dict) -> str:
        return b.get("consumerId") or "set:" + b.get("consumerSetId", "")

    def create(self, body) -> tuple[int, dict, dict]:
        bad = self.check(body)
        if bad:
            return bad[0], bad[1], {}
        with self._lock:
            for rid, r in self.regs.items():
                if self._consumer(r) == self._consumer(body) and r["modelId"] == body["modelId"]:
                    return 201, r, {"location": self.location(rid)}
            if len(self.regs) >= MAX:
                s, p = _problem(403, "SYSTEM_FAILURE", "too many ML model monitoring registrations")
                return s, p, {}
            rid = str(uuid.uuid4())
            self.regs[rid] = dict(body)
            if body.get("consumerId"):
                self.seen.add(body["consumerId"])
            self._save()
        return 201, body, {"location": self.location(rid)}

    def delete(self, rid: str) -> int:
        with self._lock:
            if self.regs.pop(rid, None) is None:
                return 404
            self._save()
            return 204

    def consumers(self) -> set[str]:
        """The consumerIds (NF instance IDs) that ever registered, kept across restarts."""
        with self._lock:
            return set(self.seen)

    def prune(self, active: set) -> int:
        """Drop the registrations of models that are no longer active (retired: a new version gets
        a new modelUniqueId, so they cannot apply again); also those an AnLF left behind (a crash,
        no Deregister). The consumers that registered are kept. Returns the number dropped."""
        with self._lock:
            gone = [rid for rid, r in self.regs.items() if r["modelId"] not in active]
            for rid in gone:
                del self.regs[rid]
            if gone:
                self._save()
            return len(gone)

    def models(self) -> set[int]:
        """The registered modelIds (modelUniqueIds)."""
        with self._lock:
            return {r["modelId"] for r in self.regs.values()}
