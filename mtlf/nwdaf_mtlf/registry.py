# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The minimal model registry: a directory with the artefacts, named by their SHA-256, and
index.json, which records per model key the active version, the earlier ones and their
evaluations. Writes are atomic (temporary file, then rename)."""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import tempfile
import threading

KEEP_VERSIONS = 10


class Registry:
    def __init__(self, root: str):
        self.root = pathlib.Path(root)
        (self.root / "models").mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._index_path = self.root / "index.json"

    def _read(self) -> dict:
        try:
            return json.loads(self._index_path.read_text())
        except FileNotFoundError:
            return {"keys": {}, "nextUniqueId": 1}

    def _write_atomic(self, path: pathlib.Path, data: bytes):
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def promote(self, key: str, artefact_bytes: bytes, sha: str, meta: dict) -> dict:
        """Store an artefact and make it the active version of key; returns the version entry."""
        with self._lock:
            self._write_atomic(self.root / "models" / f"{sha}.json", artefact_bytes)
            index = self._read()
            uid = index.get("nextUniqueId", 1)
            index["nextUniqueId"] = uid + 1
            entry = dict(meta, sha256=sha, modelUniqueId=uid,
                         promotedAt=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            k = index["keys"].setdefault(key, {"versions": []})
            k["versions"] = ([entry] + k["versions"])[:KEEP_VERSIONS]
            k["active"] = entry
            self._write_atomic(self._index_path, json.dumps(index, indent=1).encode())
            return entry

    def stage(self, key: str, artefact_bytes: bytes, sha: str, meta: dict) -> dict:
        """Store a validated candidate's artefact (served at /models/<sha>.json, for shadow
        evaluation at the AnLF) as the key's "validated" entry, without making it active."""
        with self._lock:
            self._write_atomic(self.root / "models" / f"{sha}.json", artefact_bytes)
            index = self._read()
            entry = dict(meta, sha256=sha, stagedAt=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            k = index["keys"].setdefault(key, {"versions": []})
            k["validated"] = entry
            self._write_atomic(self._index_path, json.dumps(index, indent=1).encode())
            return entry

    def promote_staged(self, key: str, sha: str, by: str) -> dict:
        """The operator's promotion of the key's staged candidate (exactly that artefact)."""
        with self._lock:
            k = self._read()["keys"].get(key) or {}
        v = k.get("validated")
        if not v or v.get("sha256") != sha:
            raise ValueError(f"{key}: no staged candidate with sha256 {sha}")
        b = self.artefact(sha)
        if b is None:
            raise ValueError(f"{key}: the staged artefact {sha} is missing")
        meta = {x: y for x, y in v.items() if x not in ("sha256", "stagedAt", "modelUniqueId", "promotedAt")}
        return self.promote(key, b, sha, dict(meta, promotedBy=by, stagedAt=v.get("stagedAt")))

    def reject(self, key: str, meta: dict):
        """Record a candidate that failed the promotion gate (kept for inspection)."""
        with self._lock:
            index = self._read()
            k = index["keys"].setdefault(key, {"versions": []})
            k["lastRejected"] = dict(meta, at=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            self._write_atomic(self._index_path, json.dumps(index, indent=1).encode())

    def retire(self, key: str, model_unique_id: int, meta: dict) -> bool:
        """Withdraw the active version of key (it no longer beats the baseline): it is no longer
        offered, so the AnLF answers with the baseline until a candidate passes the gate. Only
        the version named by model_unique_id is retired (not one promoted meanwhile); the
        version stays in the history. Returns whether it was retired."""
        with self._lock:
            index = self._read()
            k = index["keys"].get(key)
            if not k or not k.get("active") or k["active"].get("modelUniqueId") != model_unique_id:
                return False
            k["lastRetired"] = dict(meta, modelId=k["active"].get("modelId"), modelUniqueId=model_unique_id,
                                    at=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            del k["active"]
            self._write_atomic(self._index_path, json.dumps(index, indent=1).encode())
            return True

    def active(self) -> dict:
        """key -> active version entry."""
        with self._lock:
            return {k: v["active"] for k, v in self._read()["keys"].items() if "active" in v}

    def artefact(self, sha: str) -> bytes | None:
        if len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
            return None
        p = self.root / "models" / f"{sha}.json"
        return p.read_bytes() if p.exists() else None
