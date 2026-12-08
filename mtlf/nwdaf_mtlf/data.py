# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Training data: the one-minute aggregates the NWDAF keeps in MongoDB (collection agg_series),
read as regular series (NaN for missing bins; several subjects of one NF type averaged per bin,
as the AnLF does). Aggregates only: the collection holds no UE data (privacy rule)."""

from __future__ import annotations

import dataclasses
import datetime as dt

import numpy as np

COLLECTION = "agg_series"

# The only privilege the MTLF needs: find on <database>.agg_series (MongoDB authorises distinct
# by find). deploy/mtlf/mongodb/role-apply.js creates the role mtlfHistoryReader with exactly this.
NEEDED_ACTIONS = frozenset({"find"})


class BroadCredentials(Exception):
    """The MTLF's MongoDB credential grants more than find on <database>.agg_series."""


def _resource(r: dict) -> str:
    if r.get("cluster"):
        return "cluster"
    if r.get("anyResource"):
        return "anyResource"
    return f"{r.get('db') or '*'}.{r.get('collection') or '*'}"


def check_least_privilege(db, allow_broad: bool = False) -> tuple[str, str]:
    """Checks the effective privileges of the MongoDB credential in use (connectionStatus with
    showPrivileges: no data is read). Returns (status, message):

    - ("restricted", ...): authenticated, and nothing beyond find on <database>.agg_series;
    - ("unauthenticated", ...): the server has no authentication (tests, development): there is
      no credential to judge;
    - ("broad-allowed", ...): broader privileges, accepted because allow_broad is set.

    Raises BroadCredentials for broader privileges (e.g. the NWDAF's own readWrite user, or
    root) unless allow_broad is set."""
    st = db.command("connectionStatus", showPrivileges=True)
    info = st.get("authInfo") or {}
    users = [f"{u.get('user')}@{u.get('db')}" for u in info.get("authenticatedUsers") or []]
    if not users:
        return "unauthenticated", "MongoDB without authentication: the least-privilege check does not apply"
    extra = []
    for priv in info.get("authenticatedUserPrivileges") or []:
        r, actions = priv.get("resource") or {}, set(priv.get("actions") or [])
        if r == {"db": db.name, "collection": COLLECTION} and actions <= NEEDED_ACTIONS:
            continue
        shown = sorted(actions)
        extra.append(f"{_resource(r)}: {','.join(shown[:4])}" + (f",... ({len(shown)} actions)" if len(shown) > 4 else ""))
    if not extra:
        return "restricted", f"MongoDB credential {','.join(users)}: find on {db.name}.{COLLECTION} only"
    msg = (f"MongoDB credential {','.join(users)} grants more than find on {db.name}.{COLLECTION} "
           f"({len(extra)} more privileges, e.g. {'; '.join(sorted(extra)[:3])}): use the MTLF's own user "
           "(deploy/mtlf/mongodb/README.md), not the NWDAF's")
    if allow_broad:
        return "broad-allowed", msg + " (accepted: --allow-broad-db-credentials)"
    raise BroadCredentials(msg)


@dataclasses.dataclass(frozen=True)
class Target:
    """One model to train: its key, the series and subject it reads, and the value."""
    key: str
    analytics_id: str
    series: str
    subject: dict
    value: str
    clip_min: float | None = 0.0
    clip_max: float | None = None


def targets(db) -> list[Target]:
    """The models to train, from the subjects present in the history."""
    coll = db[COLLECTION]
    out = []
    for nf_type in sorted(coll.distinct("subject.nfType", {"series": "nf_load"})):
        for value in ("load_mean", "load_max"):
            out.append(Target(f"NF_LOAD/{nf_type}/{value}", "NF_LOAD", "nf_load", {"nfType": nf_type}, value, 0.0, 100.0))
    for snssai in sorted(coll.distinct("subject.snssai", {"series": "slice_sessions"})):
        out.append(Target(f"NSI_LOAD_LEVEL/{snssai}/sessions_mean", "NSI_LOAD_LEVEL", "slice_sessions", {"snssai": snssai}, "sessions_mean"))
    for snssai in sorted(coll.distinct("subject.snssai", {"series": "slice_ues"})):
        out.append(Target(f"NSI_LOAD_LEVEL/{snssai}/ues_mean", "NSI_LOAD_LEVEL", "slice_ues", {"snssai": snssai}, "ues_mean"))
    for tai in sorted(coll.distinct("subject.tai", {"series": "ta_ues"})):
        out.append(Target(f"NETWORK_PERFORMANCE/{tai}/ues_mean", "NETWORK_PERFORMANCE", "ta_ues", {"tai": tai}, "ues_mean"))
    return out


def grid(docs, value: str, start: dt.datetime, end: dt.datetime, step: int) -> np.ndarray:
    n = max(0, int((end - start).total_seconds() // step))
    s, c = np.zeros(n), np.zeros(n)
    t0 = start.timestamp()
    for d in docs:
        v = d.get("values", {}).get(value)
        t = d["start"]
        if t.tzinfo is None:
            t = t.replace(tzinfo=dt.timezone.utc)
        i = int((t.timestamp() - t0) // step)
        if v is None or not (0 <= i < n):
            continue
        s[i] += v
        c[i] += 1
    with np.errstate(invalid="ignore", divide="ignore"):
        y = np.where(c > 0, s / np.maximum(c, 1), np.nan)
    return y


def fetch(db, target: Target, start: dt.datetime, end: dt.datetime, subject: bool = False) -> list:
    """The target's documents in [start, end); with subject, their full subject too (for the
    duplicate check of quality.doc_faults)."""
    q = {"series": target.series, "start": {"$gte": start, "$lt": end}}
    for k, v in target.subject.items():
        q["subject." + k] = v
    proj = {"_id": 0, "start": 1, "values": 1}
    if subject:
        proj["subject"] = 1
    return list(db[COLLECTION].find(q, proj))


def load(db, target: Target, start: dt.datetime, end: dt.datetime, step: int) -> np.ndarray:
    return grid(fetch(db, target, start, end), target.value, start, end, step)
