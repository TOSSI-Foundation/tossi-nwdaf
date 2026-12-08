# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Drives the MTLF's Nnwdaf_MLModelMonitor consumer for test/integration/mtlf_monitor_interop_test.go
and its Nnwdaf_MLModelProvision lifecycle for test/integration/mtlf_provision_interop_test.go:
the real nwdaf_mtlf Registry, Monitor and Service, the Service served by Hypercorn (as in the
MTLF image), on loopback. Synthetic registry entries only (no data, no training).

    python -I mtlf_monitor_driver.py <mtlf source dir> <registry dir> <AnLF API root>

One JSON command per line on stdin, one JSON answer per line on stdout:
  {"op": "promote", "key": K}  -> {"uid": N}        a model becomes active
  {"op": "retire", "key": K}   -> {"ok": true}
  {"op": "promote_artefact", "key": K, "artefact": A} -> {"uid": N, "sha": S}   A: artefact JSON text
  {"op": "notify", "key": K}   -> {"ok": true}       Service.notify, as after a training run
  {"op": "retire_revoke", "key": K} -> {"ok": bool, "revoked": n}   retire, then Service.revoke of
                                                    the versions no longer active (as train_loop)
  {"op": "revoke_last"}        -> {"revoked": n}    the last revocation sent again (a duplicate)
  {"op": "registrations"}      -> {"models": [...]}  the modelIds registered (one entry per registration)
  {"op": "stage_artefact", "key": K, "artefact": A} -> {"sha": S}   a validated candidate, staged
  {"op": "promote_staged", "key": K, "sha": S, "by": B} -> {"uid": N}   the operator's promotion
  {"op": "sync"}               -> {"location": L}   Monitor.sync, as the MTLF's training loop does
  {"op": "take"}               -> {"keys": [...]}   the keys the notifications asked to retrain
  {"op": "stop"} / {"op": "start"}                  stop or start serving (the MTLF down / up)
  {"op": "restart"}            -> {"location": L}   new Monitor and Service on the same registry
  {"op": "quit"}
The first line written is {"port": P} once the MTLF answers /healthz.

The MTLF source dir may be an older version (mixed-version tests): features it lacks
(registrations, revocation) are left out, and the ops that need them answer {"unsupported": ...}.
DRIVER_BIND, DRIVER_PORT and DRIVER_BASE (default 127.0.0.1, a free port, http://127.0.0.1:port)
let the MTLF serve another NWDAF (a container) under a fixed name.
MONITOR_REGISTERED=1 makes the Monitor monitor only registered models (the new MTLF's default);
without it the Monitor monitors every active model (the old behaviour, --monitor-unregistered).
"""

import asyncio
import hashlib
import json
import os
import socket
import sys
import threading
import time
import urllib.request

sys.path.insert(0, sys.argv[1])

from hypercorn.asyncio import serve  # noqa: E402

from nwdaf_mtlf import monitor, registry, server  # noqa: E402

try:
    from nwdaf_mtlf import registrations  # noqa: E402
except ImportError:  # an MTLF before Nnwdaf_MLModelMonitor_Register
    registrations = None

REG, ANLF = sys.argv[2], sys.argv[3]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class MTLF:
    def __init__(self, port: int):
        self.port = port
        self.base = os.environ.get("DRIVER_BASE") or f"http://127.0.0.1:{port}"
        self.host = os.environ.get("DRIVER_BIND", "127.0.0.1")
        self.reg = registry.Registry(REG)
        self.regs = registrations.Registrations(REG, self.base) if registrations else None
        if self.regs is not None and os.environ.get("MONITOR_REGISTERED") == "1":
            self.mon = monitor.Monitor(self.reg, ANLF, self.base, threshold=50, registrations=self.regs)
        else:
            self.mon = monitor.Monitor(self.reg, ANLF, self.base, threshold=50)
        if self.regs is not None:
            self.svc = server.Service(self.reg, self.base, monitor=self.mon, registrations=self.regs)
        else:
            self.svc = server.Service(self.reg, self.base, monitor=self.mon)
        self.loop = self.stop_ev = self.thread = None

    def start(self):
        started = threading.Event()

        def run():
            self.loop = asyncio.new_event_loop()
            self.stop_ev = asyncio.Event()
            started.set()
            if hasattr(server, "server_config"):
                cfg = server.server_config(f"{self.host}:{self.port}", base_url=self.base)
            else:  # an MTLF before server_config: plain HTTP, as its main() configured Hypercorn
                from hypercorn.config import Config
                cfg = Config()
                cfg.bind = [f"{self.host}:{self.port}"]
                cfg.accesslog = None
            self.loop.run_until_complete(serve(self.svc, cfg, shutdown_trigger=self.stop_ev.wait))
        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()
        started.wait()
        for _ in range(100):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/healthz", timeout=1):
                    return
            except OSError:
                time.sleep(0.05)
        raise SystemExit("the MTLF did not start")

    def stop(self):
        self.loop.call_soon_threadsafe(self.stop_ev.set)
        self.thread.join(10)


def main():
    m = MTLF(int(os.environ.get("DRIVER_PORT") or free_port()))
    m.start()
    last_gone, last_at = {}, None
    out = sys.stdout
    out.write(json.dumps({"port": m.port}) + "\n")
    out.flush()
    for line in sys.stdin:
        cmd = json.loads(line)
        op = cmd["op"]
        if op == "promote":
            e = m.reg.promote(cmd["key"], b"{}", f"{len(m.reg.active()) + 1:064x}", {"modelId": "interop"})
            ans = {"uid": e["modelUniqueId"]}
        elif op == "retire":
            ans = {"ok": m.reg.retire(cmd["key"], m.reg.active()[cmd["key"]]["modelUniqueId"], {"reason": "interop"})}
        elif op == "promote_artefact":
            b = cmd["artefact"].encode()
            sha = hashlib.sha256(b).hexdigest()
            e = m.reg.promote(cmd["key"], b, sha, {"modelId": json.loads(b)["modelId"]})
            ans = {"uid": e["modelUniqueId"], "sha": sha}
        elif op == "stage_artefact":
            if not hasattr(m.reg, "stage"):
                ans = {"unsupported": "this MTLF has no staging"}
            else:
                b = cmd["artefact"].encode()
                sha = hashlib.sha256(b).hexdigest()
                m.reg.stage(cmd["key"], b, sha, {"modelId": json.loads(b)["modelId"]})
                ans = {"sha": sha}
        elif op == "promote_staged":
            ans = {"uid": m.reg.promote_staged(cmd["key"], cmd["sha"], cmd["by"])["modelUniqueId"]}
        elif op == "notify":
            m.svc.notify({cmd["key"]})
            ans = {"ok": True}
        elif op in ("retire_revoke", "revoke_last") and not hasattr(m.svc, "revoke"):
            ans = {"unsupported": "this MTLF has no revocation"}
        elif op == "retire_revoke":
            before = m.reg.active()
            ok = m.reg.retire(cmd["key"], before[cmd["key"]]["modelUniqueId"], {"reason": "interop"})
            after = m.reg.active()
            last_gone = {k: e for k, e in before.items() if (after.get(k) or {}).get("sha256") != e.get("sha256")}
            last_at = server.dt.datetime.now(server.dt.timezone.utc)
            m.svc.revoke(last_gone, last_at)
            ans = {"ok": ok, "revoked": len(last_gone)}
        elif op == "revoke_last":
            m.svc.revoke(last_gone, last_at)
            ans = {"revoked": len(last_gone)}
        elif op == "registrations":
            ans = {"models": sorted(r["modelId"] for r in m.regs.regs.values())} if m.regs is not None else \
                {"unsupported": "this MTLF has no registrations"}
        elif op == "sync":
            m.mon.sync()
            ans = {"location": m.mon.location}
        elif op == "take":
            ans = {"keys": sorted(m.mon.take())}
        elif op == "stop":
            m.stop()
            ans = {"ok": True}
        elif op == "start":
            m.start()
            ans = {"ok": True}
        elif op == "restart":
            m.stop()
            m = MTLF(m.port)
            m.start()
            ans = {"location": m.mon.location}
        elif op == "quit":
            m.stop()
            return
        else:
            ans = {"error": f"unknown op {op}"}
        out.write(json.dumps(ans) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
