#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""Builds the MTLF's own MongoDB URL Secret (aether-5gc/nwdaf-mtlf-mongodb-url, key url) from the
NWDAF's URL Secret (hosts and options kept: replica set, TLS) with the user nwdaf-mtlf, the
password of nwdaf-store/nwdaf-mtlf-db-password and authSource=nwdaf (README.md).

Reads both values with kubectl and hands the new Secret to kubectl on stdin; prints only a
redacted URL. No value is ever written to a file, argv or the terminal.

    make-url-secret.py              dry run: the redacted URL and the Secret's name and key
    make-url-secret.py --apply      creates the Secret (fails if it exists)
    make-url-secret.py --replace    creates or replaces it (password rotation)
"""
import base64
import json
import subprocess
import sys
import urllib.parse

NS, SRC, DST = "aether-5gc", "nwdaf-mongodb-url", "nwdaf-mtlf-mongodb-url"
PW_NS, PW_SECRET = "nwdaf-store", "nwdaf-mtlf-db-password"
USER, DB = "nwdaf-mtlf", "nwdaf"


def secret_value(ns: str, name: str, key: str) -> str:
    out = subprocess.run(["kubectl", "-n", ns, "get", "secret", name, "-o", "json"], check=True,
                         capture_output=True, text=True).stdout
    return base64.b64decode(json.loads(out)["data"][key]).decode().strip()


def rewrite(url: str, user: str, password: str) -> str:
    """The URL with the given user and password and authSource=nwdaf; hosts, path and the other
    options unchanged."""
    u = urllib.parse.urlsplit(url)
    if u.scheme not in ("mongodb", "mongodb+srv") or "@" not in u.netloc:
        raise SystemExit(f"{SRC}: not a mongodb URL with credentials")
    hosts = u.netloc.rsplit("@", 1)[1]
    q = [(k, v) for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=True) if k != "authSource"]
    q.append(("authSource", DB))
    netloc = f"{urllib.parse.quote(user, safe='')}:{urllib.parse.quote(password, safe='')}@{hosts}"
    return urllib.parse.urlunsplit((u.scheme, netloc, u.path or f"/{DB}", urllib.parse.urlencode(q), ""))


def redacted(url: str) -> str:
    u = urllib.parse.urlsplit(url)
    user, _, hosts = u.netloc.rpartition("@")
    return urllib.parse.urlunsplit((u.scheme, f"{user.split(':')[0]}:<redacted>@{hosts}", u.path, u.query, ""))


def manifest(url: str) -> str:
    """The Secret as JSON (passed to kubectl on stdin only)."""
    return json.dumps({"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
                       "metadata": {"name": DST, "namespace": NS, "labels": {"app": "nwdaf-mtlf"}},
                       "data": {"url": base64.b64encode(url.encode()).decode()}})


def main(argv: list[str]) -> int:
    mode = argv[0] if argv else ""
    if mode not in ("", "--apply", "--replace"):
        print(__doc__, file=sys.stderr)
        return 2
    url = rewrite(secret_value(NS, SRC, "url"), USER, secret_value(PW_NS, PW_SECRET, "password"))
    print("URL:", redacted(url))
    if not mode:
        print(f"dry run: would create {NS}/{DST} with key url")
        return 0
    # create or replace, never apply: kubectl apply would copy the Secret's data into its
    # last-applied-configuration annotation.
    exists = subprocess.run(["kubectl", "-n", NS, "get", "secret", DST], capture_output=True).returncode == 0
    if exists and mode == "--apply":
        raise SystemExit(f"{NS}/{DST} exists: use --replace to rotate it")
    verb = "replace" if exists else "create"
    subprocess.run(["kubectl", verb, "-f", "-"], input=manifest(url), text=True, check=True, stdout=subprocess.DEVNULL)
    print(f"{verb}d {NS}/{DST} (key url)" if verb == "replace" else f"created {NS}/{DST} (key url)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
