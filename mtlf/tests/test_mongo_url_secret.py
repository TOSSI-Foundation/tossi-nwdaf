# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""deploy/mtlf/mongodb/make-url-secret.py: the MTLF's URL keeps the NWDAF URL's hosts and options,
swaps in the user nwdaf-mtlf and authSource=nwdaf, and never shows the password."""

import base64
import importlib.util
import json
import pathlib

import pytest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / "deploy" / "mtlf" / "mongodb" / "make-url-secret.py"
spec = importlib.util.spec_from_file_location("make_url_secret", SCRIPT)
mus = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mus)

# Synthetic test values only (no real host or password).
NWDAF_URL = "mongodb://nwdaf:nwdaf-test-pw@db-0.example.test:27017,db-1.example.test:27017/nwdaf?replicaSet=rs0&tls=true&authSource=admin"
PASSWORD = "s3cret/with:special@chars-and-length-24+"


def test_rewrite_keeps_hosts_and_options():
    url = mus.rewrite(NWDAF_URL, "nwdaf-mtlf", PASSWORD)
    assert url.startswith("mongodb://nwdaf-mtlf:")
    assert "@db-0.example.test:27017,db-1.example.test:27017/nwdaf?" in url
    assert "replicaSet=rs0" in url and "tls=true" in url
    assert url.count("authSource=") == 1 and url.endswith("authSource=nwdaf")
    assert "nwdaf-test-pw" not in url and PASSWORD not in url  # the password is percent-encoded


def test_redacted_hides_the_password():
    r = mus.redacted(mus.rewrite(NWDAF_URL, "nwdaf-mtlf", PASSWORD))
    assert "nwdaf-mtlf:<redacted>@db-0.example.test" in r
    assert "s3cret" not in r


def test_manifest_has_the_url_base64_only():
    url = mus.rewrite(NWDAF_URL, "nwdaf-mtlf", PASSWORD)
    m = mus.manifest(url)
    assert "s3cret" not in m and "nwdaf-mtlf:" not in m
    doc = json.loads(m)
    assert doc["metadata"] == {"name": "nwdaf-mtlf-mongodb-url", "namespace": "aether-5gc", "labels": {"app": "nwdaf-mtlf"}}
    assert base64.b64decode(doc["data"]["url"]).decode() == url


def test_url_without_credentials_refused():
    with pytest.raises(SystemExit):
        mus.rewrite("mongodb://db-0.example.test:27017/nwdaf", "nwdaf-mtlf", PASSWORD)
