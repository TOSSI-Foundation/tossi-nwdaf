# SPDX-FileCopyrightText: 2026 TOSSI Foundation
# SPDX-License-Identifier: Apache-2.0
"""The MTLF over TLS (server.server_config): HTTPS with a server certificate the AnLF verifies,
and mutual TLS. Throwaway certificates made with openssl in a temporary directory."""
import asyncio
import http.client
import shutil
import socket
import ssl
import subprocess
import threading
import urllib.error
import urllib.request

import pytest

from nwdaf_mtlf import registry, server

pytestmark = pytest.mark.skipif(shutil.which("openssl") is None, reason="openssl is needed to make test certificates")


def _run(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True)


CA_CNF = """[ca]
default_ca = d
[d]
dir = {d}
database = {d}/index.txt
new_certs_dir = {d}
serial = {d}/serial
default_md = sha256
policy = p
copy_extensions = copy
unique_subject = no
[p]
commonName = supplied
"""


def issue(d, name, ext, start=None, end=None, ca="ca"):
    """A certificate for name signed by ca (openssl ca: explicit validity dates when given)."""
    _run("req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", f"{d}/{name}.key",
         "-out", f"{d}/{name}.csr", "-addext", ext)
    if start:
        import os
        if not os.path.exists(f"{d}/index.txt"):
            open(f"{d}/index.txt", "w").close()
            open(f"{d}/serial", "w").write("1000\n")
            open(f"{d}/ca.cnf", "w").write(CA_CNF.format(d=d))
        _run("ca", "-batch", "-notext", "-config", f"{d}/ca.cnf", "-cert", f"{d}/{ca}.crt", "-keyfile", f"{d}/{ca}.key",
             "-in", f"{d}/{name}.csr", "-out", f"{d}/{name}.crt", "-startdate", start, "-enddate", end)
    else:
        with open(f"{d}/{name}.ext", "w") as f:
            f.write(ext + "\n")
        _run("x509", "-req", "-in", f"{d}/{name}.csr", "-CA", f"{d}/{ca}.crt", "-CAkey", f"{d}/{ca}.key",
             "-CAcreateserial", "-days", "1", "-extfile", f"{d}/{name}.ext", "-out", f"{d}/{name}.crt")


def certs(d):
    _run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=test-ca",
         "-keyout", f"{d}/ca.key", "-out", f"{d}/ca.crt")
    for name, ext in (("server", "subjectAltName=IP:127.0.0.1"), ("client", "extendedKeyUsage=clientAuth")):
        _run("req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", f"{d}/{name}.key",
             "-out", f"{d}/{name}.csr")
        with open(f"{d}/{name}.ext", "w") as f:
            f.write(ext + "\n")
        _run("x509", "-req", "-in", f"{d}/{name}.csr", "-CA", f"{d}/ca.crt", "-CAkey", f"{d}/ca.key",
             "-CAcreateserial", "-days", "1", "-extfile", f"{d}/{name}.ext", "-out", f"{d}/{name}.crt")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Running:
    def __init__(self, app, cfg):
        from hypercorn.asyncio import serve
        self.loop = asyncio.new_event_loop()
        self.stop = asyncio.Event()
        self.t = threading.Thread(target=self.loop.run_until_complete,
                                  args=(serve(app, cfg, shutdown_trigger=self.stop.wait),), daemon=True)

    def __enter__(self):
        self.t.start()
        return self

    def __exit__(self, *exc):
        self.loop.call_soon_threadsafe(self.stop.set)
        self.t.join(10)


def get(url, ctx, tries=50):
    import time
    for _ in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=5, context=ctx) as r:
                return r.status
        except (ConnectionRefusedError, urllib.error.URLError) as e:
            if isinstance(getattr(e, "reason", None), ssl.SSLError) or isinstance(e, ssl.SSLError):
                raise
            if "refused" not in str(e).lower():
                raise
            time.sleep(0.1)
    raise AssertionError("server did not start")


def test_https_and_mutual_tls(tmp_path):
    certs(tmp_path)
    port = free_port()
    url = f"https://127.0.0.1:{port}/healthz"
    svc = server.Service(registry.Registry(str(tmp_path / "reg")), f"https://127.0.0.1:{port}")
    # HTTPS: a client that trusts the CA gets through; one that does not is refused.
    cfg = server.server_config(f"127.0.0.1:{port}", str(tmp_path / "server.crt"), str(tmp_path / "server.key"),
                               base_url=f"https://127.0.0.1:{port}")
    with Running(svc, cfg):
        assert get(url, ssl.create_default_context(cafile=str(tmp_path / "ca.crt"))) == 200
        with pytest.raises(urllib.error.URLError):
            urllib.request.urlopen(url, timeout=5, context=ssl.create_default_context())
    # Mutual TLS: without a client certificate the handshake fails; with one it succeeds.
    port = free_port()
    url = f"https://127.0.0.1:{port}/healthz"
    cfg = server.server_config(f"127.0.0.1:{port}", str(tmp_path / "server.crt"), str(tmp_path / "server.key"),
                               str(tmp_path / "ca.crt"), f"https://127.0.0.1:{port}")
    with Running(svc, cfg):
        ctx = ssl.create_default_context(cafile=str(tmp_path / "ca.crt"))
        ctx.load_cert_chain(str(tmp_path / "client.crt"), str(tmp_path / "client.key"))
        assert get(url, ctx) == 200
        with pytest.raises((urllib.error.URLError, ssl.SSLError, ConnectionResetError)):
            with urllib.request.urlopen(url, timeout=5, context=ssl.create_default_context(cafile=str(tmp_path / "ca.crt"))) as r:
                r.read()


def test_config_rules():
    cfg = server.server_config("0.0.0.0:8080")
    assert not cfg.ssl_enabled  # the default stays plain HTTP
    for bad in (dict(cert="c"), dict(key="k"), dict(client_ca="ca"),
                dict(cert="c", key="k", base_url="http://nwdaf-mtlf:8080")):
        with pytest.raises(SystemExit):
            server.server_config("0.0.0.0:8080", **bad)


def ctx_ca(d, cert=None):
    c = ssl.create_default_context(cafile=str(d / "ca.crt"))
    if cert:
        c.load_cert_chain(str(d / f"{cert}.crt"), str(d / f"{cert}.key"))
    return c


def refused(url, ctx):
    """Whether the connection is refused at the TLS layer: a TLS alert, a reset or a closed
    connection. An HTTP answer, even an error status, is not a refusal (it would show the TLS
    port answering); any other failure (e.g. nothing listening) fails the test."""
    try:
        with urllib.request.urlopen(url, timeout=5, context=ctx) as r:
            r.read()
    except urllib.error.HTTPError:
        return False
    except urllib.error.URLError as e:
        if isinstance(e.reason, (ssl.SSLError, ConnectionResetError, ConnectionAbortedError)):
            return True
        raise
    except (ssl.SSLError, ConnectionResetError, http.client.RemoteDisconnected, http.client.BadStatusLine):
        return True
    return False


def serve_with(tmp_path, cert, client_ca=None):
    port = free_port()
    svc = server.Service(registry.Registry(str(tmp_path / "reg")), f"https://127.0.0.1:{port}")
    cfg = server.server_config(f"127.0.0.1:{port}", str(tmp_path / f"{cert}.crt"), str(tmp_path / f"{cert}.key"),
                               client_ca and str(tmp_path / f"{client_ca}.crt"), f"https://127.0.0.1:{port}")
    return port, Running(svc, cfg)


def test_hostname_and_validity_are_checked(tmp_path):
    certs(tmp_path)
    issue(tmp_path, "othername", "subjectAltName=DNS:mtlf.other.example")
    issue(tmp_path, "expired", "subjectAltName=IP:127.0.0.1", "20200101000000Z", "20200102000000Z")
    for cert, why in (("othername", "SAN does not name 127.0.0.1"), ("expired", "expired in 2020")):
        port, run = serve_with(tmp_path, cert)
        with run:
            # The server starts (its own certificate is served as configured) ...
            for _ in range(50):
                try:
                    socket.create_connection(("127.0.0.1", port), 1).close()
                    break
                except OSError:
                    import time
                    time.sleep(0.1)
            # ... and a verifying client refuses it.
            assert refused(f"https://127.0.0.1:{port}/healthz", ctx_ca(tmp_path)), why


def test_mutual_tls_rejects_foreign_and_missing_client_certificates(tmp_path):
    certs(tmp_path)
    _run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=other-ca",
         "-keyout", f"{tmp_path}/otherca.key", "-out", f"{tmp_path}/otherca.crt")
    issue(tmp_path, "foreign", "extendedKeyUsage=clientAuth", ca="otherca")
    port, run = serve_with(tmp_path, "server", client_ca="ca")
    url = f"https://127.0.0.1:{port}/healthz"
    with run:
        assert get(url, ctx_ca(tmp_path, "client")) == 200
        assert refused(url, ctx_ca(tmp_path))  # no client certificate
        assert refused(url, ctx_ca(tmp_path, "foreign"))  # signed by another CA
        # No plain-HTTP fallback on the TLS port.
        assert refused(f"http://127.0.0.1:{port}/healthz", None)


def test_bad_material_fails_at_startup(tmp_path):
    certs(tmp_path)
    _run("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=x",
         "-keyout", f"{tmp_path}/x.key", "-out", f"{tmp_path}/x.crt")
    (tmp_path / "empty.pem").write_text("")
    good = (str(tmp_path / "server.crt"), str(tmp_path / "server.key"))
    for cert, key, ca in ((good[0], str(tmp_path / "x.key"), None),  # key of another certificate
                          (str(tmp_path / "missing.crt"), good[1], None),
                          (good[0], good[1], str(tmp_path / "empty.pem"))):
        with pytest.raises(SystemExit, match="TLS configuration"):
            server.server_config("127.0.0.1:0", cert, key, ca, "https://127.0.0.1:1")


def test_rotation_needs_a_restart(tmp_path):
    """Hypercorn loads the certificate once: replacing the files does not change what a running
    server presents; a restart (a new configuration) does."""
    certs(tmp_path)
    port, run = serve_with(tmp_path, "server")
    url = f"https://127.0.0.1:{port}/healthz"

    def presented():
        with socket.create_connection(("127.0.0.1", port), 5) as raw:
            with ctx_ca(tmp_path).wrap_socket(raw, server_hostname="127.0.0.1") as s:
                return s.getpeercert(binary_form=True)
    with run:
        get(url, ctx_ca(tmp_path))
        before = presented()
        issue(tmp_path, "server", "subjectAltName=IP:127.0.0.1")  # renewed in place
        assert presented() == before
    port2, run2 = free_port(), None
    svc = server.Service(registry.Registry(str(tmp_path / "reg2")), f"https://127.0.0.1:{port2}")
    cfg = server.server_config(f"127.0.0.1:{port2}", str(tmp_path / "server.crt"), str(tmp_path / "server.key"),
                               base_url=f"https://127.0.0.1:{port2}")
    port = port2
    with Running(svc, cfg):
        get(f"https://127.0.0.1:{port2}/healthz", ctx_ca(tmp_path))
        assert presented() != before


def test_tls_context_options(tmp_path):
    """The context Hypercorn serves with: TLS 1.2 at least, no renegotiation, the server's cipher
    order (Hypercorn's own create_ssl_context clears these options)."""
    certs(tmp_path)
    cfg = server.server_config("127.0.0.1:0", str(tmp_path / "server.crt"), str(tmp_path / "server.key"),
                               str(tmp_path / "ca.crt"), "https://127.0.0.1")
    ctx = cfg.create_ssl_context()
    assert ctx.minimum_version >= ssl.TLSVersion.TLSv1_2 and ctx.verify_mode == ssl.CERT_REQUIRED
    assert ctx.options & ssl.OP_NO_RENEGOTIATION and ctx.options & ssl.OP_CIPHER_SERVER_PREFERENCE
    assert ctx.options & ssl.OP_NO_COMPRESSION
    assert server.server_config("127.0.0.1:0").create_ssl_context() is None  # plain HTTP: no context


def plain(port, method, path, body=None):
    """Status of a plain-HTTP request to 127.0.0.1:port."""
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        c.request(method, path, body=body, headers={"Content-Type": "application/json"} if body else {})
        r = c.getresponse()
        r.read()
        return r.status
    finally:
        c.close()


def test_health_port_with_mutual_tls(tmp_path):
    # The kubelet probes cannot present a client certificate: with --health-bind they reach
    # /healthz over plain HTTP on a port of its own, which serves nothing else; the TLS port
    # still refuses a client without a certificate.
    certs(tmp_path)
    port, hport = free_port(), free_port()
    reg = registry.Registry(str(tmp_path / "reg"))
    svc = server.Service(reg, f"https://127.0.0.1:{port}", health_port=hport)
    cfg = server.server_config(f"127.0.0.1:{port}", str(tmp_path / "server.crt"), str(tmp_path / "server.key"),
                               str(tmp_path / "ca.crt"), f"https://127.0.0.1:{port}", f"127.0.0.1:{hport}")
    with Running(svc, cfg):
        assert get(f"https://127.0.0.1:{port}/healthz", ctx_ca(tmp_path, "client")) == 200
        assert plain(hport, "GET", "/healthz") == 200
        for method, path, body in (("GET", "/models/x.json", None),
                                   ("POST", server.API + "/subscriptions", b"{}"),
                                   ("DELETE", server.API + "/subscriptions/1", None),
                                   ("POST", "/mlmodelmonitor-notify", b"{}"),
                                   ("GET", "/", None)):
            assert plain(hport, method, path, body) == 404, (method, path)
        assert svc.subs == {}  # nothing reached the provisioning service through the health port
        assert refused(f"https://127.0.0.1:{port}/healthz", ctx_ca(tmp_path))  # no client certificate
        assert refused(f"http://127.0.0.1:{port}/healthz", None)  # no plain HTTP on the TLS port
        with pytest.raises(OSError):  # no TLS on the health port
            with urllib.request.urlopen(f"https://127.0.0.1:{hport}/healthz", timeout=5, context=ctx_ca(tmp_path, "client")) as r:
                r.read()


def test_health_port_without_tls(tmp_path):
    port, hport = free_port(), free_port()
    svc = server.Service(registry.Registry(str(tmp_path / "reg")), f"http://127.0.0.1:{port}", health_port=hport)
    with Running(svc, server.server_config(f"127.0.0.1:{port}", health_bind=f"127.0.0.1:{hport}")):
        assert get(f"http://127.0.0.1:{hport}/healthz", None) == 200
        assert plain(port, "GET", "/healthz") == 200
        assert plain(hport, "POST", server.API + "/subscriptions", b"{}") == 404
        assert plain(port, "POST", server.API + "/subscriptions", b"{}") == 400  # the main port serves the API


def test_health_bind_rules():
    cfg = server.server_config("0.0.0.0:8080", health_bind="0.0.0.0:8081")
    assert cfg.bind == ["0.0.0.0:8080", "0.0.0.0:8081"]  # plain HTTP: both plain
    assert server.server_config("0.0.0.0:8080").bind == ["0.0.0.0:8080"]
    for bad in ("0.0.0.0:8080", "127.0.0.1:8080", "8081", ":8081", "0.0.0.0:x", "0.0.0.0:0", "0.0.0.0:70000"):
        with pytest.raises(SystemExit):
            server.server_config("0.0.0.0:8080", health_bind=bad)
