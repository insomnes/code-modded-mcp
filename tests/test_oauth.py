"""Exercise the binary's OAuth login and MCP calls against a local TLS provider."""

import base64
from contextlib import suppress
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import selectors
import ssl
import subprocess
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen

from fixture import Fixture
from test_mcp import BINARY, Mcp


def certificates(directory):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, check=True, capture_output=True)

    config = directory / "certs.conf"
    config.write_text(
        "[req]\nprompt = no\ndistinguished_name = name\n"
        "[name]\nCN = synthetic OAuth test\n"
        "[ca]\nbasicConstraints = critical,CA:TRUE\nkeyUsage = critical,keyCertSign\n"
        "[server]\nbasicConstraints = critical,CA:FALSE\n"
        "subjectAltName = IP:127.0.0.1\nextendedKeyUsage = serverAuth\n",
        encoding="utf-8",
    )
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-config", config.name, "-extensions", "ca", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", config.name,
            "-keyout", "server.key", "-out", "server.csr")
    openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "1", "-extfile", config.name, "-extensions", "server",
            "-out", "server.pem")


class Provider:
    def __init__(self, certs):
        self.certs = certs
        self.events = []
        self.issuer_requests = threading.Condition()
        self.resource_format = "singleton"
        self.issuer_suffix = ""
        self.token_url = None
        self.callback_changes = {}
        self.access_token = "synthetic-initial-access"
        self.refresh_token = "synthetic-initial-refresh"
        self.expires_in = 3600
        self.refresh_entered = threading.Event()
        self.release_refresh = threading.Event()
        self.release_refresh.set()
        self.release_registration = threading.Event()
        self.release_registration.set()
        self.reject_first_write = False
        self.authorization = None
        self.mcp = Fixture()

    def serve(self):
        provider = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def respond(self, status, result=None, **headers):
                self.send_response(status)
                if result is not None:
                    body = json.dumps(result).encode()
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                if result is not None:
                    with suppress(BrokenPipeError, ConnectionResetError, ssl.SSLError):
                        self.wfile.write(body)

            def do_GET(self):
                target = urlsplit(self.path)
                if target.path == "/.well-known/oauth-protected-resource/mcp":
                    provider.events.append("resource")
                    choices = {
                        "scalar": provider.resource,
                        "singleton": [provider.resource],
                        "multiple": [provider.resource, provider.origin + "/other"],
                        "mismatch": [provider.origin + "/other"],
                    }
                    self.respond(200, {
                        "resource": choices[provider.resource_format],
                        "authorization_servers": [provider.origin],
                    })
                elif target.path == "/.well-known/oauth-authorization-server":
                    with provider.issuer_requests:
                        self.respond(200, {
                            "issuer": provider.origin + provider.issuer_suffix,
                            "authorization_endpoint": provider.origin + "/authorize",
                            "token_endpoint": provider.token_url or provider.origin + "/token",
                            "registration_endpoint": provider.origin + "/register",
                            "code_challenge_methods_supported": ["S256"],
                            "response_types_supported": ["code"],
                            "scopes_supported": ["mcp"],
                            "authorization_response_iss_parameter_supported": True,
                        })
                        provider.events.append("issuer")
                        provider.issuer_requests.notify_all()
                elif target.path == "/authorize":
                    provider.events.append("authorize")
                    args = {key: value[0] for key, value in parse_qs(target.query).items()}
                    assert args["resource"] == provider.resource
                    assert args["scope"] == "mcp"
                    assert args["code_challenge_method"] == "S256"
                    provider.authorization = args
                    fields = [("code", "synthetic-code"), ("state", args["state"]), ("iss", provider.origin)]
                    fields = [(key, provider.callback_changes.get(key, value)) for key, value in fields]
                    if provider.callback_changes.get("duplicate"):
                        fields.append(("code", "duplicate-code"))
                    self.respond(302, Location=args["redirect_uri"] + "?" + urlencode(fields))
                else:
                    self.respond(405)

            def do_POST(self):
                data = self.rfile.read(int(self.headers["Content-Length"]))
                if self.path == "/register":
                    provider.events.append("register")
                    args = json.loads(data)
                    assert args["scope"] == "mcp"
                    assert args["token_endpoint_auth_method"] == "none"
                    assert urlsplit(args["redirect_uris"][0]).hostname == "127.0.0.1"
                    if not provider.release_registration.wait(20):
                        return
                    self.respond(201, {
                        "client_id": "synthetic-client",
                        "redirect_uris": args["redirect_uris"],
                        "token_endpoint_auth_method": "none",
                    })
                elif self.path == "/token":
                    args = {key: value[0] for key, value in parse_qs(data.decode()).items()}
                    assert args["resource"] == provider.resource
                    assert args["client_id"] == "synthetic-client"
                    if args["grant_type"] == "authorization_code":
                        provider.events.append("exchange")
                        assert args["code"] == "synthetic-code"
                        assert args["redirect_uri"] == provider.authorization["redirect_uri"]
                        challenge = base64.urlsafe_b64encode(sha256(args["code_verifier"].encode()).digest())
                        assert challenge.rstrip(b"=").decode() == provider.authorization["code_challenge"]
                        lifetime = provider.expires_in
                    else:
                        assert args["grant_type"] == "refresh_token"
                        provider.events.append("refresh")
                        provider.refresh_entered.set()
                        assert provider.release_refresh.wait(8)
                        if args["refresh_token"] != provider.refresh_token:
                            self.respond(400, {"error": "invalid_grant"})
                            return
                        provider.access_token = "synthetic-rotated-access"
                        provider.refresh_token = "synthetic-rotated-refresh"
                        lifetime = 3600
                    self.respond(200, {
                        "access_token": provider.access_token,
                        "refresh_token": provider.refresh_token,
                        "token_type": "Bearer", "scope": "mcp", "expires_in": lifetime,
                    })
                elif self.path == "/mcp":
                    message = json.loads(data)
                    provider.events.append(message["method"])
                    if self.headers.get("Authorization") != "Bearer " + provider.access_token:
                        provider.events.append("unauthenticated")
                        self.respond(401, **{"WWW-Authenticate": 'Bearer error="invalid_token"'})
                        return
                    if (message["method"] == "initialize"
                            and message["params"]["protocolVersion"] != "2025-11-25"):
                        self.respond(400, {"jsonrpc": "2.0", "id": message["id"],
                                           "error": {"code": -32602, "message": "Invalid params"}})
                        return
                    values = []
                    provider.mcp.handle(message, values.append)
                    if message.get("params", {}).get("name") == "fixture_write":
                        provider.events.append("write")
                        if provider.reject_first_write and provider.events.count("write") == 1:
                            self.respond(401, **{"WWW-Authenticate": 'Bearer error="invalid_token"'})
                            return
                    if values:
                        self.respond(200, values[0])
                    else:
                        self.respond(202)
                else:
                    self.respond(404)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.origin = f"https://127.0.0.1:{server.server_port}"
        self.resource = self.origin + "/mcp"
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.certs / "server.pem", self.certs / "server.key")
        server.socket = context.wrap_socket(server.socket, server_side=True)
        return server


class NativeOAuth(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.certs = Path(cls.enterClassContext(tempfile.TemporaryDirectory()))
        certificates(cls.certs)

    def setUp(self):
        self.work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.credential = self.work / "credentials.json"
        self.profile = self.work / "profile.toml"
        self.env = dict(os.environ, SSL_CERT_FILE=str(self.certs / "ca.pem"))
        self.provider = Provider(self.certs)
        server = self.provider.serve()
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def configure(self, *, compatibility=True, write=False):
        writes = 'write_allowlist = ["fixture_write"]\n' if write else ""
        self.profile.write_text(
            'lazy_upstream = true\nallowlist = ["fixture_echo", "fixture_state"]\n'
            f'{writes}[upstream]\ntransport = "streamable_http"\n'
            f'url = {json.dumps(self.provider.resource)}\n[upstream.oauth]\n'
            f'issuer = {json.dumps(self.provider.origin)}\nscopes = ["mcp"]\n'
            f'credentials_file = {json.dumps(str(self.credential))}\n'
            f'accept_single_resource_array = {str(compatibility).lower()}\n',
            encoding="utf-8",
        )

    def login(self, *, browser=True, close_output=False):
        command = [str(BINARY), "login", "--profile", str(self.profile)]
        if not browser:
            return subprocess.run(command, env=self.env, capture_output=True, text=True, timeout=16)
        with subprocess.Popen(command, env=self.env, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as process:
            try:
                with selectors.DefaultSelector() as ready:
                    ready.register(process.stdout, selectors.EVENT_READ)
                    self.assertTrue(ready.select(10), "Timed out waiting for the login URL")
                line = process.stdout.readline()
                self.assertIn(b"authorization URL", line, process.stderr.peek(1024) if not line else "")
                url = process.stdout.readline().decode().strip()
                if close_output:
                    process.stdout.close()
                    process.stdout = None
                context = ssl.create_default_context(cafile=str(self.certs / "ca.pem"))
                try:
                    with urlopen(url, context=context, timeout=5) as response:
                        response.read()
                except HTTPError as error:
                    error.close()
                stdout, stderr = process.communicate(timeout=10)
                return subprocess.CompletedProcess(command, process.returncode, (stdout or b"").decode(), stderr.decode())
            finally:
                if process.poll() is None:
                    process.kill()

    def adapter(self):
        mcp = Mcp([str(BINARY), "--profile", str(self.profile)], env=self.env)
        self.addCleanup(mcp.close)
        mcp.start()
        return mcp

    def test_lazy_catalog_requires_no_connection_and_no_anonymous_call(self):
        self.configure()
        mcp = self.adapter()
        self.assertEqual([tool["name"] for tool in mcp.request("tools/list", {})["tools"]],
                         ["code_search", "code_read"])
        self.assertEqual(self.provider.events, [])
        result = mcp.tool("code_search", {})
        self.assertTrue(result["isError"])
        self.assertIn("Run code-modded-mcp login", result["content"][0]["text"])
        self.assertEqual(self.provider.events, [])

    def test_login_and_shared_refresh_through_public_mcp(self):
        self.configure()
        self.provider.expires_in = 0
        login = self.login()
        self.assertEqual(login.returncode, 0, login.stderr)
        self.assertEqual(self.credential.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.provider.events, ["resource", "issuer", "register", "authorize", "exchange"])

        first, second = self.adapter(), self.adapter()
        self.provider.release_refresh.clear()
        request = {"name": "code_read", "arguments": {
            "code": 'return mcp.call("fixture_echo", {n:1}).result.structuredContent.arguments.n;',
        }}
        try:
            one = first.request_id("tools/call", request)
            self.assertTrue(self.provider.refresh_entered.wait(5))
            two = second.request_id("tools/call", request)
            with self.provider.issuer_requests:
                self.assertTrue(self.provider.issuer_requests.wait_for(
                    lambda: self.provider.events.count("issuer") == 3, timeout=5,
                ))
        finally:
            self.provider.release_refresh.set()
        for mcp, identifier in ((first, one), (second, two)):
            result = mcp.response(identifier)["result"]
            self.assertEqual(result["structuredContent"]["value"], 1)
        self.assertEqual(self.provider.events.count("refresh"), 1)
        self.assertNotIn("unauthenticated", self.provider.events)

    def test_scalar_oauth_never_replays_a_write_after_401(self):
        self.configure(compatibility=False, write=True)
        self.provider.resource_format = "scalar"
        self.provider.reject_first_write = True
        login = self.login()
        self.assertEqual(login.returncode, 0, login.stderr)
        mcp = self.adapter()
        self.assertIn("code_write", [t["name"] for t in mcp.request("tools/list", {})["tools"]])
        denied = mcp.value('return mcp.call("fixture_write", {value:99}).error.code;')
        self.assertEqual(denied, "tool_denied")
        failed = mcp.value('return mcp.call("fixture_write", {value:42});', "code_write")
        self.assertFalse(failed["ok"], failed)
        self.assertEqual(mcp.value('return mcp.call("fixture_state", {}).result.structuredContent.value;'), 42)
        self.assertEqual(self.provider.events.count("write"), 1)
        self.assertNotIn("refresh", self.provider.events)

    def test_metadata_failures_stop_before_registration(self):
        cases = [
            ("singleton", False, "", None, "must contain a string"),
            ("multiple", True, "", None, "Cannot read OAuth protected-resource metadata"),
            ("mismatch", True, "", None, "protected-resource URL mismatch"),
            ("singleton", True, "/wrong", None, "authorization-server issuer mismatch"),
            ("singleton", True, "", "https://unrelated.example.invalid/token", "must share the resource origin"),
        ]
        for shape, compatibility, suffix, endpoint, expected in cases:
            with self.subTest(expected=expected):
                self.configure(compatibility=compatibility)
                self.provider.resource_format = shape
                self.provider.issuer_suffix = suffix
                self.provider.token_url = endpoint
                result = self.login(browser=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(expected, result.stderr)
        self.assertNotIn("register", self.provider.events)
        self.assertFalse(self.credential.exists())

    def test_bad_callback_preserves_credentials_and_does_not_exchange(self):
        self.configure()
        login = self.login()
        self.assertEqual(login.returncode, 0, login.stderr)
        original = self.credential.read_bytes()
        for changes in ({"state": "invalid-state"}, {"iss": self.provider.origin + "/wrong"}, {"duplicate": True}):
            with self.subTest(changes=changes):
                self.provider.callback_changes = changes
                result = self.login()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.credential.read_bytes(), original)
        self.assertEqual(self.provider.events.count("exchange"), 1)

    def test_credentials_are_bound_to_the_token_endpoint(self):
        self.configure()
        login = self.login()
        self.assertEqual(login.returncode, 0, login.stderr)
        original = self.credential.read_bytes()
        self.provider.token_url = self.provider.origin + "/alternate-token"
        mcp = self.adapter()
        result = mcp.tool("code_search", {})
        self.assertTrue(result["isError"])
        self.assertIn("different profile or token endpoint", result["content"][0]["text"])
        self.assertNotIn("initialize", self.provider.events)
        self.assertEqual(self.credential.read_bytes(), original)

    def test_stalled_registration_times_out(self):
        self.configure()
        self.provider.release_registration.clear()
        try:
            result = self.login(browser=False)
        finally:
            self.provider.release_registration.set()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("OAuth public client registration timed out", result.stderr)
        self.assertEqual(self.provider.events, ["resource", "issuer", "register"])
        self.assertFalse(self.credential.exists())

    def test_successful_login_commits_when_stdout_closes(self):
        self.configure()
        login = self.login(close_output=True)
        self.assertEqual(login.returncode, 0, login.stderr)
        mcp = self.adapter()
        self.assertEqual(mcp.value('return mcp.call("fixture_echo", {n:1}).result.structuredContent.arguments.n;'), 1)
