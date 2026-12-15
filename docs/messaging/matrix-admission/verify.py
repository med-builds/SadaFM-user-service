"""Loopback integration harness: a real Synapse and an actual User Service test instance."""
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import time
import urllib.error
import urllib.parse
import urllib.request

import yaml


MODULE = Path(__file__).resolve().parent
SERVER = "sadafm-admission.test"
ALICE = os.environ["SADAFM_TEST_ALICE"]
BOB = os.environ["SADAFM_TEST_BOB"]
OUTSIDER = "00000000-0000-4000-8000-000000000003"
POLICY = os.environ["SADAFM_TEST_POLICY_ORIGIN"]
SECRET = os.environ["SADAFM_CHAT_ADMISSION_SECRET"]
if urllib.parse.urlsplit(POLICY).hostname != "127.0.0.1":
    raise ValueError("This test may only contact loopback fixture services")


def api(origin, method, path, body=None, token=None):
    if not path.startswith("/_matrix/client/"):
        raise ValueError("This harness only calls Matrix client endpoints")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(origin + path, method=method, headers=headers,
                                 data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(req, timeout=8) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def require(reply, expected):
    status, payload = reply
    if status != expected:
        # Never pass credentials or event contents through test diagnostics.
        raise AssertionError(f"Expected HTTP {expected}, received {status} {payload.get('errcode', '')}")
    return payload


@contextlib.contextmanager
def synapse(root, config):
    home = root / "homeserver.yaml"
    home.write_text(yaml.safe_dump(config))
    env = dict(os.environ, PYTHONPATH=str(MODULE))
    with (root / "runner.log").open("ab") as log:
        proc = subprocess.Popen([sys.executable, "-m", "synapse.app.homeserver", "-c", str(home)],
                                cwd=root, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            origin = f"http://127.0.0.1:{config['listeners'][0]['port']}"
            for _ in range(120):
                if proc.poll() is not None:
                    raise RuntimeError("Synapse did not start: " + (root / "runner.log").read_text()[-2400:])
                try:
                    if api(origin, "GET", "/_matrix/client/versions")[0] == 200:
                        break
                except (urllib.error.URLError, OSError):
                    time.sleep(0.25)
            else:
                raise RuntimeError("Synapse startup timed out")
            yield origin
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def register(root, origin, name):
    password = secrets.token_urlsafe(27)
    cli = Path(sys.executable).with_name("register_new_matrix_user")
    subprocess.run([str(cli), "-c", str(root / "homeserver.yaml"), "-u", name, "-p", password,
                    "--no-admin", origin], cwd=root, check=True, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL, timeout=10)
    path = "/_matrix/client/v3/login"
    login = require(api(origin, "POST", path, {
        "type": "m.login.password",
        "identifier": {"type": "m.id.user", "user": name},
        "password": password, "device_id": "FIXTURE",
    }), 200)
    return login["user_id"], login["access_token"]


def fixture_room(origin, first, second):
    return require(api(origin, "POST", "/_matrix/client/v3/createRoom", {
        "preset": "private_chat",
        "is_direct": True,
        "invite": [second[0]],
        "creation_content": {"m.federate": False},
        "initial_state": [{"type": "m.room.encryption", "state_key": "",
                           "content": {"algorithm": "m.megolm.v1.aes-sha2"}}],
    }, first[1]), 200)["room_id"]


def encoded(value):
    return urllib.parse.quote(value, safe="")


def send(origin, room_id, token, *, plaintext=False):
    # Synthetic encrypted shape only. The companion Chromium/Dart spike tests
    # real ciphertext and client decryption independently.
    kind = "m.room.message" if plaintext else "m.room.encrypted"
    body = {"msgtype": "m.text", "body": "synthetic reject"} if plaintext else {
        "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "Y2lwaGVydGV4dA",
        "session_id": "synthetic-session",
    }
    txn = secrets.token_hex(12)
    return api(origin, "PUT", f"/_matrix/client/v3/rooms/{encoded(room_id)}/send/{kind}/{txn}", body, token)


@contextlib.contextmanager
def failing_policy():
    state = {"mode": "slow", "followed_redirect": False}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path == "/redirect-target":
                state["followed_redirect"] = True
            mode = state["mode"]
            if mode == "slow":
                time.sleep(2)
            if mode == "redirect":
                self.send_response(307)
                self.send_header("Location", "http://127.0.0.1:" + str(self.server.server_port) + "/redirect-target")
                self.end_headers()
                return
            body = (b"x" * 2048) if mode == "large" else b'{"eligible":"true"}'
            if mode == "slow":
                body = b'{"eligible":true}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except OSError:
                pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", state
        finally:
            server.shutdown()
            thread.join(timeout=3)


def main():
    with tempfile.TemporaryDirectory(prefix="sadafm-matrix-it-") as directory:
        root = Path(directory)
        subprocess.run([sys.executable, "-m", "synapse.app.homeserver", "--server-name", SERVER,
                        "--config-path", str(root / "homeserver.yaml"),
                        "--generate-config", "--report-stats=no"], cwd=root, check=True,
                       stdout=subprocess.DEVNULL, timeout=20)
        config = yaml.safe_load((root / "homeserver.yaml").read_text())
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        config.update(listeners=[{"port": port, "bind_addresses": ["127.0.0.1"], "type": "http",
                                  "tls": False, "resources": [{"names": ["client"], "compress": False}]}],
                      trusted_key_servers=[], federation_domain_whitelist=[], suppress_key_server_warning=True,
                      registration_shared_secret=secrets.token_urlsafe(40), enable_registration=False,
                      allow_guest_access=False)
        # Controlled provisioning in a disposable local process only. No
        # bypass or provisioning account exists in the hardened module.
        with synapse(root, config) as origin:
            alice, bob, other = (register(root, origin, name) for name in (ALICE, BOB, OUTSIDER))
            room = fixture_room(origin, alice, bob)
            unregistered = fixture_room(origin, alice, bob)
            require(api(origin, "POST", f"/_matrix/client/v3/join/{encoded(unregistered)}", {}, bob[1]), 200)
        config["modules"] = [{"module": "sadafm_admission.SadaChatAdmission", "config": {
            "policy_origin": POLICY, "server_name": SERVER, "rooms": {room: [ALICE, BOB]},
        }}]
        with synapse(root, config) as origin:
            require(api(origin, "POST", f"/_matrix/client/v3/join/{encoded(room)}", {}, bob[1]), 200)
            require(send(origin, room, alice[1]), 200)
            require(send(origin, room, bob[1]), 200)
            require(send(origin, room, alice[1], plaintext=True), 403)
            require(send(origin, unregistered, alice[1]), 403)
            require(api(origin, "POST", "/_matrix/client/v3/createRoom", {}, alice[1]), 403)
            require(api(origin, "POST", f"/_matrix/client/v3/rooms/{encoded(room)}/invite",
                        {"user_id": other[0]}, alice[1]), 403)
            require(api(origin, "POST", f"/_matrix/client/v3/join/{encoded(room)}", {}, other[1]), 403)
            print("AWAIT_BLOCK", flush=True)
            if sys.stdin.readline().strip() != "BLOCK_COMMITTED":
                raise RuntimeError("No confirmation that the backend committed the block")
            require(send(origin, room, alice[1]), 403)
            require(send(origin, room, bob[1]), 403)
        with failing_policy() as (fault_origin, state):
            config["modules"][0]["config"]["policy_origin"] = fault_origin
            config["modules"][0]["config"]["timeout_ms"] = 350
            with synapse(root, config) as origin:
                for mode in ("slow", "redirect", "large", "bad"):
                    state["mode"] = mode
                    require(send(origin, room, alice[1]), 403)
                if state["followed_redirect"]:
                    raise AssertionError("The admission HTTP client followed a redirect")
                require(api(origin, "POST", f"/_matrix/client/v3/rooms/{encoded(room)}/leave", {}, bob[1]), 200)
        print("PASS_REAL_MATRIX_ADMISSION", flush=True)


if __name__ == "__main__":
    main()
