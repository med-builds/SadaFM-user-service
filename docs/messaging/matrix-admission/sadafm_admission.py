"""Synapse 1.165 closed-pilot hook; this is not a room provisioner.

All checked chat writes go through the homeserver, regardless of client.
Registration and federation must be disabled and external HTTP surfaces
restricted as described in README.md.
"""
from io import BytesIO
import json
import os
import re
from urllib.parse import urlsplit
from uuid import UUID

from synapse.http.client import read_body_with_max_size
from synapse.logging.context import make_deferred_yieldable
from synapse.module_api import NOT_SPAM
from synapse.module_api.errors import Codes
from twisted.internet import defer, reactor
from twisted.web.client import Agent, FileBodyProducer, HTTPConnectionPool
from twisted.web.http_headers import Headers


_DENY = Codes.FORBIDDEN
_MODULE_PATH = "/_sadafm/internal/chat-admission/authorize"
_ENCRYPTION = "m.megolm.v1.aes-sha2"
_CONTENT_KEYS = frozenset({"algorithm", "ciphertext", "session_id", "sender_key", "device_id"})


class SadaChatAdmission:
    def __init__(self, config, api):
        self.api = api
        self.origin = config["policy_origin"].rstrip("/")
        parsed = urlsplit(self.origin)
        if (
            parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or parsed.path
            or not parsed.hostname
            or (parsed.scheme != "https"
                and not (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1"}))
        ):
            raise ValueError("Policy origin must be HTTPS or HTTP on loopback")
        self.secret = os.environ.get("SADAFM_CHAT_ADMISSION_SECRET", "").encode("ascii")
        if not (32 <= len(self.secret) <= 256) or not re.fullmatch(rb"[A-Za-z0-9_-]+", self.secret):
            raise ValueError("Missing or invalid dedicated chat admission secret")
        self.server_name = config["server_name"]
        if not self.server_name:
            raise ValueError("The local Matrix server name is required")
        self.timeout_ms = config.get("timeout_ms", 800)
        if type(self.timeout_ms) is not int or not 1 <= self.timeout_ms <= 3000:
            raise ValueError("Timeout must be between 1 and 3000 milliseconds")
        self.max_policy_requests = config.get("max_policy_requests", 32)
        if type(self.max_policy_requests) is not int or not 1 <= self.max_policy_requests <= 128:
            raise ValueError("Maximum policy requests must be between 1 and 128")
        self.in_flight = 0
        pool = HTTPConnectionPool(reactor)
        pool.maxPersistentPerHost = 4
        pool.retryAutomatically = False
        # A plain Agent does not forward the machine credential on redirects.
        self.agent = Agent(reactor, connectTimeout=self.timeout_ms / 1000, pool=pool)
        self.rooms = {}
        pairs = set()
        for room, values in config["rooms"].items():
            if not isinstance(room, str) or not room.startswith("!") or not isinstance(values, list) or len(values) != 2:
                raise ValueError("Each provisioned room must have exactly two accounts")
            pair = frozenset(self._matrix_id(value) for value in values)
            if len(pair) != 2 or pair in pairs:
                raise ValueError("Only one canonical room per distinct pair is allowed")
            pairs.add(pair)
            self.rooms[room] = pair

        api.register_spam_checker_callbacks(
            check_event_for_spam=self.check_event,
            user_may_create_room=self.deny_creation,
            user_may_invite=self.deny_invites,
            user_may_join_room=self.may_join,
        )

    def _matrix_id(self, value):
        canonical = str(UUID(value))
        if canonical != value:
            raise ValueError("SadaFM UUIDs must be canonical")
        return f"@{canonical}:{self.server_name}"

    def _account(self, matrix_id):
        # Caller must already be a member of the server-owned room mapping.
        return matrix_id[1:].split(":", 1)[0]

    async def deny_creation(self, _user, _room_config):
        return _DENY

    async def deny_invites(self, _sender, _recipient, _room):
        return _DENY

    async def may_join(self, user, room, is_invited):
        pair = self.rooms.get(room)
        if not is_invited or pair is None or user not in pair:
            return _DENY
        peer = next(iter(pair - {user}))
        return NOT_SPAM if await self._allowed(user, peer) else _DENY

    async def check_event(self, event):
        pair = self.rooms.get(event.room_id)
        if pair is None or event.sender not in pair:
            return _DENY
        if event.type == "m.room.member":
            # Leaving remains possible, including when policy is unavailable.
            target = event.state_key
            membership = event.content.get("membership")
            if target == event.sender and membership == "leave":
                return NOT_SPAM
            if target == event.sender and membership == "join":
                # Synapse separately enforces a valid existing invite; this
                # does not create membership or allow room creation.
                peer = next(iter(pair - {event.sender}))
                if await self._allowed(event.sender, peer):
                    return NOT_SPAM
            return _DENY
        if event.type != "m.room.encrypted" or event.is_state() or not self._encrypted_shape(event.content):
            return _DENY
        try:
            state = await self.api.get_room_state(
                event.room_id,
                [("m.room.create", ""), ("m.room.encryption", ""), ("m.room.member", None)],
            )
        except Exception:
            return _DENY
        create = state.get(("m.room.create", ""))
        encryption = state.get(("m.room.encryption", ""))
        if (
            create is None
            or create.content.get("m.federate") is not False
            or encryption is None
            or encryption.content.get("algorithm") != _ENCRYPTION
        ):
            return _DENY
        joined = {
            key for (kind, key), member in state.items()
            if kind == "m.room.member" and member.content.get("membership") == "join"
        }
        if joined != pair:
            return _DENY
        peer = next(iter(pair - {event.sender}))
        return NOT_SPAM if await self._allowed(event.sender, peer) else _DENY

    @staticmethod
    def _encrypted_shape(content):
        return (
            content.get("algorithm") == _ENCRYPTION
            and set(content) <= _CONTENT_KEYS
            and isinstance(content.get("session_id"), str)
            and bool(content["session_id"])
            and isinstance(content.get("ciphertext"), str)
            and 1 <= len(content["ciphertext"]) <= 48_000
            and all(isinstance(value, str) for value in content.values())
        )

    async def _allowed(self, sender, peer):
        # No ciphertext, keys, device names, plaintext, or discoverable reason
        # leaves the homeserver. The header credential is dedicated to this path.
        if self.in_flight >= self.max_policy_requests:
            return False
        self.in_flight += 1
        try:
            pending = defer.ensureDeferred(self._decision(sender, peer))
            return await make_deferred_yieldable(pending.addTimeout(self.timeout_ms / 1000, reactor))
        except Exception:
            return False
        finally:
            self.in_flight -= 1

    async def _decision(self, sender, peer):
        body = json.dumps({"sender": self._account(sender), "recipient": self._account(peer)}).encode()
        response = await make_deferred_yieldable(self.agent.request(
            b"POST",
            (self.origin + _MODULE_PATH).encode("ascii"),
            Headers({b"Content-Type": [b"application/json"], b"Accept": [b"application/json"],
                     b"X-Chat-Admission-Secret": [self.secret]}),
            FileBodyProducer(BytesIO(body)),
        ))
        buffer = BytesIO()
        await make_deferred_yieldable(read_body_with_max_size(response, buffer, 1024))
        if response.code != 200:
            return False
        result = json.loads(buffer.getvalue())
        return isinstance(result, dict) and result.get("eligible") is True
