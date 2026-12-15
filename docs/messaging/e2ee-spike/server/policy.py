"""Loopback-only experiment. Stateless fixture, not SadaFM's auth integration."""
import json
from pathlib import Path
from synapse.api.errors import Codes

class ChatPolicy:
    def __init__(self, config, api):
        self.fixture = Path(config["fixture"])
        api.register_spam_checker_callbacks(check_event_for_spam=self.check)

    async def check(self, event):
        # A transport-side guard: non-chat state events remain Matrix-managed.
        if event.type == "m.room.message":
            return Codes.FORBIDDEN
        if event.type != "m.room.encrypted":
            return "NOT_SPAM"
        try:
            state = json.loads(self.fixture.read_text())
            members = state[event.room_id]["members"]
            if len(members) != 2 or event.sender not in members:
                return Codes.FORBIDDEN
            if state[event.room_id]["blocked"]:
                return Codes.FORBIDDEN
        except (OSError, ValueError, KeyError, TypeError):
            return Codes.FORBIDDEN
        return "NOT_SPAM"
