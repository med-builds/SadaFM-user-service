
The profile accepts at most **two learning languages**, independently of the overall native-plus-learning limit. This applies when creating a profile, replacing its learning list, adding a learning language or changing a spoken language to learning. An existing learning language's proficiency can still be edited. No existing choice is automatically removed; users can clear or replace their learning list.

### Private messaging privacy

When messaging is enabled, any authenticated account with an active profile can use Chats. The recipient chooses who can message them: **No one** (the default), **Mutual followers**, or **Allow message requests**. In the last setting, mutual followers can start a chat directly; other users can send one request and must wait for acceptance. A person's preference governs incoming messages, including new messages in an existing chat. It does not stop that person from sending to a recipient whose settings allow it. Existing authorized history is retained when a preference changes. Blocks, account restrictions and abuse limits still take precedence.

No profile age field or proof of age is used by this feature. The original Flyway migration remains unchanged for existing databases; its old verification field is no longer consulted.

### Private messaging transport

When messaging is enabled, the authenticated WebSocket at
`/ws/chat` is the only transport for text sends, starts, read
watermarks, notification activity and live messaging revisions/notices.
REST continues to serve initial inbox, paginated history and catch-up, media,
privacy, requests and message action discovery. Mutations are socket commands. Ordinary notifications retain SSE.

Commands carry a UUID `requestId` and an `operation`. `START`, `SEND`, `READ`
and `ACTIVITY` use the corresponding nested request record. `EDIT`, `REACT`,
`UNREACT`, `DELETE_FOR_ME` and `DELETE_FOR_EVERYONE` use `messageId` and, for edits or reactions, the `edit` or `reaction` request record. `WATCH` takes a
conversationId and afterSequence. Revision frames may include authorized message
updates; notice frames carry metadata only. `PING` refreshes presence and returns
the durable revision so clients can detect missed events. Reconnect using the
confirmed sequence cursor and reuse clientMessageId for uncertain sends.

The previous HTTP text send/start/read/activity routes and messaging SSE events
have been removed. The HTTP upgrade must authenticate normally (including DPoP
when required); browser authentication and client migration are release gates.

### Private messaging media

GIFs and voice notes have no account allowlist. They can be sent in accepted
conversations where messaging is permitted; first messages and pending
requests remain text-only. `GET /api/v1/conversations/media-capabilities`
describes service-wide provider availability and upload limits.

Set `SADAFM_MESSAGING_KLIPY_KEY` in the server's environment for GIF slug
resolution. An unset credential disables private GIF publishing; client URLs
are never trusted. Never log the credential.

The production image includes FFmpeg and ffprobe. Voice availability fails
closed if either executable is missing. Operators can pause voice uploads
with `SADAFM_MESSAGING_VOICE_ENABLED=false`. Uploads are limited to 1 MiB and
60 seconds of decoded audio. Bytes are stored privately in PostgreSQL and
served only through authenticated, authorized playback. Hard deletion cascades
to the audio; soft deletion hides access but retains the bytes. Monitor
database and backup growth.
