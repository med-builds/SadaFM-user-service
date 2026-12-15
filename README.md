
The profile accepts at most **two learning languages**, independently of the overall native-plus-learning limit. This applies when creating a profile, replacing its learning list, adding a learning language or changing a spoken language to learning. An existing learning language's proficiency can still be edited. No existing choice is automatically removed; users can clear or replace their learning list.

### Private messaging privacy

When messaging is enabled, any authenticated account with an active profile can use Chats. The recipient chooses who can message them: **No one** (the default), **Mutual followers**, or **Allow message requests**. In the last setting, mutual followers can start a chat directly; other users can send one request and must wait for acceptance. A person's preference governs incoming messages, including new messages in an existing chat. It does not stop that person from sending to a recipient whose settings allow it. Existing authorized history is retained when a preference changes. Blocks, account restrictions and abuse limits still take precedence.

No profile age field or proof of age is used by this feature. The original Flyway migration remains unchanged for existing databases; its old verification field is no longer consulted.

### Optional private messaging media

`GET /api/v1/conversations/media-capabilities` describes supported media and
upload limits. Keep voice disabled until real browser codecs, upload limits,
duration validation and production retention have been exercised.
`SADAFM_MESSAGING_KLIPY_KEY` is a server-side credential for provider slug
resolution; an unset key leaves GIF publishing disabled. No URL sent by a
client is trusted. Do not copy the provider key into tracing or metrics.
`SADAFM_MESSAGING_VOICE_ENABLED` defaults false. Voice is bounded to 1 MiB and
a declared 60 seconds; signatures are checked but this is not trusted codec
duration detection. Bytes live in a separate private PostgreSQL table, not
in message metadata. They are served only through an authenticated,
visibility-checked route. Hard message deletion cascades to its media.
Soft-delete hides access but retains the bytes; define and validate a
retention policy before production enablement. Account for PostgreSQL and
backup growth; move to an approved private object store if usage warrants it.
