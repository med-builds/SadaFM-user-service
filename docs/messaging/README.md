# SadaFM Chats: backend first

Web is the first client. This slice adds no Angular/Flutter routes, homeserver, credentials, database migration, or message storage. End-to-end encryption is required for V1 and later; there is no server-readable fallback. The [isolated Matrix spike](e2ee-spike/) recorded nine local interoperability and policy-fixture checks and did not verify production authorization.

## Closed-pilot preflight

`GET /api/v1/users/me/chats/eligibility/{recipientId}` is not registered unless `messaging.pilot.enabled=true`. `messaging.pilot.members` is an explicit list of enrolled account UUIDs and defaults to empty. The principal is resolved by existing authentication, not by accepting a caller ID. The response is private and not cacheable: `{"eligible":true}` or `{"eligible":false}`; denial does not distinguish reasons. Malformed UUIDs are invalid requests. This phase checks active, distinct, allowlisted mutual followers with no block in either direction. Nonmembers and self-checks do not touch the database; a valid candidate uses one indexed PostgreSQL statement. There is no Redis authorization cache, no remote call and no intermediate token. Do not enable the flag outside an authorized pilot.

This preflight is advisory, never permission to create a room or send later. The [closed-pilot Matrix admission module](matrix-admission/) checks a fresh database decision when Synapse admits an encrypted event. It does not provision accounts/devices or guarantee cross-service commit ordering with a concurrent block. Define and test the behavior of unfollow, suspension and access to older history before issuing real session credentials. Keep this route disabled until that boundary and confirmed historical credential rotation are part of the rollout. This patch does not implement a production pilot.

## V2 encrypted learning scope

| Capability | Client encrypts | Backend responsibility |
|---|---|---|
| Voice notes | Audio bytes and descriptor, including duration, original media details, integrity metadata and media key | Apply per-user and per-pair limits and cap the **ciphertext** upload size. Store no unencrypted media, MIME metadata derived from plaintext, or filenames, and only release a reference to authorized members. Decrypt and apply playback speed on the device. |
| Corrections | Target message reference, proposed phrasing and optional note | Enforce the one-to-one room authorization; do not materialize original or corrected text in projections or analytics. Authenticate and validate the content after decryption on clients. Keep the original message immutable. |
| Saved phrases | Phrase, context, optional source reference and tags | Provide a separate private, encrypted collection if sync is needed. Never automatically copy decrypted chat into the existing general notebook API. |

These are feature boundaries, not a wire format or a commitment to Matrix. Use audited SDK media encryption and device-key handling; no custom crypto. Roll out one-to-one encrypted text first. Then stage with verified key revocation, offline sync, user-selected report disclosure, and race tests. Layer encrypted corrections and voice notes only after that. No server-side translation, waveform extraction, content scanning, transcript generation, plaintext push previews, or raw message bodies in traces or logs.
