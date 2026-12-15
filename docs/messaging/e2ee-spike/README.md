# SadaFM Chats: Matrix E2EE proof of concept

Local-only interoperability harness. No SadaFM accounts, credentials, data, repositories, environments, or public endpoints are used. **Do not deploy this harness.** It is not production messaging or a security audit.

## Run on x86_64 Linux

Requires Python 3.12 with venv, Node.js 24 and npm, curl, unzip, SQLite shared library, and the normal Chrome runtime libraries. Allow access to upstream package registries and upstream release downloads. Ports 18081 and 18082 must be free. Setup pins first-party tool versions, records binary checksums, and uses checked-in npm/Dart dependency lockfiles for the harness.

    ./setup.sh
    ./run.sh

Synapse and a static test page listen only on loopback. Three generated accounts and a private two-member non-federated Matrix room are isolated in a local SQLite database. The test shuts down its server and clients. The SQLite database, signing key, registration secret and logs stay local and are intentionally absent from the source bundle. No credentials are required. The native SDK use is headless Dart with the same Matrix Dart/vodozemac stack proposed for Flutter, not a Flutter app or a physical phone.

## What this checks

- Encrypted sends and decrypted content in each direction across Chromium and Dart.
- Server event JSON contains encrypted event data; synthetic body markers are absent from stored event JSON.
- An unrelated account cannot retrieve the event.
- The prototype homeserver rule rejects plaintext message sends and encrypted sends after applying its pair-block fixture.
- Chromium catches up after reload using its local key store.
- A logged-out device's old token cannot authenticate.

The block rules here are a **fixture**, not SadaFM account integration. A file-backed decision is not transactional with SadaFM's social graph. The test does not prove block/send races, key verification, post-revocation key rotation, immutable membership, push privacy, secure Flutter device storage, XSS resistance, backup or key recovery, proxy performance, or production readiness. It only inspects message event bodies, not every possible storage or logging surface.

## Production gate

Before adopting Matrix, verify SadaFM's server-enforced policy at the event admission boundary: authenticated account/device mapping, no arbitrary invites or third participant, active-account and block checks, one canonical DM, fail-closed behavior, and race semantics. Validate cross-signing and recovery across Android, iOS and supported web browsers, including multi-tab browser crypto-store ownership. Do not copy decrypted text into SadaFM APIs, push, logs, outbox records, or support tooling; reporting must be explicit and narrowly scoped. A web client trusts the code served to its origin, so protect the app's delivery and script supply chain.

The Dart SDK used here is AGPL-3.0. Review licensing before incorporating it into the shipping app. The upstream Apache-2.0 Matrix Rust SDK and native Swift/Kotlin bindings are an alternative to evaluate, not a validated Flutter replacement. Also review the selected homeserver license and hosting/operational cost. Reconfirm historical secret rotation before exposing any real-user pilot.

No storage migration or hosted service is part of this prototype. If Matrix is selected, let it own ciphertext delivery and sync rather than building a second chat transport.
