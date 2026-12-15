# Matrix event admission for the closed web pilot

This is backend code for a dedicated, non-federated Synapse 1.165.0 instance. It integrates with User Service; it is not installed by the User Service deployment. Do not mount it into an existing Matrix homeserver. The original interoperable browser and Dart encryption proof remains [separate](../e2ee-spike/).

## Authority and failure policy

- An operator-owned mapping fixes each pre-provisioned room to exactly two canonical SadaFM account UUIDs mapped to local Matrix IDs. Reusing the same pair across rooms fails startup. Users cannot create rooms or send new invitations through this module. Only the mapped pair can join, using existing invitations and the current User Service decision. Self-leave remains available.
- Synapse checks an actual encrypted event, its non-federated room state, and the two joined accounts. Unprovisioned rooms, non-members, plaintext chat, unrecognized events and unexpected room state are denied. V1 accepts the minimal Megolm text-event envelope only; replies and newer plaintext metadata extensions are not enabled here.
- The module calls `POST /_sadafm/internal/chat-admission/authorize` directly on User Service with only the two account UUIDs. The separate `X-Chat-Admission-Secret` is never a browser credential, not the existing notification secret, and not a token the client can reuse. Do not add a web proxy rule for the path. Restrict its network ingress to the homeserver where the deployment supports that.
- Both User Service flags default off: `messaging.pilot.enabled` and `messaging.admission.enabled`. Both peers must be active, distinct, allowlisted mutual followers with no block in either direction at the time of the PostgreSQL decision. No Redis cache or previously approved result is used. A missing, false, malformed, redirected, timed-out, overloaded, or oversized response denies admission. Requests have a total budget, a bounded body, and a per-instance concurrency limit; redirects and automatic retries are disabled.
- An event whose authoritative decision runs **after** a block commits is denied. These separate services do not share the Synapse persistence transaction: a previously admitted event may commit and arrive after a concurrent block. This code does not establish a stricter commit-ordered guarantee. A snapshot check must not be described as atomic block/send serialization. No filter retroactively revokes ciphertext or keys already received.

## Local integration test

Use the test profile with local PostgreSQL and Redis (or existing Micronaut Test Resources). Point `SADAFM_MATRIX_TEST_PYTHON` to an isolated Python environment containing pinned `matrix-synapse==1.165.0` and its dependencies (the [spike setup](../e2ee-spike/setup.sh) creates one). Run:

    ./gradlew test --tests '*ChatAdmissionApiTest'

The opt-in test starts a disposable loopback homeserver, generates synthetic accounts and a private room, then restarts it with the admission module. Test PostgreSQL and the actual User Service endpoint authorize the pair; a real User Service block then makes both directions fail. Further checks cover non-member admission, the plaintext rule, room creation and invitations, and policy HTTP faults. Synthetic encrypted envelopes are used here; device key flows and real cipher interoperability are covered only where separately tested. No external tenant, real accounts, or production hosting are used.

## Staging setup and remaining readiness gates

Provision candidate rooms and the two test devices in a private, isolated environment, then install the module and disable bootstrap access before exposing any test clients. Do not use the test bootstrap as a public provisioning flow. Example module config, with placeholder accounts only:

    modules:
      - module: sadafm_admission.SadaChatAdmission
        config:
          server_name: chat.example.test
          policy_origin: https://users.example.test
          timeout_ms: 800
          max_policy_requests: 32
          rooms:
            '!replacementRoomID':
              - '00000000-0000-4000-8000-000000000001'
              - '00000000-0000-4000-8000-000000000002'

The same high-entropy chat admission secret must be injected into Synapse as `SADAFM_CHAT_ADMISSION_SECRET` and the User Service as `MESSAGING_ADMISSION_SECRET`; never check it into configuration. Public registration, guest accounts, federation ingress and federation egress must be disabled. Production must separately restrict Matrix admin, room creation, invite, media and to-device surfaces. This module is not a general Matrix endpoint firewall. Stage only with isolated data and monitored policy latency; never enable a real-user pilot from this runbook alone.

Before a release, build SadaFM-to-Matrix account/device provisioning, immutable room ownership without the local bootstrap, device verification and revocation tests, and an endpoint boundary for permitted encrypted to-device and push operations. Confirm the final semantics for blocks already in flight, plus age/consent, history, reporting, retention, and prior infrastructure credential rotation. No plaintext fallback, schema migration, homeserver deployment, or frontend integration is included.
