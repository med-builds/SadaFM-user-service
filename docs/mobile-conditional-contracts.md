# Mobile conditional writes and block state (draft rollout)

These are additive contracts. The existing web client can omit all new fields.
Deploy the user-service migration and verify the HTTP suite against non-production
PostgreSQL before enabling the new mobile writes.

## Notebook

`GET /api/v1/users/me/notebook` and the PUT/review responses include an opaque
UUID `revision`. V44 adds a non-null token to every row; the service replaces
it on every write, including review. It is not a timestamp or an ordered counter.

- PUT with `createOnly: true`: an existing ID or canonical word is returned
  unchanged, preserving notes, context and review state. The normal entry limit
  applies only to new entries.
- PUT with `expectedRevision: "<revision>"`: edit existing ID only when its
  current token matches. A stale or removed item returns 409
  `urn:SadaFM:user:problem:notebook-entry-changed`. A new row using the same ID
  has a different token. Read the current entry before retrying.
- Do not combine createOnly and expectedRevision. Omit both for the legacy
  import/upsert behaviour, which remains compatible.

The checks and writes share the existing authenticated owner's PostgreSQL
user-row lock. No new service, cache or distributed lock is required.

## Languages

POST accepts optional `expectedRole` (ABSENT, NATIVE, LEARNING) and
`expectedLevel` (required for LEARNING, forbidden for the other roles).
DELETE accepts the same fields as query parameters. A mismatch returns 409
`urn:SadaFM:user:problem:language-changed`. The check runs inside the same
profile lock as the mutation, before any change, and does not weaken the
primary-native-language and two-learning-language rules.

## Exact block state

GET `/api/v1/users/{userId}/block` returns `{"blockedByMe": true|false}` for
the authenticated caller's outgoing block only, with private/no-store headers.
It never exposes whether the target blocked the caller and never depends on the
capped block-list response. Use this to reconcile an ambiguous block/unblock.

## Verification status

Java 25 compilation of the notebook service/DTO/repository and language
precondition passed with the pinned dependency jars. Six isolated JUnit
contract tests passed. Added authenticated HTTP regression cases for all three
contracts; the full Gradle build and database-backed test suite remain blocked
by plugin resolution in the current workspace. The migration has not been
applied to any shared or production database. No production rollout is implied.

## Full owner profile revision

The private owner GET/POST/PATCH response includes `profileRevision`, a
server-generated SHA-256 token over the canonical mutable profile contents
(identity, primary and secondary languages with levels, details and
availability, avatar, timezone, gender and account creation time). It does not
include follower counts, the changing daily catalogue or other viewer-specific
presentation fields. The public profile never exposes the token.

The owner GET obtains a coherent snapshot using the profile-row lock. Supply
`expectedRevision` with PATCH to compare it inside that same lock before any
profile or related writes. A mismatch returns HTTP 409
`urn:SadaFM:user:problem:profile-changed`; an unconditional legacy PATCH remains
supported. No schema migration beyond the existing notebook V44 is needed.
Flutter uses presence of the owner token to detect the additive mobile contract.

Two Java 25 targeted revision tests passed against actual DTO/dependency jars.
The authenticated HTTP regression and full transaction integration suite still
require a functioning Gradle runner; do not merge/deploy before staging checks.
