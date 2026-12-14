# user-service

Identity and social graph for SadaFM: **profiles, the language matrix, language-exchange matchmaking, follows and blocks.**
The [live-communication-service](https://github.com/Melkabli05/SadaFM-live-communication-service) holds only ephemeral room state and bare user UUIDs; this service is where
a UUID becomes a name, an avatar, the languages someone speaks and the people they follow.
Java 25 · Micronaut 5 · PostgreSQL · Redis.

Live at https://sadafm-user-service.onrender.com.

The other SadaFM repos: [SadaFM-frontend](https://github.com/Melkabli05/SadaFM-frontend) (Angular client, deployed to sadafm.com) and [SadaFM-live-communication-service](https://github.com/Melkabli05/SadaFM-live-communication-service) (real-time voice rooms).

## Structure

Under `com.sadafm.userservice`, `profile` owns identities, avatars, languages and discovery. `social` owns follows and blocks. `notification` owns inboxes, subscriptions, push delivery and streams. `learning` owns the personal word notebook. `shared` contains authentication, common configuration, text validation and Redis infrastructure.

Each feature groups HTTP controllers in `web`, service contracts in `service`, transport records in `dto`, and persistence in `repository`. Implementations of shared service contracts stay package-private in `service.impl`; single-feature services can remain directly in `service`. Repository interfaces are feature-local; they remain package-private where a store facade is used, while the learning notebook service uses its `NotebookEntryRepository` directly within the same feature. `ArchitectureTest` verifies package visibility and that callers in other features use only permitted service contracts, response types and events.

Profile discovery reads the social feature’s follow and block views so that visibility filtering, ordering and pagination run in one database query.

## How it works

**PostgreSQL is the source of truth; Redis only makes reads fast.** Tables live in the `user_service` schema (the Neon database is shared with the
live communication service): `users`, `user_languages`, `follows`, `blocks`.

- **Profile cache.** A profile is a Redis hash `user:profile:{id}` (24 h). `POST /users/batch` resolves a whole room (up to 500 ids) with one pipelined
  Redis read and one query for whatever was missing. A write goes to PostgreSQL in a transaction; after the commit the new profile is stored in Redis
  and a message `{"type":"USER_PROFILE_UPDATED","userId":...,"version":...}` is published on the Redis channel `user-events`, so other services can drop
  what they cached. The store is a small Lua script (`UserRedisRepository.PUT_IF_NEWER`): a slow reader that loaded an old profile can never overwrite a newer one. If Redis is
  down, reads fall back to PostgreSQL.
- **Follow graph.** `user:following:{id}` and `user:followers:{id}` are sorted sets (member = other user, score = follow time). "Does A follow B" is a
  `ZSCORE`, a count is a `ZCARD`, a page is a `ZREVRANGE`. A set is built from PostgreSQL on first use, in chunks, into a temporary key that is renamed
  into place, so it is either complete or absent; a follow is added only to a set that exists. Unfollow and block invalidate affected sets after the SQL
  transaction commits, so a failed transaction cannot publish stale Redis or realtime state. Sets expire after 6 h and are rebuilt on demand.
- **Matchmaking.** `GET /users/matchmaking` returns users who are *native* in **any** language you are learning and *learning* **any** language you
  speak, minus anyone blocked either way. PostgreSQL keyset-paginates candidates by creation time; each fetched page is then ranked by the server's
  compatibility score, with newer profiles first for ties. This keeps the query bounded, so ranking applies within each page rather than across every
  possible match. Each person is listed once however many languages they share. Naming `nativeLang` or `learningLang` narrows that side to the one
  language. The lists are a handful of languages (`IN (?, ?)`), which costs the same as the single-language query (about 10 ms on a generic plan,
  1-2 ms on a custom one, 500k users); an `= ANY(array)` form planned four times worse.
- **Explore.** `GET /users/explore` is general discovery, independent of reciprocal matchmaking. Optional `q`, `spokenLang` and `learningLang` filters
  are combined on the server; active users, self-exclusion and blocks apply before a stable `(created_at, id)` keyset page. Each result includes public
  language data plus `followedByMe`/`followsMe` relationship state, without calculating a compatibility score.

## Performance

### Runtime metrics

Micrometer records HTTP server/client request counts and p50/p95 timings, JVM/CPU measurements, JDBC activity and Hikari pool gauges. The
service also records `sadafm.cache.accesses` by cache (`profile` or `graph`) and result (`hit` or `miss`), profile cache read fallbacks and write
failures, graph rebuild counts/duration/row counts, and Redis failures by repository (`profile` or `graph`). These measurements use bounded labels;
user IDs and other per-user values are never metric labels.

Metrics and tracing export use OTLP. The Render blueprint includes Grafana Cloud settings with exporters disabled until the stack endpoint and
authentication header are configured. In Grafana Cloud, open your stack's **Configure** page in the OpenTelemetry tile and use its OTLP endpoint,
protocol, and header values. Set these in the Render service environment:

1. `OTEL_EXPORTER_OTLP_ENDPOINT`: the base endpoint from Grafana, including `/otlp` and without a signal path such as `/v1/traces`.
   Do not add a trailing slash: `.../otlp/` produces `//v1/metrics` and metrics export fails.
2. `OTEL_EXPORTER_OTLP_HEADERS`: the `Authorization` header value provided by Grafana. Keep it in Render as a secret; do not commit it or paste it
   into chat. Grafana's generated value is URL-encoded for the OpenTelemetry header format.
3. Set `OTEL_EXPORTER_OTLP_PROTOCOL` to `http/protobuf`.
4. Set `METRICS_OTLP_ENABLED` to `true` and `OTEL_TRACES_EXPORTER` to `otlp`.

The same base endpoint is used for metrics and traces. The metrics registry adds `/v1/metrics`; the OpenTelemetry SDK adds `/v1/traces`. The
service name defaults to `user-service`, and `OTEL_DEPLOYMENT_ENVIRONMENT` defaults to `development`; Render sets it to `production`.

| Variable | Purpose | Default |
| --- | --- | --- |
| `METRICS_OTLP_ENABLED` | Enables Micrometer OTLP export | `false` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Shared base endpoint; Grafana endpoint includes `/otlp` | `http://localhost:4317` for traces |
| `MICRONAUT_METRICS_EXPORT_OTLP_URL` | Optional metrics URL override; include the full `/v1/metrics` path | Derived from `OTEL_EXPORTER_OTLP_ENDPOINT` + `/v1/metrics`, or `http://localhost:4318/v1/metrics` when unset |
| `METRICS_OTLP_STEP` | Metrics export interval | `PT1M` |
| `OTEL_TRACES_EXPORTER` | Set to `otlp` to export traces | `none` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` or `http/protobuf`; Grafana Cloud uses `http/protobuf` | `grpc` |
| `OTEL_EXPORTER_OTLP_HEADERS` | Auth headers shared by metrics and traces; configure as a deployment secret | unset |
| `OTEL_TRACES_SAMPLER_ARG` | Default trace sampling ratio | `0.1` |
| `OTEL_SERVICE_NAME` | Service name attached to telemetry | `user-service` |
| `OTEL_DEPLOYMENT_ENVIRONMENT` | Environment resource attribute | `development` |

Micronaut instruments HTTP requests and JDBC queries. Logs are emitted as JSON Lines and include trace and span IDs when a sampled trace is active.
This integration sends metrics and traces; application logs continue to be available in Render's log viewer until a log collection pipeline is
configured. Grafana recommends a Collector such as Grafana Alloy for production pipelines; this direct SDK export is the smallest setup for this
Render service and can later be routed through Alloy. The
`/metrics` diagnostic endpoint remains disabled by default; enabling it exposes metrics to any caller with a valid bearer token, so use it only
for a short diagnostic window. Use the Neon and Upstash dashboards for project CU-hours, Redis command count, and bandwidth; those quotas cannot
be inferred reliably from API request counts.

Measured, not guessed: the queries were run under `EXPLAIN (ANALYZE, BUFFERS)` on a throwaway PostgreSQL 18 holding 500k users, 1.2M language
rows, 220k blocks and 1.6M follows (`perf/` has the seed and the scripts), and the Redis traffic was counted per request.

**Database** (page of 20, one viewer, warm cache):

| Query | Before | After | What changed |
| --- | --- | --- | --- |
| Matchmaking, first page (13.7k matching users) | 148 ms | 4 ms | `idx_users_active_newest`: walk active users newest-first and probe their two language rows, stopping at the page. Before, the planner found **every** match, joined and sorted them all, and kept 21, so a page cost the number of matches |
| Matchmaking, deep page | 19 ms | 1.8 ms | same index; the keyset cursor `(created_at, id) < (?, ?)` is now a range on it |
| Matchmaking, rare pair (4.5k matches) | 25-34 ms | 22 ms | no regression: the planner still prefers the selective side |
| Explore, unfiltered first page | — | 0.19 ms | active/newest partial index stops at the requested page |
| Explore, prefix + two language filters | — | 17.3 ms | indexed language filtering plus a bounded candidate sort; no full-user scan |
| Explore, filtered keyset page | — | 0.79 ms | active/newest index applies the cursor before language and block checks |
| Search by handle, common prefix | 100 ms | 0.08 ms | a C-collated index and a **range** (`>= 'sa' AND < 'sa<max>'`) instead of `LIKE`, ordered by the same expression |
| Search by handle, prefix nobody has, generic prepared plan | 299 ms (full scan) | 0.03 ms | a bind-parameter `LIKE` cannot be a range in a generic plan; a range predicate can |
| Search by display name | 14 ms | 0.09 ms | index on `(lower(display_name) COLLATE "C", id)` |
| Rebuild a popular account's followers (1000-row chunk) | 21 ms | 0.3-1.4 ms | `(following_id, created_at DESC, follower_id DESC)` makes it an index-only scan |

Search runs as two index ranges that stop after one page (handle matches first, then display names), so its cost is the page and not the number
of matches. PostgreSQL never switched these statements to a generic plan in a varied run (`perf/04-plan-cache.sql`), so matchmaking keeps its fast
custom plans without driver tricks.

**Redis round trips** (what a request waits on over the network; counted by `PerformanceBudgetTest`, which fails if one regresses). These current budgets
include the extra DPoP replay-claim write made before every authenticated request:

| Request | Current budget |
| --- | --- |
| A profile's counts and follow flags, warm cache | 2 |
| A page of followers, warm cache | 4 (proof, page, profile batch, viewer relationships) |
| Following someone already followed | 2 (proof and graph membership; no profile read or SQL query) |
| Following someone new, warm cache | 4 (proof, graph membership, profile batch, graph update) |
| Resolving a room of 50 profiles, cold cache | At most 4 (proof, batch read, script load, batched writes) |
| Resolving a room of 50 profiles, warm cache | 2 (proof and batch read) |

How: a loaded set holds a marker, so "is it cached" is `ZCARD > 0` and needs no `EXISTS`; independent commands are sent together on the one
shared connection and awaited once (never by turning auto-flush off, which is unsafe on a shared connection); existence checks run only on the
cold path, because a cached set already proves the user exists; a rebuild streams its chunks to Redis without waiting for each.

The image also runs with `-XX:+UseCompactObjectHeaders`, which shrinks every object on a small instance.

`PerformanceBudgetTest` also runs 20 simultaneous warm requests to resolve a 50-person room and reports their local p95. This is a concurrency
smoke test against Testcontainers, not a production-capacity benchmark; service limits still need measuring against the deployed database,
Redis and telemetry backend.

## API (under `/api/v1/users`)

When DPoP is required, calls use `Authorization: DPoP <Auth0 access token>` and a fresh `DPoP` proof header for each request; a DPoP-bound token
sent as `Bearer` is rejected. Unbound Bearer tokens are accepted only in the explicit transition mode (`dpop.require=false`). `me` is the user the
token names (its user-id claim, a UUID, the same id the live communication service uses). See [Authentication](#authentication-auth0).
Errors are RFC 9457 `application/problem+json` with a stable `type` such as `urn:SadaFM:user:problem:username-taken`.

| Method & path | Purpose |
| --- | --- |
| `POST /me` / `GET /me` / `PATCH /me` | Create your profile (once; the country is optional) / read / partial update (`""` clears `bio` and `avatarUrl`; the username is fixed). `avatarUrl` is an `https` URL or a path of the front end such as `/avatars/avatar-03.svg`. Both writes take `learningLanguages: [{languageCode, proficiencyLevel}]` (see below), and every profile response lists `nativeLanguages` and `learningLanguages` |
| `DELETE /me` | Deletes your account for good: the profile, your languages, every follow to or from you and every block by or against you go with it (the database cascades), other people's follower and following numbers are corrected, and the cached copies are dropped and `USER_DELETED` is announced on `user-events`. Idempotent, `204`; you can sign up again. It does not delete the Auth0 identity (that needs the Management API) |
| `GET /{id}` | Any user's profile, with their languages (`/batch` summaries stay light: no languages, no extra query) |
| `POST /batch` `{ids}` | Summaries (name, avatar, country, language) for up to 500 ids, in the order asked; unknown ids are left out |
| `GET /search?q=&size=` | Username or display-name prefix, handle matches first; never yourself, suspended users, or anyone blocked either way |
| `GET /explore?q=&spokenLang=&learningLang=&size=&afterCreatedAt=&afterId=` | General paginated discovery; filters do not require reciprocal language compatibility. Each result includes its public language matrix and `followedByMe` / `followsMe` |
| `GET /matchmaking?nativeLang=&learningLang=&size=&afterCreatedAt=&afterId=` | Language-exchange partners; the languages default to yours |
| `GET /me/languages`, `GET /{id}/languages` | The matrix: native languages and learning languages with levels |
| `POST /me/languages` `{languageCode, languageType, proficiencyLevel}` / `DELETE /me/languages/{code}` | List a language (or change a level) / remove one (not your primary native language) |
| `GET /me/notebook`, `PUT /me/notebook/{entryId}`, `POST /me/notebook/{entryId}/review`, `DELETE /me/notebook/{entryId}` | Private, account-scoped vocabulary notebook; entries are ordered by save time and capped at 200 |
| `POST /{id}/follow` / `DELETE /{id}/follow` | Idempotent, `204` |
| `GET /{id}/followers`, `GET /{id}/following` `?page=&size=` | Newest follow first, with `total` |
| `GET /{id}/social` | `followerCount`, `followingCount`, and `followedByMe` / `followsMe` |
| `POST /{id}/block` / `DELETE /{id}/block` / `GET /me/blocks` | A block removes follows both ways and forbids new ones |

**A profile and its languages are written together.** `learningLanguages` on `POST /me` saves them with the profile; on `PATCH /me` it **replaces** the
whole list of languages being learned (absent leaves it alone, `[]` clears it), in the same transaction as the rest of the change: a request that fails
(too many languages, the native language listed as learning) changes nothing. A language can move between native and learning in one save: naming a
language you had as native in `learningLanguages` turns it into a learning one, which `POST /me/languages` refuses with `409`. The primary native
language can never be in the list. The two single-language endpoints below remain for small edits.

A language is native *or* learning for a user, never both. Following is capped (`user.max-following`, default 5000) and so is the matrix
(`user.max-languages`, default 20).

Notebook words are unique per account after PostgreSQL's case-insensitive, trimmed comparison. Re-importing a duplicate updates the existing entry and
keeps its ID and original save time; changing an entry to collide with another word returns `409`. Reviewing an entry records the server time.

### Deleting an account: the rules

`DELETE /me` is the person's own act, for good, and these are the rules it follows (each has a test in `AccountDeletionApiTest`, and the room side in
the live-communication service's `UserEventsTest`):

- **Whose.** Only the caller's own account; nobody else's can be named. Signed in is required. Being `SUSPENDED` does not stop it: people may always
  leave.
- **Idempotent.** Asking again, or for an account that is already gone or never existed, is `204` and changes nothing. Two requests at once end in the
  same place.
- **What goes.** The profile, every language entry, every follow to or from the person and every block by or against them: one transaction, the
  database cascades, and nothing is left half-deleted if it fails (the request fails and the account stays).
- **Other people's numbers.** Followers and following counts of everyone who was connected are corrected: their cached follow graphs are dropped
  and rebuilt on demand, and the person's cached profile is removed, after the commit (a Redis failure is logged and the caches expire by
  themselves; a profile cached for up to `user.profile-cache-ttl` could be read until then).
- **Discovery.** Gone from search and matchmaking at once (both read PostgreSQL).
- **Rooms.** Announced as `USER_DELETED` on `user-events`; the live-communication service hands each room they host to whoever has been on its stage
  longest (or closes it when nobody is), takes them out of every room they are in, and erases the rooms they hosted. Best effort: pub/sub keeps no
  messages.
- **Signing up again.** Allowed at once, with a fresh profile and nothing carried over (no follows, no blocks, no languages). The handle is released
  with the account and can be taken by anyone, the person included. Blocks do not survive: someone who blocked them, or whom they blocked, is no
  longer protected from a new account.
- **Not covered.** The Auth0 identity is not deleted (the Management API is needed); a token issued before the deletion keeps working against the
  other service until it expires, which only matters to a client that ignores the sign-out that follows the deletion.

## Running

Needs JDK 25 and Docker; PostgreSQL and Redis are started by Micronaut Test Resources for `./gradlew run` and `./gradlew test`.

```bash
export AUTH0_DOMAIN=your-tenant.eu.auth0.com      # your Auth0 tenant, without https://
export AUTH0_AUDIENCE=https://api.jtalk.app   # the Auth0 API identifier (it still carries the old JTalk name — renaming it is a separate migration, and the token's audience must match it exactly)
# Local sign-in needs the dev profile: strict DPoP in application.yml only allows
# production origins, so proofs signed for http://localhost:4200 are rejected.
# application-dev.yml adds the local dev origins and turns DPoP on, matching production.
# Port 8081: the live communication service expects this service there locally.
MICRONAUT_ENVIRONMENTS=dev MICRONAUT_SERVER_PORT=8081 ./gradlew run
./gradlew test                                   # needs no Auth0: the tests run a fake tenant (support/FakeAuth0)
```

Deployed: set `DATASOURCES_DEFAULT_URL/_USERNAME/_PASSWORD`, `REDIS_URI`, `AUTH0_DOMAIN` and `AUTH0_AUDIENCE`. The Docker image runs with the `cloud` profile
(`application-cloud.yml`: Neon and Upstash, hardcoded like the live service's, so those credentials are public; rotate them if misused). The Upstash
Redis is shared with the live communication service; this service only uses keys that start with `user:`. `render.yaml` is the Render blueprint.

## Authentication (Auth0)

Users log in with Auth0 (the Angular app uses Authorization Code with PKCE, e.g. `@auth0/auth0-angular`, and asks for an access token for this
API's audience). This service never sees a password and issues nothing: Micronaut Security checks each token's **RS256 signature against the tenant's
published keys** (JWKS, fetched and cached for you), its **issuer**, its **audience** and its **expiry**, all from `application.yml`. A token signed any
other way, including an HS256 one, is refused.

When `dpop.require=true`, every request must send `Authorization: DPoP <access-token>` plus a newly signed `DPoP` proof. The proof binds the HTTP
method, exact request URL, access-token hash and one-time `jti`; its public origin must be in `dpop.public-origins`. A proof cannot be reused for a
second request. `dpop.require=false` is a migration mode for unbound Bearer sessions; it still rejects a DPoP-bound access token sent as Bearer.

Auth0's `sub` (`auth0|64f...`) is not a UUID, but a user is a UUID here and in the live communication service. So the user's UUID travels in a
**custom claim** (`https://sadafm.app/user_id`, configurable with `AUTH0_USER_ID_CLAIM`), which Micronaut Security uses as the caller's name
(`micronaut.security.token.name-key`); a token without it, or with something that is not a UUID, is a 401.

One-time setup in the Auth0 dashboard:

1. **APIs > Create API**: name it, set the identifier (this is `AUTH0_AUDIENCE`, `https://api.jtalk.app` — it still carries the old JTalk name; keep it, the token's audience must match it exactly), signing algorithm **RS256**.
2. **Applications > Create Application > Single Page Application** for the Angular app; add its URLs (`http://localhost:4200` and the deployed one) to
   Allowed Callback URLs, Allowed Logout URLs and Allowed Web Origins.
3. **Actions > Library > Build Custom > Login / Post Login**, add the Action below to the Login flow. It gives each user one stable UUID and puts it
   in the access token:

   ```js
   exports.onExecutePostLogin = async (event, api) => {
     // jtalk_id is intentional: existing users' UUIDs live under this key — do not rename it.
     let id = event.user.app_metadata.jtalk_id;
     if (!id) {
       id = require('crypto').randomUUID();
       api.user.setAppMetadata('jtalk_id', id);
     }
     api.accessToken.setCustomClaim('https://sadafm.app/user_id', id);
   };
   ```

4. Set `AUTH0_DOMAIN` and `AUTH0_AUDIENCE` (Render asks for both). The live communication service needs the same two settings and the same claim to
   accept the same tokens.

A new user's first call is `POST /api/v1/users/me`, which creates their profile; until then `GET /api/v1/users/me` is a 404, which is the frontend's
cue to show "create your profile".

## Built-in first

Everything the framework provides is used as is: Micronaut Data (declarative JDBC repositories, `@DateCreated`/`@DateUpdated`, derived queries,
DTO projections), Security JWT, Validation, Problem JSON, Flyway, `@ConfigurationProperties`, `@TransactionalEventListener`, `@Mapper`, health
endpoints. The custom code that remains has no built-in equivalent:

- **Pipelined profile reads and the "never overwrite a newer profile" write** (`UserRedisRepository`): Micronaut Cache does one `GET` per key and
  cannot refuse an older value, so a full room would cost one round trip per participant.
- **The follow sorted sets** (`SocialGraphRedisRepository`) and the **pub/sub announcement**: Micronaut has no abstraction over either.
- **`@CurrentUser`**: Micronaut binds the `Principal` itself, whose name is a string; every endpoint needs it as a `UUID`, so one binder converts it instead of each of the 14 endpoints doing it.
- **`Violations`**: Micronaut Data has no exception type for a unique-constraint violation, so two simultaneous sign-ups still end in a 409.

## Known limits

- **The Auth0 tenant is not part of this repository.** Until the API, the application and the Action above exist, no token validates. There is no
  "security off" mode: to call the API locally, log in through the Angular app (`http://localhost:4200` is an allowed origin).
- **A very large follower list is rebuilt in full** (in chunks) when its Redis set is missing, and costs memory in proportion. Following is capped,
  followers are not.
- **A follow made while that user's set is being rebuilt can be missing from it** until the set expires (6 h) or any block drops it.
- **A Redis failure after a database commit is only logged**: the cached profile can stay stale until it expires (24 h). Follow sets are dropped instead.
- **Search is by prefix** (username or display name), not fuzzy; it compares bytes, so letters with accents or other cases only match when typed the same way (display names are compared lowercased).
- Several instances have not been exercised; nothing here is instance-local.

### Daily Rooms discovery

The owner can include `dailyDiscovery` by setting `utcOffsetMinutes` (minutes east of UTC, −840 to 840) on the existing `GET`, `POST` or `PATCH /api/v1/users/me` request. The private, non-cacheable response includes the local date, rotated learning language, daily kind and language-specific prompt, expression and activity cards. Cards describe an editable room-form prefill, not a room-creation command. The public profile never exposes this bundle.

Edit the curated EN/FR/ES/AR content in `src/main/resources/discovery/rooms.json` and keep stable IDs. Expression meanings currently support EN/FR/AR with English fallback. The bundled catalogue is read once at process start; selection uses profile data already loaded for the response and makes no additional database, Redis or Live Service calls. Publishing catalogue changes is a normal service release; scheduling and editorial UI are out of scope.
