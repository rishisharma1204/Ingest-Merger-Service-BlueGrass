# Bluegrass Ingest-Merger-Service

A Spring Boot 3 (Java 21) + JDBC + H2 service for ingesting member snapshots and claims, deduplicating events, closing care gaps, suppressing non-callable members, and serving tenant-scoped worklists.

## Live Deployment

**Live URL:** https://ingest-merger-service-bluegrass.onrender.com

| Endpoint | Description |
|---|---|
| `/healthz` | Health check |
| `/readyz` | Readiness check |
| `/metrics` | Service metrics |

## How to Run It

### 1. Live Service (Render)

> **Note:** Cold starts on the Render free tier can take up to approximately 60 seconds. Seed fixture data before querying worklists.

Set the service URL:

```bash
URL="https://ingest-merger-service-bluegrass.onrender.com"
```

**Check service health:**

```bash
curl -sS \
  -H "X-Tenant-Id: bluegrass_commons" \
  "$URL/healthz"
```

**Seed fixture data:**

```bash
curl -sS -X POST \
  -H "X-Tenant-Id: bluegrass_commons" \
  "$URL/v1/ingest/fixtures"
```

**Fetch members:**

```bash
curl -sS \
  -H "X-Tenant-Id: bluegrass_commons" \
  "$URL/v1/members?limit=5"
```

**Fetch a care manager's worklist:**

```bash
curl -sS \
  -H "X-Tenant-Id: bluegrass_commons" \
  "$URL/v1/worklist?care_manager=Ito%20M."
```

**Check ingestion status:**

```bash
curl -sS \
  -H "X-Tenant-Id: bluegrass_commons" \
  "$URL/v1/admin/status"
```

### 2. Local Build & Run

**Prerequisites:**
- Java 21
- Maven
- Docker (optional)

**Build the application:**

```bash
mvn -B package -DskipTests
```

**Run the generated JAR:**

```bash
java -jar target/bluegrass-ingest-0.1.0.jar
```

**Alternatively, run using Docker:**

```bash
docker build -t bluegrass-ingest .
docker run -p 8080:8080 bluegrass-ingest
```

## Assumptions

- **Multi-tenancy via header:** Every `/v1/*` request must supply the `X-Tenant-Id` header (for example, `bluegrass_commons`). Missing or blank headers return `400 Bad Request`.

- **Ephemeral persistence:** H2 runs against `jdbc:h2:file:/tmp/bluegrass`. Container restarts or redeployments reset the database until fixtures or ingest payloads are replayed.

- **Snapshot and claim ordering:** Member ingestion carries a `snapshot_date`, defaulting to `2026-12-23` when omitted. Claims containing `note: "closes_gap"` move matching gap codes from `open_gaps_json` to `closed_gaps_json` and recompute `priority_score`.

- **Compiler metadata:** Maven builds must keep `-parameters` enabled in `maven-compiler-plugin` so Spring MVC 6.2 can resolve controller parameter names without reflection failures.

## Data Issues Found & How They Were Handled

| Data Issue | Handling |
|---|---|
| **Duplicate / replayed batches** | Tracked `(tenant_id, source_type, event_key, payload_hash)` in `seen_events`. Re-running fixture pages reports duplicates with `applied: 0`. Verified across 112 members and 8 claims. |
| **Missing member IDs** | Rejected rows with blank `mbr_id` and recorded `MISSING_MBR_ID` in `dead_letters`. |
| **Ambiguous opt-out values** | Normalized `outreach_opt_out` using a fail-closed rule. Logged `AMBIGUOUS_OPT_OUT_FAIL_CLOSED` to `dead_letters` when validity was unclear. |
| **Re-opened / stale gaps on re-ingest** | Loaded previously closed gaps from `golden_members` before merging `open_gaps`, preventing replayed snapshots from resurrecting closed gaps. Four gaps were closed during the fixture claim run. |
| **Non-callable members in worklists** | Filtered `LOWER(enrollment_status) <> 'deceased'` and `opt_out = 0` in `Store.worklist(...)`. Verified results: 112 total members, 98 callable, and 14 suppressed. |

## What Was Cut

The following features were deferred or excluded to fit the deployment constraints and assessment scope.

- **External managed database & durable volume:** Deferred PostgreSQL and persistent disk provisioning in favor of embedded H2 on `/tmp` to fit free-tier deployment constraints.

- **Authentication / RBAC layer:** Kept tenant scoping at the `X-Tenant-Id` header level rather than adding OAuth/JWT authentication or role-based access controls.

- **Full automated test suite in CI/Docker builds:** Packaged using `-DskipTests` during container builds to keep deployment times short.

- **Rich UI / dashboard:** Exposed REST JSON endpoints and `/metrics` text output instead of building a separate frontend.
