# ShardDrive (`shard_drive`)

**ShardDrive** is a distributed, chunked file storage and synchronization platform engineered with content-addressable storage, synchronous + asynchronous replication, file versioning, content deduplication, transactional outbox messaging, end-to-end observability, and a Vue 3 TypeScript web client.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Technology Stack & Design Rationale](#technology-stack--design-rationale)
  - [1. API & Backend Runtime](#1-api--backend-runtime)
  - [2. Database, Migrations & Concurrency Control](#2-database-migrations--concurrency-control)
  - [3. Caching & Rate Limiting](#3-caching--rate-limiting)
  - [4. Distributed Chunk Storage Nodes](#4-distributed-chunk-storage-nodes)
  - [5. Event Streaming & Transactional Outbox](#5-event-streaming--transactional-outbox)
  - [6. Background Workers & Self-Healing](#6-background-workers--self-healing)
  - [7. Frontend SPA](#7-frontend-spa)
  - [8. Security Architecture](#8-security-architecture)
  - [9. Reverse Proxy & Containerization](#9-reverse-proxy--containerization)
  - [10. Observability & Alerting](#10-observability--alerting)
  - [11. Testing & CI/CD](#11-testing--cicd)
- [Key Engineering Flows (Interview Walkthrough)](#key-engineering-flows-interview-walkthrough)
- [Service Port Map](#service-port-map)
- [Quick Start](#quick-start)
- [Repository Structure](#repository-structure)

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Vue 3 SPA / API Client"] -->|HTTP| Nginx["Nginx Reverse Proxy :8080"]
    Nginx -->|/api/*| API["FastAPI Control Plane :8000"]
    Nginx -->|/| FE["Frontend Container :5173"]

    API -->|"Metadata, Quotas, Outbox"| PG["PostgreSQL 16 :5432"]
    API -->|"Atomic Lua Rate Limit"| Redis["Redis 7 :6379"]
    API -->|"PUT/GET/DELETE 5MB SHA-256 Chunks"| Nodes["Storage Nodes 1–3 :8001–8003"]

    Outbox["Outbox Worker"] -->|"Poll FOR UPDATE SKIP LOCKED"| PG
    Outbox -->|"Idempotent Produce"| Kafka["Apache Kafka :9092"]
    Kafka -->|"chunk-replication"| Rep["Replication Worker"]
    Kafka -.->|"Exhausted Retries"| DLQ["chunk-replication-dlq"]
    Rep -->|"Verify & Repair Replicas"| Nodes

    Health["Health & GC Worker"] -->|"60s Probe, Recovery, GC, Audit"| Nodes
    Health -->|"Expire Uploads / RefCount GC"| PG

    API -->|OTLP gRPC :4317| Jaeger["Jaeger :16686"]
    Prom["Prometheus :9090"] -->|"Scrape /metrics"| API
    Prom -->|Scrape| Nodes
    Prom -->|Exporters| PG
    Prom -->|Exporters| Redis
    Prom -->|Alert Rules| AM["Alertmanager :9093"]
    Grafana["Grafana :3000"] -->|Query| Prom
```

ShardDrive separates the **control plane** (FastAPI + PostgreSQL + Redis), the **data plane** (stateless HTTP storage nodes holding content-addressed chunks), and **asynchronous reliability workers** (Outbox Publisher, Kafka Replication Consumer, and Health/GC Worker).

---

## Technology Stack & Design Rationale

### 1. API & Backend Runtime

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Python** | `3.12` | Core backend and worker runtime (`python:3.12-slim`). |
| **FastAPI** | `0.115.5` | High-performance async REST API for authentication, chunked upload orchestration, file versioning, and streaming downloads. Also powers each lightweight Storage Node server. |
| **Uvicorn** | `0.32.1` | ASGI server running the FastAPI API (`app.main:app`) and each storage node (`node_server:app`). |
| **Pydantic / pydantic-settings** | `2.10.3` / `2.6.1` | Strict request/response schema validation and typed environment configuration (`backend/app/core/config.py`), including fail-fast startup guards when `ENVIRONMENT=production` lacks `SECRET_KEY` or `STORAGE_NODE_SECRET`. |
| **httpx** | `0.28.1` | Shared async HTTP client (`AsyncClient`) with connection pooling (`max_connections=50`, `max_keepalive_connections=20`) used by the API and workers to transfer and verify chunks across storage nodes without per-request TCP handshakes. |
| **python-multipart** | `0.0.20` | Parses multipart form-data chunk uploads (`PUT /api/v1/uploads/{upload_id}/chunks/{chunk_index}`). |

---

### 2. Database, Migrations & Concurrency Control

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **PostgreSQL** | `16` (`postgres:16-alpine`) | System of record for users, sessions, files, file versions, chunks, deduplication reference counts (`chunk_ref_counts`), upload manifests (`JSONB`), and transactional `outbox_events`. |
| **SQLAlchemy (Async)** | `2.0.36` | Async ORM and query builder configured with pooled connections (`DB_POOL_SIZE=10`, `DB_MAX_OVERFLOW=20`, statement timeout `30s`). |
| **asyncpg** | `0.30.0` | High-throughput asynchronous PostgreSQL driver. |
| **Alembic** | `1.14.0` | Versioned schema migrations (`backend/alembic/versions/`). Executed by a dedicated `migrate` container (`alembic upgrade head`) before the API or workers start; `create_all()` is intentionally never called in application startup. |

**Concurrency patterns used in PostgreSQL:**
- **Pessimistic locking (`SELECT ... FOR UPDATE`)**: Prevents race conditions during quota reservation (`initiate_upload`), concurrent chunk manifest updates (`upload_chunk`), consistent-order upload completion (`complete_upload`), and atomic refresh-token rotation (`refresh_tokens`).
- **Non-blocking worker queues (`FOR UPDATE SKIP LOCKED`)**: Used by the Outbox Publisher, stale upload expiration, and garbage collection so concurrent worker instances never block or double-process rows.
- **Optimistic locking**: `File.version` integer column tracks file version progression.
- **PostgreSQL `ON CONFLICT DO UPDATE`**: Atomically increments `chunk_ref_counts.ref_count` and clears `gc_eligible_at` on chunk deduplication.

---

### 3. Caching & Rate Limiting

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Redis** | `7` (`redis:7-alpine`) | In-memory store powering distributed API rate limiting and readiness checks (`/health/ready`). |
| **redis[asyncio]** | `5.2.1` | Async Redis client executing an atomic **Lua script** (`INCR` + conditional `EXPIRE` in a single round trip) to enforce `60 req/min` per real client IP without race conditions. |

> **Resilience choice:** `check_rate_limit` (`backend/app/core/rate_limit.py`) fails open with a warning log if Redis is temporarily unavailable so rate limiting does not become a single point of failure for all API traffic.

---

### 4. Distributed Chunk Storage Nodes

| Component | Role in ShardDrive |
|---|---|
| **Storage Nodes (`storage-node-1..3`)** | Three standalone FastAPI containers (`backend/app/storage/node_server.py`) listening on internal port `8001` (mapped to host ports `8001`, `8002`, `8003`), each backed by a persistent volume (`storage-node-*-data`). |
| **Content-Addressable Storage (SHA-256)** | Uploaded files are split into `5 MB` chunks (`CHUNK_SIZE_BYTES`, `10 MB` hard cap). Each chunk is addressed by its 64-character SHA-256 hex digest and stored under `<STORAGE_DIR>/<hash[:2]>/<hash>`. |
| **Deterministic Node Placement** | `select_nodes_for_chunk` maps `int(chunk_hash[:8], 16) % len(nodes)` across the node ring for `REPLICATION_FACTOR = 2` replicas per chunk. |
| **Write Verification & Atomic Disk I/O** | Nodes recompute SHA-256 on `PUT /chunks/{hash}`, write to a temporary file (`tempfile.mkstemp`) in the target directory, and commit via `os.replace` to prevent partial/corrupted files on crash. The API also reads back and verifies hashes after write (`verify_chunk_on_node`) and on download (`retrieve_chunk_from_node`). |

---

### 5. Event Streaming & Transactional Outbox

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Apache Kafka** | `confluentinc/cp-kafka:7.7.1` | Event backbone decoupling upload/file state commits from background chunk replication (`chunk-replication`), file completion (`file-completed`), and dead-letter handling (`chunk-replication-dlq`). |
| **Apache ZooKeeper** | `confluentinc/cp-zookeeper:7.7.1` | Cluster coordination for the Kafka broker. |
| **aiokafka** | `0.11.0` | Async Kafka producer (`enable_idempotence=True`) and consumer (`enable_auto_commit=False` for at-least-once processing). |
| **Transactional Outbox Pattern** | Custom (`backend/app/services/outbox.py`) | Events are written to `outbox_events` inside the **same PostgreSQL transaction** as chunk/file mutations. This eliminates dual-write inconsistency between PostgreSQL and Kafka. |

---

### 6. Background Workers & Self-Healing

All background workers run as **isolated processes/containers** via `python -m app.worker_main <mode>` (`backend/app/worker_main.py`), separate from the API process so they can scale and restart independently:

- **`outbox-worker` (`backend/app/workers/outbox_publisher.py`)**: Polls `outbox_events` every `2s` (batch size `100`, `SKIP LOCKED`), publishes to Kafka with an idempotency key, and sets `published_at`.
- **`replication-worker` (`backend/app/workers/replication_worker.py`)**: Consumes `chunk-replication`, verifies whether target nodes already hold the chunk (idempotency check), replicates missing copies with up to `3` exponential-backoff retries, and routes unrecoverable events to `chunk-replication-dlq`.
- **`health-worker` (`backend/app/workers/health_worker.py`)**: Runs a `60s` maintenance loop performing four jobs:
  1. **Node health probing & auto-recovery**: Pings `/health` on every storage node; if a node is down, copies affected chunks from surviving replicas onto healthy spare nodes, verifies the new write, and updates `Chunk.storage_nodes`.
  2. **Stale upload expiration**: Releases `storage_quota_reserved_bytes` for abandoned uploads past `UPLOAD_EXPIRY_HOURS` (`24h`).
  3. **Garbage collection (`gc_orphaned_chunks`)**: Deletes physical chunk bytes from storage nodes when `ChunkRefCount.ref_count == 0` and `GC_GRACE_HOURS` (`24h`) have elapsed, re-checking `ref_count` under `FOR UPDATE SKIP LOCKED` to avoid racing with concurrent deduplicated uploads.
  4. **Placement audits**: Every 10 cycles, spot-checks random chunks on disk and removes stale node entries so missing replicas are repaired.

---

### 7. Frontend SPA

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Vue 3** | `3.4.21` | Reactive Single-Page Application (`frontend/src/views/FilesView.vue`, `LoginView.vue`) using Composition API. |
| **TypeScript** | `5.4.2` | Type-safe API contracts (`FileRecord`, `UploadInitResponse`, `User`) checked with `vue-tsc`. |
| **Vite** | `5.2.0` | Fast development server (`npm run dev`) and production bundler (`npm run build`). |
| **Pinia** | `2.1.7` | State management (`frontend/src/stores/auth.ts`) persisting JWT state and hydrating user context. |
| **Vue Router** | `4.3.0` | Client-side navigation supported in production by Nginx `try_files $uri $uri/ /index.html`. |
| **Axios** | `1.6.8` | HTTP client (`frontend/src/api/client.ts`, `files.ts`) handling client-side `5 MB` file slicing (`Blob`), multipart chunk uploads, blob streaming downloads, and `401` session expiration redirects. |

---

### 8. Security Architecture

| Mechanism | Implementation Details |
|---|---|
| **JWT Access & Refresh Tokens (`python-jose[cryptography]` `3.3.0`)** | HS256-signed access tokens (`30 min` TTL) and refresh tokens (`7 day` TTL), each tagged with a unique `jti` persisted in `user_sessions`. |
| **Refresh-Token Rotation & Reuse Detection** | `/refresh` locks the session row (`FOR UPDATE`), revokes the old JTI, and issues a new token pair. If a previously revoked JTI is replayed, ShardDrive treats it as token theft and **revokes all active sessions** for that user (`TokenReuseError`). |
| **Bcrypt Password Hashing (`passlib` `1.7.4` / `bcrypt` `3.2.2`)** | Salted bcrypt hashing; login always executes `verify_password` (even for unknown emails) to prevent timing-based account enumeration. |
| **Custom Security Middleware (`backend/app/core/middleware.py`)** | Layered ASGI middleware (outermost → innermost): `MaxBodySizeMiddleware` (`12 MB` cap checked on `Content-Length` before buffering) → `TrustedProxyMiddleware` (extracts `X-Forwarded-For` only from `TRUSTED_PROXIES` CIDRs) → `RequestIDMiddleware` (`X-Request-ID` correlation) → `SecurityHeadersMiddleware` (`nosniff`, `X-Frame-Options: DENY`, HSTS, `Content-Security-Policy: default-src 'none'`, `Permissions-Policy`) → `CORSMiddleware`. |
| **SSRF Protection (`backend/app/core/ssrf.py`)** | `validate_storage_url` enforces that every outbound storage-node URL matches the origin (`scheme://host:port`) in `settings.STORAGE_NODES`. |
| **Path Traversal & Node Auth (`node_server.py`)** | Storage nodes validate `chunk_hash` against `^[0-9a-f]{64}$`, verify resolved paths stay inside `STORAGE_DIR`, and require `X-Node-Secret`. |

---

### 9. Reverse Proxy & Containerization

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Nginx** | `1.27-alpine` | Two roles: (1) Edge reverse proxy (`nginx/nginx.conf`, port `8080`) applying `limit_req` (`60 req/min`, `burst=20`), `client_max_body_size 100m`, security headers, and restricting `/metrics` to RFC-1918 / localhost ranges; (2) Production static asset server inside `frontend/Containerfile` with gzip and immutable caching for hashed assets. |
| **Podman & Podman Compose** | `compose.yml` / `compose.prod.yml` | Container orchestration using multi-stage `Containerfile`s (`python:3.12-slim` running as non-root user `sharddrive` UID `1001`; `node:20-alpine` → `nginx:1.27-alpine`), CPU/memory limits, service healthchecks, and a production overlay (`compose.prod.yml`) running `2` API replicas and enforcing mandatory secrets. |

---

### 10. Observability & Alerting

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **Prometheus** | `v3.0.1` | Scrapes FastAPI (`/metrics`), all 3 storage nodes, `postgres-exporter` (`v0.15.0`), and `redis_exporter` (`v1.66.0`) every `15s`. |
| **prometheus-fastapi-instrumentator + Custom Metrics** | `7.0.0` | Tracks HTTP latency/status codes plus domain metrics (`sharddrive_uploads_initiated_total`, `sharddrive_uploads_completed_total`, `sharddrive_bytes_stored_total`, `sharddrive_chunks_stored_total`, `sharddrive_chunk_replication_seconds`, `sharddrive_storage_node_errors_total`, `sharddrive_auth_failures_total`). |
| **Grafana** | `11.3.2` | Auto-provisioned Prometheus datasource and `sharddrive.json` dashboard (`monitoring/grafana/provisioning/`). |
| **Alertmanager** | `v0.27.0` | Evaluates `monitoring/prometheus/alerts.yml` (5xx rate > 5%, P99 latency > 2s, storage node errors, slow replication, `TokenReuseDetected` security alerts, Redis down, Kafka consumer lag) with severity routing and inhibition rules. |
| **OpenTelemetry + Jaeger** | `1.29.0` / `1.63.0` | Traces FastAPI requests and exports spans over OTLP gRPC (`jaeger:4317`) to Jaeger UI (`:16686`). |
| **structlog** | `24.4.0` | Emits JSON logs across stdlib and app loggers enriched with `service`, `environment`, `trace_id`, and `span_id` for log-to-trace correlation. |

---

### 11. Testing & CI/CD

| Technology | Version | Role in ShardDrive |
|---|---|---|
| **pytest / pytest-asyncio / pytest-cov** | `8.3.4` / `0.24.0` / `6.0.0` | Async unit and integration tests (`backend/tests/unit`, `backend/tests/integration`) with markers (`requires_real_infra`, `requires_kafka`). |
| **Faker & factory-boy** | `33.1.0` / `3.3.1` | Test data generation for users, files, and upload scenarios. |
| **GitHub Actions** | `.github/workflows/ci.yml` | Runs on pushes to `main`/`develop` and PRs to `main`: spins up `postgres:16-alpine` and `redis:7-alpine`, executes `alembic upgrade head`, runs unit tests and non-Kafka integration tests, and uploads coverage to Codecov. |

---

## Key Engineering Flows (Interview Walkthrough)

1. **Chunked Upload & Atomic Quota Reservation**
   - `POST /api/v1/uploads/initiate`: Validates chunk math (`ceil(total_size / 5MB)`), caps concurrent active uploads per user (`5`), locks the `User` row (`FOR UPDATE`), verifies `storage_quota_bytes - storage_used_bytes - storage_quota_reserved_bytes`, and reserves quota atomically.
   - `PUT /api/v1/uploads/{id}/chunks/{index}`: Locks the `Upload` row (`FOR UPDATE`), hashes the chunk (`SHA-256`), skips duplicate chunk uploads idempotently, selects target nodes deterministically, writes & verifies `REPLICATION_FACTOR = 2` replicas concurrently, updates `chunk_manifest` (`JSONB`), and inserts a `chunk-replication` outbox event in the same transaction.
   - `POST /api/v1/uploads/{id}/complete`: Verifies all chunks exist, computes a deterministic manifest hash (`SHA-256` of concatenated ordered chunk hashes), creates `File`, `FileVersion`, and `Chunk` rows, converts reserved quota into `storage_used_bytes`, increments `chunk_ref_counts` once per unique hash, and emits a `file-completed` outbox event—all atomically.

2. **Streaming Download with Self-Healing Fallback**
   - `GET /api/v1/files/{id}/download`: Streams chunks sequentially via FastAPI `StreamingResponse` without buffering the whole file in API memory. For each chunk, `retrieve_chunk` tries replica nodes in order and verifies `SHA-256` on retrieval to catch silent disk corruption.

3. **Content Deduplication & Safe Garbage Collection**
   - `chunk_ref_counts` maintains one row per unique `content_hash`. When files are deleted and `ref_count` drops to `0`, `gc_eligible_at` is timestamped. After a `24h` grace period, `health-worker` deletes physical bytes from storage nodes only if `ref_count` is still `0` under `FOR UPDATE SKIP LOCKED`, and only deletes the DB row once every node deletion succeeds.

---

## Service Port Map

| Service | Host Port | Description |
|---|---|---|
| `frontend` | `5173` | Vue 3 SPA (Nginx serving built bundle + `/api` proxy) |
| `api` | `8000` | FastAPI control plane (`/health`, `/health/ready`, `/metrics`) |
| `nginx` | `8080` | Edge reverse proxy with rate limiting & `/metrics` IP restriction |
| `storage-node-1..3` | `8001`–`8003` | Content-addressable chunk storage nodes |
| `postgres` | `5432` | PostgreSQL 16 metadata store |
| `redis` | `6379` | Redis 7 rate-limiter store |
| `kafka` | `9092` | Apache Kafka event broker |
| `prometheus` | `9090` | Prometheus metrics & alert evaluation |
| `alertmanager` | `9093` | Alert routing & notifications |
| `grafana` | `3000` | Monitoring dashboards (`admin` / `admin` in dev) |
| `jaeger` | `16686` / `4317` | Distributed tracing UI (`16686`) & OTLP gRPC receiver (`4317`) |

---

## Quick Start

```powershell
# 1. Copy environment variables (if configuring custom secrets)
Copy-Item .env.example .env

# 2. Start all services with Podman Compose (builds images & runs Alembic migrations)
podman-compose -f compose.yml up -d --build

# 3. Production overlay (2 API replicas, requires SECRET_KEY, STORAGE_NODE_SECRET, POSTGRES_PASSWORD, GF_SECURITY_ADMIN_PASSWORD)
podman-compose -f compose.yml -f compose.prod.yml up -d
```

- **Web App (Vue SPA):** `http://localhost:5173` (or via edge Nginx at `http://localhost:8080`)
- **API Readiness Check:** `http://localhost:8000/health/ready`
- **Grafana:** `http://localhost:3000` | **Prometheus:** `http://localhost:9090` | **Jaeger:** `http://localhost:16686`

### Running Backend Tests

```bash
cd backend
pip install -r requirements-dev.txt
pytest tests/unit -v --override-ini="addopts=-v"
pytest tests/integration -v --override-ini="addopts=-v" -m "not requires_kafka"
```

---

## Repository Structure

```text
shard_drive/
├── .github/workflows/ci.yml       # GitHub Actions CI (Postgres + Redis + Alembic + pytest)
├── backend/
│   ├── alembic/                   # Alembic migration environment & versions (001–003)
│   ├── app/
│   │   ├── api/v1/endpoints/      # auth, uploads, files FastAPI routers
│   │   ├── core/                  # config, security, middleware, rate_limit, ssrf, telemetry, metrics
│   │   ├── db/                    # async SQLAlchemy session, Redis client
│   │   ├── models/                # User, UserSession, File, FileVersion, Chunk, ChunkRefCount, Upload, OutboxEvent
│   │   ├── schemas/               # Pydantic v2 request/response schemas
│   │   ├── services/              # auth, upload, file, storage, outbox business logic
│   │   ├── storage/node_server.py # Standalone content-addressable storage node app
│   │   └── workers/               # outbox_publisher, replication_worker, health_worker
│   ├── tests/                     # Unit and integration tests
│   └── Containerfile              # Multi-stage Python 3.12 non-root runtime image
├── frontend/
│   ├── src/                       # Vue 3 + TypeScript + Pinia + Vue Router + Axios
│   └── Containerfile              # Multi-stage Node 20 build -> Nginx 1.27 SPA image
├── monitoring/
│   ├── alertmanager/              # Alertmanager routing & email receivers
│   ├── grafana/                   # Provisioned Prometheus datasource & ShardDrive dashboard
│   └── prometheus/                # Scrape configs & alert rules
├── nginx/nginx.conf               # Edge reverse proxy configuration
├── compose.yml                    # Full local stack (Podman Compose)
├── compose.prod.yml               # Production overlay
└── README.md
```
