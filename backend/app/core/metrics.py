"""
Domain-level Prometheus metrics for ShardDrive.

prometheus_fastapi_instrumentator covers HTTP-level metrics (latency, status codes).
This module adds business-level metrics that answer questions like:
  "How many uploads completed in the last 5 minutes?"
  "Which storage node is throwing errors?"
  "How much quota is being consumed?"

Usage (call .inc() / .observe() / .set() at the callsite):
    from app.core.metrics import UPLOADS_COMPLETED, BYTES_STORED
    UPLOADS_COMPLETED.inc()
    BYTES_STORED.inc(total_size)
"""
from prometheus_client import Counter, Histogram, Gauge

UPLOADS_INITIATED = Counter(
    "sharddrive_uploads_initiated_total",
    "Upload sessions initiated",
    ["outcome"],  # "ok" | "quota_exceeded" | "validation_error"
)

UPLOADS_COMPLETED = Counter(
    "sharddrive_uploads_completed_total",
    "Upload sessions successfully completed",
)

BYTES_STORED = Counter(
    "sharddrive_bytes_stored_total",
    "Total bytes committed to storage",
)

CHUNKS_STORED = Counter(
    "sharddrive_chunks_stored_total",
    "Chunks successfully stored and replicated",
)

ACTIVE_UPLOADS = Gauge(
    "sharddrive_active_uploads",
    "Upload sessions currently in-progress",
)

STORAGE_NODE_ERRORS = Counter(
    "sharddrive_storage_node_errors_total",
    "Errors communicating with a storage node",
    ["node", "operation"],  # operation: "store" | "retrieve" | "verify"
)

REPLICATION_DURATION = Histogram(
    "sharddrive_chunk_replication_seconds",
    "Wall-clock time to replicate one chunk to all target nodes",
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

AUTH_FAILURES = Counter(
    "sharddrive_auth_failures_total",
    "Authentication and authorisation failures",
    ["reason"],  # "invalid_credentials" | "token_reuse" | "invalid_token" | "expired"
)

FILE_DELETES = Counter(
    "sharddrive_file_deletes_total",
    "Files soft-deleted",
)

QUOTA_RESERVED_BYTES = Gauge(
    "sharddrive_quota_reserved_bytes",
    "Bytes currently reserved (in-flight uploads) across all users",
)
