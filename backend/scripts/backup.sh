#!/usr/bin/env bash
# Full backup script for ShardDrive: PostgreSQL + storage-node chunk volumes.
#
# Usage:
#   ./scripts/backup.sh                      # backup to ./backups/
#   BACKUP_DIR=/mnt/nfs/backups ./scripts/backup.sh
#   RETENTION_DAYS=14 ./scripts/backup.sh
#
# Environment variables:
#   BACKUP_DIR            — destination directory  (default: ./backups)
#   RETENTION_DAYS        — delete backups older than N days (default: 7)
#   POSTGRES_HOST         — (default: localhost)
#   POSTGRES_PORT         — (default: 5432)
#   POSTGRES_USER         — (default: sharddrive)
#   POSTGRES_DB           — (default: sharddrive)
#   PGPASSWORD            — set this to avoid interactive password prompt
#   STORAGE_NODE_DIRS     — colon-separated list of storage node data directories
#                           (default: ./data/node1:./data/node2:./data/node3)
#   SKIP_STORAGE_BACKUP   — set to "1" to skip storage node backup (e.g. in CI)
#
set -euo pipefail

BACKUP_DIR="${BACKUP_DIR:-./backups}"
RETENTION_DAYS="${RETENTION_DAYS:-7}"
POSTGRES_HOST="${POSTGRES_HOST:-localhost}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_USER="${POSTGRES_USER:-sharddrive}"
POSTGRES_DB="${POSTGRES_DB:-sharddrive}"
STORAGE_NODE_DIRS="${STORAGE_NODE_DIRS:-./data/node1:./data/node2:./data/node3}"
SKIP_STORAGE_BACKUP="${SKIP_STORAGE_BACKUP:-0}"

TIMESTAMP=$(date +"%Y%m%dT%H%M%SZ")
mkdir -p "${BACKUP_DIR}"

# ── PostgreSQL dump ──────────────────────────────────────────────────────────
FILENAME="${POSTGRES_DB}_${TIMESTAMP}.dump"
DEST="${BACKUP_DIR}/${FILENAME}"

echo "[backup] Starting pg_dump → ${DEST}"
pg_dump \
    --host="${POSTGRES_HOST}" \
    --port="${POSTGRES_PORT}" \
    --username="${POSTGRES_USER}" \
    --format=custom \
    --compress=9 \
    --no-password \
    "${POSTGRES_DB}" \
    > "${DEST}"

echo "[backup] Dump complete: $(du -sh "${DEST}" | cut -f1)"

# ── Storage-node chunk volumes ───────────────────────────────────────────────
# Chunk data must be backed up together with the database so that the
# content_hash → physical bytes mapping stays consistent.  A database restore
# without the matching chunk data produces unresolvable 404s on download.
if [ "${SKIP_STORAGE_BACKUP}" != "1" ]; then
    IFS=':' read -ra NODE_DIRS <<< "${STORAGE_NODE_DIRS}"
    NODE_INDEX=0
    for NODE_DIR in "${NODE_DIRS[@]}"; do
        NODE_INDEX=$((NODE_INDEX + 1))
        if [ ! -d "${NODE_DIR}" ]; then
            echo "[backup] WARNING: storage node directory not found, skipping: ${NODE_DIR}"
            continue
        fi
        NODE_ARCHIVE="${BACKUP_DIR}/storage_node${NODE_INDEX}_${TIMESTAMP}.tar.gz"
        echo "[backup] Archiving storage node ${NODE_INDEX}: ${NODE_DIR} → ${NODE_ARCHIVE}"
        tar -czf "${NODE_ARCHIVE}" -C "$(dirname "${NODE_DIR}")" "$(basename "${NODE_DIR}")"
        echo "[backup] Node ${NODE_INDEX} archive: $(du -sh "${NODE_ARCHIVE}" | cut -f1)"
    done
else
    echo "[backup] Skipping storage node backup (SKIP_STORAGE_BACKUP=1)"
fi

# ── Retention: rotate old backups ───────────────────────────────────────────
if [ "${RETENTION_DAYS}" -gt 0 ]; then
    DELETED=$(find "${BACKUP_DIR}" \( -name "*.dump" -o -name "storage_node*.tar.gz" \) \
        -mtime +"${RETENTION_DAYS}" -print -delete | wc -l)
    echo "[backup] Deleted ${DELETED} file(s) older than ${RETENTION_DAYS} days"
fi

echo "[backup] Done"
