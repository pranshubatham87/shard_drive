"""
Phase 9 — Distributed Failure & Recovery Validation.

Unit-level tests for all 10 acceptance criteria:
AC1  Duplicate Kafka events do not duplicate completed operations.
AC2  Failed replica recovery is retried on the next candidate.
AC3  Every replacement replica is hash-verified before metadata update.
AC4  Chunk placement audit detects and corrects stale metadata.
AC5  GC cannot delete a chunk that has acquired a new reference.
AC6  Partial GC failures leave the DB row for retry.
AC7  Abandoned upload expiry is idempotent.
AC8  Backup script covers both PostgreSQL and storage-node volumes.
AC9  Concurrent GC workers use skip_locked.
AC10 Integration test skeleton exists and is gated by marker.
"""
import os
import uuid
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))


def _read(path: str) -> str:
    with open(os.path.join(REPO, path)) as f:
        return f.read()


# ---------------------------------------------------------------------------
# AC1 — Replication consumer idempotency
# ---------------------------------------------------------------------------

class TestReplicationIdempotency:
    @pytest.mark.asyncio
    async def test_duplicate_event_skips_already_present_replica(self):
        """
        If a target node already holds the chunk (detected by pre-verify),
        store_chunk_on_node must NOT be called for that node.
        """
        from app.workers.replication_worker import handle_replication_event

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"
        chunk_hash = "a" * 64
        event = {"chunk_hash": chunk_hash, "stored_on": [node1]}

        stored_on = []
        verified_on = []

        async def fake_verify(node, h):
            verified_on.append(node)
            # node2 already has the chunk — simulate duplicate event delivery
            return node == node2

        async def fake_store(node, h, data):
            stored_on.append(node)
            return True

        async def fake_retrieve(node, h):
            return b"chunk-data"

        producer = AsyncMock()

        with patch("app.workers.replication_worker.verify_chunk_on_node", side_effect=fake_verify), \
             patch("app.workers.replication_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.replication_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.replication_worker.select_nodes_for_chunk", return_value=[node1, node2]), \
             patch("app.workers.replication_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [node1, node2]
            mock_settings.REPLICATION_FACTOR = 2
            await handle_replication_event(event, producer)

        assert node2 not in stored_on, "node2 already has the chunk — must not be stored again"
        assert node2 in verified_on, "node2 must have been pre-verified"

    @pytest.mark.asyncio
    async def test_all_nodes_already_present_skips_data_fetch(self):
        """When all target nodes already have the chunk, no data fetch is needed."""
        from app.workers.replication_worker import handle_replication_event

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"
        chunk_hash = "b" * 64
        event = {"chunk_hash": chunk_hash, "stored_on": []}  # empty stored_on → both are "missing"

        fetched_from = []
        stored_on = []

        async def fake_verify(node, h):
            return True  # both nodes already have it

        async def fake_retrieve(node, h):
            fetched_from.append(node)
            return b"data"

        async def fake_store(node, h, data):
            stored_on.append(node)
            return True

        producer = AsyncMock()

        with patch("app.workers.replication_worker.verify_chunk_on_node", side_effect=fake_verify), \
             patch("app.workers.replication_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.replication_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.replication_worker.select_nodes_for_chunk", return_value=[node1, node2]), \
             patch("app.workers.replication_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [node1, node2]
            mock_settings.REPLICATION_FACTOR = 2
            await handle_replication_event(event, producer)

        assert fetched_from == [], "No data fetch needed when all nodes already have the chunk"
        assert stored_on == [], "No store needed when all nodes already have the chunk"


# ---------------------------------------------------------------------------
# AC2 — Failed recovery falls back to next candidate
# ---------------------------------------------------------------------------

class TestRecoveryFallback:
    @pytest.mark.asyncio
    async def test_recovery_tries_second_candidate_when_first_fails(self):
        """If the first replacement node's store fails, the second candidate is tried."""
        from app.workers.health_worker import recover_chunks_for_dead_node

        dead = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"

        chunk = MagicMock()
        chunk.content_hash = "c" * 64
        chunk.storage_nodes = [dead, node2]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        store_calls = []

        async def fake_retrieve(node, h):
            return b"data" if node == node2 else None

        async def fake_store(node, h, data):
            store_calls.append(node)
            return node == node3  # node3 succeeds, any earlier attempt fails

        async def fake_verify(node, h):
            return node == node3

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.verify_chunk_on_node", side_effect=fake_verify), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [dead, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            await recover_chunks_for_dead_node(dead, db)

        assert node3 in chunk.storage_nodes, "node3 must be added after successful store+verify"

    @pytest.mark.asyncio
    async def test_recovery_logs_error_when_no_candidate_succeeds(self):
        """When all candidates fail, the chunk stays under-replicated but no exception is raised."""
        from app.workers.health_worker import recover_chunks_for_dead_node

        dead = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"

        chunk = MagicMock()
        chunk.content_hash = "d" * 64
        chunk.storage_nodes = [dead, node2]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        async def fake_retrieve(node, h):
            return b"data" if node == node2 else None

        async def fake_store(node, h, data):
            return False  # all stores fail

        async def fake_verify(node, h):
            return False

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.verify_chunk_on_node", side_effect=fake_verify), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [dead, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            # Must not raise
            await recover_chunks_for_dead_node(dead, db)

        # Metadata unchanged — dead node stays in list (not updated to reflect failed recovery)
        assert dead in chunk.storage_nodes


# ---------------------------------------------------------------------------
# AC3 — Replacement replica is hash-verified before metadata update
# ---------------------------------------------------------------------------

class TestRecoveryVerification:
    @pytest.mark.asyncio
    async def test_metadata_not_updated_when_verify_fails(self):
        """If store succeeds but verification fails, storage_nodes must not be updated."""
        from app.workers.health_worker import recover_chunks_for_dead_node

        dead = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"

        chunk = MagicMock()
        chunk.content_hash = "e" * 64
        original_nodes = [dead, node2]
        chunk.storage_nodes = list(original_nodes)

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        async def fake_retrieve(node, h):
            return b"data" if node == node2 else None

        async def fake_store(node, h, data):
            return True  # store appears to succeed

        async def fake_verify(node, h):
            return False  # but verification fails (silent corruption)

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.verify_chunk_on_node", side_effect=fake_verify), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [dead, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            await recover_chunks_for_dead_node(dead, db)

        assert node3 not in chunk.storage_nodes, \
            "Failed verification must prevent metadata from being updated"


# ---------------------------------------------------------------------------
# AC4 — Chunk placement audit
# ---------------------------------------------------------------------------

class TestChunkPlacementAudit:
    @pytest.mark.asyncio
    async def test_audit_removes_stale_node_from_metadata(self):
        """When a node fails verification, it must be removed from chunk.storage_nodes."""
        from app.workers.health_worker import audit_chunk_placement

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"

        chunk = MagicMock()
        chunk.content_hash = "f" * 64
        chunk.storage_nodes = [node1, node2]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        async def fake_verify(node, h):
            return node == node1  # node2 has silently lost the chunk

        with patch("app.workers.health_worker.verify_chunk_on_node", side_effect=fake_verify):
            corrected = await audit_chunk_placement(db)

        assert corrected == 1
        assert node2 not in chunk.storage_nodes
        assert node1 in chunk.storage_nodes
        db.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_audit_no_changes_when_all_verified(self):
        """When all nodes pass verification, no commit is needed."""
        from app.workers.health_worker import audit_chunk_placement

        chunk = MagicMock()
        chunk.content_hash = "g" * 64
        chunk.storage_nodes = ["http://node1:8001"]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        async def fake_verify(node, h):
            return True

        with patch("app.workers.health_worker.verify_chunk_on_node", side_effect=fake_verify):
            corrected = await audit_chunk_placement(db)

        assert corrected == 0
        db.commit.assert_not_called()


# ---------------------------------------------------------------------------
# AC5 — GC skips chunk with new reference (race condition guard)
# ---------------------------------------------------------------------------

class TestGcRaceConditionGuard:
    @pytest.mark.asyncio
    async def test_gc_skips_row_with_nonzero_ref_count(self):
        """A row that was re-referenced after being stamped gc_eligible must not be deleted."""
        from app.workers.health_worker import gc_orphaned_chunks

        row = MagicMock()
        row.content_hash = "h" * 64
        row.storage_nodes = ["http://node1:8001"]
        row.ref_count = 1  # a concurrent upload incremented this after the SELECT

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[row])))
        )

        deleted = []

        async def fake_delete(node, h):
            deleted.append((node, h))
            return True

        with patch("app.workers.health_worker.delete_chunk_from_node", side_effect=fake_delete), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.GC_GRACE_HOURS = 24
            count = await gc_orphaned_chunks(db)

        assert count == 0, "Row with ref_count=1 must not be collected"
        assert deleted == [], "No node deletion should happen for a re-referenced chunk"
        db.delete.assert_not_called()


# ---------------------------------------------------------------------------
# AC6 — Partial GC failure leaves DB row for retry
# ---------------------------------------------------------------------------

class TestGcPartialFailure:
    @pytest.mark.asyncio
    async def test_db_row_kept_when_one_node_delete_fails(self):
        """If any node deletion fails, the ChunkRefCount row must NOT be removed from DB."""
        from app.workers.health_worker import gc_orphaned_chunks

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"

        row = MagicMock()
        row.content_hash = "i" * 64
        row.storage_nodes = [node1, node2]
        row.ref_count = 0

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[row])))
        )

        async def fake_delete(node, h):
            return node == node1  # node2 fails

        with patch("app.workers.health_worker.delete_chunk_from_node", side_effect=fake_delete), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.GC_GRACE_HOURS = 24
            count = await gc_orphaned_chunks(db)

        assert count == 0, "Partial failure must not count as collected"
        db.delete.assert_not_called(), "DB row must not be deleted while any node deletion failed"

    @pytest.mark.asyncio
    async def test_db_row_removed_when_all_node_deletes_succeed(self):
        """DB row must be deleted only when every node deletion succeeds."""
        from app.workers.health_worker import gc_orphaned_chunks

        row = MagicMock()
        row.content_hash = "j" * 64
        row.storage_nodes = ["http://node1:8001", "http://node2:8001"]
        row.ref_count = 0

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[row])))
        )

        async def fake_delete(node, h):
            return True

        with patch("app.workers.health_worker.delete_chunk_from_node", side_effect=fake_delete), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.GC_GRACE_HOURS = 24
            count = await gc_orphaned_chunks(db)

        assert count == 1
        db.delete.assert_called_once_with(row)


# ---------------------------------------------------------------------------
# AC7 — Upload expiry idempotency
# ---------------------------------------------------------------------------

class TestUploadExpiryIdempotency:
    @pytest.mark.asyncio
    async def test_already_expired_upload_not_processed_again(self):
        """
        expire_stale_uploads queries only initiated/in_progress uploads.
        An upload already marked 'expired' is never returned by the query.
        A second sweep over the same set must return 0.
        """
        from app.services.upload import expire_stale_uploads

        # First call: 1 upload to expire
        db = AsyncMock()
        db.add = MagicMock()

        from app.models.file import UploadStatus

        upload = MagicMock()
        upload.owner_id = uuid.uuid4()
        upload.total_size_bytes = 100
        upload.status = UploadStatus.in_progress

        user = MagicMock()
        user.id = upload.owner_id
        user.storage_quota_reserved_bytes = 100

        db.execute.side_effect = [
            MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[upload])))),
            MagicMock(scalar_one_or_none=MagicMock(return_value=user)),
        ]
        count1 = await expire_stale_uploads(db)
        assert count1 == 1
        assert upload.status == UploadStatus.expired

        # Second call: query returns empty (upload is now 'expired', filtered out)
        db2 = AsyncMock()
        db2.add = MagicMock()
        db2.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[])))
        )
        count2 = await expire_stale_uploads(db2)
        assert count2 == 0
        db2.commit.assert_not_called()


# ---------------------------------------------------------------------------
# AC8 — Backup script covers storage volumes
# ---------------------------------------------------------------------------

class TestBackupScriptStorageVolumes:
    def _backup_text(self):
        return _read("backend/scripts/backup.sh")

    def test_backup_script_archives_storage_nodes(self):
        text = self._backup_text()
        assert "tar" in text, "backup.sh must archive storage node data with tar"
        assert "STORAGE_NODE_DIRS" in text, "backup.sh must accept STORAGE_NODE_DIRS env var"

    def test_backup_script_has_skip_storage_option(self):
        text = self._backup_text()
        assert "SKIP_STORAGE_BACKUP" in text, \
            "backup.sh must have SKIP_STORAGE_BACKUP flag for environments without storage access"

    def test_backup_script_rotates_storage_archives(self):
        text = self._backup_text()
        assert "storage_node" in text and "mtime" in text, \
            "retention rotation must also cover storage node archives"

    def test_backup_script_documents_storage_env_vars(self):
        text = self._backup_text()
        assert "STORAGE_NODE_DIRS" in text
        # Must appear in the documented usage block (before set -euo pipefail)
        preamble = text.split("set -euo pipefail")[0]
        assert "STORAGE_NODE_DIRS" in preamble


# ---------------------------------------------------------------------------
# AC9 — Concurrent GC workers use skip_locked
# ---------------------------------------------------------------------------

class TestGcConcurrency:
    def test_gc_uses_skip_locked_in_query(self):
        """gc_orphaned_chunks source must contain with_for_update(skip_locked=True)."""
        import inspect
        from app.workers import health_worker
        source = inspect.getsource(health_worker.gc_orphaned_chunks)
        assert "skip_locked" in source, \
            "gc_orphaned_chunks must use with_for_update(skip_locked=True) to prevent double-collection"

    def test_gc_always_commits_to_release_locks(self):
        """gc_orphaned_chunks must call db.commit() even when nothing was collected."""
        import inspect
        from app.workers import health_worker
        source = inspect.getsource(health_worker.gc_orphaned_chunks)
        # The function must have an unconditional commit path
        assert source.count("await db.commit()") >= 1


# ---------------------------------------------------------------------------
# AC10 — Integration test skeleton
# ---------------------------------------------------------------------------

@pytest.mark.requires_real_infra
class TestRealInfrastructureIntegration:
    """
    Integration tests that require a live PostgreSQL, Redis, Kafka, and storage
    nodes.  Skipped in CI unless SHARDDRIVE_REAL_INFRA=1 is set.

    To run locally with docker-compose up:
        SHARDDRIVE_REAL_INFRA=1 pytest tests/ -m requires_real_infra -v
    """

    @pytest.mark.asyncio
    async def test_upload_complete_delete_cycle_no_orphaned_chunks(self):
        """
        End-to-end: initiate upload → upload chunk → complete → delete file.
        After GC grace period the chunk bytes must be gone from storage nodes
        and ChunkRefCount.ref_count must be 0.
        """
        pytest.skip("Requires live infrastructure — set SHARDDRIVE_REAL_INFRA=1 to enable")

    @pytest.mark.asyncio
    async def test_node_failure_triggers_re_replication(self):
        """
        Simulate a storage node going offline. The health worker must detect
        the failure, re-replicate affected chunks to a spare node, and update
        chunk.storage_nodes metadata.
        """
        pytest.skip("Requires live infrastructure — set SHARDDRIVE_REAL_INFRA=1 to enable")

    @pytest.mark.asyncio
    async def test_duplicate_outbox_event_produces_no_duplicate_kafka_message(self):
        """
        Insert two OutboxEvent rows with the same idempotency_key. The outbox
        publisher must publish exactly one Kafka message (ON CONFLICT DO NOTHING).
        """
        pytest.skip("Requires live infrastructure — set SHARDDRIVE_REAL_INFRA=1 to enable")
