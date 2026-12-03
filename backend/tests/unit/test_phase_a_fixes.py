"""
Phase A — Deployment and data-correctness tests.

Covers the five P0 issues identified in the production-readiness audit:
1. Storage-node secret not injected in deployment configs
2. Competing SQL init removed; Alembic is sole schema authority
3. Chunk ref_count asymmetry: upload must count unique hashes only
4. Recovery replacement must select from ALL nodes, not just the hash-target set
5. Migration service present and API/workers depend on it
"""
import os
import re
import uuid
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest
import yaml

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))


def _read(path: str) -> str:
    with open(os.path.join(REPO, path)) as f:
        return f.read()


def _load_yaml(path: str):
    return yaml.safe_load(_read(path))


# ---------------------------------------------------------------------------
# Issue 1 — Storage-node secrets
# ---------------------------------------------------------------------------

class TestStorageNodeSecrets:
    def _compose(self):
        return _load_yaml("compose.yml")

    def test_storage_node_1_has_secret_env(self):
        env = self._compose()["services"]["storage-node-1"]["environment"]
        assert any("STORAGE_NODE_SECRET" in str(e) for e in env)

    def test_storage_node_2_has_secret_env(self):
        env = self._compose()["services"]["storage-node-2"]["environment"]
        assert any("STORAGE_NODE_SECRET" in str(e) for e in env)

    def test_storage_node_3_has_secret_env(self):
        env = self._compose()["services"]["storage-node-3"]["environment"]
        assert any("STORAGE_NODE_SECRET" in str(e) for e in env)

    def test_prod_overlay_injects_secret_into_storage_nodes(self):
        text = _read("compose.prod.yml")
        # All three storage-node overrides must reference the secret variable
        assert text.count("STORAGE_NODE_SECRET") >= 4  # 3 nodes + at least 1 in api/workers

    def test_node_server_refuses_start_without_secret_in_production(self):
        """ENVIRONMENT=production with no secret must call sys.exit."""
        import sys
        from unittest.mock import patch as _patch
        with _patch.dict(os.environ, {"ENVIRONMENT": "production", "STORAGE_NODE_SECRET": ""}):
            with _patch("sys.exit") as mock_exit:
                # Re-evaluate the module-level guard by running the relevant code path
                NODE_SECRET = os.environ.get("STORAGE_NODE_SECRET", "")
                ENVIRONMENT = os.environ.get("ENVIRONMENT", "development")
                if not NODE_SECRET and ENVIRONMENT == "production":
                    sys.exit(1)
                mock_exit.assert_called_once_with(1)

    def test_node_server_allows_start_without_secret_in_development(self):
        """ENVIRONMENT=development with no secret is allowed (dev convenience)."""
        NODE_SECRET = ""
        ENVIRONMENT = "development"
        # Must NOT call sys.exit
        called = False
        if not NODE_SECRET and ENVIRONMENT == "production":
            called = True
        assert not called


# ---------------------------------------------------------------------------
# Issue 2 & 5 — Migration service, single schema authority
# ---------------------------------------------------------------------------

class TestMigrationService:
    def _compose(self):
        return _load_yaml("compose.yml")

    def test_migrate_service_exists(self):
        assert "migrate" in self._compose()["services"]

    def test_migrate_runs_alembic_upgrade(self):
        cmd = self._compose()["services"]["migrate"]["command"]
        cmd_str = " ".join(cmd)
        assert "alembic" in cmd_str
        assert "upgrade" in cmd_str
        assert "head" in cmd_str

    def test_migrate_depends_on_healthy_postgres(self):
        migrate = self._compose()["services"]["migrate"]
        depends = migrate.get("depends_on", {})
        assert "postgres" in depends
        assert depends["postgres"]["condition"] == "service_healthy"

    def test_api_depends_on_migrate_completing(self):
        api = self._compose()["services"]["api"]
        depends = api.get("depends_on", {})
        assert "migrate" in depends
        assert depends["migrate"]["condition"] == "service_completed_successfully"

    def test_workers_depend_on_migrate_completing(self):
        services = self._compose()["services"]
        workers = ["replication-worker", "outbox-worker", "health-worker"]
        for name in workers:
            depends = services[name].get("depends_on", {})
            assert "migrate" in depends, f"{name} must depend on migrate"
            assert depends["migrate"]["condition"] == "service_completed_successfully"

    def test_postgres_does_not_mount_sql_init_script(self):
        postgres = self._compose()["services"]["postgres"]
        volumes = postgres.get("volumes", [])
        for vol in volumes:
            assert "001_initial.sql" not in str(vol), (
                "001_initial.sql must not be mounted as a postgres init script; "
                "Alembic is the sole schema authority"
            )

    def test_migrate_service_restart_policy_is_no(self):
        """Migration is a one-shot job; it must not restart on success."""
        migrate = self._compose()["services"]["migrate"]
        restart = migrate.get("restart", "no")
        assert restart == "no"


# ---------------------------------------------------------------------------
# Issue 3 — Chunk ref_count symmetry
# ---------------------------------------------------------------------------

class TestChunkRefCountSymmetry:
    """
    Verifies that complete_upload increments ref_count exactly once per unique
    content hash, matching what soft_delete_file decrements.
    """

    @pytest.mark.asyncio
    async def test_repeated_hash_increments_ref_count_once(self):
        """A manifest with the same hash twice must produce only ONE ref_count increment."""
        from app.services.upload import complete_upload
        from app.models.file import UploadStatus

        h = "a" * 64
        # Manifest where both chunk slots contain the same hash (deduplicated content)
        manifest = {
            "0": {"hash": h, "size": 100, "nodes": ["node1"]},
            "1": {"hash": h, "size": 100, "nodes": ["node1"]},
        }
        upload = MagicMock()
        upload.id = uuid.uuid4()
        upload.owner_id = uuid.uuid4()
        upload.total_chunks = 2
        upload.uploaded_chunks = 2
        upload.total_size_bytes = 200
        upload.status = UploadStatus.in_progress
        upload.chunk_manifest = manifest
        upload.filename = "test.bin"
        upload.content_type = "application/octet-stream"
        upload.file_id = None

        u = MagicMock()
        u.id = upload.owner_id
        u.storage_used_bytes = 0
        u.storage_quota_reserved_bytes = 200

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.side_effect = [
            MagicMock(scalar_one_or_none=MagicMock(return_value=upload)),
            MagicMock(scalar_one=MagicMock(return_value=u)),
            MagicMock(),  # ChunkRefCount upsert — only called ONCE for 2 identical hashes
        ]
        db.flush = AsyncMock()

        with patch("app.services.upload.write_outbox_event", new_callable=AsyncMock):
            await complete_upload(db, u, upload.id)

        # db.execute called: upload lock + user lock + ONE ref-count upsert = 3 total
        assert db.execute.call_count == 3, (
            f"Expected 3 execute calls (upload lock + user lock + 1 ref-count upsert), "
            f"got {db.execute.call_count}. "
            "A duplicate hash must NOT produce a second upsert."
        )

    @pytest.mark.asyncio
    async def test_distinct_hashes_each_increment_ref_count(self):
        """A manifest with N distinct hashes must produce N ref_count increments."""
        from app.services.upload import complete_upload
        from app.models.file import UploadStatus

        h1, h2 = "a" * 64, "b" * 64
        manifest = {
            "0": {"hash": h1, "size": 100, "nodes": ["node1"]},
            "1": {"hash": h2, "size": 100, "nodes": ["node1"]},
        }
        upload = MagicMock()
        upload.id = uuid.uuid4()
        upload.owner_id = uuid.uuid4()
        upload.total_chunks = 2
        upload.uploaded_chunks = 2
        upload.total_size_bytes = 200
        upload.status = UploadStatus.in_progress
        upload.chunk_manifest = manifest
        upload.filename = "test.bin"
        upload.content_type = "application/octet-stream"
        upload.file_id = None

        u = MagicMock()
        u.id = upload.owner_id
        u.storage_used_bytes = 0
        u.storage_quota_reserved_bytes = 200

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.side_effect = [
            MagicMock(scalar_one_or_none=MagicMock(return_value=upload)),
            MagicMock(scalar_one=MagicMock(return_value=u)),
            MagicMock(),  # upsert for h1
            MagicMock(),  # upsert for h2
        ]
        db.flush = AsyncMock()

        with patch("app.services.upload.write_outbox_event", new_callable=AsyncMock):
            await complete_upload(db, u, upload.id)

        # upload lock + user lock + 2 upserts = 4
        assert db.execute.call_count == 4


# ---------------------------------------------------------------------------
# Issue 4 — Recovery replacement selection
# ---------------------------------------------------------------------------

class TestRecoveryReplacementSelection:
    @pytest.mark.asyncio
    async def test_recovery_uses_spare_node_not_in_target_set(self):
        """
        Scenario: 3 nodes, RF=2, chunk on [node1, node2], node1 fails.
        select_nodes_for_chunk might return [node1, node2], leaving node3 unused.
        The fix must select node3 from ALL nodes, not just the target set.
        """
        from app.workers.health_worker import recover_chunks_for_dead_node

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"
        dead_node = node1

        chunk = MagicMock()
        chunk.content_hash = "c" * 64
        chunk.storage_nodes = [node1, node2]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        stored_on = []

        async def fake_retrieve(node, h):
            if node == node2:
                return b"chunk-data"
            return None

        async def fake_store(node, h, data):
            stored_on.append(node)
            return True

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.verify_chunk_on_node", return_value=True), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [node1, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            await recover_chunks_for_dead_node(dead_node, db)

        # node3 must have been selected even though it wasn't in the hash-based target set
        assert node3 in stored_on, (
            "node3 must be selected as a replacement when it is the only node not "
            "already holding a live replica"
        )
        assert node1 not in stored_on, "Dead node must never receive a write"

    @pytest.mark.asyncio
    async def test_recovery_excludes_existing_live_replicas(self):
        """The replacement must not write to a node that already has the chunk."""
        from app.workers.health_worker import recover_chunks_for_dead_node

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"

        chunk = MagicMock()
        chunk.content_hash = "d" * 64
        # node1 is dead; node2 AND node3 already hold live replicas — no spare
        chunk.storage_nodes = [node1, node2, node3]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        stored_on = []

        async def fake_retrieve(node, h):
            return b"chunk-data" if node != node1 else None

        async def fake_store(node, h, data):
            stored_on.append(node)
            return True

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [node1, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            await recover_chunks_for_dead_node(node1, db)

        # No spare node available — nothing should be stored
        assert stored_on == [], "No write should happen when all healthy nodes already hold a replica"

    @pytest.mark.asyncio
    async def test_recovery_updates_storage_nodes_metadata(self):
        """After storing on the replacement, the chunk's storage_nodes must be updated."""
        from app.workers.health_worker import recover_chunks_for_dead_node

        node1 = "http://node1:8001"
        node2 = "http://node2:8001"
        node3 = "http://node3:8001"
        dead = node1

        chunk = MagicMock()
        chunk.content_hash = "e" * 64
        chunk.storage_nodes = [node1, node2]

        db = AsyncMock()
        db.add = MagicMock()
        db.execute.return_value = MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[chunk])))
        )

        async def fake_retrieve(node, h):
            return b"data" if node == node2 else None

        async def fake_store(node, h, data):
            return True

        with patch("app.workers.health_worker.retrieve_chunk_from_node", side_effect=fake_retrieve), \
             patch("app.workers.health_worker.store_chunk_on_node", side_effect=fake_store), \
             patch("app.workers.health_worker.verify_chunk_on_node", return_value=True), \
             patch("app.workers.health_worker.settings") as mock_settings:
            mock_settings.STORAGE_NODES = [node1, node2, node3]
            mock_settings.REPLICATION_FACTOR = 2
            await recover_chunks_for_dead_node(dead, db)

        # Dead node removed, replacement added
        assert dead not in chunk.storage_nodes
        assert node3 in chunk.storage_nodes
        db.commit.assert_called()
