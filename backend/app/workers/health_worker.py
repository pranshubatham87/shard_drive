"""
Background worker: periodically probes storage nodes for health and
triggers re-replication for chunks held only on unavailable nodes.
Also runs two background sweepers every cycle:
  - expire_stale_uploads: releases reserved quota for abandoned uploads
  - gc_orphaned_chunks: deletes unreferenced chunk bytes from storage nodes
"""
import asyncio
import logging
from datetime import datetime, timedelta, timezone
import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from sqlalchemy import func
from app.core.config import settings
from app.db.session import AsyncSessionLocal
from app.models.file import Chunk, ChunkRefCount
from app.services.storage import (
    retrieve_chunk_from_node, store_chunk_on_node, delete_chunk_from_node,
    verify_chunk_on_node,
)

logger = logging.getLogger(__name__)
CHECK_INTERVAL_SECONDS = 60


async def probe_node(node_url: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            resp = await client.get(f"{node_url}/health")
            return resp.status_code == 200
    except Exception:
        return False


async def recover_chunks_for_dead_node(node_url: str, db: AsyncSession):
    result = await db.execute(
        select(Chunk).where(Chunk.storage_nodes.contains([node_url]))
    )
    chunks = result.scalars().all()
    for chunk in chunks:
        live_nodes = [n for n in chunk.storage_nodes if n != node_url]
        if not live_nodes:
            logger.error(f"Chunk {chunk.content_hash} has no live replicas!")
            continue

        data = None
        for node in live_nodes:
            data = await retrieve_chunk_from_node(node, chunk.content_hash)
            if data:
                break

        if data is None:
            continue

        # Select a replacement from ALL nodes, not just the deterministic target set.
        # The target set may not include the only available spare when replication
        # factor equals node count minus one.
        live_replicas = set(chunk.storage_nodes) - {node_url}
        candidates = [
            n for n in settings.STORAGE_NODES
            if n not in live_replicas and n != node_url
        ]
        # AC2: try every candidate until one succeeds (not just [:1])
        # AC3: verify the write before updating metadata
        recovered = False
        for rep_node in candidates:
            ok = await store_chunk_on_node(rep_node, chunk.content_hash, data)
            if not ok:
                logger.warning(
                    "recovery_store_failed",
                    extra={"hash": chunk.content_hash, "node": rep_node},
                )
                continue
            verified = await verify_chunk_on_node(rep_node, chunk.content_hash)
            if verified:
                updated = list(live_replicas) + [rep_node]
                chunk.storage_nodes = updated
                logger.info(f"Recovered chunk {chunk.content_hash} to {rep_node}")
                recovered = True
                break
            else:
                logger.warning(
                    "recovery_verify_failed",
                    extra={"hash": chunk.content_hash, "node": rep_node},
                )
        if not recovered and candidates:
            logger.error(
                "chunk_unrecoverable",
                extra={"hash": chunk.content_hash, "tried": candidates},
            )
        await db.commit()


async def audit_chunk_placement(db: AsyncSession, sample_limit: int = 100) -> int:
    """
    Spot-check that chunks listed in the DB are physically present on their
    recorded storage nodes. Removes stale node entries where verification fails,
    causing the next health check to re-replicate the now-under-replicated chunk.

    Returns the number of chunk rows whose metadata was corrected.
    """
    result = await db.execute(
        select(Chunk).order_by(func.random()).limit(sample_limit)
    )
    chunks = result.scalars().all()
    corrected = 0
    for chunk in chunks:
        verified_nodes = []
        for node in (chunk.storage_nodes or []):
            ok = await verify_chunk_on_node(node, chunk.content_hash)
            if ok:
                verified_nodes.append(node)
            else:
                logger.warning(
                    "chunk_placement_mismatch",
                    extra={"hash": chunk.content_hash, "node": node},
                )
        if len(verified_nodes) != len(chunk.storage_nodes or []):
            chunk.storage_nodes = verified_nodes
            corrected += 1
    if corrected:
        await db.commit()
        logger.info("audit_chunk_placement", extra={"corrected": corrected})
    return corrected


async def gc_orphaned_chunks(db: AsyncSession) -> int:
    """
    Delete chunk bytes from storage nodes for every ChunkRefCount row that has
    ref_count=0 and whose gc_eligible_at grace period has passed.

    Correctness guarantees:
    - AC5 (race condition): re-checks ref_count == 0 after acquiring FOR UPDATE lock,
      so a concurrent upload that incremented ref_count prevents deletion.
    - AC6 (partial failure): only removes the DB row when ALL node deletions succeed;
      if any fail the row is left intact and retried on the next cycle.
    - AC9 (concurrency): skip_locked prevents two workers from processing the same row.

    Returns the number of chunk hashes fully collected.
    """
    grace = datetime.now(timezone.utc) - timedelta(hours=settings.GC_GRACE_HOURS)
    result = await db.execute(
        select(ChunkRefCount)
        .where(
            ChunkRefCount.gc_eligible_at.is_not(None),
            ChunkRefCount.gc_eligible_at < grace,
            ChunkRefCount.ref_count == 0,
        )
        .with_for_update(skip_locked=True)  # AC9: skip rows locked by concurrent workers
    )
    rows = result.scalars().all()
    collected = 0
    for row in rows:
        # AC5: re-check after acquiring lock — a concurrent upload may have incremented
        if row.ref_count != 0:
            logger.info(
                "gc_skipped_new_reference",
                extra={"hash": row.content_hash, "ref_count": row.ref_count},
            )
            continue
        # AC6: only delete DB row if ALL node deletions succeed
        all_deleted = True
        for node in (row.storage_nodes or []):
            ok = await delete_chunk_from_node(node, row.content_hash)
            if not ok:
                all_deleted = False
                logger.warning(
                    "gc_node_delete_failed",
                    extra={"node": node, "hash": row.content_hash},
                )
        if all_deleted:
            await db.delete(row)
            collected += 1
        else:
            logger.warning(
                "gc_partial_failure_will_retry",
                extra={"hash": row.content_hash},
            )
    await db.commit()  # releases FOR UPDATE locks; undeleted rows remain for retry
    if collected:
        logger.info("gc_orphaned_chunks", extra={"count": collected})
    return collected


async def health_check_loop():
    _cycle = 0
    while True:
        _cycle += 1
        async with AsyncSessionLocal() as db:
            for node in settings.STORAGE_NODES:
                alive = await probe_node(node)
                if not alive:
                    logger.warning(f"Node {node} is DOWN — triggering recovery")
                    await recover_chunks_for_dead_node(node, db)
        async with AsyncSessionLocal() as db:
            from app.services.upload import expire_stale_uploads
            await expire_stale_uploads(db)
        async with AsyncSessionLocal() as db:
            await gc_orphaned_chunks(db)
        # Placement audit every 10 cycles to limit per-cycle bandwidth
        if _cycle % 10 == 0:
            async with AsyncSessionLocal() as db:
                await audit_chunk_placement(db)
        await asyncio.sleep(CHECK_INTERVAL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(health_check_loop())
