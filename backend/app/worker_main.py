"""
Worker process entrypoint — runs independently of the API.

Usage:
  python -m app.worker_main health     # storage node health checker
  python -m app.worker_main replication  # Kafka replication consumer
  python -m app.worker_main all          # run both (dev/single-host convenience)

In production, run each worker type as a separate container/process so they can
be scaled and restarted independently.
"""
import asyncio
import logging
import sys

from app.core.telemetry import setup_logging

setup_logging()
logger = logging.getLogger(__name__)


async def run_all():
    from app.workers.health_worker import health_check_loop
    from app.workers.replication_worker import run_replication_worker
    from app.workers.outbox_publisher import run_outbox_publisher

    logger.info("starting_all_workers")
    await asyncio.gather(
        health_check_loop(),
        run_replication_worker(),
        run_outbox_publisher(),
        return_exceptions=True,
    )


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"

    if mode == "health":
        from app.workers.health_worker import health_check_loop
        asyncio.run(health_check_loop())
    elif mode == "replication":
        from app.workers.replication_worker import run_replication_worker
        asyncio.run(run_replication_worker())
    elif mode == "outbox":
        from app.workers.outbox_publisher import run_outbox_publisher
        asyncio.run(run_outbox_publisher())
    elif mode == "all":
        asyncio.run(run_all())
    else:
        print(f"Unknown mode: {mode}. Use: health | replication | outbox | all", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
