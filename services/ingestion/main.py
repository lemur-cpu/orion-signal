"""
Orion Signal — ingestion service.

Connects to the AROW SSE stream, parses JSON frames, and writes flat
telemetry rows to TimescaleDB via BatchWriter.  Reconnects with
exponential back-off on any stream error.
"""
import asyncio
import logging

import asyncpg
import httpx
from httpx_sse import aconnect_sse

from config import Config
from parser import parse_frame
from writer import BatchWriter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger(__name__)


async def ingest(config: Config, writer: BatchWriter) -> None:
    headers: dict[str, str] = {}
    if config.arow_api_key:
        headers["Authorization"] = f"Bearer {config.arow_api_key}"

    frame_count = 0
    total_rows = 0
    attempt = 0
    while True:
        try:
            async with httpx.AsyncClient(timeout=None) as client:
                log.info("Connecting to AROW stream: %s", config.arow_sse_url)
                async with aconnect_sse(
                    client, "GET", config.arow_sse_url, headers=headers
                ) as event_source:
                    attempt = 0  # reset back-off on successful connect
                    async for event in event_source.aiter_sse():
                        data = event.data
                        if not data or data.startswith(":"):
                            continue  # keepalive / comment line
                        rows = parse_frame(
                            data,
                            config.source,
                            config.timestamp_field,
                        )
                        frame_count += 1
                        total_rows += len(rows)
                        if rows:
                            await writer.add(rows)
                        if frame_count % 100 == 0:
                            log.info(
                                "frames=%d rows_dispatched=%d",
                                frame_count,
                                total_rows,
                            )
        except Exception:
            wait = min(2**attempt, config.reconnect_max_wait_s)
            log.exception("Stream error; reconnecting in %ds (attempt %d)", wait, attempt)
            await asyncio.sleep(wait)
            attempt += 1


async def main() -> None:
    config = Config()
    pool = await asyncpg.create_pool(
        config.database_url,
        min_size=2,
        max_size=5,
    )
    writer = BatchWriter(pool, config.batch_size, config.batch_timeout_s)

    log.info("Orion Signal ingestion started (source=%s)", config.source)
    async with asyncio.TaskGroup() as tg:
        tg.create_task(ingest(config, writer))
        tg.create_task(writer.run_flush_loop())


if __name__ == "__main__":
    asyncio.run(main())
