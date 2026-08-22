"""Kafka publisher (async, fire-and-forget with best-effort retry).

Never blocks the loop: if broker is down we log + still stash to Redis.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from typing import Any

from aiokafka import AIOKafkaProducer

log = logging.getLogger("orch.kafka")


class KafkaPub:
    def __init__(self, bootstrap: str) -> None:
        self._bootstrap = bootstrap
        self._prod: AIOKafkaProducer | None = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            if self._prod is None:
                self._prod = AIOKafkaProducer(
                    bootstrap_servers=self._bootstrap,
                    value_serializer=lambda v: json.dumps(v).encode(),
                    acks=1,
                    request_timeout_ms=5000,
                )
                try:
                    await self._prod.start()
                except Exception as e:
                    log.warning("kafka start failed: %s", e)
                    self._prod = None

    async def stop(self) -> None:
        if self._prod is not None:
            try:
                await self._prod.stop()
            finally:
                self._prod = None

    async def publish(self, topic: str, payload: dict[str, Any]) -> bool:
        if self._prod is None:
            await self.start()
        if self._prod is None:
            log.warning("kafka not ready; drop msg topic=%s", topic)
            return False
        payload.setdefault("emitted_at", time.time())
        try:
            await asyncio.wait_for(self._prod.send_and_wait(topic, payload), timeout=5)
            return True
        except Exception as e:
            log.warning("kafka publish fail topic=%s err=%s", topic, e)
            return False
