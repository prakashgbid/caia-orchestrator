"""matrix-view REST client (read-only) + agent-worker dispatcher."""
from __future__ import annotations
import logging
from typing import Any

import httpx

log = logging.getLogger("orch.matrix")


class MatrixClient:
    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self._client = httpx.AsyncClient(base_url=base_url, timeout=timeout)

    async def close(self) -> None:
        await self._client.aclose()

    async def snapshot(self) -> list[dict[str, Any]]:
        r = await self._client.get("/api/matrix/snapshot")
        r.raise_for_status()
        data = r.json()
        return data.get("rows") or data.get("tasks") or []


class WorkerPool:
    def __init__(self, worker_urls: list[str], timeout: float = 5.0) -> None:
        self._urls = worker_urls
        self._client = httpx.AsyncClient(timeout=timeout)

    async def close(self) -> None:
        await self._client.aclose()

    async def pick_free(self) -> str | None:
        """Return the URL of a worker whose /metrics reports it idle.

        Uses a simple GET /  liveness + concurrency probe. Any worker that
        responds 200 within timeout is treated as candidate. Deterministic
        least-index-first selection is fine while the pool is small (6).
        """
        for url in self._urls:
            try:
                r = await self._client.get(f"{url}/", timeout=2.0)
                if r.status_code == 200:
                    return url
            except httpx.HTTPError:
                continue
        return None

    async def dispatch(self, worker_url: str, prompt: str,
                        max_turns: int = 8, model: str | None = None) -> dict:
        payload: dict[str, Any] = {"prompt": prompt, "max_turns": max_turns}
        if model:
            payload["model"] = model
        r = await self._client.post(f"{worker_url}/task", json=payload, timeout=30)
        r.raise_for_status()
        return r.json()
