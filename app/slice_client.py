"""caia-slice HTTP client — replaces the Haiku-worker text-only dispatch with
a real factory-run kickoff on stolution-caia-slice.

STOL-1156A (2026-08-21): the prior intake() path dispatched free-form prompts
to agent-worker-* which had no tools, no filesystem, no MCP wiring — silent
no-ops. This module POSTs to caia-slice /api/runs (the wizard's endpoint) so
every dispatched ticket runs the full SF-00..SF-105 factory pipeline and can
actually produce a PR.

CAIA-XXXX (2026-08-21): caia-slice scaled 1 -> 5 replicas. SlicePool
round-robins dispatch() across all endpoints and remembers which endpoint
owns each run_id (each replica has its own local SQLite store — status()
MUST hit the same replica that created the run, not a random one). The
run_id -> endpoint map is persisted in Redis (shared, survives orchestrator
restarts) with a 48h TTL, well past any run's lifetime.

Zero recurring cost — internal HTTP only.
"""
from __future__ import annotations
import itertools
import logging
from typing import Any

import httpx

log = logging.getLogger("orch.slice")

_RUN_ENDPOINT_TTL_SECONDS = 48 * 3600


class SliceClient:
    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self._client = httpx.AsyncClient(base_url=base_url, timeout=timeout)

    async def close(self) -> None:
        await self._client.aclose()

    async def dispatch(self, ticket_key: str, summary: str,
                       description: str | None = None) -> str | None:
        """POST /api/runs {idea: "<ticket>: <summary>\\n<description>"}.

        Returns the caia-slice run_id or None on transport failure.
        Idea string is what SF-00 (Vision Intake) consumes; keeping the Jira
        ticket key in the first line so evidence chains keep provenance.
        """
        idea_lines = [f"{ticket_key}: {summary}"]
        if description:
            idea_lines.append(description[:4000])  # cap payload
        idea = "\n".join(idea_lines)
        try:
            r = await self._client.post("/api/runs", json={"idea": idea})
            if r.status_code >= 400:
                log.warning("slice dispatch %s -> %s %s", ticket_key,
                            r.status_code, r.text[:200])
                return None
            data = r.json()
            run_id = data.get("run_id")
            log.info("slice dispatched %s -> run_id=%s", ticket_key, run_id)
            return run_id
        except httpx.HTTPError as e:
            log.warning("slice dispatch %s transport err: %s", ticket_key, e)
            return None

    async def status(self, run_id: str) -> dict[str, Any] | None:
        """GET /api/runs/{run_id} — returns {status, started_at, finished_at,
        steps:[{factory, status, error}]}."""
        try:
            r = await self._client.get(f"/api/runs/{run_id}")
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()
        except httpx.HTTPError as e:
            log.warning("slice status %s transport err: %s", run_id, e)
            return None


class SlicePool:
    """Round-robins dispatch across N SliceClient endpoints.

    Each replica has its own local store, so status()/every other per-run
    call must be routed back to whichever replica created the run. The
    run_id -> base_url map lives in Redis (`state`, the same client used for
    leases/breaker) so it's shared and durable across orchestrator restarts.
    """

    def __init__(self, base_urls: list[str], state: Any = None,
                 timeout: float = 10.0) -> None:
        if not base_urls:
            raise ValueError("SlicePool requires at least one base_url")
        self.base_urls = list(base_urls)
        self.clients = {u: SliceClient(u, timeout=timeout) for u in self.base_urls}
        self._counter = itertools.count()
        self._state = state
        # in-memory fallback map, used if Redis is unreachable
        self._local_map: dict[str, str] = {}

    async def close(self) -> None:
        for c in self.clients.values():
            await c.close()

    def _pick_endpoint(self) -> str:
        idx = next(self._counter) % len(self.base_urls)
        return self.base_urls[idx]

    async def _remember(self, run_id: str, base_url: str) -> None:
        self._local_map[run_id] = base_url
        if self._state is not None:
            try:
                await self._state.set_slice_endpoint(
                    run_id, base_url, _RUN_ENDPOINT_TTL_SECONDS)
            except Exception as e:  # noqa: BLE001
                log.warning("slice endpoint memo (redis) failed for %s: %s", run_id, e)

    async def _recall(self, run_id: str) -> str | None:
        if run_id in self._local_map:
            return self._local_map[run_id]
        if self._state is not None:
            try:
                url = await self._state.get_slice_endpoint(run_id)
                if url:
                    self._local_map[run_id] = url
                    return url
            except Exception as e:  # noqa: BLE001
                log.warning("slice endpoint recall (redis) failed for %s: %s", run_id, e)
        return None

    async def dispatch(self, ticket_key: str, summary: str,
                       description: str | None = None) -> str | None:
        base_url = self._pick_endpoint()
        run_id = await self.clients[base_url].dispatch(ticket_key, summary, description)
        if run_id:
            await self._remember(run_id, base_url)
            try:
                from .metrics import SLICE_DISPATCH_PER_ENDPOINT
                SLICE_DISPATCH_PER_ENDPOINT.labels(base_url).inc()
            except Exception:  # noqa: BLE001 - metrics must never break dispatch
                pass
        return run_id

    async def status(self, run_id: str) -> dict[str, Any] | None:
        base_url = await self._recall(run_id)
        if base_url is None:
            # Unknown provenance (e.g. orphaned across a Redis flush) —
            # fan out to every replica rather than silently losing the run.
            for url, client in self.clients.items():
                status = await client.status(run_id)
                if status is not None:
                    await self._remember(run_id, url)
                    return status
            return None
        return await self.clients[base_url].status(run_id)
