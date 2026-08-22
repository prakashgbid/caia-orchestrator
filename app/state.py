"""Redis-backed lease + circuit-breaker state.

Keys:
  orch:lease:{ticket_key}       -> {worker,ts,attempt}, TTL = task_stale_seconds
  orch:retry:{ticket_key}       -> attempt count (int), TTL 24h
  orch:breaker:events           -> Redis stream: XADD (auto id) result=ok|fail
  orch:llm_cost:{yyyymmddhh}    -> float cost this hour, TTL 2h
  orch:decision:{key}:{ts}      -> JSON audit copy, TTL 7d
"""
from __future__ import annotations
import json
import time
from typing import Any

import redis.asyncio as aioredis


class State:
    def __init__(self, url: str) -> None:
        self._r: aioredis.Redis = aioredis.from_url(url, decode_responses=True)

    async def close(self) -> None:
        await self._r.close()

    # --- leases ---------------------------------------------------------
    async def claim_lease(self, ticket: str, worker: str, ttl: int) -> bool:
        payload = json.dumps({"worker": worker, "ts": int(time.time())})
        return bool(await self._r.set(f"orch:lease:{ticket}", payload,
                                      ex=ttl, nx=True))

    async def refresh_lease(self, ticket: str, ttl: int) -> None:
        await self._r.expire(f"orch:lease:{ticket}", ttl)

    async def release_lease(self, ticket: str) -> None:
        await self._r.delete(f"orch:lease:{ticket}")

    async def get_lease(self, ticket: str) -> dict[str, Any] | None:
        raw = await self._r.get(f"orch:lease:{ticket}")
        return json.loads(raw) if raw else None

    # --- retries --------------------------------------------------------
    async def bump_retry(self, ticket: str) -> int:
        n = await self._r.incr(f"orch:retry:{ticket}")
        await self._r.expire(f"orch:retry:{ticket}", 86400)
        return int(n)

    async def get_retry(self, ticket: str) -> int:
        v = await self._r.get(f"orch:retry:{ticket}")
        return int(v or 0)

    async def reset_retry(self, ticket: str) -> None:
        await self._r.delete(f"orch:retry:{ticket}")

    # --- circuit breaker (rolling window via sorted set) --------------
    async def record_result(self, ok: bool) -> None:
        now = time.time()
        member = f"{now}:{ok}"
        await self._r.zadd("orch:breaker:events", {member: now})
        await self._r.expire("orch:breaker:events", 3600)

    async def failure_rate(self, window_seconds: int) -> tuple[float, int]:
        now = time.time()
        cutoff = now - window_seconds
        await self._r.zremrangebyscore("orch:breaker:events", 0, cutoff)
        members = await self._r.zrange("orch:breaker:events", 0, -1)
        if not members:
            return 0.0, 0
        fails = sum(1 for m in members if m.endswith(":False"))
        return fails / len(members), len(members)

    # --- LLM hourly cost cap -------------------------------------------
    async def add_llm_cost(self, usd: float) -> float:
        bucket = time.strftime("%Y%m%d%H", time.gmtime())
        key = f"orch:llm_cost:{bucket}"
        new = float(await self._r.incrbyfloat(key, usd))
        await self._r.expire(key, 7200)
        return new

    async def hourly_llm_cost(self) -> float:
        bucket = time.strftime("%Y%m%d%H", time.gmtime())
        v = await self._r.get(f"orch:llm_cost:{bucket}")
        return float(v or 0)

    # --- decision audit (fallback if kafka down) -----------------------
    async def stash_decision(self, ticket: str, payload: dict) -> None:
        key = f"orch:decision:{ticket}:{int(time.time()*1000)}"
        await self._r.set(key, json.dumps(payload), ex=7*86400)

    # --- slice replica provenance (CAIA-XXXX, 2026-08-21) ---------------
    # Each caia-slice replica owns its own local SQLite store, so once a
    # run_id is dispatched to replica N, every subsequent status() call for
    # that run_id must go back to replica N. Shared Redis makes this durable
    # across orchestrator restarts/pod moves.
    async def set_slice_endpoint(self, run_id: str, base_url: str, ttl: int) -> None:
        await self._r.set(f"orch:slice_endpoint:{run_id}", base_url, ex=ttl)

    async def get_slice_endpoint(self, run_id: str) -> str | None:
        return await self._r.get(f"orch:slice_endpoint:{run_id}")
