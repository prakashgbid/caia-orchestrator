"""Direct asyncpg writer for executor.matrix_task state mutations.

STOL-1156A (2026-08-21): stolution-matrix-view exposes only READ endpoints
(/api/matrix/snapshot). The orchestrator has no legitimate matrix-view API
to promote pending -> running or update slice_run_id / final state, so it
writes directly to the same executor.matrix_task table matrix-view reads
from. All writes are keyed by ticket_key + guarded by prior state to keep
the transition idempotent.

STOL-1210 (2026-08-22): Postgres-atomic dispatch lock.
Prior design left rows in state='pending' after dispatch and relied on a
Redis-only SETNX (TTL 1h) to prevent re-dispatch. When the Redis lease
expired, the next intake cycle re-dispatched the same row and slice opened
a fresh PR (see #5537-5566 for STOL-1058). The atomic try_lock() below
stamps payload.lease_expires_at + payload.claimed_by inside a single
`UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED)` statement, so
only one worker/replica ever wins per jira_key regardless of how many
matrix_task rows share the key. heartbeat() keeps the lease alive; the
reaper (called from a separate loop) clears leases stale past 2 min so a
crashed dispatch is retried within one reaper interval.

Reuse doctrine: asyncpg is already a runtime dependency across the platform
(bridge, matrix-view, dod-gate); no new vendor.
"""
from __future__ import annotations
import json
import logging

import asyncpg

log = logging.getLogger("orch.matrix_state")


class MatrixStateDB:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def start(self) -> None:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                self._dsn, min_size=1, max_size=4, timeout=10.0
            )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    # ------------------------------------------------------------------
    # STOL-1210: atomic dispatch lock (Postgres-authoritative).
    # ------------------------------------------------------------------
    async def try_lock(self, jira_key: str, worker_id: str,
                        lease_seconds: int = 1800) -> bool:
        """Atomically acquire a dispatch lock for `jira_key`.

        Returns True iff this call captured the lock. Implementation uses
        FOR UPDATE SKIP LOCKED so N concurrent orchestrator/slice replicas
        may call this in parallel and exactly one wins.

        Lock is stored inside payload jsonb (`lease_expires_at`, `claimed_by`,
        `lease_acquired_at`, `heartbeat_at`) so no DDL migration is needed.
        The row's `state` stays 'pending' to preserve the existing
        matrix_task_slotted_when_ready check constraint (bridge-inserted
        rows lack matrix_col/row/task_type/rule_id/idempotency_key).

        A row is considered lock-free when payload.lease_expires_at is NULL
        or already in the past. Ties are broken by created_at ASC so oldest
        pending row wins first.
        """
        assert self._pool is not None, "call start() first"
        sql = """
            UPDATE executor.matrix_task AS t
               SET payload = COALESCE(t.payload, '{}'::jsonb)
                             || jsonb_build_object(
                                    'lease_expires_at',
                                    to_char(NOW() + ($3 || ' seconds')::interval,
                                            'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
                                    'claimed_by', $2::text,
                                    'lease_acquired_at',
                                    to_char(NOW(),
                                            'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
                                    'heartbeat_at',
                                    to_char(NOW(),
                                            'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')),
                   updated_at = NOW()
             WHERE t.id = (
                     SELECT id FROM executor.matrix_task
                      WHERE jira_key = $1
                        AND state = 'pending'
                        AND (payload->>'lease_expires_at' IS NULL
                             OR (payload->>'lease_expires_at')::timestamptz
                                 < NOW())
                      ORDER BY created_at ASC
                      LIMIT 1
                      FOR UPDATE SKIP LOCKED)
        """
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, jira_key, worker_id, str(lease_seconds))
        return result.endswith(" 1")

    async def heartbeat(self, jira_key: str, worker_id: str,
                         extend_seconds: int = 1800) -> bool:
        """Refresh heartbeat_at + lease_expires_at for a lock this worker holds.

        Returns False if the row is no longer held by `worker_id` (e.g. the
        reaper already released it), so the caller can abort or reacquire.
        """
        assert self._pool is not None
        sql = """
            UPDATE executor.matrix_task
               SET payload = payload
                             || jsonb_build_object(
                                    'heartbeat_at',
                                    to_char(NOW(),
                                            'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
                                    'lease_expires_at',
                                    to_char(NOW() + ($3 || ' seconds')::interval,
                                            'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')),
                   updated_at = NOW()
             WHERE jira_key = $1
               AND state = 'pending'
               AND payload->>'claimed_by' = $2
        """
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, jira_key, worker_id,
                                        str(extend_seconds))
        return result.endswith(" 1")

    async def release_lock(self, jira_key: str, worker_id: str | None = None) -> bool:
        """Drop lease fields so the row can be re-dispatched.

        If `worker_id` is set, only releases when the current lock is held
        by that worker (prevents accidental override during rebalance).
        """
        assert self._pool is not None
        if worker_id is not None:
            sql = """
                UPDATE executor.matrix_task
                   SET payload = payload - 'lease_expires_at'
                                          - 'claimed_by'
                                          - 'lease_acquired_at'
                                          - 'heartbeat_at',
                       updated_at = NOW()
                 WHERE jira_key = $1
                   AND state = 'pending'
                   AND payload->>'claimed_by' = $2
            """
            args = (jira_key, worker_id)
        else:
            sql = """
                UPDATE executor.matrix_task
                   SET payload = payload - 'lease_expires_at'
                                          - 'claimed_by'
                                          - 'lease_acquired_at'
                                          - 'heartbeat_at',
                       updated_at = NOW()
                 WHERE jira_key = $1
                   AND state = 'pending'
            """
            args = (jira_key,)
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, *args)
        return not result.endswith(" 0")

    async def reap_stale(self, stale_after_seconds: int = 120) -> list[str]:
        """Clear lease fields on rows whose heartbeat is older than the
        threshold (default 2 min). Returns list of jira_keys freed.

        This is the safety net for crashed dispatches — a fresh intake
        cycle will re-lock the row and dispatch again. Called from a
        dedicated `reaper` scheduler loop, not from intake, so a busy
        intake queue cannot starve the reaper.
        """
        assert self._pool is not None
        sql = """
            UPDATE executor.matrix_task
               SET payload = payload - 'lease_expires_at'
                                      - 'claimed_by'
                                      - 'lease_acquired_at'
                                      - 'heartbeat_at',
                   updated_at = NOW()
             WHERE state = 'pending'
               AND payload ? 'lease_expires_at'
               AND (
                     (payload->>'heartbeat_at')::timestamptz
                     < NOW() - ($1 || ' seconds')::interval
                     OR (payload->>'lease_expires_at')::timestamptz < NOW()
                   )
            RETURNING jira_key
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(sql, str(stale_after_seconds))
        return [r["jira_key"] for r in rows]

    # ------------------------------------------------------------------
    # legacy helpers (unchanged signatures)
    # ------------------------------------------------------------------
    async def claim_running(self, ticket_key: str, slice_run_id: str) -> bool:
        """Stamp `slice_run_id` + `dispatched_at` into payload.

        STOL-1156A note: constraints matrix_task_matrix_id_when_slotted +
        matrix_task_slotted_when_ready reject state='running' unless slot
        fields are set; bridge-inserted rows lack them. We keep state
        pending and rely on the STOL-1210 Postgres try_lock() above.
        Reconciler promotes state -> succeeded/failed via mark_state.
        """
        assert self._pool is not None, "call start() first"
        sql = """
            UPDATE executor.matrix_task
               SET payload = COALESCE(payload, '{}'::jsonb)
                             || jsonb_build_object('slice_run_id', $2::text,
                                                   'dispatched_at', NOW()::text),
                   updated_at = NOW()
             WHERE jira_key = $1
               AND state = 'pending'
        """
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, ticket_key, slice_run_id)
        return result.endswith(" 1")

    async def mark_state(self, ticket_key: str, state: str,
                          extra: dict | None = None) -> bool:
        assert self._pool is not None
        extra_json = json.dumps(extra or {})
        needs_slot = state not in {"pending", "cancelled"}
        if needs_slot:
            sql = """
                UPDATE executor.matrix_task
                   SET state = $2,
                       payload = COALESCE(payload, '{}'::jsonb) || $3::jsonb,
                       task_type = COALESCE(task_type, 'slice_run'),
                       rule_id = COALESCE(rule_id, 'orch-slice-v1'),
                       idempotency_key = COALESCE(idempotency_key, $1),
                       matrix_col = COALESCE(matrix_col, 0),
                       matrix_row = COALESCE(matrix_row, 0),
                       matrix_id = COALESCE(matrix_id, gen_random_uuid()::text),
                       updated_at = NOW()
                 WHERE jira_key = $1
            """
        else:
            sql = """
                UPDATE executor.matrix_task
                   SET state = $2,
                       payload = COALESCE(payload, '{}'::jsonb) || $3::jsonb,
                       updated_at = NOW()
                 WHERE jira_key = $1
            """
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, ticket_key, state, extra_json)
        return result.endswith(" 1")

    async def rows_with_slice_run(self, states: list[str], limit: int = 500):
        assert self._pool is not None
        sql = """
            SELECT jira_key, COALESCE(payload->>'slice_run_id', '') AS run_id
              FROM executor.matrix_task
             WHERE state = ANY($1::text[])
               AND payload ? 'slice_run_id'
               AND NOT (payload ? 'slice_finished_at')
             LIMIT $2
        """
        async with self._pool.acquire() as conn:
            return await conn.fetch(sql, states, limit)
