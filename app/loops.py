"""The 5 code-first loops. This module never calls an LLM directly except
via app.llm.* (leaf decisions)."""
from __future__ import annotations
import logging
import os
import time
from collections import Counter as PyCounter
from typing import Any

import httpx

from .config import Settings
from .llm import route_failure
from .matrix import MatrixClient, WorkerPool
from .metrics import (
    LOOP_LAST_RUN_TS, LOOP_LATENCY, LOOP_RUNS,
    TICKETS_DISPATCHED, TICKETS_ESCALATED, QUEUE_DEPTH,
    CIRCUIT_OPEN, KILL_SWITCH,
)
from .state import State

log = logging.getLogger("orch.loops")

DISPATCHABLE_STATES = {"pending"}
IN_FLIGHT_STATES = {"claimed", "running"}
DOD_PENDING_STATES = {"done_pending_dod"}
FAILED_STATES = {"failed"}


def _kill_switch(s: Settings) -> bool:
    active = os.path.exists(s.kill_switch_path)
    KILL_SWITCH.set(1 if active else 0)
    return active


async def _breaker_open(state: State, s: Settings) -> bool:
    rate, n = await state.failure_rate(s.breaker_window_seconds)
    open_ = n >= 5 and rate > s.breaker_failure_rate
    CIRCUIT_OPEN.set(1 if open_ else 0)
    return open_


class LoopRunner:
    def __init__(self, settings: Settings, state: State, matrix: MatrixClient,
                 pool: WorkerPool, kafka_pub,
                 slice_client=None, matrix_db=None) -> None:
        self.s = settings
        self.state = state
        self.matrix = matrix
        self.pool = pool
        self.kafka = kafka_pub
        # STOL-1156A: real factory-run dispatch path (optional; feature-flagged
        # by settings.use_slice). When absent, falls back to legacy WorkerPool.
        self.slice = slice_client
        self.matrix_db = matrix_db
        # STOL-1210: unique dispatcher id per orchestrator process. Stamped
        # into payload.claimed_by so operators can trace duplicate dispatches.
        import socket as _s
        self._worker_id = os.environ.get("ORCH_WORKER_ID") or (
            f"{_s.gethostname()}:{os.getpid()}")

    # ---------- 1) intake ---------------------------------------------
    async def intake(self) -> None:
        loop_name = "intake"
        started = time.time()
        result = "ok"
        try:
            if _kill_switch(self.s):
                result = "kill_switch"
                return
            if await _breaker_open(self.state, self.s):
                result = "breaker_open"
                return
            rows = await self.matrix.snapshot()
            self._publish_depth(rows)
            pending = [r for r in rows if r.get("state") in DISPATCHABLE_STATES]
            # STOL-6799: loop-detector — skip factory-generated tickets so
            # SF-71's dedup-create output never re-enters the dispatch queue.
            # A single-source multi-layer defence (Layer 4 of 4); see
            # [[runaway-loop-guard]] memory + STOL-6799.
            def _is_caia_generated(row):
                s = (row.get("summary") or row.get("title") or "")
                lbls = row.get("labels") or []
                return (
                    s.startswith("[CAIA slice") or s.startswith("[CAIA ")
                    or "factory-generated" in lbls
                    or "caia-generated" in lbls
                    or "thin-slice" in lbls
                )
            skipped_caia = sum(1 for r in pending if _is_caia_generated(r))
            if skipped_caia:
                log.info("loop-detector skipped %d factory-generated tickets", skipped_caia)
            pending = [r for r in pending if not _is_caia_generated(r)]
            # priority-aware ordering (Highest first, then oldest task_updated_at)
            def _prio_key(r: dict) -> tuple:
                return (
                    {"Highest": 0, "High": 1, "Medium": 2, "Low": 3}.get(
                        r.get("priority") or "Medium", 2),
                    r.get("task_updated_at") or "",
                )
            pending.sort(key=_prio_key)
            dispatched = 0
            for row in pending:
                if dispatched >= self.s.max_dispatches_per_intake:
                    break
                key = row.get("ticket_key")
                if not key:
                    continue
                worker = await self.pool.pick_free()
                if not worker:
                    break  # no capacity, try next cycle
                ok = await self.state.claim_lease(key, worker, self.s.task_stale_seconds)
                if not ok:
                    continue  # someone else already claimed (Redis)
                # STOL-1210: Postgres-atomic dispatch lock. Guards against
                # Redis-lease-expiry re-dispatch AND concurrent replicas.
                # Row stays state='pending' but payload.lease_expires_at
                # blocks re-claim for lease_seconds (default 30 min).
                if self.matrix_db:
                    pg_locked = await self.matrix_db.try_lock(
                        key, self._worker_id,
                        lease_seconds=self.s.dispatch_lease_seconds)
                    if not pg_locked:
                        # another cycle already stamped a live lease
                        await self.state.release_lease(key)
                        continue
                dispatched += 1  # count attempts so we honor the per-cycle cap
                try:
                    # STOL-1156A: slice-first dispatch. If enabled + reachable,
                    # POST /api/runs and stamp slice_run_id + state='running'
                    # on matrix_task; skip the Haiku worker no-op entirely.
                    if self.s.use_slice and self.slice and self.matrix_db:
                        summary = (row.get("summary") or row.get("title")
                                   or key)
                        run_id = await self.slice.dispatch(key, summary)
                        if not run_id:
                            raise httpx.HTTPError("slice dispatch returned no run_id")
                        promoted = await self.matrix_db.claim_running(key, run_id)
                        if not promoted:
                            log.info("matrix row %s no longer pending; slice run"
                                     " %s orphaned", key, run_id)
                        TICKETS_DISPATCHED.inc()
                        await self.state.record_result(True)
                        await self.kafka.publish("caia.orchestrator.dispatched", {
                            "ticket": key, "path": "slice", "run_id": run_id,
                            "priority": row.get("priority"),
                        })
                    else:
                        prompt = self._build_prompt(row)
                        await self.pool.dispatch(worker, prompt, max_turns=6,
                                                  model=row.get("preferred_model"))
                        TICKETS_DISPATCHED.inc()
                        await self.state.record_result(True)
                        await self.kafka.publish("caia.orchestrator.dispatched", {
                            "ticket": key, "path": "worker", "worker": worker,
                            "priority": row.get("priority"),
                        })
                except httpx.HTTPError as e:
                    log.warning("dispatch %s -> %s failed: %s", key, worker, e)
                    await self.state.release_lease(key)
                    if self.matrix_db:
                        try:
                            await self.matrix_db.release_lock(key, self._worker_id)
                        except Exception:  # noqa: BLE001
                            pass
                    await self.state.record_result(False)
                    TICKETS_ESCALATED.labels("dispatch_http_error").inc()
        except Exception as e:
            result = "error"
            log.exception("intake loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())

    def _publish_depth(self, rows: list[dict[str, Any]]) -> None:
        counts: dict[str, int] = PyCounter(str(r.get("state") or "unknown") for r in rows)
        for k, v in counts.items():
            QUEUE_DEPTH.labels(k).set(v)

    def _build_prompt(self, row: dict[str, Any]) -> str:
        title = row.get("hierarchy", [{}])[0].get("title") if row.get("hierarchy") else row.get("summary")
        return (
            f"Ticket: {row.get('ticket_key')}\n"
            f"Title: {title}\n"
            f"Priority: {row.get('priority')}\n"
            f"Issue type: {row.get('issuetype')}\n"
            f"Task: read the Jira ticket, implement the change, open a PR, "
            f"append evidence to caia-dod-gate. Follow all caia-platform hard rules."
        )

    # ---------- 1b) reaper — STOL-1210 --------------------------------
    async def reaper(self) -> None:
        """Clear stale Postgres dispatch locks so crashed dispatches retry.

        Runs on its own scheduler interval (60s). Locks with heartbeat older
        than 2 minutes OR lease_expires_at already in the past are released.
        Each released row will be re-locked by the next intake cycle.
        """
        loop_name = "reaper"
        started = time.time()
        result = "ok"
        try:
            if not self.matrix_db:
                result = "no_matrix_db"
                return
            freed = await self.matrix_db.reap_stale(stale_after_seconds=120)
            if freed:
                log.info("reaper freed %d stale dispatch locks: %s",
                         len(freed), freed[:10])
                # release Redis leases too so intake can re-claim immediately
                for jira_key in freed:
                    try:
                        await self.state.release_lease(jira_key)
                    except Exception:
                        pass
        except Exception as e:  # noqa: BLE001
            result = "error"
            log.exception("reaper loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())

    # ---------- 2a) slice progress reconciler (STOL-1156A) ------------
    async def _reconcile_slice_runs(self) -> None:
        if not (self.slice and self.matrix_db):
            return
        try:
            rows = await self.matrix_db.rows_with_slice_run(["pending", "running", "succeeded"], limit=200)
        except Exception as e:  # noqa: BLE001
            log.warning("slice reconcile fetch failed: %s", e)
            return
        for r in rows:
            key = r["jira_key"]
            run_id = r["run_id"]
            if not run_id:
                continue
            status = await self.slice.status(run_id)
            if not status:
                continue
            slice_state = (status.get("status") or "").lower()
            if slice_state == "succeeded":
                # SF-91 stamps pr_url/pr_number into the last step; harvest if
                # present, otherwise mark succeeded so the syncer transitions
                # Jira to Done.
                pr_url = None
                pr_number = None
                for step in reversed(status.get("steps") or []):
                    ev = (step or {}).get("event") or {}
                    data = ev.get("data") or {}
                    if not pr_url:
                        pr_url = data.get("pr_url") or data.get("html_url")
                    if not pr_number:
                        pr_number = data.get("pr_number") or data.get("number")
                    if pr_url:
                        break
                extra = {"slice_finished_at": status.get("finished_at")}
                if pr_url:
                    extra["pr_url"] = pr_url
                if pr_number:
                    extra["pr_number"] = pr_number
                await self.matrix_db.mark_state(key, "succeeded", extra=extra)
                await self.kafka.publish("caia.orchestrator.slice_done", {
                    "ticket": key, "run_id": run_id, "verdict": "succeeded",
                    "pr_url": pr_url,
                })
            elif slice_state == "failed":
                # Preserve failure reason from the last failed step for the
                # retry loop.
                err = None
                for step in reversed(status.get("steps") or []):
                    if (step or {}).get("status") == "failed":
                        err = step.get("error")
                        break
                await self.matrix_db.mark_state(key, "failed_perm", extra={
                    "slice_finished_at": status.get("finished_at"),
                    "slice_error": (err or "")[:500],
                })
                await self.kafka.publish("caia.orchestrator.slice_done", {
                    "ticket": key, "run_id": run_id, "verdict": "failed",
                    "error": (err or "")[:200],
                })

    # ---------- 2) progress watch -------------------------------------
    async def watch(self) -> None:
        loop_name = "watch"
        started = time.time()
        result = "ok"
        try:
            await self._reconcile_slice_runs()
            rows = await self.matrix.snapshot()
            now = time.time()
            for row in rows:
                if row.get("state") not in IN_FLIGHT_STATES:
                    continue
                key = row.get("ticket_key")
                lease = await self.state.get_lease(key)
                if not lease:
                    # matrix says running but we have no lease: adopt or ignore
                    continue
                age = now - float(lease.get("ts", now))
                if age > self.s.task_stale_seconds:
                    log.info("stale task %s (age=%.0fs) -> release+escalate", key, age)
                    await self.state.release_lease(key)
                    await self.state.record_result(False)
                    TICKETS_ESCALATED.labels("stale_timeout").inc()
                    await self.kafka.publish("caia.orchestrator.stale", {
                        "ticket": key, "age_seconds": age,
                    })
        except Exception as e:
            result = "error"
            log.exception("watch loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())

    # ---------- 3) DoD gate --------------------------------------------
    async def dod(self) -> None:
        loop_name = "dod"
        started = time.time()
        result = "ok"
        try:
            rows = await self.matrix.snapshot()
            async with httpx.AsyncClient(timeout=10) as client:
                for row in rows:
                    if row.get("state") not in DOD_PENDING_STATES:
                        continue
                    key = row.get("ticket_key")
                    r = await client.post(f"{self.s.dod_gate_url}/gate/decision",
                                          json={"ticket_key": key})
                    if r.status_code != 200:
                        continue
                    decision = r.json().get("decision")
                    await self.kafka.publish("caia.orchestrator.dod", {
                        "ticket": key, "decision": decision,
                    })
                    if decision == "APPROVED":
                        await self.state.release_lease(key)
                    elif decision in ("REJECTED", "MISSING"):
                        TICKETS_ESCALATED.labels(f"dod_{decision.lower()}").inc()
        except Exception as e:
            result = "error"
            log.exception("dod loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())

    # ---------- 4) retry ------------------------------------------------
    async def retry(self) -> None:
        loop_name = "retry"
        started = time.time()
        result = "ok"
        try:
            if _kill_switch(self.s):
                result = "kill_switch"
                return
            rows = await self.matrix.snapshot()
            for row in rows:
                if row.get("state") not in FAILED_STATES:
                    continue
                key = row.get("ticket_key")
                attempts = await self.state.get_retry(key)
                if attempts >= self.s.max_retries:
                    TICKETS_ESCALATED.labels("retries_exhausted").inc()
                    continue
                # LLM leaf: decide whether to retry (Haiku, cheap)
                decision = await route_failure(
                    {"ticket_key": key, "retry_count": attempts},
                    error_log="",
                    kafka_pub=self.kafka, state=self.state,
                )
                if decision.action != "retry":
                    TICKETS_ESCALATED.labels(f"route_{decision.action}").inc()
                    continue
                await self.state.bump_retry(key)
                await self.state.release_lease(key)  # allow re-dispatch
                await self.kafka.publish("caia.orchestrator.requeued", {
                    "ticket": key, "attempt": attempts + 1,
                })
        except Exception as e:
            result = "error"
            log.exception("retry loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())

    # ---------- 5) self report -----------------------------------------
    async def report(self) -> None:
        loop_name = "report"
        started = time.time()
        result = "ok"
        try:
            rate, n = await self.state.failure_rate(self.s.breaker_window_seconds)
            cost = await self.state.hourly_llm_cost()
            await self.kafka.publish("caia.orchestrator.heartbeat", {
                "service": self.s.service_name,
                "failure_rate": rate, "window_events": n,
                "llm_cost_this_hour_usd": cost,
                "ts": time.time(),
            })
        except Exception as e:
            result = "error"
            log.exception("report loop error: %s", e)
        finally:
            LOOP_LATENCY.labels(loop_name).observe(time.time() - started)
            LOOP_RUNS.labels(loop_name, result).inc()
            LOOP_LAST_RUN_TS.labels(loop_name).set(time.time())
