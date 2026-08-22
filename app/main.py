"""FastAPI entrypoint + APScheduler wiring."""
from __future__ import annotations
import logging
import os
import time
from contextlib import asynccontextmanager

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import FastAPI
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from .config import get_settings
from .kafka_pub import KafkaPub
from .loops import LoopRunner
from .matrix import MatrixClient, WorkerPool
from .slice_client import SlicePool
from .matrix_state import MatrixStateDB
from .metrics import LOOP_LAST_RUN_TS
from .state import State

log = logging.getLogger("orch.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = get_settings()
    logging.basicConfig(level=s.log_level,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    state = State(s.redis_url)
    matrix = MatrixClient(s.matrix_view_url)
    pool = WorkerPool([u.strip() for u in s.worker_urls.split(",") if u.strip()])
    kafka = KafkaPub(s.kafka_bootstrap)
    await kafka.start()
    # STOL-1156A: real factory-run dispatch path
    # CAIA-XXXX (2026-08-21): SlicePool round-robins across the 5 caia-slice
    # replicas and persists run_id -> endpoint provenance in the same Redis
    # `state` client (survives orchestrator restarts).
    slice_client = SlicePool(s.slice_url_list, state=state) if s.use_slice else None
    matrix_db = MatrixStateDB(s.pg_dsn) if s.use_slice else None
    if matrix_db is not None:
        try:
            await matrix_db.start()
            log.info("matrix_db pool started dsn=***@%s",
                     s.pg_dsn.rsplit('@', 1)[-1])
        except Exception as e:  # noqa: BLE001
            log.error("matrix_db start failed, disabling slice path: %s", e)
            matrix_db = None
            slice_client = None
    runner = LoopRunner(s, state, matrix, pool, kafka,
                         slice_client=slice_client, matrix_db=matrix_db)
    sched = AsyncIOScheduler(timezone="UTC")
    sched.add_job(runner.intake, IntervalTrigger(seconds=s.intake_interval), id="intake",
                   max_instances=1, coalesce=True)
    sched.add_job(runner.watch, IntervalTrigger(seconds=s.watch_interval), id="watch",
                   max_instances=1, coalesce=True)
    sched.add_job(runner.dod, IntervalTrigger(seconds=s.dod_interval), id="dod",
                   max_instances=1, coalesce=True)
    sched.add_job(runner.retry, IntervalTrigger(seconds=s.retry_interval), id="retry",
                   max_instances=1, coalesce=True)
    # STOL-1210: reap stale Postgres dispatch locks (heartbeat > 2 min)
    sched.add_job(runner.reaper, IntervalTrigger(seconds=s.reaper_interval), id="reaper",
                   max_instances=1, coalesce=True)
    sched.add_job(runner.report, IntervalTrigger(seconds=s.report_interval), id="report",
                   max_instances=1, coalesce=True)
    sched.start()
    app.state.runner = runner
    app.state.state = state
    app.state.matrix = matrix
    app.state.pool = pool
    app.state.slice = slice_client
    app.state.matrix_db = matrix_db
    app.state.kafka = kafka
    app.state.sched = sched
    log.info("caia-orchestrator up, 5 loops scheduled")
    try:
        yield
    finally:
        sched.shutdown(wait=False)
        await matrix.close()
        await pool.close()
        if slice_client is not None:
            await slice_client.close()
        if matrix_db is not None:
            await matrix_db.close()
        await state.close()
        await kafka.stop()


app = FastAPI(title="caia-orchestrator", version="0.1.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> JSONResponse:
    s = get_settings()
    now = time.time()
    intervals = {
        "intake": s.intake_interval, "watch": s.watch_interval,
        "dod": s.dod_interval, "retry": s.retry_interval, "report": s.report_interval,
    }
    # Give loops a boot grace period (2x their interval + startup budget)
    boot_grace = now - max(intervals.values()) * 2 - 30
    stale: list[str] = []
    for name, interval in intervals.items():
        last = LOOP_LAST_RUN_TS.labels(name)._value.get()  # type: ignore[attr-defined]
        if last == 0 and now < boot_grace + max(intervals.values()) * 2:
            continue  # still booting
        if last and (now - last) > interval * s.healthz_slack:
            stale.append(name)
        elif not last and now > boot_grace + max(intervals.values()) * 3:
            stale.append(name)
    status = 200 if not stale else 503
    return JSONResponse({"ok": status == 200, "stale": stale}, status_code=status)


@app.get("/metrics")
async def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/state")
async def get_state() -> JSONResponse:
    matrix: MatrixClient = app.state.matrix
    state: State = app.state.state
    s = get_settings()
    try:
        rows = await matrix.snapshot()
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=502)
    depths: dict[str, int] = {}
    for r in rows:
        depths[r.get("state") or "unknown"] = depths.get(r.get("state") or "unknown", 0) + 1
    rate, n = await state.failure_rate(s.breaker_window_seconds)
    cost = await state.hourly_llm_cost()
    return JSONResponse({
        "queue_depths": depths,
        "total_rows": len(rows),
        "failure_rate_15m": rate,
        "breaker_events": n,
        "llm_cost_this_hour_usd": cost,
        # legacy field; see /healthz_v2 or self-healer for durable source
        "kill_switch": os.path.exists(s.kill_switch_path),
    })


@app.get("/")
async def root() -> dict:
    return {"service": "caia-orchestrator", "version": app.version}
