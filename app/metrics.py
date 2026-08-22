"""Prometheus metrics — one place, no accidental duplicates."""
from prometheus_client import Counter, Gauge, Histogram

LOOP_RUNS = Counter(
    "caia_orch_loop_runs_total", "Loop invocations", ["loop", "result"],
)
LOOP_LATENCY = Histogram(
    "caia_orch_loop_latency_seconds", "Per-loop wall time", ["loop"],
)
LOOP_LAST_RUN_TS = Gauge(
    "caia_orch_loop_last_run_timestamp", "Unix ts of last successful loop", ["loop"],
)
TICKETS_DISPATCHED = Counter(
    "caia_orch_tickets_dispatched_total", "Tickets dispatched to workers",
)
TICKETS_ESCALATED = Counter(
    "caia_orch_tickets_escalated_total", "Tickets escalated to failed/blocked", ["reason"],
)
DECISIONS = Counter(
    "caia_orch_llm_decisions_total", "LLM leaf decisions by type", ["type", "result"],
)
LLM_COST_USD = Counter(
    "caia_orch_llm_cost_usd_total", "Cumulative LLM cost USD", ["type"],
)
QUEUE_DEPTH = Gauge(
    "caia_orch_queue_depth", "Matrix state depth", ["state"],
)
CIRCUIT_OPEN = Gauge(
    "caia_orch_circuit_open", "1 if intake circuit is open (paused)",
)
KILL_SWITCH = Gauge(
    "caia_orch_kill_switch_active", "1 if kill switch file present",
)
