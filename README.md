# caia-orchestrator

[![CI](https://github.com/prakashgbid/caia-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/prakashgbid/caia-orchestrator/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)

A code-driven dispatch orchestrator for the CAIA software factory platform.
It owns ticket dispatch, health supervision, DoD-gate approval, and retry
scheduling through deterministic loops, with LLM usage confined to narrow,
schema-validated leaf decisions.

**5 code-driven loops. LLM only as a function-call leaf. Postgres `FOR UPDATE SKIP LOCKED` lease. Redis circuit breaker.**

## Features
- 5 independent deterministic loops (intake, watch, dod, retry, report) plus
  a reaper loop that recovers crashed dispatchers.
- LLM usage restricted to 3 leaf-decision functions (`classify_ticket`,
  `route_failure`, `summarize_state_change`) — each with a deterministic
  prompt template, Pydantic-validated structured output, 3x retry on parse
  failure, a hard code-defined fallback, and a Kafka audit trail. Everything
  else (loop control flow, locking, retries, health) is plain code.
- Atomic Postgres dispatch lock (STOL-1210): `UPDATE ... WHERE id = (SELECT
  ... FOR UPDATE SKIP LOCKED)` race-safe across N concurrent
  orchestrator/slice replicas — eliminates the duplicate-dispatch failure
  mode of a Redis-only lease.
- Kill switch: touching a sentinel file pauses intake + retry while watch and
  dod keep supervising in-flight work.
- LLM hourly cost cap and a Redis-backed circuit breaker that pauses intake
  when the failure rate over a rolling window gets too high.

## Architecture

| Loop   | Interval | Purpose |
|--------|----------|---------|
| intake | 30s | Read matrix-view snapshot for pending tickets, pick a free worker/slice replica, acquire the Postgres dispatch lock, dispatch (`POST caia-slice /api/runs`) |
| watch  | 15s | Detect stale claimed/running tickets (lease older than `task_stale_seconds`) and revert or escalate them |
| dod    | 30s | For `done_pending_dod` tickets, call `caia-dod-gate` (`POST /gate/decision`) to approve or reject |
| retry  | 300s | Requeue failed tickets with `retry_count < max_retries` (default 3), with backoff |
| report | 900s | Publish Prometheus metrics + a Kafka heartbeat |
| reaper | 60s | Release Postgres dispatch locks whose heartbeat is older than 2 minutes (crashed-dispatcher recovery) |

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> claimed_running: intake acquires Postgres lock + dispatches
    claimed_running --> done_pending_dod: run finishes
    done_pending_dod --> approved: dod loop approves
    done_pending_dod --> rejected: dod loop rejects
    claimed_running --> pending: watch reverts stale lease
    rejected --> pending: retry loop requeues (retry_count < max_retries)
    claimed_running --> pending: reaper releases stale Postgres lock (crashed dispatcher)
    approved --> [*]
```

## Quickstart
```bash
git clone https://github.com/prakashgbid/caia-orchestrator.git
cd caia-orchestrator
docker compose -f docker-compose.example.yml up --build
curl http://localhost:9130/healthz
curl http://localhost:9130/state
```

## Configuration
All settings are env-driven via `pydantic-settings` with the `ORCH_` prefix
(e.g. `ORCH_MATRIX_VIEW_URL`, `ORCH_REDIS_URL`, `ORCH_PG_DSN`,
`ORCH_KAFKA_BOOTSTRAP`). See `docker-compose.example.yml` for the full list
of knobs. Credentials — Anthropic API key, Redis password, Postgres
password — are resolved at boot from HashiCorp Vault via
[`caia-vault-client`](https://github.com/prakashgbid/caia-vault-client)
(KV-v2 secrets engine, AppRole auth). No secret ever has a literal default
value in code; only the bootstrap `VAULT_ADDR` + `VAULT_ROLE_ID`/
`VAULT_SECRET_ID` tuple lives in env.

## Endpoints
| Path | Response |
|------|----------|
| `GET /healthz` | 200 only if all 5 scheduled loops ran within `2x` their interval; otherwise 503 with the list of stale loops |
| `GET /metrics` | Prometheus exposition format |
| `GET /state` | JSON: queue depths by matrix state, total rows, 15m failure rate, breaker events, hourly LLM cost, kill-switch status |
| `GET /` | Basic service info |

## Cross-repo CAIA dependencies
- **Actively wired**: [`caia-vault-client`](https://github.com/prakashgbid/caia-vault-client)
  — Vault AppRole + KV-v2 fetch for every credential resolved at boot. This
  package was originally extracted *from* this service's `app/config.py`
  per `stolution-reuse-doctrine` (single-source, no copy-paste).
- **Available as optional extras** (`pip install -e ".[integrations]"`) for
  future direct adoption, each published at `github.com/prakashgbid/<name>`:
  [`caia-safety`](https://github.com/prakashgbid/caia-safety),
  [`caia-metrics`](https://github.com/prakashgbid/caia-metrics),
  [`caia-jira-client`](https://github.com/prakashgbid/caia-jira-client),
  [`caia-llm-client`](https://github.com/prakashgbid/caia-llm-client),
  [`caia-health`](https://github.com/prakashgbid/caia-health),
  [`caia-discord-alert`](https://github.com/prakashgbid/caia-discord-alert).
  Not pinned in the base `requirements.txt` / Docker image: `caia-llm-client`
  resolves its own `caia-safety` pin via a `.git`-suffixed URL, which pip
  treats as distinct from the non-`.git` URL used elsewhere and reports a
  false dependency conflict if both are installed in the same
  environment as the base deps — install `[integrations]` in its own venv
  if you need it.

## Development
```bash
pip install -e ".[dev]"
pytest --cov=app --cov-report=term-missing
```

## License
Apache-2.0 — see [LICENSE](LICENSE). Status: Alpha (external contributions
blocked until Stable v1.0.0 — see [CONTRIBUTING.md](CONTRIBUTING.md)).
