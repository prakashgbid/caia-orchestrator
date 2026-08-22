# Contributing to caia-orchestrator

Thank you for your interest in **caia-orchestrator**, the Python/FastAPI
service that owns the code-driven dispatch flow for the **CAIA** platform
(5 scheduler loops + Postgres/Redis locking, LLM used only as narrow leaf
decisions).

## Project status: Alpha

This project is currently in **alpha**. It was extracted from the CAIA
platform monorepo as a shared service and is still stabilizing its public
API (STOL-1138 / STOL-1210).

## Contribution policy (core team only)

During the alpha phase, **contributions are limited to the core team**.
External pull requests will not be accepted until the project reaches the
**Stable v1.0.0** milestone defined below.

This restriction exists so we can iterate quickly on the API surface without
breaking external consumers, and so we can establish the quality bar and
release process before opening the project to broader participation.

## Stable v1.0.0 milestone

The alpha phase ends and external contributions will be accepted once **all**
of the following criteria are met:

1. **No breaking changes for 30 consecutive days** on the `main` branch.
2. **Test coverage above 80%**, measured by `pytest --cov=app`.
3. **At least one confirmed external consumer** successfully using the service
   in a non-trivial integration.
4. **A clean SAST scan** with no untriaged high or critical findings.
5. **Documentation reviewed** by at least one core team member and published
   alongside the release.
6. **Issue tracker open for 14 or more days** with triage guidelines in place.

Once these criteria are satisfied, this document will be updated to describe
the external contribution workflow (fork, branch, test, PR template, review
process).

## Development setup

```bash
python -m pip install --upgrade pip
pip install -e ".[dev]"
pytest --cov=app --cov-report=term-missing
```

Requirements:

- Python >= 3.11
- Postgres 15+ (dispatch lock storage)
- Redis (leases + circuit breaker state)
- Kafka (optional locally; degrades gracefully if unreachable)
- [FastAPI](https://fastapi.tiangolo.com/) + [APScheduler](https://apscheduler.readthedocs.io/)
- Apache-2.0 license compliance for all contributions

## Contact

Questions from the core team can be raised in the CAIA platform's internal
channels. Security-related reports must follow the process in `SECURITY.md`.
