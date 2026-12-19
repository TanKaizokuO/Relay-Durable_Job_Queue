# Relay completion plan

Status of the gaps found in an audit of `main` at `6db8585` (2026-12-18). The audit covered the code, the tests, CI, the README and the repository contents. The work is on the branch `finish/completion-gaps`. Paths are relative to the repository root. Each gap is marked **done** (with its commit), **documented** (kept as a stated limitation) or **not done**.

## Audit baseline

On `main` all lint, format, type and test checks passed (79 tests, 94% coverage) and CI was green. Running the compose stack found the real problems:

- A worker with a backlog of slow jobs lost the leases of the jobs it held but had not started, so the reaper dead-lettered jobs that never ran (R1).
- A Redis restart killed every worker, and compose had no restart policy (R2).
- The reaper only watched the default queue (R3).
- The README had no demo, no Configuration section and no Limitations section (R4, R5).

## Gap status

| ID | Gap | Status | Commit |
|---|---|---|---|
| R1 | Prefetched jobs were leased but not heartbeated, so the reaper reclaimed and dead-lettered jobs that had never run | done | `a9bc928` |
| R2 | A Redis or PostgreSQL connection error stopped workers, reaper, scheduler or API, and compose had no restart policy | done | `e8c3033`, `3d1def8`, `afe25cc`; README rows in `5e73d61` |
| R3 | The reaper only watched `RELAY_QUEUE`; a crash on any other queue was never recovered | done | `b6788e1`, `982d7c5` |
| R4 | No demo in the README | done | `fc2655f` (`docs/demo.md`, README Demo section), `771f656` |
| R5 | README lacked Configuration and Limitations sections and had an incorrect Redis restart claim | done | `771f656` |
| R6 | Private planning notes in the public repository | done: private planning notes removed | `02f9235` |
| R7 | The dead-letter row was written after the job was marked dead, so a failure could lose it from `/dlq` | done | `3065fa1` |
| R8 | DLQ replay marked the letter replayed before enqueueing, so a failed enqueue made it unreplayable | done | `af8a63f` |
| R9 | The idempotency key was claimed before the enqueue succeeded, so a failed enqueue poisoned the key for 24 h | done | `af8a63f` |
| R10 | Job hashes and completion rows are never expired, so Redis memory grows without bound | documented (README Limitations) | `771f656` |
| R11 | Worker timeout, rate limit and burst were not configurable | done: `RELAY_JOB_TIMEOUT_S`, `RELAY_RATE_LIMIT`, `RELAY_RATE_BURST`, `worker --timeout`, `api --rate`, `api --burst` | `982d7c5` |
| R12 | The reaper had no metrics endpoint, so jobs it dead-lettered were not counted | done: `reaper --metrics-port`, scraped by Prometheus | `982d7c5`, `715af85` |
| R13 | `cli.run()` (service wiring) had no test | done: smoke tests start each subcommand | `e96dabf` |
| R14 | The chaos tests killed workers on an instant handler and did not cover retry or dead-letter across processes | done: mid-job kills with `effect:<ms>` and poison jobs | `e96dabf` |
| R15 | CI did not build the image or wheel; images were unpinned | done | `715af85` |
| R16 | The benchmark was run once on host processes, not under compose, and the breaking point was not reached | not done: the existing caveat in `bench/RESULTS.md` stays | none |
| R17 | `CLAUDE.md` and `docs/agents/domain.md` pointed at `CONTEXT.md` and `docs/adr/`, which do not exist | done | `02f9235` |
| R18 | No tag or release | done: [v0.1.0](https://github.com/TanKaizokuO/Relay-Durable_Job_Queue/releases/tag/v0.1.0) is tagged and released | none |

## Verification

The checks in `.github/workflows/ci.yaml` were run on the final commit of the branch: lint, format check, strict type check, `docker compose config`, the coverage-gated test run, the chaos tests, `uv build` and `docker build`. The output is in the pull request description.

To re-run the changed checks locally:

```bash
uv run --locked ruff check . && uv run --locked ruff format --check . && uv run --locked mypy --strict
bash tests/run-with-services.sh uv run --locked pytest --cov=relay --cov-fail-under=85
bash tests/run-with-services.sh uv run --locked pytest -m chaos -s
```
