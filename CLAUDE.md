# Relay: Durable Job Queue

Relay is a durable job queue (Redis streams broker, PostgreSQL store). `README.md` describes the design, configuration, delivery semantics and limitations; read it before starting work. Checks to run before a PR are in `.github/workflows/ci.yaml`.

## Agent skills

### Issue tracker

Issues live in this repo's GitHub Issues, managed with the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default vocabulary: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout. `CONTEXT.md` and `docs/adr/` do not exist yet; create them when a term or decision needs recording. See `docs/agents/domain.md`.
