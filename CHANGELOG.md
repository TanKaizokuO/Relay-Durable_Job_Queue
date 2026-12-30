# Changelog

## 0.2.0 (unreleased)

### Fixed

- A worker ran far fewer jobs at once than `--concurrency` asked for whenever the handler took time. The PostgreSQL pool was created without a size, so it got psycopg's small default, and each job holds a connection for as long as its handler runs. The pool is now sized from `--concurrency`.

  **How it was found:** by reviewing the v0.1.0 code, then confirmed with a test that starts slow jobs on one worker and counts how many run together. The test failed before the fix, and raising only the pool's maximum made it pass. The v0.1.0 benchmark used the `noop` handler, which returns at once, so it could not show the limit. With jobs of 50 to 200 ms and 250 offered per second, four workers went from about 118 to 246 completed jobs per second; see [`bench/RESULTS.md`](bench/RESULTS.md#slow-handler-before-and-after-the-pool-fix).

  **On upgrade:** each worker now holds more PostgreSQL connections. Check `max_connections` against [PostgreSQL connections](README.md#postgresql-connections) before upgrading a deployment with many workers or high concurrency.

### Added

- `--pool-size` (worker) and `RELAY_POOL_SIZE` to set the pool size.
- Versioned schema migrations, applied at startup. Databases created by v0.1.0 are upgraded in place.
- `delay:<min>-<max>` handler, and `--handler` and `--pool-size` options for `bench/run_local.py`, to benchmark with slow jobs.
