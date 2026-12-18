# Demo transcript

A real run of the Compose stack under the project name `relay-demo` (`docker compose -p relay-demo up --build --detach --wait`), recorded on 2026-12-19 from a script that ran each command below and wrote its output unedited. Job ids and timestamps differ on every run. `created_at` and `completed_at` are Unix times.

What happens, in order:

1. A job with an idempotency key is enqueued twice; the second request returns the same id with `duplicate: true`. A `noop` worker completes it.
2. The four `noop` workers are stopped and replaced with one worker running `effect:20000`: each job is held for 20 s and then inserts a row in the `effects` table.
3. Three jobs are enqueued, and the worker is killed with `SIGKILL` while it holds them (status `running`).
4. A replacement worker starts. About 30 s after the kill, once the leases had gone without a heartbeat (`RELAY_VISIBILITY_MS`, 30 s), the reaper put the jobs back and the replacement finished them: `succeeded` with `attempts: 2`. The `effects` table has three rows for three distinct jobs, so no effect ran twice.
5. A poison job (the handler fails every time, `max_attempts` 3) is retried with backoff and ends `dead` with its error. It appears in `/dlq`, is replayed once (a second replay returns 409), and the copy fails again because its payload is unchanged.

Job ids used in later commands were captured by the script with `jq`. The only edit is this header; the transcript below is the script output as written. The script's `sleep` pauses (4 s, 45 s, 10 s, 10 s) are not shown.

```text
# Stack is up (compose project relay-demo)

$ docker compose -p relay-demo ps --format 'table {{.Service}}\t{{.Status}}'
SERVICE      STATUS
api          Up 57 seconds
grafana      Up About a minute
postgres     Up About a minute (healthy)
prometheus   Up About a minute
reaper       Up 57 seconds
redis        Up About a minute (healthy)
scheduler    Up 57 seconds
worker       Up 57 seconds
worker       Up 57 seconds
worker       Up 56 seconds
worker       Up 56 seconds

# 1. Enqueue a job with an idempotency key; repeat the request

$ curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{"priority": "high", "payload": {"hello": "world"}, "idempotency_key": "demo-1"}'; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","duplicate":false}

$ curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' -d '{"priority": "high", "payload": {"hello": "world"}, "idempotency_key": "demo-1"}'; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","duplicate":true}

$ curl -s localhost:8000/jobs/16699e2f-61b2-4d5a-a819-9b2c7aedc4d4; echo
{"id":"16699e2f-61b2-4d5a-a819-9b2c7aedc4d4","status":"succeeded","attempts":1,"error":null,"created_at":1797633178.2258503,"completed_at":1797633178.250338}

# 2. Replace the noop workers with one worker whose handler holds each job for 20 s, then writes an effect row

$ docker compose -p relay-demo stop worker 2>&1 | tail -4
 Container relay-demo-worker-2 Stopped 
 Container relay-demo-worker-4 Stopped 
 Container relay-demo-worker-1 Stopped 
 Container relay-demo-worker-3 Stopped 

$ docker compose -p relay-demo run -d --no-deps --name relay-demo-slow-worker worker python -m relay worker --handler effect:20000 --concurrency 4
 Container relay-demo-slow-worker Creating 
 Container relay-demo-slow-worker Created 
6ce41c010c94c48fa8ee211ca3f7d30b856caef4f2cb4e6ce71ba7bcf22fdfd4

# Three jobs enqueued: 8540a501-d3c9-4ccc-b3a1-f350f78acaec 8cd61cb6-c910-4038-9d71-de7113ddc3c6 6c565612-28df-4460-b71c-f4941c0fd357

$ curl -s localhost:8000/jobs/8540a501-d3c9-4ccc-b3a1-f350f78acaec; echo
{"id":"8540a501-d3c9-4ccc-b3a1-f350f78acaec","status":"running","attempts":1,"error":null,"created_at":1797633180.657501,"completed_at":null}

# 3. SIGKILL the worker while the jobs are running

$ docker kill -s KILL relay-demo-slow-worker
relay-demo-slow-worker

$ curl -s localhost:8000/jobs/8540a501-d3c9-4ccc-b3a1-f350f78acaec; echo
{"id":"8540a501-d3c9-4ccc-b3a1-f350f78acaec","status":"running","attempts":1,"error":null,"created_at":1797633180.657501,"completed_at":null}

# Start a replacement worker (effect:300). The reaper reclaims the lost jobs once they have been idle for RELAY_VISIBILITY_MS (30 s).

$ docker compose -p relay-demo run -d --no-deps --name relay-demo-fast-worker worker python -m relay worker --handler effect:300 --concurrency 4
time="2026-12-19T04:03:05+05:30" level=warning msg="Found orphan containers (relay-demo-slow-worker) for this project. If you removed or renamed this service in your compose file, you can run this command with the --remove-orphans flag to clean it up."
 Container relay-demo-fast-worker Creating 
 Container relay-demo-fast-worker Created 
b51ab8eef3fd73d4f26eb7fc355febc82e17f8465499832056eac0e93b95650f

$ curl -s localhost:8000/jobs/8540a501-d3c9-4ccc-b3a1-f350f78acaec; echo
{"id":"8540a501-d3c9-4ccc-b3a1-f350f78acaec","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.657501,"completed_at":1797633216.3171582}

$ curl -s localhost:8000/jobs/8cd61cb6-c910-4038-9d71-de7113ddc3c6; echo
{"id":"8cd61cb6-c910-4038-9d71-de7113ddc3c6","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.6732466,"completed_at":1797633216.3178046}

$ curl -s localhost:8000/jobs/6c565612-28df-4460-b71c-f4941c0fd357; echo
{"id":"6c565612-28df-4460-b71c-f4941c0fd357","status":"succeeded","attempts":2,"error":null,"created_at":1797633180.6882281,"completed_at":1797633216.3180635}

$ docker compose -p relay-demo exec -T postgres psql -U relay -c 'SELECT count(*) AS effect_rows, count(DISTINCT job_id) AS distinct_jobs FROM effects'
 effect_rows | distinct_jobs 
-------------+---------------
           3 |             3
(1 row)


# 4. A poison job: its payload makes the handler fail every time (max_attempts 3)

# Poison job enqueued: 361a33b5-f8bf-483d-aef4-4fe98cb3d8d1

$ curl -s localhost:8000/jobs/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1; echo
{"id":"361a33b5-f8bf-483d-aef4-4fe98cb3d8d1","status":"dead","attempts":3,"error":"poison job","created_at":1797633230.7561882,"completed_at":1797633232.04719}

$ curl -s localhost:8000/dlq; echo
[{"id":"361a33b5-f8bf-483d-aef4-4fe98cb3d8d1","error":"poison job","failed_at":1797633232.043815,"replayed_at":null}]

# 5. Replay it (the payload is unchanged, so the copy fails again)

$ curl -s -X POST localhost:8000/dlq/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1/replay; echo
{"id":"c28f638c-3bf5-5448-b325-3d1d5b2a5931"}

$ curl -s -X POST localhost:8000/dlq/361a33b5-f8bf-483d-aef4-4fe98cb3d8d1/replay; echo
{"detail":"Dead letter already replayed"}

$ curl -s localhost:8000/dlq | jq -c '.[] | {id, error}'
{"id":"c28f638c-3bf5-5448-b325-3d1d5b2a5931","error":"poison job"}
{"id":"361a33b5-f8bf-483d-aef4-4fe98cb3d8d1","error":"poison job"}

# 6. Metrics from the API process

$ curl -s localhost:8000/metrics | grep -E '^relay_(jobs_enqueued|jobs_finished|job_retries|dead_letters)_total'
relay_jobs_enqueued_total{queue="default"} 6.0
```
