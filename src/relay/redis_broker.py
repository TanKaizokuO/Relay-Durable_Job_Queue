import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from typing import cast
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.typing import KeyT, StreamIdT

from relay.jobs import Delivery, Job, JobView, Priority, Status

_PRIORITIES = (Priority.HIGH, Priority.NORMAL, Priority.LOW)
_PROMOTION_BATCH = 100
_Text = str | bytes

# Persist JSON without decoding it in Lua (which can change numbers and empty arrays).
# Attempts and run_at are stored separately from the enqueue snapshot.
_SCHEDULE = """
local function schedule(held, index, sequence, queue, id, run_at)
    redis.call('INCR', sequence)
    local serial = redis.call('GET', sequence)
    -- Sorted-set ties are lexical; a fixed-width sequence preserves insertion order.
    local member = string.rep('0', 20 - #serial) .. serial .. ':' .. id
    redis.call('ZADD', held, run_at, member)
    redis.call('ZADD', index, 'LT', run_at, queue)
end
"""

_ENQUEUE = (
    _SCHEDULE
    + """
local key, stream, held, index, sequence, registry = unpack(KEYS)
local id, queue, priority, json, attempts, run_at, now, status = unpack(ARGV)
-- Register the queue even for a repeated id, so the reaper can always find it.
redis.call('SADD', registry, queue)
if redis.call('EXISTS', key) == 1 then return end
if status == 'queued' then
    redis.call('XADD', stream, '*', 'id', id)
else
    schedule(held, index, sequence, queue, id, run_at)
end
redis.call('HSET', key, 'job', json, 'attempts', attempts, 'run_at', run_at,
           'priority', priority, 'status', status, 'updated_at', now)
"""
)

_LEASE = """
local function lease(key, stream, entry, consumer, nonce, now, increment_attempts)
    local receipt = nonce .. ':' .. entry
    if increment_attempts then redis.call('HINCRBY', key, 'attempts', 1) end
    redis.call('HSET', key, 'status', 'running', 'receipt', receipt, 'entry', entry,
               'stream', stream, 'consumer', consumer, 'updated_at', now)
    local fields = redis.call('HMGET', key, 'job', 'attempts', 'run_at')
    return {receipt, unpack(fields)}
end

local function no_group(result)
    return string.sub(result.err, 1, 7) == 'NOGROUP'
end
"""

_DEQUEUE = (
    _LEASE
    + """
local group, consumer, job_prefix, nonce, now, wait = unpack(ARGV)
for _, stream in ipairs(KEYS) do
    local read = redis.pcall('XREADGROUP', 'GROUP', group, consumer, 'COUNT', 1,
                            'STREAMS', stream, '>')
    if read and read.err then
        if not no_group(read) then return read end
        redis.call('XGROUP', 'CREATE', stream, group, '0-0', 'MKSTREAM')
        read = redis.call('XREADGROUP', 'GROUP', group, consumer, 'COUNT', 1,
                          'STREAMS', stream, '>')
    end
    if read then
        local entry = read[1][2][1]
        local row = lease(job_prefix .. entry[2][2], stream, entry[1], consumer, nonce, now, true)
        return {'delivery', unpack(row)}
    end
end
local result = {'idle'}
if wait == '1' then
    -- Snapshot tails in the same operation as the empty read. A subsequent blocking
    -- XREAD wakes us even if a producer enqueued before that blocking call started.
    for _, stream in ipairs(KEYS) do
        local tail = redis.call('XREVRANGE', stream, '+', '-', 'COUNT', 1)
        result[#result + 1] = tail[1] and tail[1][1] or '0-0'
    end
end
return result
"""
)

_RECLAIM = (
    _LEASE
    + """
local group, consumer, job_prefix, nonce, now, idle, cursor, count = unpack(ARGV)
local stream = KEYS[1]
local claimed = redis.pcall('XAUTOCLAIM', stream, group, consumer, idle, cursor, 'COUNT', count)
if claimed.err then
    if no_group(claimed) then return {'0-0', {}} end
    return claimed
end
local deliveries = {}
for _, entry in ipairs(claimed[2]) do
    local key = job_prefix .. entry[2][2]
    deliveries[#deliveries + 1] = lease(key, stream, entry[1], consumer, nonce, now, false)
end
return {claimed[1], deliveries}
"""
)

_OWNER = """
local function owned_entry(key, stream, receipt, consumer)
    local state = redis.call('HMGET', key, 'stream', 'receipt', 'consumer', 'entry')
    if state[1] == stream and state[2] == receipt and state[3] == consumer then
        return state[4]
    end
end
"""

_HEARTBEAT = (
    _OWNER
    + """
local key, stream = unpack(KEYS)
local group, receipt, consumer = unpack(ARGV)
local entry = owned_entry(key, stream, receipt, consumer)
if not entry then return 0 end
local claimed = redis.pcall('XCLAIM', stream, group, consumer, 0, entry, 'IDLE', 0, 'JUSTID')
if claimed.err then
    -- A lost consumer group means the lease is gone too.
    if string.sub(claimed.err, 1, 7) == 'NOGROUP' then return 0 end
    return claimed
end
return 1
"""
)

_SETTLE = (
    _SCHEDULE
    + _OWNER
    + """
local key, stream, held, index, sequence = unpack(KEYS)
local group, receipt, consumer, status, error, now, run_at, queue, id, refund = unpack(ARGV)
local entry = owned_entry(key, stream, receipt, consumer)
if not entry then return end
if status == 'scheduled' then
    schedule(held, index, sequence, queue, id, run_at)
    redis.call('HSET', key, 'run_at', run_at)
    if refund == '1' then redis.call('HINCRBY', key, 'attempts', -1) end
elseif status == 'queued' then
    redis.call('XADD', stream, '*', 'id', id)
    redis.call('HSET', key, 'run_at', now)
    if refund == '1' then redis.call('HINCRBY', key, 'attempts', -1) end
else
    redis.call('HSET', key, 'completed_at', now)
    if status == 'dead' then redis.call('HSET', key, 'error', error) end
end
redis.call('HSET', key, 'status', status, 'updated_at', now)
redis.call('HDEL', key, 'receipt', 'entry', 'stream', 'consumer')
redis.call('XACK', stream, group, entry)
redis.call('XDEL', stream, entry)
"""
)

_PROMOTE = """
local index = KEYS[1]
local queue_prefix, job_prefix, now, limit = unpack(ARGV)
local queues = redis.call('ZRANGEBYSCORE', index, '-inf', now, 'LIMIT', 0, limit)
local moved = 0
for _, queue in ipairs(queues) do
    local base = queue_prefix .. queue .. ':'
    local held = base .. 'scheduled'
    local due = redis.call('ZRANGEBYSCORE', held, '-inf', now, 'LIMIT', 0, limit - moved)
    for _, member in ipairs(due) do
        local id = string.match(member, ':(.+)$')
        local key = job_prefix .. id
        local priority = redis.call('HGET', key, 'priority')
        redis.call('XADD', base .. priority, '*', 'id', id)
        redis.call('HSET', key, 'status', 'queued', 'updated_at', now)
        redis.call('ZREM', held, member)
        moved = moved + 1
    end
    local first = redis.call('ZRANGE', held, 0, 0, 'WITHSCORES')
    if first[2] then
        redis.call('ZADD', index, first[2], queue)
    else
        redis.call('ZREM', index, queue)
    end
    if moved == tonumber(limit) then break end
end
return moved
"""

_DEPTH = """
local depth = 0
for _, stream in ipairs(KEYS) do
    local length = redis.call('XLEN', stream)
    if length > 0 then
        -- Settled entries are deleted; only ready and pending entries remain.
        local pending = redis.pcall('XPENDING', stream, ARGV[1])
        if pending.err and string.sub(pending.err, 1, 7) ~= 'NOGROUP' then return pending end
        depth = depth + length - (pending[1] or 0)
    end
end
return depth
"""


def _text(value: _Text) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _job(json: _Text, attempts: _Text, run_at: _Text) -> Job:
    return Job.model_validate_json(json).model_copy(
        update={"attempts": int(attempts), "run_at": float(run_at)}
    )


def _delivery(row: list[_Text], queue: str, consumer: str, now: float) -> Delivery:
    receipt, json, attempts, run_at = row
    return Delivery(_job(json, attempts, run_at), _text(receipt), queue, consumer, now)


class RedisStreamsBroker:
    """At-least-once broker for a standalone Redis 7+ instance.

    All clients of a prefix must use the same consumer group. Enable AOF on Redis:
    snapshot-only persistence can lose accepted jobs and lease changes on restart.
    Even with AOF, the fsync policy determines how many recent writes can be lost.
    """

    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str = "relay",
        clock: Callable[[], float] = time.time,
        group: str = "relay",
    ) -> None:
        self._redis = redis
        self._clock = clock
        self._group = group
        self._queue_prefix = f"{prefix}:"
        self._job_prefix = f"{prefix}:job:"
        self._schedule_index = f"{prefix}:scheduled-queues"
        self._schedule_sequence = f"{prefix}:schedule-sequence"
        self._queue_registry = f"{prefix}:queues"
        self._enqueue = redis.register_script(_ENQUEUE)
        self._dequeue = redis.register_script(_DEQUEUE)
        self._reclaim = redis.register_script(_RECLAIM)
        self._heartbeat = redis.register_script(_HEARTBEAT)
        self._settle = redis.register_script(_SETTLE)
        self._promote = redis.register_script(_PROMOTE)
        self._depth = redis.register_script(_DEPTH)

    def now(self) -> float:
        return self._clock()

    def _stream(self, queue: str, priority: Priority) -> str:
        return f"{self._queue_prefix}{queue}:{priority}"

    def _streams(self, queue: str) -> list[str]:
        return [self._stream(queue, priority) for priority in _PRIORITIES]

    def _job_keys(self, job_id: UUID, queue: str, priority: Priority) -> list[str]:
        return [
            f"{self._job_prefix}{job_id}",
            self._stream(queue, priority),
            f"{self._queue_prefix}{queue}:scheduled",
            self._schedule_index,
            self._schedule_sequence,
        ]

    async def enqueue(self, job: Job) -> None:
        now = self.now()
        status = Status.QUEUED if job.run_at <= now else Status.SCHEDULED
        await self._enqueue(
            keys=[*self._job_keys(job.id, job.queue, job.priority), self._queue_registry],
            args=[
                str(job.id),
                job.queue,
                job.priority,
                job.model_dump_json(),
                job.attempts,
                job.run_at,
                now,
                status,
            ],
        )

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None:
        streams = self._streams(queue)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + block_ms / 1000
        nonce = uuid4().hex
        while True:
            now = self.now()
            kind, *result = cast(
                list[_Text],
                await self._dequeue(
                    keys=streams,
                    args=[self._group, consumer, self._job_prefix, nonce, now, int(block_ms > 0)],
                ),
            )
            if _text(kind) == "delivery":
                return _delivery(result, queue, consumer, now)
            remaining = deadline - loop.time()
            if block_ms <= 0 or remaining <= 0:
                return None
            # XREAD only wakes waiters; the script still acquires a single entry
            # atomically and always rechecks high priority first.
            tails: dict[KeyT, StreamIdT] = dict(zip(streams, map(_text, result), strict=True))
            if not await self._redis.xread(tails, count=1, block=math.ceil(remaining * 1000)):
                return None

    async def ack(self, delivery: Delivery) -> None:
        await self._finish(delivery, Status.SUCCEEDED)

    async def retry(
        self, delivery: Delivery, delay_s: float, *, refund_attempt: bool = False
    ) -> None:
        await self._finish(
            delivery, Status.SCHEDULED, delay_s=delay_s, refund_attempt=refund_attempt
        )

    async def dead(self, delivery: Delivery, error: str) -> None:
        await self._finish(delivery, Status.DEAD, error=error)

    async def release(self, delivery: Delivery, *, refund_attempt: bool = False) -> None:
        await self._finish(delivery, Status.QUEUED, refund_attempt=refund_attempt)

    async def _finish(
        self,
        delivery: Delivery,
        status: Status,
        *,
        delay_s: float = 0,
        error: str = "",
        refund_attempt: bool = False,
    ) -> None:
        job = delivery.job
        now = self.now()
        await self._settle(
            keys=self._job_keys(job.id, delivery.queue, job.priority),
            args=[
                self._group,
                delivery.receipt,
                delivery.consumer,
                status,
                error,
                now,
                now + delay_s,
                delivery.queue,
                str(job.id),
                int(refund_attempt),
            ],
        )

    async def heartbeat(self, delivery: Delivery) -> bool:
        held = await self._heartbeat(
            keys=[
                f"{self._job_prefix}{delivery.job.id}",
                self._stream(delivery.queue, delivery.job.priority),
            ],
            args=[self._group, delivery.receipt, delivery.consumer],
        )
        return bool(held)

    async def promote_due(self) -> int:
        total = 0
        now = self.now()
        while True:
            moved = cast(
                int,
                await self._promote(
                    keys=[self._schedule_index],
                    args=[self._queue_prefix, self._job_prefix, now, _PROMOTION_BATCH],
                ),
            )
            total += moved
            if moved < _PROMOTION_BATCH:
                return total

    async def reclaim_stale(
        self, queue: str, consumer: str, *, min_idle_ms: int, count: int = 100
    ) -> list[Delivery]:
        deliveries: list[Delivery] = []
        now = self.now()
        for stream in self._streams(queue):
            cursor = "0-0"
            while len(deliveries) < count:
                next_cursor, rows = cast(
                    tuple[_Text, list[list[_Text]]],
                    await self._reclaim(
                        keys=[stream],
                        args=[
                            self._group,
                            consumer,
                            self._job_prefix,
                            uuid4().hex,
                            now,
                            min_idle_ms,
                            cursor,
                            count - len(deliveries),
                        ],
                    ),
                )
                deliveries.extend(_delivery(row, queue, consumer, now) for row in rows)
                cursor = _text(next_cursor)
                if cursor == "0-0":
                    break
        return deliveries

    async def get(self, job_id: UUID) -> JobView | None:
        json, attempts, run_at, status, error, updated_at, completed_at = await cast(
            Awaitable[list[_Text | None]],
            self._redis.hmget(
                f"{self._job_prefix}{job_id}",
                ["job", "attempts", "run_at", "status", "error", "updated_at", "completed_at"],
            ),
        )
        if json is None:
            return None
        assert attempts is not None and run_at is not None
        assert status is not None and updated_at is not None
        return JobView(
            job=_job(json, attempts, run_at),
            status=Status(_text(status)),
            error=_text(error) if error is not None else None,
            updated_at=float(updated_at),
            completed_at=float(completed_at) if completed_at is not None else None,
        )

    async def depth(self, queue: str) -> int:
        return cast(int, await self._depth(keys=self._streams(queue), args=[self._group]))

    async def queues(self) -> list[str]:
        members = await cast(Awaitable[set[_Text]], self._redis.smembers(self._queue_registry))
        return sorted(_text(member) for member in members)
