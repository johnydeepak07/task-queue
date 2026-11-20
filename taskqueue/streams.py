# taskqueue/streams.py
import redis
import time
from typing import Optional
from taskqueue.config import REDIS_URL, CONSUMER_GROUP, CLAIM_TIMEOUT_MS
from taskqueue.models import Task, Lane, LANES, stream_key, DEAD_LETTER_STREAM


class TaskQueue:
    def __init__(self, url: str = REDIS_URL, client: Optional[redis.Redis] = None):
        # decode_responses=True makes redis-py return str instead of bytes.
        # Without it every field comes back as b'...' and comparisons fail silently.
        self.r = client or redis.from_url(url, decode_responses=True)
        self._ensure_groups()

    def _ensure_groups(self):
        """
        Create the consumer group on each lane stream.
        MKSTREAM creates the stream itself if it doesn't exist yet.
        BUSYGROUP means the group is already there, which is fine on restart.
        """
        for lane in LANES:
            try:
                self.r.xgroup_create(stream_key(lane), CONSUMER_GROUP, id='$', mkstream=True)
            except redis.exceptions.ResponseError as e:
                if 'BUSYGROUP' not in str(e):
                    raise

    # ---------- producer side ----------

    def enqueue(self, task: Task) -> str:
        return self.r.xadd(stream_key(task.lane), task.to_redis_fields())

    # ---------- consumer side ----------

    def claim(self, worker_id: str, lane: Lane, block_ms: int = 100) -> Optional[tuple[str, Task]]:
        """
        Claim one undelivered message from a lane.
        Returns (message_id, Task) or None if the lane is empty.
        """
        result = self.r.xreadgroup(
            CONSUMER_GROUP, worker_id,
            {stream_key(lane): '>'},
            count=1, block=block_ms
        )
        if not result:
            return None
        _stream, messages = result[0]
        if not messages:
            return None
        message_id, fields = messages[0]
        return message_id, Task.from_redis_fields(fields)

    def ack(self, lane: Lane, message_id: str):
        """
        XACK only clears the Pending Entries List; the entry itself stays in the
        stream and XLEN would never fall. Deleting it keeps depths() an honest
        backlog count for the dashboard, the benchmark, and work-stealing.
        """
        key = stream_key(lane)
        pipe = self.r.pipeline()
        pipe.xack(key, CONSUMER_GROUP, message_id)
        pipe.xdel(key, message_id)
        pipe.execute()

    def reclaim_stale(
        self, worker_id: str, lane: Lane, count: int = 10, min_idle_ms: int = CLAIM_TIMEOUT_MS,
    ) -> list[tuple[str, Task]]:
        """
        Reclaim messages that were delivered to a worker that never acknowledged them.
        This is what recovers work from a crashed worker.
        """
        # Redis 7+ returns (cursor, messages, deleted_ids); 6.2 returns (cursor, messages).
        response = self.r.xautoclaim(
            stream_key(lane), CONSUMER_GROUP, worker_id,
            min_idle_time=min_idle_ms, count=count
        )
        messages = response[1]
        return [(mid, Task.from_redis_fields(f)) for mid, f in messages if f]

    # ---------- failure handling ----------

    def retry(self, task: Task):
        """Re-enqueue with an incremented retry counter."""
        task.retries += 1
        self.enqueue(task)

    def dead_letter(self, task: Task, reason: str):
        fields = task.to_redis_fields()
        fields['failure_reason'] = reason
        fields['failed_at'] = str(time.time())
        self.r.xadd(DEAD_LETTER_STREAM, fields)

    # ---------- introspection ----------

    def depths(self) -> dict[str, int]:
        """Current message count per lane. Drives the dashboard and work-stealing."""
        return {lane: self.r.xlen(stream_key(lane)) for lane in LANES}

    def pending_counts(self) -> dict[str, int]:
        """Messages claimed but not yet acknowledged, per lane."""
        out = {}
        for lane in LANES:
            info = self.r.xpending(stream_key(lane), CONSUMER_GROUP)
            out[lane] = info['pending'] if info else 0
        return out

    def dead_letters(self, limit: int = 20) -> list[dict]:
        msgs = self.r.xrange(DEAD_LETTER_STREAM, count=limit)
        return [{'id': mid, **fields} for mid, fields in msgs]

    def dead_letter_count(self) -> int:
        return self.r.xlen(DEAD_LETTER_STREAM)
