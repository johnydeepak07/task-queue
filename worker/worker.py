# worker/worker.py
import os
import time
import signal
import socket
from typing import Optional
from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES, Lane
from taskqueue.config import MAX_RETRIES
from worker.handlers import HANDLERS
from monitor.metrics import (
    TASKS_PROCESSED, TASK_LATENCY, WORKER_IDLE,
    TASKS_STOLEN, TASKS_RECLAIMED, start_metrics_server,
)


class Worker:
    def __init__(self, worker_id: str, primary_lane: Lane = 'cpu', queue: Optional[TaskQueue] = None):
        if primary_lane not in LANES:
            raise ValueError(f'primary_lane must be one of {LANES}, got {primary_lane!r}')
        self.worker_id = worker_id
        self.primary_lane = primary_lane
        self.queue = queue or TaskQueue()
        self.running = False
        self._loops_since_reclaim = 0

    # ---------- lane ordering ----------

    def lane_order(self) -> list[Lane]:
        """Primary lane first, then the rest sorted by depth descending."""
        depths = self.queue.depths()
        others = sorted(
            (l for l in LANES if l != self.primary_lane),
            key=lambda l: depths[l],
            reverse=True,
        )
        return [self.primary_lane] + others

    # ---------- task execution ----------

    def execute(self, task: Task) -> tuple[bool, str]:
        handler = HANDLERS.get(task.handler)
        if handler is None:
            return False, f'unknown handler: {task.handler}'
        try:
            handler(task.payload)
            return True, ''
        except Exception as e:
            return False, f'{type(e).__name__}: {e}'

    def handle_failure(self, task: Task, reason: str):
        """Retry with exponential backoff, or dead-letter once retries are exhausted."""
        if task.retries < MAX_RETRIES:
            backoff = 2 ** task.retries
            time.sleep(min(backoff, 8))
            self.queue.retry(task)
        else:
            self.queue.dead_letter(task, reason)

    def process(self, lane: Lane, message_id: str, task: Task, stolen: bool):
        started = time.perf_counter()
        ok, reason = self.execute(task)
        elapsed = time.perf_counter() - started

        TASK_LATENCY.labels(lane=lane, handler=task.handler).observe(elapsed)

        if ok:
            TASKS_PROCESSED.labels(lane=lane, status='success').inc()
        else:
            TASKS_PROCESSED.labels(lane=lane, status='failed').inc()
            self.handle_failure(task, reason)

        if stolen:
            TASKS_STOLEN.labels(lane=lane).inc()

        # Acknowledge either way — the retry was re-enqueued as a new message,
        # so leaving the original unacked would double-process it.
        self.queue.ack(lane, message_id)

    # ---------- crash recovery ----------

    def reclaim_pass(self):
        """
        Periodically sweep for messages abandoned by dead workers.
        Runs every 50 loops rather than every loop — XAUTOCLAIM is more
        expensive than XLEN and stale messages are not urgent.
        """
        for lane in LANES:
            for message_id, task in self.queue.reclaim_stale(self.worker_id, lane):
                TASKS_RECLAIMED.labels(lane=lane).inc()
                self.process(lane, message_id, task, stolen=False)

    # ---------- main loop ----------

    def run_once(self) -> bool:
        """One pass over the lanes in priority order. Returns True if a task ran."""
        for idx, lane in enumerate(self.lane_order()):
            result = self.queue.claim(self.worker_id, lane, block_ms=50)
            if result:
                message_id, task = result
                self.process(lane, message_id, task, stolen=(idx > 0))
                return True
        return False

    def run(self, handle_signals: bool = True):
        """
        handle_signals=False is for running inside another process's thread
        (signal handlers can only be installed from the main thread); the
        owner calls stop() instead.
        """
        self.running = True
        if handle_signals:
            signal.signal(signal.SIGTERM, self._shutdown)
            signal.signal(signal.SIGINT, self._shutdown)

        print(f'[{self.worker_id}] started, primary lane = {self.primary_lane}', flush=True)

        while self.running:
            self._loops_since_reclaim += 1
            if self._loops_since_reclaim >= 50:
                self._loops_since_reclaim = 0
                self.reclaim_pass()

            if not self.run_once():
                WORKER_IDLE.inc()
                time.sleep(0.05)

        print(f'[{self.worker_id}] stopped cleanly', flush=True)

    def stop(self):
        """
        Finish the task in flight, then exit.
        Killing mid-task would leave the message unacked — recoverable,
        but a clean exit is better than relying on the reclaim path.
        """
        self.running = False

    def _shutdown(self, signum, frame):
        print(f'[{self.worker_id}] shutdown signal received', flush=True)
        self.stop()


if __name__ == '__main__':
    worker_id = os.getenv('WORKER_ID', f'{socket.gethostname()}-{os.getpid()}')
    primary = os.getenv('PRIMARY_LANE', 'cpu')
    metrics_port = int(os.getenv('METRICS_PORT', 8001))

    start_metrics_server(metrics_port)
    Worker(worker_id, primary).run()
