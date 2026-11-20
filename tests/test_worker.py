# tests/test_worker.py
import pytest
import worker.worker as worker_module
from worker.worker import Worker
from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES, stream_key, DEAD_LETTER_STREAM
from taskqueue.config import MAX_RETRIES


@pytest.fixture
def clean_queue():
    q = TaskQueue()
    for lane in LANES:
        q.r.delete(stream_key(lane))
    q.r.delete(DEAD_LETTER_STREAM)
    q._ensure_groups()
    return q


@pytest.fixture
def no_backoff(monkeypatch):
    monkeypatch.setattr(worker_module.time, 'sleep', lambda _s: None)


def test_lane_order_puts_primary_first(clean_queue):
    w = Worker('w1', primary_lane='cpu')
    assert w.lane_order()[0] == 'cpu'


def test_lane_order_prefers_deepest_backlog(clean_queue):
    for _ in range(5):
        clean_queue.enqueue(Task(handler='simulated_io', lane='io'))
    clean_queue.enqueue(Task(handler='simulated_inference', lane='ml'))

    w = Worker('w1', primary_lane='cpu')
    order = w.lane_order()
    assert order[0] == 'cpu'        # primary always first
    assert order[1] == 'io'         # deepest backlog next
    assert order[2] == 'ml'


def test_rejects_invalid_primary_lane(clean_queue):
    with pytest.raises(ValueError):
        Worker('w1', primary_lane='gpu')


def test_execute_success():
    w = Worker('w1')
    ok, reason = w.execute(Task(handler='sort_numbers', payload={'n': 50}))
    assert ok is True
    assert reason == ''


def test_execute_reports_handler_error():
    w = Worker('w1')
    ok, reason = w.execute(Task(handler='always_fails'))
    assert ok is False
    assert 'RuntimeError' in reason


def test_execute_rejects_unknown_handler():
    w = Worker('w1')
    ok, reason = w.execute(Task(handler='does_not_exist'))
    assert ok is False
    assert 'unknown handler' in reason


def test_idle_worker_steals_from_backlogged_lane(clean_queue):
    clean_queue.enqueue(Task(handler='sort_numbers', lane='io', payload={'n': 10}))
    w = Worker('cpu-worker', primary_lane='cpu', queue=clean_queue)

    assert w.run_once() is True
    assert clean_queue.depths()['io'] == 0
    assert clean_queue.pending_counts()['io'] == 0


def test_successful_task_is_acked(clean_queue):
    clean_queue.enqueue(Task(handler='sort_numbers', lane='cpu', payload={'n': 10}))
    w = Worker('w1', primary_lane='cpu', queue=clean_queue)
    w.run_once()
    assert clean_queue.depths()['cpu'] == 0
    assert clean_queue.pending_counts()['cpu'] == 0


def test_failed_task_is_requeued_with_retry_count(clean_queue, no_backoff):
    clean_queue.enqueue(Task(handler='always_fails', lane='cpu'))
    w = Worker('w1', primary_lane='cpu', queue=clean_queue)
    w.run_once()

    # Original acked, exactly one fresh copy queued
    assert clean_queue.pending_counts()['cpu'] == 0
    _mid, requeued = clean_queue.claim('inspector', 'cpu', block_ms=200)
    assert requeued.retries == 1


def test_task_is_dead_lettered_after_max_retries(clean_queue, no_backoff):
    clean_queue.enqueue(Task(handler='always_fails', lane='cpu'))
    w = Worker('w1', primary_lane='cpu', queue=clean_queue)

    for _ in range(MAX_RETRIES + 1):
        assert w.run_once() is True

    assert w.run_once() is False
    letters = clean_queue.dead_letters()
    assert len(letters) == 1
    assert letters[0]['retries'] == str(MAX_RETRIES)
    assert 'RuntimeError' in letters[0]['failure_reason']


def test_reclaim_pass_finishes_abandoned_task(clean_queue, monkeypatch):
    clean_queue.enqueue(Task(handler='sort_numbers', lane='ml', payload={'n': 10}))
    clean_queue.claim('crashed-worker', 'ml', block_ms=200)

    original = clean_queue.reclaim_stale
    monkeypatch.setattr(
        clean_queue, 'reclaim_stale',
        lambda worker_id, lane: original(worker_id, lane, min_idle_ms=0),
    )
    Worker('rescuer', primary_lane='cpu', queue=clean_queue).reclaim_pass()

    assert clean_queue.pending_counts()['ml'] == 0
    assert clean_queue.depths()['ml'] == 0
