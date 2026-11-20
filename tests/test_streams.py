# tests/test_streams.py
import pytest
from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES, stream_key, DEAD_LETTER_STREAM


@pytest.fixture
def q():
    queue = TaskQueue()
    for lane in LANES:
        queue.r.delete(stream_key(lane))
    queue.r.delete(DEAD_LETTER_STREAM)
    queue._ensure_groups()
    return queue


def test_enqueue_increases_depth(q):
    q.enqueue(Task(handler='sort_numbers', lane='cpu', payload={'n': 10}))
    assert q.depths()['cpu'] == 1


def test_claim_returns_the_task(q):
    original = Task(handler='simulated_io', lane='io', payload={'seconds': 0.01})
    q.enqueue(original)
    claimed = q.claim('w1', 'io', block_ms=200)
    assert claimed is not None
    _mid, task = claimed
    assert task.task_id == original.task_id
    assert task.payload == original.payload


def test_claim_returns_none_on_empty_lane(q):
    assert q.claim('w1', 'ml', block_ms=50) is None


def test_pending_clears_on_ack(q):
    q.enqueue(Task(handler='sort_numbers', lane='cpu'))
    mid, _task = q.claim('w1', 'cpu', block_ms=200)
    assert q.pending_counts()['cpu'] == 1
    q.ack('cpu', mid)
    assert q.pending_counts()['cpu'] == 0


def test_ack_removes_message_from_depth(q):
    """Without this, XLEN never falls and the backlog looks permanent."""
    q.enqueue(Task(handler='sort_numbers', lane='cpu'))
    mid, _task = q.claim('w1', 'cpu', block_ms=200)
    q.ack('cpu', mid)
    assert q.depths()['cpu'] == 0


def test_unacked_task_stays_pending(q):
    """This is the crash-recovery guarantee, asserted."""
    q.enqueue(Task(handler='sort_numbers', lane='cpu'))
    q.claim('crashed-worker', 'cpu', block_ms=200)
    # No ack — simulating a crash
    assert q.pending_counts()['cpu'] == 1


def test_reclaim_recovers_abandoned_task(q):
    original = Task(handler='sort_numbers', lane='cpu')
    q.enqueue(original)
    q.claim('crashed-worker', 'cpu', block_ms=200)

    reclaimed = q.reclaim_stale('rescuer', 'cpu', min_idle_ms=0)
    assert [t.task_id for _mid, t in reclaimed] == [original.task_id]

    q.ack('cpu', reclaimed[0][0])
    assert q.pending_counts()['cpu'] == 0


def test_reclaim_ignores_recently_claimed_tasks(q):
    q.enqueue(Task(handler='sort_numbers', lane='cpu'))
    q.claim('busy-worker', 'cpu', block_ms=200)
    assert q.reclaim_stale('rescuer', 'cpu', min_idle_ms=60_000) == []


def test_retry_increments_counter(q):
    task = Task(handler='always_fails', lane='cpu')
    q.retry(task)
    _mid, requeued = q.claim('w1', 'cpu', block_ms=200)
    assert requeued.retries == 1


def test_dead_letter_records_reason(q):
    q.dead_letter(Task(handler='always_fails', lane='cpu'), 'max_retries_exceeded')
    letters = q.dead_letters()
    assert len(letters) == 1
    assert letters[0]['failure_reason'] == 'max_retries_exceeded'
    assert q.dead_letter_count() == 1
