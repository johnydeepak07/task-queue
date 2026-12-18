# tests/test_api.py
import time
from fastapi.testclient import TestClient
from api.main import app
from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES, stream_key, DEAD_LETTER_STREAM

client = TestClient(app)


def setup_function():
    q = TaskQueue()
    for lane in LANES:
        q.r.delete(stream_key(lane))
    q.r.delete(DEAD_LETTER_STREAM)
    q._ensure_groups()


def test_health_reports_redis():
    r = client.get('/health')
    assert r.status_code == 200
    assert r.json()['redis'] == 'connected'


def test_submit_returns_202():
    r = client.post('/tasks', json={'handler': 'sort_numbers', 'lane': 'cpu', 'payload': {'n': 10}})
    assert r.status_code == 202
    assert 'task_id' in r.json()


def test_unknown_handler_returns_400():
    r = client.post('/tasks', json={'handler': 'nope', 'lane': 'cpu'})
    assert r.status_code == 400


def test_invalid_lane_returns_422():
    """Pydantic's Literal type rejects this before the handler runs."""
    r = client.post('/tasks', json={'handler': 'sort_numbers', 'lane': 'gpu'})
    assert r.status_code == 422


def test_stats_reflects_submission():
    client.post('/tasks', json={'handler': 'sort_numbers', 'lane': 'cpu'})
    stats = client.get('/queue/stats').json()
    assert stats['depths']['cpu'] == 1
    assert stats['total_queued'] == 1


def test_bulk_submits_count_tasks():
    r = client.post('/tasks/bulk?count=25', json={'handler': 'simulated_io', 'lane': 'io'})
    assert r.status_code == 202
    assert r.json()['submitted'] == 25
    assert client.get('/queue/stats').json()['depths']['io'] == 25


def test_bulk_caps_at_1000():
    r = client.post('/tasks/bulk?count=5000', json={'handler': 'sort_numbers', 'lane': 'cpu'})
    assert r.status_code == 400


def test_bulk_rejects_non_positive_count():
    r = client.post('/tasks/bulk?count=0', json={'handler': 'sort_numbers', 'lane': 'cpu'})
    assert r.status_code == 422


def test_dead_letter_endpoint_lists_failures():
    TaskQueue().dead_letter(Task(handler='always_fails', lane='cpu'), 'boom')
    body = client.get('/queue/dead-letter').json()
    assert body['count'] == 1
    assert body['tasks'][0]['failure_reason'] == 'boom'


def test_handlers_lists_dispatch_table():
    assert 'sort_numbers' in client.get('/handlers').json()['handlers']


def test_embedded_workers_drain_the_queue(monkeypatch):
    monkeypatch.setenv('EMBEDDED_WORKERS', '2')
    with TestClient(app) as embedded:
        embedded.post('/tasks/bulk?count=5', json={'handler': 'sort_numbers', 'lane': 'io'})

        deadline = time.time() + 10
        while time.time() < deadline:
            if embedded.get('/queue/stats').json()['total_queued'] == 0:
                break
            time.sleep(0.1)

        assert embedded.get('/queue/stats').json()['total_queued'] == 0


def test_metrics_endpoint_serves_prometheus_format():
    r = client.get('/metrics')
    assert r.status_code == 200
    assert 'tasks_processed_total' in r.text
    assert 'queue_depth{lane="cpu"}' in r.text
