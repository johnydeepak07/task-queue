# api/main.py
import os
import time
import socket
import threading
from contextlib import asynccontextmanager
from typing import Literal
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES
from worker.handlers import HANDLERS
from worker.worker import Worker
from monitor.metrics import QUEUE_DEPTH, PENDING_DEPTH, DEAD_LETTER_DEPTH


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """
    EMBEDDED_WORKERS=N runs N workers as threads inside the API process, for
    hosts where a separate worker service costs money (Render has no free
    background-worker plan). Primary lanes rotate cpu, io, ml so every lane
    has a home worker; work-stealing still applies across all of them.
    """
    count = int(os.getenv('EMBEDDED_WORKERS', '0'))
    host = socket.gethostname()
    workers = [Worker(f'{host}-embedded-{i}', LANES[i % len(LANES)]) for i in range(count)]
    threads = [
        threading.Thread(target=w.run, kwargs={'handle_signals': False}, daemon=True)
        for w in workers
    ]
    for t in threads:
        t.start()

    yield

    for w in workers:
        w.stop()
    for t in threads:
        t.join(timeout=10)


app = FastAPI(
    title='Distributed Task Queue',
    description='Redis Streams task queue with work-stealing workers and Prometheus observability',
    version='1.0.0',
    lifespan=lifespan,
)

# Comma-separated, e.g. "https://task-queue.vercel.app,http://localhost:5173"
ALLOWED_ORIGINS = [o.strip() for o in os.getenv('ALLOWED_ORIGINS', '*').split(',') if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=['*'],
    allow_headers=['*'],
)

queue = TaskQueue()


class SubmitRequest(BaseModel):
    handler: str = Field(..., description='Handler name — see GET /handlers')
    lane: Literal['cpu', 'io', 'ml'] = 'cpu'
    payload: dict = Field(default_factory=dict)


class SubmitResponse(BaseModel):
    task_id: str
    message_id: str
    lane: str


def _require_known_handler(handler: str):
    if handler not in HANDLERS:
        raise HTTPException(400, f'Unknown handler. Available: {list(HANDLERS)}')


def _refresh_gauges() -> tuple[dict[str, int], dict[str, int]]:
    depths = queue.depths()
    pending = queue.pending_counts()
    for lane, depth in depths.items():
        QUEUE_DEPTH.labels(lane=lane).set(depth)
    for lane, count in pending.items():
        PENDING_DEPTH.labels(lane=lane).set(count)
    DEAD_LETTER_DEPTH.set(queue.dead_letter_count())
    return depths, pending


@app.post('/tasks', response_model=SubmitResponse, status_code=202)
def submit_task(req: SubmitRequest):
    """
    202 Accepted, not 200 OK. The task has been queued, not completed —
    200 would imply the work is done by the time this returns.
    """
    _require_known_handler(req.handler)

    task = Task(handler=req.handler, lane=req.lane, payload=req.payload)
    message_id = queue.enqueue(task)
    return SubmitResponse(task_id=task.task_id, message_id=message_id, lane=req.lane)


@app.post('/tasks/bulk', status_code=202)
def submit_bulk(req: SubmitRequest, count: int = Query(10, ge=1)):
    """Submit the same task N times — used to generate load for the dashboard demo."""
    if count > 1000:
        raise HTTPException(400, 'count capped at 1000 per request')
    _require_known_handler(req.handler)

    ids = []
    for _ in range(count):
        task = Task(handler=req.handler, lane=req.lane, payload=req.payload)
        ids.append(queue.enqueue(task))
    return {'submitted': len(ids), 'lane': req.lane}


@app.get('/queue/stats')
def queue_stats():
    """Everything the dashboard polls, in one round trip."""
    depths, pending = _refresh_gauges()
    return {
        'depths': depths,
        'pending': pending,
        'total_queued': sum(depths.values()),
        'dead_letter': queue.dead_letter_count(),
        'timestamp': time.time(),
    }


@app.get('/queue/dead-letter')
def dead_letter(limit: int = Query(20, ge=1, le=500)):
    tasks = queue.dead_letters(limit)
    return {'count': len(tasks), 'total': queue.dead_letter_count(), 'tasks': tasks}


@app.get('/handlers')
def list_handlers():
    return {'handlers': list(HANDLERS)}


@app.get('/metrics')
def metrics():
    _refresh_gauges()
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get('/health')
def health():
    try:
        queue.r.ping()
        return {'status': 'healthy', 'redis': 'connected'}
    except Exception as e:
        raise HTTPException(503, f'Redis unreachable: {e}')


@app.get('/')
def root():
    return {'service': 'task-queue-api', 'docs': '/docs', 'metrics': '/metrics'}
