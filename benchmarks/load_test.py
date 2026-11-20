# benchmarks/load_test.py
"""
Throughput benchmark.

Against workers you started yourself (the manual 1 → 2 → 4 procedure):
    python -m benchmarks.load_test --n 500

Spawning the workers itself and printing the README table:
    python -m benchmarks.load_test --n 500 --workers 1 2 4
"""
import os
import sys
import time
import signal
import argparse
import subprocess
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from taskqueue.streams import TaskQueue
from taskqueue.models import Task, LANES, stream_key

ROOT = Path(__file__).resolve().parent.parent
OUTPUTS = ROOT / 'outputs'
POLL_S = 0.1
TIMEOUT_S = 300


def default_payload(lane: str) -> dict:
    return {'n': 5000} if lane == 'cpu' else {'seconds': 0.1}


def reset_lanes(q: TaskQueue):
    for lane in LANES:
        q.r.delete(stream_key(lane))
    q._ensure_groups()


def run(q: TaskQueue, n: int, lane: str, handler: str, payload: dict) -> dict:
    start = time.perf_counter()
    for _ in range(n):
        q.enqueue(Task(handler=handler, lane=lane, payload=payload))
    submit_elapsed = time.perf_counter() - start

    depths, timestamps = [], []
    while True:
        total = sum(q.depths().values())
        depths.append(total)
        timestamps.append(time.perf_counter() - start)
        if total == 0:
            break
        if timestamps[-1] > TIMEOUT_S:
            print('Timed out after 5 minutes — are workers running?')
            break
        time.sleep(POLL_S)

    elapsed = timestamps[-1]
    return {
        'submit_s': submit_elapsed,
        'enqueue_rate': n / submit_elapsed,
        'elapsed_s': elapsed,
        'throughput': n / elapsed,
        'timestamps': timestamps,
        'depths': depths,
    }


def spawn_workers(count: int, lane: str) -> list[subprocess.Popen]:
    procs = []
    for i in range(count):
        env = {
            **os.environ,
            'PRIMARY_LANE': lane,
            'WORKER_ID': f'bench-{i}',
            'METRICS_PORT': str(9100 + i * 5),
        }
        procs.append(subprocess.Popen(
            [sys.executable, '-m', 'worker.worker'],
            cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))
    time.sleep(2)  # let every worker connect and enter its loop
    return procs


def stop_workers(procs: list[subprocess.Popen]):
    for p in procs:
        p.send_signal(signal.SIGTERM)
    for p in procs:
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()


def report(result: dict, n: int, label: str = ''):
    prefix = f'[{label}] ' if label else ''
    print(f"{prefix}Submitted {n} tasks in {result['submit_s']:.2f}s "
          f"({result['enqueue_rate']:.0f} enqueues/sec)")
    print(f"{prefix}Drained in {result['elapsed_s']:.2f}s ({result['throughput']:.1f} tasks/sec)")


def plot(series: list[tuple[str, dict]], n: int, handler: str, lane: str, out: Path):
    OUTPUTS.mkdir(exist_ok=True)
    plt.figure(figsize=(9, 5))
    for label, result in series:
        plt.plot(result['timestamps'], result['depths'], linewidth=2, label=label)
    plt.xlabel('Seconds since first submission')
    plt.ylabel('Tasks remaining')
    plt.title(f'Drain curve — {n} × {handler} on {lane} lane')
    plt.grid(alpha=0.3)
    if len(series) > 1:
        plt.legend()
    plt.tight_layout()
    plt.savefig(out, dpi=150)
    print(f'Chart saved to {out.relative_to(ROOT)}')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--n', type=int, default=500)
    p.add_argument('--lane', default='cpu', choices=LANES)
    p.add_argument('--handler', default='sort_numbers')
    p.add_argument('--workers', type=int, nargs='*',
                   help='spawn this many workers per run, e.g. --workers 1 2 4')
    p.add_argument('--out', default=str(OUTPUTS / 'throughput.png'))
    args = p.parse_args()

    q = TaskQueue()
    payload = default_payload(args.lane)
    out = Path(args.out).resolve()

    if not args.workers:
        reset_lanes(q)
        result = run(q, args.n, args.lane, args.handler, payload)
        report(result, args.n)
        plot([('', result)], args.n, args.handler, args.lane, out)
        sys.exit(0)

    series = []
    for count in args.workers:
        reset_lanes(q)
        procs = spawn_workers(count, args.lane)
        try:
            result = run(q, args.n, args.lane, args.handler, payload)
        finally:
            stop_workers(procs)
        label = f'{count} worker' + ('s' if count > 1 else '')
        report(result, args.n, label)
        series.append((label, result))

    plot(series, args.n, args.handler, args.lane, out)

    base = series[0][1]['throughput']
    print(f'\n| Workers | Tasks/sec | Drain time ({args.n} tasks) | Speedup |')
    print('|---|---|---|---|')
    for (label, result), count in zip(series, args.workers):
        print(f"| {count} | {result['throughput']:.1f} | {result['elapsed_s']:.2f}s "
              f"| {result['throughput'] / base:.2f}× |")
