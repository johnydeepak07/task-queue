# monitor/metrics.py
import socketserver
import threading
from wsgiref.simple_server import WSGIServer, WSGIRequestHandler, make_server
from prometheus_client import Counter, Histogram, Gauge, make_wsgi_app

TASKS_PROCESSED = Counter(
    'tasks_processed_total',
    'Tasks processed, labeled by lane and outcome',
    ['lane', 'status'],
)

TASK_LATENCY = Histogram(
    'task_duration_seconds',
    'Task execution time',
    ['lane', 'handler'],
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

QUEUE_DEPTH = Gauge(
    'queue_depth',
    'Messages currently in each lane stream',
    ['lane'],
)

PENDING_DEPTH = Gauge(
    'pending_depth',
    'Messages claimed but not yet acknowledged',
    ['lane'],
)

DEAD_LETTER_DEPTH = Gauge('dead_letter_depth', 'Tasks that exhausted their retries')

WORKER_IDLE   = Counter('worker_idle_loops_total', 'Loops where no task was available')
TASKS_STOLEN  = Counter('tasks_stolen_total', 'Tasks claimed from a non-primary lane', ['lane'])
TASKS_RECLAIMED = Counter('tasks_reclaimed_total', 'Tasks recovered from a dead worker', ['lane'])


class _MetricsServer(socketserver.ThreadingMixIn, WSGIServer):
    """
    HTTPServer.server_bind() calls socket.getfqdn(), a reverse-DNS lookup of the
    host's name that can stall for a long time on macOS. prometheus_client's
    start_http_server() inherits that stall, so bind without it.
    """
    daemon_threads = True

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]
        self.setup_environ()


class _QuietHandler(WSGIRequestHandler):
    def log_message(self, format, *args):
        pass


def start_metrics_server(port: int = 8001, addr: str = '0.0.0.0', attempts: int = 20) -> int:
    """
    Several workers on one machine can't all bind the same port, so walk upward
    until one is free. In containers each worker gets its own network namespace
    and always lands on the requested port.
    """
    for candidate in range(port, port + attempts):
        try:
            server = make_server(addr, candidate, make_wsgi_app(),
                                 server_class=_MetricsServer, handler_class=_QuietHandler)
        except OSError:
            continue
        threading.Thread(target=server.serve_forever, daemon=True).start()
        print(f'metrics exposed on :{candidate}/metrics', flush=True)
        return candidate
    raise OSError(f'no free metrics port in {port}-{port + attempts - 1}')
