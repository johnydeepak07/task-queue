# worker/handlers.py
import time
import hashlib


def sort_numbers(payload: dict) -> dict:
    """CPU-bound: sort a generated list."""
    n = max(1, int(payload.get('n', 1000)))
    data = [(i * 7919) % n for i in range(n)]
    data.sort()
    return {'sorted_count': len(data), 'first': data[0], 'last': data[-1]}


def hash_rounds(payload: dict) -> dict:
    """CPU-bound: repeated hashing, useful for generating measurable load."""
    rounds = int(payload.get('rounds', 10_000))
    h = b'seed'
    for _ in range(rounds):
        h = hashlib.sha256(h).digest()
    return {'rounds': rounds, 'digest': h.hex()[:16]}


def simulated_io(payload: dict) -> dict:
    """IO-bound: stands in for a network call or disk read."""
    seconds = float(payload.get('seconds', 0.5))
    time.sleep(seconds)
    return {'waited': seconds}


def simulated_inference(payload: dict) -> dict:
    """ML-bound: stands in for model inference — slower than the others."""
    seconds = float(payload.get('seconds', 1.0))
    time.sleep(seconds)
    return {'inference_ms': seconds * 1000}


def always_fails(payload: dict) -> dict:
    """Exists so retry and dead-letter paths can be tested deliberately."""
    raise RuntimeError('intentional failure for testing retry logic')


HANDLERS = {
    'sort_numbers':         sort_numbers,
    'hash_rounds':          hash_rounds,
    'simulated_io':         simulated_io,
    'simulated_inference':  simulated_inference,
    'always_fails':         always_fails,
}
