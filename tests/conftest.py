# tests/conftest.py
"""
Runs before any test module imports the app, so REDIS_URL is settled before
taskqueue.config reads it.

Locally, tests use Redis DB 15 so `pytest` never wipes the dev queue in DB 0.
If no Redis server is reachable, every client is swapped for a shared
in-memory fakeredis server so the suite still runs.
"""
import os

os.environ.setdefault('REDIS_URL', 'redis://localhost:6379/15')

import redis  # noqa: E402


def _redis_reachable(url: str) -> bool:
    try:
        return redis.from_url(url, socket_connect_timeout=0.5).ping()
    except redis.exceptions.ConnectionError:
        return False


if not _redis_reachable(os.environ['REDIS_URL']):
    import fakeredis

    _server = fakeredis.FakeServer()

    def _fake_from_url(url, **kwargs):
        kwargs.pop('socket_connect_timeout', None)
        return fakeredis.FakeRedis(server=_server, **kwargs)

    redis.from_url = _fake_from_url
    print('\n[conftest] Redis unreachable — running against fakeredis')
