import os
import redis
from contextlib import contextmanager
from typing import Optional, Generator
from .config import settings


class LockAcquisitionError(Exception):
    pass


def _get_redis_url() -> str:
    env_url = os.environ.get("REDIS_URL")
    if env_url:
        return env_url
    return settings.REDIS_URL


class RedisClient:
    def __init__(self):
        self._client = None
        self._url = _get_redis_url()

    def get_client(self) -> redis.Redis:
        if self._client is None:
            self._client = redis.Redis.from_url(
                self._url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
                retry_on_timeout=True
            )
        return self._client

    @contextmanager
    def lock(self, key: str, timeout: int = 10,
             blocking: bool = True, blocking_timeout: int = 5) -> Generator[None, None, None]:
        client = self.get_client()
        lock = client.lock(
            name=f"lock:{key}",
            timeout=timeout,
            blocking=blocking,
            blocking_timeout=blocking_timeout
        )
        acquired = False
        try:
            acquired = lock.acquire()
            if not acquired:
                raise LockAcquisitionError(
                    f"Failed to acquire lock for {key} within {blocking_timeout}s"
                )
            yield
        finally:
            if acquired:
                try:
                    if lock.owned():
                        lock.release()
                except (redis.exceptions.LockNotOwnedError,
                        redis.exceptions.LockError,
                        Exception):
                    pass


redis_client = RedisClient()
