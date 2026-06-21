import os
import pytest
from contextlib import contextmanager
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from unittest.mock import patch, MagicMock
import threading
import queue

TEST_DATABASE_URL = "sqlite:///./test.db"
os.environ["DATABASE_URL"] = "sqlite:///./test.db"

from app.database import Base, get_db
from app.config import settings


@contextmanager
def mock_lock_impl(*args, **kwargs):
    yield None


class MockPubSub:
    def __init__(self, mock_redis):
        self._mock_redis = mock_redis
        self._subscribed = set()
        self._queue = queue.Queue()
        self._closed = False

    def subscribe(self, channel):
        self._subscribed.add(channel)
        self._mock_redis._pubsub_instances.append(self)

    def unsubscribe(self, channel):
        self._subscribed.discard(channel)

    def close(self):
        self._closed = True
        self._queue.put({"type": "stop"})

    def listen(self):
        while not self._closed:
            try:
                msg = self._queue.get(timeout=0.5)
                if msg.get("type") == "stop":
                    return
                if msg.get("channel") in self._subscribed:
                    yield msg
            except queue.Empty:
                if self._closed:
                    return
                continue

    def _push(self, message):
        self._queue.put(message)


class MockRedisLock:
    def __init__(self):
        self._data = {}
        self._locks = {}
        self._pubsub_instances = []
        self._published_messages = []

    def hset(self, key, mapping=None, **kwargs):
        if key not in self._data:
            self._data[key] = {}
        if mapping:
            self._data[key].update(mapping)
        return len(mapping) if mapping else 0

    def hgetall(self, key):
        return self._data.get(key, {})

    def lock(self, name, timeout=10, blocking=True, blocking_timeout=5, **kwargs):
        lock_mock = MagicMock()
        lock_mock.acquire = MagicMock(return_value=True)
        lock_mock.release = MagicMock()
        lock_mock.owned = MagicMock(return_value=True)
        return lock_mock

    def publish(self, channel, message):
        self._published_messages.append((channel, message))
        for pubsub in self._pubsub_instances:
            pubsub._push({"type": "message", "channel": channel, "data": message})
        return len(self._pubsub_instances)

    def pubsub(self):
        return MockPubSub(self)


@pytest.fixture(scope="function")
def db_engine():
    engine = create_engine(
        TEST_DATABASE_URL,
        connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(bind=engine)
    yield engine
    Base.metadata.drop_all(bind=engine)


@pytest.fixture(scope="function")
def db_session_factory(db_engine):
    TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=db_engine)
    return TestingSessionLocal


@pytest.fixture(scope="function")
def db_session(db_session_factory):
    session = db_session_factory()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture(scope="function")
def mock_redis():
    fake = MockRedisLock()
    with patch('app.redis_client.redis_client._client', fake):
        with patch('app.redis_client.redis_client.lock', mock_lock_impl):
            with patch('app.resource_pool.redis_client._client', fake):
                with patch('app.resource_pool.redis_client.lock', mock_lock_impl):
                    with patch('app.scheduler.redis_client._client', fake):
                        with patch('app.scheduler.redis_client.lock', mock_lock_impl):
                            with patch('app.events.redis_client._client', fake):
                                with patch('app.events.redis_client.lock', mock_lock_impl):
                                    from app.resource_pool import resource_pool
                                    from app.scheduler import scheduler
                                    from app.events import event_publisher
                                    from app.redis_client import redis_client as rc
                                    resource_pool._redis = None
                                    scheduler._redis = None
                                    event_publisher._redis = None
                                    rc._client = fake
                                    yield fake


@pytest.fixture(scope="function")
def override_dependencies(db_session, mock_redis):
    def get_test_db():
        try:
            yield db_session
        finally:
            pass

    with patch('app.database.get_db', get_test_db):
        yield
