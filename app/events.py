import json
import uuid
import asyncio
from datetime import datetime
from typing import Optional, Dict, Any, Set
from contextlib import asynccontextmanager

from .redis_client import redis_client
from .config import settings
from .models import ResourceType, Lease, Resource


EVENT_CHANNEL = "scheduler.events"


class EventPublisher:
    def __init__(self):
        self._redis = None

    @property
    def redis(self):
        if self._redis is None:
            self._redis = redis_client.get_client()
        return self._redis

    def _make_event(self, event_type: str, data: Dict[str, Any],
                    resource_type: Optional[ResourceType] = None,
                    lease_uuid: Optional[str] = None) -> Dict[str, Any]:
        return {
            "event_id": f"evt-{uuid.uuid4().hex}",
            "event_type": event_type,
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "data": data,
            "resource_type": resource_type.value if resource_type else None,
            "lease_uuid": lease_uuid
        }

    def publish(self, event_type: str, data: Dict[str, Any],
                resource_type: Optional[ResourceType] = None,
                lease_uuid: Optional[str] = None):
        try:
            event = self._make_event(event_type, data, resource_type, lease_uuid)
            self.redis.publish(EVENT_CHANNEL, json.dumps(event, default=str))
        except Exception:
            pass

    def publish_lease_allocated(self, lease: Lease):
        self.publish(
            event_type="lease.allocated",
            data={
                "lease_uuid": lease.lease_uuid,
                "client_id": lease.client_id,
                "task_name": lease.task_name,
                "allocated_amount": lease.allocated_amount,
                "machine_id": lease.resource.machine_id if lease.resource else None,
                "started_at": lease.started_at.isoformat() if lease.started_at else None
            },
            resource_type=lease.resource_type,
            lease_uuid=lease.lease_uuid
        )

    def publish_lease_queued(self, lease: Lease):
        self.publish(
            event_type="lease.queued",
            data={
                "lease_uuid": lease.lease_uuid,
                "client_id": lease.client_id,
                "task_name": lease.task_name,
                "requested_amount": lease.requested_amount,
                "queue_position": lease.queue_position,
                "priority": lease.priority
            },
            resource_type=lease.resource_type,
            lease_uuid=lease.lease_uuid
        )

    def publish_lease_rejected(self, lease: Lease):
        self.publish(
            event_type="lease.rejected",
            data={
                "lease_uuid": lease.lease_uuid,
                "client_id": lease.client_id,
                "task_name": lease.task_name,
                "requested_amount": lease.requested_amount,
                "reason": lease.reason
            },
            resource_type=lease.resource_type,
            lease_uuid=lease.lease_uuid
        )

    def publish_lease_released(self, lease: Lease, force: bool = False,
                               operator: Optional[str] = None,
                               reason: Optional[str] = None):
        event_type = "lease.force_released" if force else "lease.released"
        data = {
            "lease_uuid": lease.lease_uuid,
            "client_id": lease.client_id,
            "task_name": lease.task_name,
            "released_amount": lease.allocated_amount,
            "machine_id": lease.resource.machine_id if lease.resource else None,
            "ended_at": lease.ended_at.isoformat() if lease.ended_at else None,
            "reason": reason or lease.reason
        }
        if force:
            data["operator"] = operator
            data["force"] = True

        self.publish(
            event_type=event_type,
            data=data,
            resource_type=lease.resource_type,
            lease_uuid=lease.lease_uuid
        )

    def publish_lease_failed(self, lease: Lease):
        self.publish(
            event_type="lease.failed",
            data={
                "lease_uuid": lease.lease_uuid,
                "client_id": lease.client_id,
                "task_name": lease.task_name,
                "reason": lease.reason
            },
            resource_type=lease.resource_type,
            lease_uuid=lease.lease_uuid
        )

    def publish_resource_changed(self, resource: Resource):
        self.publish(
            event_type="resource.changed",
            data={
                "resource_id": resource.id,
                "machine_id": resource.machine_id,
                "total_amount": resource.total_amount,
                "available_amount": resource.available_amount,
                "unit": resource.unit
            },
            resource_type=resource.resource_type
        )


class EventSubscriber:
    def __init__(self):
        self._redis = None
        self._pubsub = None

    @property
    def redis(self):
        if self._redis is None:
            self._redis = redis_client.get_client()
        return self._redis

    def connect(self):
        self._pubsub = self.redis.pubsub()
        self._pubsub.subscribe(EVENT_CHANNEL)

    def disconnect(self):
        if self._pubsub:
            try:
                self._pubsub.unsubscribe(EVENT_CHANNEL)
                self._pubsub.close()
            except Exception:
                pass
            self._pubsub = None

    def listen(self):
        if not self._pubsub:
            self.connect()
        for message in self._pubsub.listen():
            if message["type"] == "message":
                try:
                    yield json.loads(message["data"])
                except (json.JSONDecodeError, KeyError):
                    continue

    async def listen_async(self):
        loop = asyncio.get_event_loop()
        queue: asyncio.Queue = asyncio.Queue()

        def _reader():
            if not self._pubsub:
                self.connect()
            for message in self._pubsub.listen():
                if message["type"] == "message":
                    try:
                        loop.call_soon_threadsafe(
                            queue.put_nowait, json.loads(message["data"])
                        )
                    except Exception:
                        continue

        import threading
        thread = threading.Thread(target=_reader, daemon=True)
        thread.start()

        try:
            while True:
                event = await queue.get()
                yield event
        finally:
            self.disconnect()


event_publisher = EventPublisher()
