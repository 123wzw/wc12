import uuid
from typing import Optional, Tuple, List, Dict, Any
from datetime import datetime, timedelta
from sqlalchemy.orm import Session
from sqlalchemy import and_, or_
from .models import Lease, LeaseStatus, LeaseQueue, ResourceType, Resource
from .schemas import LeaseRequest
from .resource_pool import resource_pool
from .redis_client import redis_client, LockAcquisitionError
from .events import event_publisher
from .config import settings


class Scheduler:
    def __init__(self):
        self._redis = None

    @property
    def redis(self):
        if self._redis is None:
            self._redis = redis_client.get_client()
        return self._redis

    def _generate_lease_uuid(self) -> str:
        return f"lease-{uuid.uuid4().hex}"

    def _get_lock_key(self, resource_type: ResourceType) -> str:
        return f"resource_pool:{resource_type.value}"

    def request_lease(self, db: Session, request: LeaseRequest) -> Tuple[Lease, str]:
        lease_uuid = self._generate_lease_uuid()
        now = datetime.utcnow()
        lease = Lease(
            lease_uuid=lease_uuid,
            client_id=request.client_id,
            task_name=request.task_name,
            resource_type=request.resource_type,
            requested_amount=request.requested_amount,
            priority=request.priority,
            heartbeat_interval=request.heartbeat_interval,
            status=LeaseStatus.PENDING
        )
        db.add(lease)
        db.flush()

        lock_key = self._get_lock_key(request.resource_type)
        try:
            with redis_client.lock(lock_key, timeout=60, blocking_timeout=15):
                total_available = resource_pool.get_total_available(db, request.resource_type)

                if total_available >= request.requested_amount:
                    resource = resource_pool.allocate_resource(
                        db, request.resource_type, request.requested_amount
                    )
                    if resource:
                        lease.resource_id = resource.id
                        lease.allocated_amount = request.requested_amount
                        lease.status = LeaseStatus.ACTIVE
                        lease.started_at = now
                        lease.timeout_at = now + timedelta(seconds=settings.LEASE_TIMEOUT_SECONDS)
                        lease.last_heartbeat_at = now
                        db.commit()
                        db.refresh(lease)
                        event_publisher.publish_lease_allocated(lease)
                        event_publisher.publish_resource_changed(resource)
                        return lease, "Resource allocated successfully"
                    else:
                        lease.status = LeaseStatus.FAILED
                        lease.reason = "Resource allocation failed"
                        db.commit()
                        db.refresh(lease)
                        event_publisher.publish_lease_failed(lease)
                        return lease, "Resource allocation failed"
                else:
                    if not request.wait_in_queue:
                        lease.status = LeaseStatus.REJECTED
                        lease.reason = (
                            f"Insufficient resources. "
                            f"Available: {total_available}, "
                            f"Requested: {request.requested_amount}"
                        )
                        db.commit()
                        db.refresh(lease)
                        event_publisher.publish_lease_rejected(lease)
                        return lease, "Request rejected: insufficient resources"

                    current_queue_size = db.query(LeaseQueue).count()
                    if current_queue_size >= settings.MAX_QUEUE_SIZE:
                        lease.status = LeaseStatus.REJECTED
                        lease.reason = "Queue is full"
                        db.commit()
                        db.refresh(lease)
                        event_publisher.publish_lease_rejected(lease)
                        return lease, "Request rejected: queue is full"

                    lease.status = LeaseStatus.QUEUED

                    queue_entry = LeaseQueue(
                        lease_id=lease.id,
                        priority=request.priority
                    )
                    db.add(queue_entry)
                    db.flush()

                    self._recompute_queue_positions(db)
                    db.commit()
                    db.refresh(lease)
                    event_publisher.publish_lease_queued(lease)

                    return lease, f"Request queued at position {lease.queue_position}"
        except LockAcquisitionError as e:
            lease.status = LeaseStatus.FAILED
            lease.reason = f"System busy, please retry later: {str(e)}"
            db.commit()
            db.refresh(lease)
            event_publisher.publish_lease_failed(lease)
            return lease, "System busy, please retry later"

    def release_lease(self, db: Session, lease_uuid: str,
                      force: bool = False, reason: str = None,
                      operator: str = None) -> Tuple[bool, str]:
        lease = db.query(Lease).filter(Lease.lease_uuid == lease_uuid).first()
        if not lease:
            return False, "Lease not found"

        if not force and lease.status not in [LeaseStatus.ACTIVE, LeaseStatus.QUEUED]:
            return False, f"Lease is in {lease.status} state, cannot release"

        resource_type = lease.resource_type
        lock_key = self._get_lock_key(resource_type)
        released_resource = None
        released_amount = lease.allocated_amount if lease.status == LeaseStatus.ACTIVE else 0

        try:
            with redis_client.lock(lock_key, timeout=60, blocking_timeout=15):
                if lease.status == LeaseStatus.ACTIVE and lease.resource_id:
                    resource_pool.release_resource(
                        db, lease.resource_id, lease.allocated_amount
                    )
                    released_resource = db.query(Resource).filter(
                        Resource.id == lease.resource_id
                    ).first()

                if lease.status == LeaseStatus.QUEUED:
                    db.query(LeaseQueue).filter(LeaseQueue.lease_id == lease.id).delete()

                lease.status = LeaseStatus.COMPLETED if not reason else LeaseStatus.FAILED
                lease.ended_at = datetime.utcnow()
                if reason:
                    lease.reason = reason

                db.flush()

                self._recompute_queue_positions(db)
                self._process_queue_within_lock(db, resource_type)
                db.commit()
                db.refresh(lease)

            event_publisher.publish_lease_released(
                lease, force=force, operator=operator, reason=reason
            )
            if released_resource:
                db.refresh(released_resource)
                event_publisher.publish_resource_changed(released_resource)

            return True, "Lease released successfully"
        except LockAcquisitionError as e:
            return False, f"System busy, please retry later: {str(e)}"

    def force_release_lease(self, db: Session, lease_uuid: str,
                            reason: str, operator: str) -> Tuple[bool, str, Dict[str, Any]]:
        lease = db.query(Lease).filter(Lease.lease_uuid == lease_uuid).first()
        if not lease:
            return False, "Lease not found", {}

        success, message = self.release_lease(
            db, lease_uuid, force=True, reason=reason, operator=operator
        )

        details = {
            "lease_uuid": lease_uuid,
            "released_amount": lease.allocated_amount,
            "resource_type": lease.resource_type,
            "machine_id": lease.resource.machine_id if lease.resource else None
        }
        return success, message, details

    def heartbeat(self, db: Session, lease_uuid: str) -> Tuple[bool, str, Optional[datetime]]:
        lease = db.query(Lease).filter(Lease.lease_uuid == lease_uuid).first()
        if not lease:
            return False, "Lease not found", None

        if lease.status != LeaseStatus.ACTIVE:
            return False, f"Lease is in {lease.status} state, heartbeat not accepted", None

        now = datetime.utcnow()
        lease.last_heartbeat_at = now
        db.commit()
        db.refresh(lease)

        next_due = now + timedelta(
            seconds=lease.heartbeat_interval * settings.HEARTBEAT_TIMEOUT_MULTIPLIER
        )
        return True, "Heartbeat received", next_due

    def _recompute_queue_positions(self, db: Session):
        queue_entries = db.query(LeaseQueue).order_by(
            LeaseQueue.priority.desc(),
            LeaseQueue.queued_at.asc()
        ).all()

        for idx, entry in enumerate(queue_entries, start=1):
            entry.lease.queue_position = idx

    def _process_queue_within_lock(self, db: Session, resource_type: ResourceType):
        queue_entries = db.query(LeaseQueue).join(Lease).filter(
            Lease.resource_type == resource_type
        ).order_by(
            LeaseQueue.priority.desc(),
            LeaseQueue.queued_at.asc()
        ).all()

        for queue_entry in queue_entries:
            lease = queue_entry.lease
            if lease.status != LeaseStatus.QUEUED:
                continue

            total_available = resource_pool.get_total_available(db, resource_type)
            if total_available < lease.requested_amount:
                break

            resource = resource_pool.allocate_resource(
                db, resource_type, lease.requested_amount
            )
            if resource:
                now = datetime.utcnow()
                lease.resource_id = resource.id
                lease.allocated_amount = lease.requested_amount
                lease.status = LeaseStatus.ACTIVE
                lease.started_at = now
                lease.timeout_at = now + timedelta(seconds=settings.LEASE_TIMEOUT_SECONDS)
                lease.last_heartbeat_at = now
                lease.queue_position = 0

                db.query(LeaseQueue).filter(
                    LeaseQueue.id == queue_entry.id
                ).delete()

                self._recompute_queue_positions(db)
                db.flush()
                event_publisher.publish_lease_allocated(lease)
                event_publisher.publish_resource_changed(resource)
            else:
                break

    def check_timeouts(self, db: Session):
        now = datetime.utcnow()

        active_leases = db.query(Lease).filter(
            Lease.status == LeaseStatus.ACTIVE
        ).all()

        expired_leases = {}
        for lease in active_leases:
            is_expired = False
            reason = None

            if lease.timeout_at and lease.timeout_at <= now:
                is_expired = True
                reason = "Lease timed out"
            elif lease.last_heartbeat_at:
                heartbeat_timeout = lease.heartbeat_interval * settings.HEARTBEAT_TIMEOUT_MULTIPLIER
                heartbeat_deadline = now - timedelta(seconds=heartbeat_timeout)
                if lease.last_heartbeat_at <= heartbeat_deadline:
                    is_expired = True
                    reason = "Heartbeat timeout - client appears offline"

            if is_expired:
                expired_leases[lease.id] = (lease, reason)

        for lease, reason in expired_leases.values():
            self.release_lease(db, lease.lease_uuid, force=True, reason=reason)

    def get_active_leases(self, db: Session) -> List[Lease]:
        return db.query(Lease).filter(
            Lease.status == LeaseStatus.ACTIVE
        ).order_by(Lease.created_at.desc()).all()

    def get_queued_leases(self, db: Session) -> List[Lease]:
        return db.query(Lease).filter(
            Lease.status == LeaseStatus.QUEUED
        ).order_by(Lease.queue_position.asc()).all()

    def get_system_status(self, db: Session):
        active_leases = self.get_active_leases(db)
        queued_leases = self.get_queued_leases(db)
        resources_status = resource_pool.get_resource_status(db)

        total_resources = sum(r["total"] for r in resources_status)
        allocated_resources = sum(r["allocated"] for r in resources_status)
        available_resources = sum(r["available"] for r in resources_status)
        overall_utilization = (allocated_resources / total_resources * 100) if total_resources > 0 else 0.0

        active_responses = []
        for lease in active_leases:
            resp = self._lease_to_response(lease)
            active_responses.append(resp)

        queued_responses = []
        for lease in queued_leases:
            resp = self._lease_to_response(lease)
            queued_responses.append(resp)

        return {
            "total_resources": total_resources,
            "allocated_resources": allocated_resources,
            "available_resources": available_resources,
            "overall_utilization": round(overall_utilization, 2),
            "resources_by_type": resources_status,
            "active_tasks_count": len(active_responses),
            "queued_tasks_count": len(queued_responses),
            "active_tasks": active_responses,
            "queued_tasks": queued_responses
        }

    def _lease_to_response(self, lease: Lease) -> dict:
        machine_id = None
        if lease.resource:
            machine_id = lease.resource.machine_id

        return {
            "id": lease.id,
            "lease_uuid": lease.lease_uuid,
            "client_id": lease.client_id,
            "task_name": lease.task_name,
            "resource_type": lease.resource_type,
            "requested_amount": lease.requested_amount,
            "allocated_amount": lease.allocated_amount,
            "status": lease.status,
            "priority": lease.priority,
            "queue_position": lease.queue_position,
            "machine_id": machine_id,
            "started_at": lease.started_at,
            "ended_at": lease.ended_at,
            "timeout_at": lease.timeout_at,
            "last_heartbeat_at": lease.last_heartbeat_at,
            "heartbeat_interval": lease.heartbeat_interval,
            "reason": lease.reason,
            "created_at": lease.created_at
        }


scheduler = Scheduler()
