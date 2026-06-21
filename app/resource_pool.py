from typing import Optional, List, Dict
from sqlalchemy.orm import Session
from sqlalchemy import func
from .models import Resource, ResourceType, Lease, LeaseStatus
from .redis_client import redis_client
from .config import settings
from . import models


class ResourcePoolManager:
    def __init__(self):
        self._redis = None

    @property
    def redis(self):
        if self._redis is None:
            self._redis = redis_client.get_client()
        return self._redis

    def add_resource(self, db: Session, machine_id: str, resource_type: ResourceType,
                     total_amount: float, unit: str = "count",
                     location: Optional[str] = None, description: Optional[str] = None) -> Resource:
        existing = db.query(Resource).filter(
            Resource.machine_id == machine_id,
            Resource.resource_type == resource_type
        ).first()

        if existing:
            existing.total_amount = total_amount
            existing.available_amount = total_amount
            existing.unit = unit
            existing.location = location
            existing.description = description
            db.commit()
            db.refresh(existing)
            self._sync_resource_to_redis(existing)
            return existing

        resource = Resource(
            machine_id=machine_id,
            resource_type=resource_type,
            total_amount=total_amount,
            available_amount=total_amount,
            unit=unit,
            location=location,
            description=description
        )
        db.add(resource)
        db.commit()
        db.refresh(resource)
        self._sync_resource_to_redis(resource)
        return resource

    def _sync_resource_to_redis(self, resource: Resource):
        key = f"resource:{resource.resource_type.value}:{resource.machine_id}"
        self.redis.hset(key, mapping={
            "id": resource.id,
            "total": resource.total_amount,
            "available": resource.available_amount,
            "unit": resource.unit
        })

    def get_available_resources(self, db: Session, resource_type: ResourceType) -> List[Resource]:
        return db.query(Resource).filter(
            Resource.resource_type == resource_type,
            Resource.available_amount > 0
        ).order_by(Resource.available_amount.desc()).all()

    def get_total_available(self, db: Session, resource_type: ResourceType) -> float:
        result = db.query(func.sum(Resource.available_amount)).filter(
            Resource.resource_type == resource_type
        ).scalar()
        return result or 0.0

    def get_total_allocated(self, db: Session, resource_type: ResourceType) -> float:
        result = db.query(func.sum(Lease.allocated_amount)).filter(
            Lease.resource_type == resource_type,
            Lease.status == LeaseStatus.ACTIVE
        ).scalar()
        return result or 0.0

    def get_total_capacity(self, db: Session, resource_type: ResourceType) -> float:
        result = db.query(func.sum(Resource.total_amount)).filter(
            Resource.resource_type == resource_type
        ).scalar()
        return result or 0.0

    def allocate_resource(self, db: Session, resource_type: ResourceType,
                          amount: float) -> Optional[Resource]:
        resources = self.get_available_resources(db, resource_type)
        for resource in resources:
            if resource.available_amount >= amount:
                resource.available_amount -= amount
                db.flush()
                self._sync_resource_to_redis(resource)
                return resource
        return None

    def release_resource(self, db: Session, resource_id: int, amount: float):
        resource = db.query(Resource).filter(Resource.id == resource_id).first()
        if not resource:
            return

        resource.available_amount = min(
            resource.available_amount + amount,
            resource.total_amount
        )
        db.flush()
        self._sync_resource_to_redis(resource)

    def get_resource_status(self, db: Session) -> List[Dict]:
        status_list = []
        for resource_type in ResourceType:
            total = self.get_total_capacity(db, resource_type)
            allocated = self.get_total_allocated(db, resource_type)
            available = self.get_total_available(db, resource_type)
            utilization = (allocated / total * 100) if total > 0 else 0.0

            sample_resource = db.query(Resource).filter(
                Resource.resource_type == resource_type
            ).first()
            unit = sample_resource.unit if sample_resource else "count"

            status_list.append({
                "resource_type": resource_type,
                "total": total,
                "allocated": allocated,
                "available": available,
                "utilization": round(utilization, 2),
                "unit": unit
            })
        return status_list


resource_pool = ResourcePoolManager()
