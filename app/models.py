from sqlalchemy import Column, Integer, String, Float, DateTime, ForeignKey, Enum, Index
from sqlalchemy.orm import relationship
from datetime import datetime
import enum
from .database import Base


class ResourceType(str, enum.Enum):
    GPU = "GPU"
    CPU = "CPU"
    MEMORY = "MEMORY"


class LeaseStatus(str, enum.Enum):
    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    QUEUED = "QUEUED"
    REJECTED = "REJECTED"


class Resource(Base):
    __tablename__ = "resources"

    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String(64), nullable=False, index=True)
    resource_type = Column(Enum(ResourceType), nullable=False, index=True)
    total_amount = Column(Float, nullable=False)
    available_amount = Column(Float, nullable=False)
    unit = Column(String(32), default="count")
    location = Column(String(128))
    description = Column(String(256))
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    leases = relationship("Lease", back_populates="resource")

    __table_args__ = (
        Index("idx_machine_resource", "machine_id", "resource_type", unique=True),
    )


class Lease(Base):
    __tablename__ = "leases"

    id = Column(Integer, primary_key=True, autoincrement=True)
    lease_uuid = Column(String(64), unique=True, nullable=False, index=True)
    client_id = Column(String(64), nullable=False, index=True)
    task_name = Column(String(128))
    resource_id = Column(Integer, ForeignKey("resources.id"), nullable=True)
    resource_type = Column(Enum(ResourceType), nullable=False)
    requested_amount = Column(Float, nullable=False)
    allocated_amount = Column(Float, default=0)
    status = Column(Enum(LeaseStatus), nullable=False, default=LeaseStatus.PENDING, index=True)
    priority = Column(Integer, default=0)
    queue_position = Column(Integer, default=0)
    started_at = Column(DateTime, nullable=True)
    ended_at = Column(DateTime, nullable=True)
    timeout_at = Column(DateTime, nullable=True)
    last_heartbeat_at = Column(DateTime, nullable=True, index=True)
    heartbeat_interval = Column(Integer, default=30)
    reason = Column(String(512))
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    resource = relationship("Resource", back_populates="leases")


class LeaseQueue(Base):
    __tablename__ = "lease_queue"

    id = Column(Integer, primary_key=True, autoincrement=True)
    lease_id = Column(Integer, ForeignKey("leases.id"), nullable=False, unique=True)
    priority = Column(Integer, default=0, index=True)
    queued_at = Column(DateTime, default=datetime.utcnow, index=True)
    lease = relationship("Lease")
