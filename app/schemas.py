from pydantic import BaseModel, Field
from typing import Optional, List, Dict
from datetime import datetime
from .models import ResourceType, LeaseStatus


class ResourceCreate(BaseModel):
    machine_id: str = Field(..., max_length=64)
    resource_type: ResourceType
    total_amount: float = Field(..., gt=0)
    unit: Optional[str] = "count"
    location: Optional[str] = None
    description: Optional[str] = None


class ResourceResponse(BaseModel):
    id: int
    machine_id: str
    resource_type: ResourceType
    total_amount: float
    available_amount: float
    unit: str
    location: Optional[str]
    description: Optional[str]
    updated_at: datetime

    class Config:
        from_attributes = True


class LeaseRequest(BaseModel):
    client_id: str = Field(..., max_length=64)
    task_name: Optional[str] = Field(None, max_length=128)
    resource_type: ResourceType
    requested_amount: float = Field(..., gt=0)
    priority: int = Field(0, ge=0, le=10)
    wait_in_queue: bool = True
    max_wait_seconds: Optional[int] = None
    heartbeat_interval: int = Field(30, ge=5, le=300)


class LeaseResponse(BaseModel):
    id: int
    lease_uuid: str
    client_id: str
    task_name: Optional[str]
    resource_type: ResourceType
    requested_amount: float
    allocated_amount: float
    status: LeaseStatus
    priority: int
    queue_position: int
    machine_id: Optional[str] = None
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    timeout_at: Optional[datetime] = None
    last_heartbeat_at: Optional[datetime] = None
    heartbeat_interval: Optional[int] = None
    reason: Optional[str] = None
    created_at: datetime

    class Config:
        from_attributes = True


class HeartbeatResponse(BaseModel):
    success: bool
    message: str
    lease_uuid: str
    next_heartbeat_due: Optional[datetime] = None


class ResourceStatus(BaseModel):
    resource_type: ResourceType
    total: float
    allocated: float
    available: float
    utilization: float
    unit: str


class SystemStatusResponse(BaseModel):
    total_resources: float
    allocated_resources: float
    available_resources: float
    overall_utilization: float
    resources_by_type: List[ResourceStatus]
    active_tasks_count: int
    queued_tasks_count: int
    active_tasks: List[LeaseResponse]
    queued_tasks: List[LeaseResponse]


class LeaseReleaseRequest(BaseModel):
    lease_uuid: str


class LeaseReleaseResponse(BaseModel):
    success: bool
    message: str


class ForceReleaseRequest(BaseModel):
    lease_uuid: str
    reason: str = Field(..., max_length=512, description="强制释放原因，如：任务卡死、管理员操作等")
    operator: str = Field(..., max_length=64, description="操作人标识")


class ForceReleaseResponse(BaseModel):
    success: bool
    message: str
    lease_uuid: str
    released_amount: float
    resource_type: Optional[ResourceType] = None
    machine_id: Optional[str] = None


class EventType(str):
    LEASE_CREATED = "lease.created"
    LEASE_ALLOCATED = "lease.allocated"
    LEASE_QUEUED = "lease.queued"
    LEASE_REJECTED = "lease.rejected"
    LEASE_RELEASED = "lease.released"
    LEASE_FORCE_RELEASED = "lease.force_released"
    LEASE_FAILED = "lease.failed"
    RESOURCE_CHANGED = "resource.changed"
    SYSTEM_STATUS = "system.status"


class SchedulerEvent(BaseModel):
    event_id: str
    event_type: str
    timestamp: datetime
    data: Dict
    resource_type: Optional[ResourceType] = None
    lease_uuid: Optional[str] = None
