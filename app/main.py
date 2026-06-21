from fastapi import FastAPI, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from contextlib import asynccontextmanager
from sqlalchemy.orm import Session
from sqlalchemy import text
from typing import List, Optional
from datetime import datetime
import threading
import time
import json
import logging
import asyncio

from .database import engine, Base, get_db
from .config import settings
from .models import ResourceType, LeaseStatus
from .schemas import (
    ResourceCreate, ResourceResponse,
    LeaseRequest, LeaseResponse,
    SystemStatusResponse,
    LeaseReleaseRequest, LeaseReleaseResponse,
    HeartbeatResponse,
    ForceReleaseRequest, ForceReleaseResponse
)
from .resource_pool import resource_pool
from .scheduler import scheduler
from .events import EventSubscriber, event_publisher

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def _start_timeout_checker():
    def checker():
        from .database import SessionLocal
        while True:
            try:
                db = SessionLocal()
                scheduler.check_timeouts(db)
                db.close()
            except Exception as e:
                logger.error(f"Timeout checker error: {e}")
            time.sleep(60)

    thread = threading.Thread(target=checker, daemon=True)
    thread.start()


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        Base.metadata.create_all(bind=engine)
        logger.info("Database tables initialized")
    except Exception as e:
        logger.warning(f"Could not initialize DB tables on startup: {e}")
    _start_timeout_checker()
    logger.info("Timeout checker thread started")
    yield


app = FastAPI(
    title="Resource Scheduler API",
    description="分布式任务资源调度系统 - 管理多台工作机器的并发任务",
    version="1.2.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "resource-scheduler"}


@app.get("/health/db")
def db_health_check(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {"status": "healthy", "database": "connected"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database connection failed: {e}")


@app.post("/api/resources", response_model=ResourceResponse, tags=["Resources"])
def add_resource(resource: ResourceCreate, db: Session = Depends(get_db)):
    try:
        result = resource_pool.add_resource(
            db,
            machine_id=resource.machine_id,
            resource_type=resource.resource_type,
            total_amount=resource.total_amount,
            unit=resource.unit or "count",
            location=resource.location,
            description=resource.description
        )
        event_publisher.publish_resource_changed(result)
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to add resource: {e}")


@app.get("/api/resources", response_model=List[ResourceResponse], tags=["Resources"])
def list_resources(resource_type: ResourceType = None, db: Session = Depends(get_db)):
    from .models import Resource
    query = db.query(Resource)
    if resource_type:
        query = query.filter(Resource.resource_type == resource_type)
    return query.order_by(Resource.machine_id, Resource.resource_type).all()


@app.delete("/api/resources/{resource_id}", tags=["Resources"])
def delete_resource(resource_id: int, db: Session = Depends(get_db)):
    from .models import Resource
    resource = db.query(Resource).filter(Resource.id == resource_id).first()
    if not resource:
        raise HTTPException(status_code=404, detail="Resource not found")

    active_leases = db.query(Resource).join(Resource.leases).filter(
        Resource.id == resource_id,
        Resource.leases.any(status=LeaseStatus.ACTIVE)
    ).first()
    if active_leases:
        raise HTTPException(status_code=400, detail="Cannot delete resource with active leases")

    db.delete(resource)
    db.commit()

    event_publisher.publish(
        event_type="resource.changed",
        data={
            "resource_id": resource_id,
            "action": "deleted",
            "machine_id": resource.machine_id
        },
        resource_type=resource.resource_type
    )
    return {"message": "Resource deleted successfully"}


@app.post("/api/leases", response_model=LeaseResponse, tags=["Leases"])
def request_lease(request: LeaseRequest, db: Session = Depends(get_db)):
    try:
        lease, message = scheduler.request_lease(db, request)
        response = scheduler._lease_to_response(lease)
        response["message"] = message
        return response
    except Exception as e:
        logger.error(f"Lease request error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to process lease request: {e}")


@app.post("/api/leases/release", response_model=LeaseReleaseResponse, tags=["Leases"])
def release_lease(request: LeaseReleaseRequest, db: Session = Depends(get_db)):
    try:
        success, message = scheduler.release_lease(db, request.lease_uuid)
        if not success:
            raise HTTPException(status_code=400, detail=message)
        return {"success": True, "message": message}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to release lease: {e}")


@app.post("/api/leases/force-release", response_model=ForceReleaseResponse, tags=["Admin"])
def force_release_lease(request: ForceReleaseRequest, db: Session = Depends(get_db)):
    """
    管理员强制释放资源接口。
    用于踢掉卡死、僵尸、长时间占用的资源。
    """
    try:
        success, message, details = scheduler.force_release_lease(
            db,
            lease_uuid=request.lease_uuid,
            reason=request.reason,
            operator=request.operator
        )
        if not success:
            raise HTTPException(status_code=400, detail=message)
        return {
            "success": True,
            "message": message,
            "lease_uuid": request.lease_uuid,
            "released_amount": details.get("released_amount", 0),
            "resource_type": details.get("resource_type"),
            "machine_id": details.get("machine_id")
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Force release error: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Failed to force release lease: {e}")


@app.post("/api/leases/{lease_uuid}/heartbeat", response_model=HeartbeatResponse, tags=["Leases"])
def heartbeat(lease_uuid: str, db: Session = Depends(get_db)):
    try:
        success, message, next_due = scheduler.heartbeat(db, lease_uuid)
        if not success:
            raise HTTPException(status_code=400, detail=message)
        return {
            "success": True,
            "message": message,
            "lease_uuid": lease_uuid,
            "next_heartbeat_due": next_due
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to process heartbeat: {e}")


@app.get("/api/leases/{lease_uuid}", response_model=LeaseResponse, tags=["Leases"])
def get_lease(lease_uuid: str, db: Session = Depends(get_db)):
    from .models import Lease
    lease = db.query(Lease).filter(Lease.lease_uuid == lease_uuid).first()
    if not lease:
        raise HTTPException(status_code=404, detail="Lease not found")
    return scheduler._lease_to_response(lease)


@app.get("/api/leases", response_model=List[LeaseResponse], tags=["Leases"])
def list_leases(
    status: LeaseStatus = None,
    client_id: str = None,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    from .models import Lease
    query = db.query(Lease)
    if status:
        query = query.filter(Lease.status == status)
    if client_id:
        query = query.filter(Lease.client_id == client_id)
    leases = query.order_by(Lease.created_at.desc()).limit(limit).all()
    return [scheduler._lease_to_response(lease) for lease in leases]


@app.get("/api/status", response_model=SystemStatusResponse, tags=["System"])
def get_system_status(db: Session = Depends(get_db)):
    try:
        return scheduler.get_system_status(db)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get system status: {e}")


@app.get("/api/status/summary", tags=["System"])
def get_status_summary(db: Session = Depends(get_db)):
    try:
        status = scheduler.get_system_status(db)
        return {
            "total_resources": status["total_resources"],
            "allocated_resources": status["allocated_resources"],
            "available_resources": status["available_resources"],
            "overall_utilization": status["overall_utilization"],
            "active_tasks_count": status["active_tasks_count"],
            "queued_tasks_count": status["queued_tasks_count"],
            "resources_by_type": status["resources_by_type"]
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get status summary: {e}")


@app.get("/api/events/stream", tags=["Events"])
async def stream_events(resource_type: Optional[ResourceType] = None,
                        event_type: Optional[str] = None):
    """
    SSE 实时事件流接口。
    推送资源变动事件：租借、回收、强制释放、排队、驳回等。

    参数：
    - resource_type: 可选，只订阅指定资源类型的事件
    - event_type: 可选，只订阅指定事件类型，如 lease.allocated、lease.released

    事件格式（SSE）：
    event: message
    data: {"event_id":"evt-xxx","event_type":"lease.allocated","timestamp":"...","data":{...}}
    """
    subscriber = EventSubscriber()
    subscriber.connect()

    async def event_generator():
        try:
            heartbeat_event = json.dumps({
                "event_id": f"evt-init-{int(time.time())}",
                "event_type": "stream.connected",
                "timestamp": datetime.utcnow().isoformat() + "Z",
                "data": {
                    "message": "Connected to scheduler event stream",
                    "filter_resource_type": resource_type.value if resource_type else None,
                    "filter_event_type": event_type
                }
            })
            yield f": heartbeat\n\nevent: message\ndata: {heartbeat_event}\n\n"

            last_heartbeat = time.time()

            async for event in subscriber.listen_async():
                if resource_type and event.get("resource_type") != resource_type.value:
                    continue
                if event_type and event.get("event_type") != event_type:
                    continue

                data = json.dumps(event, default=str)
                yield f"event: message\ndata: {data}\n\n"

                now = time.time()
                if now - last_heartbeat > 15:
                    yield f": keep-alive {int(now)}\n\n"
                    last_heartbeat = now
        except asyncio.CancelledError:
            subscriber.disconnect()
            raise
        except Exception as e:
            logger.error(f"SSE stream error: {e}")
            subscriber.disconnect()
            raise

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )


@app.get("/api/events/types", tags=["Events"])
def get_event_types():
    """
    返回所有可用的事件类型列表
    """
    return {
        "event_types": [
            "lease.created",
            "lease.allocated",
            "lease.queued",
            "lease.rejected",
            "lease.released",
            "lease.force_released",
            "lease.failed",
            "resource.changed",
            "stream.connected"
        ]
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "app.main:app",
        host=settings.SERVER_HOST,
        port=settings.SERVER_PORT,
        reload=True
    )
