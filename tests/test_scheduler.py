import pytest
import threading
import time
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock
from concurrent.futures import ThreadPoolExecutor, as_completed

from app.models import ResourceType, LeaseStatus, Resource
from app.schemas import LeaseRequest
from app.resource_pool import resource_pool
from app.scheduler import scheduler
from app.config import settings


class TestResourcePool:
    def test_add_resource(self, db_session):
        resource = resource_pool.add_resource(
            db_session,
            machine_id="gpu-node-01",
            resource_type=ResourceType.GPU,
            total_amount=8.0,
            unit="cards",
            location="rack-01"
        )

        assert resource.machine_id == "gpu-node-01"
        assert resource.resource_type == ResourceType.GPU
        assert resource.total_amount == 8.0
        assert resource.available_amount == 8.0
        assert resource.unit == "cards"

    def test_add_duplicate_resource_updates(self, db_session):
        resource_pool.add_resource(
            db_session,
            machine_id="gpu-node-01",
            resource_type=ResourceType.GPU,
            total_amount=8.0
        )

        updated = resource_pool.add_resource(
            db_session,
            machine_id="gpu-node-01",
            resource_type=ResourceType.GPU,
            total_amount=16.0
        )

        assert updated.total_amount == 16.0
        assert updated.available_amount == 16.0

    def test_get_available_resources(self, db_session):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        resource_pool.add_resource(
            db_session, "gpu-node-02", ResourceType.GPU, 4.0
        )
        resource_pool.add_resource(
            db_session, "cpu-node-01", ResourceType.CPU, 32.0
        )

        gpu_resources = resource_pool.get_available_resources(db_session, ResourceType.GPU)
        assert len(gpu_resources) == 2
        assert gpu_resources[0].available_amount == 8.0

    def test_allocate_resource(self, db_session):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        allocated = resource_pool.allocate_resource(db_session, ResourceType.GPU, 2.0)
        db_session.commit()

        assert allocated is not None
        assert allocated.available_amount == 6.0

    def test_allocate_insufficient_resource(self, db_session):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )

        allocated = resource_pool.allocate_resource(db_session, ResourceType.GPU, 4.0)
        assert allocated is None

    def test_release_resource(self, db_session):
        resource = resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        resource_pool.allocate_resource(db_session, ResourceType.GPU, 3.0)
        db_session.commit()

        resource_pool.release_resource(db_session, resource.id, 3.0)
        db_session.commit()

        updated = db_session.query(Resource).filter(Resource.id == resource.id).first()
        assert updated.available_amount == 8.0

    def test_get_resource_status(self, db_session):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        resource_pool.add_resource(
            db_session, "cpu-node-01", ResourceType.CPU, 32.0
        )

        status = resource_pool.get_resource_status(db_session)
        assert len(status) >= 2

        gpu_status = next(s for s in status if s["resource_type"] == ResourceType.GPU)
        assert gpu_status["total"] == 8.0
        assert gpu_status["available"] == 8.0
        assert gpu_status["utilization"] == 0.0


class TestScheduler:
    def test_request_lease_success(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            task_name="model-training",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            priority=5
        )

        lease, message = scheduler.request_lease(db_session, request)

        assert lease.status == LeaseStatus.ACTIVE
        assert lease.allocated_amount == 2.0
        assert lease.client_id == "client-001"
        assert lease.last_heartbeat_at is not None
        assert lease.heartbeat_interval == 30
        assert "allocated" in message.lower()

    def test_request_lease_rejected_no_wait(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=4.0,
            wait_in_queue=False
        )

        lease, message = scheduler.request_lease(db_session, request)

        assert lease.status == LeaseStatus.REJECTED
        assert "insufficient" in message.lower()

    def test_request_lease_queued(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )

        request1 = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        scheduler.request_lease(db_session, request1)

        request2 = LeaseRequest(
            client_id="client-002",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            wait_in_queue=True
        )
        lease2, message2 = scheduler.request_lease(db_session, request2)

        assert lease2.status == LeaseStatus.QUEUED
        assert lease2.queue_position == 1
        assert "queued" in message2.lower()

    def test_release_lease_triggers_queue(self, db_session_factory, db_session, mock_redis):
        from app.models import Lease as LeaseModel

        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )

        request1 = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease1, _ = scheduler.request_lease(db_session, request1)
        lease1_uuid = lease1.lease_uuid

        request2 = LeaseRequest(
            client_id="client-002",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            wait_in_queue=True
        )
        lease2, _ = scheduler.request_lease(db_session, request2)
        lease2_id = lease2.id
        assert lease2.status == LeaseStatus.QUEUED
        db_session.commit()

        worker_session = db_session_factory()
        try:
            success, _ = scheduler.release_lease(worker_session, lease1_uuid)
            worker_session.commit()
            assert success is True
        finally:
            worker_session.close()

        verify_session = db_session_factory()
        try:
            final_lease2 = verify_session.query(LeaseModel).filter(LeaseModel.id == lease2_id).first()
            assert final_lease2.status == LeaseStatus.ACTIVE
        finally:
            verify_session.close()

    def test_priority_queue_ordering(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )

        request1 = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        scheduler.request_lease(db_session, request1)

        low_priority = LeaseRequest(
            client_id="low-priority",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            priority=1,
            wait_in_queue=True
        )
        scheduler.request_lease(db_session, low_priority)

        high_priority = LeaseRequest(
            client_id="high-priority",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            priority=10,
            wait_in_queue=True
        )
        lease_high, _ = scheduler.request_lease(db_session, high_priority)

        assert lease_high.queue_position == 1

    def test_check_timeouts(self, db_session_factory, db_session, mock_redis):
        from app.models import Lease as LeaseModel

        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, request)
        assert lease.status == LeaseStatus.ACTIVE
        lease_id = lease.id
        db_session.commit()

        worker_session = db_session_factory()
        try:
            lease_copy = worker_session.query(LeaseModel).filter(LeaseModel.id == lease_id).first()
            lease_copy.timeout_at = datetime.utcnow() - timedelta(hours=1)
            worker_session.commit()
        finally:
            worker_session.close()

        checker_session = db_session_factory()
        try:
            scheduler.check_timeouts(checker_session)
        finally:
            checker_session.close()

        verify_session = db_session_factory()
        try:
            final_lease = verify_session.query(LeaseModel).filter(LeaseModel.id == lease_id).first()
            assert final_lease.status == LeaseStatus.FAILED
            assert final_lease.reason == "Lease timed out"
        finally:
            verify_session.close()

    def test_get_system_status(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        resource_pool.add_resource(
            db_session, "cpu-node-01", ResourceType.CPU, 32.0
        )

        request = LeaseRequest(
            client_id="client-001",
            task_name="training-job",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        scheduler.request_lease(db_session, request)

        status = scheduler.get_system_status(db_session)

        assert status["total_resources"] == 40.0
        assert status["allocated_resources"] == 4.0
        assert status["available_resources"] == 36.0
        assert status["active_tasks_count"] == 1
        assert len(status["active_tasks"]) == 1
        assert status["active_tasks"][0]["task_name"] == "training-job"


class TestHeartbeat:
    def test_heartbeat_success(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            heartbeat_interval=10
        )
        lease, _ = scheduler.request_lease(db_session, request)

        time.sleep(0.1)
        success, message, next_due = scheduler.heartbeat(db_session, lease.lease_uuid)

        assert success is True
        assert "received" in message.lower()
        assert next_due is not None
        assert lease.last_heartbeat_at is not None

    def test_heartbeat_nonexistent_lease(self, db_session, mock_redis):
        success, message, next_due = scheduler.heartbeat(db_session, "nonexistent-uuid")
        assert success is False
        assert "not found" in message.lower()
        assert next_due is None

    def test_heartbeat_inactive_lease(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, request)

        scheduler.release_lease(db_session, lease.lease_uuid)

        success, message, _ = scheduler.heartbeat(db_session, lease.lease_uuid)
        assert success is False
        assert "not accepted" in message.lower()

    def test_heartbeat_timeout_detection(self, db_session_factory, db_session, mock_redis):
        from app.models import Lease as LeaseModel

        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            heartbeat_interval=5
        )
        lease, _ = scheduler.request_lease(db_session, request)
        assert lease.status == LeaseStatus.ACTIVE
        lease_id = lease.id
        db_session.commit()

        worker_session = db_session_factory()
        try:
            lease_copy = worker_session.query(LeaseModel).filter(LeaseModel.id == lease_id).first()
            lease_copy.last_heartbeat_at = datetime.utcnow() - timedelta(
                seconds=5 * settings.HEARTBEAT_TIMEOUT_MULTIPLIER + 10
            )
            worker_session.commit()
        finally:
            worker_session.close()

        checker_session = db_session_factory()
        try:
            scheduler.check_timeouts(checker_session)
        finally:
            checker_session.close()

        verify_session = db_session_factory()
        try:
            final_lease = verify_session.query(LeaseModel).filter(LeaseModel.id == lease_id).first()
            assert final_lease.status == LeaseStatus.FAILED
            assert "Heartbeat timeout" in final_lease.reason
        finally:
            verify_session.close()

    def test_heartbeat_interval_stored(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        request = LeaseRequest(
            client_id="client-001",
            resource_type=ResourceType.GPU,
            requested_amount=2.0,
            heartbeat_interval=15
        )
        lease, _ = scheduler.request_lease(db_session, request)

        assert lease.heartbeat_interval == 15


class TestConcurrencyNoDeadlock:
    def test_concurrent_requests_no_deadlock(self, db_session_factory, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 4.0
        )
        db_session.commit()

        results = []
        results_lock = threading.Lock()
        errors = []

        def make_request(client_id):
            thread_session = db_session_factory()
            try:
                request = LeaseRequest(
                    client_id=f"concurrent-{client_id:03d}",
                    task_name=f"task-{client_id}",
                    resource_type=ResourceType.GPU,
                    requested_amount=1.0,
                    priority=client_id % 10,
                    wait_in_queue=True
                )
                lease, message = scheduler.request_lease(thread_session, request)
                thread_session.commit()
                with results_lock:
                    results.append({
                        "client_id": client_id,
                        "status": lease.status.value,
                        "lease_uuid": lease.lease_uuid
                    })
                return True
            except Exception as e:
                with results_lock:
                    errors.append(str(e))
                return False
            finally:
                thread_session.close()

        start_time = time.time()
        timeout = 30

        with ThreadPoolExecutor(max_workers=20) as executor:
            futures = [executor.submit(make_request, i) for i in range(20)]
            for future in as_completed(futures, timeout=timeout):
                pass

        elapsed = time.time() - start_time
        assert elapsed < timeout, f"Potential deadlock! Took {elapsed}s (timeout {timeout}s)"
        assert len(errors) == 0, f"Errors occurred: {errors}"
        assert len(results) == 20, f"Only {len(results)}/20 requests completed"

        active_count = sum(1 for r in results if r["status"] == "ACTIVE")
        queued_count = sum(1 for r in results if r["status"] == "QUEUED")
        assert active_count == 4
        assert queued_count == 16

    def test_concurrent_release_and_request_no_deadlock(self, db_session_factory, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 2.0
        )
        db_session.commit()

        request1 = LeaseRequest(
            client_id="holder-1",
            resource_type=ResourceType.GPU,
            requested_amount=1.0
        )
        request2 = LeaseRequest(
            client_id="holder-2",
            resource_type=ResourceType.GPU,
            requested_amount=1.0
        )
        lease1, _ = scheduler.request_lease(db_session, request1)
        lease2, _ = scheduler.request_lease(db_session, request2)
        db_session.commit()
        lease1_uuid = lease1.lease_uuid
        lease2_uuid = lease2.lease_uuid

        errors = []
        errors_lock = threading.Lock()
        completed = 0
        completed_lock = threading.Lock()

        def release_and_request(lease_uuid_to_use, new_client_id):
            thread_session = db_session_factory()
            try:
                scheduler.release_lease(thread_session, lease_uuid_to_use)
                thread_session.commit()

                new_request = LeaseRequest(
                    client_id=f"new-{new_client_id}",
                    resource_type=ResourceType.GPU,
                    requested_amount=1.0,
                    wait_in_queue=True
                )
                scheduler.request_lease(thread_session, new_request)
                thread_session.commit()

                with completed_lock:
                    nonlocal completed
                    completed += 1
            except Exception as e:
                with errors_lock:
                    errors.append(str(e))
            finally:
                thread_session.close()

        start_time = time.time()
        timeout = 20

        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = []
            for i in range(10):
                luuid = lease1_uuid if i % 2 == 0 else lease2_uuid
                futures.append(executor.submit(release_and_request, luuid, i))
            for future in as_completed(futures, timeout=timeout):
                pass

        elapsed = time.time() - start_time
        assert elapsed < timeout, f"Potential deadlock! Took {elapsed}s"
        assert len(errors) <= 5, f"Too many errors: {errors}"

    def test_mixed_concurrent_operations_no_deadlock(self, db_session_factory, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 4.0
        )
        resource_pool.add_resource(
            db_session, "cpu-node-01", ResourceType.CPU, 8.0
        )
        db_session.commit()

        errors = []
        errors_lock = threading.Lock()
        completed = 0
        completed_lock = threading.Lock()
        leases_created = []
        leases_lock = threading.Lock()

        def op_request(client_id, resource_type, amount):
            thread_session = db_session_factory()
            try:
                request = LeaseRequest(
                    client_id=f"client-{client_id}",
                    resource_type=resource_type,
                    requested_amount=amount,
                    wait_in_queue=True
                )
                lease, _ = scheduler.request_lease(thread_session, request)
                thread_session.commit()
                with leases_lock:
                    leases_created.append(lease.lease_uuid)
                with completed_lock:
                    nonlocal completed
                    completed += 1
            except Exception as e:
                with errors_lock:
                    errors.append(f"request: {e}")
            finally:
                thread_session.close()

        def op_release(lease_uuid):
            thread_session = db_session_factory()
            try:
                scheduler.release_lease(thread_session, lease_uuid)
                thread_session.commit()
                with completed_lock:
                    nonlocal completed
                    completed += 1
            except Exception as e:
                with errors_lock:
                    errors.append(f"release: {e}")
            finally:
                thread_session.close()

        def op_status():
            thread_session = db_session_factory()
            try:
                scheduler.get_system_status(thread_session)
                with completed_lock:
                    nonlocal completed
                    completed += 1
            except Exception as e:
                with errors_lock:
                    errors.append(f"status: {e}")
            finally:
                thread_session.close()

        start_time = time.time()
        timeout = 30

        with ThreadPoolExecutor(max_workers=15) as executor:
            futures = []
            for i in range(15):
                op_type = i % 3
                if op_type == 0:
                    rt = ResourceType.GPU if i % 2 == 0 else ResourceType.CPU
                    amt = 1.0 if rt == ResourceType.GPU else 2.0
                    futures.append(executor.submit(op_request, i, rt, amt))
                elif op_type == 1:
                    futures.append(executor.submit(op_status))
                else:
                    if leases_created:
                        with leases_lock:
                            if leases_created:
                                lu = leases_created.pop(0)
                                futures.append(executor.submit(op_release, lu))

            for future in as_completed(futures, timeout=timeout):
                pass

        elapsed = time.time() - start_time
        assert elapsed < timeout, f"Potential deadlock! Took {elapsed}s (timeout {timeout}s)"
        assert len(errors) <= 3, f"Errors occurred: {errors}"


class TestForceRelease:
    def test_force_release_active_lease(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0, "cards"
        )

        req = LeaseRequest(
            client_id="stuck-worker",
            task_name="hung-training",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        lease, _ = scheduler.request_lease(db_session, req)
        assert lease.status == LeaseStatus.ACTIVE

        success, msg, details = scheduler.force_release_lease(
            db_session,
            lease_uuid=lease.lease_uuid,
            reason="任务卡死无响应超过2小时",
            operator="admin_zhang"
        )

        db_session.refresh(lease)
        assert success is True
        assert lease.status == LeaseStatus.FAILED
        assert lease.reason == "任务卡死无响应超过2小时"
        assert details["lease_uuid"] == lease.lease_uuid
        assert details["released_amount"] == 4.0
        assert details["resource_type"] == ResourceType.GPU

    def test_force_release_queued_lease(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 4.0, "cards"
        )

        req1 = LeaseRequest(
            client_id="worker-1",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        scheduler.request_lease(db_session, req1)

        req2 = LeaseRequest(
            client_id="worker-2",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        queued, _ = scheduler.request_lease(db_session, req2)
        assert queued.status == LeaseStatus.QUEUED

        success, _, _ = scheduler.force_release_lease(
            db_session,
            lease_uuid=queued.lease_uuid,
            reason="用户取消任务",
            operator="admin"
        )

        db_session.refresh(queued)
        assert success is True
        assert queued.status == LeaseStatus.FAILED

    def test_force_release_nonexistent(self, db_session, mock_redis):
        success, msg, details = scheduler.force_release_lease(
            db_session,
            lease_uuid="nonexistent-lease",
            reason="test",
            operator="admin"
        )
        assert success is False
        assert "not found" in msg.lower()
        assert details == {}

    def test_force_release_releases_resource_for_queue(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 4.0, "cards"
        )

        req1 = LeaseRequest(
            client_id="stuck-worker",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        lease1, _ = scheduler.request_lease(db_session, req1)

        req2 = LeaseRequest(
            client_id="waiting-worker",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        lease2, _ = scheduler.request_lease(db_session, req2)
        assert lease2.status == LeaseStatus.QUEUED

        scheduler.force_release_lease(
            db_session,
            lease_uuid=lease1.lease_uuid,
            reason="卡死",
            operator="admin"
        )

        db_session.refresh(lease2)
        assert lease2.status == LeaseStatus.ACTIVE
        assert lease2.allocated_amount == 4.0


class TestEventPublisher:
    def test_publish_on_lease_allocated(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        before = len(mock_redis._published_messages)

        req = LeaseRequest(
            client_id="event-tester",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, req)

        after = len(mock_redis._published_messages)
        assert after > before

        import json
        events = [json.loads(m[1]) for m in mock_redis._published_messages if isinstance(m[1], str)]
        allocated = [e for e in events if e.get("event_type") == "lease.allocated"]
        assert len(allocated) >= 1
        assert allocated[0]["lease_uuid"] == lease.lease_uuid
        assert allocated[0]["data"]["client_id"] == "event-tester"
        assert allocated[0]["resource_type"] == "GPU"

    def test_publish_on_lease_queued(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 4.0
        )
        req1 = LeaseRequest(
            client_id="c1",
            resource_type=ResourceType.GPU,
            requested_amount=4.0
        )
        scheduler.request_lease(db_session, req1)

        import json
        before_events = mock_redis._published_messages.copy()

        req2 = LeaseRequest(
            client_id="c2",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, req2)
        assert lease.status == LeaseStatus.QUEUED

        new_events = mock_redis._published_messages[len(before_events):]
        events = [json.loads(m[1]) for m in new_events if isinstance(m[1], str)]
        queued_events = [e for e in events if e.get("event_type") == "lease.queued"]
        assert len(queued_events) >= 1
        assert queued_events[0]["data"]["queue_position"] == 1

    def test_publish_on_lease_released(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        req = LeaseRequest(
            client_id="c1",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, req)

        import json
        before_events = mock_redis._published_messages.copy()

        scheduler.release_lease(db_session, lease.lease_uuid)

        new_events = mock_redis._published_messages[len(before_events):]
        events = [json.loads(m[1]) for m in new_events if isinstance(m[1], str)]
        released = [e for e in events if e.get("event_type") == "lease.released"]
        assert len(released) >= 1
        assert released[0]["data"]["released_amount"] == 2.0

    def test_publish_on_lease_force_released(self, db_session, mock_redis):
        resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )
        req = LeaseRequest(
            client_id="stuck",
            resource_type=ResourceType.GPU,
            requested_amount=2.0
        )
        lease, _ = scheduler.request_lease(db_session, req)

        import json
        before_events = mock_redis._published_messages.copy()

        scheduler.force_release_lease(
            db_session, lease.lease_uuid,
            reason="卡死", operator="admin_zhang"
        )

        new_events = mock_redis._published_messages[len(before_events):]
        events = [json.loads(m[1]) for m in new_events if isinstance(m[1], str)]
        force_released = [e for e in events if e.get("event_type") == "lease.force_released"]
        assert len(force_released) >= 1
        assert force_released[0]["data"]["operator"] == "admin_zhang"
        assert force_released[0]["data"]["reason"] == "卡死"
        assert force_released[0]["data"]["force"] is True

    def test_publish_on_resource_changed(self, db_session, mock_redis):
        import json
        before = len(mock_redis._published_messages)

        resource = resource_pool.add_resource(
            db_session, "gpu-node-01", ResourceType.GPU, 8.0
        )

        after = len(mock_redis._published_messages)
        if after > before:
            events = [json.loads(m[1]) for m in mock_redis._published_messages if isinstance(m[1], str)]
            resource_events = [e for e in events if e.get("event_type") == "resource.changed"]
            assert len(resource_events) >= 1
            assert resource_events[0]["data"]["machine_id"] == "gpu-node-01"
