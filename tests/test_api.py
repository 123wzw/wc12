import pytest
import json
from unittest.mock import patch, MagicMock

from app.main import app
from fastapi.testclient import TestClient
from app.models import ResourceType, LeaseStatus
from app.database import get_db


@pytest.fixture(scope="function")
def api_client(db_session, mock_redis, override_dependencies):
    def get_test_db():
        try:
            yield db_session
        finally:
            pass

    app.dependency_overrides[get_db] = get_test_db
    with TestClient(app) as c:
        yield c
    app.dependency_overrides.clear()


class TestHealthEndpoints:
    def test_health_check(self, api_client):
        response = api_client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "healthy"

    def test_db_health_check(self, api_client):
        response = api_client.get("/health/db")
        assert response.status_code == 200
        assert response.json()["database"] == "connected"


class TestResourceEndpoints:
    def test_add_resource(self, api_client):
        response = api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0,
                "unit": "cards",
                "location": "rack-01"
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["machine_id"] == "gpu-node-01"
        assert data["resource_type"] == "GPU"
        assert data["total_amount"] == 8.0

    def test_list_resources(self, api_client):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "cpu-node-01",
                "resource_type": "CPU",
                "total_amount": 32.0
            }
        )

        response = api_client.get("/api/resources")
        assert response.status_code == 200
        assert len(response.json()) == 2

        response = api_client.get("/api/resources?resource_type=GPU")
        assert response.status_code == 200
        assert len(response.json()) == 1
        assert response.json()[0]["resource_type"] == "GPU"

    def test_delete_resource(self, api_client):
        add_resp = api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )
        resource_id = add_resp.json()["id"]

        response = api_client.delete(f"/api/resources/{resource_id}")
        assert response.status_code == 200
        assert response.json()["message"] == "Resource deleted successfully"

        response = api_client.get("/api/resources")
        assert response.status_code == 200
        assert len(response.json()) == 0


class TestLeaseEndpoints:
    def _add_gpu_resource(self, api_client):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )

    def test_request_lease_success(self, api_client):
        self._add_gpu_resource(api_client)

        response = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "task_name": "training-job",
                "resource_type": "GPU",
                "requested_amount": 2.0,
                "priority": 5
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "ACTIVE"
        assert data["allocated_amount"] == 2.0
        assert data["machine_id"] == "gpu-node-01"

    def test_request_lease_queued(self, api_client):
        self._add_gpu_resource(api_client)

        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "task_name": "training-job",
                "resource_type": "GPU",
                "requested_amount": 8.0
            }
        )

        response = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-002",
                "task_name": "training-job-2",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "QUEUED"
        assert data["queue_position"] == 1

    def test_request_lease_rejected(self, api_client):
        self._add_gpu_resource(api_client)

        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 8.0
            }
        )

        response = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-002",
                "resource_type": "GPU",
                "requested_amount": 2.0,
                "wait_in_queue": False
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "REJECTED"

    def test_release_lease(self, api_client):
        self._add_gpu_resource(api_client)

        lease_resp = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )
        lease_uuid = lease_resp.json()["lease_uuid"]

        response = api_client.post(
            "/api/leases/release",
            json={"lease_uuid": lease_uuid}
        )

        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert "released" in data["message"]

    def test_release_lease_not_found(self, api_client):
        response = api_client.post(
            "/api/leases/release",
            json={"lease_uuid": "nonexistent-uuid"}
        )

        assert response.status_code == 400
        assert "not found" in response.json()["detail"].lower()

    def test_list_leases(self, api_client):
        self._add_gpu_resource(api_client)

        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )
        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-002",
                "resource_type": "GPU",
                "requested_amount": 8.0,
                "wait_in_queue": False
            }
        )

        response = api_client.get("/api/leases")
        assert response.status_code == 200
        assert len(response.json()) == 2

        response = api_client.get("/api/leases?status=ACTIVE")
        assert response.status_code == 200
        assert len(response.json()) == 1

        response = api_client.get("/api/leases?client_id=client-001")
        assert response.status_code == 200
        assert len(response.json()) == 1

    def test_get_lease(self, api_client):
        self._add_gpu_resource(api_client)

        lease_resp = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )
        lease_uuid = lease_resp.json()["lease_uuid"]

        response = api_client.get(f"/api/leases/{lease_uuid}")
        assert response.status_code == 200
        assert response.json()["lease_uuid"] == lease_uuid

        response = api_client.get("/api/leases/nonexistent-uuid")
        assert response.status_code == 404


class TestHeartbeatEndpoint:
    def _add_gpu_resource(self, api_client):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )

    def test_heartbeat_endpoint_success(self, api_client):
        self._add_gpu_resource(api_client)

        lease_resp = api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0,
                "heartbeat_interval": 10
            }
        )
        lease_uuid = lease_resp.json()["lease_uuid"]

        response = api_client.post(f"/api/leases/{lease_uuid}/heartbeat")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["lease_uuid"] == lease_uuid
        assert data["next_heartbeat_due"] is not None

    def test_heartbeat_endpoint_not_found(self, api_client):
        response = api_client.post("/api/leases/nonexistent-uuid/heartbeat")
        assert response.status_code == 400


class TestSystemStatusEndpoints:
    def _add_gpu_resource(self, api_client):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )

    def test_get_system_status(self, api_client):
        self._add_gpu_resource(api_client)

        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )

        response = api_client.get("/api/status")
        assert response.status_code == 200
        data = response.json()
        assert data["total_resources"] == 8.0
        assert data["allocated_resources"] == 2.0
        assert data["available_resources"] == 6.0
        assert data["active_tasks_count"] == 1
        assert data["queued_tasks_count"] == 0

    def test_get_status_summary(self, api_client):
        self._add_gpu_resource(api_client)

        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 4.0
            }
        )

        response = api_client.get("/api/status/summary")
        assert response.status_code == 200
        data = response.json()
        assert "total_resources" in data
        assert "allocated_resources" in data
        assert data["active_tasks_count"] == 1


class TestForceReleaseEndpoint:
    def _add_gpu_resource(self, api_client):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )

    def test_force_release_success(self, api_client, mock_redis):
        self._add_gpu_resource(api_client)

        lease_resp = api_client.post(
            "/api/leases",
            json={
                "client_id": "stuck-client",
                "task_name": "stuck-training",
                "resource_type": "GPU",
                "requested_amount": 4.0
            }
        )
        lease_uuid = lease_resp.json()["lease_uuid"]

        response = api_client.post(
            "/api/leases/force-release",
            json={
                "lease_uuid": lease_uuid,
                "reason": "任务卡死超过2小时无响应",
                "operator": "admin_zhang"
            }
        )

        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["lease_uuid"] == lease_uuid
        assert data["released_amount"] == 4.0
        assert data["resource_type"] == "GPU"
        assert data["machine_id"] == "gpu-node-01"

        get_resp = api_client.get(f"/api/leases/{lease_uuid}")
        assert get_resp.status_code == 200
        assert get_resp.json()["status"] == "FAILED"
        assert "卡死" in get_resp.json()["reason"]

    def test_force_release_publishes_event(self, api_client, mock_redis):
        self._add_gpu_resource(api_client)

        lease_resp = api_client.post(
            "/api/leases",
            json={
                "client_id": "stuck-client-2",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )
        lease_uuid = lease_resp.json()["lease_uuid"]

        before_count = len(mock_redis._published_messages)

        api_client.post(
            "/api/leases/force-release",
            json={
                "lease_uuid": lease_uuid,
                "reason": "管理员强制释放",
                "operator": "admin"
            }
        )

        after_count = len(mock_redis._published_messages)
        assert after_count > before_count

        published_events = [
            json.loads(msg[1]) for msg in mock_redis._published_messages[before_count:]
            if isinstance(msg[1], str)
        ]
        force_events = [e for e in published_events if e.get("event_type") == "lease.force_released"]
        assert len(force_events) >= 1
        assert force_events[0]["lease_uuid"] == lease_uuid
        assert force_events[0]["data"]["operator"] == "admin"

    def test_force_release_not_found(self, api_client):
        response = api_client.post(
            "/api/leases/force-release",
            json={
                "lease_uuid": "nonexistent",
                "reason": "测试",
                "operator": "admin"
            }
        )
        assert response.status_code == 400


class TestEventEndpoints:
    def test_get_event_types(self, api_client):
        response = api_client.get("/api/events/types")
        assert response.status_code == 200
        data = response.json()
        assert "event_types" in data
        assert "lease.allocated" in data["event_types"]
        assert "lease.force_released" in data["event_types"]
        assert "lease.released" in data["event_types"]
        assert "lease.queued" in data["event_types"]
        assert "resource.changed" in data["event_types"]

    def test_sse_stream_route_exists(self, api_client):
        from fastapi.routing import APIRoute
        routes = [route.path for route in api_client.app.routes if isinstance(route, APIRoute)]
        assert "/api/events/stream" in routes
        assert "/api/events/types" in routes

    def test_sse_stream_emits_on_alloc(self, api_client, mock_redis):
        api_client.post(
            "/api/resources",
            json={
                "machine_id": "gpu-node-01",
                "resource_type": "GPU",
                "total_amount": 8.0
            }
        )
        api_client.post(
            "/api/leases",
            json={
                "client_id": "client-001",
                "resource_type": "GPU",
                "requested_amount": 2.0
            }
        )

        assert len(mock_redis._published_messages) > 0
        import json
        event_messages = [
            json.loads(msg[1]) for msg in mock_redis._published_messages
            if isinstance(msg[1], str)
        ]
        allocated_events = [e for e in event_messages if e.get("event_type") == "lease.allocated"]
        assert len(allocated_events) >= 1
        assert "event_id" in allocated_events[0]
        assert "timestamp" in allocated_events[0]
        assert allocated_events[0]["data"]["allocated_amount"] == 2.0
        assert allocated_events[0]["resource_type"] == "GPU"
