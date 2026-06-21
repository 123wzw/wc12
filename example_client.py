import httpx
import time
import json
import threading
import random
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_URL = "http://localhost:8000"


def example_basic_workflow():
    print("=" * 60)
    print("示例 1: 基础工作流 + 心跳检测")
    print("=" * 60)

    with httpx.Client(timeout=30.0) as client:
        print("\n1. 检查服务健康状态...")
        response = client.get(f"{BASE_URL}/health")
        print(f"   状态: {response.json()}")

        print("\n2. 注册GPU资源池...")
        gpu_machines = [
            {"machine_id": "gpu-node-01", "resource_type": "GPU", "total_amount": 4.0, "unit": "cards"},
            {"machine_id": "gpu-node-02", "resource_type": "GPU", "total_amount": 4.0, "unit": "cards"},
        ]

        for machine in gpu_machines:
            client.post(f"{BASE_URL}/api/resources", json=machine)
            print(f"   ✓ 已注册: {machine['machine_id']}")

        print("\n3. 请求租赁资源并启动心跳...")
        task = {
            "client_id": "research-lab-01",
            "task_name": "BERT-large训练",
            "resource_type": "GPU",
            "requested_amount": 4.0,
            "priority": 8,
            "wait_in_queue": True,
            "heartbeat_interval": 10
        }

        response = client.post(f"{BASE_URL}/api/leases", json=task)
        result = response.json()
        lease_uuid = result["lease_uuid"]
        print(f"   租赁ID: {lease_uuid}")
        print(f"   状态: {result['status']}")
        print(f"   心跳间隔: {result.get('heartbeat_interval', 30)}秒")

        if result["status"] == "ACTIVE":
            print(f"\n4. 模拟任务运行，持续发送心跳（演示3次）...")
            for i in range(3):
                time.sleep(2)
                hb_response = client.post(f"{BASE_URL}/api/leases/{lease_uuid}/heartbeat")
                hb_result = hb_response.json()
                print(f"   心跳 #{i+1}: {'✓' if hb_result['success'] else '✗'} {hb_result['message']}")
                if hb_result.get("next_heartbeat_due"):
                    print(f"           下次截止: {hb_result['next_heartbeat_due']}")

            print(f"\n5. 正常释放资源...")
            release_response = client.post(
                f"{BASE_URL}/api/leases/release",
                json={"lease_uuid": lease_uuid}
            )
            print(f"   释放结果: {release_response.json()}")


def example_concurrent_requests():
    print("\n" + "=" * 60)
    print("示例 2: 高并发资源请求（验证无死锁）")
    print("=" * 60)

    with httpx.Client(timeout=30.0) as client:
        print("\n1. 准备稀缺资源（仅2张GPU）...")
        client.post(f"{BASE_URL}/api/resources", json={
            "machine_id": "concurrent-gpu-01",
            "resource_type": "GPU",
            "total_amount": 2.0,
            "unit": "cards"
        })
        print("   ✓ 资源池: GPU x 2")

        print("\n2. 同时启动10个客户端请求资源...")
        results = []
        lock = threading.Lock()

        def make_request(client_id):
            try:
                with httpx.Client(timeout=30.0) as c:
                    response = c.post(f"{BASE_URL}/api/leases", json={
                        "client_id": f"concurrent-client-{client_id:02d}",
                        "task_name": f"并发任务-{client_id}",
                        "resource_type": "GPU",
                        "requested_amount": 1.0,
                        "priority": random.randint(1, 10),
                        "wait_in_queue": True
                    })
                    result = response.json()
                    with lock:
                        results.append({
                            "client": client_id,
                            "status": result["status"],
                            "queue_pos": result.get("queue_position", 0)
                        })
                    return result
            except Exception as e:
                with lock:
                    results.append({
                        "client": client_id,
                        "status": "ERROR",
                        "error": str(e)
                    })
                return None

        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(make_request, i) for i in range(1, 11)]
            for future in as_completed(futures):
                pass

        print(f"\n3. 并发请求结果（全部无死锁返回）:")
        results.sort(key=lambda x: x["client"])
        for r in results:
            if r["status"] == "ACTIVE":
                icon = "✓"
            elif r["status"] == "QUEUED":
                icon = f"⏳ (队列#{r['queue_pos']})"
            elif r["status"] == "ERROR":
                icon = "✗ 错误"
            else:
                icon = f"· {r['status']}"
            print(f"   客户端 {r['client']:02d}: {icon}")

        active_count = sum(1 for r in results if r["status"] == "ACTIVE")
        queued_count = sum(1 for r in results if r["status"] == "QUEUED")
        print(f"\n   总计: {active_count}个已分配, {queued_count}个排队中")

        print("\n4. 查看系统最终状态...")
        status = client.get(f"{BASE_URL}/api/status").json()
        print(f"   活跃任务: {status['active_tasks_count']}")
        print(f"   排队任务: {status['queued_tasks_count']}")
        print(f"   资源利用率: {status['overall_utilization']}%")


def example_heartbeat_timeout_simulation():
    print("\n" + "=" * 60)
    print("示例 3: 客户端掉线心跳超时检测")
    print("=" * 60)

    with httpx.Client(timeout=30.0) as client:
        print("\n1. 注册资源...")
        client.post(f"{BASE_URL}/api/resources", json={
            "machine_id": "heartbeat-test-01",
            "resource_type": "CPU",
            "total_amount": 4.0,
            "unit": "cores"
        })

        print("\n2. 请求租赁（短心跳间隔5秒）...")
        response = client.post(f"{BASE_URL}/api/leases", json={
            "client_id": "flaky-client",
            "task_name": "易掉线任务",
            "resource_type": "CPU",
            "requested_amount": 2.0,
            "priority": 5,
            "heartbeat_interval": 5
        })
        result = response.json()
        lease_uuid = result["lease_uuid"]
        print(f"   租赁ID: {lease_uuid}")
        print(f"   状态: {result['status']}")
        print(f"   心跳间隔: {result['heartbeat_interval']}秒")
        print(f"   超时判定: {result['heartbeat_interval'] * 3}秒无心跳即视为掉线")

        print("\n3. 发送正常心跳2次...")
        for i in range(2):
            time.sleep(1)
            hb = client.post(f"{BASE_URL}/api/leases/{lease_uuid}/heartbeat").json()
            print(f"   心跳 #{i+1}: {'✓' if hb['success'] else '✗'}")

        print("\n4. 模拟客户端掉线（停止发送心跳）...")
        print("   注: 后台巡检线程每分钟检查一次心跳超时")
        print("   实际生产环境中会自动释放僵尸租赁")
        print("\n   可手动调用检查: scheduler.check_timeouts()")
        print("   超时原因会记录为: 'Heartbeat timeout - client appears offline'")


def example_force_release():
    print("\n" + "=" * 60)
    print("示例 4: 管理员强制释放卡死任务")
    print("=" * 60)

    with httpx.Client(timeout=30.0) as client:
        print("\n1. 注册GPU资源...")
        client.post(f"{BASE_URL}/api/resources", json={
            "machine_id": "force-release-gpu",
            "resource_type": "GPU",
            "total_amount": 8.0,
            "unit": "cards"
        })
        print("   ✓ GPU x 8 已就绪")

        print("\n2. 启动一个卡死的训练任务...")
        response = client.post(f"{BASE_URL}/api/leases", json={
            "client_id": "stuck-worker-99",
            "task_name": "卡死的BERT训练-已运行5小时",
            "resource_type": "GPU",
            "requested_amount": 4.0,
            "priority": 3,
            "heartbeat_interval": 30
        })
        stuck_lease = response.json()
        lease_uuid = stuck_lease["lease_uuid"]
        print(f"   租赁ID: {lease_uuid}")
        print(f"   状态: {stuck_lease['status']}")
        print(f"   占用: {stuck_lease['allocated_amount']} GPU on {stuck_lease['machine_id']}")

        print("\n3. 同时另一个任务在排队等待...")
        response2 = client.post(f"{BASE_URL}/api/leases", json={
            "client_id": "waiting-worker",
            "task_name": "紧急推理任务",
            "resource_type": "GPU",
            "requested_amount": 4.0,
            "priority": 10,
            "heartbeat_interval": 15
        })
        waiting = response2.json()
        print(f"   排队任务: {waiting['task_name']}")
        print(f"   队列位置: #{waiting['queue_position']}")

        print("\n4. 管理员发现卡死，调用强制释放接口...")
        force_response = client.post(f"{BASE_URL}/api/leases/force-release", json={
            "lease_uuid": lease_uuid,
            "reason": "任务卡死5小时无输出，GPU利用率0%，进程疑似死锁",
            "operator": "admin_zhangwei"
        })
        force_result = force_response.json()
        print(f"   释放成功: {'✓' if force_result['success'] else '✗'}")
        print(f"   释放资源: {force_result['released_amount']} GPU on {force_result['machine_id']}")

        print("\n5. 检查排队任务是否自动获得资源...")
        time.sleep(0.5)
        check = client.get(f"{BASE_URL}/api/leases/{waiting['lease_uuid']}").json()
        print(f"   原排队任务状态: {check['status']}")
        if check["status"] == "ACTIVE":
            print(f"   ✓ 已自动分配到 {check['machine_id']}")
        else:
            print(f"   队列位置: #{check['queue_position']}")

        print("\n6. 查看卡死任务的终止记录...")
        final = client.get(f"{BASE_URL}/api/leases/{lease_uuid}").json()
        print(f"   最终状态: {final['status']}")
        print(f"   终止原因: {final['reason']}")


def example_sse_event_stream():
    print("\n" + "=" * 60)
    print("示例 5: SSE 实时事件流订阅（前端看板对接）")
    print("=" * 60)

    print("\n📌 SSE 接口: GET /api/events/stream")
    print("   支持过滤参数:")
    print("     - resource_type=GPU  只订阅指定资源类型")
    print("     - event_type=lease.allocated  只订阅指定事件类型")
    print("\n📌 可用事件类型:")
    print("     • lease.allocated     资源分配成功")
    print("     • lease.queued        进入排队队列")
    print("     • lease.released      正常释放")
    print("     • lease.force_released 管理员强制释放")
    print("     • lease.rejected      请求被驳回")
    print("     • lease.failed        请求失败")
    print("     • resource.changed    资源池变动")
    print("     • stream.connected    连接建立成功")

    print("\n1. 先注册资源...")
    with httpx.Client(timeout=30.0) as client:
        client.post(f"{BASE_URL}/api/resources", json={
            "machine_id": "sse-demo-gpu",
            "resource_type": "GPU",
            "total_amount": 4.0,
            "unit": "cards"
        })

    print("\n2. 启动SSE订阅（演示10秒，期间会触发几个操作）...")
    print("   ─────── 实时事件流 ───────")

    stop_event = threading.Event()
    events_received = []

    def listen_events():
        try:
            with httpx.stream(
                "GET", f"{BASE_URL}/api/events/stream",
                timeout=httpx.Timeout(15.0, connect=5.0)
            ) as response:
                for line in response.iter_lines():
                    if stop_event.is_set():
                        break
                    if line and line.startswith("data: "):
                        try:
                            event = json.loads(line[6:])
                            events_received.append(event)
                            ts = event.get("timestamp", "")[11:19]
                            etype = event.get("event_type", "")
                            data = event.get("data", {})
                            if etype == "lease.allocated":
                                print(f"   [{ts}] ✓ 分配成功: {data.get('client_id')} 获得 {data.get('allocated_amount')} {data.get('machine_id', '')}")
                            elif etype == "lease.queued":
                                print(f"   [{ts}] ⏳ 排队: {data.get('client_id')} 位置#{data.get('queue_position')}")
                            elif etype == "lease.released":
                                print(f"   [{ts}] ← 释放: {data.get('client_id')} 归还 {data.get('released_amount')}")
                            elif etype == "lease.force_released":
                                print(f"   [{ts}] ⚠ 强制释放: 操作人={data.get('operator')} 原因={data.get('reason')}")
                            elif etype == "lease.rejected":
                                print(f"   [{ts}] ✗ 驳回: {data.get('client_id')} - {data.get('reason')}")
                            elif etype == "resource.changed":
                                print(f"   [{ts}] 📦 资源变动: {data.get('machine_id')} 可用={data.get('available_amount')}/{data.get('total_amount')}")
                            elif etype == "stream.connected":
                                print(f"   [{ts}] 🔌 连接已建立")
                        except (json.JSONDecodeError, IndexError):
                            continue
        except Exception as e:
            if not stop_event.is_set():
                print(f"   连接错误: {e}")

    listener = threading.Thread(target=listen_events, daemon=True)
    listener.start()
    time.sleep(1.0)

    try:
        with httpx.Client(timeout=30.0) as client:
            lease_uuids = []

            for i in range(1, 4):
                resp = client.post(f"{BASE_URL}/api/leases", json={
                    "client_id": f"sse-demo-client-{i}",
                    "task_name": f"SSE演示任务-{i}",
                    "resource_type": "GPU",
                    "requested_amount": 2.0,
                    "priority": 5,
                    "heartbeat_interval": 30
                })
                result = resp.json()
                lease_uuids.append(result["lease_uuid"])
                time.sleep(0.3)

            if lease_uuids:
                client.post(f"{BASE_URL}/api/leases/release", json={
                    "lease_uuid": lease_uuids[0]
                })
                time.sleep(0.3)

                client.post(f"{BASE_URL}/api/leases/force-release", json={
                    "lease_uuid": lease_uuids[-1],
                    "reason": "演示强制释放",
                    "operator": "demo-admin"
                })

        time.sleep(1.5)
    finally:
        stop_event.set()
        listener.join(timeout=2)

    print(f"   ────────────────────────────────")
    print(f"\n3. 统计: 共接收 {len(events_received)} 个事件")
    event_types = {}
    for e in events_received:
        et = e.get("event_type", "unknown")
        event_types[et] = event_types.get(et, 0) + 1
    for et, count in sorted(event_types.items()):
        print(f"   • {et}: {count}次")


if __name__ == "__main__":
    try:
        example_basic_workflow()
        print("\n")
        example_concurrent_requests()
        print("\n")
        example_heartbeat_timeout_simulation()
        print("\n")
        example_force_release()
        print("\n")
        example_sse_event_stream()
        print("\n" + "=" * 60)
        print("所有示例执行完成!")
        print("=" * 60)
    except httpx.ConnectError:
        print("\n❌ 无法连接到服务器!")
        print("请先启动服务器: python main.py")
        print("并确保MySQL和Redis服务已启动")
