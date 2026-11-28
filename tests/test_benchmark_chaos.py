import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, "/home/ubuntu/.hermes/installs/5f0a1ff4045d044e/environments/5456254114604c75ba8e317b04979ccb/venv/lib/python3.14/site-packages")
import signal
import subprocess
import time
import asyncio
import httpx
import pytest

@pytest.mark.asyncio
async def test_2000_writes_chaos_benchmark(tmp_path):
    base_dir = tmp_path / "chaos_2000"
    base_dir.mkdir(exist_ok=True)

    env1 = os.environ.copy()
    env1.update({"NODE_ID": "node1", "PORT": "8201", "TCP_PORT": "9201", "PEERS": "node2:localhost:9202,node3:localhost:9203"})
    env2 = os.environ.copy()
    env2.update({"NODE_ID": "node2", "PORT": "8202", "TCP_PORT": "9202", "PEERS": "node1:localhost:9201,node3:localhost:9203"})
    env3 = os.environ.copy()
    env3.update({"NODE_ID": "node3", "PORT": "8203", "TCP_PORT": "9203", "PEERS": "node1:localhost:9201,node2:localhost:9202"})

    uvicorn_bin = "/home/ubuntu/.hermes/installs/5f0a1ff4045d044e/environments/5456254114604c75ba8e317b04979ccb/venv/bin/uvicorn"
    p1 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8201"], env=env1, preexec_fn=os.setsid)
    p2 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8202"], env=env2, preexec_fn=os.setsid)
    p3 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8203"], env=env3, preexec_fn=os.setsid)

    await asyncio.sleep(3.5) # Wait for startup & election

    ports = [8201, 8202, 8203]
    async with httpx.AsyncClient(timeout=10.0) as client:
        # Find initial leader
        leader_port = None
        for p in ports:
            try:
                resp = await client.get(f"http://localhost:{p}/health")
                if resp.json().get("state") == "Leader":
                    leader_port = p
                    break
            except Exception:
                continue
        if not leader_port:
            leader_port = 8201

        start_time = time.time()
        latencies = []

        # Fire 2000 concurrent or batched writes
        batch_size = 100
        for i in range(0, 2000, batch_size):
            tasks = []
            for j in range(i, min(i + batch_size, 2000)):
                key = f"key_{j}"
                val = f"val_{j}"
                async def do_put(kp=key, vp=val):
                    t0 = time.time()
                    try:
                        r = await client.put(f"http://localhost:{leader_port}/kv/{kp}", json={"value": vp})
                        if r.status_code == 421:
                            # Handle dynamic leader shift
                            new_leader = leader_port
                            for tp in ports:
                                try:
                                    sr = await client.get(f"http://localhost:{tp}/health")
                                    if sr.json().get("state") == "Leader":
                                        new_leader = tp
                                        break
                                except Exception:
                                    pass
                            leader_port = new_leader
                            r = await client.put(f"http://localhost:{leader_port}/kv/{kp}", json={"value": vp})
                        latencies.append((time.time() - t0) * 1000)
                        return r.status_code
                    except Exception:
                        return 500
                tasks.append(do_put())
            
            # Mid-stream chaos at write 1,000: SIGKILL active leader
            if i == 1000:
                # Find active leader PID and kill it
                active_leader_pid = None
                if leader_port == 8201: active_leader_pid = p1.pid
                elif leader_port == 8202: active_leader_pid = p2.pid
                elif leader_port == 8203: active_leader_pid = p3.pid
                if active_leader_pid:
                    os.killpg(active_leader_pid, signal.SIGKILL)
                    await asyncio.sleep(1.0) # Wait for re-election

            results = await asyncio.gather(*tasks)

        duration = time.time() - start_time
        throughput = 2000 / duration
        latencies.sort()
        p50 = latencies[len(latencies) // 2] if latencies else 0
        p99 = latencies[int(len(latencies) * 0.99)] if latencies else 0

        print(f"\n--- BENCHMARK RESULTS ---")
        print(f"Total Writes: 2000")
        print(f"Duration: {duration:.2f}s")
        print(f"Throughput: {throughput:.2f} ops/sec")
        print(f"p50 Latency: {p50:.2f}ms")
        print(f"p99 Latency: {p99:.2f}ms")

    # Cleanup processes
    for proc in [p1, p2, p3]:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            proc.wait(timeout=2)
        except Exception:
            proc.kill()
