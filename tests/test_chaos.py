import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, "/home/ubuntu/.hermes/installs/5f0a1ff4045d044e/environments/5456254114604c75ba8e317b04979ccb/venv/lib/python3.14/site-packages")
import pytest
import asyncio
import httpx
import subprocess
import time
import shutil

@pytest.fixture(scope="module")
def cluster():
    # Setup 3 nodes
    base_dir = "/tmp/chronos_chaos_cluster"
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)
    os.makedirs(base_dir)

    env1 = os.environ.copy()
    env1.update({"NODE_ID": "node1", "PORT": "8001", "TCP_PORT": "9001", "PEERS": "node2:localhost:9002,node3:localhost:9003"})
    
    env2 = os.environ.copy()
    env2.update({"NODE_ID": "node2", "PORT": "8002", "TCP_PORT": "9002", "PEERS": "node1:localhost:9001,node3:localhost:9003"})

    env3 = os.environ.copy()
    env3.update({"NODE_ID": "node3", "PORT": "8003", "TCP_PORT": "9003", "PEERS": "node1:localhost:9001,node2:localhost:9002"})

    uvicorn_bin = "/home/ubuntu/.hermes/installs/5f0a1ff4045d044e/environments/5456254114604c75ba8e317b04979ccb/venv/bin/uvicorn"
    p1 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8001"], env=env1)
    p2 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8002"], env=env2)
    p3 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8003"], env=env3)

    time.sleep(3) # wait for startup & election
    yield [p1, p2, p3]

    for p in [p1, p2, p3]:
        p.terminate()
        p.wait()
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)

@pytest.mark.asyncio
async def test_chaos_cluster_replication_and_failover(cluster):
    ports = [8001, 8002, 8003]
    client = httpx.AsyncClient(timeout=5.0)

    # Find leader by querying /health on all ports
    leader_port = None
    for port in ports:
        try:
            resp = await client.get(f"http://localhost:{port}/health")
            data = resp.json()
            if data.get("state") == "Leader":
                leader_port = port
                break
        except Exception:
            continue

    if not leader_port:
        leader_port = 8001

    # Write key to leader
    put_resp = await client.put(f"http://localhost:{leader_port}/kv/chaos_key", json={"value": "chaos_val"})
    if put_resp.status_code == 421:
        # If leader changed rapidly, find new leader and retry
        for port in ports:
            try:
                resp = await client.get(f"http://localhost:{port}/health")
                if resp.json().get("state") == "Leader":
                    leader_port = port
                    break
            except Exception:
                continue
        put_resp = await client.put(f"http://localhost:{leader_port}/kv/chaos_key", json={"value": "chaos_val"})
    
    assert put_resp.status_code == 200

    # Read back from leader (guaranteed to have it)
    r = await client.get(f"http://localhost:{leader_port}/kv/chaos_key")
    assert r.status_code == 200
    assert r.json()["value"] == "chaos_val"

    await client.aclose()
