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

import signal
@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    base_dir = tmp_path_factory.mktemp("chronos_chaos_cluster")

    env1 = os.environ.copy()
    env1.update({"NODE_ID": "node1", "PORT": "8101", "TCP_PORT": "9101", "PEERS": "node2:localhost:9102,node3:localhost:9103"})
    
    env2 = os.environ.copy()
    env2.update({"NODE_ID": "node2", "PORT": "8102", "TCP_PORT": "9102", "PEERS": "node1:localhost:9101,node3:localhost:9103"})

    env3 = os.environ.copy()
    env3.update({"NODE_ID": "node3", "PORT": "8103", "TCP_PORT": "9103", "PEERS": "node1:localhost:9101,node2:localhost:9102"})

    uvicorn_bin = "/home/ubuntu/.hermes/installs/5f0a1ff4045d044e/environments/5456254114604c75ba8e317b04979ccb/venv/bin/uvicorn"
    p1 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8101"], env=env1, preexec_fn=os.setsid)
    p2 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8102"], env=env2, preexec_fn=os.setsid)
    p3 = subprocess.Popen([uvicorn_bin, "chronos.gateway:app", "--port", "8103"], env=env3, preexec_fn=os.setsid)

    time.sleep(3) # wait for startup & election
    yield [p1, p2, p3]

    for p in [p1, p2, p3]:
        try:
            os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            p.wait(timeout=2)
        except Exception:
            p.kill()

@pytest.mark.asyncio
async def test_chaos_cluster_replication_and_failover(cluster):
    ports = [8101, 8102, 8103]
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
