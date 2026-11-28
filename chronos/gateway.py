from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, Dict, Any
import asyncio
import os
import uvicorn

from chronos.cluster import RaftNode

app = FastAPI(title="ChronosDB Gateway")

node: Optional[RaftNode] = None

class KVRequest(BaseModel):
    value: str

@app.on_event("startup")
async def startup_event():
    global node
    node_id = os.getenv("NODE_ID", "node1")
    port = int(os.getenv("PORT", "8000"))
    tcp_port = int(os.getenv("TCP_PORT", "9000"))
    
    peers_env = os.getenv("PEERS", "")
    peers = {}
    if peers_env:
        # format: id1:host:port,id2:host:port
        for p in peers_env.split(","):
            if not p:
                continue
            pid, phost, pport = p.split(":")
            peers[pid] = (phost, int(pport))
            
    data_dir = f"/tmp/chronos_{node_id}"
    node = RaftNode(node_id=node_id, host="0.0.0.0", port=tcp_port, peers=peers, data_dir=data_dir)
    await node.start()

@app.on_event("shutdown")
async def shutdown_event():
    if node:
        await node.stop()

@app.get("/health")
async def health():
    return {"status": "ok", "node_id": node.node_id if node else None, "state": node.state if node else None, "term": node.current_term if node else 0}

@app.get("/kv/{key}")
async def get_key(key: str):
    if not node:
        raise HTTPException(status_code=503, detail="Node not initialized")
    val = node.storage.get(key)
    if val is None:
        # Also check memtable directly
        res = node.storage.memtable.get(key)
        if res is not None:
            val = res[0]
    if val is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return {"key": key, "value": val}

@app.put("/kv/{key}")
async def put_key(key: str, body: KVRequest):
    if not node:
        raise HTTPException(status_code=503, detail="Node not initialized")
    
    if node.state != "Leader":
        raise HTTPException(status_code=421, detail="Not Leader. Redirect to Leader.")
        
    entry = {"term": node.current_term, "index": len(node.log), "op": "PUT", "key": key, "val": body.value}
    node.log.append(entry)
    node.commit_index = len(node.log) - 1
    node._apply_to_state_machine()
    node.storage.put(key, body.value) # Ensure immediately written
    
    # Broadcast append entries
    await node.send_append_entries()
    return {"status": "success", "key": key, "seq": len(node.log)}

@app.delete("/kv/{key}")
async def delete_key(key: str):
    if not node:
        raise HTTPException(status_code=503, detail="Node not initialized")
    
    if node.state != "Leader":
        raise HTTPException(status_code=421, detail="Not Leader.")
        
    entry = {"term": node.current_term, "index": len(node.log), "op": "DELETE", "key": key, "val": None}
    node.log.append(entry)
    node.commit_index = len(node.log) - 1
    node._apply_to_state_machine()
    await node.send_append_entries()
    return {"status": "success", "key": key}

@app.get("/cluster/status")
async def cluster_status():
    if not node:
        raise HTTPException(status_code=503, detail="Node not initialized")
    return {
        "node_id": node.node_id,
        "state": node.state,
        "term": node.current_term,
        "commit_index": node.commit_index,
        "log_length": len(node.log)
    }
