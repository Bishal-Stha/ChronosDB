# ChronosDB

Distributed, fault-tolerant Log-Structured Key-Value Storage Engine & 3-Node Replicated Cluster in pure Python (`asyncio` + raw TCP, zero external DB/consensus libraries).

## Features
- **Storage Engine (`chronos/storage.py`):** Binary WAL with CRC32 checksums, magic bytes, sequence IDs, crash recovery replay, and MemTable.
- **Consensus & Cluster (`chronos/cluster.py`):** Custom length-prefixed binary TCP protocol over asyncio implementing Raft-lite leader election, heartbeats, and log replication.
- **Client Gateway & CLI (`chronos/gateway.py`, `chronos/cli.py`):** FastAPI REST gateway routing writes to current Leader with cluster health and metrics endpoints.
- **Testing (`tests/`):** Pytest suite covering storage engine verification, WAL recovery, and 3-node cluster chaos integration tests.

## Running Tests
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install fastapi uvicorn httpx pytest pytest-asyncio pydantic
pytest tests/ -v
```
