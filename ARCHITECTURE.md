# ChronosDB Architecture & Protocol Specification

## 1. Overview
ChronosDB is a distributed, fault-tolerant Log-Structured Key-Value Storage Engine and 3-Node Replicated Cluster written in pure Python (`asyncio` + raw TCP, zero external DB/consensus libraries).

## 2. Directory Structure & File Ownership
- `/home/ubuntu/projects/chronosdb/chronos/storage.py` (Storage & WAL & SSTable) - Owner: Claude Code
- `/home/ubuntu/projects/chronosdb/chronos/cluster.py` (TCP Raft-lite Consensus & Replication) - Owner: OpenCode
- `/home/ubuntu/projects/chronosdb/chronos/gateway.py` (FastAPI REST Gateway & CLI) - Owner: Antigravity CLI (`agy`)
- `/home/ubuntu/projects/chronosdb/chronos/cli.py` (CLI Client) - Owner: Antigravity CLI (`agy`)
- `/home/ubuntu/projects/chronosdb/tests/test_storage.py` - Owner: Claude Code
- `/home/ubuntu/projects/chronosdb/tests/test_cluster.py` - Owner: OpenCode
- `/home/ubuntu/projects/chronosdb/tests/test_chaos.py` - Owner: QA / Hermes

## 3. Storage Format (chronos/storage.py)
### WAL Binary Record Format
- `crc32` (4 bytes, unsigned int): Checksum of `(magic + txn_id + op_type + key_len + val_len + key + val)`
- `magic` (1 byte): `0x43` ('C')
- `txn_id` (8 bytes, uint64): Transaction / sequence ID
- `op_type` (1 byte): `0x01` = PUT, `0x02` = DELETE
- `key_len` (2 bytes, uint16): Length of key
- `val_len` (4 bytes, uint32): Length of value (0 for DELETE)
- `key` (key_len bytes)
- `val` (val_len bytes)

### SSTable Format
- Data Block: Sequence of key-value records.
- Index Block: Sparse index mapping `key -> file_offset`.
- Footer: 8-byte pointer to index block offset + magic bytes.

## 4. Consensus Protocol (chronos/cluster.py)
- Custom length-prefixed TCP binary framing: `[total_length (4 bytes big-endian)][payload_json_or_msgpack]`
- Raft-lite State Machine: Follower, Candidate, Leader.
- Messages: `REQUEST_VOTE`, `VOTE_RESPONSE`, `APPEND_ENTRIES`, `APPEND_RESPONSE`.
- Quorum: Majority ACK (`(N//2) + 1`) before committing log entries.
