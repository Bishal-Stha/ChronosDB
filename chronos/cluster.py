import asyncio
import json
import struct
import random
import logging
from typing import Dict, List, Tuple, Optional
from chronos.storage import StorageEngine

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ChronosCluster")

class RaftNode:
    def __init__(self, node_id: str, host: str, port: int, peers: Dict[str, Tuple[str, int]], data_dir: str):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers  # peer_id -> (host, port)
        self.storage = StorageEngine(data_dir)
        
        # Raft state
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.state = "Follower"  # Follower, Candidate, Leader
        self.log: List[dict] = []  # list of {"term": int, "index": int, "op": str, "key": str, "val": Optional[str]}
        self.commit_index = 0
        self.last_applied = 0
        
        # Leader state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        
        self.election_timer: Optional[asyncio.Task] = None
        self.heartbeat_timer: Optional[asyncio.Task] = None
        self.reset_election_timeout()
        self.server: Optional[asyncio.Server] = None

    def reset_election_timeout(self):
        if self.election_timer and not self.election_timer.done():
            self.election_timer.cancel()
        timeout = random.uniform(0.3, 0.6)
        self.election_timer = asyncio.create_task(self._election_timeout(timeout))

    async def _election_timeout(self, timeout: float):
        await asyncio.sleep(timeout)
        if self.state != "Leader":
            logger.info(f"Node {self.node_id} election timeout expired. Starting election.")
            await self.start_election()

    async def start_election(self):
        self.state = "Candidate"
        self.current_term += 1
        self.voted_for = self.node_id
        self.reset_election_timeout()
        
        term = self.current_term
        last_log_index = len(self.log) - 1
        last_log_term = self.log[last_log_index]["term"] if last_log_index >= 0 else 0
        
        votes = 1
        total_nodes = len(self.peers) + 1
        
        for peer_id, (phost, pport) in self.peers.items():
            async def ask_vote():
                nonlocal votes
                try:
                    payload = {
                        "type": "REQUEST_VOTE",
                        "term": term,
                        "candidate_id": self.node_id,
                        "last_log_index": last_log_index,
                        "last_log_term": last_log_term
                    }
                    resp = await self._send_tcp(phost, pport, payload)
                    if resp and resp.get("vote_granted") and resp.get("term") == self.current_term and self.state == "Candidate":
                        nonlocal votes
                        votes += 1
                        if votes > total_nodes // 2:
                            await self.become_leader()
                except Exception as e:
                    logger.debug(f"Error asking vote from {peer_id}: {e}")
            asyncio.create_task(ask_vote())

    async def become_leader(self):
        if self.state != "Candidate":
            return
        self.state = "Leader"
        if self.election_timer:
            self.election_timer.cancel()
        logger.info(f"Node {self.node_id} became LEADER for term {self.current_term}")
        for peer_id in self.peers:
            self.next_index[peer_id] = len(self.log)
            self.match_index[peer_id] = 0
        self.heartbeat_timer = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self):
        while self.state == "Leader":
            await self.send_append_entries(is_heartbeat=True)
            await asyncio.sleep(0.1)

    async def send_append_entries(self, is_heartbeat=False):
        for peer_id, (phost, pport) in self.peers.items():
            prev_log_index = self.next_index.get(peer_id, len(self.log)) - 1
            prev_log_term = self.log[prev_log_index]["term"] if prev_log_index >= 0 else 0
            entries = self.log[prev_log_index + 1:] if not is_heartbeat else []
            
            payload = {
                "type": "APPEND_ENTRIES",
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries,
                "leader_commit": self.commit_index if self.commit_index is not None else 0
            }
            async def send_ae():
                try:
                    resp = await self._send_tcp(phost, pport, payload)
                    if resp:
                        if resp.get("term", 0) > self.current_term:
                            self.current_term = resp["term"]
                            self.state = "Follower"
                            self.voted_for = None
                            self.reset_election_timeout()
                            return
                        if self.state == "Leader":
                            if resp.get("success"):
                                self.match_index[peer_id] = prev_log_index + len(entries)
                                self.next_index[peer_id] = self.match_index[peer_id] + 1
                                self._update_commit_index()
                            else:
                                self.next_index[peer_id] = max(0, self.next_index.get(peer_id, 1) - 1)
                except Exception as e:
                    logger.debug(f"AppendEntries error to {peer_id}: {e}")
            asyncio.create_task(send_ae())

    def _update_commit_index(self):
        total_nodes = len(self.peers) + 1
        for idx in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[idx]["term"] != self.current_term:
                continue
            matches = 1
            for peer_id in self.peers:
                if self.match_index.get(peer_id, 0) >= idx:
                    matches += 1
            if matches > total_nodes // 2:
                self.commit_index = idx
                self._apply_to_state_machine()
                break

    def _apply_to_state_machine(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            if entry["op"] == "PUT":
                self.storage.put(entry["key"], entry["val"])
            elif entry["op"] == "DELETE":
                self.storage.delete(entry["key"])

    async def _send_tcp(self, host: str, port: int, payload: dict) -> Optional[dict]:
        reader, writer = await asyncio.open_connection(host, port)
        data = json.dumps(payload).encode('utf-8')
        writer.write(struct.pack('>I', len(data)) + data)
        await writer.drain()
        
        len_bytes = await reader.readexactly(4)
        msg_len = struct.unpack('>I', len_bytes)[0]
        resp_data = await reader.readexactly(msg_len)
        writer.close()
        await writer.wait_closed()
        return json.loads(resp_data.decode('utf-8'))

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                len_bytes = await reader.read(4)
                if not len_bytes:
                    break
                msg_len = struct.unpack('>I', len_bytes)[0]
                data = await reader.readexactly(msg_len)
                msg = json.loads(data.decode('utf-8'))
                
                resp = self.process_message(msg)
                resp_bytes = json.dumps(resp).encode('utf-8')
                writer.write(struct.pack('>I', len(resp_bytes)) + resp_bytes)
                await writer.drain()
        except Exception as e:
            logger.debug(f"Connection closed/error: {e}")
        finally:
            writer.close()

    def process_message(self, msg: dict) -> dict:
        mtype = msg.get("type")
        term = msg.get("term", 0)
        
        if term > self.current_term:
            self.current_term = term
            self.state = "Follower"
            self.voted_for = None
            self.reset_election_timeout()

        if mtype == "REQUEST_VOTE":
            candidate_id = msg["candidate_id"]
            last_log_index = msg["last_log_index"]
            last_log_term = msg["last_log_term"]
            
            my_last_index = len(self.log) - 1
            my_last_term = self.log[my_last_index]["term"] if my_last_index >= 0 else 0
            
            log_ok = (last_log_term > my_last_term) or \
                     (last_log_term == my_last_term and last_log_index >= my_last_index)
            
            vote_granted = False
            if (self.voted_for is None or self.voted_for == candidate_id) and term >= self.current_term and log_ok:
                vote_granted = True
                self.voted_for = candidate_id
                self.reset_election_timeout()
                
            return {"term": self.current_term, "vote_granted": vote_granted}
            
        elif mtype == "APPEND_ENTRIES":
            leader_id = msg["leader_id"]
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
                
            self.state = "Follower"
            self.reset_election_timeout()
            
            prev_log_index = msg["prev_log_index"]
            prev_log_term = msg["prev_log_term"]
            entries = msg["entries"]
            leader_commit = msg["leader_commit"]
            
            if prev_log_index >= 0:
                if prev_log_index >= len(self.log) or self.log[prev_log_index]["term"] != prev_log_term:
                    return {"term": self.current_term, "success": False}
                    
            # Truncate and append
            self.log = self.log[:prev_log_index + 1] + entries
            
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self._apply_to_state_machine()
                
            return {"term": self.current_term, "success": True}
            
        return {"term": self.current_term, "error": "unknown message type"}

    async def start(self):
        self.server = await asyncio.start_server(self.handle_client, self.host, self.port)
        logger.info(f"Node {self.node_id} listening on {self.host}:{self.port}")

    async def stop(self):
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        if self.election_timer:
            self.election_timer.cancel()
        if self.heartbeat_timer:
            self.heartbeat_timer.cancel()
        self.storage.wal.close()
