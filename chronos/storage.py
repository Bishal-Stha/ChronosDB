import os
import struct
import zlib
import time
from typing import Optional, Dict, Tuple, List

MAGIC = b'\x43'
OP_PUT = 1
OP_DEL = 2

class WAL:
    def __init__(self, filepath: str):
        self.filepath = filepath
        os.makedirs(os.path.dirname(os.path.abspath(filepath)), exist_ok=True)
        self.file = open(filepath, "a+b")
        self.seq = 0

    def append(self, op_type: int, key: str, val: Optional[str] = None) -> int:
        self.seq += 1
        k_bytes = key.encode('utf-8')
        v_bytes = val.encode('utf-8') if val is not None else b''
        k_len = len(k_bytes)
        v_len = len(v_bytes)
        
        # Header: magic (1), seq (8), op_type (1), k_len (2), v_len (4) -> total 16 bytes. Wait, format string '>BQIHI' in python struct:
        # B = 1, Q = 8, I = 4, H = 2, I = 4 -> 1+8+4+2+4 = 19 bytes!
        header = struct.pack('>BQIHI', ord(MAGIC), self.seq, op_type, k_len, v_len)
        payload = header + k_bytes + v_bytes
        checksum = zlib.crc32(payload) & 0xFFFFFFFF
        
        record = struct.pack('>I', checksum) + payload
        self.file.write(record)
        self.file.flush()
        return self.seq

    def recover(self) -> List[Tuple[int, int, str, Optional[str]]]:
        self.file.seek(0)
        content = self.file.read()
        records = []
        offset = 0
        length = len(content)
        
        while offset < length:
            if offset + 4 > length:
                break
            checksum = struct.unpack('>I', content[offset:offset+4])[0]
            payload_start = offset + 4
            # Minimum payload header is 19 bytes for '>BQIHI'
            if payload_start + 19 > length:
                break
            
            magic, seq, op_type, k_len, v_len = struct.unpack('>BQIHI', content[payload_start:payload_start+19])
            total_payload_len = 19 + k_len + v_len
            if payload_start + total_payload_len > length:
                break
            
            payload = content[payload_start:payload_start+total_payload_len]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != checksum:
                print(f"WAL CRC mismatch at offset {offset}! Stopping recovery.")
                break
            
            key = content[payload_start+19:payload_start+19+k_len].decode('utf-8')
            val = content[payload_start+19+k_len:payload_start+19+k_len+v_len].decode('utf-8') if v_len > 0 else None
            
            records.append((seq, op_type, key, val))
            self.seq = max(self.seq, seq)
            offset = payload_start + total_payload_len
            
        return records

    def close(self):
        if self.file and not self.file.closed:
            self.file.close()

class MemTable:
    def __init__(self, max_size: int = 1000):
        self.table: Dict[str, Tuple[Optional[str], int, int]] = {} # key -> (val, op_type, seq)
        self.max_size = max_size

    def put(self, key: str, val: str, seq: int):
        self.table[key] = (val, OP_PUT, seq)

    def delete(self, key: str, seq: int):
        self.table[key] = (None, OP_DEL, seq)

    def get(self, key: str) -> Optional[Tuple[Optional[str], int]]:
        if key in self.table:
            val, op, seq = self.table[key]
            if op == OP_DEL:
                return (None, seq)
            return (val, seq)
        return None

    def __len__(self):
        return len(self.table)

class StorageEngine:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.wal = WAL(os.path.join(data_dir, "wal.log"))
        self.memtable = MemTable()
        self.sstables = []
        self._recover_and_load()

    def _recover_and_load(self):
        records = self.wal.recover()
        for seq, op_type, key, val in records:
            if op_type == OP_PUT:
                self.memtable.put(key, val, seq)
            elif op_type == OP_DEL:
                self.memtable.delete(key, seq)
        print(f"Storage recovered {len(records)} records from WAL. Current seq: {self.wal.seq}")

    def put(self, key: str, val: str):
        seq = self.wal.append(OP_PUT, key, val)
        self.memtable.put(key, val, seq)

    def delete(self, key: str):
        seq = self.wal.append(OP_DEL, key, None)
        self.memtable.delete(key, seq)

    def close(self):
        self.wal.close()

    def get(self, key: str) -> Optional[str]:
        res = self.memtable.get(key)
        if res is not None:
            return res[0]
        # Check SSTables in reverse order (newest first)
        for sst in reversed(self.sstables):
            val = sst.get(key)
            if val is not None:
                return val
        return None
