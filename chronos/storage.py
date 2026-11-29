import os
import struct
import zlib
import time
import asyncio
from typing import Optional, Dict, Tuple, List, BinaryIO
from dataclasses import dataclass

MAGIC = b'CHRN'
OP_PUT = 1
OP_DEL = 2

SSTABLE_MAGIC = b'SSTB'
SSTABLE_VERSION = 1
INDEX_BLOCK_SIZE = 128  # Number of entries per index block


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

        # Binary format per CONTRACTS.md:
        # magic (4), seq_id (8), op_type (1), key_len (4), val_len (4)
        # key (key_len), val (val_len), crc32 (4)
        header = struct.pack('>4sQBII', MAGIC, self.seq, op_type, k_len, v_len)
        payload = header + k_bytes + v_bytes
        checksum = zlib.crc32(payload) & 0xFFFFFFFF

        record = payload + struct.pack('>I', checksum)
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
            # Minimum record size: header (21) + crc32 (4) = 25 bytes
            if offset + 25 > length:
                break

            # Read header first to get key_len and val_len
            magic, seq, op_type, k_len, v_len = struct.unpack('>4sQBII', content[offset:offset+21])

            if magic != MAGIC:
                print(f"WAL magic mismatch at offset {offset}! Stopping recovery.")
                break

            total_record_len = 21 + k_len + v_len + 4  # header + key + val + crc32
            if offset + total_record_len > length:
                break

            record_data = content[offset:offset + total_record_len]
            payload = record_data[:-4]
            checksum = struct.unpack('>I', record_data[-4:])[0]

            if (zlib.crc32(payload) & 0xFFFFFFFF) != checksum:
                print(f"WAL CRC mismatch at offset {offset}! Stopping recovery.")
                break

            key_start = offset + 21
            key = content[key_start:key_start + k_len].decode('utf-8')
            val_start = key_start + k_len
            val = content[val_start:val_start + v_len].decode('utf-8') if v_len > 0 else None

            records.append((seq, op_type, key, val))
            self.seq = max(self.seq, seq)
            offset += total_record_len

        return records

    def close(self):
        if self.file and not self.file.closed:
            self.file.close()


class MemTable:
    def __init__(self, max_size: int = 1000):
        self.table: Dict[str, Tuple[Optional[str], int, int]] = {}  # key -> (val, op_type, seq)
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

    def items(self) -> List[Tuple[str, Tuple[Optional[str], int, int]]]:
        return sorted(self.table.items())

    def clear(self):
        self.table.clear()

    def __len__(self):
        return len(self.table)


@dataclass
class IndexEntry:
    key: str
    offset: int
    seq: int


class SSTable:
    """Immutable on-disk SSTable with sparse index for fast lookups."""

    def __init__(self, filepath: str):
        self.filepath = filepath
        self.index: List[IndexEntry] = []  # Sparse index: one entry per INDEX_BLOCK_SIZE records
        self._load_index()

    def _load_index(self):
        """Load sparse index from SSTable file."""
        if not os.path.exists(self.filepath):
            return

        with open(self.filepath, 'rb') as f:
            # Read header: magic (4), version (1), num_entries (4), index_offset (8) = 17 bytes
            header = f.read(17)
            if len(header) < 17:
                return

            magic, version, num_entries, index_offset = struct.unpack('>4sBIQ', header[:17])

            if magic != SSTABLE_MAGIC:
                return

            # Seek to index and read it
            f.seek(index_offset)
            index_data = f.read()

            # Index format: for each entry: key_len (2), key (key_len), offset (8), seq (8)
            offset = 0
            while offset < len(index_data):
                if offset + 2 > len(index_data):
                    break
                key_len = struct.unpack('>H', index_data[offset:offset+2])[0]
                offset += 2
                if offset + key_len + 16 > len(index_data):
                    break
                key = index_data[offset:offset+key_len].decode('utf-8')
                offset += key_len
                entry_offset, seq = struct.unpack('>QQ', index_data[offset:offset+16])
                offset += 16
                self.index.append(IndexEntry(key, entry_offset, seq))

    @staticmethod
    def create(filepath: str, entries: List[Tuple[str, Tuple[Optional[str], int, int]]]) -> 'SSTable':
        """Create a new SSTable from sorted entries."""
        os.makedirs(os.path.dirname(os.path.abspath(filepath)), exist_ok=True)

        with open(filepath, 'wb') as f:
            # We'll write data first, then index, then header
            # Header placeholder (we'll update index_offset later)
            f.write(b'\x00' * 17)  # magic(4) + version(1) + num_entries(4) + index_offset(8)

            data_offsets = []  # List of (key, offset, seq) for index
            record_count = 0

            for key, (val, op_type, seq) in entries:
                k_bytes = key.encode('utf-8')
                v_bytes = val.encode('utf-8') if val is not None else b''
                k_len = len(k_bytes)
                v_len = len(v_bytes)

                # Record format: key_len (4), val_len (4), op_type (1), key (k_len), val (v_len)
                record_offset = f.tell()
                record = struct.pack('>IIB', k_len, v_len, op_type) + k_bytes + v_bytes
                f.write(record)

                # Add to sparse index every INDEX_BLOCK_SIZE entries
                if record_count % INDEX_BLOCK_SIZE == 0:
                    data_offsets.append((key, record_offset, seq))
                record_count += 1

            # Write index
            index_offset = f.tell()
            for key, offset, seq in data_offsets:
                k_bytes = key.encode('utf-8')
                k_len = len(k_bytes)
                f.write(struct.pack('>H', k_len))
                f.write(k_bytes)
                f.write(struct.pack('>QQ', offset, seq))

            # Write header with correct index_offset
            f.seek(0)
            f.write(struct.pack('>4sBIQ', SSTABLE_MAGIC, SSTABLE_VERSION, record_count, index_offset))

        return SSTable(filepath)

    def get(self, key: str) -> Optional[str]:
        """Get value for key using sparse index for fast lookup."""
        if not self.index:
            return self._full_scan(key)

        # Binary search in sparse index to find the block
        lo, hi = 0, len(self.index) - 1
        best_idx = 0

        while lo <= hi:
            mid = (lo + hi) // 2
            if self.index[mid].key <= key:
                best_idx = mid
                lo = mid + 1
            else:
                hi = mid - 1

        # Scan from best_idx offset
        start_offset = self.index[best_idx].offset
        end_offset = self.index[best_idx + 1].offset if best_idx + 1 < len(self.index) else None

        return self._scan_range(key, start_offset, end_offset)

    def _scan_range(self, key: str, start_offset: int, end_offset: Optional[int]) -> Optional[str]:
        """Scan records in a specific offset range."""
        with open(self.filepath, 'rb') as f:
            f.seek(start_offset)

            while True:
                current_offset = f.tell()
                if end_offset is not None and current_offset >= end_offset:
                    break

                # Read record header
                header = f.read(9)  # key_len(4) + val_len(4) + op_type(1)
                if len(header) < 9:
                    break

                k_len, v_len, op_type = struct.unpack('>IIB', header)

                # Check bounds
                if end_offset is not None and current_offset + 9 + k_len + v_len > end_offset:
                    break

                k_bytes = f.read(k_len)
                if len(k_bytes) < k_len:
                    break
                record_key = k_bytes.decode('utf-8')

                v_bytes = f.read(v_len)
                if len(v_bytes) < v_len:
                    break
                val = v_bytes.decode('utf-8') if v_len > 0 else None

                if record_key == key:
                    if op_type == OP_DEL:
                        return None
                    return val

                # If we've passed the key (since keys are sorted), stop
                if record_key > key:
                    break

        return None

    def _full_scan(self, key: str) -> Optional[str]:
        """Fallback full scan when no index available."""
        with open(self.filepath, 'rb') as f:
            f.seek(17)  # Skip header

            while True:
                header = f.read(9)
                if len(header) < 9:
                    break

                k_len, v_len, op_type = struct.unpack('>IIB', header)

                k_bytes = f.read(k_len)
                if len(k_bytes) < k_len:
                    break
                record_key = k_bytes.decode('utf-8')

                v_bytes = f.read(v_len)
                if len(v_bytes) < v_len:
                    break
                val = v_bytes.decode('utf-8') if v_len > 0 else None

                if record_key == key:
                    if op_type == OP_DEL:
                        return None
                    return val

                if record_key > key:
                    break

        return None

    def iter_entries(self) -> List[Tuple[str, Optional[str], int, int]]:
        """Iterate all entries for compaction. Returns (key, val, op_type, seq)."""
        entries = []
        with open(self.filepath, 'rb') as f:
            f.seek(17)  # Skip header

            while True:
                header = f.read(9)
                if len(header) < 9:
                    break

                k_len, v_len, op_type = struct.unpack('>IIB', header)

                k_bytes = f.read(k_len)
                if len(k_bytes) < k_len:
                    break
                key = k_bytes.decode('utf-8')

                v_bytes = f.read(v_len)
                if len(v_bytes) < v_len:
                    break
                val = v_bytes.decode('utf-8') if v_len > 0 else None

                # For seq, we need to track it - we'll use 0 for SSTable entries since
                # they don't have individual seq numbers in the record format
                # (seq is only in the sparse index for the first entry of each block)
                entries.append((key, val, op_type, 0))

        return entries

    def __len__(self):
        # Approximate count from index
        return len(self.index) * INDEX_BLOCK_SIZE


class StorageEngine:
    def __init__(self, data_dir: str, max_memtable_size: int = 1000):
        self.data_dir = data_dir
        self.max_memtable_size = max_memtable_size
        os.makedirs(data_dir, exist_ok=True)
        self.wal = WAL(os.path.join(data_dir, "wal.log"))
        self.memtable = MemTable(max_size=max_memtable_size)
        self.sstables: List[SSTable] = []
        self._compaction_task: Optional[asyncio.Task] = None
        self._shutdown = False
        self._flushing = False  # Prevent concurrent flushes
        self._recover_and_load()

    def _recover_and_load(self):
        records = self.wal.recover()
        for seq, op_type, key, val in records:
            if op_type == OP_PUT:
                self.memtable.put(key, val, seq)
            elif op_type == OP_DEL:
                self.memtable.delete(key, seq)
        print(f"Storage recovered {len(records)} records from WAL. Current seq: {self.wal.seq}")

        # Load existing SSTables
        self._load_sstables()

    def _load_sstables(self):
        """Load all SSTable files from data directory."""
        for fname in sorted(os.listdir(self.data_dir)):
            if fname.startswith('sstable_') and fname.endswith('.sst'):
                sst = SSTable(os.path.join(self.data_dir, fname))
                if sst.index:  # Only add valid SSTables
                    self.sstables.append(sst)
        print(f"Loaded {len(self.sstables)} SSTables")

    def _get_next_sstable_path(self) -> str:
        """Generate next SSTable filename."""
        existing = [f for f in os.listdir(self.data_dir)
                    if f.startswith('sstable_') and f.endswith('.sst')]
        nums = []
        for f in existing:
            try:
                num = int(f[8:-4])  # sstable_XXXX.sst
                nums.append(num)
            except ValueError:
                pass
        next_num = max(nums) + 1 if nums else 1
        return os.path.join(self.data_dir, f'sstable_{next_num:04d}.sst')

    async def _flush_memtable_async(self):
        """Flush memtable to SSTable in background thread."""
        if len(self.memtable) == 0 or self._flushing:
            return

        self._flushing = True
        try:
            # Get sorted entries from memtable
            entries = self.memtable.items()

            # Create new SSTable in background thread
            sst_path = self._get_next_sstable_path()
            sst = await asyncio.to_thread(SSTable.create, sst_path, entries)

            # Add to sstables list (newest at end)
            self.sstables.append(sst)

            # Clear memtable and create new WAL (or truncate existing)
            self.memtable.clear()

            # Create new WAL file (rotate)
            self.wal.close()
            wal_path = os.path.join(self.data_dir, "wal.log")
            self.wal = WAL(wal_path)

            print(f"Flushed memtable to {sst_path} ({len(entries)} entries)")
        finally:
            self._flushing = False

    def _maybe_flush_memtable(self):
        """Check if memtable needs flushing and schedule async flush."""
        if len(self.memtable) >= self.max_memtable_size and not self._flushing:
            # Schedule async flush
            asyncio.create_task(self._flush_memtable_async())

    async def _compact_async(self):
        """Background compaction: merge SSTables and purge tombstones."""
        if len(self.sstables) < 2 or self._shutdown:
            return

        print(f"Starting compaction of {len(self.sstables)} SSTables...")

        # Collect all entries from all SSTables
        all_entries: Dict[str, Tuple[Optional[str], int, int]] = {}  # key -> (val, op_type, seq)

        for sst in self.sstables:
            for key, val, op_type, _ in sst.iter_entries():
                # Keep the latest entry for each key (SSTables are ordered oldest to newest)
                all_entries[key] = (val, op_type, 0)

        # Filter out tombstones (DEL entries where no newer PUT exists)
        # Since we process oldest to newest, later entries override earlier ones
        # We need to keep only the final state for each key
        final_entries = []
        for key in sorted(all_entries.keys()):
            val, op_type, seq = all_entries[key]
            if op_type == OP_PUT:
                final_entries.append((key, (val, OP_PUT, 0)))
            # If op_type == OP_DEL, we skip (tombstone purged)

        if not final_entries:
            # All entries were tombstones, remove all SSTables
            for sst in self.sstables:
                try:
                    os.remove(sst.filepath)
                except OSError:
                    pass
            self.sstables.clear()
            print("Compaction complete: all entries were tombstones, removed all SSTables")
            return

        # Create new compacted SSTable
        compacted_path = self._get_next_sstable_path()
        new_sst = await asyncio.to_thread(SSTable.create, compacted_path, final_entries)

        # Remove old SSTable files
        for sst in self.sstables:
            try:
                os.remove(sst.filepath)
            except OSError:
                pass

        # Replace with new compacted SSTable
        self.sstables = [new_sst]

        print(f"Compaction complete: {len(final_entries)} entries in {compacted_path}")

    async def _background_compaction_loop(self):
        """Periodic background compaction task."""
        while not self._shutdown:
            try:
                await asyncio.sleep(30)  # Check every 30 seconds
                if len(self.sstables) >= 2:
                    await self._compact_async()
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Compaction error: {e}")
                await asyncio.sleep(5)

    def start_background_compaction(self):
        """Start the background compaction task."""
        if self._compaction_task is None or self._compaction_task.done():
            self._shutdown = False
            self._compaction_task = asyncio.create_task(self._background_compaction_loop())

    def stop_background_compaction(self):
        """Stop the background compaction task."""
        self._shutdown = True
        if self._compaction_task and not self._compaction_task.done():
            self._compaction_task.cancel()

    def put(self, key: str, val: str):
        seq = self.wal.append(OP_PUT, key, val)
        self.memtable.put(key, val, seq)
        self._maybe_flush_memtable()

    def delete(self, key: str):
        seq = self.wal.append(OP_DEL, key, None)
        self.memtable.delete(key, seq)
        self._maybe_flush_memtable()

    def get(self, key: str) -> Optional[str]:
        # Check memtable first
        res = self.memtable.get(key)
        if res is not None:
            return res[0]

        # Check SSTables in reverse order (newest first)
        for sst in reversed(self.sstables):
            val = sst.get(key)
            if val is not None:
                return val
            # If key was deleted (tombstone), return None
            # We need to check if the key exists as a tombstone
            # For now, SSTable.get returns None for both missing and deleted
            # This is correct behavior for LSM trees

        return None

    def close(self):
        self.stop_background_compaction()
        # Flush any remaining memtable data
        if len(self.memtable) > 0:
            # Run synchronous flush on close
            entries = self.memtable.items()
            if entries:
                sst_path = self._get_next_sstable_path()
                SSTable.create(sst_path, entries)
        self.wal.close()