import pytest
import os
import shutil
from chronos.storage import StorageEngine, WAL

def test_corrupted_wal_detection(tmp_path):
    wal_path = tmp_path / "wal.log"
    wal = WAL(str(wal_path))
    wal.append(1, "key1", "val1")
    wal.append(1, "key2", "val2")
    wal.close()

    # Read binary content, corrupt 1 byte in the middle
    with open(wal_path, "rb") as f:
        data = bytearray(f.read())
    
    # Flip a byte in the payload area
    data[10] ^= 0xFF

    with open(wal_path, "wb") as f:
        f.write(data)

    # Attempt recovery
    wal2 = WAL(str(wal_path))
    records = wal2.recover()
    # Should detect corruption and stop recovery early (returning only records before corruption)
    assert len(records) < 2
    wal2.close()
