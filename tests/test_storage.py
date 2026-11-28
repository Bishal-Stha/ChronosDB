import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
import pytest
import os
import shutil
from chronos.storage import StorageEngine, WAL

@pytest.fixture
def temp_db_dir():
    d = "/tmp/chronos_test_db"
    if os.path.exists(d):
        shutil.rmtree(d)
    os.makedirs(d)
    yield d
    if os.path.exists(d):
        shutil.rmtree(d)

def test_storage_basic_put_get_delete(temp_db_dir):
    engine = StorageEngine(temp_db_dir)
    engine.put("foo", "bar")
    assert engine.get("foo") == "bar"
    
    engine.delete("foo")
    assert engine.get("foo") is None

def test_wal_recovery(temp_db_dir):
    engine = StorageEngine(temp_db_dir)
    engine.put("hello", "world")
    engine.put("num", "42")
    engine.delete("hello")
    engine.close()

    # Re-open engine and verify recovery
    engine2 = StorageEngine(temp_db_dir)
    assert engine2.get("hello") is None
    assert engine2.get("num") == "42"
    engine2.wal.close()
