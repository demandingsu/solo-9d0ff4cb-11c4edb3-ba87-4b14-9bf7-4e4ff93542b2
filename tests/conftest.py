import os
import tempfile

# 在导入 app 之前指定独立的数据目录
_TEST_DATA = tempfile.mkdtemp(prefix="tapedb-test-")
os.environ["TAPEDB_DATA_DIR"] = _TEST_DATA
os.environ["TAPEDB_SNAPSHOT_INTERVAL"] = "0"
