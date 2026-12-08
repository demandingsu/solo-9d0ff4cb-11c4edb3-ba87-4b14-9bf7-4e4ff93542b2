"""可复现样例 2：中途强杀（SIGKILL）+ 残缺尾批丢弃 + 重启续写。

两种模式：
  容器模式（默认，需要 docker compose）：
      python3 -I scripts/demo_kill_recovery.py
  本地 uvicorn 模式（需要 PATH 中有 uvicorn，或用 PYTHONPATH 指向依赖）：
      MODE=local python3 -I scripts/demo_kill_recovery.py

验证点：
  1. 已回复成功的批次在 kill -9 后全部保留；
  2. WAL 尾部人为构造的半帧（残缺尾批）重启时被识别并丢弃；
  3. 重启后可继续登记，缺段查询结果与预期一致。
"""
from __future__ import annotations

import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from demo_common import Client  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
TAPE = "tape-kill"
MODE = os.environ.get("MODE", "docker")  # docker | local
LOCAL_DATA = Path(os.environ.get("LOCAL_DATA", "/tmp/tapedb-kill-demo"))
LOCAL_PORT = int(os.environ.get("LOCAL_PORT", "8000"))


def wait_ready(timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(BASE_URL + "/health", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(0.4)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪: {last_err!r}")


def run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    print("    $", " ".join(cmd))
    return subprocess.run(cmd, cwd=ROOT, check=True, text=True,
                          capture_output=True, **kw)


# ---------------- 容器模式 ----------------
def docker_up() -> None:
    print("[1] docker compose 启动服务 ...")
    run(["docker", "compose", "up", "-d", "--build"])
    wait_ready()


def docker_down() -> None:
    run(["docker", "compose", "down", "-v"])


def docker_wal_path_on_host() -> Path:
    # 找到命名卷在宿主机上的挂载点
    out = subprocess.run(
        ["docker", "inspect", "tapedb", "--format",
         "{{range .Mounts}}{{.Name}} {{.Source}}{{end}}"],
        cwd=ROOT, check=True, text=True, capture_output=True,
    ).stdout.strip()
    name, source = out.split()
    assert name == "tapedb-data", out
    return Path(source) / "wal" / "wal.log"


def docker_kill() -> None:
    print("[4] docker compose kill -9（等价强杀，不做优雅退出）...")
    run(["docker", "compose", "kill", "-s", "KILL"])


def docker_start_again() -> None:
    print("[6] 重新启动容器（复用同一持久卷）...")
    run(["docker", "compose", "start"])
    wait_ready()


# ---------------- 本地模式 ----------------
def local_up() -> tuple[subprocess.Popen, Path]:
    LOCAL_DATA.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["TAPEDB_DATA_DIR"] = str(LOCAL_DATA)
    env["TAPEDB_SNAPSHOT_INTERVAL"] = "0"
    print("[1] 本地启动 uvicorn ...")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(LOCAL_PORT)],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    wait_ready()
    return proc, LOCAL_DATA / "wal" / "wal.log"


def local_kill(proc: subprocess.Popen) -> None:
    print("[4] kill -9 强杀 uvicorn ...")
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()


def local_start_again() -> subprocess.Popen:
    print("[6] 重新启动 uvicorn（复用同一数据目录）...")
    env = dict(os.environ)
    env["TAPEDB_DATA_DIR"] = str(LOCAL_DATA)
    env["TAPEDB_SNAPSHOT_INTERVAL"] = "0"
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(LOCAL_PORT)],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    wait_ready()
    return proc


def append_torn_frame(wal_path: Path) -> None:
    """在 WAL 尾部追加一个只有头部和半截 payload 的帧，模拟强杀残尾。"""
    print(f"[5] 在 {wal_path} 尾部写入残缺帧（未回复成功的尾批）...")
    torn = b"TWAL\x2a\x00\x00\x00\x30\x00\x00\x00\x00\x00\x00\x00" \
           b"{\"batch_id\": \"never-acked\", \"partial\": "
    with open(wal_path, "ab") as fp:
        fp.write(torn)


def main() -> int:
    cli = Client(BASE_URL)
    proc = None
    try:
        if MODE == "docker":
            docker_up()
            wal_path = docker_wal_path_on_host()
        else:
            proc, wal_path = local_up()

        print("[2] 提交 3 个成功批次（tr1 覆盖 [0,90)）...")
        for i in range(3):
            result = cli.post("/batches", {
                "batch_id": f"kill-{uuid.uuid4().hex[:8]}-{i}",
                "tape_id": TAPE,
                "segments": [{
                    "track": "tr1",
                    "start_sec": i * 30,
                    "end_sec": (i + 1) * 30,
                }],
            })
            print("   ", result)
            assert result["status"] == "committed"
        stats_before = cli.get("/stats")
        print("    stats:", stats_before)
        assert stats_before["committed_batches"] == 3

        if MODE == "docker":
            docker_kill()
            time.sleep(1)
            append_torn_frame(wal_path)
            docker_start_again()
        else:
            local_kill(proc)
            append_torn_frame(wal_path)
            proc = local_start_again()

        print("[7] 检查恢复结果 ...")
        stats = cli.get("/stats")
        print("    stats:", stats)
        assert stats["committed_batches"] == 3, "已确认批次丢失或尾批被误收"
        assert stats["recovery_warnings"], "未报告残缺尾批告警"
        print("    recovery_warnings:", stats["recovery_warnings"])

        print("[8] 重启后继续登记 tr1 [90,120) ...")
        result = cli.post("/batches", {
            "batch_id": f"kill-after-{uuid.uuid4().hex[:8]}",
            "tape_id": TAPE,
            "segments": [{"track": "tr1", "start_sec": 90, "end_sec": 120}],
        })
        print("   ", result)
        assert result["status"] == "committed"

        missing = cli.post("/missing", {
            "tape_id": TAPE,
            "planned": {"tr1": [[0, 150]], "tr2": [[0, 20]]},
        })
        by_track = {t["track"]: t for t in missing["tracks"]}
        print("    tr1 covered:", by_track["tr1"]["covered"])
        print("    tr1 missing:", by_track["tr1"]["missing"])
        print("    tr2 missing:", by_track["tr2"]["missing"])
        assert by_track["tr1"]["covered"] == [[0, 120]]
        assert by_track["tr1"]["missing"] == [[120, 150]]
        assert by_track["tr2"]["missing"] == [[0, 20]]

        print("\n✅ 强杀恢复样例通过：已确认批次全保留、残缺尾批被丢弃、可继续登记")
        return 0
    finally:
        if MODE == "docker":
            try:
                docker_down()
            except Exception as exc:  # noqa: BLE001
                print("清理失败（可手动 docker compose down -v）:", exc)
        elif proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
