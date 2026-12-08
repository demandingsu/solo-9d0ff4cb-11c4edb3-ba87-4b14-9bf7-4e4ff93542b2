"""可复现样例 1：并发写入 + 快照期间持续提交 + 缺段查询。

用法（二选一）：
  python3 -I scripts/demo_concurrent.py                 # 默认 http://127.0.0.1:8000
  BASE_URL=http://127.0.0.1:8000 python3 -I scripts/demo_concurrent.py

场景：
  12 个客户端线程并发提交同一盘磁带 tape-demo 的批次（批次互不重叠、
  相邻拼接），主线程同时触发快照；全部成功后查询缺段并与手工预期核对；
  再触发一次快照确认旧 WAL 段被回收。
"""
from __future__ import annotations

import os
import sys
import threading
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from demo_common import Client  # noqa: E402

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
TAPE = "tape-demo"
THREADS = 12
# 每个线程负责 tr1 上一段 10 秒的片段，拼接后应完整覆盖 [0, 120)
CHUNK = 10


def main() -> int:
    cli = Client(BASE_URL)
    print(f"[0] health: {cli.get('/health')}")

    errors: list[str] = []
    committed: list[dict] = []
    committed_lock = threading.Lock()
    barrier = threading.Barrier(THREADS)

    def worker(idx: int) -> None:
        barrier.wait()  # 尽量让所有线程同时发起请求
        body = {
            "batch_id": f"cc-{uuid.uuid4().hex[:8]}-{idx}",
            "tape_id": TAPE,
            "segments": [{
                "track": "tr1",
                "start_sec": idx * CHUNK,
                "end_sec": (idx + 1) * CHUNK,
            }],
        }
        try:
            result = cli.post("/batches", body)
            with committed_lock:
                committed.append(result)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"thread {idx}: {exc!r}")

    print(f"[1] {THREADS} 个线程并发提交 tr1 的 {THREADS} 个相邻片段 ...")
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(THREADS)]
    for t in threads:
        t.start()
    # 写入进行中触发快照：验证快照写盘不阻塞新批次提交
    print("[2] 写入进行中触发快照 ...")
    snap = cli.post("/snapshots")
    print(f"    快照结果: {snap}")
    for t in threads:
        t.join()

    if errors:
        print("并发提交出现错误:")
        for e in errors:
            print("  -", e)
        return 1
    seqs = sorted(item["seq"] for item in committed)
    print(f"    全部 {len(committed)} 个批次成功，seq 范围 {seqs[0]}..{seqs[-1]}")
    assert len(set(seqs)) == THREADS, "seq 出现重复"

    print("[3] 查询缺段：计划 tr1=[0,120)、tr2=[0,60)（tr2 从未登记）")
    missing = cli.post("/missing", {
        "tape_id": TAPE,
        "planned": {"tr1": [[0, THREADS * CHUNK]], "tr2": [[0, 60]]},
    })
    by_track = {t["track"]: t for t in missing["tracks"]}
    print(f"    tr1 covered = {by_track['tr1']['covered']}")
    print(f"    tr1 missing = {by_track['tr1']['missing']}")
    print(f"    tr2 missing = {by_track['tr2']['missing']}")
    assert by_track["tr1"]["covered"] == [[0, THREADS * CHUNK]]
    assert by_track["tr1"]["missing"] == []
    assert by_track["tr2"]["missing"] == [[0, 60]]

    print("[4] 再触发快照，确认其涵盖的 WAL 段被回收 ...")
    snap2 = cli.post("/snapshots")
    print(f"    快照结果: {snap2}")
    stats = cli.get("/stats")
    print(f"[5] /stats: {stats}")
    assert stats["committed_batches"] >= THREADS
    print("\n✅ 并发写入样例通过：所有批次成功、覆盖合并正确、缺段符合预期")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
