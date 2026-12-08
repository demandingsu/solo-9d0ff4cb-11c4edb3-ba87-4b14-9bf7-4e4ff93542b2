"""Store 层测试：提交、查询、快照回收、强杀恢复。"""
import asyncio
import json
import os

import pytest

from app.config import Settings
from app.store import Store


def make_store(tmp_path, roll_size=10**9, snapshot_interval=0) -> Store:
    return Store(Settings(
        data_dir=str(tmp_path),
        snapshot_interval=snapshot_interval,
        wal_roll_size=roll_size,
    ))


SEG1 = [
    {"track": "tr1", "start_sec": 0, "end_sec": 30},
    {"track": "tr2", "start_sec": 10, "end_sec": 40},
]
SEG2 = [
    {"track": "tr1", "start_sec": 20, "end_sec": 60},  # 与 SEG1 的 tr1 重叠
    {"track": "tr3", "start_sec": 0, "end_sec": 15},
]


@pytest.mark.asyncio
async def test_submit_and_query_missing(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    await store.submit("b1", "tape-A", SEG1)
    await store.submit("b2", "tape-A", SEG2)

    result = await store.query_missing("tape-A", {
        "tr1": [[0, 100]],
        "tr2": [[0, 100]],
        "tr3": [[0, 100]],
        "tr4": [[0, 10]],
    })
    by_track = {t["track"]: t for t in result["tracks"]}
    # tr1 覆盖 [0,60) -> 缺 [60,100)
    assert by_track["tr1"]["missing"] == [[60, 100]]
    assert by_track["tr1"]["covered"] == [[0, 60]]
    # tr2 覆盖 [10,40)
    assert by_track["tr2"]["missing"] == [[0, 10], [40, 100]]
    # tr3 覆盖 [0,15)
    assert by_track["tr3"]["missing"] == [[15, 100]]
    # tr4 从未登记
    assert by_track["tr4"]["missing"] == [[0, 10]]
    await store.close()


@pytest.mark.asyncio
async def test_idempotent_batch_id(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    r1 = await store.submit("dup", "tape-A", SEG1)
    r2 = await store.submit("dup", "tape-A", SEG1)
    assert r1["status"] == "committed"
    assert r2["status"] == "duplicate" and r2["seq"] == r1["seq"]
    stats = await store.stats()
    assert stats["committed_batches"] == 1
    await store.close()


@pytest.mark.asyncio
async def test_snapshot_reclaims_wal_and_recovers(tmp_path):
    # 小 roll_size 让 WAL 产生多个归档段
    store = make_store(tmp_path, roll_size=120)
    await store.start()
    for i in range(6):
        await store.submit(f"b{i}", "tape-A", SEG1)
    stats = await store.stats()
    assert len(stats["wal_files"]) >= 2

    snap = await store.snapshot()
    assert snap["status"] == "ok"
    assert snap["last_seq"] == 6
    assert len(snap["reclaimed_segments"]) >= 1
    assert os.path.exists(tmp_path / "snapshot.json")
    # 归档段已回收，只剩活动段
    remaining = [n for n in os.listdir(tmp_path / "wal")]
    assert remaining == ["wal.log"]

    # 快照后继续写入
    await store.submit("b6", "tape-A", SEG2)
    await store.close()

    # 模拟重启：全新 Store 从同一目录恢复
    store2 = make_store(tmp_path, roll_size=120)
    await store2.start()
    stats2 = await store2.stats()
    assert stats2["last_seq"] == 7
    assert stats2["committed_batches"] == 7
    result = await store2.query_missing("tape-A", {"tr1": [[0, 100]]})
    assert result["tracks"][0]["covered"] == [[0, 60]]
    assert result["tracks"][0]["missing"] == [[60, 100]]
    await store2.close()


@pytest.mark.asyncio
async def test_kill_recovery_keeps_committed_drops_torn(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    await store.submit("ok1", "tape-A", SEG1)
    await store.submit("ok2", "tape-A", SEG2)
    await store.close()

    # 直接在活动 WAL 尾部追加半帧，模拟强杀导致的残缺尾批
    wal_path = tmp_path / "wal" / "wal.log"
    good = open(wal_path, "rb").read()
    with open(wal_path, "ab") as fp:
        fp.write(b"TWAL\x2a\x00\x00\x00\x09\x00\x00\x00{\"partial\":")
    assert open(wal_path, "rb").read() != good

    store2 = make_store(tmp_path)
    await store2.start()
    stats = await store2.stats()
    assert stats["last_seq"] == 2
    assert stats["committed_batches"] == 2
    assert stats["recovery_warnings"]  # 启动告警说明尾批被识别丢弃

    # 恢复后可继续登记，seq 正确衔接
    r = await store2.submit("ok3", "tape-A", SEG1)
    assert r == {"status": "committed", "batch_id": "ok3", "seq": 3}
    result = await store2.query_missing("tape-A", {"tr1": [[0, 100]]})
    assert result["tracks"][0]["missing"] == [[60, 100]]
    await store2.close()


@pytest.mark.asyncio
async def test_snapshot_does_not_block_new_submits(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    await store.submit("seed", "tape-A", SEG1)

    # 直接调用底层快照写盘流程，验证快照内容是固定指针，
    # 与并发后续提交互不影响
    snap_coro = store.snapshot()
    # 快照在单线程 executor 中执行；同时排队一个提交
    submit = store.submit("during", "tape-A",
                          [{"track": "tr9", "start_sec": 0, "end_sec": 5}])
    snap_result, submit_result = await snap_coro, await submit
    assert snap_result["status"] == "ok"
    assert submit_result["status"] == "committed"

    snap_on_disk = json.loads((tmp_path / "snapshot.json").read_text())
    # 快照指针停留在提交 during 之前
    assert snap_on_disk["last_seq"] == snap_result["last_seq"]
    stats = await store.stats()
    assert stats["last_seq"] == 2
    await store.close()


@pytest.mark.asyncio
async def test_snapshot_noop_when_empty(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    result = await store.snapshot()
    assert result["status"] == "noop"
    await store.close()


@pytest.mark.asyncio
async def test_multi_tape_isolation(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    await store.submit("t1-b", "tape-1",
                       [{"track": "tr1", "start_sec": 0, "end_sec": 10}])
    await store.submit("t2-b", "tape-2",
                       [{"track": "tr1", "start_sec": 0, "end_sec": 5}])

    r1 = await store.query_missing("tape-1", {"tr1": [[0, 10]]})
    r2 = await store.query_missing("tape-2", {"tr1": [[0, 10]]})
    r3 = await store.query_missing("tape-unknown", {"tr1": [[0, 10]]})
    assert r1["tracks"][0]["missing"] == []
    assert r2["tracks"][0]["missing"] == [[5, 10]]
    assert r3["tracks"][0]["missing"] == [[0, 10]]
    assert r3["tracks"][0]["covered"] == []
    await store.close()


@pytest.mark.asyncio
async def test_concurrent_submits_get_unique_seqs_and_full_coverage(tmp_path):
    store = make_store(tmp_path)
    await store.start()
    n = 50

    async def one(i: int) -> dict:
        return await store.submit(
            f"cc-{i}", "tape-c",
            [{"track": "tr1", "start_sec": i, "end_sec": i + 1}],
        )

    results = await asyncio.gather(*(one(i) for i in range(n)))
    assert all(r["status"] == "committed" for r in results)
    seqs = sorted(r["seq"] for r in results)
    assert seqs == list(range(1, n + 1))  # seq 唯一且连续

    result = await store.query_missing("tape-c", {"tr1": [[0, n]]})
    assert result["tracks"][0]["covered"] == [[0, n]]
    assert result["tracks"][0]["missing"] == []

    # 全部重复提交均为 duplicate，不产生新 seq
    dupes = await asyncio.gather(*(
        store.submit(f"cc-{i}", "tape-c",
                     [{"track": "tr1", "start_sec": i, "end_sec": i + 1}])
        for i in range(n)
    ))
    assert all(r["status"] == "duplicate" for r in dupes)
    stats = await store.stats()
    assert stats["last_seq"] == n and stats["committed_batches"] == n
    await store.close()
