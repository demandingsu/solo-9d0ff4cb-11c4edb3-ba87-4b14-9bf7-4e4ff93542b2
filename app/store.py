"""磁带转录片段存储：内存状态 + 文件 WAL + 周期快照。

并发模型
--------
单实例 uvicorn 进程内，所有修改操作经过同一把 asyncio.Lock 串行化；
锁内的磁盘 IO 放到单线程 executor，避免阻塞事件循环。

快照与回收
----------
1. 锁内抓取状态一致性指针（last_seq + 覆盖区间深拷贝）后立刻放锁，
   快照写盘期间新批次可照常提交；
2. 快照以 临时文件 + fsync + 原子 rename 落盘；
3. 落盘成功后删除所有 max_seq <= 快照 last_seq 的 WAL 段并 fsync 目录。
新批次的 seq 大于快照指针，其帧只可能落在活动段，不会被误删。

崩溃恢复
--------
启动时先读快照，再按 seq 顺序重放 WAL；seq 不大于快照指针的帧跳过。
WAL 尾部残缺帧由 wal 层检测并截断，对应“未回复成功”的尾批被丢弃。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Tuple

from .config import Settings
from .intervals import merge_intervals, missing_for_track
from .wal import WAL


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Store:
    def __init__(self, settings: Settings):
        self._settings = settings
        self._data_dir = settings.data_dir
        self._wal_dir = os.path.join(self._data_dir, "wal")
        self._snapshot_path = os.path.join(self._data_dir, "snapshot.json")
        os.makedirs(self._wal_dir, exist_ok=True)

        self._lock = asyncio.Lock()
        self._io = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tapedb-io")
        self._snapshotting = False
        self._last_snapshot_error: Optional[str] = None

        # 内存状态
        self._coverage: Dict[str, Dict[str, List[Tuple[float, float]]]] = {}
        self._batches: Dict[str, dict] = {}
        self._last_seq: int = 0
        self._next_seq: int = 1

        self._wal: Optional[WAL] = None
        self._recovery_warnings: List[str] = []

    # ================= 启动 / 关闭 =================
    async def start(self) -> None:
        await asyncio.get_running_loop().run_in_executor(self._io, self._recover)

    async def close(self) -> None:
        async with self._lock:
            await asyncio.get_running_loop().run_in_executor(self._io, self._close_wal)
        self._io.shutdown(wait=True)

    def _close_wal(self) -> None:
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    # ================= 崩溃恢复 =================
    def _recover(self) -> None:
        snapshot = self._load_snapshot()
        if snapshot is not None:
            self._last_seq = int(snapshot["last_seq"])
            self._next_seq = self._last_seq + 1
            self._coverage = {
                tape: {track: [tuple(iv) for iv in ivs]
                       for track, ivs in tracks.items()}
                for tape, tracks in snapshot["coverage"].items()
            }
            self._batches = dict(snapshot.get("committed_batches", {}))

        self._wal = WAL(self._wal_dir, self._settings.wal_roll_size)
        frames, warnings = self._wal.replay_all()
        self._recovery_warnings = warnings
        for seq, record in frames:
            if seq <= self._last_seq:
                continue  # 已包含在快照里
            self._apply_record(seq, record)
        # 重放后活动段若已超过阈值，顺手滚动，避免一直写在大文件里
        self._wal.maybe_roll()

    def _load_snapshot(self) -> Optional[dict]:
        if not os.path.exists(self._snapshot_path):
            return None
        with open(self._snapshot_path, "rb") as fp:
            return json.loads(fp.read().decode("utf-8"))

    def _apply_record(self, seq: int, record: dict) -> None:
        batch_id = record["batch_id"]
        # 重放路径上的重复帧（理论上不会出现）以 seq 为准幂等处理
        if batch_id in self._batches:
            return
        tape_id = record["tape_id"]
        tracks = self._coverage.setdefault(tape_id, {})
        per_track: Dict[str, List[Tuple[float, float]]] = {}
        for seg in record["segments"]:
            track = str(seg["track"])
            iv = (float(seg["start_sec"]), float(seg["end_sec"]))
            per_track.setdefault(track, []).append(iv)
        for track, ivs in per_track.items():
            existing = tracks.setdefault(track, [])
            existing.extend(ivs)
            tracks[track] = merge_intervals(existing)
        self._batches[batch_id] = {
            "seq": seq,
            "tape_id": tape_id,
            "segment_count": len(record["segments"]),
        }
        self._last_seq = seq
        if seq >= self._next_seq:
            self._next_seq = seq + 1

    # ================= 提交批次 =================
    async def submit(self, batch_id: str, tape_id: str,
                     segments: List[dict]) -> dict:
        loop = asyncio.get_running_loop()
        async with self._lock:
            return await loop.run_in_executor(
                self._io, self._submit_locked, batch_id, tape_id, segments
            )

    def _submit_locked(self, batch_id: str, tape_id: str,
                       segments: List[dict]) -> dict:
        if batch_id in self._batches:
            return {
                "status": "duplicate",
                "batch_id": batch_id,
                "seq": self._batches[batch_id]["seq"],
            }
        seq = self._next_seq
        record = {
            "batch_id": batch_id,
            "tape_id": tape_id,
            "segments": segments,
        }
        assert self._wal is not None
        self._wal.append(seq, record)          # fsync 成功后才算提交
        self._apply_record(seq, record)
        self._wal.maybe_roll()
        return {"status": "committed", "batch_id": batch_id, "seq": seq}

    # ================= 查询缺段 =================
    async def query_missing(self, tape_id: str,
                            planned: Dict[str, List[List[float]]]) -> dict:
        loop = asyncio.get_running_loop()
        async with self._lock:
            return await loop.run_in_executor(
                self._io, self._query_locked, tape_id, planned
            )

    def _query_locked(self, tape_id: str,
                      planned: Dict[str, List[List[float]]]) -> dict:
        covered_tracks = self._coverage.get(tape_id, {})
        tracks_out = []
        for track, ranges in planned.items():
            track = str(track)
            planned_ivs = [(float(a), float(b)) for a, b in ranges]
            gaps = missing_for_track(planned_ivs,
                                     covered_tracks.get(track, []))
            tracks_out.append({
                "track": track,
                "missing": [[a, b] for a, b in gaps],
                "covered": [list(iv) for iv in merge_intervals(
                    covered_tracks.get(track, []))],
            })
        return {"tape_id": tape_id, "tracks": tracks_out}

    # ================= 快照 =================
    async def snapshot(self) -> dict:
        """触发一次快照；已有快照在跑时返回 skipped。"""
        async with self._lock:
            if self._snapshotting:
                return {"status": "skipped", "reason": "snapshot already running"}
            self._snapshotting = True
            # 锁内抓取一致性指针；锁外写盘期间新提交只会产生更大的 seq
            pointer_seq = self._last_seq
            coverage_copy = {
                tape: {track: list(ivs) for track, ivs in tracks.items()}
                for tape, tracks in self._coverage.items()
            }
            batches_copy = dict(self._batches)
        loop = asyncio.get_running_loop()
        try:
            result = await loop.run_in_executor(
                self._io,
                self._write_snapshot_and_reclaim,
                pointer_seq, coverage_copy, batches_copy,
            )
            return result
        except Exception as exc:  # 快照失败不影响写入链路
            self._last_snapshot_error = repr(exc)
            raise
        finally:
            async with self._lock:
                self._snapshotting = False

    def _build_snapshot(self, seq: int, coverage: dict, batches: dict) -> dict:
        return {
            "version": 1,
            "last_seq": seq,
            "coverage": coverage,
            "committed_batches": batches,
        }

    def _write_snapshot_and_reclaim(self, seq: int, coverage: dict,
                                    batches: dict) -> dict:
        if seq == 0:
            return {"status": "noop", "reason": "no committed batch yet"}
        snapshot = self._build_snapshot(seq, coverage, batches)
        tmp_fd, tmp_path = tempfile.mkstemp(
            prefix=".snapshot.", suffix=".tmp", dir=self._data_dir
        )
        try:
            with os.fdopen(tmp_fd, "wb") as fp:
                fp.write(json.dumps(snapshot, ensure_ascii=False).encode("utf-8"))
                fp.flush()
                os.fsync(fp.fileno())
            os.rename(tmp_path, self._snapshot_path)
            _fsync_dir(self._data_dir)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

        reclaimed = self._reclaim_wal(seq)
        return {
            "status": "ok",
            "last_seq": seq,
            "reclaimed_segments": reclaimed,
            "snapshot_path": self._snapshot_path,
        }

    def _reclaim_wal(self, seq: int) -> List[str]:
        """删除所有 max_seq <= 快照指针的已归档 WAL 段（活动段不动）。"""
        assert self._wal is not None
        reclaimed: List[str] = []
        for path in self._wal.segment_paths():
            if os.path.abspath(path) == os.path.abspath(self._wal.active_path):
                continue
            name = os.path.basename(path)
            max_seq = int(name[4:12])
            if max_seq <= seq:
                os.unlink(path)
                reclaimed.append(name)
        if reclaimed:
            _fsync_dir(self._wal_dir)
        return reclaimed

    # ================= 观测 / 运维 =================
    async def stats(self) -> dict:
        async with self._lock:
            active_size = (self._wal._active_size if self._wal else 0)
            wal_files = sorted(os.listdir(self._wal_dir)) if os.path.isdir(
                self._wal_dir) else []
            return {
                "last_seq": self._last_seq,
                "committed_batches": len(self._batches),
                "tapes": list(self._coverage.keys()),
                "wal_files": wal_files,
                "active_wal_bytes": active_size,
                "snapshot_present": os.path.exists(self._snapshot_path),
                "snapshotting": self._snapshotting,
                "last_snapshot_error": self._last_snapshot_error,
                "recovery_warnings": list(self._recovery_warnings),
            }


class SnapshotLoop:
    """后台周期快照任务。"""

    def __init__(self, store: Store, interval: int):
        self._store = store
        self._interval = interval
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass
            if self._stop.is_set():
                break
            with contextlib.suppress(Exception):
                await self._store.snapshot()

    def start(self) -> None:
        if self._interval > 0 and self._task is None:
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
