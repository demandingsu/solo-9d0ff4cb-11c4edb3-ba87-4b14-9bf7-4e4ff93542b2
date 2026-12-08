"""文件 WAL（Write-Ahead Log）。

磁盘格式：data_dir/wal/ 下若干段文件
  - 当前活动段固定名为 wal.log，追加写入
  - 滚动时把 wal.log 改名为 wal-000005.log（段内最大 seq），新写回到 wal.log
  - 每个段文件由若干帧顺序拼接而成

帧格式（小端字节序）：
  MAGIC(4) | length(4) | seq(8) | payload(length) | crc32(4)
其中 payload 是一整批提交的 UTF-8 JSON。seq 在 WAL 生命周期内严格递增。

崩溃语义：
  - 一帧要么完整落盘，要么重放时因长度不足 / CRC 不符被丢弃（残缺尾批）
  - 成功回复过的批次在写入帧并 flush+fsync 之后才返回，重启必然可见
"""
from __future__ import annotations

import glob
import json
import os
import struct
import zlib
from typing import Iterator, List, Optional, Tuple

MAGIC = b"TWAL"
HEADER = struct.Struct("<4sIQ")  # magic, payload length, seq
CRC = struct.Struct("<I")
ACTIVE_NAME = "wal.log"
SEGMENT_PATTERN = "wal-%08d.log"


class CorruptFrame(Exception):
    """重放时遇到截断或 CRC 错误的帧。"""

    def __init__(self, message: str, *, truncated: bool = False):
        super().__init__(message)
        # truncated=True 表示文件尾部不完整（强杀可产生），可安全截断；
        # False 表示 CRC/magic 不符，不属于正常崩溃形态，需显式失败。
        self.truncated = truncated


def encode_frame(seq: int, payload: bytes) -> bytes:
    return HEADER.pack(MAGIC, len(payload), seq) + payload + CRC.pack(
        zlib.crc32(HEADER.pack(MAGIC, len(payload), seq) + payload) & 0xFFFFFFFF
    )


def iter_frames(path: str) -> Iterator[Tuple[int, bytes]]:
    """顺序产出 (seq, payload)。

    遇到残缺/损坏帧时抛出 CorruptFrame。
    WAL 中损坏帧之后的内容一律不再信任（崩溃只会发生在文件尾部）。
    """
    with open(path, "rb") as fp:
        while True:
            header = fp.read(HEADER.size)
            if not header:
                return  # 干净 EOF
            if len(header) < HEADER.size:
                raise CorruptFrame(f"truncated header in {path}",
                                   truncated=True)
            magic, length, seq = HEADER.unpack(header)
            if magic != MAGIC:
                raise CorruptFrame(f"bad magic in {path}")
            body = fp.read(length)
            if body is None or len(body) < length:
                raise CorruptFrame(f"truncated payload in {path}",
                                   truncated=True)
            trailer = fp.read(CRC.size)
            if trailer is None or len(trailer) < CRC.size:
                raise CorruptFrame(f"truncated crc in {path}",
                                   truncated=True)
            (crc,) = CRC.unpack(trailer)
            if crc != (zlib.crc32(header + body) & 0xFFFFFFFF):
                raise CorruptFrame(f"crc mismatch in {path}")
            yield seq, body


class WAL:
    """单实例独占的 WAL 读写器。所有方法仅由持有 store 锁的线程调用。"""

    def __init__(self, wal_dir: str, roll_size: int):
        self.wal_dir = wal_dir
        self.roll_size = roll_size
        os.makedirs(self.wal_dir, exist_ok=True)
        self.active_path = os.path.join(self.wal_dir, ACTIVE_NAME)
        # 追加句柄长期持有；不存在则新建
        self._fp = open(self.active_path, "ab")
        self._active_size = self._fp.tell()

    # ---------- 写入 ----------
    def append(self, seq: int, record: dict) -> None:
        """编码并追加一帧，flush + fsync 后才返回。"""
        payload = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        self._fp.write(encode_frame(seq, payload))
        self._fp.flush()
        os.fsync(self._fp.fileno())
        self._active_size = self._fp.tell()

    def maybe_roll(self) -> Optional[str]:
        """活动段超过阈值则滚动，返回旧段路径，否则返回 None。"""
        if self._active_size < self.roll_size:
            return None
        return self.roll()

    def roll(self) -> str:
        """关闭当前活动段并按其最大 seq 改名，开一个新的活动段。"""
        max_seq = 0
        for seq, _ in iter_frames(self.active_path):
            max_seq = seq
        self._fp.close()
        archived = os.path.join(self.wal_dir, SEGMENT_PATTERN % max_seq)
        os.rename(self.active_path, archived)
        self._fp = open(self.active_path, "ab")
        self._active_size = 0
        return archived

    def close(self) -> None:
        try:
            self._fp.flush()
            os.fsync(self._fp.fileno())
        finally:
            self._fp.close()

    # ---------- 读取 / 恢复 ----------
    def segment_paths(self) -> List[str]:
        """按段内最大 seq 升序返回所有段（归档段 + 活动段）。"""
        paths = glob.glob(os.path.join(self.wal_dir, "wal-*.log"))
        paths.sort(key=lambda p: int(os.path.basename(p)[4:12]))
        paths.append(self.active_path)
        return paths

    def replay_all(self) -> Tuple[List[Tuple[int, dict]], List[str]]:
        """重放全部段。

        返回 (帧列表, 警告列表)。帧列表元素为 (seq, record)，按 seq 升序。
        残缺尾帧（只可能在活动段尾部）触发警告并截断该文件，丢弃残缺批次。
        """
        frames: List[Tuple[int, dict]] = []
        warnings: List[str] = []
        for path in self.segment_paths():
            if not os.path.exists(path):
                continue
            try:
                for seq, payload in iter_frames(path):
                    frames.append((seq, json.loads(payload.decode("utf-8"))))
            except CorruptFrame as exc:
                if not exc.truncated:
                    # CRC/magic 损坏不是崩溃可产生的形态，拒绝继续启动
                    raise
                warnings.append(f"{exc}; tail batch discarded")
                # 截断只可能发生在活动段尾部；归档段出现截断同样拒绝启动
                if os.path.abspath(path) != os.path.abspath(self.active_path):
                    raise
                self._truncate_active_to_valid()
        frames.sort(key=lambda item: item[0])
        return frames, warnings

    def _truncate_active_to_valid(self) -> None:
        """把活动段截断到最后一个完整帧之后，丢弃残缺尾帧。"""
        good = bytearray()
        with open(self.active_path, "rb") as fp:
            while True:
                header = fp.read(HEADER.size)
                if not header or len(header) < HEADER.size:
                    break
                magic, length, seq = HEADER.unpack(header)
                if magic != MAGIC:
                    break
                rest = fp.read(length + CRC.size)
                if rest is None or len(rest) < length + CRC.size:
                    break
                good.extend(header)
                good.extend(rest)
        self._fp.close()
        with open(self.active_path, "wb") as fp:
            fp.write(good)
            fp.flush()
            os.fsync(fp.fileno())
        self._fp = open(self.active_path, "ab")
        self._active_size = self._fp.tell()
