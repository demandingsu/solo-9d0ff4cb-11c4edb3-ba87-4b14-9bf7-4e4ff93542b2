"""WAL 帧编码、重放、滚动与残缺尾批测试。"""
import json
import os

import pytest

from app.wal import CorruptFrame, WAL, encode_frame, iter_frames


def test_frame_roundtrip(tmp_path):
    wal = WAL(str(tmp_path), roll_size=1024)
    wal.append(1, {"batch_id": "b1", "tape_id": "t", "segments": []})
    wal.append(2, {"batch_id": "b2", "tape_id": "t", "segments": []})
    wal.close()

    frames = list(iter_frames(str(tmp_path / "wal.log")))
    assert [seq for seq, _ in frames] == [1, 2]
    assert json.loads(frames[0][1])["batch_id"] == "b1"


def test_replay_detects_torn_tail_and_truncates(tmp_path):
    wal = WAL(str(tmp_path), roll_size=10**9)
    wal.append(1, {"batch_id": "b1"})
    wal.append(2, {"batch_id": "b2"})
    wal.close()

    # 模拟强杀写坏最后一帧：截断活动段尾部若干字节
    path = str(tmp_path / "wal.log")
    data = open(path, "rb").read()
    with open(path, "wb") as fp:
        fp.write(data[: len(data) - 7])

    wal2 = WAL(str(tmp_path), roll_size=10**9)
    frames, warnings = wal2.replay_all()
    assert [seq for seq, _ in frames] == [1]  # 残缺尾批被丢弃
    assert warnings and "tail batch discarded" in warnings[0]

    # 活动段已被截断到完整帧边界，重放不再报警
    frames2, warnings2 = wal2.replay_all()
    assert [seq for seq, _ in frames2] == [1]
    assert warnings2 == []

    # 截断后仍可继续追加新批次
    wal2.append(3, {"batch_id": "b3"})
    wal2.close()
    wal3 = WAL(str(tmp_path), roll_size=10**9)
    frames3, _ = wal3.replay_all()
    assert [seq for seq, _ in frames3] == [1, 3]


def test_replay_corrupt_middle_frame_raises(tmp_path):
    wal = WAL(str(tmp_path), roll_size=10**9)
    wal.append(1, {"batch_id": "b1"})
    wal.append(2, {"batch_id": "b2"})
    wal.close()
    path = str(tmp_path / "wal.log")
    data = bytearray(open(path, "rb").read())
    data[20] ^= 0xFF  # 破坏首帧 payload 字节（头部 16 字节之后），CRC 应失败
    with open(path, "wb") as fp:
        fp.write(data)
    wal2 = WAL(str(tmp_path), roll_size=10**9)
    with pytest.raises(CorruptFrame):
        wal2.replay_all()


def test_segment_roll_and_ordering(tmp_path):
    wal = WAL(str(tmp_path), roll_size=1)  # 每次提交后都超阈值
    for i in range(1, 4):
        wal.append(i, {"batch_id": f"b{i}"})
        wal.maybe_roll()
    wal.append(4, {"batch_id": "b4"})
    wal.close()

    names = sorted(os.listdir(str(tmp_path)))
    assert names == ["wal-00000001.log", "wal-00000002.log",
                     "wal-00000003.log", "wal.log"]

    wal2 = WAL(str(tmp_path), roll_size=10**9)
    frames, warnings = wal2.replay_all()
    assert [seq for seq, _ in frames] == [1, 2, 3, 4]
    assert warnings == []


def test_encode_frame_layout():
    frame = encode_frame(42, b"{}")
    assert frame[:4] == b"TWAL"
    assert len(frame) == 4 + 4 + 8 + 2 + 4
