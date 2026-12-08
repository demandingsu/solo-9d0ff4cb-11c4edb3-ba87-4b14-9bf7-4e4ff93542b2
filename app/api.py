"""FastAPI 路由与请求/响应模型。"""
from __future__ import annotations

from typing import Dict, List

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, field_validator

from .config import settings
from .store import Store

router = APIRouter()
store = Store(settings)


class SegmentIn(BaseModel):
    track: str = Field(..., min_length=1, description="轨号，如 tr1")
    start_sec: float = Field(..., ge=0, description="起点秒（含）")
    end_sec: float = Field(..., gt=0, description="终点秒（不含），须大于起点")

    @field_validator("end_sec")
    @classmethod
    def _check_order(cls, value: float, info) -> float:
        start = info.data.get("start_sec")
        if start is not None and value <= start:
            raise ValueError("end_sec 必须大于 start_sec")
        return value


class BatchIn(BaseModel):
    batch_id: str = Field(..., min_length=1, description="调用方生成的批次幂等 ID")
    tape_id: str = Field(..., min_length=1, description="磁带编号")
    segments: List[SegmentIn] = Field(..., min_length=1)


class BatchOut(BaseModel):
    status: str
    batch_id: str
    seq: int


class MissingQuery(BaseModel):
    tape_id: str = Field(..., min_length=1)
    # 轨号 -> 计划录制的若干 [起, 止) 范围（秒）
    planned: Dict[str, List[List[float]]]

    @field_validator("planned")
    @classmethod
    def _check_ranges(cls, planned: Dict[str, List[List[float]]]):
        if not planned:
            raise ValueError("planned 至少包含一条轨")
        for track, ranges in planned.items():
            if not ranges:
                raise ValueError(f"轨 {track} 的计划范围不能为空")
            for iv in ranges:
                if len(iv) != 2:
                    raise ValueError(f"轨 {track} 的范围必须是 [start, end]")
                start, end = iv
                if start < 0 or end <= start:
                    raise ValueError(
                        f"轨 {track} 的范围 {iv} 非法：要求 0 <= start < end"
                    )
        return planned


class TrackMissing(BaseModel):
    track: str
    missing: List[List[float]]
    covered: List[List[float]]


class MissingOut(BaseModel):
    tape_id: str
    tracks: List[TrackMissing]


class SnapshotOut(BaseModel):
    status: str
    last_seq: int | None = None
    reclaimed_segments: List[str] | None = None
    snapshot_path: str | None = None
    reason: str | None = None


@router.post("/batches", response_model=BatchOut, tags=["写入"])
async def submit_batch(batch: BatchIn) -> BatchOut:
    """成批登记某盘磁带已转录的片段（整批原子生效）。"""
    result = await store.submit(
        batch.batch_id,
        batch.tape_id,
        [seg.model_dump() for seg in batch.segments],
    )
    return BatchOut(**result)


@router.post("/missing", response_model=MissingOut, tags=["查询"])
async def query_missing(query: MissingQuery) -> MissingOut:
    """按全部已提交批次合并覆盖，返回每轨相对计划范围的缺段。"""
    result = await store.query_missing(query.tape_id, query.planned)
    return MissingOut(**result)


@router.post("/snapshots", response_model=SnapshotOut, tags=["运维"])
async def trigger_snapshot() -> SnapshotOut:
    """手动触发快照；快照落盘后回收其涵盖的 WAL 段。"""
    try:
        result = await store.snapshot()
    except Exception as exc:  # 快照失败要明确暴露，但不影响写入
        raise HTTPException(status_code=500, detail=f"snapshot failed: {exc!r}")
    return SnapshotOut(**result)


@router.get("/stats", tags=["运维"])
async def get_stats() -> dict:
    """查看 seq、WAL 文件、快照与恢复告警等状态。"""
    return await store.stats()
