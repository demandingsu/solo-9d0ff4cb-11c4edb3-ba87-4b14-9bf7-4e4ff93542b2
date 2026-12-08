"""FastAPI 应用入口：启动时执行 WAL/快照恢复，关闭时优雅落盘。"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import router, store
from .config import settings
from .store import SnapshotLoop


@asynccontextmanager
async def lifespan(app: FastAPI):
    await store.start()
    snap_loop = SnapshotLoop(store, settings.snapshot_interval)
    snap_loop.start()
    try:
        yield
    finally:
        await snap_loop.stop()
        await store.close()


app = FastAPI(
    title="多轨磁带转录登记 API",
    description=(
        "文件 WAL 成批登记已转录片段，按轨合并覆盖并查询缺段；"
        "支持快照回收与强杀恢复。区间均为 [start, end) 半开区间，单位秒。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)
app.include_router(router)


@app.get("/health", tags=["运维"])
async def health() -> dict:
    return {"status": "ok"}
