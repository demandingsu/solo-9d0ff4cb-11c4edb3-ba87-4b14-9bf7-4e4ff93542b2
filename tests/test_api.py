"""HTTP 全链路测试（ASGI in-process，不起真实端口）。"""
import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient

from app.main import app


@pytest.fixture(scope="module")
async def client():
    async with LifespanManager(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport,
                               base_url="http://test") as ac:
            yield ac


@pytest.mark.asyncio
async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


@pytest.mark.asyncio
async def test_full_flow_submit_snapshot_missing(client):
    payload = {
        "batch_id": "api-b1",
        "tape_id": "tape-7",
        "segments": [
            {"track": "tr1", "start_sec": 0, "end_sec": 30},
            {"track": "tr1", "start_sec": 30, "end_sec": 45},
            {"track": "tr2", "start_sec": 5, "end_sec": 20},
        ],
    }
    r = await client.post("/batches", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "committed"
    seq = body["seq"]

    # 重复批次 -> duplicate，seq 不变
    r2 = await client.post("/batches", json=payload)
    assert r2.json()["status"] == "duplicate"
    assert r2.json()["seq"] == seq

    # 第二批补 tr1 的 80~100
    r3 = await client.post("/batches", json={
        "batch_id": "api-b2",
        "tape_id": "tape-7",
        "segments": [{"track": "tr1", "start_sec": 80, "end_sec": 100}],
    })
    assert r3.status_code == 200

    r = await client.post("/missing", json={
        "tape_id": "tape-7",
        "planned": {
            "tr1": [[0, 100]],
            "tr2": [[0, 50]],
            "tr3": [[0, 10]],
        },
    })
    assert r.status_code == 200
    by_track = {t["track"]: t for t in r.json()["tracks"]}
    assert by_track["tr1"]["covered"] == [[0, 45], [80, 100]]
    assert by_track["tr1"]["missing"] == [[45, 80]]
    assert by_track["tr2"]["missing"] == [[0, 5], [20, 50]]
    assert by_track["tr3"]["missing"] == [[0, 10]]

    # 手动快照
    r = await client.post("/snapshots")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

    r = await client.get("/stats")
    assert r.status_code == 200
    stats = r.json()
    assert stats["committed_batches"] == 2
    assert stats["snapshot_present"] is True


@pytest.mark.asyncio
async def test_validation_errors(client):
    # end <= start
    r = await client.post("/batches", json={
        "batch_id": "bad", "tape_id": "t",
        "segments": [{"track": "tr1", "start_sec": 10, "end_sec": 10}],
    })
    assert r.status_code == 422

    # 空 segments
    r = await client.post("/batches", json={
        "batch_id": "bad2", "tape_id": "t", "segments": [],
    })
    assert r.status_code == 422

    # 非法计划范围
    r = await client.post("/missing", json={
        "tape_id": "t", "planned": {"tr1": [[5, 4]]},
    })
    assert r.status_code == 422
