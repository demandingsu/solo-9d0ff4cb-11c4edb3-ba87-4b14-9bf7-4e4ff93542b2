# 多轨磁带转录登记 API（tapedb）

单实例 FastAPI 服务：用**文件 WAL** 成批登记某盘磁带已转录的片段（每段给出轨号和
起止秒），按**整批已提交记录**合并区间覆盖，查询每轨相对计划录制范围的**缺段**。
支持后台/手动**快照**并回收已涵盖的 WAL 段；强杀重启后保留所有已回复成功的批次、
丢弃残缺尾批，之后可继续登记。

## 1. 目录结构

```
app/
  config.py     # 环境变量配置（数据目录、快照周期、WAL 段阈值）
  intervals.py  # 区间合并 / 缺段计算纯函数
  wal.py        # 文件 WAL：帧编码、fsync 追加、段滚动、重放与残缺尾批截断
  store.py      # 内存状态 + WAL + 快照/回收 + 崩溃恢复 + asyncio 锁
  api.py        # Pydantic 模型与路由
  main.py       # FastAPI 应用与 lifespan（启动恢复、关闭落盘）
tests/          # 22 个 pytest 用例（算法 / WAL / Store / HTTP 全链路）
scripts/        # 可复现样例（仅用标准库）
  demo_concurrent.py     # 并发写入 + 快照期间持续提交 + 缺段核对
  demo_kill_recovery.py  # SIGKILL 强杀 + 残缺尾批丢弃 + 重启续写
Dockerfile
docker-compose.yml
requirements.txt
```

## 2. API

所有区间均为 `[start_sec, end_sec)` 半开区间，单位秒（支持小数）。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/batches` | 成批登记已转录片段，整批原子生效；`batch_id` 幂等 |
| POST | `/missing` | 传入磁带号和各轨计划范围，返回每轨 `covered` 与缺段 `missing` |
| POST | `/snapshots` | 手动快照，落盘后回收其涵盖的 WAL 段 |
| GET | `/stats` | seq、批次计数、WAL 文件、快照状态、恢复告警 |
| GET | `/health` | 存活探针 |

启动后访问交互式文档：<http://localhost:8000/docs>（可直接在页面上试登记和查缺段）。

### `/batches` 请求示例

```json
{
  "batch_id": "batch-20261208-001",
  "tape_id": "tape-7",
  "segments": [
    {"track": "tr1", "start_sec": 0,  "end_sec": 30},
    {"track": "tr1", "start_sec": 30, "end_sec": 45},
    {"track": "tr2", "start_sec": 5,  "end_sec": 20}
  ]
}
```

响应：`{"status": "committed", "batch_id": "...", "seq": 1}`；重复 `batch_id`
返回 `{"status": "duplicate", ...}`，不会重复入账。

### `/missing` 请求/响应示例

请求：

```json
{
  "tape_id": "tape-7",
  "planned": {"tr1": [[0, 100]], "tr2": [[0, 50]], "tr3": [[0, 10]]}
}
```

响应（覆盖按全部已提交批次合并；缺段 = 计划范围 − 已覆盖）：

```json
{
  "tape_id": "tape-7",
  "tracks": [
    {"track": "tr1", "missing": [[45, 80]], "covered": [[0, 45], [80, 100]]},
    {"track": "tr2", "missing": [[0, 5], [20, 50]], "covered": [[5, 20]]},
    {"track": "tr3", "missing": [[0, 10]], "covered": []}
  ]
}
```

## 3. 用 Docker Compose 启动

```bash
docker compose up -d --build
# 数据在命名卷 tapedb-data 内的 /data；打开 http://localhost:8000/docs
docker compose logs -f
docker compose down        # 停止；保留数据卷
docker compose down -v     # 停止并清空数据卷
```

环境变量（见 `docker-compose.yml`）：

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `TAPEDB_DATA_DIR` | `/data` | 持久卷挂载点，WAL 与快照都写这里 |
| `TAPEDB_SNAPSHOT_INTERVAL` | `30` | 后台自动快照周期秒；`0` 关闭自动快照 |
| `TAPEDB_WAL_ROLL_SIZE` | `8388608` | 单个 WAL 段字节上限，超过后下次提交前滚动 |

> 单实例约束：WAL 依赖进程内独占，compose 固定 1 个副本、uvicorn 1 个 worker，
> 不要水平扩容。

### 不用 Docker 的本地运行

```bash
pip install -r requirements.txt
TAPEDB_DATA_DIR=./data uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. 可复现样例

样例脚本只用标准库，容器模式和本地模式都能跑。

### 4.1 并发写入 + 快照期间持续提交

先启动服务（compose 或本地 uvicorn 均可），然后：

```bash
python3 -I scripts/demo_concurrent.py
# 自定义地址：BASE_URL=http://127.0.0.1:8000 python3 -I scripts/demo_concurrent.py
```

内容：12 个线程经 Barrier 同时发起提交（tr1 上 12 个相邻 10 秒片段），主线程在
写入进行中触发快照；随后核对 12 个批次全部成功且 seq 唯一、tr1 合并覆盖
`[0,120)`、缺段为空，未登记的 tr2 缺段为整段计划；最后再快照确认 WAL 回收。

### 4.2 中途强杀 + 残缺尾批丢弃 + 重启续写

容器模式（需要 docker）：

```bash
python3 -I scripts/demo_kill_recovery.py
```

本地模式（脚本会自己拉起/强杀/重启 uvicorn，使用独立数据目录与端口）：

```bash
PYTHONPATH=./.venv/lib/python3.11/site-packages \
MODE=local LOCAL_PORT=8011 BASE_URL=http://127.0.0.1:8011 \
LOCAL_DATA=/tmp/tapedb-kill-demo \
python3 -I scripts/demo_kill_recovery.py
```

内容：提交 3 个成功批次后 `kill -9`；在 WAL 尾部写入一个只有半截的帧模拟强杀残尾；
重启后断言 3 个已确认批次全部保留、`/stats` 报告残缺尾批告警并已截断、残尾对应批次
未入账；再提交新批次验证 seq 正确衔接、缺段查询正确。

## 5. 持久化与崩溃语义（设计要点）

### WAL 帧格式

`MAGIC(4) | payload_len(4) | seq(8) | payload(JSON, len) | crc32(4)`，小端序。
一帧写入并 `flush + fsync` 成功后接口才返回成功——因此**所有回复成功的批次，
强杀后必然可重放**。

### 提交与并发

- 进程内一把 `asyncio.Lock` 串行化所有修改；锁内磁盘 IO 走单线程 executor，
  不阻塞事件循环。
- 每批分配严格递增 `seq`，整批写一帧：要么整批可见，要么完全不可见。
- `batch_id` 幂等：重复提交返回 `duplicate`，不重复入账。

### 快照与回收（快照写盘不阻塞提交）

1. 锁内抓取一致性指针（`last_seq` + 覆盖区间深拷贝）后立即放锁；
2. 快照在锁外经 **临时文件 + fsync + 原子 rename** 落盘，期间新批次照常提交，
   新批次的 seq 必然大于快照指针；
3. 落盘成功后删除所有 `max_seq <= 快照指针` 的已归档 WAL 段并 fsync 目录；
   活动段（含快照后的新帧）不动。

### 恢复

启动时先读快照，再按 seq 顺序重放全部 WAL 段，seq 不大于快照指针的帧跳过。
WAL 尾部遇到**截断帧**（强杀只能造成这种残缺）时截断到最后一个完整帧边界，
残缺尾批丢弃并在 `/stats.recovery_warnings` 留告警；遇到 **CRC/magic 不符**
（不属于正常崩溃形态）则拒绝启动，避免静默吞掉真实损坏。

WAL 段按大小滚动：活动段 `wal.log`，归档段 `wal-<max_seq>.log`，重放按 seq 排序。

## 6. 自测

```bash
pip install -r requirements.txt pytest pytest-asyncio httpx asgi-lifespan
PYTHONPATH=. pytest -q
```

当前结果：**22 passed**。覆盖：区间合并/缺段算法、帧编解码、截断尾批与 CRC
损坏区分、段滚动与排序、提交/幂等/查询、快照回收、强杀恢复、快照不阻塞提交、
HTTP 422 校验与全链路。
