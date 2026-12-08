"""运行期配置，全部来自环境变量，带默认值。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


@dataclass(frozen=True)
class Settings:
    # 持久卷挂载点：WAL、快照都写在这里
    data_dir: str
    # 后台快照周期（秒），<=0 表示关闭自动快照，仅能手动触发
    snapshot_interval: int
    # 单个 WAL 段大小上限（字节），超过后下一次提交前滚动
    wal_roll_size: int


def load_settings() -> Settings:
    """每次调用都从当前环境读取，避免 import 时固化。"""
    return Settings(
        data_dir=os.environ.get("TAPEDB_DATA_DIR", "/data"),
        snapshot_interval=_env_int("TAPEDB_SNAPSHOT_INTERVAL", 30),
        wal_roll_size=_env_int("TAPEDB_WAL_ROLL_SIZE", 8 * 1024 * 1024),
    )


settings = load_settings()
