"""演示脚本共用的极简 HTTP 客户端（仅标准库）。"""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Optional


class Client:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def post(self, path: str, body: Optional[dict] = None) -> dict:
        data = json.dumps(body or {}).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + path, data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        return self._call(req)

    def get(self, path: str) -> dict:
        req = urllib.request.Request(self.base_url + path, method="GET")
        return self._call(req)

    @staticmethod
    def _call(req) -> dict:
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code}: {detail}") from exc
