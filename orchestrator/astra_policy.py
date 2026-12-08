"""Astra-A 的本机跨进程冷却状态；只在有真实任务时读取，不创建探活任务。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import fcntl
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Callable


class AstraAUnavailable(RuntimeError):
    """可重试错误耗尽或仍在冷却中，终审可按配置转交 Astra-B。"""


class AstraAPolicy:
    def __init__(self, directory: Path, seconds: int, clock: Callable[[], float]):
        self.directory = directory
        self.seconds = seconds
        self.clock = clock
        self.path = directory / "astra-a-cooldown.json"

    def check(self) -> None:
        try:
            state = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        # 损坏状态不能视为冷却结束，否则可能在部署错误时继续请求。
        until = state["cooldown_until"]
        if type(until) not in (int, float) or not math.isfinite(until) or until < 0:
            raise ValueError("Astra-A 冷却记录无效，需要人工检查")
        if until > self.clock():
            raise AstraAUnavailable(f"astra-a 冷却中，剩余 {math.ceil(until - self.clock())} 秒")

    def trip(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        name = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=self.directory, delete=False, encoding="utf-8") as stream:
                name = stream.name
                json.dump({"cooldown_until": self.clock() + self.seconds}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, self.path)
        finally:
            if name is not None and os.path.exists(name):
                os.unlink(name)

    @asynccontextmanager
    async def request_cycle(self):
        # 一个失败周期持锁直到成功/冷却，避免两个进程各自耗尽一份重试预算。
        self.check()
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self.directory / "astra-a-request.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    await asyncio.sleep(0.05)
            self.check()
            yield
        finally:
            os.close(fd)  # 取消或异常时也释放 flock。
