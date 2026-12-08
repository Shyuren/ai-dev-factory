"""Telegram 异步交互层；所有入口先校验白名单，不在 handler 内执行开发任务。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
import logging
import os
from typing import Awaitable, Callable
from uuid import uuid4

from telegram import Update
from telegram.ext import (
    Application, ApplicationHandlerStop, CommandHandler, ContextTypes,
    MessageHandler, TypeHandler, filters,
)

from .config import Settings
from .scheduler import Alert, QueuedTask, Scheduler

logger = logging.getLogger(__name__)


class MilestoneKind(str, Enum):
    PLAN = "方案待确认"
    DELIVERY = "单任务交付"
    CIRCUIT = "3 轮熔断告警"
    DAILY_REVIEW = "午间终审报告"


@dataclass(frozen=True)
class Milestone:
    kind: MilestoneKind
    text: str
    task_id: str | None = None
    preview_url: str | None = None


def format_milestone(message: str | Milestone | Alert, config: Settings) -> str:
    if isinstance(message, Alert):
        message = Milestone(
            MilestoneKind.CIRCUIT,
            f"连续失败：{message.failures} 轮\n{message.summary}\n证据：{message.evidence_path}",
            task_id=message.task_id,
        )
    if isinstance(message, str):
        return message
    parts = [f"【{message.kind.value}】"]
    if message.task_id:
        parts.append(f"任务：{message.task_id}")
    parts.append(message.text)
    if message.kind == MilestoneKind.PLAN:
        parts.append("回复“同意”或“确认”放行。")
    if message.kind == MilestoneKind.DELIVERY:
        preview = message.preview_url or config.preview_url
        parts.append(f"预览：{preview}" if preview else "预览：未配置 PREVIEW_URL")
    return "\n".join(parts)


def message_chunks(text: str):
    """按 UTF-16 长度分片，兼容 Telegram 4096 字符限制和非 BMP 字符。"""
    chunk, size = [], 0
    for character in text or "（空）":
        width = 2 if ord(character) > 0xFFFF else 1
        if size + width > 4000:
            yield "".join(chunk)
            chunk, size = [], 0
        chunk.append(character)
        size += width
    if chunk:
        yield "".join(chunk)


def redact_secrets(text: str, config: Settings) -> str:
    for secret in (config.telegram_bot_token, config.astra_a_key, config.astra_b_key, config.sol_key, config.litellm_api_key):
        text = text.replace(secret.get_secret_value(), "[REDACTED]")
    return text


class TelegramBot:
    def __init__(self, config: Settings, scheduler: Scheduler, *, application: Application | None = None):
        self.config, self.scheduler = config, scheduler
        self.application = application or (
            Application.builder().token(config.telegram_bot_token.get_secret_value())
            .concurrent_updates(False).build()
        )
        self._inbox_lock = asyncio.Lock()
        self._approval_lock = asyncio.Lock()
        self._pending_approval: Callable[[], Awaitable[None]] | None = None
        self.application.add_handler(TypeHandler(Update, self.guard), group=-100)
        for name, handler in (
            ("status", self.status), ("pause", self.pause),
            ("resume", self.resume), ("stop", self.stop),
        ):
            self.application.add_handler(CommandHandler(name, handler))
        self.application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, self.on_text))
        self.application.add_error_handler(self.on_error)

    def authorized(self, update: Update) -> bool:
        return update.effective_user is not None and update.effective_user.id in self.config.allowed_user_ids

    async def guard(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update):
            raise ApplicationHandlerStop

    async def _reply(self, update: Update, text: str) -> None:
        if update.effective_message is not None:
            for chunk in message_chunks(redact_secrets(text, self.config)):
                await update.effective_message.reply_text(chunk, parse_mode=None)

    async def on_error(self, update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        # 不记录异常 URL、消息原文或密钥；陌生用户不产生任何回复。
        if not isinstance(update, Update) or not self.authorized(update):
            return
        logger.error("Telegram handler failed: %s", type(context.error).__name__)
        await self._reply(update, "处理失败，请稍后重试；已写入的 INBOX 记录会保留。")

    async def on_text(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update) or update.effective_message is None:
            return
        text = update.effective_message.text
        if not text or not text.strip():
            return
        if text.strip() in {"同意", "确认"}:
            async with self._approval_lock:
                callback = self._pending_approval
                self._pending_approval = None
            if callback is None:
                await self._reply(update, "当前没有等待确认的方案。")
            else:
                await callback()
                await self._reply(update, "方案已确认，已放行。")
            return
        race = text.lstrip().upper().startswith("[RACE]")
        prompt = text.lstrip()[6:].strip() if race else text
        if not prompt.strip():
            await self._reply(update, "请在 [RACE] 后填写需求内容。")
            return
        request = QueuedTask(f"tg-{uuid4().hex[:16]}", prompt, update.effective_user.id, race=race)
        timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
        entry = f"\n## {timestamp} | {request.task_id} | 用户 {request.user_id}\n\n"
        entry += "\n".join(f"> {line}" for line in text.splitlines()) + "\n"
        async with self._inbox_lock:
            await asyncio.to_thread(self._append_inbox, entry)
            count = await self.scheduler.enqueue(request)
        await self._reply(update, f"已入队（当前排队数：{count}）")

    def _append_inbox(self, entry: str) -> None:
        path = self.config.inbox_file_path
        if path.resolve().is_relative_to(self.config.target_repo_path.resolve()):
            raise ValueError("INBOX_FILE_PATH 必须在目标仓库之外")
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as stream:
            stream.write(entry)

    async def status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update):
            return
        path = self.config.target_repo_path / "TASKS.md"
        try:
            tasks = await asyncio.to_thread(path.read_text, encoding="utf-8")
        except FileNotFoundError:
            tasks = "TASKS.md 尚未创建。"
        result = await self.scheduler.worktrees.git(
            self.config.target_repo_path, "log", "-3", "--oneline", check=False,
        )
        history = result.stdout if result.returncode == 0 else "暂时无法读取 Git 历史。"
        channels = "\n".join(
            f"{name}: {gate.active}/{gate.limit}" for name, gate in self.scheduler.channels.items()
        )
        await self._reply(update, "\n".join([
            "【运行状态】", f"调度：{'已暂停' if self.scheduler.paused else '运行中'}",
            f"排队：{self.scheduler.pending_count}",
            f"当前任务：{self.scheduler.current_task_id or '无'}", channels,
            "\nTASKS.md：", tasks, "\n最近 3 条提交：", history,
        ]))

    async def pause(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update):
            return
        await self.scheduler.pause()
        await self._reply(update, "已暂停拉取新任务；当前任务继续运行。")

    async def resume(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update):
            return
        await self.scheduler.resume()
        await self._reply(update, "已恢复拉取新任务。")

    async def stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.authorized(update):
            return
        stopped = await self.scheduler.stop_current()
        await self._reply(update, "当前任务已停止，调度已暂停。" if stopped else "当前没有运行中的任务，调度已暂停。")

    async def request_approval(self, text: str, callback: Callable[[], Awaitable[None]]) -> None:
        async with self._approval_lock:
            if self._pending_approval is not None:
                raise RuntimeError("已有等待确认的方案")
            self._pending_approval = callback
        try:
            await self.send_milestone(Milestone(MilestoneKind.PLAN, text))
        except BaseException:
            async with self._approval_lock:
                if self._pending_approval is callback:
                    self._pending_approval = None
            raise

    async def wait_for_approval(self, text: str) -> None:
        approved = asyncio.Event()

        async def release():
            approved.set()

        try:
            await self.request_approval(text, release)
            await approved.wait()
        finally:
            async with self._approval_lock:
                if self._pending_approval is release:
                    self._pending_approval = None

    async def send_milestone(self, text: str | Milestone | Alert) -> None:
        rendered = redact_secrets(format_milestone(text, self.config), self.config)
        failed = []
        for user_id in dict.fromkeys(self.config.allowed_user_ids):
            try:
                for chunk in message_chunks(rendered):
                    await self.application.bot.send_message(chat_id=user_id, text=chunk, parse_mode=None)
            except Exception:
                failed.append(user_id)
        if failed:
            raise RuntimeError(f"Telegram 推送失败，用户 ID：{failed}")
