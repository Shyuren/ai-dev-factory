"""同一 asyncio 事件循环运行 Telegram polling 与调度队列。"""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
import logging
import shlex
import signal
import sys
from typing import Sequence

from telegram import Update

from .bot import Milestone, MilestoneKind, TelegramBot
from .config import Settings
from .scheduler import CircuitOpen, QueuedTask, Scheduler


async def process_request(
    request: QueuedTask, scheduler: Scheduler, bot: TelegramBot, test_command: Sequence[str],
) -> None:
    await bot.wait_for_approval(
        f"任务：{request.task_id}\n需求：\n{request.prompt}\n\n"
        f"执行方案：从 dev 创建独立 worktree，使用 astra-b 实现；"
        f"运行 {shlex.join(test_command)}，通过后提交并交给 sol 红队审查。"
        "连续三轮测试失败将熔断。交付独立分支及提交，不自动修改 dev。"
    )
    worktree = await scheduler.worktrees.create(request.task_id)
    result = await scheduler.run_task(worktree, request.prompt, test_command)
    await bot.send_milestone(Milestone(
        MilestoneKind.DELIVERY,
        f"测试和红队审查通过。\n分支：{worktree.branch}\n提交：{result.commit}\n"
        "交付内容位于独立分支，待整合到 dev。",
        task_id=request.task_id,
    ))


async def run(
    config: Settings | None = None, *, scheduler: Scheduler | None = None,
    bot: TelegramBot | None = None, stop_event: asyncio.Event | None = None,
    test_command: Sequence[str] | None = None,
) -> None:
    config = config or Settings()
    scheduler = scheduler or Scheduler(config)
    bot = bot or TelegramBot(config, scheduler)
    scheduler.alert_callback = bot.send_milestone
    test_command = tuple(test_command) if test_command is not None else (sys.executable, "-m", "pytest")
    if not test_command:
        raise ValueError("测试命令不能为空")
    event = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    installed_signals = []
    worker = None

    async def handle(request: QueuedTask):
        await process_request(request, scheduler, bot, test_command)

    async def on_error(request: QueuedTask, exc: Exception):
        if isinstance(exc, CircuitOpen):
            return  # 调度器已通过注入的回调发送结构化熔断告警。
        await bot.send_milestone(f"【任务阻塞】\n任务：{request.task_id}\n{type(exc).__name__}: {exc}")

    async def stop_worker():
        await scheduler.pause()
        if worker is not None and not worker.done():
            worker.cancel()
        if worker is not None:
            await asyncio.gather(worker, return_exceptions=True)
        await scheduler.stop_current()

    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, event.set)
                installed_signals.append(sig)
            except NotImplementedError:
                # 不支持 add_signal_handler 的平台由 asyncio.run/外部事件负责取消。
                pass
        application = bot.application
        async with AsyncExitStack() as stack:
            await application.initialize()
            stack.push_async_callback(application.shutdown)
            stack.push_async_callback(stop_worker)
            await application.start()
            stack.push_async_callback(application.stop)
            if application.updater is None:
                raise RuntimeError("Telegram Application 没有 Updater")
            await application.updater.start_polling(allowed_updates=Update.ALL_TYPES, bootstrap_retries=0)
            stack.push_async_callback(application.updater.stop)
            worker = asyncio.create_task(scheduler.serve(handle, on_error=on_error), name="factory-queue")
            stopping = asyncio.create_task(event.wait())
            try:
                done, _ = await asyncio.wait({worker, stopping}, return_when=asyncio.FIRST_COMPLETED)
                if worker in done:
                    await worker
                    raise RuntimeError("任务队列意外停止")
            finally:
                stopping.cancel()
                await asyncio.gather(stopping, return_exceptions=True)
    finally:
        for sig in installed_signals:
            loop.remove_signal_handler(sig)


def main() -> None:
    parser = argparse.ArgumentParser(description="ai-dev-factory Telegram 服务")
    parser.add_argument(
        "--test-command", nargs=argparse.REMAINDER,
        help="目标项目测试命令及参数；必须放在最后，例如 /project/.venv/bin/python -m pytest",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(run(test_command=args.test_command))


if __name__ == "__main__":
    main()
