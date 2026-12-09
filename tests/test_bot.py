"""Telegram、主入口及队列测试：Mock 网络/Git/CLI，仅写入临时文档。"""

import asyncio
from pathlib import Path
import re
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from telegram import Update
from telegram.ext import ApplicationHandlerStop, CommandHandler, TypeHandler

from orchestrator.bot import (
    Milestone, MilestoneKind, TelegramBot, format_milestone, message_chunks,
)
from orchestrator.main import process_request, run
from orchestrator.scheduler import (
    Alert, ProcessResult, QueuedTask, Scheduler, TaskResult, Worktree, ReviewResult, RaceCandidate,
)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    monkeypatch.setattr(httpx.AsyncClient, "send", AsyncMock(side_effect=AssertionError("real network forbidden")))


@pytest.fixture
def application():
    app = Mock()
    for name in ("initialize", "start", "stop", "shutdown"):
        setattr(app, name, AsyncMock())
    app.bot.send_message = AsyncMock()
    app.updater.start_polling = AsyncMock()
    app.updater.stop = AsyncMock()
    return app


@pytest.fixture
def scheduler(remote_config):
    scheduler = Scheduler(remote_config)
    scheduler.worktrees.git = AsyncMock(return_value=ProcessResult(0, "abc first\ndef second\nghi third\n"))
    return scheduler


@pytest.fixture
def bot(remote_config, scheduler, application):
    return TelegramBot(remote_config, scheduler, application=application)


def update(user_id=101, text="实现登录页面"):
    value = Mock(spec=Update)
    value.effective_user = SimpleNamespace(id=user_id) if user_id is not None else None
    value.effective_message = SimpleNamespace(text=text, reply_text=AsyncMock())
    return value


async def settle():
    for _ in range(20):
        await asyncio.sleep(0)


@pytest.mark.parametrize("handler", ["on_text", "status", "pause", "resume", "stop"])
@pytest.mark.parametrize("user_id", [999, None])
async def test_unknown_user_silently_ignored(bot, scheduler, remote_config, handler, user_id):
    incoming = update(user_id)
    scheduler.enqueue = AsyncMock()
    scheduler.pause = AsyncMock()
    scheduler.resume = AsyncMock()
    scheduler.stop_current = AsyncMock()
    await getattr(bot, handler)(incoming, Mock())
    incoming.effective_message.reply_text.assert_not_awaited()
    bot.application.bot.send_message.assert_not_awaited()
    scheduler.worktrees.git.assert_not_awaited()
    for operation in (scheduler.enqueue, scheduler.pause, scheduler.resume, scheduler.stop_current):
        operation.assert_not_awaited()
    assert not (remote_config.inbox_file_path).exists()


async def test_global_guard_covers_all_updates(bot):
    with pytest.raises(ApplicationHandlerStop):
        await bot.guard(update(999), Mock())
    await bot.guard(update(101), Mock())
    first = bot.application.add_handler.call_args_list[0]
    assert isinstance(first.args[0], TypeHandler)
    assert first.kwargs["group"] == -100
    commands = [call.args[0] for call in bot.application.add_handler.call_args_list if isinstance(call.args[0], CommandHandler)]
    assert {next(iter(handler.commands)) for handler in commands} == {"status", "pause", "resume", "stop"}


async def test_text_appends_timestamped_inbox_and_reports_queue_count(bot, scheduler, remote_config):
    path = remote_config.inbox_file_path
    path.parent.mkdir(parents=True)
    path.write_text("# 现有收件箱\n", encoding="utf-8")
    scheduler.stop_current = AsyncMock()
    first, second = update(text="第一项\n保留多行"), update(text="第二项")
    await bot.on_text(first, Mock())
    await bot.on_text(second, Mock())
    content = path.read_text(encoding="utf-8")
    assert content.startswith("# 现有收件箱\n")
    assert "> 第一项\n> 保留多行" in content and "> 第二项" in content
    assert "用户 101" in content
    assert re.search(r"## \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}", content)
    for incoming, request, count in zip((first, second), scheduler._queue, (1, 2)):
        assert re.fullmatch(r"inbox-\d{8}-\d{6}-[0-9a-f]{16}", request.task_id)
        assert request.task_id in content
        reply = incoming.effective_message.reply_text.call_args.args[0]
        assert request.task_id in reply and "模式：普通" in reply
        assert "已入队" in reply and f"当前排队数：{count}" in reply
    assert len({item.task_id for item in scheduler._queue}) == 2
    assert scheduler.pending_count == 2
    assert [item.prompt for item in scheduler._queue] == ["第一项\n保留多行", "第二项"]
    scheduler.stop_current.assert_not_awaited()


async def test_concurrent_messages_do_not_overwrite_inbox(bot, remote_config, scheduler):
    await asyncio.gather(*(bot.on_text(update(text=f"item-{i}"), Mock()) for i in range(12)))
    content = (remote_config.inbox_file_path).read_text()
    assert sum(line.startswith("> item-") for line in content.splitlines()) == 12
    assert scheduler.pending_count == 12


@pytest.mark.parametrize("text", ["", "  ", None])
async def test_non_text_or_empty_message_is_ignored(bot, scheduler, text):
    incoming = update(text=text)
    await bot.on_text(incoming, Mock())
    assert scheduler.pending_count == 0
    incoming.effective_message.reply_text.assert_not_awaited()


@pytest.mark.parametrize("text", ["同意", "确认", "  确认  "])
async def test_confirmation_words_are_new_feedback(bot, scheduler, remote_config, text):
    await bot.on_text(update(text=text), Mock())
    await bot.on_text(update(text=text), Mock())
    assert scheduler.pending_count == 2
    assert all(item.prompt == text for item in scheduler._queue)
    assert len({item.task_id for item in scheduler._queue}) == 2
    assert text in remote_config.inbox_file_path.read_text()


@pytest.mark.parametrize("text", ["普通反馈", "[RACE] 需求", "确认"])
async def test_auto_enqueue_disabled_collects_without_dispatch(bot, scheduler, remote_config, text):
    remote_config.auto_enqueue_inbox = False
    await scheduler.enqueue(QueuedTask("existing", "pending", 101))
    scheduler.enqueue = AsyncMock()
    incoming = update(text=text)
    await bot.on_text(incoming, Mock())
    scheduler.enqueue.assert_not_awaited()
    assert text in remote_config.inbox_file_path.read_text()
    reply = incoming.effective_message.reply_text.call_args.args[0]
    assert "inbox-" in reply and "仅收集，未入队" in reply and "当前排队数：1" in reply
    assert ("模式：赛马" in reply) == text.startswith("[RACE]")


async def test_command_is_never_collected_as_feedback(bot, scheduler, remote_config):
    await bot.on_text(update(text="/unknown"), Mock())
    assert not remote_config.inbox_file_path.exists()
    assert scheduler.pending_count == 0


async def test_status_reports_tasks_concurrency_and_three_commits(bot, remote_config, scheduler):
    (remote_config.target_repo_path / "TASKS.md").write_text("TASK-1: 进行中", encoding="utf-8")
    scheduler.channels["astra-b"].active = 1
    await scheduler.enqueue(QueuedTask("queued", "pending", 101))
    incoming = update(text="/status")
    await bot.status(incoming, Mock())
    text = incoming.effective_message.reply_text.call_args.args[0]
    assert "TASK-1: 进行中" in text
    assert "astra-b: 1/2" in text
    assert "排队：1" in text
    assert "abc first" in text and "ghi third" in text
    scheduler.worktrees.git.assert_awaited_once_with(remote_config.target_repo_path, "log", "-3", "--oneline", check=False)


async def test_status_handles_missing_tasks_and_git_failure(bot, scheduler):
    scheduler.worktrees.git.return_value = ProcessResult(128, stderr="not a repo")
    incoming = update(text="/status")
    await bot.status(incoming, Mock())
    text = incoming.effective_message.reply_text.call_args.args[0]
    assert "尚未创建" in text and "无法读取 Git" in text


@pytest.mark.parametrize("stopped", [True, False])
async def test_stop_calls_scheduler_before_ack(bot, scheduler, stopped):
    scheduler.stop_current = AsyncMock(return_value=stopped)
    incoming = update(text="/stop")
    ordered = Mock()
    ordered.attach_mock(scheduler.stop_current, "stop")
    ordered.attach_mock(incoming.effective_message.reply_text, "reply")
    await bot.stop(incoming, Mock())
    assert [call[0] for call in ordered.mock_calls] == ["stop", "reply"]
    assert "已暂停" in incoming.effective_message.reply_text.call_args.args[0]


async def test_pause_and_resume_affect_scheduler(bot, scheduler):
    await bot.pause(update(text="/pause"), Mock())
    assert scheduler.paused
    await bot.resume(update(text="/resume"), Mock())
    assert not scheduler.paused


@pytest.mark.parametrize("kind", list(MilestoneKind))
async def test_milestones_are_structured_and_sent_only_to_whitelist(bot, remote_config, kind):
    await bot.send_milestone(Milestone(kind, "报告内容", task_id="task-1"))
    calls = bot.application.bot.send_message.call_args_list
    assert [call.kwargs["chat_id"] for call in calls] == [101, 202]
    for call in calls:
        assert f"【{kind.value}】" in call.kwargs["text"]
        assert "任务：task-1" in call.kwargs["text"]
        if kind == MilestoneKind.DELIVERY:
            assert str(remote_config.preview_url) in call.kwargs["text"]


@pytest.mark.parametrize("secret_field", ["astra_a_key", "litellm_api_key"])
async def test_alert_callback_and_secret_redaction(bot, remote_config, secret_field):
    secret = getattr(remote_config, secret_field).get_secret_value()
    alert = Alert("failed", 3, secret, Path("/evidence"))
    await bot.send_milestone(alert)
    text = bot.application.bot.send_message.call_args.kwargs["text"]
    assert "3 轮熔断告警" in text and "[REDACTED]" in text
    assert secret not in text


async def test_notification_failure_does_not_skip_other_users(bot):
    bot.application.bot.send_message.side_effect = [RuntimeError("failure"), None]
    with pytest.raises(RuntimeError, match="101"):
        await bot.send_milestone("report")
    assert bot.application.bot.send_message.await_count == 2


def test_unicode_message_chunking_and_preview_fallback(remote_config):
    text = "😀" * 5000
    chunks = list(message_chunks(text))
    assert "".join(chunks) == text
    assert all(len(chunk.encode("utf-16-le")) // 2 <= 4000 for chunk in chunks)
    config = remote_config.model_copy(update={"preview_url": None})
    assert "未配置" in format_milestone(Milestone(MilestoneKind.DELIVERY, "done"), config)


async def test_serve_pause_does_not_interrupt_current_and_resume_pulls_next(scheduler):
    started, release = asyncio.Event(), asyncio.Event()
    handled = []

    async def handler(request):
        handled.append(request.task_id)
        if request.task_id == "one":
            started.set()
            await release.wait()

    await scheduler.enqueue(QueuedTask("one", "first", 101))
    worker = asyncio.create_task(scheduler.serve(handler))
    await asyncio.wait_for(started.wait(), 1)
    await scheduler.pause()
    await scheduler.enqueue(QueuedTask("two", "second", 101))
    release.set()
    await settle()
    assert handled == ["one"] and scheduler.pending_count == 1
    await scheduler.resume()
    await settle()
    assert handled == ["one", "two"]
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


async def test_stop_current_keeps_consumer_alive_and_queue_paused(scheduler):
    started = asyncio.Event()
    handler = AsyncMock()

    async def operation(request):
        if request.task_id == "one":
            started.set()
            await asyncio.Event().wait()
        await handler(request)

    await scheduler.enqueue(QueuedTask("one", "first", 101))
    await scheduler.enqueue(QueuedTask("two", "second", 101))
    worker = asyncio.create_task(scheduler.serve(operation))
    await started.wait()
    assert await scheduler.stop_current()
    await settle()
    assert not worker.done() and scheduler.paused and scheduler.pending_count == 1
    handler.assert_not_awaited()
    await scheduler.resume()
    await settle()
    handler.assert_awaited_once()
    assert handler.call_args.args[0].task_id == "two"
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


async def test_queue_failure_notifies_and_does_not_kill_worker(scheduler):
    errors = AsyncMock()
    handled = AsyncMock(side_effect=[RuntimeError("failed"), None])
    await scheduler.enqueue(QueuedTask("one", "first", 101))
    await scheduler.enqueue(QueuedTask("two", "second", 101))
    worker = asyncio.create_task(scheduler.serve(handled, on_error=errors))
    await settle()
    assert handled.await_count == 2 and not worker.done()
    errors.assert_awaited_once()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)


async def test_request_pipeline_runs_without_interactive_approval(bot, scheduler, remote_config):
    wt = Worktree("task", remote_config.worktree_base_path / "task", "ai/task", "base")
    scheduler.worktrees.create = AsyncMock(return_value=wt)
    scheduler.worktrees.merge = AsyncMock()
    scheduler.worktrees.cleanup = AsyncMock()
    scheduler.run_task = AsyncMock(return_value=TaskResult("task", wt, "commit", ProcessResult(0), ReviewResult(True, "approved")))
    bot.send_milestone = AsyncMock()
    job = asyncio.create_task(process_request(QueuedTask("task", "需求", 101), scheduler, bot, ["pytest"]))
    await asyncio.wait_for(job, 1)
    scheduler.run_task.assert_awaited_once_with(wt, "需求", ["pytest"])
    milestone = bot.send_milestone.call_args.args[0]
    assert milestone.kind == MilestoneKind.DELIVERY
    assert "commit" in milestone.text


@pytest.mark.parametrize("signal_value", [signal.SIGINT, signal.SIGTERM])
async def test_main_one_loop_signal_shutdown_and_alert_injection(remote_config, scheduler, bot, application, monkeypatch, signal_value):
    loop = asyncio.get_running_loop()
    callbacks = {}
    monkeypatch.setattr(loop, "add_signal_handler", lambda sig, callback: callbacks.setdefault(sig, callback))
    remove = Mock()
    monkeypatch.setattr(loop, "remove_signal_handler", remove)
    order = []
    for name in ("initialize", "start", "stop", "shutdown"):
        async def action(label=name):
            order.append(label)
        getattr(application, name).side_effect = action

    async def polling(**kwargs):
        order.append("polling")
        loop.call_soon(callbacks[signal_value])

    application.updater.start_polling.side_effect = polling
    async def stop_polling():
        order.append("stop_polling")
    application.updater.stop.side_effect = stop_polling
    await asyncio.wait_for(run(remote_config, scheduler=scheduler, bot=bot), 1)
    assert scheduler.alert_callback == bot.send_milestone
    assert order == ["initialize", "start", "polling", "stop_polling", "stop", "shutdown"]
    assert not scheduler._serving and scheduler.paused
    assert remove.call_count == 2


async def test_main_cleans_up_after_polling_failure(remote_config, scheduler, bot, application, monkeypatch):
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", Mock())
    monkeypatch.setattr(loop, "remove_signal_handler", Mock())
    application.updater.start_polling.side_effect = RuntimeError("startup failed")
    with pytest.raises(RuntimeError, match="startup failed"):
        await run(remote_config, scheduler=scheduler, bot=bot)
    application.stop.assert_awaited_once()
    application.shutdown.assert_awaited_once()
    assert not scheduler._serving


async def test_unknown_user_error_handler_is_also_silent(bot, caplog):
    incoming = update(999)
    await bot.on_error(incoming, SimpleNamespace(error=RuntimeError("private")))
    incoming.effective_message.reply_text.assert_not_awaited()
    assert not caplog.records


async def test_inbox_failure_does_not_enqueue_or_ack(bot, scheduler, monkeypatch):
    monkeypatch.setattr(bot, "_append_inbox", Mock(side_effect=OSError("disk full")))
    incoming = update()
    with pytest.raises(OSError):
        await bot.on_text(incoming, Mock())
    assert scheduler.pending_count == 0
    incoming.effective_message.reply_text.assert_not_awaited()


async def test_signal_shutdown_cancels_running_pipeline(remote_config, scheduler, bot, application, monkeypatch):
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", Mock())
    monkeypatch.setattr(loop, "remove_signal_handler", Mock())
    shutdown, started = asyncio.Event(), asyncio.Event()
    cancelled = asyncio.Event()

    async def implement(*args):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    scheduler.worktrees.create = AsyncMock()
    scheduler.run_task = AsyncMock(side_effect=implement)
    await scheduler.enqueue(QueuedTask("running", "requirements", 101))
    job = asyncio.create_task(run(remote_config, scheduler=scheduler, bot=bot, stop_event=shutdown))
    await asyncio.wait_for(started.wait(), 1)
    shutdown.set()
    await asyncio.wait_for(job, 1)
    assert cancelled.is_set()
    assert not scheduler._serving and not scheduler._jobs
    scheduler.worktrees.create.assert_awaited_once()
    application.shutdown.assert_awaited_once()


async def test_inbox_immediately_flows_through_queue_to_delivery(bot, scheduler, remote_config):
    wt = Worktree("auto", remote_config.worktree_base_path / "auto", "ai/auto", "base")
    scheduler.worktrees.create = AsyncMock(return_value=wt)
    scheduler.worktrees.merge = AsyncMock()
    scheduler.worktrees.cleanup = AsyncMock()
    scheduler.run_task = AsyncMock(return_value=TaskResult("auto", wt, "abc", ProcessResult(0), ReviewResult(True, "approved")))
    delivered = asyncio.Event()

    async def handle(request):
        assert request.task_id in remote_config.inbox_file_path.read_text()
        await process_request(request, scheduler, bot, ["pytest"])
        delivered.set()

    worker = asyncio.create_task(scheduler.serve(handle))
    try:
        await bot.on_text(update(text="需求"), Mock())
        await asyncio.wait_for(delivered.wait(), 1)
        scheduler.run_task.assert_awaited_once()
        scheduler.worktrees.merge.assert_awaited_once_with(wt, "abc")
        assert "单任务交付" in bot.application.bot.send_message.call_args.kwargs["text"]
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


async def test_inbox_outside_repository_creates_parents_and_leaves_repo_clean(bot, remote_config):
    target_inbox = remote_config.target_repo_path / "INBOX.md"
    target_inbox.write_text("existing repository template")
    assert not remote_config.inbox_file_path.parent.exists()
    await bot.on_text(update(text="new requirement"), Mock())
    assert "new requirement" in remote_config.inbox_file_path.read_text()
    assert target_inbox.read_text() == "existing repository template"
    assert remote_config.inbox_file_path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("prefix", ["[RACE]", "[race]", "[RaCe]"])
async def test_race_prefix_enqueues_mode_and_clean_prompt(bot, scheduler, remote_config, prefix):
    incoming = update(text=f"{prefix}  实现搜索")
    await bot.on_text(incoming, Mock())
    assert "模式：赛马（astra-b / astra-b）" in incoming.effective_message.reply_text.call_args.args[0]
    request = scheduler._queue[0]
    assert request.race is True
    assert request.prompt == "实现搜索"
    assert prefix in remote_config.inbox_file_path.read_text()
    assert not (remote_config.target_repo_path / "INBOX.md").exists()


async def test_empty_race_request_is_not_enqueued(bot, scheduler, remote_config):
    incoming = update(text="[race]  ")
    await bot.on_text(incoming, Mock())
    assert scheduler.pending_count == 0
    assert "填写需求" in incoming.effective_message.reply_text.call_args.args[0]
    assert not remote_config.inbox_file_path.exists()


async def test_race_marker_inside_text_is_ordinary_request(bot, scheduler):
    await bot.on_text(update(text="解释 [RACE] 模式"), Mock())
    assert scheduler._queue[0].race is False


@pytest.mark.parametrize("auto_merge, merge_error", [(True, None), (False, None), (True, "dev 已改变"), (True, "无法快进合并")])
async def test_ordinary_task_auto_merge_or_preserve_branch(bot, scheduler, remote_config, auto_merge, merge_error):
    remote_config.auto_merge_to_dev = auto_merge
    bot.send_milestone = AsyncMock()
    wt = Worktree("ordinary", remote_config.worktree_base_path / "ordinary", "ai/ordinary", "base")
    scheduler.worktrees.create = AsyncMock(return_value=wt)
    scheduler.worktrees.merge = AsyncMock(side_effect=RuntimeError(merge_error) if merge_error else None)
    scheduler.worktrees.cleanup = AsyncMock()
    scheduler.run_task = AsyncMock(return_value=TaskResult("ordinary", wt, "commit", ProcessResult(0), ReviewResult(True, "ok")))
    await process_request(QueuedTask("ordinary", "implement", 101), scheduler, bot, ["pytest"])
    text = bot.send_milestone.call_args.args[0].text
    if auto_merge:
        scheduler.worktrees.merge.assert_awaited_once_with(wt, "commit")
        if merge_error:
            assert merge_error in text and "已保留" in text
            scheduler.worktrees.cleanup.assert_not_awaited()
        else:
            assert "已快进合入 dev" in text
            scheduler.worktrees.cleanup.assert_awaited_once_with(wt)
    else:
        scheduler.worktrees.merge.assert_not_awaited()
        scheduler.worktrees.cleanup.assert_not_awaited()
        assert "false" in text


async def test_failed_review_cannot_auto_merge(bot, scheduler, remote_config):
    from orchestrator.scheduler import ReviewRejected
    wt = Worktree("rejected", remote_config.worktree_base_path / "rejected", "ai/rejected", "base")
    scheduler.worktrees.create = AsyncMock(return_value=wt)
    scheduler.worktrees.merge = AsyncMock()
    scheduler.run_task = AsyncMock(return_value=TaskResult("rejected", wt, "commit", ProcessResult(0), ReviewResult(False, "unsafe")))
    with pytest.raises(ReviewRejected):
        await process_request(QueuedTask("rejected", "implement", 101), scheduler, bot, ["pytest"])
    scheduler.worktrees.merge.assert_not_awaited()


async def test_telegram_race_automatically_routes_two_b_and_reports_reason(bot, scheduler, remote_config, monkeypatch):
    from orchestrator import main
    wt = Worktree("race-r1", remote_config.worktree_base_path / "race-r1", "ai/race-r1", "base")
    winner = TaskResult("race-r1", wt, "winning-commit", ProcessResult(0), ReviewResult(True, "ok"))
    candidates = (RaceCandidate(winner, "diff"),)
    judge = AsyncMock(return_value=(winner.task_id, "实现更简单，边界处理完整"))
    monkeypatch.setattr(main, "judge_race", judge)

    async def race(task_id, prompt, command, select, *, channels):
        assert channels == ("astra-b", "astra-b")
        assert prompt == "需求"
        assert await select(candidates) == winner.task_id
        return winner

    scheduler.run_race = AsyncMock(side_effect=race)
    scheduler.worktrees.create = AsyncMock()
    await bot.on_text(update(text="[rAcE]需求"), Mock())
    request = scheduler._queue.popleft()
    job = asyncio.create_task(process_request(request, scheduler, bot, ["pytest"]))
    await asyncio.wait_for(job, 1)
    scheduler.run_race.assert_awaited_once()
    scheduler.worktrees.create.assert_not_awaited()
    message = bot.application.bot.send_message.call_args.kwargs["text"]
    assert "race-r1" in message and "实现更简单" in message and "已快进合入 dev" in message


async def test_race_failure_reports_preserved_candidates(bot, scheduler):
    bot.send_milestone = AsyncMock()
    scheduler.run_race = AsyncMock(side_effect=RuntimeError("dev 已改变"))
    await process_request(QueuedTask("race", "requirements", 101, race=True), scheduler, bot, ["pytest"])
    text = bot.send_milestone.call_args.args[0]
    assert "dev 已改变" in text and "保留" in text


def candidate_pair(remote_config):
    return tuple(RaceCandidate(TaskResult(
        f"race-r{i}", Worktree(f"race-r{i}", remote_config.worktree_base_path / f"race-r{i}", f"ai/race-r{i}", "base"),
        f"commit-{i}", ProcessResult(0), ReviewResult(True, "red-team passed")), f"diff-{i}") for i in (1, 2))


@pytest.mark.parametrize("verdict", [
    {"task_id": "race-r2", "reason": "更安全"},
    {"task_id": "foreign", "reason": "invalid"},
    {"task_id": "race-r1", "reason": ""},
    {"task_id": 1, "reason": "invalid"},
    [],
])
async def test_race_judge_single_gateway_request_and_json_validation(scheduler, remote_config, monkeypatch, verdict):
    import json
    from orchestrator import main
    from orchestrator.main import judge_race
    client = Mock()
    client.post = AsyncMock(return_value=httpx.Response(200,
        request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        json={"choices": [{"message": {"content": json.dumps(verdict)}}]}))
    context = AsyncMock()
    context.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", Mock(return_value=context))
    if isinstance(verdict, dict) and verdict.get("task_id") == "race-r2":
        assert await judge_race(scheduler, candidate_pair(remote_config)) == ("race-r2", "更安全")
    else:
        with pytest.raises(ValueError):
            await judge_race(scheduler, candidate_pair(remote_config))
    client.post.assert_awaited_once()
    args = client.post.call_args
    assert args.args[0] == "http://127.0.0.1:4000/v1/chat/completions"
    assert args.kwargs["headers"]["Authorization"] == f"Bearer {remote_config.litellm_api_key.get_secret_value()}"
    body = args.kwargs["json"]
    assert body["model"] == "astra-b" and body["response_format"]["type"] == "json_schema"
    assert all(f"diff-{i}" in body["messages"][1]["content"] for i in (1, 2))
    assert scheduler.channels["astra-a"].last_dispatch is None
    assert scheduler.channels["sol"].last_dispatch is None


async def test_race_judge_429_never_retries(scheduler, remote_config, monkeypatch):
    from orchestrator import main
    client = Mock()
    client.post = AsyncMock(return_value=httpx.Response(429, request=httpx.Request("POST", "http://localhost")))
    context = AsyncMock()
    context.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", Mock(return_value=context))
    with pytest.raises(httpx.HTTPStatusError):
        await main.judge_race(scheduler, candidate_pair(remote_config))
    client.post.assert_awaited_once()
    assert scheduler.channels["astra-b"].limit == 1
