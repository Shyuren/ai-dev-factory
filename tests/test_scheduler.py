"""调度契约测试：可控时钟、mock 上游、真实临时 Git 和本地子进程。"""

import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from orchestrator.config import Settings
from orchestrator.scheduler import (
    CircuitOpen, CommandError, ProcessResult, ProcessRunner, RateLimitError,
    RateLimitExhausted, ReviewRejected, ReviewResult, Scheduler, Worktree,
    WorktreeManager, TaskResult,
)


class Clock:
    def __init__(self):
        self.now = 0.0
        self.delays = []

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        self.delays.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


async def settle():
    for _ in range(20):
        await asyncio.sleep(0)


def git(repo, *args):
    return subprocess.run(("git", *args), cwd=repo, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path):
    path = tmp_path / "repo"
    path.mkdir()
    git(path, "init", "--initial-branch=dev")
    git(path, "config", "user.name", "Scheduler Test")
    git(path, "config", "user.email", "scheduler@example.invalid")
    (path / "app.py").write_text("VALUE = 1\n")
    (path / ".gitignore").write_text("__pycache__/\n.pytest_cache/\n")
    git(path, "add", ".")
    git(path, "commit", "-m", "baseline")
    return path


@pytest.fixture
def config(repo, tmp_path, monkeypatch):
    names = {name.upper() for name in Settings.model_fields}
    for name in list(os.environ):
        if name.upper() in names:
            monkeypatch.delenv(name)
    return Settings(
        _env_file=None, telegram_bot_token="telegram-secret", astra_a_key="a-secret",
        astra_b_key="b-secret", sol_key="sol-secret", target_repo_path=repo,
        inbox_file_path=tmp_path / "state" / "INBOX.md",
        worktree_base_path=tmp_path / "worktrees", litellm_api_key="sk-test-scheduler-proxy",
    )


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def scheduler(config, clock):
    return Scheduler(config, clock=clock, sleep=clock.sleep, jitter=lambda a, b: 0,
                     red_team_hook=AsyncMock(return_value=ReviewResult(True, "review passed")))


@pytest.mark.parametrize("channel, limit", [("astra-a", 1), ("astra-b", 2), ("sol", 3)])
async def test_channel_concurrency_and_pacing(scheduler, clock, channel, limit):
    active = peak = 0
    starts = []
    full, release = asyncio.Event(), asyncio.Event()

    async def operation():
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        starts.append(clock())
        if active == limit:
            full.set()
        try:
            await release.wait()
        finally:
            active -= 1
        return "ok"

    jobs = [asyncio.create_task(scheduler.dispatch(channel, operation)) for _ in range(limit + 3)]
    await asyncio.wait_for(full.wait(), 1)
    await settle()
    assert len(starts) == limit
    release.set()
    assert await asyncio.gather(*jobs) == ["ok"] * (limit + 3)
    assert peak == limit
    assert all(b - a >= 5 for a, b in zip(starts, starts[1:]))
    assert isinstance(scheduler.semaphores[channel], asyncio.Semaphore)


async def test_channels_are_independent(scheduler):
    release, started = asyncio.Event(), asyncio.Event()

    async def blocked():
        started.set()
        await release.wait()

    first = asyncio.create_task(scheduler.dispatch("astra-a", blocked))
    await started.wait()
    assert await scheduler.dispatch("sol", AsyncMock(return_value="independent")) == "independent"
    release.set()
    await first


@pytest.mark.parametrize("kind", ["stdout", "stderr", "exception", "http_response", "http_exception"])
async def test_429_backoff_jitter_and_same_route(config, clock, kind):
    jitter = Mock(return_value=1.0)
    scheduler = Scheduler(config, clock=clock, sleep=clock.sleep, jitter=jitter)
    response = httpx.Response(429, request=httpx.Request("POST", "http://localhost/v1"))
    limited = {
        "stdout": ProcessResult(0, "HTTP 429"),
        "stderr": ProcessResult(1, stderr="RateLimitError"),
        "exception": RateLimitError("busy"),
        "http_response": response,
        "http_exception": httpx.HTTPStatusError("busy", request=response.request, response=response),
    }[kind]
    operation = AsyncMock(side_effect=[limited, limited, limited, "success"])
    assert await scheduler.dispatch("astra-b", operation) == "success"
    assert operation.await_count == 4
    assert clock.delays == [11, 31, 91]
    assert [call.args for call in jitter.call_args_list] == [(0, 1.0), (0, 3.0), (0, 9.0)]
    assert scheduler.channels["astra-b"].limit == 1
    assert scheduler.channels["sol"].last_dispatch is None


async def test_retry_exhaustion_has_four_attempts_and_no_sol_fallback(scheduler, clock):
    operation = AsyncMock(return_value=ProcessResult(1, stderr="429"))
    with pytest.raises(RateLimitExhausted):
        await scheduler.dispatch("astra-b", operation)
    assert operation.await_count == 4
    assert clock.delays == [10, 30, 90]
    assert scheduler.channels["astra-b"].active == 0
    assert scheduler.channels["sol"].last_dispatch is None


async def test_non_rate_error_not_retried_and_no_numeric_substring_match(scheduler):
    operation = AsyncMock(side_effect=ValueError("ordinary failure"))
    with pytest.raises(ValueError):
        await scheduler.dispatch("astra-a", operation)
    assert operation.await_count == 1
    result = ProcessResult(0, "processed 14290 tokens")
    assert await scheduler.dispatch("astra-a", AsyncMock(return_value=result)) == result


async def test_astra_b_downgrade_waits_for_inflight_and_recovers(scheduler, clock):
    first_started, second_started = asyncio.Event(), asyncio.Event()
    rate_limit, finish_second, finish_new = asyncio.Event(), asyncio.Event(), asyncio.Event()
    newly_started = asyncio.Event()
    calls = 0

    async def first():
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await rate_limit.wait()
            return ProcessResult(1, stderr="429")
        newly_started.set()
        await finish_new.wait()
        return ProcessResult(0)

    async def second():
        second_started.set()
        await finish_second.wait()
        return ProcessResult(0)

    a = asyncio.create_task(scheduler.dispatch("astra-b", first))
    await first_started.wait()
    b = asyncio.create_task(scheduler.dispatch("astra-b", second))
    await second_started.wait()
    rate_limit.set()
    await settle()
    gate = scheduler.channels["astra-b"]
    assert gate.limit == 1
    assert gate.active == 1
    assert not newly_started.is_set()
    finish_second.set()
    await asyncio.wait_for(newly_started.wait(), 1)
    c_operation = AsyncMock(return_value=ProcessResult(0))
    c = asyncio.create_task(scheduler.dispatch("astra-b", c_operation))
    await settle()
    c_operation.assert_not_awaited()
    # 恢复窗口从最后一次错误计算，成功不能提前恢复。
    clock.now = gate.last_error + 599
    assert gate.limit == 1
    clock.now += 1
    assert gate.limit == 2
    async with gate.condition:
        gate.condition.notify_all()
    await asyncio.wait_for(c, 1)
    assert not a.done()  # 恢复后已有任务尚未结束，也能允许第二个任务。
    finish_new.set()
    await asyncio.gather(a, b)


async def test_any_channel_error_restarts_degraded_recovery_window(scheduler, clock):
    await scheduler.dispatch("astra-b", AsyncMock(side_effect=[RateLimitError(), "ok"]))
    clock.now = 500
    with pytest.raises(RuntimeError):
        await scheduler.dispatch("astra-b", AsyncMock(side_effect=RuntimeError("failed")))
    clock.now = 1099
    assert scheduler.channels["astra-b"].limit == 1
    clock.now = 1100
    assert scheduler.channels["astra-b"].limit == 2


@pytest.mark.parametrize("channel", ["astra-a", "sol"])
async def test_other_channels_are_not_downgraded(scheduler, channel):
    await scheduler.dispatch(channel, AsyncMock(side_effect=[RateLimitError(), "ok"]))
    assert scheduler.channels[channel].limit == scheduler.channels[channel].configured_limit
    assert scheduler.channels["astra-b"].limit == 2


async def test_configured_limits_and_local_test_lock(config, clock, tmp_path):
    config = config.model_copy(update={"astra_a_concurrency": 2, "astra_b_concurrency": 4,
                                       "sol_concurrency": 5, "local_test_concurrency": 2})
    scheduler = Scheduler(config, clock=clock, sleep=clock.sleep)
    assert [gate.limit for gate in scheduler.channels.values()] == [2, 4, 5]
    active = peak = 0
    full, release = asyncio.Event(), asyncio.Event()

    async def run(*args, **kwargs):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 2:
            full.set()
        await release.wait()
        active -= 1
        return ProcessResult(0)

    scheduler.runner.run = AsyncMock(side_effect=run)
    jobs = [asyncio.create_task(scheduler.run_tests(str(i), tmp_path, ["pytest"])) for i in range(5)]
    await asyncio.wait_for(full.wait(), 1)
    await settle()
    assert scheduler.runner.run.await_count == 2
    release.set()
    await asyncio.gather(*jobs)
    assert peak == 2


async def test_cancellation_during_pacing_releases_semaphore(config):
    waiting = asyncio.Event()

    async def sleep(_):
        waiting.set()
        await asyncio.Event().wait()

    scheduler = Scheduler(config, clock=lambda: 0, sleep=sleep)
    await scheduler.dispatch("astra-a", AsyncMock(return_value=1))
    queued = asyncio.create_task(scheduler.run_cli("queued", "astra-a", "task", config.target_repo_path))
    await waiting.wait()
    await scheduler.stop("queued")
    assert queued.cancelled()
    assert scheduler.channels["astra-a"].active == 0
    assert not scheduler.semaphores["astra-a"].locked()
    assert not scheduler._jobs


async def test_stop_during_backoff_prevents_retry(config):
    backing_off = asyncio.Event()

    async def sleep(_):
        backing_off.set()
        await asyncio.Event().wait()

    scheduler = Scheduler(config, sleep=sleep)
    scheduler._cli = AsyncMock(return_value=ProcessResult(1, stderr="429"))
    job = asyncio.create_task(scheduler.run_cli("stop", "astra-b", "task", config.target_repo_path))
    await backing_off.wait()
    await scheduler.stop("stop")
    assert job.cancelled()
    assert scheduler._cli.await_count == 1
    assert scheduler.channels["astra-b"].active == 0


async def test_worktree_creation_uses_dev_and_cleanup_preserves_branch(repo, tmp_path):
    baseline = git(repo, "rev-parse", "dev")
    git(repo, "checkout", "-b", "other")
    (repo / "other.txt").write_text("not on dev")
    git(repo, "add", ".")
    git(repo, "commit", "-m", "other branch")
    manager = WorktreeManager(repo, tmp_path / "worktrees")
    wt = await manager.create("task-1")
    assert wt.base_commit == baseline
    assert git(wt.path, "branch", "--show-current") == "ai/task-1"
    assert not (wt.path / "other.txt").exists()
    await manager.cleanup(wt)
    assert not wt.path.exists()
    assert git(repo, "rev-parse", "ai/task-1") == baseline
    assert str(wt.path) not in git(repo, "worktree", "list")


@pytest.mark.parametrize("task_id", ["../escape", "/tmp/escape", "-option", "with space", "a/b", "a" * 65])
async def test_worktree_rejects_unsafe_names(repo, tmp_path, task_id):
    manager = WorktreeManager(repo, tmp_path / "worktrees")
    with pytest.raises(ValueError):
        await manager.create(task_id)


async def test_worktree_refuses_duplicate_foreign_and_dirty_cleanup(repo, tmp_path):
    manager = WorktreeManager(repo, tmp_path / "worktrees")
    wt = await manager.create("task")
    with pytest.raises(FileExistsError):
        await manager.create("task")
    foreign = Worktree("foreign", repo, "dev", wt.base_commit)
    with pytest.raises(ValueError):
        await manager.cleanup(foreign)
    (wt.path / "app.py").write_text("uncommitted")
    with pytest.raises(CommandError):
        await manager.cleanup(wt)
    assert (wt.path / "app.py").read_text() == "uncommitted"
    assert (repo / "app.py").read_text() == "VALUE = 1\n"


async def test_worktree_missing_dev_is_explicit_error(repo, tmp_path):
    git(repo, "branch", "-m", "main")
    manager = WorktreeManager(repo, tmp_path / "worktrees")
    with pytest.raises(CommandError):
        await manager.create("task")
    assert not (tmp_path / "worktrees" / "task").exists()


@pytest.mark.parametrize("channel", ["astra-a", "astra-b", "sol"])
@pytest.mark.parametrize("wire_api", ["chat", "responses"])
async def test_cli_explicit_gateway_route_and_env(scheduler, monkeypatch, channel, wire_api):
    scheduler.config.codex_wire_api = wire_api
    key = scheduler.config.litellm_api_key.get_secret_value()
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "do-not-leak")
    for name in ("ASTRA_A_KEY", "ASTRA_B_KEY", "SOL_KEY"):
        value = getattr(scheduler.config, name.lower()).get_secret_value()
        monkeypatch.setenv(name, value)
        monkeypatch.setenv(name.lower(), value)
    monkeypatch.setenv("OPENAI_API_KEY", "old-upstream-key")
    monkeypatch.setenv("LITELLM_API_KEY", "stale-proxy-key")
    monkeypatch.setenv("SAFE_MARKER", "keep-this")
    scheduler.runner.run = AsyncMock(return_value=ProcessResult(0))
    await scheduler.run_cli("task", channel, "prompt", scheduler.config.target_repo_path)
    args, kwargs = scheduler.runner.run.call_args
    command = args[1]
    assert command[:2] == ("codex", "exec")
    assert command[command.index("--model") + 1] == channel
    assert 'model_provider="factory"' in command
    assert f'model_providers.factory.wire_api="{wire_api}"' in command
    assert command[-2:] == ("--", "prompt")
    assert kwargs["env"]["OPENAI_API_KEY"] == key
    assert kwargs["env"]["OPENAI_BASE_URL"] == str(scheduler.config.litellm_base_url)
    assert "TELEGRAM_BOT_TOKEN" not in kwargs["env"]
    assert kwargs["env"]["SAFE_MARKER"] == "keep-this"
    assert "LITELLM_API_KEY" not in kwargs["env"]
    for name in ("ASTRA_A_KEY", "ASTRA_B_KEY", "SOL_KEY"):
        assert name not in kwargs["env"] and name.lower() not in kwargs["env"]
        value = getattr(scheduler.config, name.lower()).get_secret_value()
        assert value not in "\n".join(kwargs["env"].values())
    assert "old-upstream-key" not in kwargs["env"].values()
    assert key not in " ".join(command)


async def test_three_failures_rollback_staged_and_unstaged_and_alert(scheduler):
    wt = await scheduler.worktrees.create("fail")
    callback = AsyncMock()
    scheduler.alert_callback = callback

    async def implementation(*args, **kwargs):
        (wt.path / "app.py").write_text("VALUE = 999\n")
        git(wt.path, "add", "app.py")
        (wt.path / "app.py").write_text("VALUE = 1000\n")
        (wt.path / "evidence.txt").write_text("preserve untracked work")
        return ProcessResult(0)

    scheduler._cli = AsyncMock(side_effect=implementation)
    command = [sys.executable, "-c", "import sys; print('broken assertion', file=sys.stderr); sys.exit(1)"]
    with pytest.raises(CircuitOpen):
        await scheduler.run_task(wt, "implement", command)
    assert scheduler._cli.await_count == 3
    assert scheduler.failures["fail"] == 3
    assert "fail" in scheduler.halted
    assert (wt.path / "app.py").read_text() == "VALUE = 1\n"
    assert git(wt.path, "diff", "HEAD") == ""
    assert git(wt.path, "rev-parse", "HEAD") == wt.base_commit
    assert (wt.path / "evidence.txt").exists()
    assert (scheduler.config.target_repo_path / "app.py").read_text() == "VALUE = 1\n"
    callback.assert_awaited_once()
    alert = callback.call_args.args[0]
    assert alert.task_id == "fail" and alert.failures == 3
    assert "broken assertion" in alert.summary
    assert "VALUE = 1000" in (alert.evidence_path / "changes.patch").read_text()
    assert "broken assertion" in (alert.evidence_path / "tests.log").read_text()
    scheduler.red_team_hook.assert_not_awaited()
    with pytest.raises(CircuitOpen):
        await scheduler.run_task(wt, "retry", command)
    assert scheduler._cli.await_count == 3


async def test_success_resets_failures_commits_then_runs_sol_hook(scheduler):
    wt = await scheduler.worktrees.create("success")
    calls = 0

    async def implement(*args, **kwargs):
        nonlocal calls
        calls += 1
        (wt.path / "app.py").write_text(f"VALUE = {calls}\n")
        return ProcessResult(0)

    async def review(result):
        assert result.commit != wt.base_commit
        assert git(wt.path, "rev-parse", "HEAD") == result.commit
        assert scheduler.channels["sol"].active == 1
        assert not scheduler.test_lock.locked()
        return ReviewResult(True, "independent review passed")

    scheduler._cli = AsyncMock(side_effect=implement)
    scheduler.red_team_hook = AsyncMock(side_effect=review)
    result = await scheduler.run_task(wt, "implement", [sys.executable, "-B", "-c", "from app import VALUE; assert VALUE == 2"])
    assert calls == 2
    assert scheduler.failures["success"] == 0
    assert result.review.approved
    scheduler.red_team_hook.assert_awaited_once()
    assert git(wt.path, "status", "--porcelain") == ""
    assert git(scheduler.config.target_repo_path, "rev-parse", "dev") == wt.base_commit


async def test_red_team_rejection_blocks_delivery(scheduler):
    wt = await scheduler.worktrees.create("reject")
    scheduler._cli = AsyncMock(return_value=ProcessResult(0))
    scheduler.red_team_hook = AsyncMock(return_value=ReviewResult(False, "security issue"))
    with pytest.raises(ReviewRejected, match="security issue"):
        await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])
    assert wt.path.exists()


async def test_default_red_team_requires_structured_approval(scheduler):
    wt = await scheduler.worktrees.create("review")
    scheduler.red_team_hook = None

    async def cli(task_id, channel, prompt, cwd, **kwargs):
        if channel == "sol":
            assert kwargs["review"] is True
            extra = kwargs["extra"]
            Path(extra[extra.index("--output-last-message") + 1]).write_text(
                json.dumps({"approved": True, "summary": "passed"}))
        return ProcessResult(0)

    scheduler._cli = AsyncMock(side_effect=cli)
    result = await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])
    assert result.review == ReviewResult(True, "passed")
    assert [call.args[1] for call in scheduler._cli.call_args_list] == ["astra-b", "sol"]


async def test_dirty_worktree_and_sol_core_task_rejected(scheduler):
    wt = await scheduler.worktrees.create("dirty")
    scheduler._cli = AsyncMock()
    with pytest.raises(ValueError):
        await scheduler.run_task(wt, "implement", ["pytest"], channel="sol")
    (wt.path / "app.py").write_text("user work")
    with pytest.raises(RuntimeError, match="干净"):
        await scheduler.run_task(wt, "implement", ["pytest"])
    scheduler._cli.assert_not_awaited()
    assert (wt.path / "app.py").read_text() == "user work"


@pytest.mark.parametrize("explicit_channels", [None, ("astra-a", "astra-b")])
async def test_race_compares_tested_diffs_and_merges_selected_candidate(scheduler, explicit_channels):
    both_started = asyncio.Event()
    started = set()

    async def implement(task_id, channel, prompt, cwd, **kwargs):
        assert "[RACE]" in prompt
        assert channel in ("astra-a", "astra-b")
        started.add(task_id)
        if len(started) == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), 2)
        (cwd / "app.py").write_text(f"VALUE = {2 if task_id.endswith('r1') else 3}\n")
        return ProcessResult(0)

    async def select(candidates):
        assert len(candidates) == 2
        assert all(candidate.result.tests.returncode == 0 and candidate.result.review.approved for candidate in candidates)
        assert all("app.py" in candidate.diff for candidate in candidates)
        assert "+VALUE = 3" in candidates[1].diff
        return candidates[1].result.task_id

    scheduler._cli = AsyncMock(side_effect=implement)
    options = {} if explicit_channels is None else {"channels": explicit_channels}
    result = await scheduler.run_race("race", "implement", [sys.executable, "-c", "from app import VALUE; assert VALUE >= 2"], select, **options)
    routes = {call.args[0]: call.args[1] for call in scheduler._cli.call_args_list}
    assert (routes["race-r1"], routes["race-r2"]) == (explicit_channels or ("astra-b", "astra-b"))
    if explicit_channels is None:
        assert scheduler.channels["astra-a"].last_dispatch is None
    assert result.task_id == "race-r2"
    repo = scheduler.config.target_repo_path
    assert git(repo, "rev-parse", "dev") == result.commit
    assert (repo / "app.py").read_text() == "VALUE = 3\n"
    assert not result.worktree.path.exists()
    assert scheduler.red_team_hook.await_count == 2
    assert not scheduler._race_children


async def test_race_excludes_failed_candidate_and_preserves_failure(scheduler):
    async def implement(task_id, channel, prompt, cwd, **kwargs):
        (cwd / "app.py").write_text(f"VALUE = {2 if task_id.endswith('r1') else 0}\n")
        return ProcessResult(0)

    async def select(candidates):
        assert len(candidates) == 1
        assert candidates[0].result.task_id == "partial-r1"
        return candidates[0].result.task_id

    scheduler._cli = AsyncMock(side_effect=implement)
    result = await scheduler.run_race("partial", "implement", [sys.executable, "-c", "from app import VALUE; assert VALUE == 2"], select)
    assert result.task_id == "partial-r1"
    assert (scheduler.worktrees.base_path / "partial-r2").exists()
    assert "partial-r2" in scheduler.halted


async def test_race_invalid_selection_does_not_merge(scheduler):
    scheduler._cli = AsyncMock(return_value=ProcessResult(0))
    before = await scheduler.worktrees.dev_commit()
    with pytest.raises(ValueError, match="候选 ID"):
        await scheduler.run_race("invalid", "implement", [sys.executable, "-c", "pass"], AsyncMock(return_value="sol"))
    assert await scheduler.worktrees.dev_commit() == before


async def test_merge_refuses_changed_dev(scheduler):
    wt = await scheduler.worktrees.create("merge")
    repo = scheduler.config.target_repo_path
    (repo / "new.txt").write_text("concurrent work")
    git(repo, "add", ".")
    git(repo, "commit", "-m", "new dev baseline")
    with pytest.raises(RuntimeError, match="dev 已改变"):
        await scheduler.worktrees.merge(wt, wt.base_commit)
    assert (repo / "new.txt").read_text() == "concurrent work"


async def test_process_runner_executes_without_shell_and_captures_output(tmp_path):
    runner = ProcessRunner()
    result = await runner.run("echo", [sys.executable, "-c", "import sys; print(sys.argv[1]); print('err', file=sys.stderr)", "$(touch hacked)"], cwd=tmp_path)
    assert result.returncode == 0
    assert result.stdout.strip() == "$(touch hacked)"
    assert result.stderr.strip() == "err"
    assert not (tmp_path / "hacked").exists()
    assert not runner.processes


@pytest.mark.skipif(os.name != "posix", reason="POSIX process-group termination")
async def test_process_runner_stop_escalates_to_kill(tmp_path):
    runner = ProcessRunner(terminate_timeout=0.05)
    ready = tmp_path / "ready"
    job = asyncio.create_task(runner.run("stubborn", [sys.executable, "-c",
        "import signal,time,pathlib; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "pathlib.Path('ready').touch(); time.sleep(30)"], cwd=tmp_path))
    for _ in range(200):
        if ready.exists():
            break
        await asyncio.sleep(0.01)
    assert ready.exists()
    await asyncio.wait_for(runner.stop("stubborn"), 2)
    result = await asyncio.wait_for(job, 2)
    assert result.returncode == -signal.SIGKILL
    assert not runner.processes


async def test_cancelling_live_process_reaps_it(tmp_path):
    runner = ProcessRunner(terminate_timeout=0.1)
    job = asyncio.create_task(runner.run("cancel", [sys.executable, "-c", "import time; time.sleep(30)"], cwd=tmp_path))
    for _ in range(200):
        if runner.processes:
            break
        await asyncio.sleep(0.01)
    process = next(iter(runner.processes["cancel"]))
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(job, 2)
    assert process.returncode is not None
    assert not runner.processes


async def test_cancellation_while_subprocess_is_spawning_reaps_process(tmp_path, monkeypatch):
    runner = ProcessRunner()
    spawned, release = asyncio.Event(), asyncio.Event()
    process = Mock()
    process.communicate = AsyncMock(return_value=(b"", b""))
    process.wait = AsyncMock(return_value=-15)
    process.returncode = -15

    async def spawn(*args, **kwargs):
        spawned.set()
        await release.wait()
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    terminate = AsyncMock()
    monkeypatch.setattr(runner, "_terminate", terminate)
    job = asyncio.create_task(runner.run("spawning", ["example-cli"], cwd=tmp_path))
    await spawned.wait()
    job.cancel()
    await settle()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(job, 1)
    terminate.assert_awaited_once_with(process)
    process.communicate.assert_awaited_once()
    assert not runner.processes


async def test_stop_race_cancels_both_running_candidates(scheduler):
    started, both_started = set(), asyncio.Event()

    async def implement(task_id, channel, prompt, cwd, **kwargs):
        started.add(task_id)
        if len(started) == 2:
            both_started.set()
        return await scheduler.runner.run(task_id, [sys.executable, "-c", "import time; time.sleep(30)"], cwd=cwd)

    scheduler._cli = AsyncMock(side_effect=implement)
    select = AsyncMock()
    job = asyncio.create_task(scheduler.run_race("stoprace", "implement", ["pytest"], select))
    await asyncio.wait_for(both_started.wait(), 3)
    await scheduler.stop("stoprace")
    assert job.cancelled()
    assert not scheduler.runner.processes
    assert not scheduler._jobs
    assert not scheduler._race_children
    assert all(gate.active == 0 for gate in scheduler.channels.values())
    select.assert_not_awaited()


async def test_stop_queued_local_test_does_not_launch_process(scheduler):
    scheduler.runner.run = AsyncMock(return_value=ProcessResult(0))
    for _ in range(scheduler.config.local_test_concurrency):
        await scheduler.test_lock.acquire()
    try:
        job = asyncio.create_task(scheduler.run_tests("queued-test", scheduler.config.target_repo_path, ["pytest"]))
        await settle()
        await scheduler.stop("queued-test")
        assert job.cancelled()
        scheduler.runner.run.assert_not_awaited()
    finally:
        for _ in range(scheduler.config.local_test_concurrency):
            scheduler.test_lock.release()


async def test_downshift_applies_to_request_already_waiting_for_pacing(config, clock):
    pacing, release_pacing = asyncio.Event(), asyncio.Event()
    first_started, release_first = asyncio.Event(), asyncio.Event()

    async def sleep(seconds):
        pacing.set()
        await release_pacing.wait()
        await clock.sleep(seconds)

    scheduler = Scheduler(config, clock=clock, sleep=sleep)

    async def first():
        first_started.set()
        await release_first.wait()
        return "first"

    first_job = asyncio.create_task(scheduler.dispatch("astra-b", first))
    await first_started.wait()
    second_operation = AsyncMock(return_value="second")
    second_job = asyncio.create_task(scheduler.dispatch("astra-b", second_operation))
    await pacing.wait()
    await scheduler.channels["astra-b"].error(degrade=True)
    release_pacing.set()
    await settle()
    second_operation.assert_not_awaited()
    release_first.set()
    assert await asyncio.gather(first_job, second_job) == ["first", "second"]


async def test_red_team_429_retries_sol_without_reimplementing(scheduler):
    wt = await scheduler.worktrees.create("review-retry")
    scheduler._cli = AsyncMock(return_value=ProcessResult(0))
    scheduler.red_team_hook = AsyncMock(side_effect=[RateLimitError(), ReviewResult(True, "passed")])
    result = await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])
    assert result.review.approved
    assert scheduler._cli.await_count == 1
    assert scheduler.red_team_hook.await_count == 2


@pytest.mark.parametrize("data", [{"approved": "true", "summary": "bad"}, {"summary": "missing"}])
async def test_default_red_team_rejects_malformed_approval(scheduler, data):
    wt = await scheduler.worktrees.create("malformed")
    scheduler.red_team_hook = None

    async def cli(task_id, channel, prompt, cwd, **kwargs):
        if channel == "sol":
            extra = kwargs["extra"]
            Path(extra[extra.index("--output-last-message") + 1]).write_text(json.dumps(data))
        return ProcessResult(0)

    scheduler._cli = AsyncMock(side_effect=cli)
    with pytest.raises(ValueError):
        await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])


async def test_cli_failure_does_not_count_as_test_failure(scheduler):
    wt = await scheduler.worktrees.create("cli-fail")
    scheduler._cli = AsyncMock(return_value=ProcessResult(1, stderr="CLI failure"))
    scheduler.run_tests = AsyncMock()
    with pytest.raises(CommandError):
        await scheduler.run_task(wt, "implement", ["pytest"])
    scheduler.run_tests.assert_not_awaited()
    assert scheduler.failures.get(wt.task_id, 0) == 0


async def test_same_task_cannot_execute_concurrently(scheduler):
    wt = await scheduler.worktrees.create("duplicate")
    started = asyncio.Event()

    async def cli(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    scheduler._cli = AsyncMock(side_effect=cli)
    job = asyncio.create_task(scheduler.run_task(wt, "implement", ["pytest"]))
    await started.wait()
    with pytest.raises(RuntimeError, match="已在执行"):
        await scheduler.run_task(wt, "duplicate", ["pytest"])
    await scheduler.stop(wt.task_id)
    assert job.cancelled()


async def test_head_changed_by_cli_preserves_scene_without_rollback(scheduler):
    wt = await scheduler.worktrees.create("head-change")

    async def cli(*args, **kwargs):
        (wt.path / "app.py").write_text("VALUE = 9\n")
        git(wt.path, "add", ".")
        git(wt.path, "commit", "-m", "unexpected CLI commit")
        return ProcessResult(0)

    scheduler._cli = AsyncMock(side_effect=cli)
    with pytest.raises(RuntimeError, match="改变了 HEAD"):
        await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])
    assert git(wt.path, "rev-parse", "HEAD") != wt.base_commit
    assert (wt.path / "app.py").read_text() == "VALUE = 9\n"


async def test_race_all_failed_never_selects_or_merges(scheduler):
    scheduler._cli = AsyncMock(return_value=ProcessResult(1, stderr="unavailable"))
    select = AsyncMock()
    before = await scheduler.worktrees.dev_commit()
    with pytest.raises(RuntimeError, match="所有候选均失败"):
        await scheduler.run_race("all-fail", "implement", ["pytest"], select)
    select.assert_not_awaited()
    assert await scheduler.worktrees.dev_commit() == before
    assert (scheduler.worktrees.base_path / "all-fail-r1").exists()
    assert (scheduler.worktrees.base_path / "all-fail-r2").exists()


@pytest.mark.parametrize("dirty", [True, False])
async def test_merge_refuses_dirty_repo_or_non_dev_branch(scheduler, dirty):
    wt = await scheduler.worktrees.create("protected")
    repo = scheduler.config.target_repo_path
    if dirty:
        (repo / "app.py").write_text("user changes")
    else:
        git(repo, "checkout", "-b", "feature")
    with pytest.raises(RuntimeError, match="检出 dev 且工作区干净"):
        await scheduler.worktrees.merge(wt, wt.base_commit)
    if dirty:
        assert (repo / "app.py").read_text() == "user changes"


async def test_red_team_modification_cannot_be_delivered(scheduler):
    wt = await scheduler.worktrees.create("review-modifies")
    scheduler._cli = AsyncMock(return_value=ProcessResult(0))

    async def review(result):
        (result.worktree.path / "app.py").write_text("untested change")
        return ReviewResult(True, "claimed approval")

    scheduler.red_team_hook = review
    with pytest.raises(RuntimeError, match="红队审查改变"):
        await scheduler.run_task(wt, "implement", [sys.executable, "-c", "pass"])
    assert (wt.path / "app.py").read_text() == "untested change"


@pytest.mark.parametrize("mode", ["remote_wait", "rate_limit_backoff"])
async def test_review_does_not_block_local_tests(config, clock, mode):
    # 单测试名额可捕获红队错误持锁，避免默认双并发掩盖回归。
    config = config.model_copy(update={"local_test_concurrency": 1})
    blocked, release = asyncio.Event(), asyncio.Event()
    attempts = 0

    async def sleep(delay):
        blocked.set()
        await release.wait()
        await clock.sleep(delay)

    scheduler = Scheduler(config, clock=clock, sleep=sleep, jitter=lambda low, high: 0)

    async def cli(task_id, channel, prompt, cwd, **kwargs):
        nonlocal attempts
        attempts += 1
        assert channel == "sol"
        if mode == "rate_limit_backoff" and attempts == 1:
            return ProcessResult(1, stderr="RateLimitError: 429")
        if mode == "remote_wait":
            blocked.set()
            await release.wait()
        extra = kwargs["extra"]
        Path(extra[extra.index("--output-last-message") + 1]).write_text(
            json.dumps({"approved": True, "summary": "review passed"})
        )
        return ProcessResult(0)

    scheduler._cli = AsyncMock(side_effect=cli)
    scheduler.runner.run = AsyncMock(return_value=ProcessResult(0, "tests passed"))
    wt = Worktree("review-task", config.target_repo_path, "ai/review-task", "base")
    task = asyncio.create_task(scheduler._review(TaskResult(wt.task_id, wt, "commit", ProcessResult(0))))
    try:
        await asyncio.wait_for(blocked.wait(), 1)
        assert not task.done()
        assert not scheduler.test_lock.locked()
        tests = await asyncio.wait_for(
            scheduler.run_tests("another-branch", config.target_repo_path, ["pytest"]), 1
        )
        assert tests.stdout == "tests passed"
        scheduler.runner.run.assert_awaited_once()
        assert not task.done()  # 远程等待/退避尚未结束，本地测试已经完成。
        release.set()
        assert (await asyncio.wait_for(task, 1)).approved
        assert attempts == (2 if mode == "rate_limit_backoff" else 1)
        if mode == "rate_limit_backoff":
            assert clock.delays == [10]
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_review_runs_even_when_all_local_test_slots_are_occupied(scheduler):
    wt = Worktree("review", scheduler.config.target_repo_path, "ai/review", "base")
    for _ in range(scheduler.config.local_test_concurrency):
        await scheduler.test_lock.acquire()
    try:
        assert scheduler.test_lock.locked()
        result = await asyncio.wait_for(
            scheduler._review(TaskResult(wt.task_id, wt, "commit", ProcessResult(0))), 1
        )
        assert result.approved
        assert scheduler.test_lock.locked()  # 红队没有获取或释放本地名额。
    finally:
        for _ in range(scheduler.config.local_test_concurrency):
            scheduler.test_lock.release()


@pytest.mark.parametrize("failure", ["429", "500", "http500", "timeout", "connection", "cli_timeout", "cli500"])
async def test_astra_a_three_attempts_persistent_cooldown_and_recovery(config, clock, failure):
    from orchestrator.astra_policy import AstraAUnavailable
    request = httpx.Request("POST", "https://astra.example/v1/chat/completions")
    response = httpx.Response(503, request=request)
    failures = {
        "429": ProcessResult(1, stderr="RateLimitError: 429"),
        "500": response,
        "http500": httpx.HTTPStatusError("busy", request=request, response=response),
        "timeout": httpx.ReadTimeout("timed out"),
        "connection": httpx.ConnectError("connection refused"),
        "cli_timeout": ProcessResult(1, stderr="TimeoutError"),
        "cli500": ProcessResult(1, stderr="HTTP 502"),
    }
    scheduler = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep, jitter=lambda a, b: b)
    operation = AsyncMock(side_effect=[failures[failure]] * 3)
    with pytest.raises(AstraAUnavailable, match="三次"):
        await scheduler.dispatch("astra-a", operation)
    assert operation.await_count == 3
    assert clock.delays == [22, 66]
    state = json.loads(scheduler.astra_a_policy.path.read_text())
    assert state["cooldown_until"] == clock() + 1800
    assert scheduler.channels["astra-b"].last_dispatch is None
    assert scheduler.channels["sol"].last_dispatch is None
    blocked = AsyncMock(return_value="recovered")
    for instance in (scheduler, Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)):
        with pytest.raises(AstraAUnavailable, match="冷却中"):
            await instance.dispatch("astra-a", blocked)
    blocked.assert_not_awaited()
    clock.now = state["cooldown_until"] - 1
    with pytest.raises(AstraAUnavailable):
        await scheduler.dispatch("astra-a", blocked)
    clock.now += 1
    assert await scheduler.dispatch("astra-a", blocked) == "recovered"
    blocked.assert_awaited_once()


async def test_astra_a_backoff_20_60_success_does_not_trip(config, clock):
    scheduler = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep, jitter=lambda a, b: 0)
    operation = AsyncMock(side_effect=[RateLimitError(), httpx.ConnectError("offline"), "done"])
    assert await scheduler.dispatch("astra-a", operation) == "done"
    assert clock.delays == [20, 60]
    assert not scheduler.astra_a_policy.path.exists()


@pytest.mark.parametrize("status", [400, 404])
async def test_astra_a_permanent_http_error_is_not_retried(config, clock, status):
    request = httpx.Request("POST", "https://astra.example")
    error = httpx.HTTPStatusError("invalid", request=request, response=httpx.Response(status, request=request))
    scheduler = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)
    operation = AsyncMock(side_effect=error)
    with pytest.raises(httpx.HTTPStatusError):
        await scheduler.dispatch("astra-a", operation)
    operation.assert_awaited_once()
    assert not clock.delays and not scheduler.astra_a_policy.path.exists()


async def test_queued_astra_a_cycle_cannot_bypass_cooldown(config, clock):
    from orchestrator.astra_policy import AstraAUnavailable
    backing_off, release = asyncio.Event(), asyncio.Event()

    async def sleep(seconds):
        backing_off.set()
        await release.wait()
        await clock.sleep(seconds)

    first = Scheduler(config, clock=clock, wall_clock=clock, sleep=sleep, jitter=lambda a, b: 0)
    second = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)
    operation = AsyncMock(side_effect=RateLimitError())
    forbidden = AsyncMock()
    a = asyncio.create_task(first.dispatch("astra-a", operation))
    await asyncio.wait_for(backing_off.wait(), 1)
    b = asyncio.create_task(second.dispatch("astra-a", forbidden))
    await settle()
    forbidden.assert_not_awaited()
    release.set()
    results = await asyncio.wait_for(asyncio.gather(a, b, return_exceptions=True), 2)
    assert all(isinstance(result, AstraAUnavailable) for result in results)
    assert operation.await_count == 3
    forbidden.assert_not_awaited()


async def test_cancel_astra_a_retry_releases_shared_lock(config, clock):
    backing_off = asyncio.Event()

    async def sleep(seconds):
        backing_off.set()
        await asyncio.Event().wait()

    first = Scheduler(config, clock=clock, wall_clock=clock, sleep=sleep, jitter=lambda a, b: 0)
    job = asyncio.create_task(first.dispatch("astra-a", AsyncMock(side_effect=RateLimitError())))
    await asyncio.wait_for(backing_off.wait(), 1)
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    second = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)
    assert await asyncio.wait_for(second.dispatch("astra-a", AsyncMock(return_value="ok")), 1) == "ok"
    assert not first.astra_a_policy.path.exists()


async def test_corrupt_cooldown_state_fails_closed(config, clock):
    scheduler = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)
    scheduler.astra_a_policy.directory.mkdir(parents=True)
    scheduler.astra_a_policy.path.write_text('{"cooldown_until": "broken"}')
    operation = AsyncMock()
    with pytest.raises(ValueError):
        await scheduler.dispatch("astra-a", operation)
    operation.assert_not_awaited()


async def test_initialization_and_idle_do_not_probe_astra_a(config, clock):
    runner = Mock()
    runner.run = AsyncMock()
    scheduler = Scheduler(config, runner=runner, clock=clock, wall_clock=clock, sleep=clock.sleep)
    await settle()
    assert scheduler.channels["astra-a"].last_dispatch is None
    assert not scheduler.astra_a_policy.path.exists()
    runner.run.assert_not_awaited()


@pytest.mark.parametrize("dev_changes", [False, True])
async def test_main_auto_merge_in_real_git_or_preserves_diverged_branch(scheduler, dev_changes):
    from orchestrator.main import process_request
    from orchestrator.scheduler import QueuedTask
    bot = Mock()
    bot.send_milestone = AsyncMock()

    async def implement(task_id, channel, prompt, cwd, **kwargs):
        (cwd / "app.py").write_text("VALUE = 42\n")
        return ProcessResult(0)

    async def review(result):
        if dev_changes:
            repo = scheduler.config.target_repo_path
            (repo / "independent.txt").write_text("concurrent change")
            git(repo, "add", "independent.txt")
            git(repo, "commit", "-m", "concurrent dev work")
        return ReviewResult(True, "approved")

    scheduler._cli = AsyncMock(side_effect=implement)
    scheduler.red_team_hook = review
    await process_request(QueuedTask("auto", "implement", 101), scheduler, bot,
                          [sys.executable, "-B", "-c", "from app import VALUE; assert VALUE == 42"])
    repo = scheduler.config.target_repo_path
    text = bot.send_milestone.call_args.args[0].text
    branch_commit = git(repo, "rev-parse", "ai/auto")
    if dev_changes:
        assert "dev 已改变" in text and "保留" in text
        assert (scheduler.config.worktree_base_path / "auto").exists()
        assert git(repo, "rev-parse", "dev") != branch_commit
        assert (repo / "app.py").read_text() == "VALUE = 1\n"
        assert (repo / "independent.txt").exists()
    else:
        assert "已快进合入 dev" in text
        assert git(repo, "rev-parse", "dev") == branch_commit
        assert not (scheduler.config.worktree_base_path / "auto").exists()
        assert (repo / "app.py").read_text() == "VALUE = 42\n"
    assert git(repo, "status", "--porcelain") == ""


@pytest.mark.parametrize("kind", ["http_exception", "http_response", "cli"])
@pytest.mark.parametrize("status", [401, 403])
async def test_astra_a_access_denied_immediately_cools_down(config, clock, kind, status):
    from orchestrator.astra_policy import AstraAUnavailable
    response = httpx.Response(status, request=httpx.Request("POST", "https://astra.example"))
    failure = {
        "http_exception": httpx.HTTPStatusError("denied", request=response.request, response=response),
        "http_response": response,
        "cli": ProcessResult(1, stderr=f"HTTP {status}"),
    }[kind]
    scheduler = Scheduler(config, clock=clock, wall_clock=clock, sleep=clock.sleep)
    operation = AsyncMock(side_effect=[failure])
    with pytest.raises(AstraAUnavailable, match="访问被拒绝"):
        await scheduler.dispatch("astra-a", operation)
    with pytest.raises(AstraAUnavailable, match="冷却中"):
        await scheduler.dispatch("astra-a", operation)
    operation.assert_awaited_once()
    assert not clock.delays


@pytest.mark.parametrize("race", [False, True])
async def test_telegram_inbox_to_real_git_delivery_without_confirmation(scheduler, monkeypatch, race):
    from types import SimpleNamespace
    from orchestrator import main
    from orchestrator.bot import TelegramBot

    scheduler.config.allowed_user_ids = [101]
    app = Mock()
    app.bot.send_message = AsyncMock()
    bot = TelegramBot(scheduler.config, scheduler, application=app)
    incoming = SimpleNamespace(
        effective_user=SimpleNamespace(id=101),
        effective_message=SimpleNamespace(text="[rAcE]需求" if race else "需求", reply_text=AsyncMock()),
    )
    both_started = asyncio.Event()
    started = set()

    async def implement(task_id, channel, prompt, cwd, **kwargs):
        assert channel == "astra-b"
        started.add(task_id)
        if race:
            if len(started) == 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), 2)
        (cwd / "app.py").write_text(f"VALUE = {3 if task_id.endswith('-r2') else 2}\n")
        return ProcessResult(0)

    async def judge(url, **kwargs):
        assert url == "http://127.0.0.1:4000/v1/chat/completions"
        body = kwargs["json"]
        assert body["model"] == "astra-b"
        assert body["response_format"]["json_schema"]["strict"] is True
        candidates = json.loads(body["messages"][1]["content"])
        assert len(candidates) == 2
        assert scheduler.red_team_hook.await_count == 2
        assert "+VALUE = 2" in candidates[0]["diff"]
        assert "+VALUE = 3" in candidates[1]["diff"]
        return httpx.Response(200, request=httpx.Request("POST", url), json={
            "choices": [{"message": {"content": json.dumps({
                "task_id": candidates[1]["task_id"], "reason": "选择第二份已验证实现",
            })}}],
        })

    client = Mock()
    client.post = AsyncMock(side_effect=judge)
    context = AsyncMock()
    context.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", Mock(return_value=context))
    scheduler._cli = AsyncMock(side_effect=implement)
    completed = asyncio.Event()
    errors = AsyncMock()

    async def handle(request):
        assert request.task_id in scheduler.config.inbox_file_path.read_text()
        assert git(scheduler.config.target_repo_path, "status", "--porcelain") == ""
        await main.process_request(request, scheduler, bot,
            [sys.executable, "-B", "-c", "from app import VALUE; assert VALUE >= 2"])
        completed.set()

    worker = asyncio.create_task(scheduler.serve(handle, on_error=errors))
    try:
        await bot.on_text(incoming, None)
        await asyncio.wait_for(completed.wait(), 5)
        errors.assert_not_awaited()
        repo = scheduler.config.target_repo_path
        assert (repo / "app.py").read_text() == f"VALUE = {3 if race else 2}\n"
        assert git(repo, "status", "--porcelain") == ""
        assert not (repo / "INBOX.md").exists()
        assert not scheduler.worktrees._managed
        assert scheduler._cli.await_count == (2 if race else 1)
        assert client.post.await_count == (1 if race else 0)
        assert scheduler.channels["astra-a"].last_dispatch is None
        app.bot.send_message.assert_awaited_once()
        assert "已快进合入 dev" in app.bot.send_message.call_args.kwargs["text"]
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
