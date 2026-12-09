"""异步渠道调度、可停止的 CLI、Git worktree 和任务测试闭环。

无模块级实例或启动副作用。一个 Scheduler 应在一个事件循环中使用。
"""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
import json
import logging
import os
from pathlib import Path
import random
import re
import signal
import tempfile
import time
from typing import Any, Awaitable, Callable, Sequence, TypeVar

import httpx

from .config import Settings
from .astra_policy import AstraAPolicy, AstraAUnavailable

T = TypeVar("T")
CORE_CHANNELS = ("astra-a", "astra-b")
RATE_LIMIT = re.compile(r"\b429\b|RateLimitError", re.IGNORECASE)
TASK_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")


@dataclass(frozen=True)
class ProcessResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""


class CommandError(RuntimeError):
    def __init__(self, result: ProcessResult):
        self.result = result
        super().__init__(f"command exited {result.returncode}: {result.stderr[-2000:]}")


class RateLimitError(RuntimeError):
    """调用方也可直接抛出此异常以触发原渠道重试。"""


class RateLimitExhausted(RateLimitError):
    pass


class CircuitOpen(RuntimeError):
    pass


class ReviewRejected(RuntimeError):
    pass


def _is_rate_limit(value: Any) -> bool:
    response = getattr(value, "response", None)
    if getattr(value, "status_code", None) == 429 or getattr(response, "status_code", None) == 429:
        return True
    if isinstance(value, ProcessResult):
        text = value.stdout + "\n" + value.stderr
    elif isinstance(value, BaseException):
        text = type(value).__name__ + ": " + str(value)
    else:
        text = ""
    return bool(RATE_LIMIT.search(text))


def _astra_a_access_denied(value: Any) -> bool:
    response = getattr(value, "response", None)
    status = getattr(response, "status_code", None) or getattr(value, "status_code", 0)
    if status in (401, 403):
        return True
    return isinstance(value, ProcessResult) and bool(re.search(
        r"\b(?:401|403)\b", value.stdout + "\n" + value.stderr,
    ))


def _astra_a_retryable(value: Any) -> bool:
    if _is_rate_limit(value):
        return True
    if isinstance(value, (httpx.TransportError, TimeoutError, ConnectionError)):
        return True
    response = getattr(value, "response", None)
    status = getattr(response, "status_code", None) or getattr(value, "status_code", 0)
    if isinstance(status, int) and 500 <= status <= 599:
        return True
    if isinstance(value, ProcessResult):
        return bool(re.search(
            r"\b5\d\d\b|TimeoutError|timed?\s*out|ConnectionError|connection (?:refused|reset)",
            value.stdout + "\n" + value.stderr, re.IGNORECASE,
        ))
    return False


class ProcessRunner:
    """进程组统一管理；取消、stop 均先 TERM，超时后 KILL 并回收进程。"""

    def __init__(self, terminate_timeout: float = 3.0):
        self.terminate_timeout = terminate_timeout
        self.processes: dict[str, set[asyncio.subprocess.Process]] = {}

    @staticmethod
    def _signal(process: asyncio.subprocess.Process, *, kill: bool) -> None:
        try:
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL if kill else signal.SIGTERM)
            elif process.returncode is None:
                process.kill() if kill else process.terminate()
        except ProcessLookupError:
            pass

    async def _terminate(self, process: asyncio.subprocess.Process) -> None:
        self._signal(process, kill=False)
        try:
            await asyncio.wait_for(process.wait(), self.terminate_timeout)
        except asyncio.TimeoutError:
            self._signal(process, kill=True)
            await process.wait()
        finally:
            # 父进程可能已退出，但同组的子进程仍占着 stdout/stderr 管道。
            if os.name == "posix":
                self._signal(process, kill=True)

    async def stop(self, task_id: str) -> None:
        await asyncio.gather(*(self._terminate(p) for p in tuple(self.processes.get(task_id, ()))))

    async def run(
        self, task_id: str, command: Sequence[str], *, cwd: Path,
        env: dict[str, str] | None = None,
    ) -> ProcessResult:
        if not command or isinstance(command, (str, bytes)):
            raise ValueError("command 必须是非空参数列表")
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            *command, cwd=cwd, env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=os.name == "posix",
        ))
        try:
            process = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            # create_subprocess_exec 期间取消也不能遗留进程。
            process = await spawn
            output = asyncio.create_task(process.communicate())
            await asyncio.shield(self._terminate(process))
            await asyncio.shield(output)
            raise
        self.processes.setdefault(task_id, set()).add(process)
        output = asyncio.create_task(process.communicate())
        try:
            stdout, stderr = await asyncio.shield(output)
            return ProcessResult(process.returncode, stdout.decode(errors="replace"), stderr.decode(errors="replace"))
        except asyncio.CancelledError:
            await asyncio.shield(self._terminate(process))
            await asyncio.shield(output)
            raise
        finally:
            self.processes[task_id].discard(process)
            if not self.processes[task_id]:
                del self.processes[task_id]


@dataclass(frozen=True)
class Worktree:
    task_id: str
    path: Path
    branch: str
    base_commit: str


class WorktreeManager:
    """只清理本实例创建的 worktree；默认保留分支和失败现场。"""

    def __init__(self, repo_path: Path, base_path: Path, runner: ProcessRunner | None = None):
        self.repo_path = Path(repo_path).resolve()
        self.base_path = Path(base_path).resolve()
        self.runner = runner or ProcessRunner()
        self._managed: dict[str, Worktree] = {}
        self._lock = asyncio.Lock()

    async def git(self, cwd: Path, *args: str, check: bool = True) -> ProcessResult:
        result = await self.runner.run(f"git:{cwd}", ("git", *args), cwd=cwd)
        if check and result.returncode:
            raise CommandError(result)
        return result

    def require_owned(self, worktree: Worktree) -> None:
        expected = self.base_path / worktree.task_id
        if self._managed.get(worktree.task_id) != worktree or worktree.path.resolve() != expected:
            raise ValueError("拒绝操作不属于本管理器的 worktree")

    async def dev_commit(self) -> str:
        return (await self.git(self.repo_path, "rev-parse", "--verify", "refs/heads/dev^{commit}")).stdout.strip()

    async def create(self, task_id: str, *, base_commit: str | None = None) -> Worktree:
        if not TASK_ID.fullmatch(task_id):
            raise ValueError("task_id 仅允许 1–64 个字母、数字、下划线或连字符")
        async with self._lock:
            base = await self.dev_commit()
            if base_commit is not None and base != base_commit:
                raise RuntimeError("dev 已改变，请重新创建赛马基线")
            path = self.base_path / task_id
            if path.exists() or path.is_symlink() or task_id in self._managed:
                raise FileExistsError(path)
            if path == self.repo_path or path in self.repo_path.parents:
                raise ValueError("worktree 不能覆盖目标仓库")
            self.base_path.mkdir(parents=True, exist_ok=True)
            branch = f"ai/{task_id}"
            await self.git(self.repo_path, "worktree", "add", "-b", branch, str(path), base)
            worktree = Worktree(task_id, path, branch, base)
            self._managed[task_id] = worktree
            return worktree

    async def cleanup(self, worktree: Worktree) -> None:
        async with self._lock:
            self.require_owned(worktree)
            # 不使用 --force：脏工作区必须保留，由调用方明确处理。
            await self.git(self.repo_path, "worktree", "remove", str(worktree.path))
            del self._managed[worktree.task_id]

    async def merge(self, worktree: Worktree, commit: str) -> None:
        async with self._lock:
            self.require_owned(worktree)
            branch = (await self.git(self.repo_path, "symbolic-ref", "--short", "HEAD")).stdout.strip()
            if branch != "dev" or (await self.git(self.repo_path, "status", "--porcelain")).stdout:
                raise RuntimeError("合并要求目标仓库检出 dev 且工作区干净")
            if await self.dev_commit() != worktree.base_commit:
                raise RuntimeError("dev 已改变，拒绝合并旧基线候选")
            if (await self.git(worktree.path, "rev-parse", "HEAD")).stdout.strip() != commit:
                raise RuntimeError("候选提交已改变")
            if (await self.git(worktree.path, "status", "--porcelain")).stdout:
                raise RuntimeError("候选工作区不干净")
            await self.git(self.repo_path, "merge", "--ff-only", commit)


class _Channel:
    def __init__(self, limit: int, clock: Callable[[], float], sleep: Callable[[float], Awaitable[None]]):
        self.semaphore = asyncio.Semaphore(limit)
        self.configured_limit = limit
        self.active = 0
        self.degraded = False
        self.last_error: float | None = None
        self.last_dispatch: float | None = None
        self.blocked_until = 0.0
        self.condition = asyncio.Condition()
        self.dispatch_lock = asyncio.Lock()
        self.clock, self.sleep = clock, sleep

    @property
    def limit(self) -> int:
        if self.degraded and self.last_error is not None and self.clock() - self.last_error >= 600:
            self.degraded = False
        return 1 if self.degraded else self.configured_limit

    async def error(self, *, degrade: bool = False, delay: float = 0) -> None:
        async with self.condition:
            self.last_error = self.clock()
            if degrade and self.configured_limit > 1:
                self.degraded = True
            self.blocked_until = max(self.blocked_until, self.clock() + delay)
            self.condition.notify_all()

    @asynccontextmanager
    async def slot(self):
        async with self.semaphore:
            # 将间隔检查与活跃计数递增放在同一个派发临界区。
            async with self.dispatch_lock:
                while True:
                    async with self.condition:
                        limit = self.limit
                        if self.active >= limit:
                            timeout = max(0.001, 600 - (self.clock() - self.last_error)) if self.degraded else None
                            try:
                                await asyncio.wait_for(self.condition.wait(), timeout)
                            except asyncio.TimeoutError:
                                pass
                            continue
                        earliest = max(self.blocked_until, self.last_dispatch + 5 if self.last_dispatch is not None else 0)
                        delay = earliest - self.clock()
                        if delay <= 0:
                            self.active += 1
                            self.last_dispatch = self.clock()
                            break
                    await self.sleep(delay)
            try:
                yield
            finally:
                async with self.condition:
                    self.active -= 1
                    self.condition.notify_all()


@dataclass(frozen=True)
class ReviewResult:
    approved: bool
    summary: str


@dataclass(frozen=True)
class TaskResult:
    task_id: str
    worktree: Worktree
    commit: str
    tests: ProcessResult
    review: ReviewResult | None = None


@dataclass(frozen=True)
class RaceCandidate:
    result: TaskResult
    diff: str


@dataclass(frozen=True)
class QueuedTask:
    task_id: str
    prompt: str
    user_id: int
    race: bool = False


@dataclass(frozen=True)
class Alert:
    task_id: str
    failures: int
    summary: str
    evidence_path: Path


class Scheduler:
    def __init__(
        self, config: Settings, *, runner: ProcessRunner | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        jitter: Callable[[float, float], float] = random.uniform,
        alert_callback: Callable[[Alert], Awaitable[None]] | None = None,
        red_team_hook: Callable[[TaskResult], Awaitable[ReviewResult]] | None = None,
        cli_command: Sequence[str] = ("codex", "exec"),
    ):
        self.config = config
        self.runner = runner or ProcessRunner()
        self.astra_a_policy = AstraAPolicy(config.inbox_file_path.parent, config.astra_a_cooldown_seconds, wall_clock)
        self.worktrees = WorktreeManager(config.target_repo_path, config.worktree_base_path, self.runner)
        self.channels = {
            name: _Channel(limit, clock, sleep) for name, limit in (
                ("astra-a", config.astra_a_concurrency),
                ("astra-b", config.astra_b_concurrency),
                ("sol", config.sol_concurrency),
            )
        }
        self.semaphores = {name: channel.semaphore for name, channel in self.channels.items()}
        self.test_lock = asyncio.Semaphore(config.local_test_concurrency)
        self.sleep, self.jitter = sleep, jitter
        self.alert_callback, self.red_team_hook = alert_callback, red_team_hook
        if not cli_command or isinstance(cli_command, (str, bytes)):
            raise ValueError("cli_command 必须是非空参数列表")
        self.cli_command = tuple(cli_command)
        self.failures: dict[str, int] = {}
        self.halted: set[str] = set()
        self._jobs: dict[str, dict[asyncio.Task, int]] = {}
        self._running: set[str] = set()
        self._race_children: dict[str, tuple[str, str]] = {}
        self._queue: deque[QueuedTask] = deque()
        self._queue_condition = asyncio.Condition()
        self._paused = False
        self._serving = False
        self._current_request: QueuedTask | None = None
        self._current_job: asyncio.Task | None = None

    @property
    def pending_count(self) -> int:
        return len(self._queue)

    @property
    def paused(self) -> bool:
        return self._paused

    @property
    def current_task_id(self) -> str | None:
        return self._current_request.task_id if self._current_request else None

    async def enqueue(self, request: QueuedTask) -> int:
        if not TASK_ID.fullmatch(request.task_id) or not request.prompt.strip():
            raise ValueError("任务标识或内容无效")
        async with self._queue_condition:
            if request.task_id == self.current_task_id or any(
                item.task_id == request.task_id for item in self._queue
            ):
                raise ValueError("任务已入队")
            self._queue.append(request)
            self._queue_condition.notify_all()
            return self.pending_count

    async def pause(self) -> None:
        async with self._queue_condition:
            self._paused = True

    async def resume(self) -> None:
        async with self._queue_condition:
            self._paused = False
            self._queue_condition.notify_all()

    async def stop_current(self) -> bool:
        """停止队列当前任务及独立执行中的任务，保持暂停，保留未执行队列。"""
        await self.pause()
        stopped = bool(self._current_job or self._jobs)
        job = self._current_job
        if job is not None and job is not asyncio.current_task() and not job.done():
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
        # 先处理赛马父任务，避免重复取消子任务的进程回收。
        for task_id in (*tuple(self._race_children), *tuple(self._jobs)):
            if task_id in self._jobs:
                await self.stop(task_id)
        return stopped

    async def serve(
        self, handler: Callable[[QueuedTask], Awaitable[None]], *,
        on_error: Callable[[QueuedTask, Exception], Awaitable[None]] | None = None,
    ) -> None:
        """单消费者：只在任务边界检查暂停，取消当前任务不会杀死消费者。"""
        if self._serving:
            raise RuntimeError("任务队列已经有消费者")
        self._serving = True
        try:
            while True:
                async with self._queue_condition:
                    await self._queue_condition.wait_for(lambda: bool(self._queue) and not self._paused)
                    request = self._queue.popleft()
                    self._current_request = request
                    self._current_job = asyncio.create_task(handler(request))
                job = self._current_job
                try:
                    # wait 不把子任务的取消当成消费者自身的取消。
                    await asyncio.wait({job})
                    if not job.cancelled():
                        job.result()
                except asyncio.CancelledError:
                    if not job.done():
                        job.cancel()
                    await asyncio.gather(job, return_exceptions=True)
                    raise
                except Exception as exc:
                    if on_error is not None:
                        try:
                            await on_error(request, exc)
                        except Exception:
                            logging.getLogger(__name__).error("任务 %s 的错误通知失败", request.task_id)
                    else:
                        logging.getLogger(__name__).error("任务 %s 失败：%s", request.task_id, type(exc).__name__)
                finally:
                    self._current_request = None
                    self._current_job = None
        finally:
            self._serving = False

    @asynccontextmanager
    async def _track(self, task_id: str):
        task = asyncio.current_task()
        jobs = self._jobs.setdefault(task_id, {})
        jobs[task] = jobs.get(task, 0) + 1
        try:
            yield
        finally:
            jobs[task] -= 1
            if not jobs[task]:
                del jobs[task]
            if not jobs:
                self._jobs.pop(task_id, None)

    async def stop(self, task_id: str) -> None:
        """供 /stop 调用；取消排队、退避、CLI、测试及其赛马子任务。"""
        ids = (task_id, *self._race_children.get(task_id, ()))
        # 父赛马的 gather 会传播取消；不要对同一子任务重复 cancel，
        # 否则可能中断它正在执行的进程回收。
        tracked_ids = (task_id,) if self._jobs.get(task_id) else ids
        tasks = {task for key in tracked_ids for task in self._jobs.get(key, {})}
        tasks.discard(asyncio.current_task())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(self.runner.stop(key) for key in ids))

    async def dispatch(self, channel: str, operation: Callable[[], Awaitable[T]]) -> T:
        """Astra-A 最多三次尝试并持久化冷却；其他渠道保留 429 重试。"""
        if channel == "astra-a":
            return await self._dispatch_astra_a(operation)
        gate = self.channels[channel]
        for attempt in range(4):
            delay = (10, 30, 90)[attempt] if attempt < 3 else 0
            async with gate.slot():
                try:
                    result = await operation()
                except Exception as exc:
                    if not _is_rate_limit(exc):
                        await gate.error()
                        raise
                    limited = True
                    result = None
                else:
                    limited = _is_rate_limit(result)
                    if not limited:
                        if (isinstance(result, ProcessResult) and result.returncode) or getattr(result, "status_code", 0) >= 400:
                            await gate.error()
                        return result
                if limited:
                    delay += self.jitter(0, delay * 0.1) if delay else 0
                    await gate.error(degrade=channel == "astra-b", delay=delay)
            if attempt == 3:
                raise RateLimitExhausted(f"{channel}: 429 重试耗尽（4 次尝试），未切换渠道")
            await self.sleep(delay)
        raise AssertionError("unreachable")

    async def _dispatch_astra_a(self, operation: Callable[[], Awaitable[T]]) -> T:
        gate = self.channels["astra-a"]
        async with self.astra_a_policy.request_cycle():
            for attempt in range(3):
                async with gate.slot():
                    self.astra_a_policy.check()
                    try:
                        result = await operation()
                    except Exception as exc:
                        if _astra_a_access_denied(exc):
                            self.astra_a_policy.trip()
                            raise AstraAUnavailable("astra-a 访问被拒绝，停止重试并进入冷却") from exc
                        if not _astra_a_retryable(exc):
                            await gate.error()
                            raise
                    else:
                        if _astra_a_access_denied(result):
                            self.astra_a_policy.trip()
                            raise AstraAUnavailable("astra-a 访问被拒绝，停止重试并进入冷却")
                        if not _astra_a_retryable(result):
                            return result
                    await gate.error()
                    if attempt == 2:
                        self.astra_a_policy.trip()
                        raise AstraAUnavailable("astra-a 连续三次不可用，已进入冷却；未切换核心任务渠道")
                delay = (20, 60)[attempt]
                await self.sleep(delay + self.jitter(0, delay * 0.1))
        raise AssertionError("unreachable")

    async def dispatch_once(self, channel: str, operation: Callable[[], Awaitable[T]]) -> T:
        """用于单次 Diff 裁判；遵守限流和错峰，不放大一次裁判请求。"""
        if channel == "astra-a":
            raise ValueError("astra-a 必须使用带冷却策略的 dispatch")
        gate = self.channels[channel]
        async with gate.slot():
            try:
                return await operation()
            except Exception as exc:
                await gate.error(degrade=channel == "astra-b" and _is_rate_limit(exc))
                raise

    def _cli_env(self, channel: str) -> dict[str, str]:
        if channel not in self.channels:
            raise ValueError(f"未知渠道：{channel}")
        # 与 Settings 的大小写不敏感规则一致，移除继承的上游密钥。
        hidden = {"TELEGRAM_BOT_TOKEN", "ASTRA_A_KEY", "ASTRA_B_KEY", "SOL_KEY",
                  "OPENAI_API_KEY", "LITELLM_API_KEY"}
        env = {name: value for name, value in os.environ.items() if name.upper() not in hidden}
        env.update(OPENAI_BASE_URL=str(self.config.litellm_base_url),
                   OPENAI_API_KEY=self.config.litellm_api_key.get_secret_value())
        return env

    async def _cli(self, task_id: str, channel: str, prompt: str, cwd: Path, *, review: bool = False, extra: Sequence[str] = ()) -> ProcessResult:
        # 显式自定义 provider，避免用户本机 Codex provider 或 ChatGPT 登录覆盖网关。
        command = (*self.cli_command, "--model", channel,
                   "-c", 'approval_policy="never"',
                   "-c", 'model_provider="factory"',
                   "-c", 'model_providers.factory.name="LiteLLM"',
                   "-c", f'model_providers.factory.base_url={json.dumps(str(self.config.litellm_base_url))}',
                   "-c", 'model_providers.factory.env_key="OPENAI_API_KEY"',
                   "-c", 'model_providers.factory.request_max_retries=0',
                   "-c", 'model_providers.factory.stream_max_retries=0',
                   "-c", f'model_providers.factory.wire_api={json.dumps(self.config.codex_wire_api)}',
                   "--sandbox", "read-only" if review else "workspace-write", *extra, "--", prompt)
        return await self.runner.run(task_id, command, cwd=cwd, env=self._cli_env(channel))

    async def run_cli(self, task_id: str, channel: str, prompt: str, cwd: Path) -> ProcessResult:
        async with self._track(task_id):
            return await self.dispatch(channel, lambda: self._cli(task_id, channel, prompt, cwd))

    async def run_tests(self, task_id: str, cwd: Path, command: Sequence[str]) -> ProcessResult:
        async with self._track(task_id):
            async with self.test_lock:
                return await self.runner.run(task_id, command, cwd=cwd)

    async def _review(self, result: TaskResult) -> ReviewResult:
        async def operation() -> ReviewResult:
            if self.red_team_hook is not None:
                return await self.red_team_hook(result)
            with tempfile.TemporaryDirectory(prefix="factory-review-") as directory:
                schema, output = Path(directory) / "schema.json", Path(directory) / "review.json"
                schema.write_text(json.dumps({
                    "type": "object", "properties": {"approved": {"type": "boolean"}, "summary": {"type": "string"}},
                    "required": ["approved", "summary"], "additionalProperties": False,
                }), encoding="utf-8")
                response = await self._cli(
                    result.task_id, "sol",
                    f"独立红队审查提交 {result.commit}，基线 {result.worktree.base_commit}。"
                    "阅读 AGENTS.md 和 SPEC.md（若存在），检查 Diff、测试作弊、权限及边界条件；"
                    "运行必要测试并如实记录。不得修改文件或提交。只有没有阻塞问题时 approved=true。",
                    result.worktree.path, review=True,
                    extra=("--output-schema", str(schema), "--output-last-message", str(output)),
                )
                if _is_rate_limit(response):
                    raise RateLimitError("sol review returned 429")
                if response.returncode:
                    raise CommandError(response)
                data = json.loads(output.read_text(encoding="utf-8"))
                if type(data.get("approved")) is not bool or not isinstance(data.get("summary"), str):
                    raise ValueError("红队未返回有效审查结果")
                return ReviewResult(data["approved"], data["summary"])
        # 远程审查和退避不占本地测试名额；需要本地测试时单独使用 run_tests。
        review = await self.dispatch("sol", operation)
        if not isinstance(review, ReviewResult) or type(review.approved) is not bool:
            raise ValueError("红队钩子必须返回 ReviewResult")
        return review

    async def _trip(self, worktree: Worktree, tests: ProcessResult) -> None:
        task_id = worktree.task_id
        self.halted.add(task_id)
        evidence = self.worktrees.base_path / ".failures" / task_id
        evidence.mkdir(parents=True, exist_ok=True)
        patch = await self.worktrees.git(worktree.path, "diff", "--binary", "HEAD")
        (evidence / "changes.patch").write_text(patch.stdout, encoding="utf-8")
        (evidence / "tests.log").write_text(tests.stdout + "\n" + tests.stderr, encoding="utf-8")
        status = await self.worktrees.git(worktree.path, "status", "--porcelain")
        (evidence / "status.txt").write_text(status.stdout, encoding="utf-8")
        summary = (tests.stderr or tests.stdout or f"tests exited {tests.returncode}")[-2000:]
        try:
            # 将暂存的 tracked 修改也纳入 checkout；保留未跟踪文件，不使用 git clean。
            await self.worktrees.git(worktree.path, "reset", "--mixed", "HEAD")
            await self.worktrees.git(worktree.path, "checkout", "--", ".")
        except Exception as exc:
            summary += f"\n回滚失败，需人工处理：{exc}"
            raise
        finally:
            if self.alert_callback is not None:
                await self.alert_callback(Alert(task_id, self.failures[task_id], summary, evidence))

    async def run_task(self, worktree: Worktree, prompt: str, test_command: Sequence[str], *, channel: str = "astra-b") -> TaskResult:
        """实现→测试（失败最多三轮）→提交→独立 sol 红队。失败分支保留。"""
        self.worktrees.require_owned(worktree)
        if channel not in CORE_CHANNELS:
            raise ValueError("核心实现任务只能使用 astra-a 或 astra-b")
        if not test_command or isinstance(test_command, (str, bytes)):
            raise ValueError("必须显式提供测试命令参数列表")
        task_id = worktree.task_id
        if task_id in self.halted:
            raise CircuitOpen(f"{task_id}: 已熔断，需人工处理")
        if task_id in self._running:
            raise RuntimeError("同一任务已在执行")
        self._running.add(task_id)
        try:
            async with self._track(task_id):
                if (await self.worktrees.git(worktree.path, "status", "--porcelain")).stdout:
                    raise RuntimeError("启动任务要求干净 worktree，以保护现有修改")
                baseline = (await self.worktrees.git(worktree.path, "rev-parse", "HEAD")).stdout.strip()
                feedback = ""
                while True:
                    implementation = await self.run_cli(
                        task_id, channel,
                        prompt + "\n仅处理当前任务；遵循 AGENTS.md；不要提交、切换分支或删除/弱化测试。\n" + feedback,
                        worktree.path,
                    )
                    if implementation.returncode:
                        raise CommandError(implementation)
                    tests = await self.run_tests(task_id, worktree.path, test_command)
                    head = (await self.worktrees.git(worktree.path, "rev-parse", "HEAD")).stdout.strip()
                    if head != baseline:
                        raise RuntimeError("CLI 或测试改变了 HEAD，停止自动操作并保留现场")
                    if tests.returncode == 0:
                        self.failures[task_id] = 0
                        break
                    self.failures[task_id] = self.failures.get(task_id, 0) + 1
                    await self.channels[channel].error()
                    if self.failures[task_id] >= 3:
                        await self._trip(worktree, tests)
                        raise CircuitOpen(f"{task_id}: 连续三轮测试失败，已熔断")
                    feedback = "上一轮测试失败，请修复：\n" + (tests.stdout + tests.stderr)[-4000:]
                await self.worktrees.git(worktree.path, "add", "--all")
                changes = await self.worktrees.git(worktree.path, "diff", "--cached", "--quiet", check=False)
                if changes.returncode == 1:
                    await self.worktrees.git(worktree.path, "commit", "-m", f"feat: task {task_id}")
                elif changes.returncode:
                    raise CommandError(changes)
                commit = (await self.worktrees.git(worktree.path, "rev-parse", "HEAD")).stdout.strip()
                result = TaskResult(task_id, worktree, commit, tests)
                review = await self._review(result)
                if not review.approved:
                    raise ReviewRejected(review.summary)
                reviewed_head = (await self.worktrees.git(worktree.path, "rev-parse", "HEAD")).stdout.strip()
                if reviewed_head != commit or (await self.worktrees.git(worktree.path, "status", "--porcelain")).stdout:
                    raise RuntimeError("红队审查改变了候选内容，停止交付并保留现场")
                return replace(result, review=review)
        finally:
            self._running.remove(task_id)

    async def run_race(
        self, task_id: str, prompt: str, test_command: Sequence[str],
        select: Callable[[tuple[RaceCandidate, ...]], Awaitable[str]],
        *, channels: tuple[str, str] = ("astra-b", "astra-b"),
    ) -> TaskResult:
        """[RACE]：并行独立实现，评审通过者的 Diff，由 select 返回任务 ID。"""
        if not TASK_ID.fullmatch(task_id) or len(task_id) > 59:
            raise ValueError("赛马 task_id 最长 59 字符，且必须是安全标识符")
        if len(channels) != 2 or any(channel not in CORE_CHANNELS for channel in channels):
            raise ValueError("赛马只允许两个 Astra 渠道")
        if task_id in self._race_children:
            raise RuntimeError("赛马任务已在执行")
        children = (f"{task_id}-r1", f"{task_id}-r2")
        self._race_children[task_id] = children
        jobs: list[asyncio.Task] = []
        try:
            async with self._track(task_id):
                base = await self.worktrees.dev_commit()
                worktrees = [await self.worktrees.create(child, base_commit=base) for child in children]
                jobs = [asyncio.create_task(self.run_task(wt, "[RACE] " + prompt, test_command, channel=channel))
                        for wt, channel in zip(worktrees, channels)]
                results = await asyncio.gather(*jobs, return_exceptions=True)
                candidates = []
                for result in results:
                    if isinstance(result, TaskResult):
                        diff = await self.worktrees.git(result.worktree.path, "diff", base, result.commit, "--")
                        candidates.append(RaceCandidate(result, diff.stdout))
                if not candidates:
                    raise RuntimeError("赛马所有候选均失败；worktree 已保留供排查")
                selected_id = await select(tuple(candidates))
                winner = next((item.result for item in candidates if item.result.task_id == selected_id), None)
                if winner is None:
                    raise ValueError("select 必须返回通过测试及红队审查的候选 ID")
                await self.worktrees.merge(winner.worktree, winner.commit)
                for candidate in candidates:
                    await self.worktrees.cleanup(candidate.result.worktree)
                return winner
        finally:
            for job in jobs:
                if not job.done():
                    job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
            self._race_children.pop(task_id, None)
