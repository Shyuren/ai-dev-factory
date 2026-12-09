"""终审测试：所有 Git 和 HTTP 调用均使用 Mock。"""

from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from orchestrator.daily_review import DailyReviewer, send_report
from orchestrator.scheduler import CommandError, ProcessResult, Scheduler
from orchestrator.astra_policy import AstraAUnavailable

MAIN = "a" * 40
DEV = "b" * 40
NOW = datetime(2026, 12, 8, 17, 30, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def no_real_network(monkeypatch):
    monkeypatch.setattr(httpx.AsyncClient, "send", AsyncMock(side_effect=AssertionError("real network forbidden")))


@pytest.fixture
def setup_review(remote_config):
    state = SimpleNamespace(
        recent=f"{DEV} latest change\n", diff="diff --git a/app.py b/app.py\n+safe change\n+older backlog\n",
        spec="# SPEC\nArchitecture and security requirements", approved=True, summary="审查通过，架构与安全符合要求。",
        current_main=MAIN, current_dev=DEV, dirty=False, branch="main", ancestor=True,
        main_worktree=True, merge_error=False, cleanup_error=False, missing_spec=False,
        content=None, model_status=200, telegram_fail=set(),
    )

    async def git(cwd, *args, check=True):
        if args == ("rev-parse", "--verify", "refs/heads/main^{commit}"):
            return ProcessResult(0, MAIN + "\n")
        if args == ("rev-parse", "--verify", "refs/heads/dev^{commit}"):
            return ProcessResult(0, DEV + "\n")
        if args[0] == "log":
            return ProcessResult(0, state.recent)
        if args[0] == "merge-base":
            return ProcessResult(0 if state.ancestor else 1)
        if args[0] == "diff":
            return ProcessResult(0, state.diff)
        if args == ("show", f"{DEV}:SPEC.md"):
            if state.missing_spec:
                raise CommandError(ProcessResult(128, stderr="missing SPEC.md"))
            return ProcessResult(0, state.spec)
        if args == ("show", f"{MAIN}:SPEC.md"):
            return ProcessResult(0, "# Approved SPEC\nDo not weaken security")
        if args == ("worktree", "list", "--porcelain"):
            branch = "main" if state.main_worktree else "dev"
            return ProcessResult(0, f"worktree {remote_config.target_repo_path}\nHEAD {MAIN}\nbranch refs/heads/{branch}\n")
        if args[:2] == ("worktree", "add"):
            return ProcessResult(0)
        if args[:2] == ("worktree", "remove"):
            if state.cleanup_error:
                raise CommandError(ProcessResult(1, stderr="dirty temporary worktree"))
            return ProcessResult(0)
        if args == ("status", "--porcelain"):
            return ProcessResult(0, " M user.txt\n" if state.dirty else "")
        if args == ("symbolic-ref", "--short", "HEAD"):
            return ProcessResult(0, state.branch + "\n")
        if args == ("rev-parse", "refs/heads/main"):
            return ProcessResult(0, state.current_main + "\n")
        if args == ("rev-parse", "refs/heads/dev"):
            return ProcessResult(0, state.current_dev + "\n")
        if args == ("merge", "--ff-only", DEV):
            if state.merge_error:
                raise CommandError(ProcessResult(1, stderr="merge refused"))
            return ProcessResult(0, "Fast-forward")
        raise AssertionError(f"Unexpected Git call: {args}")

    async def dispatch(channel, operation):
        assert channel == "astra-a"
        return await operation()

    scheduler = Mock()
    scheduler.worktrees.git = AsyncMock(side_effect=git)
    scheduler.dispatch = AsyncMock(side_effect=dispatch)
    client = Mock(spec=httpx.AsyncClient)

    async def post(url, **kwargs):
        request = httpx.Request("POST", url)
        if url.endswith("/chat/completions"):
            content = state.content if state.content is not None else json.dumps({"approved": state.approved, "summary": state.summary})
            return httpx.Response(state.model_status, request=request, json={"choices": [{"message": {"content": content}}]})
        assert url.startswith("https://api.telegram.org/bot") and url.endswith("/sendMessage")
        if kwargs["json"]["chat_id"] in state.telegram_fail:
            return httpx.Response(403, request=request, json={"ok": False})
        return httpx.Response(200, request=request, json={"ok": True})

    client.post = AsyncMock(side_effect=post)
    reviewer = DailyReviewer(remote_config, client, scheduler=scheduler)
    return reviewer, state, scheduler, client


def merges(scheduler):
    return [call for call in scheduler.worktrees.git.call_args_list if call.args[1] == "merge"]


def notifications(client):
    return [call for call in client.post.call_args_list if call.args[0].endswith("/sendMessage")]


def model_calls(client):
    return [call for call in client.post.call_args_list if call.args[0].endswith("/chat/completions")]


async def test_approved_review_merges_pinned_dev_and_notifies_whitelist(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    report = await reviewer.run(now=NOW)
    assert report.status == "merged"
    assert len(merges(scheduler)) == 1
    assert merges(scheduler)[0].args == (remote_config.target_repo_path, "merge", "--ff-only", DEV)
    assert [call.kwargs["json"]["chat_id"] for call in notifications(client)] == [101, 202]
    assert all("通过，已合并" in call.kwargs["json"]["text"] for call in notifications(client))
    assert all("headers" not in call.kwargs for call in notifications(client))
    request = model_calls(client)[0]
    assert request.args[0] == "https://astra.example/v1/chat/completions"
    assert request.kwargs["headers"]["Authorization"] == f"Bearer {remote_config.astra_a_key.get_secret_value()}"
    assert request.kwargs["json"]["model"] == "upstream-astra"
    for secret in (remote_config.litellm_api_key, remote_config.astra_b_key, remote_config.sol_key):
        assert secret.get_secret_value() not in json.dumps(request.kwargs)
    payload = json.loads(request.kwargs["json"]["messages"][1]["content"])
    assert payload["full_diff"] == state.diff and "older backlog" in payload["full_diff"]
    assert payload["review_time"] == "2026-12-09T01:30:00+08:00"
    assert payload["dev_spec"] == state.spec
    assert "Do not weaken security" in payload["approved_main_spec"]
    git_calls = [call.args[1:] for call in scheduler.worktrees.git.call_args_list]
    assert ("log", "--format=%H %s", f"{MAIN}..{DEV}", "--") in git_calls
    assert ("diff", "--no-ext-diff", "--no-textconv", "--binary", MAIN, DEV, "--") in git_calls


async def test_rejected_review_never_merges_and_pushes_reason(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.approved, state.summary = False, "存在鉴权绕过，必须修复。"
    report = await reviewer.run(now=NOW)
    assert report.status == "rejected"
    assert not merges(scheduler)
    assert len(notifications(client)) == 2
    assert all("打回，未合并" in call.kwargs["json"]["text"] and "鉴权绕过" in call.kwargs["json"]["text"] for call in notifications(client))
    assert not any(call.args[1] == "worktree" for call in scheduler.worktrees.git.call_args_list)


@pytest.mark.parametrize("content", [
    '{"approved": "true", "summary": "string bool"}',
    '{"approved": 1, "summary": "numeric bool"}',
    '{"approved": true}',
    '{"approved": true, "summary": ""}',
    '```json\n{"approved": true, "summary": "wrapped"}\n```',
    'not json', '[]', 'null',
])
async def test_invalid_verdict_fails_closed_and_reports(setup_review, content):
    reviewer, state, scheduler, client = setup_review
    state.content = content
    report = await reviewer.run(now=NOW)
    assert report.status == "error"
    assert not merges(scheduler)
    assert len(notifications(client)) == 2


@pytest.mark.parametrize("attribute", ["current_main", "current_dev"])
async def test_branch_changed_during_review_cannot_merge(setup_review, attribute):
    reviewer, state, scheduler, client = setup_review
    setattr(state, attribute, "c" * 40)
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and "分支已改变" in report.summary
    assert not merges(scheduler)
    assert len(notifications(client)) == 2


@pytest.mark.parametrize("attribute, value", [("dirty", True), ("branch", "feature")])
async def test_main_worktree_changes_are_preserved(setup_review, attribute, value):
    reviewer, state, scheduler, client = setup_review
    setattr(state, attribute, value)
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and not merges(scheduler)
    assert not any(call.args[1] in {"reset", "checkout", "clean"} for call in scheduler.worktrees.git.call_args_list)
    assert len(notifications(client)) == 2


async def test_no_unmerged_commits_skips_model_and_notification(setup_review, caplog):
    reviewer, state, scheduler, client = setup_review
    state.recent = ""
    with caplog.at_level("INFO"):
        report = await reviewer.run(now=NOW)
    assert report.status == "skipped"
    assert not model_calls(client) and not merges(scheduler)
    assert not notifications(client)
    assert "静默跳过" in caplog.text


async def test_diverged_branches_require_revalidation(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.ancestor = False
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and "快进" in report.summary
    assert not model_calls(client) and not merges(scheduler)


@pytest.mark.parametrize("missing", [True, False])
async def test_missing_or_empty_spec_blocks_review_and_merge(setup_review, missing):
    reviewer, state, scheduler, client = setup_review
    state.missing_spec = missing
    state.spec = ""
    report = await reviewer.run(now=NOW)
    assert report.status == "error"
    assert not model_calls(client) and not merges(scheduler)
    assert len(notifications(client)) == 2


async def test_temporary_main_worktree_leaves_dev_checkout_untouched(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    state.main_worktree = False
    report = await reviewer.run(now=NOW)
    assert report.status == "merged"
    calls = scheduler.worktrees.git.call_args_list
    add = next(call for call in calls if call.args[1:3] == ("worktree", "add"))
    remove = next(call for call in calls if call.args[1:3] == ("worktree", "remove"))
    path = Path(add.args[3])
    assert path.is_relative_to(remote_config.worktree_base_path)
    assert merges(scheduler)[0].args[0] == path
    assert remove.args[3] == str(path)
    assert not any(call.args[1] in {"checkout", "switch"} for call in calls)


async def test_temporary_worktree_cleanup_failure_is_not_false_merge_failure(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.main_worktree = False
    state.cleanup_error = True
    report = await reviewer.run(now=NOW)
    assert report.status == "merged" and "清理失败" in report.summary
    assert len(merges(scheduler)) == 1
    assert len(notifications(client)) == 2


async def test_merge_failure_is_reported_and_temporary_worktree_cleaned(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.main_worktree = False
    state.merge_error = True
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and "merge refused" in report.summary
    assert any(call.args[1:3] == ("worktree", "remove") for call in scheduler.worktrees.git.call_args_list)
    assert all("异常" in call.kwargs["json"]["text"] for call in notifications(client))


async def test_model_http_failure_reports_without_merge(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.model_status = 500
    report = await reviewer.run(now=NOW)
    assert report.status == "error"
    assert not merges(scheduler)
    assert len(notifications(client)) == 2


async def test_oversized_diff_is_not_silently_truncated(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.diff = "x" * 250_001
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and "250000" in report.summary
    assert not model_calls(client) and not merges(scheduler)


async def test_telegram_failure_attempts_other_recipients_and_keeps_merge_status(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.telegram_fail = {101}
    with pytest.raises(RuntimeError, match="状态=merged"):
        await reviewer.run(now=NOW)
    assert len(merges(scheduler)) == 1
    assert [call.kwargs["json"]["chat_id"] for call in notifications(client)] == [101, 202]


async def test_telegram_ok_false_counts_as_failure(remote_config):
    client = Mock(spec=httpx.AsyncClient)
    client.post = AsyncMock(return_value=httpx.Response(200, request=httpx.Request("POST", "https://example.invalid"), json={"ok": False}))
    with pytest.raises(RuntimeError, match="101, 202"):
        await send_report(remote_config, client, "report")
    assert client.post.await_count == 2


async def test_notifications_are_chunked_and_deduplicated(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    config = remote_config.model_copy(update={"allowed_user_ids": [101, 101]})
    await send_report(config, client, "😀" * 5000)
    calls = notifications(client)
    assert len(calls) == 3
    assert all(call.kwargs["json"]["chat_id"] == 101 for call in calls)
    assert "".join(call.kwargs["json"]["text"] for call in calls) == "😀" * 5000


def with_real_scheduler(reviewer, scheduler, remote_config):
    now = [1000.0]
    delays = []

    async def sleep(seconds):
        delays.append(seconds)
        now[0] += seconds

    actual = Scheduler(remote_config, clock=lambda: now[0], wall_clock=lambda: now[0],
                       sleep=sleep, jitter=lambda a, b: 0)
    actual.worktrees.git = scheduler.worktrees.git
    reviewer.scheduler = actual
    return actual, delays, now


@pytest.mark.parametrize("failure", ["429", "503", "timeout", "connection"])
async def test_direct_astra_a_exhaustion_falls_back_only_to_b(setup_review, remote_config, failure):
    reviewer, state, scheduler, client = setup_review
    actual, delays, now = with_real_scheduler(reviewer, scheduler, remote_config)
    original = client.post.side_effect

    async def post(url, **kwargs):
        if url.startswith("https://astra.example/"):
            if failure == "timeout":
                raise httpx.ReadTimeout("upstream timeout")
            if failure == "connection":
                raise httpx.ConnectError("offline")
            return httpx.Response(int(failure), request=httpx.Request("POST", url))
        return await original(url, **kwargs)

    client.post.side_effect = post
    report = await reviewer.run(now=NOW)
    assert report.status == "merged" and "astra-b 同级回退" in report.summary
    calls = model_calls(client)
    assert [call.kwargs["json"]["model"] for call in calls] == ["upstream-astra"] * 3 + ["astra-b"]
    assert delays == [20, 60]
    assert len(merges(scheduler)) == 1
    for call in calls[:3]:
        assert call.args[0] == "https://astra.example/v1/chat/completions"
        assert call.kwargs["headers"]["Authorization"] == f"Bearer {remote_config.astra_a_key.get_secret_value()}"
    fallback = calls[-1]
    assert fallback.args[0] == "http://127.0.0.1:4000/v1/chat/completions"
    assert fallback.kwargs["headers"]["Authorization"] == f"Bearer {remote_config.litellm_api_key.get_secret_value()}"
    assert actual.astra_a_policy.path.exists()
    assert actual.channels["sol"].last_dispatch is None


async def test_fallback_disabled_reports_error_after_exactly_three_attempts(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    remote_config.daily_review_fallback_to_astra_b = False
    state.model_status = 503
    actual, delays, _ = with_real_scheduler(reviewer, scheduler, remote_config)
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and not merges(scheduler)
    assert len(model_calls(client)) == 3
    assert delays == [20, 60]
    assert actual.channels["astra-b"].last_dispatch is None
    assert len(notifications(client)) == 2


async def test_fallback_cannot_change_rejection_into_approval(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    state.approved = False
    with_real_scheduler(reviewer, scheduler, remote_config)
    report = await reviewer.run(now=NOW)
    assert report.status == "rejected"
    assert len(model_calls(client)) == 1
    assert model_calls(client)[0].kwargs["json"]["model"] == "upstream-astra"
    assert not merges(scheduler)


async def test_malformed_astra_response_does_not_fallback(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    state.content = "not JSON"
    with_real_scheduler(reviewer, scheduler, remote_config)
    report = await reviewer.run(now=NOW)
    assert report.status == "error" and len(model_calls(client)) == 1
    assert not merges(scheduler)


async def test_existing_cooldown_skips_direct_request_and_uses_b(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    actual, delays, _ = with_real_scheduler(reviewer, scheduler, remote_config)
    actual.astra_a_policy.trip()
    report = await reviewer.run(now=NOW)
    assert report.status == "merged"
    assert [call.kwargs["json"]["model"] for call in model_calls(client)] == ["astra-b"]
    assert not delays


async def test_no_unmerged_commits_does_not_send_even_fallback_or_probe(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    state.recent = ""
    actual, delays, _ = with_real_scheduler(reviewer, scheduler, remote_config)
    actual.astra_a_policy.trip()
    report = await reviewer.run(now=NOW)
    assert report.status == "skipped"
    client.post.assert_not_awaited()
    assert not delays


async def test_old_backlog_is_not_excluded_by_24h_cutoff(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.recent = f"{DEV} change from several days ago\n"
    report = await reviewer.run(now=NOW)
    assert report.status == "merged"
    log_call = next(call for call in scheduler.worktrees.git.call_args_list if call.args[1] == "log")
    assert not any(str(arg).startswith("--since") for arg in log_call.args)
    payload = json.loads(model_calls(client)[0].kwargs["json"]["messages"][1]["content"])
    assert payload["unmerged_commits"] == state.recent


@pytest.mark.parametrize("base", ["https://astra.example", "https://astra.example/v1/", "https://astra.example/v1/chat/completions"])
async def test_direct_api_base_normalization(setup_review, remote_config, base):
    from pydantic import HttpUrl
    reviewer, state, scheduler, client = setup_review
    remote_config.astra_a_api_base = HttpUrl(base)
    assert (await reviewer.run(now=NOW)).status == "merged"
    assert model_calls(client)[0].args[0] == "https://astra.example/v1/chat/completions"


async def test_missing_direct_configuration_fails_without_fallback(setup_review, remote_config):
    reviewer, state, scheduler, client = setup_review
    remote_config.astra_a_api_base = None
    with_real_scheduler(reviewer, scheduler, remote_config)
    assert (await reviewer.run(now=NOW)).status == "error"
    assert not model_calls(client) and not merges(scheduler)


def test_cron_windows_are_shanghai_and_not_health_probes():
    cron = (Path(__file__).resolve().parents[1] / "deploy/crontab.example").read_text()
    assert "CRON_TZ=Asia/Shanghai" in cron
    assert "30 12,16,21 * * *" in cron
    assert "orchestrator.daily_review" in cron
    assert "curl" not in cron


@pytest.mark.parametrize("status", [401, 403])
async def test_direct_access_denied_falls_back_without_retry(setup_review, remote_config, status):
    reviewer, state, scheduler, client = setup_review
    actual, delays, _ = with_real_scheduler(reviewer, scheduler, remote_config)
    original = client.post.side_effect

    async def post(url, **kwargs):
        if url.startswith("https://astra.example/"):
            return httpx.Response(status, request=httpx.Request("POST", url))
        return await original(url, **kwargs)

    client.post.side_effect = post
    report = await reviewer.run(now=NOW)
    assert report.status == "merged" and "astra-b 同级回退" in report.summary
    assert [call.kwargs["json"]["model"] for call in model_calls(client)] == ["upstream-astra", "astra-b"]
    assert not delays and actual.astra_a_policy.path.exists()
    assert actual.channels["sol"].last_dispatch is None
