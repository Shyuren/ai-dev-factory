"""午间终审测试：所有 Git 和 HTTP 调用均使用 Mock。"""

from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from orchestrator.daily_review import DailyReviewer, send_report
from orchestrator.scheduler import CommandError, ProcessResult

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
    assert request.args[0] == "http://127.0.0.1:4000/v1/chat/completions"
    assert request.kwargs["headers"]["Authorization"] == f"Bearer {remote_config.litellm_api_key.get_secret_value()}"
    assert request.kwargs["json"]["model"] == "astra-a"
    for secret in (remote_config.astra_a_key, remote_config.astra_b_key, remote_config.sol_key):
        assert secret.get_secret_value() not in json.dumps(request.kwargs)
    payload = json.loads(request.kwargs["json"]["messages"][1]["content"])
    assert payload["full_diff"] == state.diff and "older backlog" in payload["full_diff"]
    assert payload["dev_spec"] == state.spec
    assert "Do not weaken security" in payload["approved_main_spec"]
    git_calls = [call.args[1:] for call in scheduler.worktrees.git.call_args_list]
    assert ("log", "--since=2026-12-07T17:30:00+00:00", "--until=2026-12-08T17:30:00+00:00",
            "--format=%H %s", f"{MAIN}..{DEV}", "--") in git_calls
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


async def test_no_recent_commits_skips_model_and_merge_but_sends_report(setup_review):
    reviewer, state, scheduler, client = setup_review
    state.recent = ""
    report = await reviewer.run(now=NOW)
    assert report.status == "skipped"
    assert not model_calls(client) and not merges(scheduler)
    assert len(notifications(client)) == 2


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
