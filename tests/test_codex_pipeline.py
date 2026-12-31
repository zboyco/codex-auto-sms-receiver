from __future__ import annotations

import json
import multiprocessing
import queue
import threading
import time
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.codex_service import CodexJobManager
from src.codex_worker import worker_main
from src.mailbox_store import MailboxStore


def _settings(tmp_path: Path):
    return SimpleNamespace(
        project_root=Path(__file__).resolve().parents[1],
        data_dir=tmp_path / "data",
        log_dir=tmp_path / "logs",
    )


def _wait_for(predicate, timeout: float = 5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("condition did not become true")


def _mailboxes(tmp_path: Path, count: int = 3):
    store = MailboxStore(tmp_path / "data")
    lines = [f"user{index}@example.com----https://mail.test/{index}" for index in range(count)]
    store.import_text("generic_api", "\n".join(lines))
    return store, [f"user{index}@example.com" for index in range(count)]


def _install_fake_workers(manager, *, handler, worker_count: int):
    """在独立线程中模拟每次派发，允许强制停止后仍收到迟到的回执。"""

    class FakeWorker:
        """普通调度测试不启动进程，进程回收与通道隔离由下方 spawn 测试覆盖。"""

        process = SimpleNamespace(pid=101)

        def dispatch(self, task, responses):
            """发送接单确认后调用测试提供的处理函数。"""
            def run():
                """将处理结果交给所属流水线。"""
                responses.put({"kind": "started", "dispatch_id": task["dispatch_id"]})
                responses.put(handler(task))

            threading.Thread(target=run, daemon=True).start()

        def close(self):
            """保留模拟线程以验证迟到结果不会覆盖已结束的任务。"""

    def ensure_workers(count):
        """按需补充模拟进程。"""
        while len(manager._workers) < min(count, worker_count):
            manager._workers.append(FakeWorker())
        busy = {active["worker"] for active in manager._active_dispatches.values()}
        return [worker for worker in manager._workers if worker not in busy]

    manager._ensure_workers = ensure_workers


def test_pipeline_honors_concurrency_and_retries_only_transient_failures(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    attempts = defaultdict(int)
    active = 0
    maximum_active = 0
    state_lock = threading.Lock()

    def handler(task):
        nonlocal active, maximum_active
        email = task["mailbox"]["email"]
        attempts[email] += 1
        with state_lock:
            active += 1
            maximum_active = max(maximum_active, active)
        try:
            time.sleep(0.04)
            Path(task["log_path"]).parent.mkdir(parents=True, exist_ok=True)
            Path(task["log_path"]).write_text(
                "2026-07-29 01:00:00,000 [INFO] [Codex] 开始授权\n",
                encoding="utf-8",
            )
            if email == emails[0] and attempts[email] == 1:
                return {
                    "dispatch_id": task["dispatch_id"],
                    "job_id": task["job_id"],
                    "attempt": task["attempt"],
                    "error_type": "SSLError",
                    "error": "TLS connect error curl: (35)",
                }
            return {
                "dispatch_id": task["dispatch_id"],
                "job_id": task["job_id"],
                "attempt": task["attempt"],
                "result": {
                    "ok": True,
                    "status": "success",
                    "message": "done",
                    "file_path": str(tmp_path / f"{email}.json"),
                },
            }
        finally:
            with state_lock:
                active -= 1

    _install_fake_workers(manager, handler=handler, worker_count=2)
    pipeline = manager.start_batch(
        emails,
        concurrency=2,
        retry_limit=1,
        retry_backoff_seconds=5,
    )

    def completed_pipeline():
        value = manager.pipeline_overview(pipeline["id"])
        return value if not value["active"] else None

    finished = _wait_for(completed_pipeline, timeout=8)

    assert finished["status"] == "completed"
    assert finished["counts"]["success"] == 3
    assert maximum_active == 2
    assert attempts[emails[0]] == 2
    jobs = {row["email"]: row for row in manager.list_jobs()}
    assert jobs[emails[0]]["attempt"] == 2
    assert "phone_number" not in jobs[emails[0]]
    assert jobs[emails[0]]["has_credential"] is True
    state_text = (tmp_path / "data" / "pipeline-state.json").read_text(encoding="utf-8")
    assert "https://mail.test" not in state_text


def test_reimport_during_login_keeps_new_material_pending(tmp_path: Path):
    """旧任务结束后仍能用新导入的素材运行下一批。"""
    store, emails = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), store)
    manager.availability = lambda: {"available": True, "reason": ""}
    used_urls = []

    def handler(task):
        """模拟任务执行中更新同一邮箱的取码地址。"""
        used_urls.append(task["mailbox"]["code_url"])
        if len(used_urls) == 1:
            store.import_text("code_url", f"{emails[0]}----https://mail.test/reimport")
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {"ok": True, "status": "success", "file_path": str(tmp_path / "demo.json")},
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    for expected in ("pending", "success"):
        pipeline = manager.start_batch(emails)
        _wait_for(lambda: not manager.pipeline_overview(pipeline["id"])["active"])
        assert store.list_accounts()[0]["codex_status"] == expected
    assert used_urls == ["https://mail.test/0", "https://mail.test/reimport"]


def test_reauth_pipeline_skips_phone_mode_and_preserves_phone_state(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    mailbox_store.update_codex(
        emails[0],
        status="success",
        phone_verified=True,
        phone_number="+84123456789",
    )
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda **kwargs: {"available": True, "reason": ""}
    observed = {}

    def handler(task):
        observed.update(reauth=task.get("reauth"), email=task["mailbox"]["email"])
        Path(task["log_path"]).parent.mkdir(parents=True, exist_ok=True)
        Path(task["log_path"]).write_text("credential refreshed", encoding="utf-8")
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {
                "ok": True,
                "status": "success",
                "message": "credential refreshed",
                "file_path": str(tmp_path / "credential.json"),
            },
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(
        emails,
        concurrency=1,
        retry_limit=1,
        reauth=True,
    )

    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        )
    )

    assert finished["status"] == "completed"
    assert finished["mode"] == "credential_reauth"
    assert observed == {"reauth": True, "email": emails[0]}
    job = manager.list_jobs()[0]
    assert job["stage"] == "凭证已刷新"
    saved = mailbox_store.get_secret(email=emails[0])
    assert saved["phone_verified"] is True
    assert saved["phone_number"] == "+84123456789"


def test_pipeline_stop_cancels_queued_but_preserves_running_result(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=2)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    started = threading.Event()
    release = threading.Event()

    def handler(task):
        started.set()
        assert release.wait(timeout=3)
        Path(task["log_path"]).parent.mkdir(parents=True, exist_ok=True)
        Path(task["log_path"]).write_text("completed", encoding="utf-8")
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {
                "ok": True,
                "status": "success",
                "message": "done",
                "file_path": str(tmp_path / "credential.json"),
            },
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, concurrency=1, retry_limit=2)
    assert started.wait(timeout=3)
    assert manager.pause_pipeline(pipeline["id"]) is True
    assert manager.pipeline_overview(pipeline["id"])["status"] == "paused"
    assert manager.stop_pipeline(pipeline["id"]) is True
    release.set()

    def completed_pipeline():
        value = manager.pipeline_overview(pipeline["id"])
        return value if not value["active"] else None

    finished = _wait_for(completed_pipeline)
    assert finished["status"] == "stopped"
    assert finished["counts"]["success"] == 1
    assert finished["counts"]["stopped"] == 1
    assert {row["status"] for row in manager.list_jobs()} == {"success", "stopped"}


def test_pipeline_pause_finishes_inflight_and_resume_dispatches_queue(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=3)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    first_started = threading.Event()
    release_first = threading.Event()
    dispatched: list[str] = []
    dispatch_lock = threading.Lock()

    def handler(task):
        email = task["mailbox"]["email"]
        with dispatch_lock:
            dispatched.append(email)
            position = len(dispatched)
        if position == 1:
            first_started.set()
            assert release_first.wait(timeout=3)
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {
                "ok": True,
                "status": "success",
                "message": "done",
                "file_path": str(tmp_path / f"{email}.json"),
            },
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, concurrency=1)
    assert first_started.wait(timeout=3)

    assert manager.pause_pipeline(pipeline["id"]) is True
    paused = manager.pipeline_overview(pipeline["id"])
    assert paused["status"] == "paused"
    assert paused["active"] is True
    assert paused["counts"]["running"] == 1
    assert paused["counts"]["queued"] == 2
    assert manager.pause_pipeline(pipeline["id"]) is False

    release_first.set()
    _wait_for(lambda: manager.pipeline_overview(pipeline["id"])["counts"]["success"] == 1)
    time.sleep(0.15)
    assert dispatched == [emails[0]]
    persisted = json.loads((tmp_path / "data" / "pipeline-state.json").read_text(encoding="utf-8"))
    assert persisted["pipelines"][pipeline["id"]]["status"] == "paused"

    assert manager.resume_pipeline(pipeline["id"]) is True
    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        )
    )
    assert finished["status"] == "completed"
    assert finished["counts"]["success"] == 3
    assert dispatched == emails
    assert manager.resume_pipeline(pipeline["id"]) is False


def test_active_pipeline_can_scale_concurrency_for_queued_jobs(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=3)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    release = threading.Event()
    started: list[str] = []
    started_lock = threading.Lock()

    def handler(task):
        with started_lock:
            started.append(task["mailbox"]["email"])
        assert release.wait(timeout=3)
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {"ok": True, "status": "success", "message": "done"},
        }

    _install_fake_workers(manager, handler=handler, worker_count=2)
    pipeline = manager.start_batch(emails, concurrency=1)
    _wait_for(lambda: len(started) == 1)

    resized = manager.set_pipeline_concurrency(pipeline["id"], 2)
    assert resized is not None
    assert resized["concurrency"] == 2
    _wait_for(lambda: len(started) == 2)
    assert manager.pipeline_overview(pipeline["id"])["counts"]["running"] == 2
    with pytest.raises(ValueError, match="并发"):
        manager.set_pipeline_concurrency(pipeline["id"], 11)

    release.set()
    _wait_for(lambda: not manager.pipeline_overview(pipeline["id"])["active"])


def test_force_pause_fails_inflight_and_ignores_late_success(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=2)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    first_started = threading.Event()
    release_first = threading.Event()

    def handler(task):
        if task["mailbox"]["email"] == emails[0]:
            first_started.set()
            release_first.wait(timeout=3)
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {"ok": True, "status": "success", "message": "late success"},
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, concurrency=1, retry_limit=2)
    assert first_started.wait(timeout=3)

    paused = manager.force_pause_pipeline(pipeline["id"])
    assert paused is not None
    assert paused["status"] == "paused"
    assert paused["force_paused_count"] == 1
    assert paused["counts"]["failed"] == 1
    assert paused["counts"]["queued"] == 1
    failed_job = next(row for row in manager.list_jobs() if row["email"] == emails[0])
    assert failed_job["failure_code"] == "force_paused"
    assert failed_job["retryable"] is False

    release_first.set()
    time.sleep(0.1)
    failed_job = next(row for row in manager.list_jobs() if row["email"] == emails[0])
    assert failed_job["status"] == "failed"
    assert manager.resume_pipeline(pipeline["id"]) is True
    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        )
    )
    assert finished["counts"]["failed"] == 1
    assert finished["counts"]["success"] == 1


def test_pipeline_rejects_unsafe_limits_and_second_active_batch(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}

    with pytest.raises(ValueError, match="并发"):
        manager.start_batch(emails, concurrency=11)
    with pytest.raises(ValueError, match="失败重试"):
        manager.start_batch(emails, retry_limit=4)

    blocker = threading.Event()

    def handler(task):
        blocker.wait(timeout=3)
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {"ok": False, "status": "failed", "message": "permanent"},
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails)
    _wait_for(lambda: manager.pipeline_overview(pipeline["id"])["counts"].get("running"))
    with pytest.raises(RuntimeError, match="已有流水线"):
        manager.start_batch(emails)
    blocker.set()


def test_pipeline_concurrency_limit_defaults_to_ten_and_is_configurable(
    monkeypatch, tmp_path: Path
):
    mailbox_store, _ = _mailboxes(tmp_path, count=1)
    monkeypatch.delenv("CODEX_PIPELINE_MAX_CONCURRENCY", raising=False)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)

    assert manager.runtime_config()["pipeline_max_concurrency"] == 10
    monkeypatch.setenv("CODEX_PIPELINE_MAX_CONCURRENCY", "12")
    assert manager.runtime_config()["pipeline_max_concurrency"] == 12
    monkeypatch.setenv("CODEX_PIPELINE_MAX_CONCURRENCY", "99")
    assert manager.runtime_config()["pipeline_max_concurrency"] == 20


def test_success_callback_receives_email_and_credential_path_once(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    credential_path = tmp_path / "credential.json"
    callbacks = []
    manager.set_success_callback(lambda email, path: callbacks.append((email, path)))

    def handler(task):
        credential_path.write_text("{}", encoding="utf-8")
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {
                "ok": True,
                "status": "success",
                "message": "done",
                "file_path": str(credential_path),
            },
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, concurrency=1)
    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        )
    )

    assert finished["counts"]["success"] == 1
    assert callbacks == [(emails[0], str(credential_path))]


def test_success_callback_error_does_not_change_job_success(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}

    def broken_callback(_email, _path):
        raise RuntimeError("fixture callback failure")

    manager.set_success_callback(broken_callback)

    def handler(task):
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {
                "ok": True,
                "status": "success",
                "message": "done",
                "file_path": str(tmp_path / "credential.json"),
            },
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, concurrency=1)
    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        )
    )

    assert finished["counts"]["success"] == 1
    assert manager.list_jobs()[0]["status"] == "success"


def test_generic_mailbox_timeouts_and_proxy_errors_are_retryable(tmp_path: Path):
    mailbox_store, _ = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)

    assert manager._failure_info(
        "GenericApiMailError: 等待通用 API 验证码超时；HTTP 200 但未提取到验证码"
    ) == ("mailbox_otp_timeout", True, 15)
    assert manager._failure_info(
        "GenericApiMailError: 网络请求失败（ProxyError）"
    ) == ("transient_network", True, 30)
    assert manager._failure_info(
        "任务执行超时：单次执行超过 600 秒，已终止本轮并释放执行槽位"
    ) == ("task_timeout", True, 15)


def test_pipeline_hard_timeout_finishes_stuck_attempt(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    manager.availability = lambda: {"available": True, "reason": ""}
    manager._attempt_timeout_seconds = lambda: 1
    release = threading.Event()

    def handler(task):
        release.wait(timeout=3)
        return {
            "dispatch_id": task["dispatch_id"],
            "job_id": task["job_id"],
            "attempt": task["attempt"],
            "result": {"ok": True, "status": "success", "message": "late result"},
        }

    _install_fake_workers(manager, handler=handler, worker_count=1)
    pipeline = manager.start_batch(emails, retry_limit=0)
    finished = _wait_for(
        lambda: (
            value
            if not (value := manager.pipeline_overview(pipeline["id"]))["active"]
            else None
        ),
        timeout=4,
    )
    release.set()

    assert finished["counts"]["failed"] == 1
    job = manager.list_jobs()[0]
    assert job["failure_code"] == "task_timeout"
    assert job["attempt_deadline_at"] is None
    assert job["attempt_finished_at"]


def test_isolated_worker_process_starts_and_stops_cleanly(tmp_path: Path):
    context = multiprocessing.get_context("spawn")
    task_queue = context.Queue()
    result_queue = context.Queue()
    process = context.Process(
        target=worker_main,
        args=(_settings(tmp_path), task_queue, result_queue),
    )
    process.start()
    task_queue.put(None)
    process.join(timeout=10)
    if process.is_alive():
        process.terminate()
        process.join(timeout=5)
    assert process.exitcode == 0


def test_pipeline_state_recovers_interrupted_jobs_after_restart(tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    state = {
        "version": 1,
        "pipelines": {
            "pipeline-old": {
                "id": "pipeline-old",
                "status": "running",
                "concurrency": 1,
                "retry_limit": 1,
                "job_ids": ["job-old"],
                "created_at": "2026-07-29T00:00:00+00:00",
            }
        },
        "jobs": {
            "job-old": {
                "id": "job-old",
                "pipeline_id": "pipeline-old",
                "email": emails[0],
                "status": "running",
                "created_at": "2026-07-29T00:00:00+00:00",
                "log_paths": [],
            }
        },
    }
    path = tmp_path / "data" / "pipeline-state.json"
    path.write_text(json.dumps(state), encoding="utf-8")

    manager = CodexJobManager(_settings(tmp_path), mailbox_store)

    assert manager.pipeline_overview("pipeline-old")["status"] == "interrupted"
    job = manager.list_jobs()[0]
    assert job["status"] == "failed"
    assert job["failure_code"] == "service_restarted"
    assert mailbox_store.list_accounts()[0]["codex_status"] == "failed"


def test_paused_pipeline_survives_restart_and_can_be_resumed(monkeypatch, tmp_path: Path):
    mailbox_store, emails = _mailboxes(tmp_path, count=1)
    state = {
        "version": 1,
        "pipelines": {
            "pipeline-paused": {
                "id": "pipeline-paused",
                "status": "paused",
                "pause_requested": True,
                "concurrency": 1,
                "retry_limit": 1,
                "job_ids": ["job-paused"],
                "created_at": "2026-07-29T00:00:00+00:00",
            }
        },
        "jobs": {
            "job-paused": {
                "id": "job-paused",
                "pipeline_id": "pipeline-paused",
                "email": emails[0],
                "status": "running",
                "attempt": 1,
                "max_attempts": 2,
                "created_at": "2026-07-29T00:00:00+00:00",
                "log_paths": [],
            }
        },
    }
    path = tmp_path / "data" / "pipeline-state.json"
    path.write_text(json.dumps(state), encoding="utf-8")
    launched = []
    monkeypatch.setattr(CodexJobManager, "_ensure_workers", lambda self, count: None)
    monkeypatch.setattr(
        CodexJobManager,
        "_launch_pipeline_thread",
        lambda self, pipeline_id, mailboxes: launched.append((pipeline_id, mailboxes)),
    )

    manager = CodexJobManager(_settings(tmp_path), mailbox_store)

    assert manager.pipeline_overview("pipeline-paused")["status"] == "paused"
    job = manager.list_jobs()[0]
    assert job["status"] == "retry_wait"
    assert job["failure_code"] == "service_restarted_paused"
    assert launched[0][0] == "pipeline-paused"
    assert launched[0][1]["job-paused"]["email"] == emails[0]


def test_public_job_ignores_deleted_or_outside_log_paths(tmp_path: Path):
    mailbox_store, _ = _mailboxes(tmp_path, count=1)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    existing = log_dir / "codex-account-task.log"
    existing.write_text("safe log", encoding="utf-8")
    outside = tmp_path / "outside.log"
    outside.write_text("outside", encoding="utf-8")

    public = manager._public_job(
        {
            "id": "job-old",
            "message": "done",
            "log_path": str(log_dir / "deleted.log"),
            "log_paths": [str(existing), str(existing), str(outside)],
        }
    )

    assert public["has_log"] is True
    assert public["log_count"] == 1
    assert "log_path" not in public
    assert "log_paths" not in public

    existing.unlink()
    public = manager._public_job(
        {
            "id": "job-old",
            "message": "done",
            "log_path": str(existing),
            "log_paths": [str(outside)],
        }
    )
    assert public["has_log"] is False
    assert public["log_count"] == 0


def test_worker_startup_timeout_defaults_to_60_and_is_configurable(
    monkeypatch, tmp_path: Path
):
    mailbox_store, _ = _mailboxes(tmp_path, count=1)
    monkeypatch.delenv("CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", raising=False)
    manager = CodexJobManager(_settings(tmp_path), mailbox_store)

    assert manager.runtime_config()["pipeline_worker_startup_timeout_seconds"] == 60
    monkeypatch.setenv("CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", "90")
    assert manager.runtime_config()["pipeline_worker_startup_timeout_seconds"] == 90
    monkeypatch.setenv("CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", "5")
    assert manager.runtime_config()["pipeline_worker_startup_timeout_seconds"] == 15
    monkeypatch.setenv("CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", "999")
    assert manager.runtime_config()["pipeline_worker_startup_timeout_seconds"] == 300


def test_isolated_worker_logs_and_sends_started_before_upstream_imports(
    monkeypatch, tmp_path: Path
):
    import src.codex_worker as codex_worker

    events: list[str] = []

    def fake_run_codex_only(settings, mailbox, *, reauth=False):
        events.append("run_codex_only")
        raise RuntimeError("boom during upstream import")

    monkeypatch.setattr(codex_worker, "run_codex_only", fake_run_codex_only)
    task_queue: queue.Queue = queue.Queue()
    result_queue: queue.Queue = queue.Queue()
    log_path = tmp_path / "logs" / "worker-startup.log"
    task_queue.put(
        {
            "dispatch_id": "d1",
            "job_id": "j1",
            "attempt": 1,
            "mailbox": {"email": "user@example.com", "source": "generic_api"},
            "log_path": str(log_path),
        }
    )
    task_queue.put(None)

    worker_main(_settings(tmp_path), task_queue, result_queue)

    messages = []
    while not result_queue.empty():
        messages.append(result_queue.get_nowait())
    assert events == ["run_codex_only"]
    assert messages[0]["kind"] == "started"
    assert messages[1]["error_type"] == "RuntimeError"
    assert "boom during upstream import" in messages[1]["error"]
    log_text = log_path.read_text(encoding="utf-8")
    assert "Pipeline worker start:" in log_text
    assert "boom during upstream import" in log_text


def _offline_totp_worker(settings, channel):
    """保留真实进程与消息通道，只替换上游网络登录。"""
    from src import codex_worker

    def login(settings, mailbox, *, reauth, manual_email_otp):
        """两个账号接受不同的模拟码，错误时在同一进程中再次等待。"""
        email = mailbox["email"]
        expected = "027491" if email.startswith("one@") else "160873"
        for _ in range(3):
            if manual_email_otp(email, after_ts=time.time()) == expected:
                return {"status": "success", "ok": True}
        return {"status": "failed", "ok": False}

    codex_worker.run_codex_only = login
    worker_main(settings, channel)


@pytest.fixture
def otp_pipeline(tmp_path, monkeypatch):
    """在临时目录启动带控制台认证的离线登录服务，测试后关闭子进程。"""
    from src import codex_worker
    from src.webapp import create_app

    monkeypatch.setattr(codex_worker, "worker_main", _offline_totp_worker)
    monkeypatch.setenv("WEBUI_AUTH_CODE", "test-console")
    settings = _settings(tmp_path)
    settings.project_root = tmp_path
    settings.host = "127.0.0.1"
    settings.browser_executable = None
    app = create_app(settings)
    manager = app.extensions["codex_manager"]
    manager.availability = lambda: {"available": True, "reason": ""}
    manager.mailbox_store.import_text("password_totp", "\n".join(
        f"{name}@example.com----test-only----JBSWY3DPEHPK3PXP" for name in ("one", "two")
    ))
    try:
        yield app.test_client(), manager
    finally:
        for thread in manager._pipeline_threads.values():
            thread.join(timeout=4)
        for worker in manager._workers:
            worker.close()


def _stalled_worker(settings, channel):
    """模拟进程已创建但一直没有接收任务，管道和进程均为真实对象。"""
    time.sleep(60)


def _finish_offline_job(manager, email):
    """通过正常的验证码入口完成指定离线任务。"""
    job = _wait_for(lambda: next(
        (j for j in manager.list_jobs() if j["email"] == email and j.get("email_otp_request_id")), None
    ))
    code = "027491" if email.startswith("one@") else "160873"
    assert manager.submit_email_otp(job["id"], job["email_otp_request_id"], code)
    _wait_for(lambda: manager.latest_job_for_email(email)["status"] == "success")


def test_startup_stall_replaces_only_assigned_worker_and_retries(otp_pipeline, monkeypatch):
    """未接单的进程超时后自动换管道重试，另一进程保留原有验证码请求。"""
    from src import codex_worker

    _, manager = otp_pipeline
    monkeypatch.setenv("PROXY_POOL", "http://proxy.test:8080")
    with monkeypatch.context() as patch:
        patch.setattr(codex_worker, "worker_main", _stalled_worker)
        manager._ensure_workers(1)
    stalled = manager._workers[0]
    manager._worker_startup_timeout_seconds = lambda: 2
    manager.start_batch(["one@example.com", "two@example.com"], concurrency=2, retry_limit=1)
    waiting = _wait_for(lambda: next(
        (j for j in manager.list_jobs() if j.get("email_otp_request_id")), None
    ))
    retry = _wait_for(lambda: next(
        (j for j in manager.list_jobs() if j["status"] == "retry_wait"), None
    ))
    assert retry["failure_code"] == "task_timeout"
    assert "已自动重建进程重试" not in retry["message"]
    assert not retry["has_log"]
    assert stalled.channel.closed and not stalled.reader.is_alive()
    assert manager.proxy_health_snapshot()[0]["failures"] == 0
    with manager._lock:
        # 仅跳过退避等待，仍然走正常的重试派发路径。
        manager._jobs[retry["id"]]["next_retry_at"] = None
    _finish_offline_job(manager, retry["email"])
    assert manager.latest_job_for_email(retry["email"])["attempt"] == 2
    assert manager.latest_job_for_email(waiting["email"])["email_otp_request_id"] == waiting["email_otp_request_id"]
    _finish_offline_job(manager, waiting["email"])
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    assert manager.pipeline_overview()["counts"]["success"] == 2


@pytest.mark.parametrize("action", ["force_pause", "double_stop"])
def test_forced_recycle_keeps_idle_worker_usable(otp_pipeline, action):
    """复现池内一忙一闲时的强制回收，同一服务继续处理后续任务。"""
    _, manager = otp_pipeline
    manager._ensure_workers(2)
    pipeline = manager.start_batch(["one@example.com", "two@example.com"], concurrency=1)
    request_id = _wait_for(lambda: manager.latest_job_for_email("one@example.com").get("email_otp_request_id"))
    with manager._lock:
        active = next(iter(manager._active_dispatches.values()))
        busy = active["worker"]
        idle = next(worker for worker in manager._workers if worker is not busy)
        if action == "force_pause":
            assert manager.force_pause_pipeline(pipeline["id"])["counts"]["queued"] == 1
            assert manager.resume_pipeline(pipeline["id"])
        else:
            assert manager.stop_pipeline(pipeline["id"])
            assert manager.stop_pipeline(pipeline["id"])
            manager.start_batch(["two@example.com"])
    assert busy.channel.closed and not busy.reader.is_alive()
    assert not manager.submit_email_otp(active["job_id"], request_id, "027491")
    _finish_offline_job(manager, "two@example.com")
    assert idle.process.is_alive() and idle.reader is not None
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    expected = "failed" if action == "force_pause" else "stopped"
    assert manager.latest_job_for_email("one@example.com")["status"] == expected


@pytest.mark.parametrize("failure", ["log_directory", "exit"])
def test_worker_failure_does_not_block_next_batch(otp_pipeline, failure, tmp_path):
    """日志初始化失败、接单后进程消失均立即结算，下一批无需重启服务。"""
    _, manager = otp_pipeline
    if failure == "log_directory":
        invalid = tmp_path / "invalid-log-dir"
        invalid.write_text("blocked", encoding="utf-8")
        manager._log_dir = invalid
    manager.start_batch(["one@example.com"], retry_limit=0)
    if failure == "exit":
        _wait_for(lambda: manager.list_jobs()[0].get("email_otp_request_id"))
        manager._workers[0].process.terminate()
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    failed = manager.list_jobs()[0]
    assert failed["failure_code"] == "worker_unavailable"
    assert failed["status"] == "failed" and failed["attempt"] == 1
    assert "重试" not in failed["message"]
    assert not manager._workers
    manager._log_dir = tmp_path / "logs"
    manager.start_batch(["two@example.com"])
    _finish_offline_job(manager, "two@example.com")


@pytest.mark.parametrize("failures", [1, 3])
def test_failed_replacement_preserves_pending_jobs(otp_pipeline, monkeypatch, failures):
    """模拟补充进程时系统资源不足，瞬时故障自动恢复，持续故障允许手动继续。"""
    _, manager = otp_pipeline
    pipeline = manager.start_batch(["one@example.com", "two@example.com"])
    _wait_for(lambda: manager.latest_job_for_email("one@example.com").get("email_otp_request_id"))
    original_pipe = manager._mp_context.Pipe
    attempts = 0

    def flaky_pipe(*args, **kwargs):
        """按指定次数模拟新管道创建失败。"""
        nonlocal attempts
        attempts += 1
        if attempts <= failures:
            raise OSError("simulated resource exhaustion")
        return original_pipe(*args, **kwargs)

    monkeypatch.setattr(manager._mp_context, "Pipe", flaky_pipe)
    manager._workers[0].process.terminate()
    if failures == 3:
        _wait_for(lambda: manager.pipeline_overview()["status"] == "paused", timeout=7)
        assert "Worker" in manager.pipeline_overview()["circuit_breaker_reason"]
        assert manager.latest_job_for_email("two@example.com")["attempt"] == 0
        assert manager.resume_pipeline(pipeline["id"])
    _finish_offline_job(manager, "two@example.com")
    assert attempts == failures + 1
    assert manager.latest_job_for_email("two@example.com")["attempt"] == 1


def test_cancel_email_login_only_stops_matching_request_and_frees_slot(otp_pipeline):
    """单行取消立即释放并发槽位，保留另一行的会话，过期请求不能操作新一轮。"""
    client, manager = otp_pipeline
    manager.mailbox_store.import_text("password_totp", "three@example.com----test-only----JBSWY3DPEHPK3PXP")
    manager.start_batch(["one@example.com", "two@example.com", "three@example.com"], concurrency=2, retry_limit=2)
    _wait_for(lambda: sum(bool(job.get("email_otp_request_id")) for job in manager.list_jobs()) == 2)
    one = manager.latest_job_for_email("one@example.com")
    two = manager.latest_job_for_email("two@example.com")
    assert manager.latest_job_for_email("three@example.com")["status"] == "queued"
    path = f"/api/codex-jobs/{one['id']}/stop"
    old = {"request_id": one["email_otp_request_id"]}
    assert client.post(path, json=old).status_code == 401
    client.post("/login", json={"password": "test-console"})
    assert client.post(path, json={"request_id": None}).status_code == 400
    assert client.post(path, json={"request_id": two["email_otp_request_id"]}).status_code == 409
    assert manager.submit_email_otp(one["id"], old["request_id"], "000000")
    _wait_for(lambda: manager.latest_job_for_email(one["email"]).get("email_otp_request_id") not in (
        "", None, old["request_id"]
    ))
    assert client.post(path, json=old).status_code == 409
    current = {"request_id": manager.latest_job_for_email(one["email"])["email_otp_request_id"]}
    assert client.post(path, json=current).status_code == 200
    stopped = manager.latest_job_for_email(one["email"])
    assert stopped["status"] == "stopped" and stopped["stage"] == "已取消登录"
    assert not stopped.get("email_otp_request_id") and not stopped["retryable"]
    assert stopped["attempt"] == 1 and stopped["next_retry_at"] is None
    assert client.post(path, json=current).status_code == 409
    assert not manager.submit_email_otp(one["id"], current["request_id"], "027491")
    _finish_offline_job(manager, "three@example.com")
    assert manager.latest_job_for_email(two["email"])["email_otp_request_id"] == two["email_otp_request_id"]
    _finish_offline_job(manager, two["email"])
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    counts = manager.pipeline_overview()["counts"]
    assert counts["stopped"] == 1 and counts["success"] == 2


def test_email_otp_is_bound_to_one_job_and_one_request(otp_pipeline, tmp_path):
    """并发时拒绝串号、重复和过期输入，轮询可拿到新请求，状态文件和日志不含验证码。"""
    client, manager = otp_pipeline
    manager.start_batch(["one@example.com", "two@example.com"], concurrency=2)
    _wait_for(lambda: sum(bool(job.get("email_otp_request_id")) for job in manager.list_jobs()) == 2)
    url = "/api/codex-jobs/{}/email-otp"
    assert client.post(url.format("unknown"), json={}).status_code == 401
    client.post("/login", json={"password": "test-console"})
    before = client.get("/api/overview")
    jobs = {a["email"]: a["recent_task"] for a in before.get_json()["accounts"]}
    one, two = jobs["one@example.com"], jobs["two@example.com"]
    path = url.format(one["id"])
    request_id = one["email_otp_request_id"]
    payload = {"request_id": request_id, "code": "027491"}
    assert client.post(url.format(two["id"]), json=payload).status_code == 409
    for invalid in ["12345", "1234567", "１２３４５６", "abc123", 123456, None]:
        assert client.post(path, json=dict(payload, code=invalid)).status_code == 400
    assert client.post(path, json=dict(payload, code="931058")).status_code == 202
    _wait_for(lambda: manager.latest_job_for_email(one["email"]).get("email_otp_request_id") not in ("", None, request_id))
    after = client.get("/api/status", headers={"If-None-Match": before.headers["ETag"]})
    assert after.status_code == 200
    updated = next(j for j in after.get_json()["active_jobs"] if j["id"] == one["id"])
    assert "重新输入" in updated["stage"]
    assert client.post(path, json=payload).status_code == 409
    payload["request_id"] = updated["email_otp_request_id"]
    assert client.post(path, json=payload).status_code == 202
    assert client.post(path, json=payload).status_code == 409
    _wait_for(lambda: manager.latest_job_for_email(one["email"])["status"] == "success")
    assert manager.latest_job_for_email(two["email"])["email_otp_request_id"] == two["email_otp_request_id"]
    assert client.post(url.format(two["id"]), json={
        "request_id": two["email_otp_request_id"], "code": "160873",
    }).status_code == 202
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    assert manager.pipeline_overview()["counts"]["success"] == 2
    state = (tmp_path / "data" / "pipeline-state.json").read_text()
    assert "email_otp_request_id" not in state
    logs = "".join(path.read_text() for path in (tmp_path / "logs").glob("*.log"))
    public = client.get("/api/overview").get_data(as_text=True)
    for code in ("027491", "160873", "931058"):
        assert code not in state + logs + public


@pytest.mark.parametrize("stop", ["job", "pipeline", "timeout"])
def test_waiting_otp_request_expires_on_stop_or_timeout(otp_pipeline, stop):
    """等待输入也受停止操作和任务总时限约束。"""
    _, manager = otp_pipeline
    if stop == "timeout":
        manager._attempt_timeout_seconds = lambda: 2
    pipeline = manager.start_batch(["one@example.com"], retry_limit=1)
    request_id = _wait_for(lambda: manager.list_jobs()[0].get("email_otp_request_id"))
    job_id = manager.list_jobs()[0]["id"]
    if stop == "job":
        assert manager.stop(job_id)
    if stop == "pipeline":
        assert manager.stop_pipeline(pipeline["id"])
    _wait_for(lambda: not manager.pipeline_overview()["active"])
    assert not manager.submit_email_otp(job_id, request_id, "027491")
    assert manager.list_jobs()[0]["status"] == ("failed" if stop == "timeout" else "stopped")
    if stop == "timeout":
        assert manager.list_jobs()[0]["failure_code"] == "manual_email_otp_timeout"
