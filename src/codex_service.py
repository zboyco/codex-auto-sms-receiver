from __future__ import annotations

import importlib.util
import json
import logging
import multiprocessing
import os
import queue
import threading
import time
import uuid
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Any, Callable, Iterable

from .artifact_store import _redact_log_text
from .mailbox_store import MailboxStore
from .notifier import alert_config_snapshot, send_webhook_alert
from .settings import Settings
from .upstream_location import resolve_upstream_root


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _after(seconds: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=max(0, seconds))).isoformat()


def _parse_time(value: Any) -> float:
    try:
        return datetime.fromisoformat(str(value or "").replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return 0.0


_DOTENV_CACHE_LOCK = threading.Lock()
_DOTENV_CACHE: dict[str, tuple[tuple[int, int] | None, dict[str, str | None]]] = {}


def _project_env(project_root: Path, name: str, default: str = "") -> str:
    """Read a setting from the process first, then the receiver .env file."""
    value = os.getenv(name)
    if value not in (None, ""):
        return str(value)
    try:
        env_path = Path(project_root) / ".env"
        cache_key = str(env_path)
        try:
            st = env_path.stat()
            sig: tuple[int, int] | None = (st.st_mtime_ns, st.st_size)
        except OSError:
            sig = None
        with _DOTENV_CACHE_LOCK:
            cached = _DOTENV_CACHE.get(cache_key)
        if cached is not None and cached[0] == sig:
            loaded = cached[1]
        elif sig is None:
            loaded = {}
            with _DOTENV_CACHE_LOCK:
                _DOTENV_CACHE[cache_key] = (None, loaded)
        else:
            from dotenv import dotenv_values

            loaded = dict(dotenv_values(env_path))
            with _DOTENV_CACHE_LOCK:
                _DOTENV_CACHE[cache_key] = (sig, loaded)
        raw = loaded.get(name)
        if raw not in (None, ""):
            return str(raw)
    except Exception:
        pass
    return default


@dataclass(eq=False)
class _Worker:
    """进程与管道一起创建和回收，同一时间只允许一个派发占用。"""

    process: multiprocessing.Process
    channel: Connection
    reader: threading.Thread | None = None

    def dispatch(self, task: dict, responses: queue.Queue) -> None:
        """在调度锁之外收发数据，子进程卡在启动阶段时大消息也不会阻塞超时检测。"""
        self.reader = threading.Thread(
            target=self._exchange, args=(task, responses),
            name=f"codex-dispatch-{task['dispatch_id'][:8]}", daemon=True,
        )
        try:
            self.reader.start()
        except (OSError, RuntimeError) as exc:
            self.reader = None
            responses.put({
                "dispatch_id": task["dispatch_id"],
                "worker_error": True,
                "error_type": type(exc).__name__,
                "error": "无法启动 Worker 通信线程，请检查系统可用资源",
            })

    def _exchange(self, task: dict, responses: queue.Queue) -> None:
        """只向本次流水线的进程内队列转发回执，断开管道时立即结束本轮。"""
        dispatch_id = task["dispatch_id"]
        try:
            self.channel.send(task)
            while True:
                response = self.channel.recv()
                if not isinstance(response, dict) or response.get("dispatch_id") != dispatch_id:
                    raise ValueError("Worker 回执与派发不匹配")
                responses.put(response)
                if response.get("kind") not in {"started", "stage", "email_otp_required"}:
                    return
        except (EOFError, OSError, ValueError, TypeError) as exc:
            responses.put({
                "dispatch_id": dispatch_id,
                "worker_error": True,
                "error_type": type(exc).__name__,
                "error": "Worker 进程退出或通信中断，本轮已结束",
            })

    def close(self) -> None:
        """先结束子进程以唤醒阻塞的收发线程，再释放本进程的管道和进程句柄。"""
        if self.process.is_alive():
            self.process.terminate()
            self.process.join(timeout=2)
            if self.process.is_alive():
                self.process.kill()
                self.process.join(timeout=2)
        if self.reader is not None:
            self.reader.join(timeout=1)
        self.channel.close()
        if not self.process.is_alive():
            self.process.close()


class CodexJobManager:
    """Persistent batch scheduler for existing-account Codex OAuth jobs."""

    _ACTIVE_JOBS = {"queued", "running", "retry_wait"}
    _TERMINAL_JOBS = {"success", "failed", "stopped", "deactivated", "skipped"}
    _ACTIVE_PIPELINES = {"queued", "running", "paused", "stopping"}
    _MAX_CONCURRENCY = 10
    _MAX_RETRY_LIMIT = 3
    _MAX_BATCH_SIZE = 200
    _DEFAULT_ATTEMPT_TIMEOUT_SECONDS = 600
    _DEFAULT_WORKER_STARTUP_TIMEOUT_SECONDS = 60

    def __init__(self, settings: Settings, mailbox_store: MailboxStore):
        self.settings = settings
        self.mailbox_store = mailbox_store
        self.upstream_root = resolve_upstream_root(settings.project_root)
        self._jobs: dict[str, dict[str, Any]] = {}
        self._pipelines: dict[str, dict[str, Any]] = {}
        self._lock = threading.RLock()
        self._data_dir = Path(getattr(settings, "data_dir", mailbox_store.data_dir))
        self._log_dir = Path(getattr(settings, "log_dir", settings.project_root / "logs"))
        self._state_path = self._data_dir / "pipeline-state.json"
        self._mp_context = multiprocessing.get_context("spawn")
        self._workers: list[_Worker] = []
        self._active_dispatches: dict[str, dict[str, Any]] = {}
        self._pipeline_threads: dict[str, threading.Thread] = {}
        self._pipeline_mailboxes: dict[str, dict[str, dict[str, Any]]] = {}
        self._success_callback: Callable[[str, str | None], None] | None = None
        from .proxy_health import ProxyHealthRouter

        self._proxy_router = ProxyHealthRouter()
        self._load_state()
        self._recover_interrupted()

    def set_success_callback(
        self, callback: Callable[[str, str | None], None] | None
    ) -> None:
        """Register a non-blocking callback for newly saved OAuth credentials."""

        self._success_callback = callback

    def availability(self, *, reauth: bool = False) -> dict:
        """首次登录和凭证刷新共用检查，保留 reauth 参数以兼容已有调用方。"""
        if not (self.upstream_root / "core" / "codex_oauth.py").is_file():
            return {"available": False, "reason": "未找到原项目 core/codex_oauth.py"}
        missing = [name for name in ("curl_cffi", "Crypto", "pyotp") if importlib.util.find_spec(name) is None]
        if missing:
            return {"available": False, "reason": "缺少依赖：" + ", ".join(missing)}
        driver = _project_env(self.settings.project_root, "CODEX_OAUTH_DRIVER", "protocol").strip().lower()
        auth_source = _project_env(self.settings.project_root, "CODEX_AUTH_URL_SOURCE", "local").strip().lower()
        if driver not in {"protocol", "api", "http", "roxy", "roxybrowser", "fingerprint", "browser", "cloak", "cloakbrowser"}:
            return {"available": False, "reason": f"不支持的 OAuth 驱动：{driver}"}
        if auth_source == "cpa" and not _project_env(self.settings.project_root, "CPA_MANAGEMENT_KEY").strip():
            return {"available": False, "reason": "CPA 模式缺少 CPA_MANAGEMENT_KEY"}
        return {"available": True, "reason": ""}

    def runtime_config(self) -> dict:
        """返回控制台展示所需的登录驱动和任务限制。"""
        return {
            "driver": _project_env(self.settings.project_root, "CODEX_OAUTH_DRIVER", "protocol"),
            "auth_source": _project_env(self.settings.project_root, "CODEX_AUTH_URL_SOURCE", "local") or "local",
            "outlook_fetch_mode": os.getenv("OUTLOOK_FETCH_MODE", "direct") or "direct",
            "pipeline_max_concurrency": self._max_concurrency(),
            "pipeline_max_retries": self._MAX_RETRY_LIMIT,
            "pipeline_attempt_timeout_seconds": self._attempt_timeout_seconds(),
            "pipeline_worker_startup_timeout_seconds": self._worker_startup_timeout_seconds(),
        }

    def _worker_startup_timeout_seconds(self) -> int:
        """Return how long to wait for a dispatched worker's 'started' handshake."""

        raw = os.getenv("CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", "") or _project_env(
            self.settings.project_root, "CODEX_WORKER_STARTUP_TIMEOUT_SECONDS", ""
        )
        try:
            value = int(raw or self._DEFAULT_WORKER_STARTUP_TIMEOUT_SECONDS)
        except (TypeError, ValueError):
            value = self._DEFAULT_WORKER_STARTUP_TIMEOUT_SECONDS
        return max(15, min(300, value))

    def _attempt_timeout_seconds(self) -> int:
        """Return the hard deadline for one dispatched worker attempt."""

        try:
            value = int(os.getenv("CODEX_JOB_TIMEOUT_SECONDS", "") or self._DEFAULT_ATTEMPT_TIMEOUT_SECONDS)
        except (TypeError, ValueError):
            value = self._DEFAULT_ATTEMPT_TIMEOUT_SECONDS
        return max(120, min(3600, value))

    def _max_concurrency(self) -> int:
        """Return the configured worker ceiling while keeping resource use bounded."""

        try:
            value = int(os.getenv("CODEX_PIPELINE_MAX_CONCURRENCY", "") or self._MAX_CONCURRENCY)
        except (TypeError, ValueError):
            value = self._MAX_CONCURRENCY
        return max(1, min(20, value))

    @staticmethod
    def _otp_ready(mailbox: dict[str, Any]) -> bool:
        if mailbox.get("source") in {"generic_api", "code_url"}:
            return bool(str(mailbox.get("code_url") or "").strip())
        if mailbox.get("source") == "password_totp":
            return bool(
                str(mailbox.get("password") or "").strip()
                and str(mailbox.get("totp_secret") or "").strip()
            )
        return bool(str(mailbox.get("client_id") or "").strip() and str(mailbox.get("refresh_token") or "").strip())

    def _load_state(self) -> None:
        if not self._state_path.is_file():
            return
        try:
            payload = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if not isinstance(payload, dict):
            return
        jobs = payload.get("jobs")
        pipelines = payload.get("pipelines")
        if isinstance(jobs, dict):
            self._jobs = {str(key): value for key, value in jobs.items() if isinstance(value, dict)}
        if isinstance(pipelines, dict):
            self._pipelines = {
                str(key): value for key, value in pipelines.items() if isinstance(value, dict)
            }

    def _persist_locked(self) -> None:
        self._data_dir.mkdir(parents=True, exist_ok=True)
        temporary = self._data_dir / f".{self._state_path.name}.{uuid.uuid4().hex}.tmp"
        payload = {"version": 1, "pipelines": self._pipelines, "jobs": self._jobs}
        with temporary.open("x", encoding="utf-8", newline="\n") as handle:
            json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self._state_path)

    def _update_mailbox_status(
        self, job: dict[str, Any], *, status: str, message: str, credential_path: str | None = None
    ) -> None:
        """仅回写任务入队时的素材，兼容未记录导入时间的旧任务。"""
        self.mailbox_store.update_codex(
            str(job.get("email") or ""),
            status=status,
            message=message,
            credential_path=credential_path,
            expected_imported_at=job.get("mailbox_imported_at"),
        )

    def _recover_interrupted(self) -> None:
        changed = False
        restarted_jobs: dict[str, dict[str, Any]] = {}
        paused_to_restore: list[tuple[str, int, dict[str, dict[str, Any]]]] = []
        with self._lock:
            paused_pipeline_ids = {
                str(pipeline_id)
                for pipeline_id, pipeline in self._pipelines.items()
                if str(pipeline.get("status") or "") == "paused"
            }
            for job in self._jobs.values():
                status = str(job.get("status") or "")
                pipeline_id = str(job.get("pipeline_id") or "")
                if pipeline_id in paused_pipeline_ids and status in self._ACTIVE_JOBS:
                    if status == "running":
                        job.update(
                            status="retry_wait",
                            stage="暂停中",
                            message="服务重启后已放回暂停队列，继续流水线时会重新执行",
                            failure_code="service_restarted_paused",
                            retryable=True,
                            next_retry_at=_now(),
                            started_at=None,
                            finished_at=None,
                        )
                        changed = True
                    continue
                if status in self._ACTIVE_JOBS:
                    job.update(
                        status="failed",
                        stage="服务已重启",
                        message="服务重启中断了上一次任务，可重新加入流水线",
                        failure_code="service_restarted",
                        retryable=False,
                        next_retry_at=None,
                        finished_at=_now(),
                    )
                    email = str(job.get("email") or "").strip()
                    if email:
                        restarted_jobs[email] = job
                    changed = True
            for pipeline_id, pipeline in self._pipelines.items():
                if str(pipeline.get("status") or "") == "paused":
                    pipeline.update(pause_requested=True, finished_at=None)
                    mailboxes = {}
                    for job_id in pipeline.get("job_ids") or []:
                        job = self._jobs.get(str(job_id))
                        if not job or str(job.get("status") or "") not in self._ACTIVE_JOBS:
                            continue
                        mailbox = self.mailbox_store.get_secret(email=str(job.get("email") or ""))
                        if mailbox is not None:
                            mailboxes[str(job_id)] = mailbox
                        else:
                            job.update(
                                status="failed",
                                stage="登录素材不存在",
                                message="服务重启后未找到账号登录素材",
                                failure_code="mailbox_missing",
                                retryable=False,
                                next_retry_at=None,
                                finished_at=_now(),
                            )
                            changed = True
                    if mailboxes:
                        paused_to_restore.append(
                            (str(pipeline_id), int(pipeline.get("concurrency") or 1), mailboxes)
                        )
                    continue
                if str(pipeline.get("status") or "") in self._ACTIVE_PIPELINES:
                    pipeline.update(status="interrupted", finished_at=_now())
                    changed = True
            if changed:
                self._persist_locked()
        for email, job in restarted_jobs.items():
            existing = self.mailbox_store.get_secret(email=email)
            if existing and (
                str(existing.get("codex_status") or "").lower() == "success"
                or bool(existing.get("credential_path"))
            ):
                continue
            self._update_mailbox_status(
                job,
                status="failed",
                message="服务重启中断了上一次任务",
            )
        for pipeline_id, concurrency, mailboxes in paused_to_restore:
            self._ensure_workers(concurrency)
            self._launch_pipeline_thread(pipeline_id, mailboxes)

    def _launch_pipeline_thread(
        self, pipeline_id: str, mailboxes: dict[str, dict[str, Any]]
    ) -> None:
        thread = threading.Thread(
            target=self._run_pipeline,
            args=(pipeline_id, mailboxes),
            name=f"codex-pipeline-{pipeline_id[:8]}",
            daemon=True,
        )
        self._pipeline_threads[pipeline_id] = thread
        thread.start()

    def _public_job(self, item: dict) -> dict:
        row = deepcopy(item)
        # 只有活跃派发能接收验证码。请求标识不写入任务快照，重试和重启后自动失效。
        if row.get("status") == "running":
            row["email_otp_request_id"] = next(
                (active["email_otp_request_id"] for active in self._active_dispatches.values()
                 if active["job_id"] == row.get("id") and active.get("email_otp_request_id")),
                "",
            )
        row.pop("mailbox_imported_at", None)
        current_log = row.pop("log_path", None)
        log_paths = row.pop("log_paths", [])
        credential_path = row.pop("credential_path", None)
        candidates = list(log_paths) if isinstance(log_paths, list) else []
        if current_log:
            candidates.append(current_log)
        existing_logs: set[str] = set()
        try:
            log_root = self._log_dir.resolve()
        except OSError:
            log_root = self._log_dir
        for value in candidates:
            try:
                resolved = Path(str(value or "")).resolve(strict=True)
                resolved.relative_to(log_root)
            except (OSError, ValueError):
                continue
            if resolved.is_file():
                existing_logs.add(str(resolved))
        row["has_log"] = bool(existing_logs)
        row["log_count"] = len(existing_logs)
        row["has_credential"] = bool(credential_path)
        row["message"] = _redact_log_text(str(row.get("message") or ""))[:500]
        return row

    def list_jobs(self) -> list[dict]:
        with self._lock:
            rows = [self._public_job(item) for item in self._jobs.values()]
        rows.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
        return rows[:500]

    def latest_job_for_email(self, email: str) -> dict | None:
        """Return one public job without materializing every account's history."""

        target = str(email or "").strip().casefold()
        if not target:
            return None
        with self._lock:
            candidates = [
                item
                for item in self._jobs.values()
                if str(item.get("email") or "").strip().casefold() == target
            ]
            selected = max(
                candidates,
                key=lambda item: str(
                    item.get("updated_at")
                    or item.get("finished_at")
                    or item.get("started_at")
                    or item.get("created_at")
                    or ""
                ),
                default=None,
            )
            return self._public_job(selected) if selected is not None else None

    def _pipeline_public_locked(self, pipeline: dict[str, Any]) -> dict[str, Any]:
        job_ids = [str(value) for value in pipeline.get("job_ids") or []]
        jobs = [self._jobs[job_id] for job_id in job_ids if job_id in self._jobs]
        count_names = ("queued", "running", "retry_wait", "success", "failed", "stopped", "deactivated", "skipped")
        counts = {name: sum(1 for job in jobs if job.get("status") == name) for name in count_names}
        terminal = sum(counts[name] for name in self._TERMINAL_JOBS)
        public = {key: deepcopy(value) for key, value in pipeline.items() if key != "job_ids"}
        public.update(
            {
                "total": len(jobs),
                "counts": counts,
                "completed": terminal,
                "progress": round((terminal / len(jobs)) * 100, 1) if jobs else 0.0,
                "active": str(pipeline.get("status") or "") in self._ACTIVE_PIPELINES,
            }
        )
        return public

    def pipeline_overview(self, pipeline_id: str | None = None) -> dict[str, Any]:
        with self._lock:
            selected = self._pipelines.get(str(pipeline_id or "")) if pipeline_id else None
            if selected is None:
                active = [
                    item
                    for item in self._pipelines.values()
                    if str(item.get("status") or "") in self._ACTIVE_PIPELINES
                ]
                candidates = active or list(self._pipelines.values())
                selected = max(candidates, key=lambda item: str(item.get("created_at") or "")) if candidates else None
            if selected is None:
                return {
                    "id": "",
                    "status": "idle",
                    "active": False,
                    "concurrency": 1,
                    "retry_limit": 0,
                    "total": 0,
                    "completed": 0,
                    "progress": 0.0,
                    "counts": {},
                }
            return self._pipeline_public_locked(selected)

    def _has_active_pipeline_locked(self) -> bool:
        return any(
            str(item.get("status") or "") in self._ACTIVE_PIPELINES
            for item in self._pipelines.values()
        )

    def _active_pipeline_locked(self, *, mode: str | None = None) -> dict[str, Any] | None:
        for item in self._pipelines.values():
            if str(item.get("status") or "") not in self._ACTIVE_PIPELINES:
                continue
            if mode and str(item.get("mode") or "") != mode:
                continue
            return item
        return None

    def start(self, email: str, *, append: bool = False) -> dict:
        pipeline = self.start_batch([email], concurrency=1, retry_limit=0, append=append)
        pipeline_id = str(pipeline["id"])
        target = str(email or "").strip().casefold()
        with self._lock:
            candidates = [
                item
                for item in self._jobs.values()
                if item.get("pipeline_id") == pipeline_id
                and str(item.get("email") or "").strip().casefold() == target
            ]
            job = max(candidates, key=lambda item: str(item.get("created_at") or ""))
            return self._public_job(job)

    def submit_or_append(
        self,
        email: str,
        *,
        concurrency: int | None = None,
        retry_limit: int | None = None,
    ) -> dict[str, Any]:
        """Start or append an account to the active login_and_verify pipeline."""
        max_c = self._max_concurrency()
        if concurrency is None:
            raw_c = _project_env(self.settings.project_root, "CODEX_INTEGRATION_CONCURRENCY", "3")
            try:
                eff_conc = int(raw_c)
            except (TypeError, ValueError):
                eff_conc = 3
        else:
            eff_conc = int(concurrency)
        eff_conc = max(1, min(max_c, eff_conc))

        if retry_limit is None:
            raw_r = _project_env(self.settings.project_root, "CODEX_INTEGRATION_RETRY_LIMIT", "2")
            try:
                eff_retry = int(raw_r)
            except (TypeError, ValueError):
                eff_retry = 2
        else:
            eff_retry = int(retry_limit)
        eff_retry = max(0, min(self._MAX_RETRY_LIMIT, eff_retry))

        return self.start_batch(
            [email],
            concurrency=eff_conc,
            retry_limit=eff_retry,
            retry_backoff_seconds=30,
            append=True,
        )

    def start_batch(
        self,
        emails: Iterable[str],
        *,
        concurrency: int = 1,
        retry_limit: int = 0,
        retry_backoff_seconds: int = 30,
        reauth: bool = False,
        append: bool = False,
    ) -> dict[str, Any]:
        try:
            concurrency = int(concurrency)
            retry_limit = int(retry_limit)
            retry_backoff_seconds = int(retry_backoff_seconds)
        except (TypeError, ValueError) as exc:
            raise ValueError("流水线并发和重试参数必须是整数") from exc
        max_concurrency = self._max_concurrency()
        if concurrency < 1 or concurrency > max_concurrency:
            raise ValueError(f"任务并发必须在 1 - {max_concurrency} 之间")
        if retry_limit < 0 or retry_limit > self._MAX_RETRY_LIMIT:
            raise ValueError(f"失败重试必须在 0 - {self._MAX_RETRY_LIMIT} 之间")
        if retry_backoff_seconds < 5 or retry_backoff_seconds > 600:
            raise ValueError("重试间隔必须在 5 - 600 秒之间")

        normalized: list[str] = []
        seen: set[str] = set()
        for email in emails:
            value = str(email or "").strip()
            key = value.casefold()
            if value and key not in seen:
                normalized.append(value)
                seen.add(key)
        if not normalized:
            raise ValueError("请至少选择 1 个账号")
        if len(normalized) > self._MAX_BATCH_SIZE:
            raise ValueError(f"单批最多处理 {self._MAX_BATCH_SIZE} 个账号")
        reauth = bool(reauth)
        # 继续使用旧的模式标识，保证重启前暂停的登录队列仍能追加任务。
        expected_mode = "credential_reauth" if reauth else "login_and_verify"
        availability = self.availability(reauth=True) if reauth else self.availability()
        if not availability["available"]:
            raise RuntimeError(availability["reason"])

        mailboxes: list[dict[str, Any]] = []
        for email in normalized:
            mailbox = self.mailbox_store.get_secret(email=email)
            if mailbox is None:
                raise ValueError(f"账号未导入：{email}")
            if not self._otp_ready(mailbox):
                raise ValueError(f"邮箱 OTP 配置未就绪：{email}")
            mailboxes.append(mailbox)

        self._ensure_workers(concurrency)
        created_at = _now()

        def _build_job(pipeline_id: str, mailbox: dict[str, Any], max_attempts: int) -> dict[str, Any]:
            job_id = uuid.uuid4().hex
            return {
                "id": job_id,
                "pipeline_id": pipeline_id,
                "account_id": mailbox.get("id"),
                "mailbox_imported_at": mailbox.get("imported_at") or "",
                "email": mailbox.get("email"),
                "source": mailbox.get("source"),
                "status": "queued",
                "stage": "等待执行",
                "message": "已加入流水线",
                "attempt": 0,
                "max_attempts": max_attempts,
                "failure_code": "",
                "retryable": False,
                "next_retry_at": None,
                "stop_requested": False,
                "created_at": created_at,
                "started_at": None,
                "finished_at": None,
                "log_path": None,
                "log_paths": [],
                "credential_path": None,
                "reauth": reauth,
            }

        with self._lock:
            active_pipeline = self._active_pipeline_locked()
            if active_pipeline is not None:
                if not append:
                    raise RuntimeError("已有流水线正在运行")
                if active_pipeline.get("stop_requested") or str(active_pipeline.get("status") or "") == "stopping":
                    raise RuntimeError("当前流水线正在停止，请等待完全停止后再追加")
                if str(active_pipeline.get("mode") or "") != expected_mode:
                    raise RuntimeError("当前正在运行不同模式的流水线，无法混入队列")
                pid = str(active_pipeline["id"])
                active_emails = {
                    str(self._jobs[jid].get("email") or "").strip().casefold()
                    for jid in (active_pipeline.get("job_ids") or [])
                    if jid in self._jobs
                    and str(self._jobs[jid].get("status") or "") in self._ACTIVE_JOBS
                }
                to_add = [
                    mb for mb in mailboxes
                    if str(mb.get("email") or "").strip().casefold() not in active_emails
                ]
                if not to_add:
                    public = self._pipeline_public_locked(active_pipeline)
                    public["appended"] = 0
                    return public
                max_attempts = 1 + max(int(active_pipeline.get("retry_limit") or 0), retry_limit)
                mb_map = self._pipeline_mailboxes.setdefault(pid, {})
                added_ids: list[str] = []
                for mb in to_add:
                    job = _build_job(pid, mb, max_attempts)
                    jid = job["id"]
                    self._jobs[jid] = job
                    mb_map[jid] = mb
                    active_pipeline.setdefault("job_ids", []).append(jid)
                    added_ids.append(jid)
                if concurrency > int(active_pipeline.get("concurrency") or 1):
                    active_pipeline["concurrency"] = concurrency
                self._persist_locked()
                public = self._pipeline_public_locked(active_pipeline)
                public["appended"] = len(added_ids)
                return public

            pipeline_id = uuid.uuid4().hex
            job_mailboxes: dict[str, dict[str, Any]] = {}
            job_ids: list[str] = []
            for mailbox in mailboxes:
                job = _build_job(pipeline_id, mailbox, 1 + retry_limit)
                job_id = job["id"]
                job_ids.append(job_id)
                job_mailboxes[job_id] = mailbox
                self._jobs[job_id] = job
            self._pipeline_mailboxes[pipeline_id] = job_mailboxes
            self._pipelines[pipeline_id] = {
                "id": pipeline_id,
                "status": "queued",
                "concurrency": concurrency,
                "retry_limit": retry_limit,
                "retry_backoff_seconds": retry_backoff_seconds,
                "attempt_timeout_seconds": self._attempt_timeout_seconds(),
                "mode": expected_mode,
                "pause_requested": False,
                "stop_requested": False,
                "created_at": created_at,
                "started_at": None,
                "paused_at": None,
                "resumed_at": None,
                "finished_at": None,
                "job_ids": job_ids,
            }
            self._persist_locked()
            public = self._pipeline_public_locked(self._pipelines[pipeline_id])

        self._launch_pipeline_thread(pipeline_id, job_mailboxes)
        return public

    def _ensure_workers(self, count: int) -> list[_Worker]:
        """补齐独立的进程与管道。调用方持有调度锁时可直接从返回的空闲进程中派发。"""
        from .codex_worker import WorkerSettings, worker_main

        with self._lock:
            busy = {active["worker"] for active in self._active_dispatches.values()}
            for worker in list(self._workers):
                if worker not in busy and not worker.process.is_alive():
                    self._retire_worker_locked(worker)
            while len(self._workers) < count:
                parent, child = self._mp_context.Pipe()
                process = self._mp_context.Process(
                    target=worker_main,
                    args=(
                        WorkerSettings(
                            project_root=Path(self.settings.project_root),
                            data_dir=self._data_dir,
                        ),
                        child,
                    ),
                    name=f"codex-worker-{len(self._workers) + 1}",
                    daemon=True,
                )
                try:
                    process.start()
                except Exception:
                    parent.close()
                    raise
                finally:
                    # 父端不能保留子端的副本，否则进程突然退出时收不到 EOF。
                    child.close()
                self._workers.append(_Worker(process, parent))
            return [worker for worker in self._workers if worker not in busy]

    def _pending_email_otp_locked(self, job: dict, request_id: str) -> tuple[str, dict] | None:
        """提交和取消须匹配同一个未过期的请求，防止旧页面操作后续轮次。"""
        if (
            not request_id or job.get("status") != "running" or job.get("stop_requested")
            or _parse_time(job.get("attempt_deadline_at")) <= time.time()
        ):
            return None
        for dispatch_id, active in self._active_dispatches.items():
            if active["job_id"] == job["id"] and active.get("email_otp_request_id") == request_id:
                return dispatch_id, active
        return None

    def submit_email_otp(self, job_id: str, request_id: str, code: str) -> bool:
        """原子消费一次验证请求，拒绝串号、重复提交以及超时或已停止的任务。"""
        if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit():
            raise ValueError("请输入 6 位数字邮箱验证码")
        with self._lock:
            job = self._jobs.get(job_id, {})
            pending = self._pending_email_otp_locked(job, request_id)
            if pending is None:
                return False
            dispatch_id, active = pending
            try:
                active["worker"].channel.send((dispatch_id, code))
            except OSError:
                return False
            active.pop("email_otp_request_id")
            job.update(stage="正在验证邮箱验证码", message="已提交邮箱验证码，等待验证结果")
            return True

    def _stop_waiting_otp_locked(self, job: dict, dispatch_id: str) -> None:
        """原子撤销本次输入并终止持有登录会话的进程，释放槽位且不触发重试。"""
        active = self._active_dispatches.pop(dispatch_id)
        self._retire_worker_locked(active["worker"])
        now = _now()
        job.update(
            status="stopped", stage="已取消登录", message="已取消登录，停止等待邮箱验证码",
            stop_requested=True, retryable=False, failure_code="", next_retry_at=None,
            attempt_deadline_at=None, attempt_finished_at=now, finished_at=now,
        )
        self._update_mailbox_status(job, status="stopped", message=job["message"])

    def _retire_worker_locked(self, worker: _Worker) -> None:
        """在下一次派发前移除旧通道，避免迟到的回执或 PID 复用误伤新进程。"""
        if worker in self._workers:
            self._workers.remove(worker)
            worker.close()

    def _configured_proxy_pool(self) -> list[str]:
        from .proxy_health import parse_proxy_pool

        raw = _project_env(self.settings.project_root, "PROXY_POOL", "")
        return parse_proxy_pool(raw)

    def proxy_health_snapshot(self) -> list[dict[str, Any]]:
        return self._proxy_router.snapshot(self._configured_proxy_pool())

    def _dispatch_locked(
        self,
        job: dict[str, Any],
        mailbox: dict[str, Any],
        *,
        worker: _Worker,
        responses: queue.Queue,
        timeout_seconds: int,
    ) -> str:
        """先登记本次派发的唯一归属，接单确认仅用于区分启动和执行超时。"""
        job["attempt"] = int(job.get("attempt") or 0) + 1
        attempt = int(job["attempt"])
        log_path = self._log_dir / (
            f"codex-{job.get('account_id')}-{job['id'][:8]}-a{attempt}.log"
        )
        dispatch_id = uuid.uuid4().hex
        attempt_started_at = _now()
        pool = self._configured_proxy_pool()
        tried = [str(p) for p in (job.get("tried_proxies") or []) if p]
        assigned_proxy = self._proxy_router.pick(pool, exclude=tried) if len(pool) >= 2 else (pool[0] if pool else "")
        if assigned_proxy:
            job["assigned_proxy"] = assigned_proxy
            if assigned_proxy not in tried:
                tried.append(assigned_proxy)
            job["tried_proxies"] = tried[-10:]
        job.update(
            status="running",
            # 重启后恢复暂停队列时会重新读取素材，以本次实际派发的版本为准。
            mailbox_imported_at=mailbox.get("imported_at") or "",
            stage="重新登录刷新凭证" if job.get("reauth") else "登录与授权",
            message=(
                f"正在重新登录刷新凭证（第 {attempt}/{job['max_attempts']} 次）"
                if job.get("reauth")
                else f"正在执行第 {attempt}/{job['max_attempts']} 次"
            ),
            retryable=False,
            next_retry_at=None,
            started_at=job.get("started_at") or _now(),
            attempt_started_at=attempt_started_at,
            attempt_deadline_at=_after(timeout_seconds),
            finished_at=None,
            log_path=str(log_path),
        )
        job.setdefault("log_paths", []).append(str(log_path))
        self._update_mailbox_status(
            job,
            status="running",
            message=(
                f"正在重新登录刷新凭证（第 {attempt}/{job['max_attempts']} 次）"
                if job.get("reauth")
                else f"流水线执行中（第 {attempt}/{job['max_attempts']} 次）"
            ),
        )
        self._active_dispatches[dispatch_id] = {
            "pipeline_id": str(job.get("pipeline_id") or ""),
            "job_id": str(job.get("id") or ""),
            "worker": worker,
            "acknowledged": False,
            "started_ts": time.monotonic(),
        }
        worker.dispatch(
            {
                "dispatch_id": dispatch_id,
                "job_id": job["id"],
                "attempt": attempt,
                "mailbox": mailbox,
                "log_path": str(log_path),
                "reauth": bool(job.get("reauth")),
                "force_driver": str(job.get("force_driver") or ""),
                "assigned_proxy": str(job.get("assigned_proxy") or ""),
            },
            responses,
        )
        return dispatch_id

    @staticmethod
    def _failure_info(message: str, status: str = "", http_status: Any = None) -> tuple[str, bool, int]:
        """将上游失败归类为错误码、是否可重试与最短等待秒数。"""
        text = f"{status} {message}".casefold()
        # 手机验证必须由账号持有人处理，不重试、切换驱动或切换代理。
        if any(marker in text for marker in (
            "phone_verification", "add_phone", "add-phone", "phone-verification",
            "phone_otp", "phone-otp", "手机验证", "手机号验证", "短信验证码",
        )):
            return "phone_verification_required", False, 0
        if "等待手动输入邮箱验证码超时" in text:
            # 未及时填码与网络、代理无关，避免自动登录重新触发邮件。
            return "manual_email_otp_timeout", False, 0
        if "任务执行超时" in text or "单次执行超过" in text:
            return "task_timeout", True, 15
        if "等待通用 api 验证码超时" in text:
            return "mailbox_otp_timeout", True, 15
        if any(value in text for value in ("rate_limit", "too many", "请求过多")):
            return "rate_limited", True, 180
        if any(
            value in text
            for value in (
                "proxyerror",
                "proxy connect aborted",
                "curl: (56)",
                "curl: (7)",
                "bad gateway",
            )
        ):
            return "transient_network", True, 30
        if any(
            value in text
            for value in (
                "tls",
                "sslerror",
                "ssl connect",
                "timed out",
                "timeout",
                "connection reset",
                "connection aborted",
                "temporary failure",
                "curl: (28)",
                "curl: (35)",
            )
        ):
            return "transient_network", True, 0
        try:
            code = int(http_status or 0)
        except (TypeError, ValueError):
            code = 0
        if code in {408, 425, 429, 500, 502, 503, 504}:
            return "transient_http", True, 180 if code == 429 else 0
        if "fraud_guard" in text or "suspicious behavior" in text:
            return "fraud_guard", False, 0
        if (
            "session_invalid" in text
            or "invalid_state" in text
            or "sign-in session is no longer valid" in text
            or "登录会话已失效" in text
        ):
            return "session_invalid", False, 0
        if "无 workspaces 字段" in text or "cookie 里无 workspaces" in text:
            return "missing_workspaces", False, 0
        if "邮箱" in text and any(value in text for value in ("凭证", "refresh", "未就绪")):
            return "mailbox_unavailable", False, 0
        if any(
            value in text
            for value in (
                "熔断冷却",
                "http 403",
                "status=403",
                "cloudflare",
                "challenge",
                "forbidden",
                "未能获取",
            )
        ):
            return "transient_challenge", True, 15
        return "task_failed", False, 0

    def _has_multi_proxy_pool(self) -> bool:
        raw = _project_env(self.settings.project_root, "PROXY_POOL", "").strip()
        if not raw:
            raw = str(os.getenv("PROXY_POOL", "") or "").strip()
        if not raw:
            return False
        if (raw.startswith('"') and raw.endswith('"')) or (raw.startswith("'") and raw.endswith("'")):
            raw = raw[1:-1].strip()
        items: list[str] = []
        if raw.startswith("["):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    items = [str(item).strip() for item in parsed if str(item).strip()]
            except Exception:
                items = []
        if not items:
            for line in raw.splitlines():
                for part in line.split(","):
                    cleaned = part.strip().strip('"').strip("'")
                    if cleaned:
                        items.append(cleaned)
        return len([item for item in items if "://" in item]) >= 2

    def _handle_result_locked(self, job: dict[str, Any], response: dict[str, Any], pipeline: dict[str, Any]) -> None:
        result = response.get("result") if isinstance(response.get("result"), dict) else {}
        error = str(response.get("error") or "")
        error_type = str(response.get("error_type") or "")
        if error:
            status = "failed"
            message = f"{error_type}: {error}" if error_type else error
            credential_path = None
            http_status = None
        elif result.get("ok"):
            status = "success"
            message = str(result.get("message") or "Codex OAuth 完成")
            credential_path = str(result.get("file_path") or "") or None
            http_status = result.get("http_status")
        else:
            status = str(result.get("status") or "failed")
            message = str(result.get("message") or "Codex OAuth 失败")
            credential_path = None
            http_status = result.get("http_status")

        # Worker/vendor errors are untrusted text.  Sanitize once before any
        # scheduler or mailbox state is persisted so new state files never
        # retain credentials accidentally embedded in an exception message.
        message = _redact_log_text(message)[:500]

        assigned_proxy = str(job.get("assigned_proxy") or "").strip()
        if status == "success":
            if assigned_proxy:
                self._proxy_router.record_success(assigned_proxy)
            if isinstance(pipeline, dict):
                pipeline["consecutive_proxy_errors"] = 0
            reauth = bool(job.get("reauth"))
            job.update(
                status="success",
                stage="凭证已刷新" if reauth else "已完成",
                message=message[:500],
                credential_path=credential_path,
                failure_code="",
                retryable=False,
                next_retry_at=None,
                attempt_deadline_at=None,
                attempt_finished_at=_now(),
                finished_at=_now(),
            )
            self._update_mailbox_status(
                job,
                status="success",
                message=message[:500],
                credential_path=credential_path,
            )
            if self._success_callback is not None:
                try:
                    self._success_callback(
                        str(job.get("email") or ""), credential_path
                    )
                except Exception as exc:
                    logging.getLogger(__name__).warning(
                        "套餐刷新任务入队失败: %s", type(exc).__name__
                    )
            return

        if status in {"deactivated", "skipped"}:
            job.update(
                status=status,
                stage="已结束",
                message=message[:500],
                failure_code=status,
                retryable=False,
                next_retry_at=None,
                attempt_deadline_at=None,
                attempt_finished_at=_now(),
                finished_at=_now(),
            )
            self._update_mailbox_status(job, status=status, message=message[:500])
            return

        if response.get("worker_error") and error_type != "TaskTimeoutError":
            failure_code, retryable, minimum_delay = "worker_unavailable", True, 5
        else:
            failure_code, retryable, minimum_delay = self._failure_info(message, status, http_status)
        if failure_code == "phone_verification_required":
            message = "登录需要手机验证，已停止。请在官方页面完成验证后重新登录。"

        if isinstance(pipeline, dict):
            if failure_code == "transient_network" and any(
                k in message.casefold() for k in ("proxy", "curl: (56)", "curl: (7)", "bad gateway")
            ):
                consec = int(pipeline.get("consecutive_proxy_errors") or 0) + 1
                pipeline["consecutive_proxy_errors"] = consec
                if consec >= 5 and str(pipeline.get("status") or "") == "running":
                    pipeline["status"] = "paused"
                    pipeline["pause_requested"] = True
                    pipeline["paused_at"] = _now()
                    reason = f"连续 {consec} 次代理连接中断，已自动熔断暂停流水线保护剩余账号"
                    pipeline["circuit_breaker_reason"] = reason
                    if alert_config_snapshot(self.settings.project_root).get("on_circuit_breaker"):
                        send_webhook_alert(
                            "Codex 登录代理熔断告警",
                            f"{reason}\n最后错误：{message[:200]}",
                            project_root=self.settings.project_root,
                            dedupe_key="cb:proxy",
                        )
            else:
                pipeline["consecutive_proxy_errors"] = 0
        if assigned_proxy and not response.get("worker_error") and (
            failure_code
            in {
                "proxy_cf_403",
                "transient_network",
                "transient_http",
                "rate_limited",
                "fraud_guard",
                "task_timeout",
            }
            or any(
                k in message.casefold()
                for k in ("status=403", "just a moment", "timed out", "timeout", "proxy", "connection", "curl:")
            )
        ):
            self._proxy_router.record_failure(assigned_proxy, f"{failure_code} {message[:120]}")
        has_cloak_license = bool(
            _project_env(self.settings.project_root, "CLOAK_LICENSE_KEY", "").strip()
            or _project_env(self.settings.project_root, "CLOAKBROWSER_LICENSE_KEY", "").strip()
        )
        cloak_available = has_cloak_license or importlib.util.find_spec("cloakbrowser") is not None
        auto_cloak_on_409 = (
            failure_code in {"session_invalid", "missing_workspaces"}
            and not str(job.get("force_driver") or "").strip()
            and not bool(job.get("reauth"))
            and _project_env(self.settings.project_root, "CODEX_OAUTH_DRIVER", "protocol").strip().lower()
            in {"protocol", "api", "http"}
            and _project_env(self.settings.project_root, "AUTO_CLOAK_FALLBACK_ON_409", "").strip().lower()
            in {"1", "true", "yes", "on"}
            and cloak_available
        )
        fast_retry_delay: int | None = None
        if auto_cloak_on_409:
            job["force_driver"] = "cloak"
            retryable = True
            minimum_delay = 5
            fast_retry_delay = 5
            if int(job.get("attempt") or 0) >= int(job.get("max_attempts") or 1):
                job["max_attempts"] = int(job.get("attempt") or 1) + 1
            message = f"协议遇 409，切换 CloakBrowser 重试：{message}"
        elif self._has_multi_proxy_pool():
            lower_msg = f"{status} {message}".casefold()
            if failure_code == "fraud_guard":
                retryable = True
                minimum_delay = 10
                fast_retry_delay = 10
            elif failure_code == "rate_limited":
                retryable = True
                minimum_delay = 15
                fast_retry_delay = 15
            elif failure_code == "task_failed":
                if "status=403" in lower_msg or "just a moment" in lower_msg:
                    failure_code = "proxy_cf_403"
                    retryable = True
                    minimum_delay = 5
                    fast_retry_delay = 5
        can_retry = (
            retryable
            and int(job.get("attempt") or 0) < int(job.get("max_attempts") or 1)
            and not bool(pipeline.get("stop_requested"))
            and not bool(job.get("stop_requested"))
        )
        if can_retry:
            if fast_retry_delay is not None:
                delay = max(1, fast_retry_delay)
            else:
                base = int(pipeline.get("retry_backoff_seconds") or 30)
                exponent = max(0, int(job.get("attempt") or 1) - 1)
                delay = max(minimum_delay, min(600, base * (3**exponent)))
            job.update(
                status="retry_wait",
                stage="等待重试",
                message=f"临时失败，{delay} 秒后重试：{message[:360]}",
                failure_code=failure_code,
                retryable=True,
                next_retry_at=_after(delay),
                attempt_deadline_at=None,
                attempt_finished_at=_now(),
                finished_at=None,
            )
            self._update_mailbox_status(
                job,
                status="retry_wait",
                message=f"临时失败，等待第 {int(job.get('attempt') or 0)+1}/{job['max_attempts']} 次执行",
            )
            return

        job.update(
            status="failed",
            stage="需要手机验证" if failure_code == "phone_verification_required" else "执行失败",
            message=message[:500],
            failure_code=failure_code,
            retryable=retryable,
            next_retry_at=None,
            attempt_deadline_at=None,
            attempt_finished_at=_now(),
            finished_at=_now(),
        )
        self._update_mailbox_status(job, status="failed", message=message[:500])

    def _run_pipeline(self, pipeline_id: str, mailboxes: dict[str, dict[str, Any]]) -> None:
        """调度本批任务。各批独立接收回执，强制停止后的旧线程不能取走下一批的消息。"""
        inflight: dict[str, dict[str, Any]] = {}
        responses: queue.Queue = queue.Queue()
        spawn_failures = 0
        next_spawn_at = 0.0
        with self._lock:
            pipeline = self._pipelines.get(pipeline_id)
            if pipeline is None:
                return
            pipeline.update(
                status="paused" if pipeline.get("pause_requested") else "running",
                started_at=pipeline.get("started_at") or _now(),
            )
            self._persist_locked()

        while True:
            pipeline_finished = False
            with self._lock:
                pipeline = self._pipelines.get(pipeline_id)
                if pipeline is None:
                    return
                job_ids = [str(value) for value in pipeline.get("job_ids") or []]
                changed = False
                desired_workers = int(pipeline.get("concurrency") or 1)
                timeout_seconds = int(
                    pipeline.get("attempt_timeout_seconds") or self._attempt_timeout_seconds()
                )
                startup_timeout_seconds = self._worker_startup_timeout_seconds()
                if pipeline.get("stop_requested"):
                    for job_id in job_ids:
                        job = self._jobs.get(job_id)
                        if job and job.get("status") in {"queued", "retry_wait"}:
                            job.update(
                                status="stopped",
                                stage="已停止",
                                message="流水线已停止，任务未再派发",
                                next_retry_at=None,
                                finished_at=_now(),
                            )
                            self._update_mailbox_status(
                                job,
                                status="stopped",
                                message="流水线停止前尚未执行",
                            )
                            changed = True

                now_ts = time.time()
                for dispatch_id, active in list(inflight.items()):
                    active_job = self._jobs.get(str(active.get("job_id") or ""))
                    if (active_job and active_job.get("status") == "running"
                            and active_job.get("stop_requested") and active.get("email_otp_request_id")):
                        self._stop_waiting_otp_locked(active_job, dispatch_id)
                    if active_job is not None and str(active_job.get("status") or "") == "running":
                        continue
                    inflight.pop(dispatch_id, None)
                    self._active_dispatches.pop(dispatch_id, None)
                    changed = True
                for dispatch_id, active in list(inflight.items()):
                    elapsed = time.monotonic() - active["started_ts"]
                    startup_stalled = not active["acknowledged"] and elapsed >= startup_timeout_seconds
                    if not startup_stalled and elapsed < timeout_seconds:
                        continue
                    inflight.pop(dispatch_id, None)
                    self._active_dispatches.pop(dispatch_id, None)
                    job = self._jobs.get(str(active.get("job_id") or ""))
                    logging.getLogger(__name__).warning(
                        "Worker 超时，回收进程与管道 pid=%s dispatch=%s acknowledged=%s elapsed=%.1fs",
                        active["worker"].process.pid, dispatch_id[:8], active["acknowledged"], elapsed,
                    )
                    self._retire_worker_locked(active["worker"])
                    if job is None or str(job.get("status") or "") != "running":
                        continue
                    timeout_msg = (
                        f"任务执行超时：Worker 启动 {startup_timeout_seconds} 秒内未响应，已回收该进程和通信管道"
                        if startup_stalled
                        else (
                            f"任务执行超时：单次执行超过 {timeout_seconds} 秒，"
                            "已终止本轮并释放执行槽位"
                        )
                    )
                    if active.get("email_otp_request_id"):
                        timeout_msg = "等待手动输入邮箱验证码超时，本轮已结束，请重新登录"
                    self._handle_result_locked(
                        job,
                        {
                            "error_type": "" if active.get("email_otp_request_id") else "TaskTimeoutError",
                            "error": timeout_msg,
                            "worker_error": not active["acknowledged"],
                        },
                        pipeline,
                    )
                    changed = True
                ready = [] if pipeline.get("pause_requested") else [
                    self._jobs[job_id]
                    for job_id in job_ids
                    if job_id in self._jobs
                    and self._jobs[job_id].get("status") in {"queued", "retry_wait"}
                    and (
                        self._jobs[job_id].get("status") == "queued"
                        or _parse_time(self._jobs[job_id].get("next_retry_at")) <= now_ts
                    )
                ]
                ready.sort(key=lambda item: (str(item.get("next_retry_at") or ""), str(item.get("created_at") or "")))
                slots = max(0, desired_workers - len(inflight))
                available = []
                if ready and slots and time.monotonic() >= next_spawn_at:
                    try:
                        available = self._ensure_workers(desired_workers)[:slots]
                        spawn_failures = 0
                    except (OSError, RuntimeError) as exc:
                        # 补进程失败不能让调度线程退出，也不应消耗尚未派发的任务次数。
                        spawn_failures += 1
                        logging.getLogger(__name__).warning(
                            "Worker 创建失败 pipeline=%s count=%d error=%s",
                            pipeline_id[:8], spawn_failures, type(exc).__name__,
                        )
                        if spawn_failures >= 3:
                            pipeline.update(
                                status="paused", pause_requested=True, paused_at=_now(),
                                circuit_breaker_reason="连续 3 次无法创建 Worker，请检查系统可用资源后继续流水线",
                            )
                            spawn_failures = 0
                            changed = True
                        next_spawn_at = time.monotonic() + spawn_failures
                default_driver = _project_env(self.settings.project_root, "CODEX_OAUTH_DRIVER", "protocol").strip().lower()
                has_cloak_license = bool(
                    _project_env(self.settings.project_root, "CLOAK_LICENSE_KEY", "").strip()
                    or _project_env(self.settings.project_root, "CLOAKBROWSER_LICENSE_KEY", "").strip()
                )
                cloak_limit = max(1, int(pipeline.get("concurrency") or 1)) if has_cloak_license else 1
                cloak_inflight = sum(
                    1
                    for active in inflight.values()
                    if (str(active.get("force_driver") or "").strip().lower() or default_driver) in {"cloak", "cloakbrowser"}
                )
                for job in ready:
                    if not available:
                        break
                    if pipeline.get("stop_requested") or pipeline.get("pause_requested"):
                        break
                    eff_driver = str(job.get("force_driver") or "").strip().lower() or default_driver
                    is_cloak_job = eff_driver in {"cloak", "cloakbrowser"}
                    if is_cloak_job and cloak_inflight >= cloak_limit:
                        continue
                    dispatch_id = self._dispatch_locked(
                        job,
                        mailboxes[job["id"]],
                        worker=available.pop(),
                        responses=responses,
                        timeout_seconds=timeout_seconds,
                    )
                    inflight[dispatch_id] = self._active_dispatches[dispatch_id]
                    inflight[dispatch_id]["force_driver"] = eff_driver
                    if is_cloak_job:
                        cloak_inflight += 1
                    changed = True
                jobs = [self._jobs[job_id] for job_id in job_ids if job_id in self._jobs]
                all_terminal = bool(jobs) and all(job.get("status") in self._TERMINAL_JOBS for job in jobs)
                if changed:
                    self._persist_locked()
                if all_terminal and not inflight:
                    # A stopped batch may still contain truthful success/failure
                    # results from work that was already in flight.  Keep those
                    # per-job results, while making the batch-level state reflect
                    # the user's stop request.
                    pipeline["status"] = "stopped" if pipeline.get("stop_requested") else "completed"
                    pipeline["finished_at"] = _now()
                    self._persist_locked()
                    pipeline_finished = True
                    if alert_config_snapshot(self.settings.project_root).get("on_batch_complete"):
                        ok_cnt = sum(1 for j in jobs if j.get("status") == "succeeded")
                        fail_cnt = sum(1 for j in jobs if j.get("status") == "failed")
                        stop_cnt = sum(1 for j in jobs if j.get("status") == "stopped")
                        status_cn = "已停止" if pipeline["status"] == "stopped" else "已完成"
                        send_webhook_alert(
                            f"Codex 登录批次{status_cn}",
                            f"批次 {pipeline_id[:8]} {status_cn}：成功 {ok_cnt} · 失败 {fail_cnt} · 停止 {stop_cnt} / 共 {len(jobs)} 个账号",
                            project_root=self.settings.project_root,
                            dedupe_key=f"batch:{pipeline_id}",
                            min_interval_seconds=10.0,
                        )

            if pipeline_finished:
                return

            try:
                first_response = responses.get(timeout=0.5)
            except queue.Empty:
                continue
            batch = [first_response]
            while len(batch) < 32:
                try:
                    batch.append(responses.get_nowait())
                except queue.Empty:
                    break
            with self._lock:
                completed = False
                for response in batch:
                    dispatch_id = response["dispatch_id"]
                    active = inflight.get(dispatch_id)
                    if active is None or dispatch_id not in self._active_dispatches:
                        continue
                    job = self._jobs[active["job_id"]]
                    kind = response.get("kind")
                    if kind == "started":
                        active["acknowledged"] = True
                        continue
                    if kind == "email_otp_required":
                        active["email_otp_request_id"] = uuid.uuid4().hex
                        job.update(
                            stage="等待邮箱验证码" if not active.get("otp_requested") else "邮箱验证未通过，请重新输入",
                            message="请在「本批执行清单」中输入邮箱收到的 6 位验证码",
                        )
                        active["otp_requested"] = True
                        continue
                    if kind == "stage":
                        stage = str(response.get("stage") or "").strip()[:80]
                        if stage:
                            job["stage"] = stage
                            job["message"] = f"{stage}（第 {job.get('attempt', 1)}/{job.get('max_attempts', 1)} 次）"
                        continue

                    inflight.pop(dispatch_id)
                    self._active_dispatches.pop(dispatch_id)
                    worker = active["worker"]
                    if response.get("worker_error"):
                        logging.getLogger(__name__).warning(
                            "Worker 异常 pid=%s dispatch=%s acknowledged=%s error=%s",
                            worker.process.pid, dispatch_id[:8], active["acknowledged"], response["error_type"],
                        )
                    # 强制切换浏览器的 Worker 在回执后自行退出，不能再向它派发下一轮。
                    forced_driver = str(job.get("force_driver") or "").strip().lower()
                    if response.get("worker_error") or forced_driver in {"cloak", "cloakbrowser"}:
                        self._retire_worker_locked(worker)
                    self._handle_result_locked(job, response, pipeline)
                    completed = True
                if completed:
                    self._persist_locked()

    def pause_pipeline(self, pipeline_id: str) -> bool:
        """Pause future dispatches while allowing already-running jobs to finish."""

        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if not pipeline or str(pipeline.get("status") or "") not in {"queued", "running"}:
                return False
            pipeline.update(
                pause_requested=True,
                status="paused",
                paused_at=_now(),
            )
            self._persist_locked()
            return True

    def _cancel_dispatches_locked(self, pipeline_id: str) -> None:
        """只回收本批已派发的进程，包括尚未确认接单的进程，保留空闲进程。"""
        for dispatch_id, active in list(self._active_dispatches.items()):
            if active["pipeline_id"] == pipeline_id:
                self._active_dispatches.pop(dispatch_id)
                self._retire_worker_locked(active["worker"])

    def force_pause_pipeline(self, pipeline_id: str) -> dict[str, Any] | None:
        """Pause dispatch and fail every attempt that is running right now."""

        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if not pipeline or str(pipeline.get("status") or "") not in {"queued", "running", "paused"}:
                return None
            now = _now()
            running_job_ids = {
                str(job_id)
                for job_id in pipeline.get("job_ids") or []
                if (self._jobs.get(str(job_id)) or {}).get("status") == "running"
            }
            pipeline.update(
                pause_requested=True,
                status="paused",
                paused_at=now,
                force_paused_at=now,
                force_paused_count=len(running_job_ids),
            )
            for job_id in running_job_ids:
                job = self._jobs.get(job_id)
                if job is None:
                    continue
                job.update(
                    status="failed",
                    stage="强制暂停",
                    message="流水线已强制暂停，本轮运行被终止并判定失败",
                    failure_code="force_paused",
                    retryable=False,
                    next_retry_at=None,
                    attempt_deadline_at=None,
                    attempt_finished_at=now,
                    finished_at=now,
                )
                self._update_mailbox_status(
                    job,
                    status="failed",
                    message="流水线强制暂停，运行中的账号已判定失败",
                )
            self._cancel_dispatches_locked(pipeline_id)
            self._persist_locked()
            return self._pipeline_public_locked(pipeline)

    def set_pipeline_concurrency(self, pipeline_id: str, concurrency: int) -> dict[str, Any] | None:
        """Resize an active pipeline; already-running jobs are left untouched."""

        try:
            concurrency = int(concurrency)
        except (TypeError, ValueError) as exc:
            raise ValueError("任务并发必须是整数") from exc
        max_concurrency = self._max_concurrency()
        if concurrency < 1 or concurrency > max_concurrency:
            raise ValueError(f"任务并发必须在 1 - {max_concurrency} 之间")

        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if not pipeline or str(pipeline.get("status") or "") not in self._ACTIVE_PIPELINES:
                return None

        # Scaling up must provision the extra worker before the scheduler sees
        # the larger slot count. Scaling down simply limits future dispatches.
        self._ensure_workers(concurrency)
        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if not pipeline or str(pipeline.get("status") or "") not in self._ACTIVE_PIPELINES:
                return None
            pipeline["concurrency"] = concurrency
            self._persist_locked()
            return self._pipeline_public_locked(pipeline)

    def resume_pipeline(self, pipeline_id: str) -> bool:
        """Resume dispatching queued and retry-wait jobs in a paused pipeline."""

        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if (
                not pipeline
                or str(pipeline.get("status") or "") != "paused"
                or pipeline.get("stop_requested")
            ):
                return False
            pipeline.update(
                pause_requested=False,
                status="running",
                paused_at=None,
                resumed_at=_now(),
                consecutive_proxy_errors=0,
                circuit_breaker_reason="",
            )
            self._persist_locked()
            return True

    def stop_pipeline(self, pipeline_id: str) -> bool:
        """首次停止保留运行中任务的结果，二次停止立即回收本批占用的进程。"""
        with self._lock:
            pipeline = self._pipelines.get(str(pipeline_id or ""))
            if not pipeline or str(pipeline.get("status") or "") not in self._ACTIVE_PIPELINES:
                return False
            already_stopping = str(pipeline.get("status") or "") == "stopping"
            pipeline["pause_requested"] = False
            pipeline["stop_requested"] = True
            if already_stopping:
                now = _now()
                for job_id in pipeline.get("job_ids") or []:
                    job = self._jobs.get(str(job_id))
                    if job and job.get("status") in {"queued", "retry_wait", "running"}:
                        job.update(
                            status="stopped",
                            stage="已强制停止",
                            message="用户二次点击强制停止，运行中的 Worker 已终止",
                            stop_requested=True,
                            next_retry_at=None,
                            attempt_deadline_at=None,
                            attempt_finished_at=now,
                            finished_at=now,
                        )
                        self._update_mailbox_status(
                            job,
                            status="stopped",
                            message="已强制停止",
                        )
                self._cancel_dispatches_locked(pipeline_id)
                pipeline["status"] = "stopped"
                pipeline["finished_at"] = now
            else:
                pipeline["status"] = "stopping"
                for job_id in pipeline.get("job_ids") or []:
                    job = self._jobs.get(str(job_id))
                    if job and job.get("status") == "running":
                        job["stop_requested"] = True
                        job["message"] = "已停止派发后续任务；再次点击可强制立即终止"
            self._persist_locked()
        return True

    def stop(self, job_id: str, *, request_id: str | None = None) -> bool:
        """带请求标识时仅取消该次邮箱验证，其他调用保持原有单任务停止语义。"""
        with self._lock:
            job = self._jobs.get(str(job_id or ""))
            if not job or job.get("status") not in self._ACTIVE_JOBS:
                return False
            if request_id is not None:
                pending = self._pending_email_otp_locked(job, request_id)
                if pending is None:
                    return False
                self._stop_waiting_otp_locked(job, pending[0])
            elif job.get("status") in {"queued", "retry_wait"}:
                job.update(
                    status="stopped",
                    stage="已停止",
                    message="任务在执行前被停止",
                    next_retry_at=None,
                    finished_at=_now(),
                )
            else:
                job["stop_requested"] = True
                job["message"] = "已请求停止重试；当前网络步骤将执行完"
            self._persist_locked()
            return True

    def is_account_active(self, email: str) -> bool:
        target = str(email or "").strip().casefold()
        with self._lock:
            return any(
                str(job.get("email") or "").casefold() == target
                and str(job.get("status") or "") in self._ACTIVE_JOBS
                for job in self._jobs.values()
            )


__all__ = ["CodexJobManager"]
