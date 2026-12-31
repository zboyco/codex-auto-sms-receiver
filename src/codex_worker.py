from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .artifact_store import _redact_log_text
from .upstream_bridge import run_codex_only


_SENSITIVE_TRANSPORT_LOGGERS = (
    "urllib3",
    "requests.packages.urllib3",
    "httpcore",
    "httpx",
    "selenium.webdriver.remote.remote_connection",
)


@dataclass(frozen=True)
class WorkerSettings:
    """Only the two paths needed by the isolated upstream worker."""

    project_root: Path
    data_dir: Path


def _safe_result(result: Any) -> dict[str, Any]:
    """Return only scheduler fields; OAuth callback data never crosses the worker queue."""

    value = result if isinstance(result, dict) else {}
    return {
        "ok": bool(value.get("ok")),
        "status": str(value.get("status") or "failed")[:80],
        "message": _redact_log_text(str(value.get("message") or ""))[:500],
        "file_path": str(value.get("file_path") or "")[:4096],
        "http_status": value.get("http_status"),
    }


_STAGE_MARKERS: tuple[tuple[str, str], ...] = (
    ("[预检]", "网络预检"),
    ("启动 cloakbrowser", "启动真实浏览器"),
    ("跟随 codex authorize url", "建立 OAuth 会话"),
    ("已提交邮箱", "已提交邮箱"),
    ("账号密码验证通过", "密码验证通过"),
    ("密码已提交", "密码已提交"),
    ("flow=mfa_verify", "2FA 验证中"),
    ("已填写 totp 验证码", "已提交 2FA"),
    ("邮箱 otp 已收到", "已收邮箱验证码"),
    ("已捕获 callback code", "获取 OAuth 凭证"),
    ("换 token 成功", "获取 OAuth 凭证"),
)


class _StageForwardHandler(logging.Handler):
    """只转发当前任务的阶段信息，不传递原始日志。"""

    def __init__(self, send, dispatch_id: str, job_id: str, worker_thread: str):
        super().__init__(level=logging.INFO)
        self._send = send
        self._dispatch_id = dispatch_id
        self._job_id = job_id
        self._worker_thread = worker_thread
        self._last_stage = ""

    def emit(self, record: logging.LogRecord) -> None:
        if record.threadName != self._worker_thread:
            return
        try:
            msg = record.getMessage()
        except Exception:
            return
        lowered = msg.casefold()
        for marker, stage in _STAGE_MARKERS:
            if marker in lowered and stage != self._last_stage:
                self._last_stage = stage
                try:
                    self._send(
                        {
                            "kind": "stage",
                            "dispatch_id": self._dispatch_id,
                            "job_id": self._job_id,
                            "stage": stage,
                        }
                    )
                except Exception:
                    pass
                return


def _manual_email_otp_provider(task: dict, send, otp_receiver):
    """在当前进程保留 OAuth 会话，通过专用管道等待本轮的人工输入。"""
    email = str(task["mailbox"]["email"]).strip().casefold()
    dispatch_id = task["dispatch_id"]

    def get_otp(target_email: str, after_ts: float) -> str:
        """只接受当前派发的回复，停止时中断等待，不把验证码写到日志或结果队列。"""
        if target_email.strip().casefold() != email:
            raise RuntimeError("验证码请求邮箱与登录账号不一致")
        send({"kind": "email_otp_required", "dispatch_id": dispatch_id})
        reply_id, code = otp_receiver.recv()
        if reply_id != dispatch_id or not code:
            raise RuntimeError("已停止等待邮箱验证码")
        return code

    return get_otp


def worker_main(settings, task_queue, result_queue=None, otp_receiver=None) -> None:
    """单进程串行处理任务。调度器传入独立双向管道，兼容原有的队列调用方。"""

    if result_queue is None:
        receive, send = task_queue.recv, task_queue.send
        otp_receiver = task_queue
    else:
        receive, send = task_queue.get, result_queue.put

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    # Transport DEBUG records include full request targets.  Generic mailbox
    # access tokens may live in the URL path, so never persist these records.
    for logger_name in _SENSITIVE_TRANSPORT_LOGGERS:
        logging.getLogger(logger_name).setLevel(logging.WARNING)
    while True:
        try:
            task = receive()
        except EOFError:
            return
        if task is None:
            return
        dispatch_id = str(task.get("dispatch_id") or "")
        job_id = str(task.get("job_id") or "")
        attempt = int(task.get("attempt") or 1)
        mailbox = task.get("mailbox") if isinstance(task.get("mailbox"), dict) else {}
        log_path = Path(str(task.get("log_path") or ""))
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            handler = logging.FileHandler(log_path, encoding="utf-8")
        except OSError as exc:
            # 日志路径可能包含账号信息，只向调度器报告错误类型。
            send({
                "dispatch_id": dispatch_id,
                "worker_error": True,
                "error_type": type(exc).__name__,
                "error": "Worker 无法创建任务日志，请检查日志目录权限和可用空间",
            })
            return
        handler.setLevel(logging.DEBUG)
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        worker_thread = threading.current_thread().name
        handler.addFilter(lambda record, name=worker_thread: record.threadName == name)
        stage_handler = _StageForwardHandler(send, dispatch_id, job_id, worker_thread)
        root_logger.addHandler(handler)
        root_logger.addHandler(stage_handler)
        try:
            # 确认接单后才进入上游网络流程。
            send(
                {
                    "kind": "started",
                    "dispatch_id": dispatch_id,
                    "job_id": job_id,
                    "attempt": attempt,
                    "worker_pid": os.getpid(),
                }
            )
            reauth = bool(task.get("reauth"))
            force_driver = str(task.get("force_driver") or "").strip().lower()
            assigned_proxy = str(task.get("assigned_proxy") or "").strip()
            proxy_tag = f":{assigned_proxy.rsplit(':', 1)[-1]}" if ":" in assigned_proxy else "-"
            logging.getLogger(__name__).info(
                "Pipeline worker start: source=%s attempt=%s reauth=%s driver_override=%s proxy_route=%s",
                mailbox.get("source"),
                attempt,
                reauth,
                force_driver or "-",
                proxy_tag,
            )
            env_snapshot = os.environ.copy()
            if force_driver:
                os.environ["CODEX_FORCE_DRIVER"] = force_driver
            else:
                os.environ.pop("CODEX_FORCE_DRIVER", None)
            if assigned_proxy:
                os.environ["CODEX_ASSIGNED_PROXY"] = assigned_proxy
            else:
                os.environ.pop("CODEX_ASSIGNED_PROXY", None)
            try:
                options = {}
                if mailbox.get("source") == "password_totp" and otp_receiver is not None:
                    options["manual_email_otp"] = _manual_email_otp_provider(task, send, otp_receiver)
                codex_result = run_codex_only(settings, mailbox, reauth=reauth, **options)
            finally:
                for key in list(os.environ.keys()):
                    if key not in env_snapshot:
                        os.environ.pop(key, None)
                for key, val in env_snapshot.items():
                    if os.environ.get(key) != val:
                        os.environ[key] = val
            send(
                {
                    "dispatch_id": dispatch_id,
                    "job_id": job_id,
                    "attempt": attempt,
                    "result": _safe_result(codex_result),
                }
            )
        except Exception as exc:
            logging.getLogger(__name__).exception("Pipeline worker job failed")
            send(
                {
                    "dispatch_id": dispatch_id,
                    "job_id": job_id,
                    "attempt": attempt,
                    "error_type": type(exc).__name__,
                    "error": _redact_log_text(str(exc))[:500],
                }
            )
        finally:
            root_logger.removeHandler(stage_handler)
            root_logger.removeHandler(handler)
            handler.close()
        if str(task.get("force_driver") or "").strip().lower() in {"cloak", "cloakbrowser"}:
            return


__all__ = ["WorkerSettings", "worker_main"]
