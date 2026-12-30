from __future__ import annotations

import os
import re
import secrets
import threading
from pathlib import Path
from typing import Mapping

from dotenv import dotenv_values


_ENV_LINE = re.compile(r"^(?P<prefix>\s*(?:export\s+)?)(?P<key>[A-Za-z_][A-Za-z0-9_]*)\s*=.*$")


def _single_line(value: object, *, field: str, max_length: int = 4096) -> str:
    """校验单行配置，避免控制字符向 .env 注入其他配置。"""
    text = "" if value is None else str(value).strip()
    if len(text) > max_length:
        raise ValueError(f"{field}过长")
    if any(ord(char) < 32 for char in text):
        raise ValueError(f"{field}不能包含控制字符")
    return text


def _integer(value: object, *, field: str, minimum: int, maximum: int) -> str:
    """将范围内的整数规范为环境变量字符串，非法输入抛出 ValueError。"""
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field}必须是整数") from exc
    if parsed < minimum or parsed > maximum:
        raise ValueError(f"{field}必须在 {minimum} - {maximum} 之间")
    return str(parsed)


def _env_value(value: str) -> str:
    """转义 dotenv 双引号值中的特殊字符。"""
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _stored_integer(value: str, default: int) -> int:
    """读取已保存的整数，旧值无效时使用默认设置。"""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# 字段、环境变量、默认值和范围与 Worker、调度器读取时一致。
_INTEGER_SETTINGS = {
    "email_otp_wait": ("GENERIC_API_OTP_MAX_WAIT", "邮箱验证码单轮等待秒数", 90, 30, 300),
    "email_otp_poll_interval": ("GENERIC_API_OTP_POLL_INTERVAL", "邮箱验证码轮询间隔", 3, 1, 30),
    "email_otp_attempts": ("GENERIC_API_OTP_ATTEMPTS", "邮箱验证码重试轮数", 1, 1, 5),
    "job_timeout_seconds": ("CODEX_JOB_TIMEOUT_SECONDS", "单账号硬超时秒数", 600, 120, 3600),
    "pipeline_max_concurrency": ("CODEX_PIPELINE_MAX_CONCURRENCY", "流水线并发上限", 10, 1, 20),
}


class LoginConfigStore:
    """只管理登录需要的邮箱、代理与任务参数，保留 .env 中的其他设置。"""

    def __init__(self, env_path: Path):
        """为当前配置文件创建进程内的读写锁。"""
        self.env_path = Path(env_path)
        self._lock = threading.RLock()

    def snapshot(self) -> dict:
        """读取当前登录配置，不向前端返回其他环境变量。"""
        with self._lock:
            persisted = dotenv_values(self.env_path) if self.env_path.is_file() else {}

            def value(key: str) -> str:
                """进程内的设置优先于磁盘配置。"""
                return os.getenv(key, persisted.get(key) or "").strip()

            return {
                "proxy_pool": value("PROXY_POOL"),
                **{
                    field: _stored_integer(value(key), default)
                    for field, (key, _, default, _, _) in _INTEGER_SETTINGS.items()
                },
            }

    def save(self, payload: Mapping) -> dict:
        """验证所有输入后一次性写入，只更新本次提交的登录选项。"""
        updates = {
            key: _integer(payload[field], field=label, minimum=lower, maximum=upper)
            for field, (key, label, _, lower, upper) in _INTEGER_SETTINGS.items()
            if field in payload
        }
        if "proxy_pool" in payload:
            updates["PROXY_POOL"] = _single_line(
                payload["proxy_pool"], field="代理地址", max_length=2048
            )
        if not updates:
            raise ValueError("没有可保存的登录配置")
        with self._lock:
            self._write(updates)
            os.environ.update(updates)
            return self.snapshot()

    def _write(self, updates: Mapping[str, str]) -> None:
        """原子替换环境文件，未管理的键和注释原样保留。"""
        self.env_path.parent.mkdir(parents=True, exist_ok=True)
        original = self.env_path.read_text(encoding="utf-8") if self.env_path.is_file() else ""
        lines = original.splitlines()
        pending = dict(updates)
        update_keys = set(updates)
        written: set[str] = set()
        output: list[str] = []
        for line in lines:
            match = _ENV_LINE.match(line)
            key = match.group("key") if match else None
            if key in update_keys:
                if key in written:
                    continue
                prefix = match.group("prefix")
                output.append(f"{prefix}{key}={_env_value(updates[key])}")
                written.add(key)
                pending.pop(key, None)
            else:
                output.append(line)
        if pending:
            if output and output[-1].strip():
                output.append("")
            output.append("# ---- Codex login settings ----")
            output.extend(f"{key}={_env_value(value)}" for key, value in pending.items())

        temporary = self.env_path.parent / f".{self.env_path.name}.{secrets.token_hex(8)}.tmp"
        try:
            with temporary.open("x", encoding="utf-8", newline="\n") as handle:
                handle.write("\n".join(output).rstrip("\n") + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.env_path)
            try:
                os.chmod(self.env_path, 0o600)
            except OSError:
                pass
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


__all__ = ["LoginConfigStore"]
