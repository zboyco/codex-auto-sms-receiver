from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
import threading
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit


_MAX_METADATA_JSON_BYTES = 8 * 1024 * 1024
_MAX_VIEW_LOG_BYTES = 32 * 1024 * 1024
_MAX_LOG_PAGE_SIZE = 500
_TIMELINE_TAIL_BYTES = 512 * 1024
_TIMELINE_CACHE_FILES = 24
_TIMELINE_EVENTS_PER_FILE = 300
_MAX_TIMELINE_PAGE_SIZE = 200
_PLAN_ALIASES = {
    "chatgptfreeplan": "free",
    "freeplan": "free",
    "chatgptplusplan": "plus",
    "plusplan": "plus",
    "chatgptproplan": "pro",
    "proplan": "pro",
    "chatgptteamplan": "team",
    "teamplan": "team",
    "chatgptbusinessplan": "business",
    "businessplan": "business",
    "chatgptenterpriseplan": "enterprise",
    "enterpriseplan": "enterprise",
}


def _normalized_plan_type(value: object) -> str:
    raw = str(value or "").strip().lower()
    compact = "".join(character for character in raw if character.isalnum())
    return _PLAN_ALIASES.get(compact, raw)

_ANSI_ESCAPE = re.compile(r"\x1b(?:[@-_][0-?]*[ -/]*[@-~]|\][^\x07]*(?:\x07|\x1b\\))")
_LOG_RECORD = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:,\d{3,6})?)\s+"
    r"\[(?P<level>TRACE|DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL|FATAL)\]\s*(?P<body>.*)$",
    re.IGNORECASE,
)
_LOCAL_WERKZEUG_API_ACCESS = re.compile(
    r'^(?:127\.0\.0\.1|::1|\[::1\]|localhost)\s+-\s+-\s+\[[^\]\r\n]+\]\s+'
    r'"(?:GET|HEAD|POST|PUT|PATCH|DELETE|OPTIONS)\s+/api(?:[/?][^"\s]*)?\s+'
    r'HTTP/\d(?:\.\d)?"\s+\d{3}(?:\s|$)',
    re.IGNORECASE,
)
_COMPONENT = re.compile(r"^\[([^\]\r\n]{1,80})\]\s*")
_SECRET_KEY = (
    r"(?:api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|"
    r"client[_-]?secret|authorization[_ -]?code|callback[_ -]?code|oauth[_ -]?code|"
    r"activation[_-]?id|auth[_-]?state|state|nonce|session[_-]?id|"
    r"auth[_-]?url|callback[_-]?url|redirect[_-]?url|code[_-]?url|"
    r"code[_-]?verifier|code[_-]?challenge|authorization|bearer|"
    r"password|passwd|totp(?:[_-]?secret)?|2fa(?:[_-]?secret)?|cookie|set-cookie|"
    r"webui[_-]?auth[_-]?code|webui[_-]?session[_-]?secret|"
    r"openai-sentinel(?:-so)?-token)"
)
_JSON_SECRET = re.compile(
    rf'(?i)(["\']{_SECRET_KEY}["\']\s*:\s*["\'])(.*?)(["\'])'
)
_ASSIGNMENT_SECRET = re.compile(
    rf"(?i)(\b{_SECRET_KEY}\b\s*[=:：]\s*)([^\s,;&]+)"
)
_QUERY_SECRET = re.compile(
    r"(?i)([?&](?:api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|"
    r"token|key|code|state|nonce|session_id|code_verifier|code_challenge|client_secret)=)([^&#\s]+)"
)
_DICT_CODE_SECRET = re.compile(
    r'(?i)(["\'](?:code|authorization[_-]?code|callback[_-]?code|oauth[_-]?code)'
    r'["\']\s*:\s*["\'])(.*?)(["\'])'
)
_CONTEXT_CODE_SECRET = re.compile(
    r"(?i)((?:authorization|callback|oauth)[_ -]?code\s*[=:：]\s*)([^\s,;&]+)"
)
_BEARER_SECRET = re.compile(r"(?i)(\bBearer\s+)([A-Za-z0-9._~+/=-]{8,})")
_JWT_SECRET = re.compile(r"\beyJ[A-Za-z0-9_-]{16,}(?:\.[A-Za-z0-9_-]{8,}){1,2}\b")
_AUTH_CODE_SECRET = re.compile(r"\bac_[A-Za-z0-9_-]{8,}\b")
_OTP_SECRET = re.compile(
    r"(?i)((?:OTP|one[- ]time code|verification code|\bcode\b|\u9a8c\u8bc1\u7801|\u9a8c\u8bc1\u7801\u662f|\u6536\u5230\uff1a)[^\d\r\n]{0,16})(\d{4,8})"
)
_OLD_OTP_SECRET = re.compile(
    r"(?i)((?:\u66ff\u6362\u4e4b\u524d\u7684|previous OTP)[^\S\r\n]*)(\d{4,8})"
)
_PASSWORD_TOTP_MATERIAL = re.compile(
    r"(?i)([A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9.-]+\.[A-Z]{2,63})"
    r"(?:\||----|====)([^\r\n]+)(?:\||----|====)([A-Z2-7][A-Z2-7=\s-]{7,})"
)
_GENERIC_API_KEY_MATERIAL = re.compile(
    r"(?i)([A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9.-]+\.[A-Z]{2,63})"
    r"((?:----|====))(?!https?://)([^\s\r\n]+)"
)
_OTPAUTH_URI = re.compile(r"(?i)\botpauth://[^\s<>'\"(){}\uff0c\u3002\uff1b]+")
_EMAIL_ADDRESS = re.compile(
    r"(?i)(?<![A-Z0-9.!#$%&'*+/=?^_`{|}~-])"
    r"([A-Z0-9.!#$%&'*+/=?^_`{|}~-]+)@"
    r"([A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?"
    r"(?:\.[A-Z0-9](?:[A-Z0-9-]{0,61}[A-Z0-9])?)+)"
    r"(?![A-Z0-9-])"
)
_PHONE_SECRET = re.compile(
    r"(?i)((?:phone(?:_?number|[_-]?e164)?|e\.?164|actualvisible|visiblevalue|hiddenvalue|"
    r"visible|hidden|actual|raw_phone|normalized|\u5df2\u53d6\u53f7|"
    r"\u624b\u673a\u53f7(?:\s*E\.?164|\u8f93\u5165\u503c)?|\u53f7\u7801)"
    r"\s*[=:：]?\s*[\"']?\+?)(\d{7,15})"
)
_E164_PHONE = re.compile(r"(?<![\w])\+(\d{7,15})\b")
_HTTP_URL = re.compile(r"https?://[^\s<>'\"(){}，。；]+", re.IGNORECASE)
_SENSITIVE_MAILBOX_PATH = re.compile(
    r"(?i)(/(?:message|messages)/)[^\s<>'\"(){}，。；]+"
)
_CONTROL_CHARACTERS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_BIDI_CONTROLS = re.compile("[\u202a-\u202e\u2066-\u2069]")
_USER_HOME = re.compile(r"(?i)(?:[A-Z]:\\Users\\[^\\\s]+|/home/[^/\s]+)")

_SEVERITY = {
    "TRACE": ("TRACE", 1),
    "DEBUG": ("DEBUG", 5),
    "INFO": ("INFO", 9),
    "WARNING": ("WARN", 13),
    "WARN": ("WARN", 13),
    "ERROR": ("ERROR", 17),
    "CRITICAL": ("FATAL", 21),
    "FATAL": ("FATAL", 21),
}
_LEVEL_FILTERS = {"all", "problem", "trace", "debug", "info", "warn", "error", "fatal", "unknown"}
_TIMELINE_LEVEL_FILTERS = {"important", "all", "problem", "warn", "info"}
_ACCOUNT_LOG_NAME = re.compile(r"^codex-(?P<account_id>[0-9a-f]{24})-", re.IGNORECASE)


def _iso_timestamp(value: float) -> str:
    return datetime.fromtimestamp(value, tz=timezone.utc).isoformat()


def _artifact_id(kind: str, relative_name: str) -> str:
    value = f"{kind}:{relative_name}".encode("utf-8")
    return hashlib.sha256(value).hexdigest()[:24]


def _inside(root: Path, candidate: Path) -> bool:
    try:
        candidate.relative_to(root)
        return True
    except ValueError:
        return False


def _safe_oauth_metadata(payload: dict[str, Any]) -> dict[str, str]:
    """Extract display-only OAuth metadata without returning any token value."""

    auth: dict[str, Any] = {}
    for token_key in ("id_token", "access_token"):
        token = str(payload.get(token_key) or "")
        parts = token.split(".")
        if len(parts) < 2 or len(parts[1]) > 128 * 1024:
            continue
        try:
            encoded = parts[1] + "=" * (-len(parts[1]) % 4)
            claims = json.loads(base64.urlsafe_b64decode(encoded).decode("utf-8"))
        except (binascii.Error, UnicodeDecodeError, ValueError):
            continue
        if not isinstance(claims, dict):
            continue
        candidate = claims.get("https://api.openai.com/auth")
        if isinstance(candidate, dict):
            auth = candidate
            break

    plan_type = _normalized_plan_type(
        payload.get("plan_type") or auth.get("chatgpt_plan_type") or ""
    )
    active_until = str(
        payload.get("subscription_active_until")
        or auth.get("chatgpt_subscription_active_until")
        or ""
    ).strip()
    if active_until:
        try:
            parsed = datetime.fromisoformat(active_until.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                active_until = ""
        except ValueError:
            active_until = ""
    account_id = str(
        payload.get("account_id") or auth.get("chatgpt_account_id") or ""
    ).strip()
    if len(account_id) > 14:
        account_hint = f"{account_id[:8]}…{account_id[-4:]}"
    else:
        account_hint = account_id
    return {
        "plan_type": plan_type[:40],
        "subscription_active_until": active_until[:80],
        "subscription_checked_at": str(payload.get("subscription_checked_at") or "")[:80],
        "subscription_source": str(payload.get("subscription_source") or "")[:40],
        "subscription_error": str(payload.get("subscription_error") or "")[:160],
        "account_hint": account_hint[:40],
    }


def _redact_log_text(value: str) -> str:
    """Remove credentials and account identifiers from WebUI log details."""

    text = _ANSI_ESCAPE.sub("", str(value or ""))
    text = _CONTROL_CHARACTERS.sub("", text)
    text = _BIDI_CONTROLS.sub("", text)
    # Imported password/TOTP material can otherwise evade the labelled-secret
    # rules because the separators carry the only context.  Keep the address
    # until the final email pass so it receives the same stable masking.
    text = _PASSWORD_TOTP_MATERIAL.sub(r"\1|[REDACTED]|[REDACTED]", text)
    text = _GENERIC_API_KEY_MATERIAL.sub(r"\1\2[REDACTED]", text)
    # An otpauth URI contains both the Base32 seed and often the account name.
    # Redact the whole URI instead of trying to preserve its non-secret query.
    text = _OTPAUTH_URI.sub("[REDACTED-OTPAUTH]", text)
    text = _JSON_SECRET.sub(r"\1[REDACTED]\3", text)
    text = _DICT_CODE_SECRET.sub(r"\1[REDACTED]\3", text)
    text = _QUERY_SECRET.sub(r"\1[REDACTED]", text)
    text = _BEARER_SECRET.sub(r"\1[REDACTED]", text)
    text = _ASSIGNMENT_SECRET.sub(r"\1[REDACTED]", text)
    text = _CONTEXT_CODE_SECRET.sub(r"\1[REDACTED]", text)
    text = _JWT_SECRET.sub("[REDACTED-JWT]", text)
    text = _AUTH_CODE_SECRET.sub("[REDACTED-AUTH-CODE]", text)
    text = _OTP_SECRET.sub(r"\1[REDACTED]", text)
    text = _OLD_OTP_SECRET.sub(r"\1[REDACTED]", text)
    # Generic mailbox URLs commonly carry the access token and address in the
    # path rather than in a query string.  This also catches urllib3's relative
    # request target, which has no scheme/host for _HTTP_URL to match.
    text = _SENSITIVE_MAILBOX_PATH.sub(r"\1[REDACTED]", text)

    def mask_phone(match: re.Match) -> str:
        digits = match.group(2)
        return f"{match.group(1)}***{digits[-4:]}"

    text = _PHONE_SECRET.sub(mask_phone, text)
    text = _E164_PHONE.sub(lambda match: f"+***{match.group(1)[-4:]}", text)

    def remove_url_query(match: re.Match) -> str:
        raw = match.group(0)
        try:
            parts = urlsplit(raw)
        except ValueError:
            return "[REDACTED-URL]"
        if not parts.query and not parts.fragment:
            return raw
        return urlunsplit((parts.scheme, parts.netloc, parts.path, "[REDACTED]", ""))

    text = _HTTP_URL.sub(remove_url_query, text)
    text = _USER_HOME.sub("[USER_HOME]", text)

    def mask_email(match: re.Match) -> str:
        local = match.group(1)
        return f"{local[0]}***@{match.group(2)}"

    return _EMAIL_ADDRESS.sub(mask_email, text)


def _event_timestamp(value: str) -> str:
    if not value:
        return ""
    for pattern in ("%Y-%m-%d %H:%M:%S,%f", "%Y-%m-%d %H:%M:%S"):
        try:
            # Source logs use local wall-clock time. astimezone() attaches the
            # host timezone so the API returns a valid ISO-8601 timestamp.
            return datetime.strptime(value, pattern).astimezone().isoformat()
        except ValueError:
            continue
    return value


def _decode_log_bytes(payload: bytes) -> str:
    """Decode current UTF-8 logs while retaining compatibility with Windows CP936 logs."""

    try:
        return payload.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        try:
            return payload.decode("gb18030", errors="strict")
        except UnicodeDecodeError:
            # A damaged or mixed-encoding log should remain viewable. This final
            # fallback is intentionally reached only after both strict decoders.
            return payload.decode("utf-8", errors="replace")


def _read_log_text(path: Path) -> str:
    """Read a complete log for the backwards-compatible single-file API."""

    return _decode_log_bytes(path.read_bytes())


def _read_log_tail_text(path: Path, *, size: int, max_bytes: int) -> tuple[str, bool]:
    """Read at most the complete lines in the last ``max_bytes`` of a log."""

    truncated = size > max_bytes
    with path.open("rb") as handle:
        if truncated:
            handle.seek(max(0, size - max_bytes))
        payload = handle.read(max_bytes)
    if truncated:
        # The first bytes usually start in the middle of a UTF-8 character or
        # log record. Dropping that partial line also prevents it being joined
        # to the following record as a misleading continuation.
        newline = payload.find(b"\n")
        payload = payload[newline + 1 :] if newline >= 0 else b""
    return _decode_log_bytes(payload), truncated


def _timeline_stage(body: str, category: str) -> str:
    lowered = str(body or "").casefold()
    if category == "system":
        return "系统"
    if any(
        marker in lowered
        for marker in ("手机验证", "手机号验证", "phone_verification_required", "add-phone", "phone-otp")
    ):
        return "手机验证"
    if "[outlook]" in lowered or "邮箱 otp" in lowered or "邮箱验证码" in lowered:
        return "邮箱验证"
    if any(marker in lowered for marker in ("sentinel", "turnstile", "captcha")):
        return "安全验证"
    if any(
        marker in lowered
        for marker in ("authorization code", "换 token", "oauth", "开始授权", "授权地址")
    ):
        return "OAuth"
    if "成功：" in body or "失败：" in body:
        return "任务结果"
    return "登录"


def _timeline_summary(body: str) -> str:
    """Turn a technical record into a short operator-facing Chinese summary."""

    detail = re.sub(r"^\[[^\]\r\n]{1,80}\]\s*", "", str(body or "").strip())
    lowered = detail.casefold()
    if "phone_verification_required" in lowered:
        return "需要手机验证，已停止登录。请在官方页面完成验证后重试。"
    if "invalid_state" in lowered or "sign-in session is no longer valid" in lowered:
        return "登录会话失效，请重新登录"
    if "phone_number_in_use" in lowered or "phone number already in use" in lowered:
        return "号码已被使用"
    if "fraud_guard" in lowered or "suspicious behavior" in lowered:
        return "验证请求被拒绝"
    if "rate_limit_exceeded" in lowered:
        return "登录请求过多"
    if "tls connect error" in lowered or "sslerror" in lowered:
        return "TLS 网络连接失败"
    if "[REDACTED]" in detail and "邮箱 otp 收到" in lowered:
        return "已收到邮箱验证码"
    if "邮箱 otp 验证通过" in lowered:
        return "邮箱验证码验证成功"
    if "等待邮箱 otp" in lowered or ("已提交邮箱" in detail and "otp" in lowered):
        return "等待邮箱验证码"
    if "成功：" in detail:
        return "OAuth 登录成功，凭证已保存"
    if "失败：" in detail:
        reason = detail.split("失败：", 1)[-1].strip()
        return ("任务失败：" + reason)[:240]
    compact = " ".join(detail.split())
    return compact[:240] if compact else "日志事件"


def _timeline_is_important(*, body: str, stage: str, summary: str, severity: str) -> bool:
    """Keep the default operator timeline focused on decisions and milestones."""

    if str(severity or "").strip().lower() in {"warn", "error", "fatal"}:
        return True
    if stage == "任务结果":
        return True
    lowered = str(body or "").casefold()
    markers = (
        "codex-only start",
        "开始授权",
        "邮箱 otp 收到",
        "邮箱 otp 验证通过",
        "已收到邮箱验证码",
        "邮箱验证码验证成功",
        "phone_verification_required",
        "fraud_guard",
        "rate_limit_exceeded",
        "换 token 成功",
        "oauth 登录成功",
        "凭证已保存",
    )
    return any(marker in lowered for marker in markers) or summary.startswith("任务失败")


def _timeline_is_problem(*, body: str, summary: str, severity: str) -> bool:
    """Classify final task failures as problems even when logged as WARNING."""

    if str(severity or "").strip().lower() in {"error", "fatal"}:
        return True
    original = str(body or "").strip()
    final_detail = re.sub(r"^\[[^\]\r\n]{1,80}\]\s*", "", original)
    if final_detail.startswith("失败："):
        return True
    lowered = original.casefold()
    return summary.startswith("任务失败") or any(
        marker in lowered
        for marker in (
            "pipeline worker job failed",
            "codex oauth 失败",
            "服务重启中断了上一次任务",
        )
    )


def _component_name(body: str, category: str) -> str:
    matched = _COMPONENT.match(body or "")
    if matched:
        return matched.group(1).strip()
    return "Codex OAuth" if category == "oauth" else "WebUI"


def _parse_log_events(text: str, *, relative: str, category: str) -> list[dict[str, Any]]:
    """Map Python text logs to an OpenTelemetry-shaped event collection."""

    redacted = _redact_log_text(text).replace("\r\n", "\n").replace("\r", "\n")
    rows: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None

    def finish() -> None:
        nonlocal current
        if current is None:
            return
        current["body"] = "\n".join(current.pop("_body_lines"))
        current["raw"] = "\n".join(current.pop("_raw_lines"))
        current["line_end"] = current.pop("_line_end")
        current["instrumentation_scope"] = {
            "name": _component_name(current["body"], category)
        }
        rows.append(current)
        current = None

    for line_number, line in enumerate(redacted.splitlines(), start=1):
        if len(line) > 65536:
            line = "[超长日志行已省略]"
        matched = _LOG_RECORD.match(line)
        if matched:
            finish()
            original_level = matched.group("level").upper()
            severity_text, severity_number = _SEVERITY.get(original_level, (original_level, 0))
            body = matched.group("body")
            current = {
                "timestamp": _event_timestamp(matched.group("timestamp")),
                "severity_text": severity_text,
                "severity_number": severity_number,
                "severity_original": original_level,
                "event_name": "log.record",
                "resource": {"service.name": "codex-auto-sms-receiver"},
                "attributes": {
                    "event.dataset": category,
                    "log.file.name": relative,
                },
                "line_start": line_number,
                "_line_end": line_number,
                "_body_lines": [body],
                "_raw_lines": [line],
            }
            continue

        if not line and current is None:
            continue
        if (
            current is not None
            and current.get("severity_text") == "UNKNOWN"
            and line
            and not line[:1].isspace()
        ):
            finish()
        if current is None:
            current = {
                "timestamp": "",
                "severity_text": "UNKNOWN",
                "severity_number": 0,
                "severity_original": "",
                "event_name": "log.record",
                "resource": {"service.name": "codex-auto-sms-receiver"},
                "attributes": {
                    "event.dataset": category,
                    "log.file.name": relative,
                },
                "line_start": line_number,
                "_line_end": line_number,
                "_body_lines": [line],
                "_raw_lines": [line],
            }
        else:
            current["_line_end"] = line_number
            current["_body_lines"].append(line)
            current["_raw_lines"].append(line)
    finish()

    # The browser polls local API endpoints. Werkzeug writes every poll to the
    # same stderr log, so showing those records creates a noisy feedback loop.
    # Match only loopback request lines under /api; other access and app logs stay.
    rows = [
        item
        for item in rows
        if not _LOCAL_WERKZEUG_API_ACCESS.match(str(item.get("body") or "").strip())
    ]
    for index, item in enumerate(rows):
        item["event_index"] = index
    return rows


class ArtifactStore:
    """Index and resolve OAuth credential/log artifacts without exposing paths or tokens."""

    def __init__(self, data_dir: Path, log_dir: Path):
        self.data_dir = Path(data_dir)
        self.log_dir = Path(log_dir)
        self.credential_dir = self.data_dir / "codex_accounts"
        self._timeline_cache: OrderedDict[
            tuple[str, int, int], tuple[tuple[dict[str, Any], ...], bool]
        ] = OrderedDict()
        self._timeline_cache_lock = threading.RLock()
        self._credential_meta_cache: OrderedDict[
            tuple[str, int, int], dict[str, Any]
        ] = OrderedDict()
        self._credential_meta_cache_lock = threading.RLock()
        self._log_events_cache: OrderedDict[
            tuple[str, int, int], tuple[list[dict[str, Any]], dict[str, int]]
        ] = OrderedDict()
        self._log_events_cache_lock = threading.RLock()

    @staticmethod
    def _files(root: Path, pattern: str, *, recursive: bool) -> Iterable[tuple[Path, str]]:
        if not root.is_dir():
            return []
        resolved_root = root.resolve()
        iterator = root.rglob(pattern) if recursive else root.glob(pattern)
        rows: list[tuple[Path, str]] = []
        for path in iterator:
            try:
                resolved = path.resolve(strict=True)
                if not resolved.is_file() or not _inside(resolved_root, resolved):
                    continue
                relative = resolved.relative_to(resolved_root).as_posix()
            except (OSError, ValueError):
                continue
            rows.append((resolved, relative))
        return rows

    @staticmethod
    def _credential_metadata(path: Path) -> dict[str, Any]:
        try:
            if path.stat().st_size > _MAX_METADATA_JSON_BYTES:
                raise ValueError("file too large")
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {
                "kind": "invalid",
                "email": "",
                "expired": "",
                "has_access_token": False,
                "has_refresh_token": False,
                "has_id_token": False,
                "exportable": False,
                "plan_type": "",
                "subscription_active_until": "",
                "subscription_checked_at": "",
                "subscription_source": "",
                "subscription_error": "",
                "account_hint": "",
            }
        if not isinstance(payload, dict):
            payload = {}
        type_name = str(payload.get("type") or "").strip().lower()
        access = bool(str(payload.get("access_token") or "").strip())
        refresh = bool(str(payload.get("refresh_token") or "").strip())
        id_token = bool(str(payload.get("id_token") or "").strip())
        has_token = access or refresh or id_token
        if type_name in {"codex_cpa_callback", "codex_sub2_callback"}:
            kind = "receipt"
        elif type_name == "codex" and has_token:
            kind = "credential"
        elif has_token:
            kind = "credential"
        else:
            kind = "record"
        email = str(payload.get("email") or "").strip()[:320]
        expired = str(payload.get("expired") or payload.get("expires_at") or "").strip()[:80]
        oauth_metadata = _safe_oauth_metadata(payload)
        return {
            "kind": kind,
            "email": email,
            "expired": expired,
            "has_access_token": access,
            "has_refresh_token": refresh,
            "has_id_token": id_token,
            "exportable": kind == "credential" and has_token,
            **oauth_metadata,
        }

    def _cached_credential_metadata(self, path: Path, stat: Any) -> dict[str, Any]:
        cache_key = (str(path), int(stat.st_mtime_ns), int(stat.st_size))
        with self._credential_meta_cache_lock:
            cached = self._credential_meta_cache.get(cache_key)
            if cached is not None:
                self._credential_meta_cache.move_to_end(cache_key)
                return dict(cached)
        metadata = self._credential_metadata(path)
        with self._credential_meta_cache_lock:
            self._credential_meta_cache[cache_key] = dict(metadata)
            self._credential_meta_cache.move_to_end(cache_key)
            while len(self._credential_meta_cache) > 4096:
                self._credential_meta_cache.popitem(last=False)
        return metadata

    def list_credentials(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for path, relative in self._files(self.credential_dir, "*.json", recursive=False):
            try:
                stat = path.stat()
            except OSError:
                continue
            metadata = self._cached_credential_metadata(path, stat)
            rows.append(
                {
                    "id": _artifact_id("credential", relative),
                    "name": path.name,
                    "size": stat.st_size,
                    "modified_at": _iso_timestamp(stat.st_mtime),
                    **metadata,
                }
            )
        rows.sort(key=lambda row: str(row["modified_at"]), reverse=True)
        return rows

    def list_logs(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for path, relative in self._files(self.log_dir, "*.log", recursive=True):
            try:
                stat = path.stat()
            except OSError:
                continue
            name_lower = path.name.lower()
            rows.append(
                {
                    "id": _artifact_id("log", relative),
                    "name": relative,
                    "category": "oauth" if name_lower.startswith("codex-") else "system",
                    "size": stat.st_size,
                    "modified_at": _iso_timestamp(stat.st_mtime),
                    "downloadable": True,
                }
            )
        rows.sort(key=lambda row: str(row["modified_at"]), reverse=True)
        return rows

    def overview(self) -> dict[str, Any]:
        credentials = self.list_credentials()
        logs = self.list_logs()
        return {
            "credentials": credentials,
            "logs": logs,
            "counts": {
                "credentials": sum(1 for item in credentials if item["exportable"]),
                "receipts": sum(1 for item in credentials if item["kind"] == "receipt"),
                "logs": len(logs),
                "oauth_logs": sum(1 for item in logs if item["category"] == "oauth"),
            },
        }

    def _resolve(self, kind: str, artifact_id: str) -> tuple[Path, str] | None:
        artifact_id = str(artifact_id or "").strip().lower()
        if len(artifact_id) != 24 or any(character not in "0123456789abcdef" for character in artifact_id):
            return None
        if kind == "credential":
            root, pattern, recursive = self.credential_dir, "*.json", False
        elif kind == "log":
            root, pattern, recursive = self.log_dir, "*.log", True
        else:
            return None
        for path, relative in self._files(root, pattern, recursive=recursive):
            if _artifact_id(kind, relative) == artifact_id:
                return path, relative
        return None

    def credential_file(self, artifact_id: str) -> Path | None:
        value = self._resolve("credential", artifact_id)
        return value[0] if value else None

    def exportable_credential_for_email(self, email: str) -> dict[str, Any] | None:
        """Return the newest exportable credential metadata matching an account email."""

        target = str(email or "").strip().casefold()
        if not target:
            return None
        return next(
            (
                item
                for item in self.list_credentials()
                if item.get("exportable")
                and str(item.get("email") or "").strip().casefold() == target
            ),
            None,
        )

    def exportable_credential_file(
        self, artifact_id: str, *, expected_email: str | None = None
    ) -> Path | None:
        resolved = self._resolve("credential", artifact_id)
        if resolved is None:
            return None
        path, _ = resolved
        metadata = self._credential_metadata(path)
        if not metadata.get("exportable"):
            return None
        if expected_email and str(metadata.get("email") or "").strip().casefold() != str(
            expected_email
        ).strip().casefold():
            return None
        return path

    def delete_credentials(self, artifact_ids: list[str]) -> int:
        """Delete selected credential artifacts after resolving every ID first."""

        normalized = list(dict.fromkeys(str(value or "").strip().lower() for value in artifact_ids))
        if not normalized or any(not value for value in normalized):
            raise ValueError("请至少选择一个凭证")
        paths: list[Path] = []
        for artifact_id in normalized:
            path = self.exportable_credential_file(artifact_id)
            if path is None:
                raise KeyError("所选凭证不存在或不可删除")
            paths.append(path)
        for path in paths:
            path.unlink()
        return len(paths)

    def log_file(self, artifact_id: str) -> Path | None:
        value = self._resolve("log", artifact_id)
        return value[0] if value else None

    def read_log_events(
        self,
        artifact_id: str,
        *,
        offset: int = 0,
        limit: int = 200,
        level: str = "all",
        query: str = "",
        order: str = "desc",
    ) -> dict[str, Any] | None:
        """Return a redacted, filtered page of OpenTelemetry-shaped log records."""

        resolved = self._resolve("log", artifact_id)
        if resolved is None:
            return None
        path, relative = resolved
        try:
            stat = path.stat()
        except OSError:
            return None
        if stat.st_size > _MAX_VIEW_LOG_BYTES:
            raise ValueError("日志文件超过前端查看上限（32 MB），请下载后查看")
        if offset < 0:
            raise ValueError("日志偏移量不能为负数")
        if limit < 1 or limit > _MAX_LOG_PAGE_SIZE:
            raise ValueError(f"每页日志数量必须在 1 - {_MAX_LOG_PAGE_SIZE} 之间")
        normalized_level = str(level or "all").strip().lower()
        if normalized_level not in _LEVEL_FILTERS:
            raise ValueError("日志级别筛选格式不正确")
        normalized_order = str(order or "desc").strip().lower()
        if normalized_order not in {"asc", "desc"}:
            raise ValueError("日志排序仅支持 asc / desc")
        normalized_query = str(query or "").strip()
        if len(normalized_query) > 200 or any(ord(char) < 32 for char in normalized_query):
            raise ValueError("日志搜索关键词过长或包含控制字符")

        category = "oauth" if path.name.lower().startswith("codex-") else "system"
        cache_key = (relative, int(stat.st_mtime_ns), int(stat.st_size))
        cached_pair = None
        with self._log_events_cache_lock:
            cached_pair = self._log_events_cache.get(cache_key)
            if cached_pair is not None:
                self._log_events_cache.move_to_end(cache_key)
        if cached_pair is not None:
            events, cached_counts = cached_pair
            level_counts = dict(cached_counts)
        else:
            try:
                content = _read_log_text(path)
            except OSError as exc:
                raise OSError(f"无法读取日志文件: {type(exc).__name__}") from exc
            events = _parse_log_events(content, relative=relative, category=category)

            level_counts = {name: 0 for name in ("trace", "debug", "info", "warn", "error", "fatal", "unknown")}
            for event in events:
                key = str(event.get("severity_text") or "unknown").lower()
                key = key if key in level_counts else "unknown"
                level_counts[key] += 1
            with self._log_events_cache_lock:
                self._log_events_cache[cache_key] = (events, dict(level_counts))
                self._log_events_cache.move_to_end(cache_key)
                while len(self._log_events_cache) > 16:
                    self._log_events_cache.popitem(last=False)

        filtered = events
        if normalized_level == "problem":
            filtered = [
                event
                for event in filtered
                if str(event.get("severity_text") or "unknown").lower() in {"error", "fatal"}
            ]
        elif normalized_level != "all":
            filtered = [
                event
                for event in filtered
                if str(event.get("severity_text") or "unknown").lower() == normalized_level
            ]
        if normalized_query:
            needle = normalized_query.casefold()
            filtered = [
                event
                for event in filtered
                if needle
                in "\n".join(
                    (
                        str(event.get("timestamp") or ""),
                        str(event.get("severity_text") or ""),
                        str((event.get("instrumentation_scope") or {}).get("name") or ""),
                        str(event.get("body") or ""),
                    )
                ).casefold()
            ]
        if normalized_order == "desc":
            filtered = list(reversed(filtered))

        page = filtered[offset : offset + limit]
        observed_at = _iso_timestamp(stat.st_mtime)
        return {
            "schema": {
                "name": "OpenTelemetry LogRecord",
                "field_mapping": {
                    "timestamp": "@timestamp",
                    "severity_text": "log.level",
                    "body": "message",
                    "resource.service.name": "service.name",
                    "instrumentation_scope.name": "log.logger",
                    "attributes.event.dataset": "event.dataset",
                    "attributes.log.file.name": "log.file.name",
                },
            },
            "log": {
                "id": str(artifact_id),
                "name": relative,
                "category": category,
                "size": stat.st_size,
                "modified_at": observed_at,
                "redacted": True,
            },
            "total_events": len(events),
            "filtered_events": len(filtered),
            "level_counts": level_counts,
            "offset": offset,
            "limit": limit,
            "order": normalized_order,
            "has_more": offset + len(page) < len(filtered),
            "next_offset": offset + len(page),
            "events": page,
        }

    def _timeline_events_for_file(
        self,
        path: Path,
        relative: str,
        *,
        size: int,
        mtime_ns: int,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Return cached redacted events parsed from a bounded file tail."""

        cache_key = (str(path), int(mtime_ns), int(size))
        with self._timeline_cache_lock:
            cached = self._timeline_cache.get(cache_key)
            if cached is not None:
                self._timeline_cache.move_to_end(cache_key)
                events, truncated = cached
                return [dict(event) for event in events], truncated

        content, truncated = _read_log_tail_text(
            path,
            size=size,
            max_bytes=_TIMELINE_TAIL_BYTES,
        )
        category = "oauth" if path.name.lower().startswith("codex-") else "system"
        parsed = _parse_log_events(content, relative=relative, category=category)[
            -_TIMELINE_EVENTS_PER_FILE:
        ]
        immutable = tuple(dict(event) for event in parsed)
        with self._timeline_cache_lock:
            # A growing file creates a new key. Remove old versions for the
            # same path so frequently updated server logs cannot fill the LRU.
            stale = [key for key in self._timeline_cache if key[0] == str(path)]
            for key in stale:
                self._timeline_cache.pop(key, None)
            self._timeline_cache[cache_key] = (immutable, truncated)
            self._timeline_cache.move_to_end(cache_key)
            while len(self._timeline_cache) > _TIMELINE_CACHE_FILES:
                self._timeline_cache.popitem(last=False)
        return [dict(event) for event in immutable], truncated

    def read_log_timeline(
        self,
        *,
        offset: int = 0,
        limit: int = 100,
        level: str = "all",
        query: str = "",
        account_emails: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Aggregate recent, redacted events without loading complete log files."""

        if offset < 0:
            raise ValueError("日志偏移量不能为负数")
        if limit < 1 or limit > _MAX_TIMELINE_PAGE_SIZE:
            raise ValueError(f"每页时间线数量必须在 1 - {_MAX_TIMELINE_PAGE_SIZE} 之间")
        normalized_level = str(level or "all").strip().lower()
        if normalized_level not in _TIMELINE_LEVEL_FILTERS:
            raise ValueError("时间线级别仅支持 important / all / problem / warn / info")
        normalized_query = str(query or "").strip()
        if len(normalized_query) > 200 or any(ord(char) < 32 for char in normalized_query):
            raise ValueError("日志搜索关键词过长或包含控制字符")
        normalized_account_emails = {
            str(account_id or "").strip().lower(): str(email or "").strip()
            for account_id, email in (account_emails or {}).items()
            if str(account_id or "").strip()
        }

        files: list[tuple[int, int, Path, str]] = []
        for path, relative in self._files(self.log_dir, "*.log", recursive=True):
            if any(part.casefold() == "archive" for part in relative.split("/")):
                continue
            try:
                stat = path.stat()
            except OSError:
                continue
            files.append((stat.st_mtime_ns, stat.st_size, path, relative))
        files.sort(key=lambda item: (item[0], item[3]), reverse=True)
        files_total = len(files)
        files = files[:_TIMELINE_CACHE_FILES]

        candidates: list[dict[str, Any]] = []
        skipped_files = 0
        for mtime_ns, size, path, relative in files:
            try:
                parsed, tail_truncated = self._timeline_events_for_file(
                    path,
                    relative,
                    size=size,
                    mtime_ns=mtime_ns,
                )
            except OSError:
                skipped_files += 1
                continue
            category = "oauth" if path.name.lower().startswith("codex-") else "system"
            matched_account = _ACCOUNT_LOG_NAME.match(path.name)
            account_id = matched_account.group("account_id").lower() if matched_account else ""
            modified_at = _iso_timestamp(mtime_ns / 1_000_000_000)
            source = {
                "id": _artifact_id("log", relative),
                "name": relative,
                "modified_at": modified_at,
                "tail_truncated": tail_truncated,
            }
            for event in parsed:
                detail = str(event.get("body") or "")
                raw = str(event.get("raw") or detail)
                event_index = int(event.get("event_index") or 0)
                stage = _timeline_stage(detail, category)
                summary = _timeline_summary(detail)
                severity = str(event.get("severity_text") or "")
                event.update(
                    {
                        "id": hashlib.sha256(
                            f"{relative}:{mtime_ns}:{event_index}".encode("utf-8")
                        ).hexdigest()[:24],
                        "account_id": account_id,
                        "account_email": normalized_account_emails.get(account_id, ""),
                        "category": category,
                        "stage": stage,
                        "summary": summary,
                        "problem": _timeline_is_problem(
                            body=detail,
                            summary=summary,
                            severity=severity,
                        ),
                        "important": _timeline_is_important(
                            body=detail,
                            stage=stage,
                            summary=summary,
                            severity=severity,
                        ),
                        "detail": detail,
                        "raw": raw,
                        "source": source,
                        "_sort_timestamp": str(event.get("timestamp") or modified_at),
                        "_source_mtime_ns": mtime_ns,
                    }
                )
                candidates.append(event)

        # Dedicated per-account files intentionally duplicate worker output
        # also written to server stderr. Keep one copy, preferring the event
        # that carries an account id so the timeline can identify its owner.
        deduplicated: dict[tuple[str, str, str], dict[str, Any]] = {}
        for event in candidates:
            key = (
                str(event.get("timestamp") or ""),
                str(event.get("severity_text") or ""),
                str(event.get("detail") or ""),
            )
            previous = deduplicated.get(key)
            if previous is None or (event.get("account_id") and not previous.get("account_id")):
                deduplicated[key] = event
        events = list(deduplicated.values())
        events.sort(
            key=lambda event: (
                str(event.get("_sort_timestamp") or ""),
                int(event.get("_source_mtime_ns") or 0),
                int(event.get("event_index") or 0),
            ),
            reverse=True,
        )

        level_counts = {
            name: 0 for name in ("trace", "debug", "info", "warn", "error", "fatal", "unknown")
        }
        for event in events:
            key = str(event.get("severity_text") or "unknown").lower()
            level_counts[key if key in level_counts else "unknown"] += 1
        level_counts["problem"] = sum(1 for event in events if event.get("problem"))
        level_counts["important"] = sum(1 for event in events if event.get("important"))

        filtered = events
        if normalized_level == "important":
            filtered = [event for event in filtered if event.get("important")]
        elif normalized_level == "problem":
            filtered = [event for event in filtered if event.get("problem")]
        elif normalized_level != "all":
            filtered = [
                event
                for event in filtered
                if str(event.get("severity_text") or "").lower() == normalized_level
            ]
        if normalized_query:
            needle = normalized_query.casefold()
            filtered = [
                event
                for event in filtered
                if needle
                in "\n".join(
                    (
                        str(event.get("timestamp") or ""),
                        str(event.get("stage") or ""),
                        str(event.get("summary") or ""),
                        str(event.get("detail") or ""),
                        str(event.get("account_id") or ""),
                        str(event.get("account_email") or ""),
                        str((event.get("source") or {}).get("name") or ""),
                    )
                ).casefold()
            ]

        page = filtered[offset : offset + limit]
        for event in page:
            event.pop("_sort_timestamp", None)
            event.pop("_source_mtime_ns", None)
        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "events": page,
            "total_events": len(events),
            "filtered_events": len(filtered),
            "offset": offset,
            "limit": limit,
            "has_more": offset + len(page) < len(filtered),
            "next_offset": offset + len(page),
            "level_counts": level_counts,
            "files_total": files_total,
            "files_scanned": len(files) - skipped_files,
            "files_skipped": skipped_files,
            "tail_bytes": _TIMELINE_TAIL_BYTES,
            "events_per_file": _TIMELINE_EVENTS_PER_FILE,
            "redacted": True,
        }

    def exportable_credential_files(self) -> list[tuple[Path, str]]:
        metadata_by_name = {item["name"]: item for item in self.list_credentials()}
        rows: list[tuple[Path, str]] = []
        for path, relative in self._files(self.credential_dir, "*.json", recursive=False):
            metadata = metadata_by_name.get(path.name)
            if metadata and metadata.get("exportable"):
                rows.append((path, relative))
        return rows

    def log_files(self) -> list[tuple[Path, str]]:
        return list(self._files(self.log_dir, "*.log", recursive=True))


__all__ = ["ArtifactStore"]
