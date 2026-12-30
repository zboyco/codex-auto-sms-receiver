from __future__ import annotations

import sys
import types
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.notifier import _build_payload, alert_config_snapshot, send_webhook_alert
from src.proxy_chain import (
    _HOP_COOLDOWN_UNTIL,
    _HOP_HEALTH,
    _mark_hop_failed,
    _mark_hop_ok,
    _sort_hops_by_health,
)


def test_webhook_payload_formats_and_rate_limit(tmp_path: Path) -> None:
    assert _build_payload("https://open.feishu.cn/open-apis/bot/v2/hook/abc", "T", "M")["msg_type"] == "text"
    assert _build_payload("https://oapi.dingtalk.com/robot/send?access_token=x", "T", "M")["msgtype"] == "text"
    tg = _build_payload("https://api.telegram.org/bot123/sendMessage", "T", "M", telegram_chat_id="999")
    assert tg["chat_id"] == "999"

    with mock.patch("src.notifier.requests.post") as mock_post:
        mock_post.return_value = types.SimpleNamespace(status_code=200)
        r1 = send_webhook_alert(
            "Test",
            "Body",
            webhook_url="https://example.com/hook",
            dedupe_key="unit-test-key",
            min_interval_seconds=60.0,
            async_send=False,
        )
        r2 = send_webhook_alert(
            "Test",
            "Body",
            webhook_url="https://example.com/hook",
            dedupe_key="unit-test-key",
            min_interval_seconds=60.0,
            async_send=False,
        )
        assert r1["ok"] is True
        assert r2.get("skipped") is True
        assert r2.get("reason") == "rate_limited"
        assert mock_post.call_count == 1

    cfg = alert_config_snapshot(tmp_path)
    assert "sms_auto_failover" not in cfg


def test_proxy_chain_ewma_sorting() -> None:
    _HOP_COOLDOWN_UNTIL.clear()
    _HOP_HEALTH.clear()
    slow_hop = ("127.0.0.1", 20001, "")
    fast_hop = ("127.0.0.1", 7897, "")
    dead_hop = ("127.0.0.1", 20002, "")

    _mark_hop_ok(slow_hop, latency_ms=250.0)
    _mark_hop_ok(fast_hop, latency_ms=20.0)
    _mark_hop_failed(dead_hop, error="TimeoutError")

    ordered = _sort_hops_by_health([slow_hop, dead_hop, fast_hop], hop_offset=0)
    assert ordered[0] == fast_hop
    assert ordered[1] == slow_hop
    assert ordered[2] == dead_hop
