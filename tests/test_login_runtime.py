import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from src import upstream_bridge
from src.codex_service import CodexJobManager
from src.mailbox_store import MailboxStore
from src.settings import Settings
from src.webapp import create_app


@pytest.mark.parametrize("driver", ["protocol", "cloak", "roxy"])
def test_login_availability_does_not_require_sms(monkeypatch, tmp_path: Path, driver: str):
    """各登录驱动在没有短信平台密钥和国家设置时都能提交任务。"""
    project_root = Path(__file__).resolve().parents[1]
    settings = SimpleNamespace(project_root=project_root)
    manager = CodexJobManager(settings, MailboxStore(tmp_path / "data"))
    monkeypatch.setenv("CODEX_OAUTH_DRIVER", driver)
    monkeypatch.setenv("CODEX_AUTH_URL_SOURCE", "local")
    for key in ("HERO_SMS_API_KEY", "HERO_SMS_COUNTRIES", "SMS_PROVIDER", "GETATEXT_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    assert manager.availability() == {"available": True, "reason": ""}
    assert manager.availability(reauth=True) == manager.availability()
    assert "sms_provider" not in manager.runtime_config()

    monkeypatch.setenv("SMS_PROVIDER", "getatext")
    monkeypatch.setenv("HERO_SMS_COUNTRIES", "invalid")
    assert manager.availability()["available"]

    monkeypatch.setenv("CODEX_OAUTH_DRIVER", "unsupported")
    assert not manager.availability()["available"]


def test_public_job_metadata_does_not_expose_local_paths(tmp_path: Path):
    project_root = Path(__file__).resolve().parents[1]
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    log_path = log_dir / "codex.log"
    log_path.write_text("safe log", encoding="utf-8")
    manager = CodexJobManager(
        SimpleNamespace(
            project_root=project_root,
            data_dir=tmp_path / "data",
            log_dir=log_dir,
        ),
        MailboxStore(tmp_path / "data"),
    )
    public = manager._public_job(
        {
            "id": "job-1",
            "status": "running",
            "log_path": str(log_path),
            "credential_path": r"F:\\private\\credential.json",
        }
    )
    assert "log_path" not in public
    assert "credential_path" not in public
    assert public["has_log"] is True
    assert public["has_credential"] is True


@pytest.fixture
def login_flow(tmp_path, monkeypatch):
    """替换网络和邮箱操作，保留 OAuth 分支判断、凭证写入和下载逻辑。"""
    settings = Settings(
        project_root=tmp_path,
        data_dir=tmp_path / "data",
        log_dir=tmp_path / "logs",
        browser_executable=None,
        browser_timeout_seconds=120,
        host="127.0.0.1",
        port=5015,
    )
    # 不加载工作区的 .env，避免真实配置将离线测试切换到其他登录驱动。
    runtime = upstream_bridge.resolve_upstream_root(Path(__file__).resolve().parents[1])
    monkeypatch.setattr(upstream_bridge, "resolve_upstream_root", lambda root: runtime)
    monkeypatch.setenv("WEBUI_AUTH_CODE", "")
    monkeypatch.delenv("CODEX_FORCE_DRIVER", raising=False)
    monkeypatch.setenv("CODEX_OAUTH_DRIVER", "protocol")
    monkeypatch.setenv("CODEX_AUTH_URL_SOURCE", "local")
    monkeypatch.setenv("SMS_PROVIDER", "getatext")
    monkeypatch.setenv("GETATEXT_API_KEY", "unused")
    oauth = upstream_bridge._ensure_upstream_imports(settings)
    monkeypatch.setattr(upstream_bridge, "_ensure_upstream_imports", lambda settings: oauth)
    monkeypatch.setattr(upstream_bridge, "_outlook_otp_provider",
                        lambda mailbox: (lambda *args, **kwargs: "123456", lambda: None))
    monkeypatch.setattr(oauth, "network_preflight", lambda session: None)
    monkeypatch.setattr(oauth, "BrowserSession", SimpleNamespace)
    monkeypatch.setattr(oauth, "_bootstrap_authorize", lambda *args, **kwargs: None)
    monkeypatch.setattr(oauth, "human_delay", lambda *args: None)
    monkeypatch.setattr(oauth, "_submit_email", lambda *args: {"page_type": "email_otp_verification"})
    monkeypatch.setattr(oauth, "_submit_email_otp", lambda *args: {"page_type": "consent"})
    monkeypatch.setattr(oauth, "_do_phone_verification", lambda *args: pytest.fail("不应调用短信服务"))
    monkeypatch.setattr(oauth, "_select_workspace_and_get_callback",
                        lambda session, state: f"http://localhost:1455/auth/callback?code=fake&state={state}")
    monkeypatch.setattr(oauth, "exchange_codex_token",
                        lambda *args: {"access_token": "test-access", "refresh_token": "test-refresh"})
    monkeypatch.setattr(oauth, "_parse_id_token", lambda token: {"email": "owner@example.test"})
    return settings, oauth, {"email": "owner@example.test", "source": "outlook"}


@pytest.mark.parametrize("reauth", [False, True])
def test_login_saves_downloadable_credentials(login_flow, reauth):
    """首次登录和重新登录均以保存凭证为终点，下载前仍需确认。"""
    settings, _, mailbox = login_flow
    app = create_app(settings)
    store = app.extensions["mailbox_store"]
    store.import_text("outlook", "owner@example.test----example----client----refresh")
    result = upstream_bridge.run_codex_only(settings, mailbox, reauth=reauth)
    assert result["ok"] is True
    path = Path(result["file_path"])
    assert path.parent == settings.data_dir / "codex_accounts"
    assert json.loads(path.read_text())["access_token"] == "test-access"
    manager = app.extensions["codex_manager"]
    job = {"email": mailbox["email"], "reauth": reauth}
    manager._handle_result_locked(job, {"result": result}, {})
    assert job["status"] == "success"
    client = app.test_client()
    response = client.get("/api/overview")
    assert "test-access" not in response.get_data(as_text=True)
    account = response.get_json()["accounts"][0]
    assert account["has_credential"]
    assert not account["phone_verified"]
    url = f"/api/accounts/{account['id']}/credential/download"
    assert client.get(url).status_code == 400
    assert client.get(url + "?confirmed=1").data == path.read_bytes()


@pytest.mark.parametrize("payload", [
    {"page": {"type": "add_phone"}},
    {"page_type": "phone_verification"},
    {"page": {"type": "external_url", "payload": {"url": "/add-phone?next=1"}}},
    {"data": {"continue_url": "https://auth.openai.com/phone-verification"}},
])
def test_phone_challenge_stops_before_callback(login_flow, monkeypatch, payload):
    """遇到手机验证要求时，禁止换取凭证、重试或切换驱动。"""
    settings, oauth, mailbox = login_flow
    monkeypatch.setattr(oauth, "_submit_email_otp", lambda *args: payload)
    monkeypatch.setattr(oauth, "_select_workspace_and_get_callback",
                        lambda *args: pytest.fail("手机验证未完成，不得继续授权"))
    result = upstream_bridge.run_codex_only(settings, mailbox)
    assert not result["ok"]
    assert not result["file_path"]
    assert not (settings.data_dir / "codex_accounts").exists()
    assert CodexJobManager._failure_info(result["message"], result["status"], 429) == (
        "phone_verification_required", False, 0
    )


def test_cpa_reauthorization_keeps_login_only_mode(login_flow, monkeypatch):
    """CPA 回调超时后的新会话必须保留仅登录约束。"""
    settings, oauth, mailbox = login_flow
    attempts = iter([{"page_type": "consent"}, {"page_type": "add_phone"}])
    monkeypatch.setattr(oauth, "_submit_email_otp", lambda *args: next(attempts))
    monkeypatch.setattr(oauth, "_codex_auth_url_source", lambda: "cpa")
    monkeypatch.setattr(oauth, "_request_cpa_authorize_url",
                        lambda: {"state": "state", "auth_url": "https://example.test/"})

    def timeout(url):
        """模拟第一次授权的回调超时。"""
        raise RuntimeError("Timeout waiting for OAuth callback")

    monkeypatch.setattr(oauth, "_submit_cpa_callback", timeout)
    result = upstream_bridge.run_codex_only(settings, mailbox)
    assert not result["ok"]
    assert "phone_verification_required" in result["message"]


@pytest.mark.parametrize("driver", ["roxy", "cloak"])
def test_browser_login_stops_at_phone_page(login_flow, monkeypatch, driver):
    """两个浏览器驱动均不得操作手机验证页或调用供应商。"""
    settings, oauth, mailbox = login_flow
    from core import cloakbrowser_driver, roxy_codex_oauth as browser

    monkeypatch.setattr(oauth._cfg, "CODEX_OAUTH_DRIVER", driver)
    page = SimpleNamespace(current_url="https://auth.openai.com/add-phone",
                           set_page_load_timeout=lambda value: None, quit=lambda: None)
    opened = SimpleNamespace(profile_id="fake")
    monkeypatch.setattr(browser, "RoxyBrowserClient",
                        lambda: SimpleNamespace(open_profile=lambda: opened, cleanup_profile=lambda *args: None))
    monkeypatch.setattr(browser, "_build_driver", lambda *args: page)
    monkeypatch.setattr(browser, "_center_browser_window", lambda *args: None)
    monkeypatch.setattr(cloakbrowser_driver, "build_cloak_driver", lambda **kwargs: (page, opened))
    monkeypatch.setattr(browser, "clear_roxy_browser_auth_state", lambda *args: None)
    monkeypatch.setattr(browser, "_fill_email_and_otp", lambda *args: None)
    monkeypatch.setattr(browser, "human_delay", lambda *args: None)
    monkeypatch.setattr(browser, "_extract_callback_url_from_any_window", lambda *args: "")
    monkeypatch.setattr(browser, "_do_phone_verification_if_present",
                        lambda *args: pytest.fail("浏览器不得进入短信验证"))
    result = upstream_bridge.run_codex_only(settings, mailbox)
    assert not result["ok"]
    assert "phone_verification_required" in result["message"]


def test_totp_phone_challenge_does_not_continue(login_flow, monkeypatch):
    """密码和验证器登录后的手机验证要求也必须停止。"""
    settings, oauth, mailbox = login_flow
    monkeypatch.setattr(upstream_bridge, "current_totp", lambda secret: "123456")
    monkeypatch.setattr(oauth, "_submit_password", lambda *args: {})
    monkeypatch.setattr(oauth, "_auth_session_payload", lambda session: {})
    monkeypatch.setattr(oauth, "_extract_totp_factor_id", lambda *args: "test-factor")
    monkeypatch.setattr(oauth, "_submit_mfa_totp", lambda *args: {"page_type": "add_phone"})
    mailbox.update(source="password_totp", password="fixture", totp_secret="test-only")
    result = upstream_bridge.run_codex_only(settings, mailbox, reauth=True)
    assert not result["ok"]
    assert "phone_verification_required" in result["message"]
    assert not (settings.data_dir / "codex_accounts").exists()


def test_callback_stops_on_phone_redirect(login_flow):
    """即使手机验证出现在重定向时，也不能尝试访问该页或继续换取凭证。"""
    _, oauth, _ = login_flow
    session = SimpleNamespace(codex_login_only=True)
    with pytest.raises(oauth.PhoneVerificationRequired):
        oauth._follow_until_callback(session, "/phone-verification?next=1", "test")


@pytest.fixture
def totp_flow(login_flow, monkeypatch):
    """模拟已完成密码和 TOTP 的账号，保留后续授权、校验及凭证保存逻辑。"""
    settings, oauth, mailbox = login_flow
    mailbox.update(source="password_totp", password="fixture", totp_secret="test-only")
    monkeypatch.setattr(upstream_bridge, "current_totp", lambda secret: "123456")
    monkeypatch.setattr(oauth, "_submit_password", lambda *args: {"page": {"payload": {"factor_id": "test"}}})
    monkeypatch.setattr(oauth, "_submit_mfa_totp", lambda *args: {"page_type": "email_otp_verification"})
    return settings, oauth, mailbox


@pytest.mark.parametrize("payload", [
    {"page": {"type": "email-otp-verification"}},
    {"page_type": "email_verification"},
    {"page": {"type": "external_url", "payload": {"url": "https://auth.openai.com/email-verification"}}},
    {"data": {"continue_url": "/email-verification?next=1"}},
])
def test_totp_optional_email_step_reuses_session(totp_flow, monkeypatch, payload):
    """输错时允许在原会话再次输入，授权只采用校验成功后的下一跳。"""
    settings, oauth, mailbox = totp_flow
    sessions = []
    codes = iter(["092731", "012345"])

    def mfa(session, *args):
        """记下已完成 2FA 的会话。"""
        sessions.append(session)
        return payload

    def submit(session, code):
        """第一次模拟输错，第二次返回新的授权跳转。"""
        assert sessions == [session]
        if code == "092731":
            raise oauth.InvalidEmailOtpError("wrong code")
        assert code == "012345"
        return {"continue_url": "/consent"}

    def callback(session, state):
        """确保未验证前不能进入工作区选择。"""
        assert sessions == [session]
        assert session.codex_auth_next_payload == {"continue_url": "/consent"}
        return f"http://localhost:1455/auth/callback?code=fake&state={state}"

    monkeypatch.setattr(oauth, "_submit_mfa_totp", mfa)
    monkeypatch.setattr(oauth, "_submit_email_otp", submit)
    monkeypatch.setattr(oauth, "_select_workspace_and_get_callback", callback)
    result = upstream_bridge.run_codex_only(
        settings, mailbox, reauth=True, manual_email_otp=lambda email, after_ts: next(codes),
    )
    assert result["ok"] and Path(result["file_path"]).is_file()


def test_totp_without_email_step_keeps_original_callback(totp_flow, monkeypatch):
    """普通授权跳转无需邮箱输入，即便查询参数提到了邮箱页。"""
    settings, oauth, mailbox = totp_flow
    monkeypatch.setattr(oauth, "_submit_mfa_totp", lambda *args: {"continue_url": "/consent?from=/email-verification"})
    result = upstream_bridge.run_codex_only(
        settings, mailbox, manual_email_otp=lambda *args, **kwargs: pytest.fail("不应等待验证码"),
    )
    assert result["ok"]


def test_totp_cookie_and_redirect_need_specific_email_step(totp_flow, monkeypatch):
    """覆盖日志中的会话提示、间接跳转和普通工作区缺失，防止无条件弹出输入框。"""
    _, oauth, _ = totp_flow
    session = SimpleNamespace(codex_login_only=True, codex_after_totp=True)
    cookie = {"mfa_factors": []}
    monkeypatch.setattr(oauth, "_auth_session_payload", lambda _: cookie)
    with pytest.raises(RuntimeError, match="无 workspaces"):
        oauth._get_workspace_id(session)
    cookie.update(email_verification_mode="otp", passwordless_otp_from_password_redirect=False)
    with pytest.raises(oauth.EmailVerificationRequired):
        oauth._get_workspace_id(session)
    cookie["workspaces"] = [{"id": "available"}]
    assert oauth._get_workspace_id(session) == "available"
    with pytest.raises(oauth.EmailVerificationRequired):
        oauth._follow_until_callback(session, "/email-verification", "test")


def test_totp_workspace_lookup_resumes_after_email_check(totp_flow, monkeypatch):
    """MFA 没有显式返回下一页时，等邮箱校验更新会话后再读取工作区。"""
    settings, oauth, mailbox = totp_flow
    cookie = {"email_verification_mode": "otp", "passwordless_otp_from_password_redirect": True}
    monkeypatch.setattr(oauth, "_auth_session_payload", lambda session: cookie)
    monkeypatch.setattr(oauth, "_submit_mfa_totp", lambda *args: {})

    def submit(session, code):
        """模拟验证后服务器写入工作区。"""
        assert code == "012345"
        cookie["workspaces"] = [{"id": "ready"}]
        return {}

    def select(session, state):
        """按真实取工作区逻辑触发等待，避免测试直接返回成功回调。"""
        assert oauth._get_workspace_id(session) == "ready"
        return f"http://localhost:1455/auth/callback?code=fake&state={state}"

    monkeypatch.setattr(oauth, "_submit_email_otp", submit)
    monkeypatch.setattr(oauth, "_select_workspace_and_get_callback", select)
    result = upstream_bridge.run_codex_only(settings, mailbox, manual_email_otp=lambda email, after_ts: "012345")
    assert result["ok"]


@pytest.mark.parametrize("outcome", ["invalid", "phone", "missing_provider"])
def test_totp_email_step_cannot_skip_validation(totp_flow, monkeypatch, outcome):
    """无输入、错误次数用尽或追加手机验证时均不得继续授权。"""
    settings, oauth, mailbox = totp_flow
    calls = []

    def submit(session, code):
        """模拟错误响应和手机验证。"""
        calls.append(session)
        if outcome == "phone":
            return {"page_type": "phone_verification"}
        raise oauth.InvalidEmailOtpError("wrong code")

    monkeypatch.setattr(oauth, "_submit_email_otp", submit)
    monkeypatch.setattr(oauth, "_select_workspace_and_get_callback", lambda *args: pytest.fail("不应获取凭证"))
    provider = None if outcome == "missing_provider" else lambda email, after_ts: "012345"
    result = upstream_bridge.run_codex_only(settings, mailbox, manual_email_otp=provider)
    assert not result["ok"]
    assert len(calls) == {"invalid": 3, "phone": 1, "missing_provider": 0}[outcome]
    if outcome == "phone":
        assert "phone_verification_required" in result["message"]


def test_browser_totp_optional_email_step(totp_flow, monkeypatch):
    """浏览器等待人工输入，校验成功后才能处理回调。"""
    from core import roxy_codex_oauth as browser

    page = SimpleNamespace(current_url="https://auth.openai.com/email-verification")
    callback = "http://localhost:1455/auth/callback?code=fake"
    monkeypatch.setattr(browser, "_extract_callback_url_from_any_window",
                        lambda driver: callback if driver.current_url == callback else "")
    monkeypatch.setattr(browser, "_has_strict_add_phone_form", lambda driver: False)
    monkeypatch.setattr(browser, "_is_phone_code_page", lambda driver: False)
    monkeypatch.setattr(browser, "_clear_otp_inputs", lambda driver: None)
    monkeypatch.setattr(browser, "_install_email_otp_validate_hook", lambda driver: None)
    monkeypatch.setattr(browser, "_click_if_present", lambda *args, **kwargs: True)
    monkeypatch.setattr(browser, "human_delay", lambda *args: None)
    monkeypatch.setattr(browser, "_type_otp", lambda driver, code: setattr(driver, "current_url", callback))
    assert browser._finish_consent_workspace(
        page, skip_phone_verification=True, totp_email="owner@example.test",
        otp_provider=lambda email, after_ts: "012345",
    ) == callback
