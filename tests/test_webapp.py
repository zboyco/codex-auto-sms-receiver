import shutil
import uuid
import io
import json
import base64
import re
import zipfile
from pathlib import Path

import pytest
from dotenv import dotenv_values

from src.mailbox_store import MailboxStore
from src.artifact_store import ArtifactStore
from src.settings import Settings
from src.login_config import LoginConfigStore
from src.webapp import create_app


def _unsigned_jwt(claims: dict) -> str:
    def encode(value: dict) -> str:
        raw = json.dumps(value, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    return f"{encode({'alg': 'none'})}.{encode(claims)}.signature"


class FakeCodexManager:
    def __init__(self):
        self.jobs = []
        self.pipeline = {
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

    def availability(self):
        return {"available": True, "reason": ""}

    def runtime_config(self):
        return {"driver": "protocol", "auth_source": "local", "outlook_fetch_mode": "direct"}

    def list_jobs(self):
        return list(self.jobs)

    def start(self, email):
        job = {"id": "job-1", "email": email, "status": "queued"}
        self.jobs.append(job)
        return job

    def stop(self, job_id):
        return False

    def pipeline_overview(self):
        return dict(self.pipeline)

    def start_batch(
        self,
        emails,
        *,
        concurrency,
        retry_limit,
        retry_backoff_seconds,
        reauth=False,
    ):
        self.pipeline = {
            "id": "pipeline-1",
            "status": "running",
            "active": True,
            "concurrency": int(concurrency),
            "retry_limit": int(retry_limit),
            "retry_backoff_seconds": int(retry_backoff_seconds),
            "total": len(emails),
            "completed": 0,
            "progress": 0.0,
            "counts": {"queued": len(emails)},
            "emails": list(emails),
            "mode": "credential_reauth" if reauth else "login_and_verify",
        }
        return dict(self.pipeline)

    def stop_pipeline(self, pipeline_id):
        if pipeline_id != self.pipeline.get("id") or not self.pipeline.get("active"):
            return False
        self.pipeline.update(status="stopping", active=True)
        return True

    def pause_pipeline(self, pipeline_id):
        if pipeline_id != self.pipeline.get("id") or self.pipeline.get("status") not in {"queued", "running"}:
            return False
        self.pipeline.update(status="paused", active=True)
        return True

    def force_pause_pipeline(self, pipeline_id):
        if pipeline_id != self.pipeline.get("id") or not self.pipeline.get("active"):
            return None
        running = int((self.pipeline.get("counts") or {}).get("running") or 0)
        counts = dict(self.pipeline.get("counts") or {})
        counts["running"] = 0
        counts["failed"] = int(counts.get("failed") or 0) + running
        self.pipeline.update(
            status="paused",
            active=True,
            counts=counts,
            force_paused_count=running,
        )
        return dict(self.pipeline)

    def set_pipeline_concurrency(self, pipeline_id, concurrency):
        if pipeline_id != self.pipeline.get("id") or not self.pipeline.get("active"):
            return None
        concurrency = int(concurrency)
        if concurrency < 1 or concurrency > 10:
            raise ValueError("任务并发必须在 1 - 10 之间")
        self.pipeline["concurrency"] = concurrency
        return dict(self.pipeline)

    def resume_pipeline(self, pipeline_id):
        if pipeline_id != self.pipeline.get("id") or self.pipeline.get("status") != "paused":
            return False
        self.pipeline.update(status="running", active=True)
        return True

    def is_account_active(self, email):
        return any(
            str(job.get("email") or "").casefold() == str(email or "").casefold()
            and job.get("status") in {"queued", "running", "retry_wait"}
            for job in self.jobs
        )


@pytest.fixture
def workspace_path():
    path = Path(__file__).resolve().parent / f"runtime-web-{uuid.uuid4().hex}"
    path.mkdir()
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)


def _settings(path: Path) -> Settings:
    return Settings(
        project_root=Path(__file__).resolve().parents[1],
        data_dir=path / "data",
        log_dir=path / "logs",
        browser_executable=None,
        browser_timeout_seconds=120,
        host="127.0.0.1",
        port=5015,
    )


def _client(workspace_path: Path):
    mailbox = MailboxStore(workspace_path / "data")
    codex = FakeCodexManager()
    app = create_app(_settings(workspace_path), mailbox_store=mailbox, codex_manager=codex)
    client = app.test_client()
    return client, mailbox, codex


def test_console_is_available_without_login(workspace_path: Path):
    app = create_app(
        _settings(workspace_path),
        mailbox_store=MailboxStore(workspace_path / "data"),
        codex_manager=FakeCodexManager(),
    )
    client = app.test_client()
    index = client.get("/")
    assert index.status_code == 200
    assert "账号与任务" in index.get_data(as_text=True)
    assert client.get("/api/overview").status_code == 200
    for path, method in (("/login", "get"), ("/login", "post"), ("/logout", "get"), ("/logout", "post")):
        response = getattr(client, method)(path, follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["Location"].endswith("/")


def test_original_account_material_requires_explicit_reveal(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    material = "owner@example.com----https://mail.test/code?id=fixture"
    mailbox.import_text("code_url", material)
    account = client.get("/api/accounts").get_json()["accounts"][0]
    assert "material" not in account

    denied = client.post(f"/api/accounts/{account['id']}/material/reveal", json={})
    assert denied.status_code == 400

    revealed = client.post(
        f"/api/accounts/{account['id']}/material/reveal", json={"confirmed": True}
    )
    assert revealed.status_code == 200
    assert revealed.get_json()["material"] == material

    html = client.get("/").get_data(as_text=True)
    assert 'id="materialDialog"' in html
    assert 'data-account-material="${esc(id)}"' in html
    assert "原始素材可能包含邮箱密码" not in html


def test_account_formats_can_be_previewed_beside_inventory_row(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    material = "owner@example.com----https://mail.test/code?id=fixture"
    mailbox.import_text("code_url", material)
    credential_dir = workspace_path / "data" / "codex_accounts"
    credential_dir.mkdir(parents=True, exist_ok=True)
    (credential_dir / "codex-owner@example.com-plus.json").write_text(
        json.dumps(
            {
                "type": "codex",
                "email": "owner@example.com",
                "access_token": "preview-access-secret",
                "refresh_token": "preview-refresh-secret",
                "plan_type": "plus",
            }
        ),
        encoding="utf-8",
    )
    account = client.get("/api/accounts").get_json()["accounts"][0]
    endpoint = f"/api/accounts/{account['id']}/formats/reveal"

    assert client.post(endpoint, json={}).status_code == 400
    response = client.post(endpoint, json={"confirmed": True})

    assert response.status_code == 200
    body = response.get_json()
    assert body["has_credential"] is True
    assert [item["id"] for item in body["formats"]] == [
        "original",
        "codex_json",
        "sub2api",
    ]
    assert body["formats"][0]["content"] == material
    assert "preview-refresh-secret" in body["formats"][1]["content"]
    sub2api = json.loads(body["formats"][2]["content"])
    assert sub2api["accounts"][0]["credentials"]["access_token"] == (
        "preview-access-secret"
    )


def test_code_url_can_be_opened_directly_from_local_inventory(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    target = "https://mail.test/code?id=fixture"
    mailbox.import_text("code_url", f"owner@example.com----{target}")
    account = mailbox.list_accounts()[0]

    response = client.get(f"/api/accounts/{account['id']}/code-url/open")

    assert response.status_code == 302
    assert response.headers["Location"] == target
    html = client.get("/").get_data(as_text=True)
    assert 'data-account-url="${esc(id)}"' in html
    assert "function accountMaterialUrl" in html
    assert 'data-copy-email="${esc(row.email)}"' in html
    assert 'data-copy-email="${esc(account.email)}"' in html
    assert "toast('邮箱已复制')" in html


def test_integration_submit_and_status_expose_no_credentials(workspace_path: Path):
    client, mailbox, codex = _client(workspace_path)
    secret_url = "https://mail.test/code?token=mail-secret"
    mailbox.import_text("code_url", f"owner@example.com----{secret_url}")

    submitted = client.post(
        "/api/v1/integration/accounts/submit",
        json={"email": "owner@example.com"},
    )

    assert submitted.status_code == 202
    body = submitted.get_json()
    assert body["started"] is True
    assert body["account"]["state"] == "queued"
    assert body["account"]["credential_ready"] is False
    assert codex.jobs[0]["email"] == "owner@example.com"
    serialized = json.dumps(body, ensure_ascii=False)
    assert "mail-secret" not in serialized
    assert "code_url" not in serialized
    assert "credential_path" not in serialized

    status = client.get(
        "/api/v1/integration/accounts/status?email=owner%40example.com"
    )
    assert status.status_code == 200
    assert status.get_json()["account"]["state"] == "queued"

    duplicate = client.post(
        "/api/v1/integration/accounts/submit",
        json={"email": "owner@example.com"},
    )
    assert duplicate.status_code == 200
    assert duplicate.get_json()["started"] is False
    assert len(codex.jobs) == 1


def test_integration_api_validates_email_and_missing_account(workspace_path: Path):
    client, _, _ = _client(workspace_path)

    assert client.post(
        "/api/v1/integration/accounts/submit", json={}
    ).status_code == 400
    assert client.get("/api/v1/integration/accounts/status").status_code == 400
    assert client.post(
        "/api/v1/integration/accounts/submit",
        json={"email": "missing@example.com"},
    ).status_code == 404
    assert client.get(
        "/api/v1/integration/accounts/status?email=missing%40example.com"
    ).status_code == 404


def test_seller_inventory_export_status_and_quota(monkeypatch, workspace_path: Path):
    data_dir = workspace_path / "data"
    credential_dir = data_dir / "codex_accounts"
    credential_dir.mkdir(parents=True)
    mailbox = MailboxStore(data_dir)
    mailbox.import_text(
        "code_url",
        "first@example.com----https://mail.test/first\n"
        "second@example.com----https://mail.test/second\n"
        "third-no-credential@example.com----https://mail.test/third",
    )
    for email in ("first@example.com", "second@example.com"):
        (credential_dir / f"codex-{email}.json").write_text(
            json.dumps(
                {
                    "type": "plus",
                    "email": email,
                    "access_token": f"access-{email}",
                    "refresh_token": f"refresh-{email}",
                    "account_id": "chatgpt-account-1234567890",
                    "id_token": _unsigned_jwt(
                        {
                            "https://api.openai.com/auth": {
                                "chatgpt_account_id": "chatgpt-account-1234567890",
                                "chatgpt_plan_type": "plus",
                                "chatgpt_subscription_active_until": "2026-09-02T05:00:00+00:00",
                            }
                        }
                    ),
                }
            ),
            encoding="utf-8",
        )
    def fake_refresh_metadata(path, *, include_quota):
        credential = json.loads(Path(path).read_text(encoding="utf-8"))
        return {
            "credential": credential,
            "subscription": {
                "status": "ok",
                "checked_at": "2026-08-02T00:00:00+00:00",
                "plan_type": "plus",
                "subscription_active_until": "2026-09-02T05:00:00+00:00",
                "source": "accounts_check",
            },
            "subscription_error": None,
            "quota": (
                {
                    "status": "ok",
                    "checked_at": "2026-08-02T00:00:00+00:00",
                    "plan_type": "plus",
                    "primary": {"remaining_percent": 80},
                    "secondary": {"remaining_percent": 60},
                }
                if include_quota
                else None
            ),
            "quota_error": None,
            "token_refreshed": False,
        }

    monkeypatch.setattr("src.webapp.refresh_codex_credential_metadata", fake_refresh_metadata)
    app = create_app(
        _settings(workspace_path), mailbox_store=mailbox, codex_manager=FakeCodexManager()
    )
    client = app.test_client()

    inventory = client.get("/api/seller/inventory").get_json()
    credential_account = next(row for row in inventory["accounts"] if row["has_credential"])
    assert credential_account["subscription_plan_type"] == "plus"
    assert (
        credential_account["subscription_active_until"]
        == "2026-09-02T05:00:00+00:00"
    )
    assert credential_account["credential_account_hint"] == "chatgpt-…7890"
    assert inventory["summary"] == {
        "total": 3,
        "credential_total": 2,
        "unexported": 3,
        "exported": 0,
        "export_count": 0,
        "quota_ok": 0,
    }
    account_ids = [row["id"] for row in inventory["accounts"] if row["has_credential"]]
    refreshed = client.post(
        "/api/seller/quota/refresh", json={"account_ids": account_ids}
    ).get_json()
    assert refreshed["success"] == 2
    refreshed_all = client.post(
        "/api/seller/quota/refresh", json={"all": True}
    ).get_json()
    assert refreshed_all["total"] == 2
    assert refreshed_all["success"] == 2
    assert refreshed_all["failed"] == 0
    refreshed_subscriptions = client.post(
        "/api/seller/subscription/refresh", json={"account_ids": account_ids}
    ).get_json()
    assert refreshed_subscriptions["total"] == 2
    assert refreshed_subscriptions["success"] == 2
    assert refreshed_subscriptions["failed"] == 0

    no_credential = next(row for row in inventory["accounts"] if not row["has_credential"])
    blocked_selected = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "account_ids": [no_credential["id"]],
            "format": "sub2api",
        },
    )
    assert blocked_selected.status_code == 409
    selected_original = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "account_ids": [no_credential["id"]],
            "format": "original",
        },
    )
    assert selected_original.status_code == 200
    assert selected_original.headers["X-Exported-Account-Count"] == "1"
    assert selected_original.headers["X-Export-Mode"] == "selected"
    with zipfile.ZipFile(io.BytesIO(selected_original.data)) as archive:
        assert "third-no-credential@example.com" in archive.read("code_url.txt").decode("utf-8")

    exported = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "count": 1,
            "format": "sub2api",
            "export_state": "unexported",
            "phone_state": "all",
        },
    )
    assert exported.status_code == 200
    assert json.loads(exported.data)["accounts"][0]["platform"] == "openai"
    after = client.get("/api/seller/inventory").get_json()
    assert after["summary"]["exported"] == 2
    assert after["summary"]["unexported"] == 1
    assert after["summary"]["export_count"] == 2
    exported_row = next(row for row in after["accounts"] if row["export_count"] == 1)
    assert exported_row["last_exported_at"]

    never_exported = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "all_unexported": True,
            "format": "original",
        },
    )
    assert never_exported.status_code == 200
    assert never_exported.headers["X-Exported-Account-Count"] == "1"
    assert never_exported.headers["X-Export-Mode"] == "all_unexported"
    after_all = client.get("/api/seller/inventory").get_json()
    assert after_all["summary"]["unexported"] == 0
    assert after_all["summary"]["exported"] == 3
    assert after_all["summary"]["export_count"] == 3
    assert (
        client.post(
            "/api/seller/export",
            json={"confirmed": True, "all_unexported": True, "format": "original"},
        ).status_code
        == 409
    )

    multi = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "account_ids": account_ids,
            "formats": ["codex_json", "sub2api"],
        },
    )
    assert multi.status_code == 200
    history_id = multi.headers["X-Export-History-ID"]
    with zipfile.ZipFile(io.BytesIO(multi.data)) as archive:
        assert set(archive.namelist()) == {"codex-json.zip", "sub2api.json"}
        assert json.loads(archive.read("sub2api.json"))["accounts"][0]["platform"] == "openai"
    history = client.get("/api/exports").get_json()["exports"]
    assert history[0]["id"] == history_id
    assert history[0]["formats"] == ["codex_json", "sub2api"]
    assert history[0]["account_count"] == 2
    downloaded = client.get(f"/api/exports/{history_id}/download")
    assert downloaded.status_code == 200
    assert downloaded.data == multi.data

    assert client.post("/api/seller/status", json={}).status_code == 404
    assert not (_settings(workspace_path).project_root / "templates" / "login.html").exists()


def test_token_refresh_401_automatically_queues_credential_relogin(
    monkeypatch, workspace_path: Path
):
    data_dir = workspace_path / "data"
    mailbox = MailboxStore(data_dir)
    mailbox.import_text(
        "code_url", "owner@example.com----https://mail.test/owner"
    )
    account = mailbox.list_accounts()[0]
    credential_dir = data_dir / "codex_accounts"
    credential_dir.mkdir(parents=True)
    (credential_dir / "codex-owner@example.com-plus.json").write_text(
        json.dumps(
            {
                "type": "codex",
                "email": "owner@example.com",
                "access_token": "expired-access",
                "refresh_token": "expired-refresh",
                "plan_type": "plus",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "src.webapp.refresh_codex_credential_metadata",
        lambda path, include_quota: (_ for _ in ()).throw(
            RuntimeError("Token 刷新接口 HTTP 401")
        ),
    )
    manager = FakeCodexManager()
    app = create_app(
        _settings(workspace_path), mailbox_store=mailbox, codex_manager=manager
    )
    client = app.test_client()

    refreshed = client.post(
        "/api/seller/subscription/refresh",
        json={"account_ids": [account["id"]]},
    )

    assert refreshed.status_code == 200
    body = refreshed.get_json()
    assert body["failed"] == 1
    assert body["relogin_required"] == 1
    assert body["relogin_queued"] == 1
    assert body["relogin_error"] == ""
    assert body["relogin_pipeline"]["mode"] == "credential_reauth"
    assert manager.pipeline["emails"] == ["owner@example.com"]
    assert manager.pipeline["retry_limit"] == 1

    manual = client.post(
        "/api/seller/credentials/relogin",
        json={"account_ids": [account["id"]]},
    )
    assert manual.status_code == 202
    assert manual.get_json()["pipeline"]["mode"] == "credential_reauth"


def test_seller_export_filters_by_phone_verification_time(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    mailbox.import_text(
        "code_url",
        "early@example.com----https://mail.test/early\n"
        "late@example.com----https://mail.test/late\n"
        "unverified@example.com----https://mail.test/unverified",
    )
    records = json.loads(mailbox.path.read_text(encoding="utf-8"))
    by_email = {row["email"]: row for row in records.values()}
    by_email["early@example.com"].update(
        phone_verified=True,
        phone_verified_at="2026-08-01T02:00:00+00:00",
        phone_number="+10000000001",
    )
    by_email["late@example.com"].update(
        phone_verified=True,
        phone_verified_at="2026-08-03T02:00:00+00:00",
        phone_number="+10000000002",
    )
    mailbox.path.write_text(json.dumps(records), encoding="utf-8")

    inventory = client.get("/api/seller/inventory").get_json()["accounts"]
    # 默认按导入顺序列出全部账号，旧客户端仍可以显式筛选历史数据。
    assert [row["email"] for row in inventory] == [row["email"] for row in mailbox.list_accounts()]

    late = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "count": 1,
            "format": "original",
            "export_state": "all",
            "phone_state": "verified",
            "phone_verified_from": "2026-08-03T01:59:00Z",
            "phone_verified_to": "2026-08-03T02:01:00Z",
        },
    )
    assert late.status_code == 200
    with zipfile.ZipFile(io.BytesIO(late.data)) as archive:
        material = archive.read("code_url.txt").decode("utf-8")
        assert "late@example.com" in material
        assert "early@example.com" not in material

    early = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "all_unexported": True,
            "format": "original",
            "phone_state": "verified",
            "phone_verified_from": "2026-08-01T00:00:00Z",
            "phone_verified_to": "2026-08-02T00:00:00Z",
        },
    )
    assert early.status_code == 200
    assert early.headers["X-Exported-Account-Count"] == "1"
    with zipfile.ZipFile(io.BytesIO(early.data)) as archive:
        material = archive.read("code_url.txt").decode("utf-8")
        assert "early@example.com" in material
        assert "unverified@example.com" not in material

    invalid = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "count": 1,
            "format": "original",
            "phone_verified_from": "2026-08-04T00:00:00Z",
            "phone_verified_to": "2026-08-03T00:00:00Z",
        },
    )
    assert invalid.status_code == 400
    assert "开始时间" in invalid.get_json()["error"]


def test_seller_export_filters_by_subscription_plan(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    mailbox.import_text(
        "code_url",
        "plus@example.com----https://mail.test/plus\n"
        "free@example.com----https://mail.test/free",
    )
    credential_dir = workspace_path / "data" / "codex_accounts"
    credential_dir.mkdir(parents=True, exist_ok=True)
    for email, plan in (
        ("plus@example.com", "chatgptplusplan"),
        ("free@example.com", "chatgptfreeplan"),
    ):
        (credential_dir / f"codex-{email}.json").write_text(
            json.dumps(
                {
                    "type": "codex",
                    "email": email,
                    "access_token": f"fixture-{plan}-access",
                    "refresh_token": f"fixture-{plan}-refresh",
                    "plan_type": plan,
                }
            ),
            encoding="utf-8",
        )

    plus = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "count": 1,
            "format": "original",
            "export_state": "all",
            "plan_state": "plus",
        },
    )
    assert plus.status_code == 200
    with zipfile.ZipFile(io.BytesIO(plus.data)) as archive:
        material = archive.read("code_url.txt").decode("utf-8")
        assert "plus@example.com" in material
        assert "free@example.com" not in material

    free = client.post(
        "/api/seller/export",
        json={
            "confirmed": True,
            "count": 1,
            "format": "original",
            "export_state": "all",
            "plan_state": "free",
        },
    )
    assert free.status_code == 200
    with zipfile.ZipFile(io.BytesIO(free.data)) as archive:
        material = archive.read("code_url.txt").decode("utf-8")
        assert "free@example.com" in material
        assert "plus@example.com" not in material

    invalid = client.post(
        "/api/seller/export",
        json={"confirmed": True, "count": 1, "plan_state": "premium"},
    )
    assert invalid.status_code == 400
    assert "套餐筛选" in invalid.get_json()["error"]


def test_timeline_maps_account_email_and_accounts_include_safe_recent_task(
    workspace_path: Path,
):
    client, mailbox, codex = _client(workspace_path)
    mailbox.import_text("generic_api", "owner@example.com----https://mail.test/code")
    mailbox.update_codex(
        "owner@example.com",
        status="failed",
        message="失败：owner@example.com password=mailbox-secret",
    )
    account = mailbox.list_accounts()[0]
    account_id = account["id"]
    log_dir = workspace_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / f"codex-{account_id}-task.log").write_text(
        "2026-07-29 01:00:00,100 [WARNING] [Codex] "
        "add-phone/send 未成功 reason=send_rejected, api_key=secret-key\n",
        encoding="utf-8",
    )
    codex.jobs = [
        {
            "id": "job-safe",
            "email": "owner@example.com",
            "status": "failed",
            "stage": "执行失败",
            "message": "失败：owner@example.com api_key=message-secret",
            "created_at": "2026-07-29T01:00:00+08:00",
            "log_path": "C:\\private\\task.log",
            "credential_path": "C:\\private\\credential.json",
            "callback_url": "http://localhost/callback?code=secret",
        }
    ]

    timeline = client.get("/api/logs/timeline?level=warn&limit=20")
    assert timeline.status_code == 200
    timeline_body = timeline.get_json()
    assert timeline_body["events"][0]["account_id"] == account_id
    assert timeline_body["events"][0]["account_email"] == "owner@example.com"
    assert timeline_body["recent_task"]["id"] == "job-safe"
    assert timeline_body["recent_task"]["email"] == "owner@example.com"
    assert timeline_body["recent_task"]["updated_at"] == "2026-07-29T01:00:00+08:00"
    assert "log_path" not in timeline_body["recent_task"]
    assert "secret-key" not in json.dumps(timeline_body, ensure_ascii=False)

    searched = client.get("/api/logs/timeline?query=OWNER%40example.com")
    assert searched.status_code == 200
    assert searched.get_json()["filtered_events"] == 1

    account_row = client.get("/api/accounts").get_json()["accounts"][0]
    recent = account_row["recent_task"]
    assert recent["id"] == "job-safe"
    assert recent["email"] == "owner@example.com"
    assert recent["updated_at"] == "2026-07-29T01:00:00+08:00"
    assert recent["message"] == "失败：o***@example.com api_key=[REDACTED]"
    assert "log_path" not in recent
    assert "credential_path" not in recent
    assert "callback_url" not in recent
    assert account_row["codex_message"] == "失败：o***@example.com password=[REDACTED]"

    overview = client.get("/api/overview").get_json()
    overview_job = overview["codex_jobs"][0]
    assert overview_job["message"] == "失败：o***@example.com api_key=[REDACTED]"
    assert "log_path" not in overview_job
    assert "credential_path" not in overview_job
    assert "callback_url" not in overview_job


def test_timeline_validates_query_and_pagination(workspace_path: Path):
    client, _, _ = _client(workspace_path)

    assert client.get("/api/logs/timeline?limit=201").status_code == 400
    assert client.get("/api/logs/timeline?offset=bad").status_code == 400
    assert client.get("/api/logs/timeline?level=error").status_code == 400
    assert client.get("/api/logs/timeline?query=" + "x" * 201).status_code == 400


def test_import_then_start_codex(workspace_path: Path):
    client, _, codex = _client(workspace_path)
    imported = client.post(
        "/api/accounts/import",
        json={"source": "generic_api", "text": "owner@example.com----https://mail.test/code"},
    )
    assert imported.status_code == 200
    started = client.post(
        "/api/codex-jobs",
        json={"email": "owner@example.com", "confirmed": True},
    )
    assert started.status_code == 202
    assert codex.jobs[0]["email"] == "owner@example.com"


def test_reimport_returns_accounts_to_pending_without_removing_credentials(workspace_path: Path):
    """新旧素材合并后均可待处理，旧任务和凭证不会干扰筛选或重复计数。"""
    client, mailbox, codex = _client(workspace_path)
    one = "one@example.com----https://mail.test/one"
    two = "two@example.com----https://mail.test/two"
    mailbox.import_text("code_url", f"{one}\n{two}")
    before = mailbox.get_secret(email="one@example.com")
    archive = workspace_path / "data" / "codex_accounts" / "one.json"
    archive.parent.mkdir(exist_ok=True)
    archive.write_text('{"email":"one@example.com","access_token":"fixture"}', encoding="utf-8")
    mailbox.update_codex("one@example.com", status="success", credential_path=str(archive))
    mailbox.record_exports([before["id"]])
    mailbox.update_codex("two@example.com", status="failed", message="旧错误")
    codex.jobs = [{"email": "two@example.com", "status": "failed", "stage": "执行失败"}]
    assert client.get("/api/accounts?filter=pending").get_json()["total"] == 0

    result = client.post(
        "/api/accounts/import",
        json={"source": "code_url", "text": f"{one}\n{one}\n{two}\nnew@example.com----https://mail.test/new\ninvalid"},
    ).get_json()
    assert (result["inserted"], result["updated"], result["invalid"]) == (1, 3, 1)
    pending = client.get("/api/accounts?filter=pending").get_json()
    assert pending["total"] == 3
    assert pending["counts"]["success"] == pending["counts"]["failed"] == 0
    assert client.get("/api/accounts?filter=success").get_json()["total"] == 0
    assert client.get("/api/accounts?filter=failed").get_json()["total"] == 0
    for row in pending["items"]:
        assert row["codex_status"] == "pending"
        assert row["codex_message"] == ""
        assert row["recent_task"] is None
    one_row = next(row for row in pending["items"] if row["id"] == before["id"])
    assert one_row["has_credential"] and one_row["export_count"] == 1
    saved = MailboxStore(workspace_path / "data").get_secret(account_id=before["id"])
    assert saved["created_at"] == before["created_at"]
    assert saved["imported_at"] > before["imported_at"]
    assert saved["codex_status"] == "pending"
    assert saved["credential_path"] == str(archive)
    assert codex.pipeline["total"] == 0
    mailbox.update_codex("one@example.com", status="success")
    assert client.get("/api/accounts?filter=pending").get_json()["total"] == 2
    assert client.get("/api/accounts?filter=success").get_json()["total"] == 1


def test_import_code_url_then_start_codex(workspace_path: Path):
    client, mailbox, codex = _client(workspace_path)
    imported = client.post(
        "/api/accounts/import",
        json={
            "source": "code_url",
            "text": "owner@example.com----https://mail.test/inbox/token",
        },
    )
    assert imported.status_code == 200
    account = client.get("/api/accounts").get_json()["accounts"][0]
    assert account["source"] == "code_url"
    assert account["otp_ready"] is True
    assert "code_url" not in account
    assert mailbox.get_secret(email="owner@example.com")["code_url"].endswith("/token")

    started = client.post(
        "/api/codex-jobs",
        json={"email": "owner@example.com", "confirmed": True},
    )
    assert started.status_code == 202
    assert codex.jobs[0]["email"] == "owner@example.com"


def test_import_icloud_api_key_never_exposes_key_in_public_responses(
    workspace_path: Path,
):
    client, mailbox, _ = _client(workspace_path)
    api_key = "fictional-icloud-api-key-secret"

    imported = client.post(
        "/api/accounts/import",
        json={
            "source": "generic_api",
            "text": f"owner@example.com----{api_key}",
        },
    )

    assert imported.status_code == 200
    public_payloads = [
        imported.get_json(),
        client.get("/api/accounts").get_json(),
        client.get("/api/overview").get_json(),
    ]
    assert all(api_key not in json.dumps(payload) for payload in public_payloads)
    assert api_key in mailbox.get_secret(email="owner@example.com")["code_url"]


def test_import_password_totp_account_without_exposing_secrets(workspace_path: Path):
    client, _, _ = _client(workspace_path)
    response = client.post(
        "/api/accounts/import",
        json={
            "source": "password_totp",
            "text": "owner@example.com|chatgpt-pass|JBSWY3DPEHPK3PXP",
        },
    )

    assert response.status_code == 200
    accounts_response = client.get("/api/accounts")
    serialized = json.dumps(accounts_response.get_json(), ensure_ascii=False)
    assert "password_totp" in serialized
    assert "chatgpt-pass" not in serialized
    assert "JBSWY3DPEHPK3PXP" not in serialized
    assert accounts_response.get_json()["accounts"][0]["otp_ready"] is True


def test_codex_requires_confirmation(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    mailbox.import_text("generic_api", "owner@example.com----https://mail.test/code")
    response = client.post("/api/codex-jobs", json={"email": "owner@example.com"})
    assert response.status_code == 400


def test_pipeline_starts_selected_accounts_with_concurrency_and_retry_settings(workspace_path: Path):
    client, mailbox, codex = _client(workspace_path)
    mailbox.import_text(
        "generic_api",
        "one@example.com----https://mail.test/one\n"
        "two@example.com----https://mail.test/two",
    )
    assert client.post(
        "/api/codex-pipeline",
        json={"emails": ["one@example.com"], "concurrency": 2, "retry_limit": 1},
    ).status_code == 400

    response = client.post(
        "/api/codex-pipeline",
        json={
            "emails": ["one@example.com", "two@example.com"],
            "concurrency": 2,
            "retry_limit": 1,
            "retry_backoff_seconds": 30,
            "confirmed": True,
        },
    )

    assert response.status_code == 202
    body = response.get_json()
    assert body["pipeline"]["total"] == 2
    assert body["pipeline"]["concurrency"] == 2
    assert codex.pipeline["emails"] == ["one@example.com", "two@example.com"]
    resized = client.post("/api/codex-pipeline/pipeline-1/concurrency", json={"concurrency": 6})
    assert resized.status_code == 200
    assert resized.get_json()["pipeline"]["concurrency"] == 6
    assert client.post("/api/codex-pipeline/pipeline-1/concurrency", json={"concurrency": 11}).status_code == 400
    paused = client.post("/api/codex-pipeline/pipeline-1/pause", json={})
    assert paused.status_code == 200
    assert paused.get_json()["pipeline"]["status"] == "paused"
    assert client.post("/api/codex-pipeline/pipeline-1/pause", json={}).status_code == 409
    resumed = client.post("/api/codex-pipeline/pipeline-1/resume", json={})
    assert resumed.status_code == 200
    assert resumed.get_json()["pipeline"]["status"] == "running"
    stopped = client.post("/api/codex-pipeline/pipeline-1/stop", json={})
    assert stopped.status_code == 200
    assert stopped.get_json()["pipeline"]["status"] == "stopping"


def test_active_pipeline_account_cannot_be_deleted(workspace_path: Path):
    client, mailbox, codex = _client(workspace_path)
    mailbox.import_text("generic_api", "owner@example.com----https://mail.test/code")
    account = mailbox.list_accounts()[0]
    codex.jobs.append({"id": "job-1", "email": account["email"], "status": "running"})

    response = client.delete(f"/api/accounts/{account['id']}")

    assert response.status_code == 409
    assert mailbox.get_secret(account_id=account["id"]) is not None


def test_force_pause_endpoint_marks_running_count_failed(workspace_path: Path):
    client, _, codex = _client(workspace_path)
    codex.pipeline.update(
        id="pipeline-1",
        status="running",
        active=True,
        total=2,
        counts={"running": 1, "queued": 1},
    )

    response = client.post("/api/codex-pipeline/pipeline-1/force-pause", json={})

    assert response.status_code == 200
    pipeline = response.get_json()["pipeline"]
    assert pipeline["status"] == "paused"
    assert pipeline["force_paused_count"] == 1
    assert pipeline["counts"] == {"running": 0, "queued": 1, "failed": 1}


def test_health_is_public(workspace_path: Path):
    app = create_app(
        _settings(workspace_path),
        mailbox_store=MailboxStore(workspace_path / "data"),
        codex_manager=FakeCodexManager(),
    )
    response = app.test_client().get("/health")
    assert response.status_code == 200
    assert response.get_json() == {
        "ok": True,
        "service": "codex-auto-sms-receiver",
    }


def test_index_supports_login_and_credential_export_without_sms(workspace_path: Path):
    client, _, _ = _client(workspace_path)
    response = client.get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'id="onboardingGuide"' not in html
    assert 'id="jobsCard"' not in html
    assert 'id="jobs"' not in html
    assert 'id="importLineCount"' in html
    assert 'id="importPanel" data-workspace="accounts" open' in html
    assert 'id="importFeedback"' in html
    assert 'id="openImportFromAccounts"' in html
    assert 'id="pipelineSettings" open' in html
    assert "导入已有账号" in html
    assert '<option value="password_totp">账号密码 + TOTP 2FA</option>' in html
    assert "email|密码|2FA密钥" in html
    assert "不是 iCloud 等邮箱的密码" in html
    assert "动态验证码在本机生成，不读取邮箱" in html
    assert "登录设置" in html
    assert "/api/login-config" in html
    assert 'id="saveLoginConfig"' in html
    assert 'id="emailOtpWait"' in html
    assert 'id="proxyPoolInput"' in html
    assert 'id="oauthDriverSelect"' in html
    assert '<option value="all" selected>全部账号</option>' in html
    for removed in ("Hero SMS", "HeroSMS", "Getatext", "接码", "phone_verified", "sms-config", "sms-balances", "sms-stats"):
        assert removed not in html
    assert "登录并获取凭证" in html
    assert "账号与任务" in html
    assert "成功凭证" in html
    assert "运行日志" in html
    assert 'id="credentialSelectedCount"' in html
    assert 'id="sellerRefreshAllQuota"' in html
    assert 'id="sellerReloginCredentials"' in html
    assert "/api/seller/credentials/relogin" in html
    assert "登录成功后会更新凭证" in html
    assert 'id="accountFormatDialog"' in html
    assert 'data-account-format="${esc(id)}"' in html
    assert "/api/accounts/${encodeURIComponent(accountId)}/formats/reveal" in html
    assert "Codex JSON" in html
    assert "Sub2API" in html
    assert 'id="sellerRefreshSubscription"' in html
    assert 'id="sellerRefreshAllSubscriptions"' in html
    assert "/api/seller/subscription/refresh" in html
    assert "刷新所选套餐和额度" in html
    assert "刷新全部套餐和额度" in html
    assert 'id="sellerExportAllUnexported"' in html
    assert 'id="sellerUnexportedCount"' in html
    assert 'id="sellerExportedCount"' in html
    assert 'id="sellerCredentialCount"' in html
    assert 'id="sellerExportSelected"' in html
    assert 'id="sellerExportCountTotal"' in html
    assert "已导出 ${exportCount} 次" in html
    assert "每次最多查询 20 个账号额度" not in html
    assert 'class="seller-inventory-table"' in html
    assert "function accountImportTimestamp" in html
    assert "accountImportTimestamp(right)-accountImportTimestamp(left)" in html
    assert '<th>导入时间</th><th>最近任务</th>' in html
    assert 'data-label="导入时间"' in html
    assert "function sellerSubscription" in html
    assert "function sellerDisplayPlan" in html
    assert "credential_expired||''" not in html
    assert "已保留原套餐" in html
    assert "待确认" not in html
    assert "刷新失败" not in html
    assert html.count('class="workspace-icon"') == 5
    assert "function sellerQuotaLabel" in html
    assert "subscription_active_until" in html
    assert "账号库存" in html
    assert "卖家库存" not in html
    assert "已售" not in html
    assert "未售" not in html
    assert 'id="selectAllCredentials"' in html
    assert 'id="clearCredentialSelection"' in html
    assert 'id="downloadSelectedCredentials"' in html
    assert "/api/artifacts/credentials/selected/export" in html
    for group in ("credential", "seller"):
        checked = re.findall(rf'data-{group}-export-format value="([^"]+)" checked', html)
        assert checked == ["sub2api"]
    assert "activeAccountFormatId='sub2api'" in html
    assert "/credential/download?confirmed=1&format=sub2api" in html
    assert 'data-copy-account-credential="${esc(id)}"' in html
    assert ">复制凭证</button>" in html
    assert "toast('凭证已复制')" in html
    assert 'id="selectFilteredAccounts"' in html
    assert 'id="selectAllManageAccounts"' in html
    assert 'id="sellerPlanFilter"' in html
    assert '<option value="plus">Plus</option>' in html
    assert "function sellerPlanType" in html
    assert "function normalizeSellerPlan" in html
    assert "chatgptplusplan:'plus'" in html
    assert "plan_state:planState" in html
    assert 'id="sellerRangeSelect"' in html
    assert 'id="sellerRangeHint"' in html
    assert "function applySellerVisibleRange" in html
    assert "event.shiftKey" in html
    assert "showModal()" in html
    assert 'data-seller-quick-select="10"' in html
    assert 'data-seller-quick-select="20"' in html
    assert 'data-seller-quick-select="50"' in html
    assert "function quickSelectSellerAccounts" in html
    assert 'id="sellerSelectFiltered"' in html
    assert 'id="sellerSelectAll"' in html
    assert 'id="exportHistory"' in html
    assert 'id="forcePausePipeline"' in html
    assert 'id="exportSelectedAccounts"' in html
    assert 'id="deleteSelectedAccounts"' in html
    assert 'id="deleteSelectedCredentials"' in html
    assert 'id="selectFailedForPipeline"' in html
    assert '<option value="otp_failed">取码失败</option>' in html
    assert '<option value="expiring">凭证即将到期</option>' in html
    assert "managedAccountIds=new Set()" in html
    assert "data-account-manage" in html
    assert "data-pipeline-toggle" in html
    assert "function pipelineTiming" in html
    assert "勾选起点后按住 Shift 勾选终点，可连续选择多个账号" in html
    assert "function applyAccountVisibleRange" in html
    assert "accountManageShiftPressed" in html
    assert "event.shiftKey" in html
    assert 'value="filtered"' in html
    assert 'value="batch"' in html
    assert 'id="pipelineScopePreview"' in html
    assert 'data-pipeline-scope="selected"' in html
    assert 'id="sellerSort"' in html
    assert "function sellerSortTime" in html
    assert "不执行注册" not in html
    assert html.index('id="importPanel"') < html.index('id="pipelineCard"')
    assert html.index('id="pipelineCard"') < html.index('id="accounts"')
    assert html.count('data-workspace="accounts"') == 3
    assert response.data.count(b'id="materials"') == 1
    assert response.data.count(b'id="startPipeline"') == 1
    element_ids = re.findall(r'\bid="([^"]+)"', html)
    assert len(element_ids) == len(set(element_ids))
    assert b'data-view="accounts"' in response.data
    assert b'data-view="settings"' in response.data
    assert b'data-view="results"' in response.data
    assert b'data-view="logs"' in response.data
    assert b'data-view="accounts" aria-current="page"' in response.data
    assert "<span>⌂</span>" not in html
    assert "<span>◆</span>" not in html
    assert "<span>↓</span>" not in html
    assert "<span>≡</span>" not in html
    assert b'id="pipelineScope"' in response.data
    assert b'id="pipelineConcurrency"' in response.data
    assert b'id="pipelineConcurrencyHint"' in response.data
    assert b'id="pipelineAccountList"' in response.data
    assert '<strong>本批执行清单</strong>' in html
    assert 'id="pipelineEmailOtpNotice"' in html
    assert '<th>邮箱验证</th>' in html
    assert html.index('>提交验证码</button>') < html.index('>取消登录</button>')
    assert '<button type="button" class="quiet-danger" data-cancel-login' in html
    assert "$('#pipelineAccountList').addEventListener('submit'" in html
    assert "$('#accounts').addEventListener('submit'" not in html
    assert 'data-focus-otp="' in html
    assert 'autocomplete="one-time-code"' in html
    assert b'id="excludeRiskyAccounts"' in response.data
    assert b'id="restoreExcludedAccounts"' in response.data
    assert b'max="10" value="3"' in response.data
    assert b"function accountRiskProfile" in response.data
    assert b"pipelineExcludedAccountIds" in response.data
    assert b'/concurrency`' in response.data
    assert b"PIPELINE_SETTINGS_KEY='codex-pipeline-settings-v1'" in response.data
    assert b"loadPipelineSettings();updateImportHelper()" in response.data
    assert b"pipelineState.concurrency)||1)));$('#pipelineRetryLimit').value" not in response.data
    assert b'id="pipelineRetryLimit"' in response.data
    assert b'id="startPipeline"' in response.data
    assert b'id="pausePipeline"' in response.data
    assert b'id="resumePipeline"' in response.data
    assert b'id="stopPipeline"' in response.data
    assert b'/api/codex-pipeline' in response.data
    assert b'id="refreshAll"' not in response.data
    assert b'action="/logout"' not in response.data
    assert b'data-codex=' not in response.data
    assert b'id="downloadAllCredentials"' in response.data
    assert b'id="downloadAllLogs"' in response.data
    assert b'id="logFileSelect"' in response.data
    assert b'id="timelineRecords"' in response.data
    assert b'id="timelineCountImportant"' in response.data
    assert b'data-timeline-level="important"' in response.data
    assert "失败/错误" in response.get_data(as_text=True)
    assert b"/api/logs/timeline" in response.data
    assert b"limit:'30'" in response.data
    assert b'id="rawLogExplorer"' in response.data
    assert b'id="logAutoRefresh"' not in response.data
    assert b'id="logFileSearch"' not in response.data
    assert b'id="logSearch"' in response.data
    assert b'id="logLevel"' in response.data
    assert b'<option value="problem">\xe5\x8f\xaa\xe7\x9c\x8b\xe9\x94\x99\xe8\xaf\xaf</option>' in response.data
    assert b'id="logOrder"' not in response.data
    assert b'id="logPageSize"' not in response.data
    assert b'id="logDisplayMode"' not in response.data
    assert b'id="clearLogSearch"' in response.data
    assert b'id="logRecords"' in response.data
    assert b'id="previousLogPage"' in response.data
    assert b'id="nextLogPage"' in response.data
    assert b'id="downloadSelectedLog"' in response.data
    assert b'data-view-log=' not in response.data
    assert b'/api/artifacts/logs/' in response.data
    assert "时间、状态和内容" in response.get_data(as_text=True)
    assert "OpenTelemetry" not in response.get_data(as_text=True)
    assert "SeverityNumber" not in response.get_data(as_text=True)
    assert b"limit:'100'" in response.data
    assert b"order:'desc'" in response.data


def test_artifact_listing_and_confirmed_downloads(workspace_path: Path):
    data_dir = workspace_path / "data"
    credential_dir = data_dir / "codex_accounts"
    log_dir = workspace_path / "logs"
    credential_dir.mkdir(parents=True)
    log_dir.mkdir(parents=True)
    credential = credential_dir / "codex-owner@example.com.json"
    credential.write_text(
        json.dumps(
            {
                "type": "codex",
                "email": "owner@example.com",
                "refresh_token": "download-secret",
            }
        ),
        encoding="utf-8",
    )
    (log_dir / "codex-run.log").write_text("oauth log", encoding="utf-8")
    store = ArtifactStore(data_dir, log_dir)
    mailbox = MailboxStore(data_dir)
    mailbox.import_text("generic_api", "owner@example.com----https://mail.test/code")
    app = create_app(
        _settings(workspace_path),
        mailbox_store=mailbox,
        codex_manager=FakeCodexManager(),
        artifact_store=store,
    )
    client = app.test_client()

    listing = client.get("/api/artifacts")
    assert listing.status_code == 200
    body = listing.get_json()
    assert body["counts"]["credentials"] == 1
    assert "download-secret" not in listing.get_data(as_text=True)
    credential_id = body["credentials"][0]["id"]
    log_id = body["logs"][0]["id"]

    account = client.get("/api/accounts").get_json()["accounts"][0]
    assert account["has_credential"] is True
    assert account["credential_id"] == credential_id
    assert "download-secret" not in json.dumps(account)
    account_download_path = f"/api/accounts/{account['id']}/credential/download"
    assert client.get(account_download_path).status_code == 400
    account_download = client.get(account_download_path + "?confirmed=1")
    assert account_download.status_code == 200
    assert b"download-secret" in account_download.data

    assert client.get(f"/api/artifacts/credentials/{credential_id}/download").status_code == 400
    downloaded = client.get(
        f"/api/artifacts/credentials/{credential_id}/download?confirmed=1"
    )
    assert downloaded.status_code == 200
    assert b"download-secret" in downloaded.data
    assert "attachment" in downloaded.headers["Content-Disposition"]
    assert client.get("/api/artifacts/credentials/../../mailboxes.json/download?confirmed=1").status_code == 404

    assert client.get(f"/api/artifacts/logs/{log_id}/download").status_code == 400
    log_download = client.get(f"/api/artifacts/logs/{log_id}/download?confirmed=1")
    assert log_download.status_code == 200
    assert log_download.data == b"oauth log"

    archive = client.get("/api/artifacts/credentials.zip?confirmed=1")
    assert archive.status_code == 200
    with zipfile.ZipFile(io.BytesIO(archive.data)) as zipped:
        assert zipped.namelist() == ["codex-owner@example.com.json"]
        assert b"download-secret" in zipped.read("codex-owner@example.com.json")


def test_direct_credential_download_formats(workspace_path: Path):
    """单条和整库下载按指定格式返回，保留权限检查且不新增导出历史。"""
    client, mailbox, _ = _client(workspace_path)
    mailbox.import_text("generic_api", "one@example.com----https://mail.test/one")
    directory = workspace_path / "data" / "codex_accounts"
    directory.mkdir(exist_ok=True)
    for name in ("one", "two"):
        document = {"type": "codex", "email": f"{name}@example.com", "access_token": name}
        (directory / f"{name}.json").write_text(json.dumps(document), encoding="utf-8")
    (directory / "receipt.json").write_text('{"type":"codex_cpa_callback"}', encoding="utf-8")
    account = client.get("/api/accounts").get_json()["accounts"][0]
    artifacts = client.get("/api/artifacts").get_json()["credentials"]
    ids = {item["name"]: item["id"] for item in artifacts}
    for url in (
        f"/api/accounts/{account['id']}/credential/download",
        f"/api/artifacts/credentials/{ids['one.json']}/download",
    ):
        assert client.get(url + "?format=sub2api").status_code == 400
        response = client.get(url + "?confirmed=1&format=sub2api")
        assert response.status_code == 200
        assert "one-sub2api.json" in response.headers["Content-Disposition"]
        assert response.get_json()["type"] == "sub2api-data"
        assert [item["name"] for item in response.get_json()["accounts"]] == ["one@example.com"]
        raw = client.get(url + "?confirmed=1&format=codex_json")
        assert raw.get_json()["type"] == "codex"

    receipt = f"/api/artifacts/credentials/{ids['receipt.json']}/download?confirmed=1"
    assert client.get(receipt).status_code == 200
    assert client.get(receipt + "&format=sub2api").status_code == 404
    all_url = "/api/artifacts/credentials/download"
    assert client.get(all_url + "?format=sub2api").status_code == 400
    assert client.get(all_url + "?confirmed=1&format=original").status_code == 400
    all_export = client.get(all_url + "?confirmed=1&format=sub2api")
    assert {item["name"] for item in all_export.get_json()["accounts"]} == {
        "one@example.com", "two@example.com"
    }
    combined = client.get(all_url + "?confirmed=1&format=codex_json&format=sub2api")
    with zipfile.ZipFile(io.BytesIO(combined.data)) as archive:
        assert set(archive.namelist()) == {"codex-json.zip", "sub2api.json"}
    assert client.get("/api/exports").get_json()["exports"] == []


def test_selected_credential_archive_accepts_only_exportable_ids(workspace_path: Path):
    data_dir = workspace_path / "data"
    credential_dir = data_dir / "codex_accounts"
    credential_dir.mkdir(parents=True)
    credentials = {
        "codex-first@example.com.json": {
            "type": "codex",
            "email": "first@example.com",
            "access_token": "first-secret",
            "id_token": _unsigned_jwt(
                {
                    "https://api.openai.com/auth": {
                        "chatgpt_plan_type": "plus",
                        "chatgpt_subscription_active_until": "2026-09-01T20:56:30+00:00",
                    }
                }
            ),
            "expired": "2026-08-11T21:06:39Z",
        },
        "codex-second@example.com.json": {
            "type": "codex",
            "email": "second@example.com",
            "refresh_token": "second-secret",
        },
        "codex-receipt.json": {
            "type": "codex_cpa_callback",
            "email": "receipt@example.com",
            "code": "not-an-oauth-credential",
        },
    }
    for name, payload in credentials.items():
        (credential_dir / name).write_text(json.dumps(payload), encoding="utf-8")

    mailbox = MailboxStore(data_dir)
    mailbox.import_text("generic_api", "first@example.com----https://mail.test/first")
    mailbox.import_text("generic_api", "second@example.com----https://mail.test/second")
    store = ArtifactStore(data_dir, workspace_path / "logs")
    app = create_app(
        _settings(workspace_path),
        mailbox_store=mailbox,
        codex_manager=FakeCodexManager(),
        artifact_store=store,
    )
    client = app.test_client()
    listed = client.get("/api/artifacts").get_json()["credentials"]
    by_email = {item["email"]: item for item in listed}
    account_by_email = {
        item["email"]: item for item in client.get("/api/accounts").get_json()["accounts"]
    }
    endpoint = "/api/artifacts/credentials/selected.zip"

    assert client.post(endpoint, json={}).status_code == 400
    assert (
        client.post(
            endpoint,
            json={
                "confirmed": True,
                "credential_ids": [by_email["first@example.com"]["id"]],
            },
        ).status_code
        == 200
    )

    selected = client.post(
        endpoint,
        json={
            "confirmed": True,
            "credential_ids": [by_email["first@example.com"]["id"]],
            "account_ids": [
                account_by_email["first@example.com"]["id"],
                account_by_email["second@example.com"]["id"],
            ],
        },
    )
    assert selected.status_code == 200
    assert "codex-selected-credentials.zip" in selected.headers["Content-Disposition"]
    with zipfile.ZipFile(io.BytesIO(selected.data)) as zipped:
        assert sorted(zipped.namelist()) == [
            "codex-first@example.com.json",
            "codex-second@example.com.json",
        ]
        assert b"first-secret" in zipped.read("codex-first@example.com.json")
        assert b"second-secret" in zipped.read("codex-second@example.com.json")

    assert (
        client.post(
            endpoint,
            json={"confirmed": True, "credential_ids": [by_email["receipt@example.com"]["id"]]},
        ).status_code
        == 404
    )
    assert (
        client.post(
            endpoint,
            json={"confirmed": True, "credential_ids": ["../../mailboxes.json"]},
        ).status_code
        == 404
    )
    assert (
        client.post(
            endpoint,
            json={
                "confirmed": True,
                "credential_ids": [by_email["first@example.com"]["id"]] * 101,
            },
        ).status_code
        == 413
    )

    sub2api = client.post(
        "/api/artifacts/credentials/selected/export",
        json={
            "confirmed": True,
            "format": "sub2api",
            "credential_ids": [by_email["first@example.com"]["id"]],
        },
    )
    assert sub2api.status_code == 200
    payload = json.loads(sub2api.data)
    assert payload["type"] == "sub2api-data"
    assert payload["version"] == 1
    assert payload["proxies"] == []
    assert payload["accounts"][0]["platform"] == "openai"
    assert payload["accounts"][0]["type"] == "oauth"
    assert payload["accounts"][0]["credentials"]["access_token"] == "first-secret"
    assert payload["accounts"][0]["credentials"]["plan_type"] == "plus"
    assert (
        payload["accounts"][0]["credentials"]["expires_at"]
        == "2026-09-01T20:56:30+00:00"
    )

    removed = client.delete(
        "/api/artifacts/credentials/selected",
        json={
            "confirmed": True,
            "credential_ids": [by_email["first@example.com"]["id"]],
        },
    )
    assert removed.status_code == 200
    assert removed.get_json()["deleted"] == 1
    assert by_email["first@example.com"]["id"] not in {
        item["id"] for item in client.get("/api/artifacts").get_json()["credentials"]
    }


def test_account_management_exports_original_formats_and_batch_deletes(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    outlook = "mail@example.com====mail-pass====client-id====refresh-token"
    code_url = "code@example.com----https://mail.test/code"
    mailbox.import_text("outlook", outlook)
    mailbox.import_text("code_url", code_url)
    accounts = client.get("/api/accounts").get_json()["accounts"]
    account_ids = [item["id"] for item in accounts]

    exported = client.post(
        "/api/accounts/selected/export",
        json={"confirmed": True, "account_ids": account_ids},
    )
    assert exported.status_code == 200
    with zipfile.ZipFile(io.BytesIO(exported.data)) as archive:
        assert set(archive.namelist()) == {"outlook.txt", "code_url.txt", "README.txt"}
        assert archive.read("outlook.txt").decode("utf-8").strip() == outlook
        assert archive.read("code_url.txt").decode("utf-8").strip() == code_url

    deleted = client.delete(
        "/api/accounts/selected",
        json={"confirmed": True, "account_ids": account_ids},
    )
    assert deleted.status_code == 200
    assert deleted.get_json()["deleted"] == 2
    assert client.get("/api/accounts").get_json()["accounts"] == []


def test_log_content_api_is_structured_paginated_and_redacted(workspace_path: Path):
    data_dir = workspace_path / "data"
    log_dir = workspace_path / "logs"
    log_dir.mkdir(parents=True)
    secret = "viewer-secret-token"
    (log_dir / "codex-view.log").write_text(
        "2026-07-28 21:00:00,100 [INFO] [Codex] started\n"
        f"2026-07-28 21:00:01,100 [ERROR] [Codex] access_token={secret}\n",
        encoding="utf-8",
    )
    store = ArtifactStore(data_dir, log_dir)
    app = create_app(
        _settings(workspace_path),
        mailbox_store=MailboxStore(data_dir),
        codex_manager=FakeCodexManager(),
        artifact_store=store,
    )
    client = app.test_client()
    log_id = client.get("/api/artifacts").get_json()["logs"][0]["id"]

    response = client.get(
        f"/api/artifacts/logs/{log_id}/content?limit=1&order=asc&level=info"
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body["schema"]["name"] == "OpenTelemetry LogRecord"
    assert body["filtered_events"] == 1
    assert body["events"][0]["severity_text"] == "INFO"
    assert body["events"][0]["instrumentation_scope"]["name"] == "Codex"
    assert body["log"]["redacted"] is True
    assert secret not in response.get_data(as_text=True)

    first_page = client.get(
        f"/api/artifacts/logs/{log_id}/content?limit=1&order=asc&level=all"
    ).get_json()
    assert first_page["has_more"] is True
    assert first_page["next_offset"] == 1
    second_page = client.get(
        f"/api/artifacts/logs/{log_id}/content?offset=1&limit=1&order=asc&level=all"
    ).get_json()
    assert second_page["events"][0]["severity_text"] == "ERROR"

    searched = client.get(
        f"/api/artifacts/logs/{log_id}/content?q=access&level=error"
    ).get_json()
    assert searched["filtered_events"] == 1
    assert searched["events"][0]["severity_text"] == "ERROR"
    assert secret not in json.dumps(searched)
    assert client.get(f"/api/artifacts/logs/{log_id}/content?level=verbose").status_code == 400
    assert client.get("/api/artifacts/logs/" + "0" * 24 + "/content").status_code == 404


def test_webui_rejects_non_loopback_host(workspace_path: Path):
    settings = _settings(workspace_path)
    settings = Settings(
        project_root=settings.project_root,
        data_dir=settings.data_dir,
        log_dir=settings.log_dir,
        browser_executable=settings.browser_executable,
        browser_timeout_seconds=settings.browser_timeout_seconds,
        host="0.0.0.0",
        port=settings.port,
    )
    with pytest.raises(ValueError, match="回环地址"):
        create_app(
            settings,
            mailbox_store=MailboxStore(workspace_path / "data"),
            codex_manager=FakeCodexManager(),
        )


def test_webui_allows_ipv6_loopback_host(workspace_path: Path):
    settings = _settings(workspace_path)
    settings = Settings(
        project_root=settings.project_root,
        data_dir=settings.data_dir,
        log_dir=settings.log_dir,
        browser_executable=settings.browser_executable,
        browser_timeout_seconds=settings.browser_timeout_seconds,
        host="::1",
        port=settings.port,
    )
    app = create_app(
        settings,
        mailbox_store=MailboxStore(workspace_path / "data"),
        codex_manager=FakeCodexManager(),
    )
    client = app.test_client()
    assert client.get("/").status_code == 200


def test_integration_status_batch_and_codex_manager_append(workspace_path: Path):
    client, mailbox, _ = _client(workspace_path)
    mailbox.import_text(
        "password_totp",
        "a1@example.com----pw1----JBSWY3DPEHPK3PXP\na2@example.com----pw2----JBSWY3DPEHPK3PXP",
    )
    mailbox.update_codex(
        "a1@example.com",
        status="success",
        phone_verified=True,
        phone_number="+15551234567",
    )

    resp = client.post(
        "/api/v1/integration/accounts/status-batch",
        json={"emails": ["a1@example.com", "a2@example.com", "missing@example.com"]},
    )
    assert resp.status_code == 200
    accounts = resp.get_json()["accounts"]
    assert accounts["a1@example.com"]["phone_verified"] is True
    assert accounts["a1@example.com"]["phone_number"] == "+15551234567"
    assert accounts["a2@example.com"]["state"] == "idle"
    assert "missing@example.com" not in accounts

    # Verify CodexJobManager.start_batch(append=True) / submit_or_append attaches to active pipeline
    from src.codex_service import CodexJobManager

    mgr = CodexJobManager(
        Settings(
            project_root=workspace_path,
            data_dir=workspace_path / "data",
            log_dir=workspace_path / "logs",
            browser_executable=None,
            browser_timeout_seconds=60,
            host="127.0.0.1",
            port=5015,
        ),
        mailbox,
    )
    mgr.availability = lambda *, reauth=False: {"available": True, "reason": ""}
    mgr._ensure_workers = lambda count: None
    mgr._launch_pipeline_thread = lambda pid, mb_map: None

    p1 = mgr.start_batch(["a1@example.com"], concurrency=2, retry_limit=1)
    assert p1["total"] == 1
    p2 = mgr.submit_or_append("a2@example.com", concurrency=2, retry_limit=1)
    assert p2["id"] == p1["id"]
    assert p2["total"] == 2
    assert p2["appended"] == 1
    assert len(mgr._pipeline_mailboxes[p1["id"]]) == 2


def test_login_config_is_independent_of_old_sms_secrets(workspace_path: Path, monkeypatch):
    """更新邮箱验证码、代理和任务配置不要求平台密钥，也不改写旧密钥。"""
    env = workspace_path / ".env"
    env.write_text("# preserved\nHERO_SMS_API_KEY=old-secret\nGETATEXT_API_KEY=secret-2\n", encoding="utf-8")
    payload = {
        "email_otp_wait": 110,
        "email_otp_poll_interval": 4,
        "email_otp_attempts": 2,
        "job_timeout_seconds": 500,
        "pipeline_max_concurrency": 4,
        "proxy_pool": "http://127.0.0.1:8000",
    }
    for key in ("GENERIC_API_OTP_MAX_WAIT", "GENERIC_API_OTP_POLL_INTERVAL",
                "GENERIC_API_OTP_ATTEMPTS", "CODEX_JOB_TIMEOUT_SECONDS",
                "CODEX_PIPELINE_MAX_CONCURRENCY", "PROXY_POOL"):
        monkeypatch.setenv(key, "")
    client = create_app(
        _settings(workspace_path), login_config_store=LoginConfigStore(env),
        codex_manager=FakeCodexManager(),
    ).test_client()
    result = client.post("/api/login-config", json=payload)
    assert result.status_code == 200
    assert result.get_json()["config"] == payload
    assert client.get("/api/login-config").get_json()["config"] == payload
    assert "secret" not in result.get_data(as_text=True)
    values = dotenv_values(env)
    assert values["HERO_SMS_API_KEY"] == "old-secret"
    assert values["GETATEXT_API_KEY"] == "secret-2"
    assert values["GENERIC_API_OTP_MAX_WAIT"] == "110"
    assert "SMS_PROVIDER" not in values
    before = env.read_bytes()
    for invalid in ({"email_otp_wait": 1}, {"job_timeout_seconds": 0},
                    {"pipeline_max_concurrency": 21}, {"proxy_pool": "url\nINJECT=1"}):
        assert client.post("/api/login-config", json=invalid).status_code == 400
    assert env.read_bytes() == before


def test_sms_endpoints_are_not_registered(workspace_path: Path):
    """旧配置、费用、取号和密钥接口均不可用。"""
    client, _, _ = _client(workspace_path)
    for path in ("/api/sms-config", "/api/hero-sms/catalog", "/api/hero-sms/prices",
                 "/api/hero-sms/balance", "/api/getatext/balance", "/api/sms-balances",
                 "/api/artifacts/sms-stats"):
        assert client.get(path).status_code == 404
    for path in ("/api/sms-config", "/api/sms-config/reveal", "/api/accounts/phone-unverified/export"):
        assert client.post(path, json={"confirmed": True}).status_code == 404
    for path in ("/api/status", "/api/accounts", "/api/overview"):
        assert "sms_cost" not in client.get(path).get_json()


def test_self_check_contacts_only_login_host(workspace_path: Path, monkeypatch):
    """手动环境自检只探测登录站点，不联系旧短信服务。"""
    from types import SimpleNamespace

    requests = []

    def probe(url, **kwargs):
        """记录网络探测目标并返回模拟的服务器时间。"""
        requests.append(url)
        return SimpleNamespace(status_code=200, headers={"Date": "Sun, 06 Nov 1994 08:49:37 GMT"})

    monkeypatch.setattr("requests.get", probe)
    client, _, _ = _client(workspace_path)
    data = client.get("/api/system/self-check").get_json()
    assert requests == ["https://auth.openai.com/"]
    assert data["proxy_ok"]
    assert data["clock_source"] == "auth.openai.com"
    assert "sms_ready" not in data
