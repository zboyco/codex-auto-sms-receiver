# Codex 登录与凭证管理

在本机登录自己持有或获授权的已有 ChatGPT 账号，获取、保存和刷新 Codex OAuth 凭证。服务不提供注册功能。

## 快速开始

需要 Python 3.10 或更高版本。请在项目根目录执行以下命令。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python app.py --host 127.0.0.1 --port 5015
```

Windows 用户可按[本机部署说明](LOCAL-DEPLOYMENT.md)使用 `启动.cmd` 或 `manager_app.py`，两个入口使用相同的登录流程。

1. 打开 <http://127.0.0.1:5015/>，在「账号与任务」导入已有账号。每次导入的有效素材都会加入「待处理」。同一邮箱只保留最新素材，已有凭证和导出记录会保留。
2. 检查待登录列表，点击「登录并获取凭证」并确认。可使用邮箱验证码或密码与 TOTP 动态码登录。若 2FA 通过后还要求验证邮箱，「运行设置」会自动展开。在「本批执行清单」的「邮箱验证」列填写本次登录邮件中的 6 位验证码，按回车或点击「提交验证码」。点击清单标题旁的等待数量或下方「账号清单」对应行的「去填写」，可以直接定位输入框。无需验证时不显示该列，登录会自动继续。
3. 在「账号与任务」的账号清单点击「导出凭证」可下载该账号的 Sub2API JSON，点击旁边的「复制凭证」可将相同格式的完整 OAuth 凭证直接复制到剪贴板。两项操作均无需再次确认。「成功凭证」和「账号库存」默认勾选 Sub2API，也可手动选择其他格式。默认使用本地 PKCE，凭证保存在 `data/codex_accounts/`。
4. 如需更新已有凭证，在「账号库存」选中账号，点击「重新登录刷新凭证」。套餐与额度查询可手动执行。

等待手动输入期间会保留本次登录会话，计入任务总时限（默认 600 秒）。验证码错误时可在原行重新输入，每次邮箱验证最多提交 3 次。收不到验证码时，点击该行的「取消登录」即可停止当前任务，不再重试。其他任务继续执行，排队中的任务可以使用空出的并发槽位。停止任务、超时或重启服务后，原输入请求失效。手动输入的验证码不会写入任务状态或日志。

无需配置短信平台、手机号、国家或价格。服务端要求手机验证时，该账号会停止登录，其他账号继续运行。请先在官方页面完成验证再重新登录。服务不会代收短信或绕过验证。

## 登录设置

本机默认配置无需创建 `.env`。需要自定义时，可参考 [.env.example](.env.example)，或在「登录设置」中保存驱动、网络代理、邮箱验证码和任务参数。原有 `.env` 可继续使用，旧短信配置不会启用接码功能。已停用的密钥可以自行从本地配置中移除。

| 设置 | 用途 |
| --- | --- |
| `WEBUI_HOST` / `WEBUI_PORT` | 默认监听 `127.0.0.1:5015` |
| `WEBUI_AUTH_CODE` | 控制台管理密码。监听非回环地址时必须设置 |
| `CODEX_OAUTH_DRIVER` | 默认 `protocol`。也支持需另行配置的 `cloak` 和 `roxy` |
| `CODEX_AUTH_URL_SOURCE` | 默认 `local`。已有 CPA 集成可继续使用 `cpa` |
| `PROXY_POOL` | 可选，留空直连 |
| `GENERIC_API_OTP_MAX_WAIT` / `GENERIC_API_OTP_POLL_INTERVAL` | 通用邮箱验证码的单轮等待时间与轮询间隔，单位为秒 |
| `CODEX_JOB_TIMEOUT_SECONDS` | 单次任务超时，默认 600 秒 |
| `CODEX_PIPELINE_MAX_CONCURRENCY` | 并发上限，默认 10 |

请妥善保管 `.env`、`data/`、`logs/` 和导出的文件。账号素材、OAuth 凭证和原始日志可能包含敏感信息。默认仅限本机使用，远程部署前请配置管理密码、加密传输和访问控制。

<details>
<summary><b>🐧 Linux 云服务器 systemd 守护进程部署示例（点击展开）</b></summary>

以下示例监听所有网络接口，请先在 `.env` 配置 `WEBUI_AUTH_CODE`，再创建 `/etc/systemd/system/codex-auto-sms-receiver.service`。

```ini
[Unit]
Description=Codex OAuth Login
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/codex-auto-sms-receiver
ExecStart=/opt/codex-auto-sms-receiver/.venv/bin/python app.py --host 0.0.0.0 --port 5015
Restart=always
RestartSec=3
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
```

启用并启动：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now codex-auto-sms-receiver
sudo systemctl status codex-auto-sms-receiver
```

</details>

---

## 📥 账号导入格式

WebUI 支持 **「自动识别」** 混合粘贴，也可手动指定来源：

| 导入类型 | 每行格式 | 说明 |
| --- | --- | --- |
| **密码 + TOTP 2FA** | `email----ChatGPT密码----Base32密钥` 或 `email\|密码\|密钥` | 在本机按 TOTP 标准生成登录动态码 |
| **Outlook / Hotmail** | `email----邮箱密码----clientId----refreshToken` | 默认直连 Microsoft Graph 读取验证码，不经第三方中转 |
| **通用验证码 URL** | `email----https://example.com/code` | 支持纯文本 / JSON / HTML 收件箱，详见 [取码 URL 规范](docs/邮箱取码URL接入规范.md) |
| **iCloud 取码 API Key** | `email----API_KEY` | 本机自动构造 HTTPS 查询地址 |

> 其他本机系统可通过标准化 HTTP 接口对接任务提交与状态查询，详见 [INTEGRATION_README.md](docs/INTEGRATION_README.md)。

---

## 接口兼容性

- [本机集成接口](docs/INTEGRATION_README.md)继续支持提交登录任务和查询状态。使用 `credential_ready` 判断凭证是否可用。
- 登录参数使用 `GET /api/login-config` 和 `POST /api/login-config` 读写。旧短信配置、密钥显示、报价、余额、短信统计和未验证账号导出接口已移除。
- 现有账号数据、凭证和导出记录无需迁移。旧版本的手机验证记录只用于兼容历史数据，不影响登录和凭证导出。

## 测试

```bash
python -m pip install pytest
python -m pytest -q
```

登录测试使用模拟响应和临时目录，无需真实账号。Windows 本机启动与管理器的额外验证见[本机部署说明](LOCAL-DEPLOYMENT.md)。

## 上游与许可

本项目使用 [turb-gpt-free-register 的 OAuth 运行时快照](vendor/turb-gpt-free-register/UPSTREAM.md)，通过 `core.codex_oauth.run_codex_oauth()` 登录已有账号。项目与 OpenAI 无隶属关系。请遵守相关服务条款及适用法律。

[MIT License](LICENSE)
