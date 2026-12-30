# 本机统一管理部署说明

这份说明只描述本机集成层。两个上游项目仍保持独立：登录服务位于仓库根目录，格式转换器的固定快照位于 `vendor/GPTSession2CPAandSub2API/`。

## 一次性准备

需要 Windows 10/11、Python 3.12 和 Node.js 22。首次部署在 PowerShell 中执行：

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

默认使用本地 OAuth 授权。可以直接启动，按需在「登录设置」中修改驱动、网络代理和邮箱验证码等待时间。

## 启动和关闭开关

- 双击 `启动.cmd`：后台运行 `manager_app.py`，等待健康检查成功，然后打开统一管理页。
- 双击 `关闭.cmd`：核对 PID、绝对入口路径和项目虚拟环境后，只结束本项目的进程树；重复关闭安全。

自动化或不希望打开浏览器时，可以运行：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\ops\local\Start-Local.ps1 -NoBrowser
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\ops\local\Stop-Local.ps1
```

## 登录与凭证

两个入口使用相同的已有账号登录流程。控制台支持邮箱验证码或密码与 TOTP。登录成功后凭证保存在 `data/codex_accounts/`，可在「成功凭证」下载。若服务端要求手机验证，该账号的任务会停止，请在官方页面完成验证后重新登录。

## 本机入口

- 统一管理：<http://127.0.0.1:5015/manager>
- 登录与凭证：<http://127.0.0.1:5015/>
- Session / Token 转换：<http://127.0.0.1:5015/tools/session-converter/>
- 健康检查：<http://127.0.0.1:5015/health>

转换器默认只在浏览器内处理内容。只有点击“保存到本地凭证库”并确认后，标准 Codex 凭证才会写入 `data/codex_accounts/`。缺少邮箱的凭证只归档，不会自动创建账号或任务。

## 更新两个上游项目

当前版本对登录服务及内置 OAuth 运行时有本地修改。更新前请检查差异并保留本地改动，直接覆盖上游文件可能恢复旧版短信功能。

- 双击 `检查更新.cmd`：只读取 GitHub 最新提交并显示差异，不修改文件、不停服务。
- 双击 `更新两个项目.cmd`：先预览；只有明确确认后才下载固定 SHA、校验全部 Git blob、备份、停服、应用、测试并重启。

更新失败会恢复旧上游文件、锁文件、vendor 快照和发生依赖切换时的虚拟环境，然后重启旧版本。管理网页不提供修改源码的接口。

## 日志、测试与排错

启动输出位于：

- `logs/server.stdout.log`
- `logs/server.stderr.log`

完整自动化验证：

```powershell
.\.venv\Scripts\python.exe -m pytest -q
node vendor\GPTSession2CPAandSub2API\tests\convert-session.test.js
node tests\manager-bridge.test.js
```

默认未配置 `WEBUI_AUTH_CODE`，只允许监听本机回环地址。不要通过反向代理、端口转发或其他方式暴露到局域网或公网；`.env`、`data/` 和 `logs/` 都只应保留在本机。
