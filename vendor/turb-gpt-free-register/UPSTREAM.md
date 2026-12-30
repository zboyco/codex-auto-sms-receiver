# Vendored OAuth runtime

This is a minimal runtime snapshot from `myfanhua/turb-gpt-free-register` at
commit `9e00a7b0a8cf9e77edc265c1883f68f1a321b2da`.

Only the Python `config/` and `core/` runtime files, the Node `sentinel/`
runtime and the upstream `LICENSE` are retained. The upstream `main.py`
registration entrypoint, WebUI, tests, documentation, Git history and captured
traffic files are not included.

本地服务仅调用 `core.codex_oauth.run_codex_oauth()` 登录已有账号，始终传入
`skip_phone_verification=True`。本地修改覆盖协议登录、CPA 回调重试和
Roxy / Cloak 浏览器授权。服务端要求手机验证时会停止该账号的授权。
上游的其他兼容模块不作为本服务入口。
