from __future__ import annotations

import app as upstream_entry
from manager.blueprint import create_manager_blueprint
from src.settings import Settings
from src.webapp import create_app as create_upstream_app


def create_managed_app(
    settings: Settings,
    *,
    manager_github_client=None,
    **upstream_kwargs,
):
    """在标准登录服务上挂载本机管理页和凭证转换器。"""
    flask_app = create_upstream_app(settings, **upstream_kwargs)
    flask_app.register_blueprint(
        create_manager_blueprint(settings, github_client=manager_github_client)
    )
    return flask_app


def main() -> None:
    """沿用主应用的启动流程和工作进程配置。"""
    upstream_entry.create_app = create_managed_app
    upstream_entry.main()


if __name__ == "__main__":
    main()
