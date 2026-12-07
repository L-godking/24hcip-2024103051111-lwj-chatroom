"""Login and logout routes.

The view layer owns forms, cookies and user-facing messages only; nickname reservation,
token issuance and audit live in the service layer. Login is the one place where a MySQL
failure is tolerated: if account persistence fails, the session still proceeds and the
account is queued for replay, so a database outage does not lock users out.
"""
import json
import logging
import time

import redis
from flask import (Blueprint, current_app, redirect, render_template,
                   request, url_for)

from src.services import keys
from src.services.errors import NicknameTaken, StorageUnavailable, ValidationError
from src.services.health import is_degraded, mark_degraded
from src.views.helpers import client_ip, services, store

logger = logging.getLogger(__name__)

auth_bp = Blueprint("auth", __name__)


@auth_bp.route("/")
def index():
    """Send authenticated users to the chat page, everyone else to login."""
    token = request.cookies.get(current_app.config["SESSION_COOKIE_NAME"])
    if services()["realtime"].current_user(token):
        return redirect(url_for("chat.index"))
    return redirect(url_for("auth.login"))


@auth_bp.route("/login", methods=["GET"])
def login():
    """Render the login page, redirecting an existing session to chat."""
    token = request.cookies.get(current_app.config["SESSION_COOKIE_NAME"])
    if services()["realtime"].current_user(token):
        return redirect(url_for("chat.index"))
    return render_template(
        "login.html",
        error=None,
        degraded=is_degraded(store()),
        nickname_max_len=current_app.config["NICKNAME_MAX_LEN"],
    )


@auth_bp.route("/login", methods=["POST"])
def login_post():
    """Handle the login form: reserve the nickname, set the cookie, best-effort audit.

    Validation and nickname conflicts re-render with 400; a Redis failure returns 503. A
    MySQL failure does not block login: it marks the store degraded and queues the account
    so the worker can recreate it after recovery.
    """
    nickname = request.form.get("nickname", "")
    realtime = services()["realtime"]
    persistent = services()["persistent"]

    try:
        token = realtime.login(nickname)
    except (ValidationError, NicknameTaken) as exc:
        return (
            render_template(
                "login.html",
                error=str(exc),
                degraded=is_degraded(store()),
                nickname_max_len=current_app.config["NICKNAME_MAX_LEN"],
            ),
            400,
        )
    except redis.RedisError:
        logger.exception("Redis 不可用，登录失败")
        return (
            render_template(
                "login.html",
                error="实时服务暂不可用，请稍后重试",
                degraded=True,
                nickname_max_len=current_app.config["NICKNAME_MAX_LEN"],
            ),
            503,
        )

    # Persistent service layer: persist the account and write the login audit; on failure allow degraded access and enqueue a backfill
    try:
        persistent.record_login(nickname, client_ip())
    except StorageUnavailable:
        mark_degraded(store())
        try:
            store().client.rpush(
                keys.ACCOUNT_PENDING,
                json.dumps(
                    {"nickname": nickname, "ip": client_ip(), "ts": int(time.time())},
                    ensure_ascii=False,
                ),
            )
        except redis.RedisError:
            logger.warning("降级队列写入失败", exc_info=True)

    response = redirect(url_for("chat.index"))
    response.set_cookie(
        current_app.config["SESSION_COOKIE_NAME"],
        token,
        max_age=current_app.config["SESSION_TTL"],
        httponly=True,
        samesite="Lax",
        path="/",
    )
    return response


@auth_bp.route("/logout")
def logout():
    """Clear the session and cookie; audit failure is non-fatal."""
    token = request.cookies.get(current_app.config["SESSION_COOKIE_NAME"])
    realtime = services()["realtime"]
    nickname = realtime.current_user(token)
    if nickname:
        realtime.logout(nickname, token)
        try:
            services()["persistent"].record_logout(nickname, client_ip())
        except Exception:
            logger.warning("登出审计失败（忽略）", exc_info=True)

    response = redirect(url_for("auth.login"))
    response.delete_cookie(current_app.config["SESSION_COOKIE_NAME"], path="/")
    return response