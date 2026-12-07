"""Shared route-layer helpers: get services, enforce login, client IP."""
from functools import wraps

from flask import current_app, g, jsonify, redirect, request, url_for


def services():
    return current_app.extensions["services"]


def store():
    return current_app.extensions["store"]


def client_ip():
    forwarded = request.headers.get("X-Forwarded-For", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.remote_addr or "unknown"


def login_required(view):
    """The view layer only reads the cookie and redirects; all storage access is delegated to the service layer."""

    @wraps(view)
    def wrapper(*args, **kwargs):
        token = request.cookies.get(current_app.config["SESSION_COOKIE_NAME"])
        nickname = services()["realtime"].current_user(token)
        if not nickname:
            if request.path.startswith("/api/"):
                return jsonify({"error": "未登录或会话已过期，请重新登录"}), 401
            return redirect(url_for("auth.login"))
        g.nickname = nickname
        g.token = token
        return view(*args, **kwargs)

    return wrapper