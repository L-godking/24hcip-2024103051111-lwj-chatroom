"""Shared route-layer helpers: service lookup, login enforcement and client IP.

Thin adapters only; they contain no business rules, so routes stay readable and tests can
override the app extensions.
"""
from functools import wraps

from flask import current_app, g, jsonify, redirect, request, url_for


def services():
    """Return the service registry stored on the app."""
    return current_app.extensions["services"]


def store():
    """Return the shared RedisStore from the app extensions."""
    return current_app.extensions["store"]


def client_ip():
    """Best-effort client IP: first X-Forwarded-For hop, else remote_addr."""
    forwarded = request.headers.get("X-Forwarded-For", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.remote_addr or "unknown"


def login_required(view):
    """Guard a view: resolve the session token and inject g.nickname / g.token.

        An API request without a session gets JSON 401; a page request is redirected to
        login. The decorator performs no storage access beyond the session lookup.
        """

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