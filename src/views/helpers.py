"""路由层公共工具：取服务、登录校验、客户端 IP。"""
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
    """视图层只做 Cookie 读取与跳转，存储访问全部交给服务层。"""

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