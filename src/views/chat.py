"""聊天室页面与 JSON 接口。

页面渲染与 Cookie 在视图层完成；所有存储读写都调用服务层，
本层不出现 redis / pymysql 客户端调用。
"""
import logging

from flask import (Blueprint, current_app, g, jsonify, render_template,
                   request)

from src.services.errors import SpamLimited, ValidationError
from src.services.health import is_degraded, mark_degraded
from src.views.helpers import login_required, services, store

logger = logging.getLogger(__name__)

chat_bp = Blueprint("chat", __name__)


@chat_bp.after_request
def refresh_session_cookie(response):
    """已登录请求滑动续期 Cookie，与 Redis 会话 TTL 保持一致。"""
    token = getattr(g, "token", None)
    if token and getattr(g, "nickname", None):
        response.set_cookie(
            current_app.config["SESSION_COOKIE_NAME"],
            token,
            max_age=current_app.config["SESSION_TTL"],
            httponly=True,
            samesite="Lax",
            path="/",
        )
    return response


@chat_bp.route("/chat")
@login_required
def index():
    return render_template(
        "chat.html",
        nickname=g.nickname,
        hot_page_size=current_app.config["HOT_PAGE_SIZE"],
        history_page_size=current_app.config["HISTORY_PAGE_SIZE"],
        max_content_len=current_app.config["MAX_CONTENT_LEN"],
        spam_window=current_app.config["SPAM_WINDOW"],
        degraded=is_degraded(store()),
    )


@chat_bp.route("/api/messages/hot")
@login_required
def hot_messages():
    """读热消息：先读 Redis；为空才回源 MySQL，并只回填最近 200 条。"""
    realtime = services()["realtime"]
    persistent = services()["persistent"]
    limit = request.args.get("limit", current_app.config["HOT_PAGE_SIZE"], type=int)
    limit = max(1, min(limit or 20, current_app.config["HOT_WINDOW_SIZE"]))

    try:
        messages = realtime.hot_messages(limit)
        if not messages:
            backfill = persistent.latest_messages(current_app.config["HOT_WINDOW_SIZE"])
            if realtime.backfill_hot(backfill):
                messages = realtime.hot_messages(limit)
        online_users = realtime.online_users()
        degraded = is_degraded(store())
    except Exception:
        logger.exception("读取热消息失败")
        mark_degraded(store())
        return jsonify({"error": "实时服务暂不可用"}), 503

    return jsonify(
        {
            "messages": messages,
            "online_count": len(online_users),
            "online_users": online_users,
            "hot_size": realtime.hot_size(),
            "degraded": degraded,
        }
    )


@chat_bp.route("/api/messages/history")
@login_required
def history_messages():
    """读历史：只走 MySQL，按主键游标向前翻页。"""
    persistent = services()["persistent"]
    before_id = request.args.get("before_id", type=int)
    before_key = (request.args.get("before_key") or "").strip()
    page_size = request.args.get(
        "limit", current_app.config["HISTORY_PAGE_SIZE"], type=int
    )
    page_size = max(1, min(page_size or 20, 100))

    try:
        if before_key and not before_id:
            # 热消息来自 Redis，只有幂等键；先解析成 MySQL 主键再翻页
            before_id = persistent.db_id_of(before_key)
            if before_id is None:
                return (
                    jsonify({"error": "该消息仍在归档中，请稍后再试"}),
                    409,
                )
        messages, has_more = persistent.history_page(before_id, page_size)
    except Exception:
        logger.exception("读取历史消息失败")
        mark_degraded(store())
        return jsonify({"error": "历史消息暂不可用（MySQL 降级中）"}), 503

    return jsonify(
        {
            "messages": messages,
            "has_more": has_more,
            "page_size": page_size,
            "degraded": is_degraded(store()),
        }
    )


@chat_bp.route("/api/messages", methods=["POST"])
@login_required
def send_message():
    """发送消息：只写 Redis，成功即返回；归档由后台 Worker 异步完成。"""
    payload = request.get_json(silent=True) or {}
    content = payload.get("content", "")
    try:
        message = services()["realtime"].send_message(g.nickname, content)
    except SpamLimited as exc:
        return (
            jsonify(
                {
                    "error": "请勿在 %d 秒内重复发送相同内容"
                    % current_app.config["SPAM_WINDOW"],
                    "remaining_seconds": exc.remaining_seconds,
                }
            ),
            429,
        )
    except ValidationError as exc:
        return jsonify({"error": str(exc)}), 400
    except Exception:
        logger.exception("发送消息失败")
        mark_degraded(store())
        return jsonify({"error": "实时服务暂不可用"}), 503

    return jsonify({"message": message}), 201


@chat_bp.route("/api/online")
@login_required
def online():
    try:
        users = services()["realtime"].online_users()
    except Exception:
        logger.exception("读取在线用户失败")
        return jsonify({"error": "实时服务暂不可用"}), 503
    return jsonify({"users": users, "count": len(users)})


@chat_bp.route("/api/heartbeat", methods=["POST"])
@login_required
def heartbeat():
    try:
        services()["realtime"].heartbeat(g.nickname)
    except Exception:
        logger.exception("心跳失败")
        return jsonify({"error": "实时服务暂不可用"}), 503
    return jsonify({"ok": True})