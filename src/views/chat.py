"""Chat room pages and JSON API.

The view layer renders templates and reads cookies; every Redis/MySQL operation goes through
the service layer, so no client is imported here. Hot reads come from Redis with a MySQL
backfill on a cold cache; history reads hit MySQL with a cursor, never OFFSET.

Error mapping: validation -> 400, spam -> 429 with remaining seconds, stale cursor -> 409,
storage errors -> 503 plus the degraded flag so the UI can show a banner.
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
    """Re-issue the session cookie after authenticated chat requests.

        The cookie max-age tracks the Redis session TTL so both expire together instead of
        the cookie outliving a revoked token.
        """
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
    """Render the chat shell with page sizes, content limits and degradation state."""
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
    """Return hot messages, online users and storage state.

        Fast path is Redis only. An empty hot list triggers one MySQL backfill capped at
        HOT_WINDOW_SIZE; if a backfill is already running this request returns whatever is
        available. A Redis failure marks degradation and returns 503.
        """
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
    """Return one page of older messages using a cursor.

        Accepts before_id (MySQL id) or before_key (Redis idempotency key). A key that is not
        yet archived returns 409 so the client can retry; MySQL errors return 503.
        """
    persistent = services()["persistent"]
    before_id = request.args.get("before_id", type=int)
    before_key = (request.args.get("before_key") or "").strip()
    page_size = request.args.get(
        "limit", current_app.config["HISTORY_PAGE_SIZE"], type=int
    )
    page_size = max(1, min(page_size or 20, 100))

    try:
        if before_key and not before_id:
            # Hot messages come from Redis with only an idempotency key; resolve it to a MySQL primary key before paging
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
    """Accept one message: write through the realtime service and return 201.

        The response is sent before MySQL persistence, which happens asynchronously. Spam
        returns 429 with the remaining seconds, validation 400, Redis errors 503.
        """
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
    """Return the current online nicknames and count."""
    try:
        users = services()["realtime"].online_users()
    except Exception:
        logger.exception("读取在线用户失败")
        return jsonify({"error": "实时服务暂不可用"}), 503
    return jsonify({"users": users, "count": len(users)})


@chat_bp.route("/api/heartbeat", methods=["POST"])
@login_required
def heartbeat():
    """Refresh the caller's presence timestamp; failures return 503."""
    try:
        services()["realtime"].heartbeat(g.nickname)
    except Exception:
        logger.exception("心跳失败")
        return jsonify({"error": "实时服务暂不可用"}), 503
    return jsonify({"ok": True})