"""实时订单流：1 分钟 K 线 + Footprint + Delta / CumDelta（WebSocket）。"""
from flask import Blueprint, render_template, request
from flask_socketio import emit, join_room, leave_room

from .extensions import socketio
from .services.realtime_feed import RealtimeFeedManager

orderflow_bp = Blueprint("orderflow", __name__)

ROOM_PREFIX = "orderflow:"


def _room(code: str) -> str:
    return ROOM_PREFIX + code.strip()


def _emit_to_room(stock_code: str, payload: dict) -> None:
    socketio.emit("orderflow_msg", payload, room=_room(stock_code))


feed_manager = RealtimeFeedManager(_emit_to_room)


@orderflow_bp.route("/orderflow")
def orderflow_live():
    return render_template(
        "orderflow_live.html",
        title="实时订单流 · 1分钟 Footprint",
    )


@socketio.on("connect")
def on_connect():
    emit("orderflow_msg", {"type": "connected", "message": "WebSocket 已连接"})


@socketio.on("disconnect")
def on_disconnect():
    feed_manager.unsubscribe_sid(request.sid)


@socketio.on("subscribe")
def on_subscribe(data):
    """
    订阅实时订单流。
    data: { code: "sh603203", big_threshold: 100 }
    """
    if not isinstance(data, dict):
        emit("orderflow_msg", {"type": "error", "error": "无效订阅参数"})
        return

    code = str(data.get("code") or "").strip()
    threshold = data.get("big_threshold", 100)
    try:
        threshold = int(threshold)
    except (TypeError, ValueError):
        threshold = 100

    if not code:
        emit("orderflow_msg", {"type": "error", "error": "请输入股票代码"})
        return

    prev = getattr(request, "_orderflow_code", None)
    if prev and prev != code:
        leave_room(_room(prev))
        feed_manager.unsubscribe(prev, request.sid)

    join_room(_room(code))
    request._orderflow_code = code  # type: ignore[attr-defined]

    try:
        snapshot = feed_manager.subscribe(code, threshold, request.sid)
        emit(
            "orderflow_msg",
            {
                "type": "subscribed",
                "data": snapshot,
            },
        )
    except ValueError as e:
        emit("orderflow_msg", {"type": "error", "error": str(e)})
    except Exception as e:
        emit("orderflow_msg", {"type": "error", "error": f"订阅失败: {e}"})


@socketio.on("unsubscribe")
def on_unsubscribe(data):
    if not isinstance(data, dict):
        return
    code = str(data.get("code") or getattr(request, "_orderflow_code", "") or "").strip()
    if not code:
        return
    leave_room(_room(code))
    feed_manager.unsubscribe(code, request.sid)
    if getattr(request, "_orderflow_code", None) == code:
        request._orderflow_code = None  # type: ignore[attr-defined]
    emit("orderflow_msg", {"type": "unsubscribed", "stock": code})
