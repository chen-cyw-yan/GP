"""ICT 结构分析页面与 API。"""

from flask import Blueprint, current_app, jsonify, render_template, request

from .services.ict_analysis import DEFAULT_BARS, build_ict_payload
from .services.strategy_data import (
    get_strategy_frame,
    list_buy_signals_recent,
    list_recent_spike_multi,
    list_stock_analysis_startup,
    strategy_search_stocks,
)

ict_bp = Blueprint("ict", __name__)


@ict_bp.route("/ict")
def ict_dashboard():
    return render_template(
        "ict_dashboard.html",
        title="ICT 结构分析 · 股票分析系统",
    )


def _parse_page_args():
    page = request.args.get("page", default=1, type=int)
    page_size = request.args.get("page_size", default=10, type=int)
    page = max(1, page)
    page_size = max(1, min(page_size, 100))
    return page, page_size


@ict_bp.route("/api/ict/stock-pool")
def api_stock_pool():
    """
    侧栏股票池列表。
    pool: pullup | recent_spike | startup
    """
    pool = request.args.get("pool", default="pullup", type=str).strip()
    q = request.args.get("q", default="", type=str).strip()
    page, page_size = _parse_page_args()

    try:
        df = get_strategy_frame(current_app.config["DATABASE_URI"])
    except RuntimeError as e:
        return jsonify({"ok": False, "error": str(e)}), 503

    if pool == "search" or q:
        items, total = strategy_search_stocks(df, q, page=page, page_size=page_size)
    elif pool == "recent_spike":
        recent_days = request.args.get("recent_days", default=7, type=int)
        min_spikes = request.args.get("min_spikes", default=2, type=int)
        items, total = list_recent_spike_multi(
            df,
            recent_trading_days=max(1, min(recent_days, 250)),
            min_spike_count=max(2, min(min_spikes, 50)),
            page=page,
            page_size=page_size,
        )
    elif pool == "startup":
        items, total = list_stock_analysis_startup(
            current_app.config["DATABASE_URI"],
            page=page,
            page_size=page_size,
            strategy_df=df,
        )
    else:
        turnover_min = request.args.get("turnover_min", default=0.0, type=float)
        recent_days = request.args.get("recent_days", default=120, type=int)
        items, total = list_buy_signals_recent(
            df,
            turnover_min=turnover_min,
            recent_trading_days=recent_days,
            query=q or None,
            page=page,
            page_size=page_size,
        )

    return jsonify(
        {
            "ok": True,
            "items": items,
            "page": page,
            "page_size": page_size,
            "total": total,
            "pool": pool,
        }
    )


@ict_bp.route("/api/ict/<path:code>")
def api_ict(code):
    """获取指定股票的 ICT 分析 Plotly 图表 JSON。"""
    bars = request.args.get("bars", default=DEFAULT_BARS, type=int)
    bars = max(30, min(bars, 600))

    try:
        df = get_strategy_frame(current_app.config["DATABASE_URI"])
    except RuntimeError as e:
        return jsonify({"ok": False, "error": str(e)}), 503

    try:
        payload = build_ict_payload(df, code.strip(), bars=bars)
    except Exception as e:
        current_app.logger.exception("ICT 分析失败: %s", code)
        return jsonify({"ok": False, "error": f"ICT 分析失败: {e}"}), 500

    if payload.get("error"):
        return jsonify({"ok": False, "error": payload["error"]}), 404

    return jsonify({"ok": True, "data": payload})
