"""买卖足迹图（Bid/Ask Volume Profile）页面与 API。"""
from datetime import datetime

from flask import Blueprint, current_app, jsonify, render_template, request

from .services.footprint_data import build_footprint_payload
from .services.strategy_data import get_strategy_frame, strategy_search_stocks

footprint_bp = Blueprint("footprint", __name__)


@footprint_bp.route("/footprint")
def footprint_dashboard():
    return render_template(
        "footprint_dashboard.html",
        title="买卖足迹 · Bid/Ask Volume Profile",
    )


def _parse_page_args():
    page = request.args.get("page", default=1, type=int)
    page_size = request.args.get("page_size", default=10, type=int)
    page = max(1, page)
    page_size = max(1, min(page_size, 100))
    return page, page_size


@footprint_bp.route("/api/footprint/<path:code>")
def api_footprint(code):
    """
    获取指定股票的买卖足迹 JSON。
    查询参数：days（默认30）、end_date（YYYY-MM-DD，可选）
    """
    trading_days = request.args.get("days", default=30, type=int)
    trading_days = max(1, min(trading_days, 120))
    end_raw = request.args.get("end_date", default="", type=str).strip()
    end_dt = None
    if end_raw:
        try:
            end_dt = datetime.strptime(end_raw, "%Y-%m-%d")
        except ValueError:
            return jsonify({"ok": False, "error": "end_date 格式应为 YYYY-MM-DD"}), 400

    stock_code = code.strip()
    stock_name = request.args.get("name", default="", type=str).strip() or None

    if not stock_name:
        try:
            df = get_strategy_frame(current_app.config["DATABASE_URI"])
            row = df[df["code"] == stock_code]
            if not row.empty:
                stock_name = str(row.iloc[-1].get("name") or stock_code)
        except Exception:
            stock_name = stock_code

    try:
        payload = build_footprint_payload(
            stock_code,
            trading_days=trading_days,
            end_date=end_dt,
            stock_name=stock_name,
        )
    except RuntimeError as e:
        return jsonify({"ok": False, "error": str(e)}), 503
    except Exception as e:
        current_app.logger.exception("footprint 数据获取失败: %s", stock_code)
        return jsonify({"ok": False, "error": f"数据获取失败: {e}"}), 500

    return jsonify({"ok": True, "data": payload})


@footprint_bp.route("/api/footprint/stock-pool")
def api_stock_pool():
    """
    侧栏股票池列表（复用策略检索/信号数据）。
    pool: pullup | recent_spike | startup | all
    """
    from .services.strategy_data import (
        list_buy_signals_recent,
        list_recent_spike_multi,
        list_stock_analysis_startup,
    )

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
