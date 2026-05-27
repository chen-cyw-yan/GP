"""
通达信逐笔实时订阅：后台线程拉取增量，经 SocketIO 广播。
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable

from .order_flow_engine import (
    OrderFlowEngine,
    make_tick_uid,
    trade_item_to_tick,
)

logger = logging.getLogger(__name__)

SLEEP_SECONDS = 1
POLL_COUNT = 200


class RealtimeFeedManager:
    """按股票代码管理订阅与后台轮询线程。"""

    def __init__(self, emit_callback: Callable[[str, dict], None]):
        self._emit = emit_callback
        self._lock = threading.Lock()
        self._sessions: dict[str, _FeedSession] = {}

    def subscribe(
        self,
        stock_code: str,
        big_threshold: int,
        sid: str,
    ) -> dict:
        code = stock_code.strip()
        if not code:
            raise ValueError("股票代码不能为空")

        with self._lock:
            session = self._sessions.get(code)
            if session is None:
                session = _FeedSession(code, big_threshold, self._emit)
                self._sessions[code] = session
            else:
                session.set_big_threshold(big_threshold)
            session.add_client(sid)
            snapshot = session.get_snapshot()

        return snapshot

    def unsubscribe(self, stock_code: str, sid: str) -> None:
        code = stock_code.strip()
        with self._lock:
            session = self._sessions.get(code)
            if not session:
                return
            session.remove_client(sid)
            if session.client_count == 0:
                session.stop()
                del self._sessions[code]

    def unsubscribe_sid(self, sid: str) -> None:
        """客户端断开时，从所有订阅中移除。"""
        with self._lock:
            to_stop = []
            for code, session in list(self._sessions.items()):
                session.remove_client(sid)
                if session.client_count == 0:
                    to_stop.append(code)
            for code in to_stop:
                self._sessions[code].stop()
                del self._sessions[code]


class _FeedSession:
    def __init__(
        self,
        stock_code: str,
        big_threshold: int,
        emit_callback: Callable[[str, dict], None],
    ):
        self.stock_code = stock_code
        self._emit = emit_callback
        self._clients: set[str] = set()
        self._engine = OrderFlowEngine(stock_code, big_threshold)
        self._seen: set = set()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._clients_lock = threading.Lock()
        self._initialized = False

    @property
    def client_count(self) -> int:
        with self._clients_lock:
            return len(self._clients)

    def add_client(self, sid: str) -> None:
        with self._clients_lock:
            self._clients.add(sid)
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name=f"orderflow-{self.stock_code}",
                daemon=True,
            )
            self._thread.start()

    def remove_client(self, sid: str) -> None:
        with self._clients_lock:
            self._clients.discard(sid)

    def set_big_threshold(self, threshold: int) -> None:
        self._engine.big_order_threshold = max(1, int(threshold))

    def get_snapshot(self) -> dict:
        snap = self._engine.build_snapshot()
        snap["initialized"] = self._initialized
        return snap

    def stop(self) -> None:
        self._stop.set()

    def _broadcast(self, payload: dict) -> None:
        self._emit(self.stock_code, payload)

    def _init_full_trades(self, client) -> None:
        logger.info("订单流 %s：初始化全量逐笔…", self.stock_code)
        page = client.get_trades_all(self.stock_code)
        items = list(page.items or [])
        new_count = 0
        for item in items:
            tick = trade_item_to_tick(item)
            uid = make_tick_uid(
                tick["time"],
                tick["price"],
                int(tick["volume"]),
                tick["side"],
                tick["order_count"],
            )
            if uid in self._seen:
                continue
            self._seen.add(uid)
            self._engine.add_tick(tick)
            new_count += 1
        self._initialized = True
        logger.info(
            "订单流 %s：全量 %d 条，新增 %d",
            self.stock_code,
            len(items),
            new_count,
        )
        self._broadcast(
            {
                "type": "init",
                "data": self.get_snapshot(),
            }
        )

    def _poll_incremental(self, client) -> int:
        page = client.get_trades(
            self.stock_code,
            start=0,
            count=POLL_COUNT,
        )
        items = list(page.items or [])
        items.reverse()
        new_count = 0
        for item in items:
            tick = trade_item_to_tick(item)
            uid = make_tick_uid(
                tick["time"],
                tick["price"],
                int(tick["volume"]),
                tick["side"],
                tick["order_count"],
            )
            if uid in self._seen:
                continue
            self._seen.add(uid)
            self._engine.add_tick(tick)
            new_count += 1
        return new_count

    def _run_loop(self) -> None:
        try:
            from eltdx import TdxClient
        except ImportError:
            self._broadcast(
                {
                    "type": "error",
                    "error": "未安装 eltdx，无法连接通达信分笔服务",
                }
            )
            return

        try:
            with TdxClient() as client:
                if not self._initialized:
                    self._init_full_trades(client)

                while not self._stop.is_set():
                    if self.client_count == 0:
                        break
                    try:
                        new_count = self._poll_incremental(client)
                        if new_count > 0:
                            self._broadcast(
                                {
                                    "type": "update",
                                    "data": self.get_snapshot(),
                                    "new_ticks": new_count,
                                }
                            )
                    except Exception as exc:
                        logger.warning(
                            "订单流 %s 轮询异常: %s",
                            self.stock_code,
                            exc,
                        )
                        self._broadcast(
                            {
                                "type": "error",
                                "error": str(exc),
                            }
                        )
                    self._stop.wait(SLEEP_SECONDS)
        except Exception as exc:
            logger.exception("订单流 %s 线程退出: %s", self.stock_code, exc)
            self._broadcast({"type": "error", "error": str(exc)})
