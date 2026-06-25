# -*- coding: utf-8 -*-

import pandas as pd
import numpy as np
import time
from sqlalchemy import create_engine
import akshare as ak

# ==========================
# MySQL配置
# ==========================
MYSQL_URL = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"
engine = create_engine(MYSQL_URL)


# ==========================
# 工具函数
# ==========================
def barslastcount(cond):
    cnt = 0
    result = []
    for x in cond:
        if bool(x):
            cnt += 1
        else:
            cnt = 0
        result.append(cnt)
    return pd.Series(result, index=cond.index)


def barslast(cond):
    last_true = -1
    result = []
    for i, v in enumerate(cond):
        if bool(v):
            last_true = i
            result.append(0)
        else:
            if last_true == -1:
                result.append(np.nan)
            else:
                result.append(i - last_true)
    return pd.Series(result, index=cond.index)


# ==========================
# 实时行情
# ==========================
_HIST_COLS = ["code", "date", "open", "high", "low", "close", "volume", "amount"]
_OHLCV_COLS = ["open", "high", "low", "close", "volume", "amount"]

_SPOT_COLUMN_MAP = {
    "代码": "code",
    "名称": "name",
    "最新价": "close",
    "今开": "open",
    "最高": "high",
    "最低": "low",
    "成交量": "volume",
    "成交额": "amount",
}


def _coerce_ohlcv(df: pd.DataFrame) -> pd.DataFrame:
    """OHLCV 强制数值化，避免 concat 后整列变 object 导致 rolling 报错。"""
    out = df.copy()
    for col in _OHLCV_COLS:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    if "date" in out.columns:
        out["date"] = pd.to_datetime(out["date"])
    return out.dropna(subset=["close"])


def _normalize_code(code: str) -> str:
    """将 600000 / sh600000 等格式统一为 sh/sz 前缀，便于匹配 MySQL。"""
    code = str(code).strip()
    lower = code.lower()
    if lower.startswith(("sh", "sz")):
        return lower
    if code.startswith(("6", "5", "9")):
        return f"sh{code}"
    return f"sz{code}"


def _is_excluded_stock(code: str, name: str) -> bool:
    """过滤北交所、科创板及 ST。"""
    c = str(code).strip().lower()
    plain = c[2:] if c.startswith(("sh", "sz", "bj")) else c
    if c.startswith("bj") or plain.startswith(("688", "689")):
        return True
    if "ST" in str(name).upper():
        return True
    return False


def _normalize_spot_df(df: pd.DataFrame, source: str) -> pd.DataFrame:
    """统一东财 / 新浪实时行情为标准列。"""
    df = df.copy()
    df["代码"] = df["代码"].astype(str)
    df["名称"] = df["名称"].astype(str)

    mask = [
        not _is_excluded_stock(code, name)
        for code, name in zip(df["代码"], df["名称"])
    ]
    df = df.loc[mask]

    missing = [c for c in _SPOT_COLUMN_MAP if c not in df.columns]
    if missing:
        raise ValueError(f"{source} 行情缺少列: {missing}")

    df = df.rename(columns=_SPOT_COLUMN_MAP)
    df["code"] = df["code"].map(_normalize_code)

    # 行情接口常返回字符串，必须先转数值
    for cn, en in _SPOT_COLUMN_MAP.items():
        if en in _OHLCV_COLS and en in df.columns:
            df[en] = pd.to_numeric(df[en], errors="coerce")
    df = df.dropna(subset=["close"])

    df["date"] = pd.Timestamp.now().normalize()

    # 新浪接口附带时间戳，保留供展示
    if "时间戳" in df.columns:
        df["spot_time"] = df["时间戳"].astype(str)
    else:
        df["spot_time"] = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")

    return df.reset_index(drop=True)


def get_today_data() -> pd.DataFrame:
    """获取 A 股实时行情；东财失败时回退新浪 stock_zh_a_spot。"""
    try:
        raw = ak.stock_zh_a_spot_em()
        df = _normalize_spot_df(raw, source="em")
        print("行情来源: 东财 stock_zh_a_spot_em")
        return df
    except Exception as e:
        print(f"stock_zh_a_spot_em 获取失败: {e}，改用 stock_zh_a_spot")
        try:
            raw = ak.stock_zh_a_spot()
            df = _normalize_spot_df(raw, source="sina")
            print("行情来源: 新浪 stock_zh_a_spot")
            return df
        except Exception as e2:
            print(f"stock_zh_a_spot 也获取失败: {e2}，60秒后重试")
            time.sleep(60)
            return pd.DataFrame(
                columns=[
                    "code", "name", "close", "open", "high", "low",
                    "volume", "amount", "date", "spot_time",
                ]
            )


# ==========================
# MySQL历史数据
# ==========================
def get_history(code):
    sql = f"""
    SELECT code, date, open, high, low, close, volume, amount
    FROM stock
    WHERE code = '{code}'
    ORDER BY date DESC
    LIMIT 80
    """

    df = pd.read_sql(sql, engine)
    df = df.sort_values("date")
    return _coerce_ohlcv(df)


def _today_bar_from_row(code: str, today_row) -> dict:
    """从行情行提取标准 K 线字段（仅 OHLCV，避免多余列污染 concat）。"""
    bar = {"code": code, "date": pd.to_datetime(today_row["date"]).normalize()}
    for col in _OHLCV_COLS:
        bar[col] = float(today_row[col])
    return bar


def build_df(code, today_row):
    hist = get_history(code)
    today = pd.DataFrame([_today_bar_from_row(code, today_row)])

    if hist.empty:
        return today

    hist = hist[_HIST_COLS].copy()
    today_date = today["date"].iloc[0].normalize()
    last_hist_date = hist["date"].iloc[-1].normalize()

    # 库中已有当日 K 线时，用实时行情覆盖最后一根，避免重复日期
    if last_hist_date >= today_date:
        hist = hist.iloc[:-1]

    df = pd.concat([hist, today], ignore_index=True)
    return _coerce_ohlcv(df)


# ==========================
# 策略核心（原封不动）
# ==========================
def calc_signal(df):

    df = _coerce_ohlcv(df.sort_values("date").copy())

    df["趋势擒龙"] = False

    if len(df) < 20:
        return df

    df["MA5"] = df["close"].rolling(5).mean()
    df["MA10"] = df["close"].rolling(10).mean()
    df["MA13"] = df["close"].rolling(13).mean()

    df["A1"] = df["close"] > df["close"].shift(4)

    df["A1_CNT"] = barslastcount(df["A1"])

    df["A2"] = df["A1_CNT"] == 9

    df["A3"] = barslast(df["A2"])

    signal = []

    for i in range(len(df)):

        if i < 15:
            signal.append(False)
            continue

        a3 = df.iloc[i]["A3"]

        if pd.isna(a3):
            signal.append(False)
            continue

        a3 = int(a3)

        c = df.iloc[i]["close"]
        h = df.iloc[i]["high"]
        ma10 = df.iloc[i]["MA10"]

        xgy = False

        try:

            if (
                1 <= a3 <= 3
                and c > ma10
                and h > df.iloc[i - a3]["high"]
                and df.iloc[i - a3]["close"] < df.iloc[i - a3]["open"]
            ):
                xgy = True

            elif (
                2 <= a3 <= 4
                and c > ma10
                and h > df.iloc[i - a3]["high"]
                and df.iloc[i - a3 + 1]["close"] < df.iloc[i - a3 + 1]["open"]
            ):
                xgy = True

            elif (
                3 <= a3 <= 4
                and c > ma10
                and h > df.iloc[i - a3]["high"]
                and df.iloc[i - a3 + 2]["close"] < df.iloc[i - a3 + 2]["open"]
            ):
                xgy = True

            elif (
                a3 == 5
                and h >= df["high"].iloc[i - 4:i + 1].max()
                and c > ma10
            ):
                xgy = True

            if xgy and c >= df.iloc[i - 1]["close"]:
                signal.append(True)
            else:
                signal.append(False)

        except Exception:
            signal.append(False)

    df["趋势擒龙"] = signal

    return df


# ==========================
# 主程序（实时扫描）
# ==========================
def run():

    while True:

        print("\n正在获取实时数据...")

        today_df = get_today_data()
        scan_time = pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")

        if today_df.empty:
            print(f"行情为空，跳过本轮（{scan_time}）")
            time.sleep(60)
            continue

        result = []
        err_stats = {"empty_hist": 0, "short": 0, "bad_price": 0, "other": 0}

        for _, row in today_df.iterrows():

            code = row["code"]

            try:
                df = build_df(code, row)
                if df.empty:
                    err_stats["empty_hist"] += 1
                    continue
                if len(df) < 20:
                    err_stats["short"] += 1
                    continue

                df = calc_signal(df)
                last = df.iloc[-1]

                if bool(last["趋势擒龙"]):

                    trigger_time = row.get("spot_time", scan_time)
                    if pd.isna(trigger_time) or not str(trigger_time).strip():
                        trigger_time = scan_time

                    result.append({
                        "code": code,
                        "name": row["name"],
                        "close": row["close"],
                        "amount": row["amount"],
                        "A3": last["A3"],
                        "trigger_time": str(trigger_time),
                    })

            except (ValueError, TypeError):
                err_stats["bad_price"] += 1
            except Exception as e:
                err_stats["other"] += 1
                if err_stats["other"] <= 3:
                    print(f"[异常] {code}: {e}")

        res = pd.DataFrame(result)

        if len(res) == 0:
            print(
                f"暂无信号（扫描时间: {scan_time}，"
                f"扫描 {len(today_df)} 只，"
                f"无历史 {err_stats['empty_hist']}，"
                f"K线不足 {err_stats['short']}，"
                f"价格异常 {err_stats['bad_price']}，"
                f"其它异常 {err_stats['other']}）"
            )
        else:
            print(f"\n===== 信号列表 ===== 扫描时间: {scan_time}")
            cols = ["trigger_time", "code", "name", "close", "amount", "A3"]
            print(res.sort_values("amount", ascending=False)[cols])

        print("等待60秒...\n")
        time.sleep(60)


# ==========================
# 启动
# ==========================
if __name__ == "__main__":
    run()