"""通达信集合竞价数据采集与强度评分。"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional
import time
import numpy as np
import pandas as pd
import pymysql
import tqdm
from eltdx import TdxClient
from sklearn.linear_model import LinearRegression
from sklearn.preprocessing import MinMaxScaler
from sqlalchemy import create_engine

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------
start_time = time.time()
# 集合竞价撮合阶段起始时间（09:20 起）
AUCTION_MATCH_START = (9, 20)
# 集合竞价数据截止时间（09:30 前）
AUCTION_CUTOFF = (9, 30)
# 竞价数据多线程拉取并发数（每线程独立 TdxClient 连接）
AUCTION_FETCH_WORKERS = 10

# result 表头中英文对照
RESULT_COLUMNS_CN = {
    "code": "股票代码",
    "name": "股票名称",
    "first_price": "竞价首价",
    "last_price": "竞价末价",
    "auction_intraday_rate": "竞价日内涨幅",
    "price_slope": "价格斜率",
    "match_slope": "撮合量斜率",
    "auction_volume_lots": "竞价成交量(手)",
    "auction_volume_shares": "竞价成交量(股)",
    "buy_unmatched": "买未匹配量",
    "sell_unmatched": "卖未匹配量",
    "bid_ask_ratio": "买卖未匹配比",
    "stability": "撤单稳定性",
    "auction_score": "竞价综合分",
    "prev_close": "昨收",
    "outstanding_share": "流通股本(万股)",
    "auction_change_rate": "竞价涨幅",
    "auction_vol_of_share": "成交量占股本(%)",
    "auction_turnover": "竞价换手率(%)",
    "concept_block_resonance": "概念板块共振分",
    "concept_top3": "概念板块Top3",
}

# 选股过滤阈值
FILTER_TURNOVER_MIN = 0.05
FILTER_TURNOVER_MAX = 0.3
FILTER_CHANGE_RATE_MIN = 0.5   # %
FILTER_CHANGE_RATE_MAX = 3.2   # %
FILTER_RESONANCE_MIN = 0.68    # 概念板块共振分下限

# 综合评分权重（标准化后）
SCORE_WEIGHTS = {
    "price_slope": 0.30,
    "bid_ask_ratio": 0.25,
    "auction_turnover": 0.20,
    "stability": 0.15,
    "auction_change_rate": 0.10,
}

FACTOR_COLS = list(SCORE_WEIGHTS.keys())
CLIP_COLS = [
    "bid_ask_ratio",
    "match_slope",
    "price_slope",
    "auction_turnover",
    "auction_change_rate",
]


def _normalize_auction_time(series: pd.Series) -> pd.Series:
    """统一为无时区的 datetime，避免与 Timestamp 比较报错。"""
    t = pd.to_datetime(series)
    if getattr(t.dt, "tz", None) is not None:
        t = t.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
    return t


def _auction_cutoff(auction_day: pd.Timestamp, hour: int, minute: int) -> pd.Timestamp:
    """返回指定交易日某时刻的时间戳。"""
    return auction_day + pd.Timedelta(hours=hour, minutes=minute)


def fetch_stock_context(engine, before_date: str) -> pd.DataFrame:
    """
    读取股票上下文：上一交易日行情 + 最近一条非零流通股本（万股）。

    参数:
        engine: SQLAlchemy 引擎
        before_date: 基准日期（不含），通常为当日交易日 YYYY-MM-DD

    返回:
        以 code 为索引的 DataFrame，含 prev_close、outstanding_share 等字段
    """
    sql_prev = """
    SELECT s.code, s.date AS prev_date, s.close AS prev_close,
           s.open AS prev_open, s.high AS prev_high, s.low AS prev_low,
           s.volume AS prev_volume, s.turnover AS prev_turnover, s.name AS prev_name
    FROM gp.stock s
    INNER JOIN (
        SELECT code, MAX(date) AS max_d
        FROM gp.stock
        WHERE date < %(before_date)s
        GROUP BY code
    ) t ON s.code = t.code AND s.date = t.max_d
    """
    sql_share = """
    SELECT s.code, s.outstanding_share, s.date AS share_date
    FROM gp.stock s
    INNER JOIN (
        SELECT code, MAX(date) AS max_d
        FROM gp.stock
        WHERE outstanding_share IS NOT NULL
          AND outstanding_share != 0
        GROUP BY code
    ) t ON s.code = t.code AND s.date = t.max_d
    """
    prev_df = pd.read_sql(sql_prev, con=engine, params={"before_date": before_date})
    share_df = pd.read_sql(sql_share, con=engine)
    ctx = prev_df.merge(share_df, on="code", how="left")
    return ctx.set_index("code")


def fetch_prev_block_date(engine, before_date: str) -> Optional[str]:
    """获取 before_date 之前最近一个板块行情交易日。"""
    sql = """
    SELECT MAX(create_date) AS block_date
    FROM gp.tdx_block_daily
    WHERE create_date < %(before_date)s
    """
    df = pd.read_sql(sql, con=engine, params={"before_date": before_date})
    if df.empty or pd.isna(df["block_date"].iloc[0]):
        return None
    return pd.to_datetime(df["block_date"].iloc[0]).strftime("%Y-%m-%d")


def calc_resonance_score(scores: np.ndarray, market_factor: float) -> float:
    """计算单只股票的概念板块共振分（与 block_analysis 口径一致）。"""
    if len(scores) == 0:
        return 0.0

    scores = np.array(scores)
    strength = np.mean(scores)
    consistency = 1.0 / (1.0 + np.std(scores))
    power = np.mean(np.square(scores))

    base_score = 0.4 * strength + 0.3 * consistency + 0.3 * power
    return base_score * (1.0 + market_factor)


def process_market_factors(df_detail: pd.DataFrame) -> tuple[pd.DataFrame, float]:
    """计算板块市场环境因子并归一化 strength。"""
    df_detail = df_detail.copy()
    mean_val = df_detail["strength"].mean()
    std_val = df_detail["strength"].std()

    if std_val == 0 or np.isnan(std_val):
        df_detail["zscore"] = 0.0
    else:
        df_detail["zscore"] = (df_detail["strength"] - mean_val) / std_val

    df_detail["norm_score"] = 1.0 / (1.0 + np.exp(-df_detail["zscore"]))
    market_mean = df_detail["norm_score"].mean()
    market_factor = (market_mean - 0.5) * 2.0
    return df_detail, market_factor


def calculate_concept_resonance(
    stock_codes: List[str],
    df_relx: pd.DataFrame,
    df_detail: pd.DataFrame,
    market_factor: float,
) -> pd.DataFrame:
    """批量计算股票概念板块共振分。"""
    df_codes = pd.DataFrame({"code": stock_codes})
    df_codes["code_clean"] = df_codes["code"].astype(str).str[2:]

    df_concept_relx = df_relx[df_relx["block_type"] == "概念板块"]
    df_merge = pd.merge(
        df_codes,
        df_concept_relx[["stock_code", "block_code"]],
        left_on="code_clean",
        right_on="stock_code",
        how="left",
    )
    df_merge = pd.merge(
        df_merge,
        df_detail[["code", "norm_score"]].rename(columns={"code": "block_code_detail"}),
        left_on="block_code",
        right_on="block_code_detail",
        how="left",
    )

    def group_calc(scores: pd.Series) -> float:
        return round(calc_resonance_score(scores.dropna().values, market_factor), 2)

    df_scores = (
        df_merge.groupby("code", group_keys=False)["norm_score"]
        .apply(group_calc)
        .reset_index(name="concept_block_resonance")
    )
    return df_scores


def extract_concept_top3(
    stock_codes: List[str],
    df_relx: pd.DataFrame,
    df_detail: pd.DataFrame,
    top_n: int = 3,
) -> pd.DataFrame:
    """提取各股概念板块 TopN（按上一交易日 strength 降序）。"""
    if not stock_codes:
        return pd.DataFrame(columns=["code", "concept_top3"])

    df_codes = pd.DataFrame({"code": stock_codes})
    df_codes["code_clean"] = df_codes["code"].astype(str).str[2:]

    df_concept = df_relx[df_relx["block_type"] == "概念板块"]
    df_full = pd.merge(
        df_codes,
        df_concept[["stock_code", "block_code"]],
        left_on="code_clean",
        right_on="stock_code",
        how="left",
    )
    # 板块详情表的 code 与股票 code 不同，避免 merge 后列名冲突
    df_block = df_detail[["code", "strength", "name"]].rename(
        columns={"code": "block_code_detail"}
    )
    df_full = pd.merge(
        df_full,
        df_block,
        left_on="block_code",
        right_on="block_code_detail",
        how="left",
    )

    df_sorted = df_full.sort_values(["code", "strength"], ascending=[True, False])
    df_sorted["rank"] = df_sorted.groupby("code").cumcount() + 1
    df_top = df_sorted.loc[df_sorted["rank"] <= top_n].copy()
    df_top = df_top.dropna(subset=["name", "strength"])

    if df_top.empty:
        return pd.DataFrame({"code": stock_codes, "concept_top3": ""})

    df_top["item"] = df_top.apply(
        lambda x: f"{x['name']}({x['strength']:.2f})", axis=1
    )
    result = (
        df_top.groupby("code")["item"]
        .apply(lambda x: "，".join(x))
        .reset_index(name="concept_top3")
    )

    missing = set(stock_codes) - set(result["code"])
    if missing:
        fill_df = pd.DataFrame({"code": list(missing), "concept_top3": ""})
        result = pd.concat([result, fill_df], ignore_index=True)

    return result


def _empty_concept_block_info(stock_codes: List[str]) -> pd.DataFrame:
    """无板块数据时的默认返回值。"""
    return pd.DataFrame({
        "code": stock_codes,
        "concept_block_resonance": 0.0,
        "concept_top3": "",
    })


def fetch_concept_block_resonance(
    engine,
    stock_codes: List[str],
    before_date: str,
) -> pd.DataFrame:
    """
    读取上一交易日板块数据，计算各股概念板块共振分。

    参数:
        engine: SQLAlchemy 引擎
        stock_codes: 股票代码列表（含 SH/SZ 前缀）
        before_date: 基准日期（不含），通常为当日交易日

    返回:
        含 code、concept_block_resonance、concept_top3 的 DataFrame
    """
    if not stock_codes:
        return pd.DataFrame(columns=["code", "concept_block_resonance", "concept_top3"])

    block_date = fetch_prev_block_date(engine, before_date)
    if block_date is None:
        print(f"警告: 未找到 {before_date} 之前的板块行情，共振分置 0")
        return _empty_concept_block_info(stock_codes)

    df_relx = pd.read_sql("SELECT * FROM gp.tdx_block_stocks", con=engine)
    if df_relx.empty:
        print("警告: 板块关系表为空，共振分置 0")
        return _empty_concept_block_info(stock_codes)
    df_relx["stock_code"] = df_relx["stock_code"].astype(str)

    sql_detail = """
    SELECT * FROM gp.tdx_block_daily
    WHERE create_date = %(block_date)s
    """
    df_detail = pd.read_sql(sql_detail, con=engine, params={"block_date": block_date})
    if df_detail.empty:
        print(f"警告: 未找到 {block_date} 板块行情，共振分置 0")
        return _empty_concept_block_info(stock_codes)
    df_detail["code"] = df_detail["code"].astype(str)

    df_detail, market_factor = process_market_factors(df_detail)
    print(f"板块共振基准日: {block_date}，市场环境因子: {market_factor:.4f}")

    df_scores = calculate_concept_resonance(
        stock_codes, df_relx, df_detail, market_factor
    )
    df_top3 = extract_concept_top3(stock_codes, df_relx, df_detail)

    df_result = df_scores.merge(df_top3, on="code", how="outer")

    # 补齐未匹配到板块的股票
    missing = set(stock_codes) - set(df_result["code"])
    if missing:
        fill_df = pd.DataFrame({
            "code": list(missing),
            "concept_block_resonance": 0.0,
            "concept_top3": "",
        })
        df_result = pd.concat([df_result, fill_df], ignore_index=True)

    df_result["concept_block_resonance"] = df_result["concept_block_resonance"].fillna(0.0)
    df_result["concept_top3"] = df_result["concept_top3"].fillna("")
    return df_result


def attach_concept_block_resonance(
    result: pd.DataFrame,
    engine,
    before_date: str,
) -> pd.DataFrame:
    """为竞价结果附加上一交易日概念板块共振分及概念板块 Top3。"""
    if result.empty or "股票代码" not in result.columns:
        return result

    stock_codes = result["股票代码"].astype(str).tolist()
    block_df = fetch_concept_block_resonance(engine, stock_codes, before_date)
    block_df = block_df.rename(columns={
        "code": "股票代码",
        "concept_block_resonance": "概念板块共振分",
        "concept_top3": "概念板块Top3",
    })

    result = result.merge(block_df, on="股票代码", how="left")
    result["概念板块共振分"] = result["概念板块共振分"].fillna(0.0)
    result["概念板块Top3"] = result["概念板块Top3"].fillna("")

    # 共振分、Top3 放在竞价综合分之后
    insert_cols = ["概念板块共振分", "概念板块Top3"]
    if "竞价综合分" in result.columns:
        cols = [c for c in result.columns if c not in insert_cols]
        insert_at = cols.index("竞价综合分") + 1
        for i, col in enumerate(insert_cols):
            cols.insert(insert_at + i, col)
        result = result[cols]

    return result


def _apply_resonance_filter(result: pd.DataFrame) -> pd.DataFrame:
    """过滤概念板块共振分低于阈值的股票。"""
    col = "概念板块共振分"
    if result.empty or col not in result.columns:
        return result

    before = len(result)
    result = result.loc[result[col] >= FILTER_RESONANCE_MIN]
    after = len(result)
    if before > after:
        print(f"共振分过滤: 保留 {after}/{before} 只（>= {FILTER_RESONANCE_MIN}）")
    return result


def calc_auc_features(
    df: pd.DataFrame,
    prev_close: Optional[float] = None,
    outstanding_share: Optional[float] = None,
    stock_name: Optional[str] = None,
) -> Optional[Dict]:
    """
    计算单只股票竞价强度特征。

    参数:
        df: 含 code, time, price, match（手）, unmatched, flag
        prev_close: 上一交易日收盘价（元）
        outstanding_share: 流通股本（万股），取库中最后一次非零记录
        stock_name: 股票名称

    返回:
        特征字典；数据不足时返回 None
    """
    df = df.copy()
    df["time"] = _normalize_auction_time(df["time"])
    df = df.sort_values("time").reset_index(drop=True)

    if len(df) < 5:
        return None

    start_time = df["time"].min()
    df["sec"] = (df["time"] - start_time).dt.total_seconds()

    # 09:20 起为集合竞价撮合阶段
    auction_day = df["time"].iloc[0].normalize()
    match_start = _auction_cutoff(auction_day, *AUCTION_MATCH_START)
    df_cj = df.loc[df["time"] >= match_start]
    if len(df_cj) < 5:
        return None

    # 价格趋势斜率（基于撮合阶段）
    x = df_cj["sec"].values.reshape(-1, 1)
    y = df_cj["price"].values
    model = LinearRegression()
    model.fit(x, y)
    price_slope_raw = model.coef_[0]
    price_slope = price_slope_raw * 1000

    # 竞价日内涨幅：竞价首价 → 竞价末价
    first_price = df["price"].iloc[0]
    last_price = df["price"].iloc[-1]
    auction_intraday_rate = (last_price - first_price) / first_price

    # 撮合量趋势
    model_match = LinearRegression()
    model_match.fit(x, df_cj["match"].values)
    match_slope = model_match.coef_[0]

    # 买卖未匹配
    buy_df = df[df["flag"] == 1]
    sell_df = df[df["flag"] == -1]
    buy_unmatched = buy_df["unmatched"].sum()
    sell_unmatched = sell_df["unmatched"].sum()
    bid_ask_ratio = 999 if sell_unmatched == 0 else buy_unmatched / sell_unmatched

    # 撤单稳定性：买单未匹配量突然减少视为撤单
    buy_series = buy_df.groupby("time")["unmatched"].sum().sort_index()
    if len(buy_series) >= 2:
        cancel_count = (buy_series.diff() < 0).sum()
        stability = 1 / (1 + cancel_count)
    else:
        stability = 0

    # 原始综合评分（单股层面，后续 rank 会重新标准化评分）
    auction_score = (
        0.35 * price_slope_raw
        + 0.25 * match_slope / 10000
        + 0.25 * bid_ask_ratio
        + 0.15 * stability
    )

    auction_volume_lots = float(df["match"].iloc[-1])
    auction_volume_shares = auction_volume_lots * 100

    result = {
        "code": df["code"].iloc[0],
        "name": stock_name,
        "first_price": first_price,
        "last_price": last_price,
        "auction_intraday_rate": round(auction_intraday_rate, 4),
        "price_slope": round(price_slope, 6),
        "match_slope": round(match_slope, 2),
        "auction_volume_lots": round(auction_volume_lots, 2),
        "auction_volume_shares": int(auction_volume_shares),
        "buy_unmatched": int(buy_unmatched),
        "sell_unmatched": int(sell_unmatched),
        "bid_ask_ratio": round(bid_ask_ratio, 2),
        "stability": round(stability, 4),
        "auction_score": round(auction_score, 4),
    }

    # 需上一交易日收盘价与流通股本才能计算涨幅/占股本/换手率
    if (
        prev_close is not None
        and prev_close > 0
        and outstanding_share is not None
        and outstanding_share > 0
    ):
        auction_change_rate = last_price / prev_close - 1
        auction_vol_of_share = auction_volume_shares * 100 / outstanding_share
        auction_turnover = auction_volume_lots * 10000 / outstanding_share
        result.update({
            "prev_close": round(float(prev_close), 4),
            "outstanding_share": round(float(outstanding_share), 4),
            "auction_change_rate": round(auction_change_rate, 4),
            "auction_vol_of_share": round(auction_vol_of_share, 6),
            "auction_turnover": round(auction_turnover, 4),
        })
    else:
        result.update({
            "prev_close": None,
            "outstanding_share": None,
            "auction_change_rate": None,
            "auction_vol_of_share": None,
            "auction_turnover": None,
        })

    return result


def _apply_stock_filters(result_df: pd.DataFrame) -> pd.DataFrame:
    """应用选股过滤条件。"""
    result_df = result_df.loc[result_df["price_slope"] > 0]
    change_pct = result_df["auction_change_rate"] * 100
    return result_df.loc[
        (result_df["auction_turnover"] >= FILTER_TURNOVER_MIN)
        & (result_df["auction_turnover"] <= FILTER_TURNOVER_MAX)
        & (result_df["price_slope"] >= 0)
        & ((change_pct >= FILTER_CHANGE_RATE_MIN) | (change_pct <= FILTER_CHANGE_RATE_MAX))
    ]


def _clip_outliers(result_df: pd.DataFrame) -> pd.DataFrame:
    """对关键因子做 1%/99% 分位截断。"""
    for col in CLIP_COLS:
        if col in result_df.columns:
            low, high = result_df[col].quantile([0.01, 0.99])
            result_df[col] = result_df[col].clip(lower=low, upper=high)
    return result_df


def _compute_rank_score(result_df: pd.DataFrame) -> pd.DataFrame:
    """标准化因子并计算综合评分。"""
    scaler = MinMaxScaler()
    scaled = scaler.fit_transform(result_df[FACTOR_COLS])
    scaled_df = pd.DataFrame(scaled, columns=FACTOR_COLS, index=result_df.index)

    result_df["auction_score"] = sum(
        weight * scaled_df[col] for col, weight in SCORE_WEIGHTS.items()
    )
    return result_df


def rank_auction(
    df: pd.DataFrame,
    stock_context: Optional[pd.DataFrame] = None,
    code_name_map: Optional[dict] = None,
) -> pd.DataFrame:
    """批量计算竞价特征、过滤、评分并排序。"""
    result = []

    for code, g in df.groupby("code"):
        try:
            prev_close = None
            outstanding_share = None
            stock_name = code_name_map.get(code) if code_name_map else None

            if stock_context is not None and code in stock_context.index:
                row = stock_context.loc[code]
                prev_close = row.get("prev_close")
                outstanding_share = row.get("outstanding_share")
                if not stock_name:
                    stock_name = row.get("prev_name")

            features = calc_auc_features(
                g,
                prev_close=prev_close,
                outstanding_share=outstanding_share,
                stock_name=stock_name,
            )
            if features is not None:
                result.append(features)
        except Exception as e:
            print(code, e)

    if not result:
        print("警告: 无有效竞价特征，请检查时间过滤或数据源")
        return pd.DataFrame(columns=list(RESULT_COLUMNS_CN.keys())).rename(
            columns=RESULT_COLUMNS_CN
        )

    result_df = pd.DataFrame(result)
    result_df = _apply_stock_filters(result_df)
    result_df = _clip_outliers(result_df)
    result_df = _compute_rank_score(result_df)

    result_df = result_df.sort_values("auction_score", ascending=False)

    lead_cols = ["code", "name"]
    other_cols = [c for c in result_df.columns if c not in lead_cols]
    return result_df[lead_cols + other_cols].rename(columns=RESULT_COLUMNS_CN)


def get_data(engine, is_all: bool = False) -> pd.DataFrame:
    """
    获取待计算股票列表。

    is_all=False: stock_analysis 中 need_to_analysis=1 的股票
    is_all=True:  gp.stock 表全部股票（每只股票取最新交易日一条）
    """
    if is_all:
        sql = """
        SELECT s.code, s.name, s.date
        FROM gp.stock s
        INNER JOIN (
            SELECT code, MAX(date) AS max_date
            FROM gp.stock
            GROUP BY code
        ) t ON s.code = t.code AND s.date = t.max_date
        """
        df_analy = pd.read_sql(sql, con=engine)
        return df_analy.rename(
            columns={"code": "stock_code", "name": "stock_name", "date": "trade_date"}
        )

    return pd.read_sql(
        "SELECT * FROM gp.stock_analysis WHERE need_to_analysis = 1",
        con=engine,
    )


def _fetch_one_auction(code: str) -> Optional[pd.DataFrame]:
    """单只股票竞价 tick 拉取（线程内独立建连，避免共享 client）。"""
    try:
        with TdxClient() as client:
            auction = client.get_call_auction(code, include_raw=True)
            rows = [
                {
                    "time": i.time,
                    "price": i.price,
                    "match": i.match,
                    "unmatched": i.unmatched,
                    "flag": i.flag,
                }
                for i in auction.items
            ]
            if not rows:
                return None
            stock_df = pd.DataFrame(rows)
            stock_df["code"] = code
            return stock_df
    except Exception as e:
        print(code, e)
        return None


def get_auction_data(
    df: pd.DataFrame,
    max_workers: int = AUCTION_FETCH_WORKERS,
) -> pd.DataFrame:
    """从通达信多线程拉取集合竞价 tick 数据，并截取 09:30 前的记录。"""
    codes = df["stock_code"].drop_duplicates().tolist()
    if not codes:
        return pd.DataFrame()

    dfs_ls = []
    workers = max(1, min(max_workers, len(codes)))

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_fetch_one_auction, code): code for code in codes}
        for fut in tqdm.tqdm(as_completed(futures), total=len(futures), desc="竞价拉取"):
            stock_df = fut.result()
            if stock_df is not None and not stock_df.empty:
                dfs_ls.append(stock_df)

    if not dfs_ls:
        return pd.DataFrame()

    res_df = pd.concat(dfs_ls, ignore_index=True)
    res_df["time"] = pd.to_datetime(res_df["time"])

    auction_day = res_df["time"].iloc[0].normalize()
    cutoff = _auction_cutoff(auction_day, *AUCTION_CUTOFF)
    return res_df.loc[res_df["time"] <= cutoff]


def _format_result(result: pd.DataFrame) -> pd.DataFrame:
    """输出前统一数值精度。"""
    round_cols = {
        "竞价日内涨幅": 4,
        "价格斜率": 6,
        "竞价综合分": 4,
        "竞价涨幅": 4,
        "概念板块共振分": 2,
    }
    for col, digits in round_cols.items():
        if col in result.columns:
            result[col] = result[col].round(digits)
    return result


def main():
    db_url = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"
    engine = create_engine(db_url)

    # True: 计算 gp.stock 全部股票；False: 仅 stock_analysis 待分析股票
    use_all_stocks = True

    df_analy = get_data(engine, is_all=use_all_stocks)
    trade_date = pd.to_datetime(df_analy["trade_date"].max()).strftime("%Y-%m-%d")
    stock_context = fetch_stock_context(engine, before_date=trade_date)

    code_name_map = None
    if "stock_name" in df_analy.columns:
        code_name_map = (
            df_analy.drop_duplicates("stock_code")
            .set_index("stock_code")["stock_name"]
            .to_dict()
        )

    df_auction = get_auction_data(df_analy)
    result = rank_auction(
        df_auction,
        stock_context=stock_context,
        code_name_map=code_name_map,
    )

    if result.empty:
        print("无结果可输出")
        return

    if "价格斜率" in result.columns:
        result = result.loc[result["价格斜率"] > 0]
    result = attach_concept_block_resonance(result, engine, before_date=trade_date)
    result = _apply_resonance_filter(result)
    if result.empty:
        print("无结果可输出（共振分过滤后为空）")
        return

    result = _format_result(result)
    print(result)

    output_path = r"C:\Users\cyw\Desktop\jupyternotebook\git-python\GP\回测\result.csv"
    result.to_csv(output_path, index=False)
    end_time = time.time()
    print(f"运行时间：{end_time - start_time}秒")

if __name__ == "__main__":
    main()
