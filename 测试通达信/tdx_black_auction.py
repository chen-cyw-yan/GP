from typing import Dict, Optional
import re
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
from sklearn.preprocessing import MinMaxScaler
from sklearn.linear_model import LinearRegression
from eltdx import TdxClient
import tqdm


# =========================================
# 板块竞价强度分析
# =========================================

BLOCK_RESULT_COLUMNS = {
    "block_code": "板块代码",
    "block_name": "板块名称",
    "final_score": "板块竞价强度",
    "block_score": "板块加权强度",
    "stock_count": "成分股数量",
    "join_stock_count": "参与竞价股票数",
    "up_count": "上涨家数",
    "up_ratio": "上涨占比",
    "total_amount": "竞价成交额",
    "avg_turnover": "平均竞价换手率",
    "max_stock_score": "龙头股强度",
    "leader_stock": "龙头股",
}

BLOCK_RESULT_COL_ORDER = [
    "block_code",
    "block_name",
    "final_score",
    "stock_count",
    "join_stock_count",
    "up_count",
    "up_ratio",
    "total_amount",
    "avg_turnover",
    "max_stock_score",
    "leader_stock",
]


# =========================================
# 时间统一
# =========================================

def normalize_time(series: pd.Series) -> pd.Series:
    t = pd.to_datetime(series)

    if getattr(t.dt, "tz", None) is not None:
        t = t.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)

    return t


def to_plain_stock_code(code: str) -> Optional[str]:
    """sh600000 / sz000001 → 6 位代码，与 tdx_block_stocks.stock_code 对齐。"""
    s = str(code).strip().lower()
    s = re.sub(r"^(sh|sz|bj)", "", s)
    if len(s) == 6 and s.isdigit():
        return s
    return None


def empty_block_result() -> pd.DataFrame:
    """无板块匹配数据时的空结果表。"""
    return pd.DataFrame(
        columns=[BLOCK_RESULT_COLUMNS[c] for c in BLOCK_RESULT_COL_ORDER]
    )


# =========================================
# 获取股票上下文
# =========================================

def fetch_stock_context(engine, before_date: str):

    sql_prev = """
    SELECT s.code,
           s.name,
           s.close AS prev_close,
           s.outstanding_share
    FROM gp.stock s
    INNER JOIN (
        SELECT code, MAX(date) AS max_d
        FROM gp.stock
        WHERE date < %(before_date)s
        GROUP BY code
    ) t
    ON s.code = t.code
    AND s.date = t.max_d
    """

    df = pd.read_sql(
        sql_prev,
        con=engine,
        params={"before_date": before_date}
    )

    return df.set_index("code")


# =========================================
# 获取全部股票
# =========================================

def get_stock_list(engine):

    sql = """
    SELECT code as stock_code,max(name) as stock_name
            FROM gp.stock
            GROUP BY code
    """

    return pd.read_sql(sql, con=engine)


# =========================================
# 获取竞价数据
# =========================================

def get_auction_data(df_stock):

    dfs = []

    with TdxClient() as client:

        for _, row in tqdm.tqdm(
                df_stock.iterrows(),
                total=len(df_stock)
        ):

            code = row["stock_code"]

            try:

                auction = client.get_call_auction(
                    code,
                    include_raw=True
                )

                rows = []

                for i in auction.items:

                    rows.append({
                        "code": code,
                        "time": i.time,
                        "price": i.price,
                        "match": i.match,
                        "unmatched": i.unmatched,
                        "flag": i.flag
                    })

                if rows:

                    dfs.append(pd.DataFrame(rows))

            except Exception as e:

                print(code, e)

    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)

    df["time"] = normalize_time(df["time"])

    auction_day = df["time"].iloc[0].normalize()

    cutoff = auction_day + pd.Timedelta(
        hours=9,
        minutes=30
    )

    df = df.loc[df["time"] <= cutoff]

    return df


# =========================================
# 单只股票竞价强度
# =========================================

def calc_stock_score(
        df: pd.DataFrame,
        prev_close: float,
        outstanding_share: float
) -> Optional[Dict]:

    if (
        prev_close is None
        or outstanding_share is None
        or prev_close <= 0
        or outstanding_share <= 0
    ):
        return None

    df = df.copy()

    df["time"] = normalize_time(df["time"])

    df = df.sort_values("time")

    if len(df) < 5:
        return None

    start_time = df["time"].min()

    df["sec"] = (
        df["time"] - start_time
    ).dt.total_seconds()

    auction_day = df["time"].iloc[0].normalize()

    cutoff = auction_day + pd.Timedelta(
        hours=9,
        minutes=20
    )

    df_cj = df.loc[df["time"] >= cutoff]

    if len(df_cj) < 5:
        return None

    # =====================================
    # 价格斜率
    # =====================================

    x = df_cj["sec"].values.reshape(-1, 1)

    y = df_cj["price"].values

    model = LinearRegression()

    model.fit(x, y)

    price_slope = model.coef_[0]

    # =====================================
    # 买卖未匹配比
    # =====================================

    buy_unmatched = (
        df[df["flag"] == 1]["unmatched"]
        .sum()
    )

    sell_unmatched = (
        df[df["flag"] == -1]["unmatched"]
        .sum()
    )

    if sell_unmatched == 0:
        bid_ask_ratio = 999
    else:
        bid_ask_ratio = (
            buy_unmatched /
            sell_unmatched
        )

    # =====================================
    # 稳定性
    # =====================================

    buy_series = (
        df[df["flag"] == 1]
        .groupby("time")["unmatched"]
        .sum()
        .sort_index()
    )

    if len(buy_series) >= 2:

        diff = buy_series.diff()

        cancel_count = (
            diff < 0
        ).sum()

        stability = 1 / (1 + cancel_count)

    else:

        stability = 0

    # =====================================
    # 成交量
    # =====================================

    auction_volume_lots = (
        df["match"].iloc[-1]
    )

    auction_volume_shares = (
        auction_volume_lots * 100
    )

    # =====================================
    # 价格
    # =====================================

    last_price = df["price"].iloc[-1]

    auction_change_rate = (
        last_price / prev_close - 1
    )

    # =====================================
    # 换手率
    # =====================================

    auction_turnover = (
        auction_volume_lots * 10000 /
        outstanding_share
    )

    # =====================================
    # 成交额
    # =====================================

    auction_amount = (
        last_price *
        auction_volume_shares
    )

    # =====================================
    # 股票竞价分
    # =====================================

    stock_score = (

        0.35 * price_slope +

        0.30 * bid_ask_ratio +

        0.20 * auction_turnover +

        0.15 * stability

    )

    return {

        "code": df["code"].iloc[0],

        "stock_score": stock_score,

        "price_slope": price_slope,

        "auction_turnover": auction_turnover,

        "auction_change_rate": auction_change_rate,

        "auction_amount": auction_amount,

        "bid_ask_ratio": bid_ask_ratio,

        "stability": stability,

    }


# =========================================
# 计算全部股票竞价分
# =========================================

def calc_all_stock_scores(
        auction_df,
        stock_context
):

    result = []

    for code, g in auction_df.groupby("code"):

        try:

            if code not in stock_context.index:
                continue

            row = stock_context.loc[code]

            prev_close = row["prev_close"]

            outstanding_share = row["outstanding_share"]

            if (
                pd.isna(prev_close)
                or pd.isna(outstanding_share)
                or prev_close <= 0
                or outstanding_share <= 0
            ):
                continue

            res = calc_stock_score(
                g,
                prev_close,
                outstanding_share
            )

            if res:

                result.append(res)

        except Exception as e:

            print(code, e)

    return pd.DataFrame(result)


# =========================================
# 板块竞价强度
# =========================================

def calc_block_strength(
        stock_score_df,
        engine
):

    sql = """
    SELECT
        block_code,
        block_name,
        stock_code
    FROM gp.tdx_block_stocks
    where block_type='概念板块'
    """

    block_df = pd.read_sql(sql, con=engine)

    score_df = stock_score_df.copy()
    score_df["plain_code"] = score_df["code"].map(to_plain_stock_code)
    score_df = score_df.dropna(subset=["plain_code"])

    merged = score_df.merge(
        block_df,
        left_on="plain_code",
        right_on="stock_code",
        how="inner",
    )

    if merged.empty:
        print(
            f"警告: 个股竞价 {len(stock_score_df)} 只，"
            f"与 tdx_block_stocks 无匹配（请检查代码是否为 sh/sz 前缀）"
        )
        return empty_block_result()

    # =====================================
    # 极值处理
    # =====================================

    clip_cols = [

        "stock_score",
        "auction_turnover",
        "auction_amount",

    ]

    for col in clip_cols:

        low = merged[col].quantile(0.01)

        high = merged[col].quantile(0.99)

        merged[col] = merged[col].clip(
            lower=low,
            upper=high
        )

    # =====================================
    # 标准化
    # =====================================

    factor_cols = [

        "stock_score",
        "auction_turnover",
        "auction_amount"

    ]

    scaler = MinMaxScaler()

    scaled = scaler.fit_transform(
        merged[factor_cols]
    )

    scaled_df = pd.DataFrame(
        scaled,
        columns=factor_cols,
        index=merged.index
    )

    merged["scaled_score"] = (
        0.50 * scaled_df["stock_score"] +
        0.30 * scaled_df["auction_turnover"] +
        0.20 * scaled_df["auction_amount"]
    )

    # =====================================
    # 权重
    # =====================================

    merged["weight"] = np.log1p(
        merged["auction_amount"]
    )

    merged["weighted_score"] = (
        merged["scaled_score"] *
        merged["weight"]
    )

    # =====================================
    # 龙头股
    # =====================================

    leader_df = merged.loc[
        merged.groupby("block_code")[
            "scaled_score"
        ].idxmax()
    ][
        [
            "block_code",
            "code",
            "scaled_score"
        ]
    ]

    leader_df.columns = [
        "block_code",
        "leader_stock",
        "max_stock_score"
    ]

    # =====================================
    # 聚合
    # =====================================

    block_rank = (
        merged.groupby(
            ["block_code", "block_name"]
        )
        .agg(

            weighted_sum=(
                "weighted_score",
                "sum"
            ),

            total_weight=(
                "weight",
                "sum"
            ),

            stock_count=(
                "stock_code",
                "count"
            ),

            up_count=(
                "auction_change_rate",
                lambda x: (x > 0).sum()
            ),

            total_amount=(
                "auction_amount",
                "sum"
            ),

            avg_turnover=(
                "auction_turnover",
                "mean"
            )

        )
        .reset_index()
    )

    # =====================================
    # 板块竞价强度
    # =====================================

    block_rank["block_score"] = (
        block_rank["weighted_sum"] /
        block_rank["total_weight"]
    )

    # =====================================
    # 上涨占比
    # =====================================

    block_rank["up_ratio"] = (
        block_rank["up_count"] /
        block_rank["stock_count"]
    )

    # =====================================
    # 合并龙头
    # =====================================

    block_rank = block_rank.merge(
        leader_df,
        on="block_code",
        how="left"
    )

    # =====================================
    # 最终评分
    # =====================================

    block_rank["final_score"] = (

        0.45 * block_rank["block_score"] +

        0.25 * block_rank["up_ratio"] +

        0.20 * np.log1p(
            block_rank["total_amount"]
        ) +

        0.10 * block_rank["max_stock_score"]

    )

    # =====================================
    # 排序
    # =====================================

    block_rank = block_rank.sort_values(
        "final_score",
        ascending=False
    )

    block_rank["join_stock_count"] = (
        block_rank["stock_count"]
    )

    # =====================================
    # 输出字段
    # =====================================

    result = block_rank[BLOCK_RESULT_COL_ORDER]

    result.columns = [
        BLOCK_RESULT_COLUMNS[c]
        for c in BLOCK_RESULT_COL_ORDER
    ]

    return result


# =========================================
# 主函数
# =========================================

def main():

    DB_URL = (
        "mysql+pymysql://root:chen@127.0.0.1:3306/gp"
    )

    engine = create_engine(DB_URL)

    # =====================================
    # 获取股票
    # =====================================

    stock_df = get_stock_list(engine)

    # =====================================
    # 获取竞价数据
    # =====================================

    auction_df = get_auction_data(stock_df)

    if auction_df.empty:

        print("无竞价数据")

        return

    # =====================================
    # 获取上下文
    # =====================================

    trade_date = pd.Timestamp.now().strftime(
        "%Y-%m-%d"
    )

    stock_context = fetch_stock_context(
        engine,
        trade_date
    )

    # =====================================
    # 个股竞价强度
    # =====================================

    stock_score_df = calc_all_stock_scores(
        auction_df,
        stock_context
    )

    if stock_score_df.empty:

        print("无个股竞价结果")

        return

    # =====================================
    # 板块竞价强度
    # =====================================

    block_result = calc_block_strength(
        stock_score_df,
        engine
    )

    if block_result.empty:
        print("无板块竞价结果")
        return

    # =====================================
    # 输出
    # =====================================

    pd.set_option(
        "display.max_columns",
        None
    )

    print(block_result.head(50))

    block_result.to_csv(

        r"C:\Users\cyw\Desktop\block_auction_strength.csv",

        index=False,

        encoding="utf-8-sig"

    )

    print("\n板块竞价强度分析完成")


if __name__ == "__main__":

    main()