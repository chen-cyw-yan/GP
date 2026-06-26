import akshare as ak
import pandas as pd
from sqlalchemy import create_engine
import pymysql
# 1. 配置 MySQL 连接引擎
DB_USER = 'root'
DB_PASSWORD = 'chen'
DB_HOST = 'localhost'
DB_PORT = '3306'
DB_NAME = 'gp'
engine = create_engine(f'mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}?charset=utf8mb4')
conn = pymysql.connect(
            host='127.0.0.1',
            user='root',
            password='chen',
            database='gp',
            # use_unicode=args.encoding,
        )
cursor = conn.cursor()
def toSql(sql: str, rows: list):
    """
        连接数据库
    """
    # print(sql,rows)
    try:

        cursor.executemany(sql, rows)
        conn.commit()
    except Exception as e:
        raise ConnectionError("[ERROR] 连接数据库失败，具体原因是：" + str(e))
# print(stock_zh_a_spot_em_df)
# 2. 定义通用的数据写入函数
def save_to_mysql(symbol,name, is_index=False):
    """
    获取并保存行情数据到 MySQL
    :param symbol: 标的代码，如 'sh000001' 或 '000001'
    :param is_index: 是否为指数
    """
    try:
        # 根据类型调用不同的 AKShare 接口
        if is_index:
            df = ak.stock_zh_index_daily(symbol=symbol)
            # 指数接口返回的 symbol 格式可能是 'sh000001'，直接保留作为 code
            df['code'] = symbol 
        else:
            df = ak.stock_zh_a_hist(symbol=symbol, period="daily", adjust="qfq")
            # 个股接口返回的数据没有代码列，需要手动加上
            df['code'] = symbol 
        
        # 确保日期格式正确
        df['date'] = pd.to_datetime(df['date']).dt.date
        
        # 统一列名（AKShare 个股接口返回的列名可能是中文，这里做个映射）
        col_mapping = {'日期': 'date', '开盘': 'open', '最高': 'high', '最低': 'low', '收盘': 'close', '成交量': 'volume'}
        df = df.rename(columns=col_mapping)
        
        # 只保留需要的列，防止多余列导致写入报错
        cols = ['code', 'date', 'open', 'high', 'low', 'close', 'volume']
        df = df[cols]
        df['name']=name
        
        # 写入数据库（使用 append 模式，遇到联合主键冲突会自动忽略）
        # df.to_sql(
        #     name='stock_index_d', 
        #     con=engine, 
        #     if_exists='append', 
        #     index=False
        # )
        sql = f"REPLACE INTO gp.stock(`{'`,`'.join(df.columns)}`) VALUES ({','.join(['%s' for _ in range(df.shape[1])])})"
        toSql(sql=sql, rows=df.values.tolist())
        print(f"✅ {symbol} 成功写入数据库，共 {len(df)} 条记录。")
        
    except Exception as e:
        print(f"❌ {symbol} 处理失败: {e}")

# 3. 测试调用（你可以随时增加新的标的）
save_to_mysql('sh000001','上证指数', is_index=True)   # 上证指数
save_to_mysql('sz399001','深证成指', is_index=True)   # 深证成指
# save_to_mysql('000001', is_index=False)    # 平安银行
# save_to_mysql('600519', is_index=False)    # 贵州茅台