import pandas as pd
import pymysql
import json
from eltdx import TdxClient

from sqlalchemy import create_engine
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# =========================
# 数据库配置
# =========================
DB_URL = "mysql+pymysql://root:chen@127.0.0.1:3306/gp"
ENGINE = create_engine(DB_URL)

# =========================
# 数据库配置
# =========================
tdx_client=TdxClient()


# =========================
# Kafka + Schema 配置
# =========================
SCHEMA_REGISTRY_URL = "http://localhost:8082"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "stock_trick"

# =========================
# Avro Schema
# =========================
TICK_AVRO_SCHEMA = {
    "type": "record",
    "name": "StockTick_Use",
    "namespace": "com.quant.ticks",
    "fields": [
        {"name": "uid", "type": "string"},
        {"name": "code", "type": "string"},
        {"name": "name", "type": "string"},
        # {"name": "time", "type": "long"},
        {"name": "datetime", "type": "long"},
        {"name": "price", "type": "double"},
        {"name": "volume", "type": "long"},
        {"name": "status", "type": ["null", "string"], "default": None},
        {"name": "side", "type": ["null", "string"], "default": None},
        {"name": "order_count", "type": "int"}
    ]
}

# =========================
# 初始化 Kafka + Schema
# =========================
schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

avro_serializer = AvroSerializer(
    schema_registry_client,
    json.dumps(TICK_AVRO_SCHEMA),
    lambda obj, ctx: obj
)

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": "tick-producer"
})


def delivery_report(err, msg):
    if err:
        print(f"发送失败: {err}")
    else:
        print(f"发送成功: {msg.topic()} [{msg.partition()}]")


# =========================
# 工具函数
# =========================
def make_uid(item, code, name):
    return f"{code}-{item.time}-{item.price}-{item.volume}-{item.side}-{getattr(item,'order_count',0)}"


# =========================
# Kafka发送核心函数
# =========================
def send_tick_to_kafka(tick: dict):
    try:
        # 将 Python 字典序列化为 Avro 二进制格式
        serialized_value = avro_serializer(
            tick, 
            SerializationContext(TOPIC_NAME, MessageField.VALUE)
        )
        
        # 发送到 Kafka
        producer.produce(
            topic=TOPIC_NAME,
            value=serialized_value,
            on_delivery=delivery_report
        )
        producer.poll(0)  # 触发回调
    except Exception as e:
        print(f"序列化或发送失败: {e}")

# =========================
# 初始化逐笔数据
# =========================
def init_stock_ticks(df: pd.DataFrame):
    print("初始化全量逐笔数据...")

    seen = set()

    for _, row in df.iterrows():
        code = row["code"]
        name = row["name"]

        full_page = tdx_client.get_trades_all(code)
        items = full_page.items

        print(f"{code} 数据条数: {len(items)}")

        for item in items:
            uid = make_uid(item, code, name)

            if uid in seen:
                continue
            seen.add(uid)

            tick = {
                "uid": uid,
                "code": code,
                "name": name,
                # "time": item.time,
                "datetime": int(pd.to_datetime(item.time).timestamp() * 1000),
                "price": float(item.price),
                "volume": int(item.volume),
                "status": str(getattr(item, "status", "")) if getattr(item, "status", None) is not None else None,
                "side": getattr(item, "side", None),
                "order_count": getattr(item, "order_count", 0)
            }
            send_tick_to_kafka(tick)
    producer.flush()
    print("初始化完成")


# =========================
# 实时逐笔数据
# =========================
def get_trick_flow(code,seen):
    while True:
        try:
            live_page = tdx_client.get_trades(code, start=0, count=600)
            items = list(live_page.items)
            items.reverse()
            new_count = 0
            for item in items:
                uid = make_uid(item)
                if uid in seen:
                    continue
                seen.add(uid)
                tick = {
                    "time": item.time,
                    "datetime": pd.to_datetime(item.time),
                    "price": item.price,
                    "volume": item.volume,
                    "status": item.status,
                    "side": item.side,
                    "order_count": getattr(item, "order_count", 0)
                }
                new_count += 1
            
                send_tick_to_kafka(tick)
        except Exception as e:
            print("异常:", e)

# =========================
# 读取需要发送的股票列表
# =========================
def read_stock_list():
    sql="""select code,max(name) as name from gp.stock group by code"""
    df=pd.read_sql(sql,ENGINE)
    return df

def start_ms():
    df=read_stock_list()
    init_stock_ticks(df)


if __name__ == '__main__':
    start_ms()