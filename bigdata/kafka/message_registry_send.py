import json
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# 1. 配置 Schema Registry 和 Kafka
SCHEMA_REGISTRY_URL = "http://localhost:8082"  # 你之前的 Schema Registry 端口
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"     # Kafka 外部访问端口
TOPIC_NAME = "test-topic"
TOPICIC_NAME = "test-topic"
# 定义 Avro Schema (JSON 格式)
TICK_AVRO_SCHEMA = {
    "type": "record",
    "name": "StockTick",
    "namespace": "com.quant.ticks",
    "fields": [
        {"name": "uid", "type": "string"},
        {"name": "key", "type": "string"},
        {"name": "name", "type": "string"},
        {"name": "time", "type": "long"},  # 原始时间戳
        {"name": "datetime", "type": "long"},  # 转换为毫秒级时间戳
        {"name": "price", "type": "double"},
        {"name": "volume", "type": "long"},
        {"name": "status", "type": ["null", "string"], "default": None},
        {"name": "side", "type": ["null", "string"], "default": None},
        {"name": "order_count", "type": "int"}
    ]
}
# 2. 初始化 Schema Registry 客户端并注册 Schema
schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
# 将字典转为 JSON 字符串供客户端使用
schema_str = json.dumps(TICK_AVRO_SCHEMA)

# 3. 创建 Avro 序列化器
avro_serializer = AvroSerializer(
    schema_registry_client,
    schema_str,
    lambda obj, ctx: obj  # 直接传入处理好的字典
)

# 4. 配置 Kafka Producer
producer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id": "tick-producer"
}
producer = Producer(producer_conf)

# 5. 模拟获取到的 Tick 数据
# 假设 item 是原始数据对象
class MockItem:
    def __init__(self):
        self.time = 1718090253000
        self.price = 150.25
        self.volume = 100
        self.status = "active"
        self.side = "buy"

item = MockItem()
uid = "uuid-12345"
CODE = "AAPL"
NAME = "Apple Inc."

# 6. 构造并清洗数据（关键：处理 Pandas 时间戳）
tick = {
    "uid": uid,
    "key": CODE,
    "name": NAME,
    "time": item.time,
    "datetime": int(pd.to_datetime(item.time).timestamp() * 1000),  # 转为毫秒级整数
    "price": float(item.price),
    "volume": int(item.volume),
    "status": item.status,
    "side": item.side,
    "order_count": getattr(item, "order_count", 0)
}

# 7. 序列化并发送
def delivery_report(err, msg):
    """Kafka 发送回调"""
    if err is not None:
        print(f"消息发送失败: {err}")
    else:
        print(f"消息发送成功: Topic={msg.topic()}, Partition={msg.partition()}, Offset={msg.offset()}")

try:
    # 将 Python 字典序列化为 Avro 二进制格式
    serialized_value = avro_serializer(
        tick, 
        SerializationContext(TOPIC_NAME, MessageField.VALUE)
    )
    
    # 发送到 Kafka
    producer.produce(
        topic=TOPICIC_NAME,
        value=serialized_value,
        on_delivery=delivery_report
    )
    producer.poll(0)  # 触发回调

except Exception as e:
    print(f"序列化或发送失败: {e}")

# 确保所有消息发送完毕
producer.flush()