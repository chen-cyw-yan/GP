from kafka import KafkaProducer
import json

# 1. 初始化生产者
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],  # Kafka 服务器地址
    value_serializer=lambda v: json.dumps(v).encode('utf-8')  # 将字典序列化为 JSON 字节流
)
print('producer')

# 2. 发送消息
message = {'key': 'value', 'another_key': 42}
producer.send('test-topic', value=message)

print('send')
# 3. 确保所有消息都被发送出去
producer.flush()
print('flush')

# 发送消息并阻塞等待结果
future = producer.send('test-topic', {'msg': 'Hello Sync'})
try:
    # 阻塞等待最多10秒，直到收到确认
    record_metadata = future.get(timeout=10)  
    print(f"同步发送成功：分区={record_metadata.partition}, 偏移量={record_metadata.offset}")
except Exception as e:
    print(f"同步发送失败：{e}")


# 定义成功和失败的回调函数
def on_send_success(record_metadata):
    print(f"消息发送成功 → 分区 {record_metadata.partition}, 偏移量 {record_metadata.offset}")

def on_send_error(excp):
    print(f"消息发送失败：{excp}")

# 发送消息并注册回调，程序不会在此处阻塞
future = producer.send('test-topic', {'msg': 'Hello Async'})
future.add_callback(on_send_success)
future.add_errback(on_send_error)


# 4. 关闭生产者连接
producer.close()
print('close')
