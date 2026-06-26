from eltdx import TdxClient
with TdxClient() as client:
    today_minute = client.get_minute("sz000001")
    history_minute = client.get_minute("sz000001", "2026-03-06", include_raw=True)
    client.get_kline("day", "sz000001", adjust="fixed_qfq", anchor_date="2024-06-03")
print(today_minute.trading_date)
print(today_minute.items[0].time, today_minute.items[0].price)
print(history_minute.raw_payload_hex)