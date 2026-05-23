from eltdx import TdxClient
with TdxClient() as client:
    today_minute = client.get_minute("sz000001")
    history_minute = client.get_minute("sz000001", "2026-03-06", include_raw=True)

print(today_minute.trading_date)
print(today_minute.items[0].time, today_minute.items[0].price)
print(history_minute.raw_payload_hex)