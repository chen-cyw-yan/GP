from eltdx import TdxClient
with TdxClient() as client:
    qfq = client.get_kline("day", "sh600420", count=2,adjust="qfq")
    # print(qfq.bars)
    items=qfq.bars
    for item in items:
        date=item.time.strftime("%Y-%m-%d")
        open=item.open
        high=item.high
        low=item.low
        close=item.close
        volume=item.volume_raw
        amount=item.amount_raw
        print(date,open,high,low,close,volume,amount)
    table = client.helpers.stock_profile_table(["sz302132", "sh600420"])
    # print(table.rows[0])
    for row in table.rows:
        print("full_code",row.full_code, 
              "name",row.name, 
              "last_price",row.last_price, 
              "change_pct",row.change_pct, 
              "amount",row.amount,
              "circulating_shares",row.circulating_shares,
              "total_shares",row.total_shares
                )