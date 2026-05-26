from eltdx import TdxClient
import pandas as pd
with TdxClient() as client:
    live_page = client.get_trades("sh603283",start=0, count=100)
    # live_page = client.get_trades_all("sh603283", "2026-05-22")
    live_page = client.get_trades_all("sh603283")
    # history_page = client.get_trades("sz000001", "2026-03-06", start=0, count=200, include_raw=True)
items= live_page.items
ls=[]
for item in items:
    # print(item['time'], item['price'], item['volume'], item['status'], item['side'],item['order_count'])
    print(item.time, item.price, item.volume, item.status, item.side, item.order_count)
    ls.append([item.time, item.price, item.volume, item.status, item.side, item.order_count])
df=pd.DataFrame(ls,columns=['time', 'price', 'volume', 'status', 'side', 'order_count'])
df['time']=df['time'].dt.strftime("%H:%M:%S")
df.to_excel('trades_data.xlsx',index=False)