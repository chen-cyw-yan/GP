# GP PostgreSQL 结构说明

MySQL 库 `gp` 已删除。本目录根据历史结构 dump 和现有代码中的 SQL 反推，并做了 PostgreSQL 优化。当前只生成结构，应用代码仍是 MySQL 写法，后续再改连接和 SQL。

## 文件

| 文件 | 用途 |
|---|---|
| `00_create_database.sql` | 创建数据库 `gp` |
| `01_schema.sql` | 生产主结构 |
| `02_legacy.sql` | 旧笔记本表 `stock_data` / `first_top_stock_data`，默认不建 |

安装 PostgreSQL 后执行：

```powershell
psql -U postgres -f d:\GP\sql\postgresql\00_create_database.sql
psql -U postgres -d gp -f d:\GP\sql\postgresql\01_schema.sql
```

本机当前未检测到 `psql` / PostgreSQL 服务。

## 表来源

### 历史 dump 中已有

`stock`、`stock_index_d`、`stock_basic_info`、`stock_analysis`、`stock_abnormal_monitor`、`stock_abnormal_monitor_analysis`、`stock_call_auction`、`stock_strategy_data_15minute`、`stock_sector_info`、`stock_sector_relation`、`tdx_block_daily`、`tdx_block_stocks`、`tick_support_resistance`、`is_spike_day`

`structure.sql`（2026-06-30）比 `sql文件/gp_structure.sql`（2026-02-26）更完整，主结构以它为准。

### dump 缺失、由代码推断

| 表 | 推断依据 |
|---|---|
| `stock_limit_up` | `prod_online/script/import_limit_up_data.py` 的 INSERT 列 |
| `thshy_industry` | `股票数据获取/行业板块数据获取.py` 写入列 |
| `thshy_concept` | `股票数据获取/概念板块数据获取.py` 写入列 |
| `stock_data` | 旧脚本 `script/stock_data.py`、笔记本 |
| `first_top_stock_data` | `全部个股.ipynb` |

## 相对 MySQL 的优化

1. **价格/金额改为 `numeric`**，减少 `double` 精度误差。收益率、均线等研究字段仍用 `double precision`。
2. **补主键**。`is_spike_day` 原来是 pandas 落库，只有普通索引；现改为 `(code, date)`。
3. **大表按年分区**：`stock`、`stock_index_d`、`tdx_block_daily`、`tick_support_resistance`，并预建 2018-2028 分区和 default 分区。
4. **查询索引按现有 SQL 补齐**：
   - `stock(date)`、`stock(date, code)`：按日扫描、回测加载
   - `stock_analysis(need_to_analysis, trade_date)`：观察池分页
   - `tdx_block_stocks(stock_code)`、`(block_type, stock_code)`：个股所属概念
   - `tdx_block_daily(create_date)`：取最新板块日
5. **布尔字段**：`need_to_analysis`、`next_day_may_trigger`、策略信号列改为 `boolean`。旧代码里的 `= 1` / `= '1'` 后续要改。
6. **时间字段改为 `timestamptz`**，并用触发器模拟 MySQL `ON UPDATE CURRENT_TIMESTAMP`。
7. **去掉 pandas 残留列**：`is_spike_day.index` 删除；保留字列 `range` 改名为 `price_range`。
8. **代码格式保持现状**，避免这一步同时改业务：
   - 日线/观察池：`sh600000`
   - 通达信成分股：`600000`
   - `stock_basic_info.full_code`：与日线 `code` 对齐

## 代码迁移时必须改的点

现有代码还不能直接连 PostgreSQL，至少包括：

- 连接串：`mysql+pymysql://...` → `postgresql+psycopg://...`
- 驱动：`pymysql` → `psycopg`
- `REPLACE INTO` → `INSERT ... ON CONFLICT DO UPDATE`
- `ON DUPLICATE KEY UPDATE` → `ON CONFLICT`
- 反引号 `` `date` `` → `"date"` 或不加引号
- `DATE_SUB` / `date_sub` → `date - interval`
- `need_to_analysis = 1` → `need_to_analysis IS TRUE`
- 数据库名限定 `gp.stock` → `stock`（PostgreSQL 里 `gp` 是数据库名，不是 schema）

统一连接建议放到 `prod_online/config` 和 `stock_analysis/app/config.py`，不要继续在脚本里散落账号。

## 下一步

1. 安装并启动 PostgreSQL
2. 执行本目录 DDL
3. 用采集脚本重新灌数（日线、板块、竞价、观察池）
4. 再改应用代码的连接和 SQL 方言
