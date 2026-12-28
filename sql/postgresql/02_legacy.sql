-- =============================================================================
-- Optional legacy tables inferred from older notebooks / scripts.
-- Production path has moved to `stock`. Recreate only if old notebooks must run.
-- =============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS stock_data (
    date                 date NOT NULL,
    code                 varchar(16) NOT NULL,
    name                 varchar(50),
    open                 numeric(12, 4),
    close                numeric(12, 4),
    high                 numeric(12, 4),
    low                  numeric(12, 4),
    volume               numeric(20, 2),
    amount               numeric(20, 4),
    amplitude            numeric(10, 4),
    pct_change           numeric(10, 4),
    price_change         numeric(12, 4),
    turnover_rate        numeric(12, 4),
    rsi                  double precision,
    k                    double precision,
    d                    double precision,
    j                    double precision,
    percent_k            double precision,
    percent_d            double precision,
    dif                  double precision,
    dea                  double precision,
    histogram            double precision,
    PRIMARY KEY (code, date)
);

COMMENT ON TABLE stock_data IS '旧日线+技术指标表。原列名为 Date/Code/Pct_Change 等混合大小写，这里统一为小写';
CREATE INDEX IF NOT EXISTS idx_stock_data_date ON stock_data (date);

-- 兼容旧 SQL 中的大小写列名
CREATE OR REPLACE VIEW stock_data_legacy AS
SELECT
    date AS "Date",
    code,
    name,
    open AS "Open",
    close AS "Close",
    high AS "High",
    low AS "Low",
    volume AS "Volume",
    amount AS "Amount",
    amplitude AS "Amplitude",
    pct_change AS "Pct_Change",
    price_change AS "Price_Change",
    turnover_rate AS "Turnover_Rate",
    rsi AS "RSI",
    k AS "K",
    d AS "D",
    j AS "J",
    percent_k AS "Percent_K",
    percent_d AS "Percent_D",
    dif AS "DIF",
    dea AS "DEA",
    histogram AS "Histogram",
    code AS "Code"
FROM stock_data;

CREATE TABLE IF NOT EXISTS first_top_stock_data (
    date                 date NOT NULL,
    code                 varchar(16) NOT NULL,
    name                 varchar(50),
    open                 numeric(12, 4),
    close                numeric(12, 4),
    high                 numeric(12, 4),
    low                  numeric(12, 4),
    volume               numeric(20, 2),
    amount               numeric(20, 4),
    amplitude            numeric(10, 4),
    pct_change           numeric(10, 4),
    price_change         numeric(12, 4),
    turnover_rate        numeric(12, 4),
    rsi                  double precision,
    k                    double precision,
    d                    double precision,
    j                    double precision,
    percent_k            double precision,
    percent_d            double precision,
    dif                  double precision,
    dea                  double precision,
    histogram            double precision,
    PRIMARY KEY (code, date)
);

COMMENT ON TABLE first_top_stock_data IS '旧笔记本筛选出的首板候选，结构跟随 stock_data';

COMMIT;
