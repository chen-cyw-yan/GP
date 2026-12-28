-- =============================================================================
-- GP PostgreSQL schema
-- Source: historical MySQL dumps (structure.sql / sql文件/gp_structure.sql)
--         + inferred tables/columns from application SQL
-- Target: PostgreSQL 14+
-- Database: gp
-- =============================================================================

BEGIN;

CREATE OR REPLACE FUNCTION set_update_time()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.update_time := CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION create_year_partitions(
    p_table regclass,
    p_start_year integer,
    p_end_year integer
)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    y integer;
    parent_name text := p_table::text;
    part_name text;
BEGIN
    FOR y IN p_start_year..p_end_year LOOP
        part_name := format('%s_y%s', parent_name, y);
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
            part_name,
            parent_name,
            make_date(y, 1, 1),
            make_date(y + 1, 1, 1)
        );
    END LOOP;

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF %s DEFAULT',
        parent_name || '_default',
        parent_name
    );
END;
$$;

-- -----------------------------------------------------------------------------
-- 1. 证券主数据
-- -----------------------------------------------------------------------------

CREATE TABLE stock_basic_info (
    full_code            varchar(16) PRIMARY KEY,
    name                 varchar(50) NOT NULL,
    last_price           numeric(12, 4),
    change_pct           numeric(10, 4),
    amount               bigint,
    circulating_shares   bigint,
    total_shares         bigint,
    create_time          timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time          timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE stock_basic_info IS '股票基础信息：最新价、股本';
COMMENT ON COLUMN stock_basic_info.full_code IS '完整代码，生产写入多为 sh600000 / sz000001';

CREATE TRIGGER trg_stock_basic_info_update_time
BEFORE UPDATE ON stock_basic_info
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

-- -----------------------------------------------------------------------------
-- 2. 日线行情（核心事实表，按年分区）
-- -----------------------------------------------------------------------------

CREATE TABLE stock (
    code                 varchar(16) NOT NULL,
    date                 date NOT NULL,
    open                 numeric(12, 4),
    high                 numeric(12, 4),
    low                  numeric(12, 4),
    close                numeric(12, 4),
    volume               numeric(20, 2),
    amount               numeric(20, 4),
    outstanding_share    numeric(20, 4),
    turnover             numeric(12, 4),
    name                 varchar(50),
    PRIMARY KEY (code, date)
) PARTITION BY RANGE (date);

COMMENT ON TABLE stock IS 'A股前复权日线。volume 单位手，amount 与源接口保持一致，outstanding_share 单位万股，turnover 为百分比';
COMMENT ON COLUMN stock.code IS '股票代码，生产链路统一为 sh/sz/bj + 6 位数字';

SELECT create_year_partitions('stock', 2018, 2028);
CREATE INDEX idx_stock_date ON stock (date);
CREATE INDEX idx_stock_date_code ON stock (date, code);

CREATE TABLE stock_index_d (
    code                 varchar(16) NOT NULL,
    date                 date NOT NULL,
    name                 varchar(32),
    open                 numeric(12, 4),
    high                 numeric(12, 4),
    low                  numeric(12, 4),
    close                numeric(12, 4),
    volume               bigint,
    PRIMARY KEY (code, date)
) PARTITION BY RANGE (date);

COMMENT ON TABLE stock_index_d IS '指数日线，如 sh000001';

SELECT create_year_partitions('stock_index_d', 2018, 2028);
CREATE INDEX idx_stock_index_d_date ON stock_index_d (date);

-- -----------------------------------------------------------------------------
-- 3. 板块 / 概念
-- -----------------------------------------------------------------------------

CREATE TABLE tdx_block_stocks (
    block_code           varchar(16) NOT NULL,
    stock_code           varchar(16) NOT NULL,
    block_name           varchar(100) NOT NULL,
    stock_name           varchar(50) NOT NULL,
    block_type           varchar(50) NOT NULL,
    created_at           timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (block_code, stock_code)
);

COMMENT ON TABLE tdx_block_stocks IS '通达信板块成分股。stock_code 为 6 位数字，不含市场前缀';
CREATE INDEX idx_tdx_block_stocks_stock_code ON tdx_block_stocks (stock_code);
CREATE INDEX idx_tdx_block_stocks_block_name ON tdx_block_stocks (block_name);
CREATE INDEX idx_tdx_block_stocks_type_stock ON tdx_block_stocks (block_type, stock_code);

CREATE TABLE tdx_block_daily (
    code                   varchar(16) NOT NULL,
    create_date            date NOT NULL,
    name                   varchar(100) NOT NULL,
    change_pct             numeric(10, 4),
    price                  numeric(12, 4),
    change_amt             numeric(12, 4),
    speed_pct              numeric(10, 4),
    volume_ratio           numeric(10, 4),
    up_down_count          varchar(20),
    limit_up_count         integer,
    limit_down_count       integer,
    chg_3d                 numeric(10, 4),
    total_amount           numeric(20, 4),
    open_amount            numeric(20, 4),
    turnover               numeric(10, 4),
    turnover_z             numeric(10, 4),
    vol_speed_pct          numeric(10, 4),
    short_turnover         numeric(10, 4),
    amount_2min            numeric(20, 4),
    main_net_amount        numeric(20, 4),
    main_net_ratio         numeric(10, 4),
    open_turnover_z        numeric(10, 4),
    open_vs_yest_pct       numeric(10, 4),
    consecutive_up_days    integer,
    yest_change_pct        numeric(10, 4),
    chg_5d                 numeric(10, 4),
    chg_10d                numeric(10, 4),
    chg_20d                numeric(10, 4),
    chg_60d                numeric(10, 4),
    chg_1y                 numeric(10, 4),
    chg_mtd                numeric(10, 4),
    chg_ytd                numeric(10, 4),
    strength               numeric(10, 4),
    total_volume           bigint,
    pe                     numeric(12, 4),
    pb                     numeric(12, 4),
    amplitude              numeric(10, 4),
    prev_close             numeric(12, 4),
    open_price             numeric(12, 4),
    high_price             numeric(12, 4),
    low_price              numeric(12, 4),
    avg_price              numeric(12, 4),
    open_pct               numeric(10, 4),
    pullback_wave          numeric(10, 4),
    attack_wave            numeric(10, 4),
    price_avg_diff_pct     numeric(10, 4),
    circ_mv                numeric(20, 4),
    total_mv_ab            numeric(20, 4),
    circ_shares_z          numeric(20, 4),
    circ_shares            numeric(16, 4),
    total_shares           numeric(16, 4),
    short_trend            integer,
    mid_trend              integer,
    long_trend             integer,
    PRIMARY KEY (code, create_date)
) PARTITION BY RANGE (create_date);

COMMENT ON TABLE tdx_block_daily IS '通达信板块指数日频快照，字段来自导出文件映射';

SELECT create_year_partitions('tdx_block_daily', 2018, 2028);
CREATE INDEX idx_tdx_block_daily_date ON tdx_block_daily (create_date);

CREATE TABLE stock_sector_info (
    sector_code                     varchar(20) NOT NULL,
    date                            date NOT NULL,
    sector_name                     varchar(100),
    open                            numeric(12, 4),
    high                            numeric(12, 4),
    low                             numeric(12, 4),
    change_amount                   numeric(20, 4),
    change_percent                  numeric(10, 4),
    volume                          numeric(20, 2),
    amount                          numeric(20, 4),
    total_market_value              numeric(30, 2),
    turnover_rate                   numeric(10, 4),
    rise_count                      integer,
    fall_count                      integer,
    leading_stock                   varchar(100),
    leading_stock_code              varchar(20),
    leading_stock_change_percent    numeric(10, 4),
    PRIMARY KEY (sector_code, date)
);

COMMENT ON TABLE stock_sector_info IS '板块日行情';
CREATE INDEX idx_stock_sector_info_date ON stock_sector_info (date);

CREATE TABLE stock_sector_relation (
    stock_code           varchar(20) NOT NULL,
    sector_code          varchar(20) NOT NULL,
    stock_name           varchar(100),
    sector_name          varchar(100),
    sector_type          varchar(50),
    is_primary           boolean NOT NULL DEFAULT FALSE,
    entry_date           date,
    update_time          timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stock_code, sector_code)
);

COMMENT ON TABLE stock_sector_relation IS '股票与板块关联';
CREATE INDEX idx_stock_sector_relation_sector ON stock_sector_relation (sector_code);
CREATE INDEX idx_stock_sector_relation_type ON stock_sector_relation (sector_type);

CREATE TRIGGER trg_stock_sector_relation_update_time
BEFORE UPDATE ON stock_sector_relation
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

CREATE TABLE thshy_industry (
    trade_date               date NOT NULL,
    plate_code               varchar(32) NOT NULL,
    plate_name               varchar(100),
    plate_url                text,
    change_pct               varchar(32),
    volume_count             varchar(32),
    amount_sum               varchar(32),
    main_net_inflow          varchar(32),
    rising_count             varchar(16),
    falling_count            varchar(16),
    avg_price                varchar(32),
    leading_stock            varchar(50),
    leading_stock_name       varchar(50),
    leading_stock_price      varchar(32),
    leading_stock_change     varchar(32),
    PRIMARY KEY (trade_date, plate_code)
);

COMMENT ON TABLE thshy_industry IS '同花顺行业板块日快照，由爬虫按 DataFrame 列写入，数值暂保留文本以兼容原 REPLACE 逻辑';

CREATE TABLE thshy_concept (
    trade_date               date NOT NULL,
    concept_code             varchar(32) NOT NULL,
    concept_name             varchar(100),
    concept_url              text,
    driver_event             text,
    driver_event_url         text,
    leading_stock            varchar(50),
    stock_count              varchar(16),
    PRIMARY KEY (trade_date, concept_code)
);

COMMENT ON TABLE thshy_concept IS '同花顺概念板块快照';

-- -----------------------------------------------------------------------------
-- 4. 竞价 / 涨停 / 支撑压力
-- -----------------------------------------------------------------------------

CREATE TABLE stock_call_auction (
    trade_date           date NOT NULL,
    stock_code           varchar(16) NOT NULL,
    stock_name           varchar(50),
    auction_time         time,
    volume               bigint,
    amount               bigint,
    nature               varchar(10),
    create_time          timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (trade_date, stock_code)
);

COMMENT ON TABLE stock_call_auction IS '集合竞价结束数据';
CREATE INDEX idx_stock_call_auction_code_date ON stock_call_auction (stock_code, trade_date);

CREATE TABLE stock_limit_up (
    trade_date               date NOT NULL,
    stock_code               varchar(16) NOT NULL,
    stock_name               varchar(50),
    price                    numeric(12, 4),
    pct_change               numeric(10, 4),
    is_limit_up              varchar(16),
    limit_up_type            varchar(50),
    board_count              varchar(32),
    first_limit_time         varchar(32),
    final_limit_time         varchar(32),
    limit_detail             text,
    consecutive_limit_days   integer,
    limit_reason             text,
    seal_volume              numeric(20, 2),
    seal_amount              numeric(20, 2),
    seal_ratio               numeric(12, 4),
    seal_flow_ratio          numeric(12, 4),
    open_board_count         integer,
    float_market_value       numeric(20, 2),
    PRIMARY KEY (trade_date, stock_code)
);

COMMENT ON TABLE stock_limit_up IS '涨停明细，结构由 import_limit_up_data.py 的 INSERT 列推断；历史 dump 中无此表';
CREATE INDEX idx_stock_limit_up_code_date ON stock_limit_up (stock_code, trade_date);

CREATE TABLE tick_support_resistance (
    trade_date           date NOT NULL,
    symbol               varchar(20) NOT NULL,
    support_price        numeric(12, 4),
    resistance_price     numeric(12, 4),
    vwap                 numeric(12, 4),
    dense_lower          numeric(12, 4),
    dense_upper          numeric(12, 4),
    dense_ratio          numeric(8, 4),
    calc_method          varchar(50),
    price_bin            numeric(8, 4),
    total_amount         bigint,
    total_volume         bigint,
    PRIMARY KEY (trade_date, symbol)
) PARTITION BY RANGE (trade_date);

COMMENT ON TABLE tick_support_resistance IS '分笔计算的当日支撑/压力';

SELECT create_year_partitions('tick_support_resistance', 2018, 2028);
CREATE INDEX idx_tick_support_resistance_symbol_date ON tick_support_resistance (symbol, trade_date);

-- -----------------------------------------------------------------------------
-- 5. 策略 / 监控
-- -----------------------------------------------------------------------------

CREATE TABLE stock_abnormal_monitor (
    trade_date               date NOT NULL,
    stock_code               varchar(20) NOT NULL,
    stock_name               varchar(50),
    close_price              numeric(12, 4),
    trigger_count            integer DEFAULT 0,
    is_abnormal_type         varchar(100),
    next_day_may_trigger     boolean DEFAULT FALSE,
    min_required_change      numeric(12, 6),
    target_level             varchar(50),
    warning_info             varchar(255),
    industry_block           varchar(100),
    concept_block            varchar(255),
    region_block             varchar(100),
    create_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (trade_date, stock_code)
);

COMMENT ON TABLE stock_abnormal_monitor IS '异动监控与次日预警';
CREATE INDEX idx_stock_abnormal_monitor_next ON stock_abnormal_monitor (next_day_may_trigger);
CREATE INDEX idx_stock_abnormal_monitor_level ON stock_abnormal_monitor (target_level);
CREATE INDEX idx_stock_abnormal_monitor_code_date ON stock_abnormal_monitor (stock_code, trade_date);

CREATE TRIGGER trg_stock_abnormal_monitor_update_time
BEFORE UPDATE ON stock_abnormal_monitor
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

CREATE TABLE stock_abnormal_monitor_analysis (
    trade_date               date NOT NULL,
    stock_code               varchar(20) NOT NULL,
    stock_name               varchar(50),
    close_price              numeric(12, 4),
    trigger_count            integer DEFAULT 0,
    is_abnormal_type         varchar(100),
    next_day_may_trigger     boolean DEFAULT FALSE,
    min_required_change      numeric(12, 6),
    target_level             varchar(50),
    warning_info             varchar(255),
    need_to_analysis         boolean DEFAULT TRUE,
    create_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (trade_date, stock_code)
);

COMMENT ON TABLE stock_abnormal_monitor_analysis IS '日内待分析异动股票';
CREATE INDEX idx_stock_abnormal_monitor_analysis_need ON stock_abnormal_monitor_analysis (need_to_analysis);

CREATE TRIGGER trg_stock_abnormal_monitor_analysis_update_time
BEFORE UPDATE ON stock_abnormal_monitor_analysis
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

CREATE TABLE stock_analysis (
    stock_code                   varchar(20) PRIMARY KEY,
    stock_name                   varchar(50),
    need_to_analysis             boolean DEFAULT TRUE,
    trigger_count                integer DEFAULT 0,
    is_abnormal_type             varchar(100),
    warning_info                 varchar(255),
    industry_block               varchar(255),
    concept_block                varchar(255),
    region_block                 varchar(255),
    concept_block_resonance      varchar(255),
    max_buy_ratio                numeric(10, 4),
    min_buy_ratio                numeric(10, 4),
    max_zb                       numeric(10, 4),
    min_zb                       numeric(10, 4),
    trade_date                   date,
    amt_big                      integer,
    amt_small                    integer,
    vol_big                      integer,
    vol_small                    integer,
    create_time                  timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time                  timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE stock_analysis IS '日内观察池。need_to_analysis=true 表示纳入分析';
CREATE INDEX idx_stock_analysis_need_date ON stock_analysis (need_to_analysis, trade_date DESC);
CREATE INDEX idx_stock_analysis_trade_date ON stock_analysis (trade_date DESC);

CREATE TRIGGER trg_stock_analysis_update_time
BEFORE UPDATE ON stock_analysis
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

CREATE TABLE stock_strategy_data_15minute (
    code                     varchar(20) NOT NULL,
    date                     date NOT NULL,
    buy_volume               bigint DEFAULT 0,
    sell_volume              bigint DEFAULT 0,
    all_volume               bigint DEFAULT 0,
    buy_ratio                numeric(10, 4) DEFAULT 0,
    zb                       numeric(12, 6) DEFAULT 0,
    zf                       numeric(10, 4) DEFAULT 0,
    sjzf                     numeric(10, 4) DEFAULT 0,
    mrzf                     numeric(10, 4) DEFAULT 0,
    next_day_zf              numeric(10, 4) DEFAULT 0,
    zf_and_next_sum          numeric(10, 4) DEFAULT 0,
    mrzf_and_next_sum        numeric(10, 4) DEFAULT 0,
    create_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time              timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (code, date)
);

COMMENT ON TABLE stock_strategy_data_15minute IS '开盘后 15 分钟策略样本';
CREATE INDEX idx_stock_strategy_15m_date ON stock_strategy_data_15minute (date);

CREATE TRIGGER trg_stock_strategy_data_15minute_update_time
BEFORE UPDATE ON stock_strategy_data_15minute
FOR EACH ROW EXECUTE PROCEDURE set_update_time();

-- 试盘策略研究结果表。历史 dump 来自 pandas to_sql，无主键且含保留字列。
CREATE TABLE is_spike_day (
    code                 varchar(20) NOT NULL,
    date                 date NOT NULL,
    name                 varchar(50),
    open                 numeric(12, 4),
    high                 numeric(12, 4),
    low                  numeric(12, 4),
    close                numeric(12, 4),
    volume               numeric(20, 2),
    amount               numeric(20, 4),
    outstanding_share    numeric(20, 4),
    turnover             numeric(12, 4),
    ret                  double precision,
    intraday_ret         double precision,
    vol_ma5              double precision,
    vol_max5             double precision,
    vol_ratio            double precision,
    vol_ratio_v2         double precision,
    past_ret_10          double precision,
    is_limit_up          boolean,
    up_move              double precision,
    pullback             double precision,
    is_spike_day         boolean,
    vol_ma10             double precision,
    price_ma20           double precision,
    price_range          double precision,
    range_ma3            double precision,
    spike_low            numeric(12, 4),
    spike_high           numeric(12, 4),
    vol_shrink           boolean,
    no_break             boolean,
    range_shrink         boolean,
    is_consolidation     boolean,
    vol_expand           boolean,
    breakout             boolean,
    trend_ok             boolean,
    buy_signal           boolean,
    min_sell_price       numeric(12, 4),
    atr                  double precision,
    stop_loss            numeric(12, 4),
    ret_1                double precision,
    ret_3                double precision,
    ret_5                double precision,
    ret_10               double precision,
    ret_20               double precision,
    PRIMARY KEY (code, date)
);

COMMENT ON TABLE is_spike_day IS '试盘策略日频特征快照。原 MySQL 列 range 改为 price_range，去掉 pandas index 列';
COMMENT ON COLUMN is_spike_day.price_range IS '原字段 range，(high-low)/close';
CREATE INDEX idx_is_spike_day_date ON is_spike_day (date);
CREATE INDEX idx_is_spike_day_buy_signal ON is_spike_day (date, buy_signal) WHERE buy_signal IS TRUE;

COMMIT;
