-- MySQL dump 10.13  Distrib 8.0.36, for Win64 (x86_64)
--
-- Host: localhost    Database: gp
-- ------------------------------------------------------
-- Server version	8.0.36

/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!40101 SET @OLD_CHARACTER_SET_RESULTS=@@CHARACTER_SET_RESULTS */;
/*!40101 SET @OLD_COLLATION_CONNECTION=@@COLLATION_CONNECTION */;
/*!50503 SET NAMES utf8mb4 */;
/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */;
/*!40103 SET TIME_ZONE='+00:00' */;
/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */;
/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */;
/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;
/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */;

--
-- Table structure for table `is_spike_day`
--

DROP TABLE IF EXISTS `is_spike_day`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `is_spike_day` (
  `index` bigint DEFAULT NULL,
  `date` datetime DEFAULT NULL,
  `open` double DEFAULT NULL,
  `high` double DEFAULT NULL,
  `low` double DEFAULT NULL,
  `close` double DEFAULT NULL,
  `volume` double DEFAULT NULL,
  `amount` double DEFAULT NULL,
  `outstanding_share` double DEFAULT NULL,
  `turnover` double DEFAULT NULL,
  `name` text,
  `code` text,
  `ret` double DEFAULT NULL,
  `intraday_ret` double DEFAULT NULL,
  `vol_ma5` double DEFAULT NULL,
  `vol_max5` double DEFAULT NULL,
  `vol_ratio` double DEFAULT NULL,
  `vol_ratio_v2` double DEFAULT NULL,
  `past_ret_10` double DEFAULT NULL,
  `is_limit_up` tinyint(1) DEFAULT NULL,
  `up_move` double DEFAULT NULL,
  `pullback` double DEFAULT NULL,
  `is_spike_day` tinyint(1) DEFAULT NULL,
  `vol_ma10` double DEFAULT NULL,
  `price_ma20` double DEFAULT NULL,
  `range` double DEFAULT NULL,
  `range_ma3` double DEFAULT NULL,
  `spike_low` double DEFAULT NULL,
  `spike_high` double DEFAULT NULL,
  `vol_shrink` tinyint(1) DEFAULT NULL,
  `no_break` tinyint(1) DEFAULT NULL,
  `range_shrink` tinyint(1) DEFAULT NULL,
  `is_consolidation` tinyint(1) DEFAULT NULL,
  `vol_expand` tinyint(1) DEFAULT NULL,
  `breakout` tinyint(1) DEFAULT NULL,
  `trend_ok` tinyint(1) DEFAULT NULL,
  `buy_signal` tinyint(1) DEFAULT NULL,
  `min_sell_price` double DEFAULT NULL,
  `atr` double DEFAULT NULL,
  `stop_loss` double DEFAULT NULL,
  `ret_1` double DEFAULT NULL,
  `ret_3` double DEFAULT NULL,
  `ret_5` double DEFAULT NULL,
  `ret_10` double DEFAULT NULL,
  `ret_20` double DEFAULT NULL,
  KEY `ix_is_spike_day_index` (`index`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock`
--

DROP TABLE IF EXISTS `stock`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock` (
  `date` date NOT NULL COMMENT '交易日期',
  `open` double DEFAULT NULL COMMENT '开盘价（元）',
  `high` double DEFAULT NULL COMMENT '最高价（元）',
  `low` double DEFAULT NULL COMMENT '最低价（元）',
  `close` double DEFAULT NULL COMMENT '收盘价（元）',
  `volume` double DEFAULT NULL COMMENT '成交量（手）',
  `amount` double DEFAULT NULL COMMENT '成交额（千元）',
  `outstanding_share` double DEFAULT NULL COMMENT '流通股本（万股）',
  `turnover` double DEFAULT NULL COMMENT '换手率（%）',
  `name` text COMMENT '股票名称',
  `code` varchar(20) NOT NULL COMMENT '股票代码',
  PRIMARY KEY (`code`,`date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_abnormal_monitor`
--

DROP TABLE IF EXISTS `stock_abnormal_monitor`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_abnormal_monitor` (
  `stock_code` varchar(20) NOT NULL COMMENT '股票代码，例如 sh601179 或 sz002355',
  `stock_name` varchar(50) DEFAULT NULL COMMENT '股票名称',
  `trade_date` date NOT NULL COMMENT '交易日期，格式 YYYY-MM-DD',
  `close_price` decimal(10,4) DEFAULT NULL COMMENT '当日收盘价',
  `trigger_count` int DEFAULT '0' COMMENT '触发信号次数',
  `is_abnormal_type` varchar(100) DEFAULT NULL COMMENT '是否异动类型描述，如 "3日涨跌幅异常(24.76%)" 或 NULL',
  `next_day_may_trigger` varchar(10) DEFAULT '0' COMMENT '下一日是否可能触发异动标识: 1=是(True), 0=否(False)',
  `min_required_change` decimal(10,6) DEFAULT NULL COMMENT '下一日触发异动所需的最小涨幅比例 (小数形式，如 0.088497)',
  `target_level` varchar(50) DEFAULT NULL COMMENT '目标异动等级，如 "5日异动", "3日异动", "10日异动"',
  `warning_info` varchar(255) DEFAULT NULL COMMENT '预警详细信息，如 "明日若涨 8.85% 将触发5日异动"',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '记录创建时间',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '记录更新时间',
  `industry_block` varchar(100) DEFAULT NULL COMMENT '所属行业板块，如 "电气设备"',
  `concept_block` varchar(255) DEFAULT NULL COMMENT '所属概念板块，如 "新能源车,锂电池,专精特新"',
  `region_block` varchar(100) DEFAULT NULL COMMENT '所属地区板块，如 "广东", "北京"',
  PRIMARY KEY (`trade_date`,`stock_code`) COMMENT '联合主键：日期 + 股票代码，确保同一天同一只股票唯一',
  KEY `idx_next_day_trigger` (`next_day_may_trigger`) COMMENT '快速筛选下一日可能触发的股票',
  KEY `idx_target_level` (`target_level`) COMMENT '按目标等级查询的索引'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='股票异动监控与预警数据表 (无ID版)';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_abnormal_monitor_analysis`
--

DROP TABLE IF EXISTS `stock_abnormal_monitor_analysis`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_abnormal_monitor_analysis` (
  `stock_code` varchar(20) NOT NULL COMMENT '股票代码，例如 sh601179 或 sz002355',
  `stock_name` varchar(50) DEFAULT NULL COMMENT '股票名称',
  `trade_date` date NOT NULL COMMENT '交易日期，格式 YYYY-MM-DD',
  `close_price` decimal(10,4) DEFAULT NULL COMMENT '当日收盘价',
  `trigger_count` int DEFAULT '0' COMMENT '触发信号次数',
  `is_abnormal_type` varchar(100) DEFAULT NULL COMMENT '是否异动类型描述，如 "3日涨跌幅异常(24.76%)" 或 NULL',
  `next_day_may_trigger` varchar(10) DEFAULT '0' COMMENT '下一日是否可能触发异动标识: 1=是(True), 0=否(False)',
  `min_required_change` decimal(10,6) DEFAULT NULL COMMENT '下一日触发异动所需的最小涨幅比例 (小数形式，如 0.088497)',
  `target_level` varchar(50) DEFAULT NULL COMMENT '目标异动等级，如 "5日异动", "3日异动", "10日异动"',
  `warning_info` varchar(255) DEFAULT NULL COMMENT '预警详细信息，如 "明日若涨 8.85% 将触发5日异动"',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '记录创建时间',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '记录更新时间',
  `need_to_analysis` varchar(2) DEFAULT '1' COMMENT '是否需要分析',
  PRIMARY KEY (`trade_date`,`stock_code`) COMMENT '联合主键：日期 + 股票代码，确保同一天同一只股票唯一',
  KEY `idx_next_day_trigger` (`next_day_may_trigger`) COMMENT '快速筛选下一日可能触发的股票',
  KEY `idx_target_level` (`target_level`) COMMENT '按目标等级查询的索引'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='日内需要进行分析的股票';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_analysis`
--

DROP TABLE IF EXISTS `stock_analysis`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_analysis` (
  `stock_code` varchar(20) NOT NULL COMMENT '股票代码，例如 sh601179 或 sz002355',
  `stock_name` varchar(50) DEFAULT NULL COMMENT '股票名称',
  `need_to_analysis` varchar(2) DEFAULT '1' COMMENT '是否需要分析',
  `trigger_count` int DEFAULT '0' COMMENT '触发信号次数',
  `is_abnormal_type` varchar(100) DEFAULT NULL COMMENT '是否异动类型描述，如 "3日涨跌幅异常(24.76%)" 或 NULL',
  `warning_info` varchar(255) DEFAULT NULL COMMENT '预警详细信息，如 "明日若涨 8.85% 将触发5日异动"',
  `industry_block` varchar(255) DEFAULT NULL COMMENT '所属行业板块，如 "电气设备"',
  `concept_block` varchar(255) DEFAULT NULL COMMENT '所属概念板块，如 "新能源车,锂电池,专精特新"',
  `region_block` varchar(255) DEFAULT NULL COMMENT '所属地区板块，如 "广东", "北京"',
  `concept_block_resonance` varchar(255) DEFAULT NULL COMMENT '概念板块共振，如 0.6(6/4),上涨板块6，下跌板块4',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '记录创建时间',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '记录更新时间',
  `max_buy_ratio` decimal(10,4) DEFAULT NULL COMMENT '近一年最大买卖比 (0.0000-1.0000)',
  `min_buy_ratio` decimal(10,4) DEFAULT NULL COMMENT '近一年最小买卖比 (0.0000-1.0000)',
  `max_zb` decimal(10,4) DEFAULT NULL COMMENT '近一年最大成交量占比 (单位:% 或小数，视业务定义)',
  `min_zb` decimal(10,4) DEFAULT NULL COMMENT '近一年最小成交量占比 (单位:% 或小数，视业务定义)',
  `trade_date` date DEFAULT NULL COMMENT '最新添加时间',
  `amt_big` int DEFAULT NULL COMMENT '大单成交金额阈值（元）',
  `amt_small` int DEFAULT NULL COMMENT '小单成交金额阈值（元）',
  `vol_big` int DEFAULT NULL COMMENT '大单成交量阈值（手）',
  `vol_small` int DEFAULT NULL COMMENT '小单成交量阈值（手）',
  PRIMARY KEY (`stock_code`) COMMENT '联合主键：股票代码，确保同一天同一只股票唯一'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='日内观察分析股票';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_basic_info`
--

DROP TABLE IF EXISTS `stock_basic_info`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_basic_info` (
  `full_code` varchar(10) NOT NULL COMMENT '完整股票代码 (如 sh.600000)',
  `name` varchar(50) NOT NULL COMMENT '股票名称',
  `last_price` decimal(10,2) DEFAULT NULL COMMENT '最新价格',
  `change_pct` decimal(8,4) DEFAULT NULL COMMENT '涨跌幅(%)',
  `amount` bigint DEFAULT NULL COMMENT '成交额',
  `circulating_shares` bigint DEFAULT NULL COMMENT '流通股本',
  `total_shares` bigint DEFAULT NULL COMMENT '总股本',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '记录创建时间',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '记录更新时间',
  PRIMARY KEY (`full_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='股票基础信息表';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_call_auction`
--

DROP TABLE IF EXISTS `stock_call_auction`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_call_auction` (
  `trade_date` date NOT NULL COMMENT '交易日期 (例如: 2023-10-27)',
  `stock_code` varchar(10) NOT NULL COMMENT '股票代码 (例如: sh600000)',
  `stock_name` varchar(50) DEFAULT NULL COMMENT '股票名称 (例如: 浦发银行)',
  `auction_time` time DEFAULT NULL COMMENT '竞价时间 (固定为 09:25:00)',
  `volume` bigint DEFAULT NULL COMMENT '成交量 (19396)',
  `amount` bigint DEFAULT NULL COMMENT '成交金额 (26844064)',
  `nature` varchar(10) DEFAULT NULL COMMENT '性质 (买盘/卖盘)',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '数据入库时间',
  PRIMARY KEY (`trade_date`,`stock_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='集合竞价结束数据表 (无价格版)';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_index_d`
--

DROP TABLE IF EXISTS `stock_index_d`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_index_d` (
  `code` varchar(10) NOT NULL COMMENT '标的代码，如 sh000001, sz000001, 000001',
  `name` varchar(10) DEFAULT NULL COMMENT '指数名称',
  `date` date NOT NULL COMMENT '交易日期',
  `open` decimal(10,2) DEFAULT NULL COMMENT '开盘价',
  `high` decimal(10,2) DEFAULT NULL COMMENT '最高价',
  `low` decimal(10,2) DEFAULT NULL COMMENT '最低价',
  `close` decimal(10,2) DEFAULT NULL COMMENT '收盘价',
  `volume` bigint DEFAULT NULL COMMENT '成交量',
  PRIMARY KEY (`code`,`date`),
  KEY `idx_date` (`date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='A股指数日线行情';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_sector_info`
--

DROP TABLE IF EXISTS `stock_sector_info`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_sector_info` (
  `sector_name` varchar(100) DEFAULT NULL COMMENT '板块名称',
  `sector_code` varchar(20) NOT NULL COMMENT '板块代码',
  `date` date NOT NULL COMMENT '交易日期',
  `open` double DEFAULT NULL COMMENT '开盘价（元）',
  `high` double DEFAULT NULL COMMENT '最高价（元）',
  `low` double DEFAULT NULL COMMENT '最低价（元）',
  `change_amount` decimal(20,4) DEFAULT NULL COMMENT '涨跌额',
  `change_percent` decimal(10,4) DEFAULT NULL COMMENT '涨跌幅',
  `volume` double DEFAULT NULL COMMENT '成交量（手）',
  `amount` double DEFAULT NULL COMMENT '成交额（千元）',
  `total_market_value` decimal(30,2) DEFAULT NULL COMMENT '总市值',
  `turnover_rate` decimal(10,4) DEFAULT NULL COMMENT '换手率',
  `rise_count` int DEFAULT NULL COMMENT '上涨家数',
  `fall_count` int DEFAULT NULL COMMENT '下跌家数',
  `leading_stock` varchar(100) DEFAULT NULL COMMENT '领涨股票',
  `leading_stock_code` varchar(20) DEFAULT NULL COMMENT '领涨股票代码',
  `leading_stock_change_percent` decimal(10,4) DEFAULT NULL COMMENT '领涨股票-涨跌幅',
  PRIMARY KEY (`date`,`sector_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='股票板块行情数据表';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_sector_relation`
--

DROP TABLE IF EXISTS `stock_sector_relation`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_sector_relation` (
  `stock_code` varchar(20) NOT NULL COMMENT '股票代码 (如: 600519.SH)',
  `stock_name` varchar(100) DEFAULT NULL COMMENT '股票名称 (冗余字段，方便快速查看)',
  `sector_code` varchar(20) NOT NULL COMMENT '板块代码',
  `sector_name` varchar(100) DEFAULT NULL COMMENT '板块名称 (冗余字段)',
  `sector_type` varchar(50) DEFAULT NULL COMMENT '板块类型 (枚举: 行业/概念/地区/指数/风格)',
  `is_primary` tinyint(1) DEFAULT '0' COMMENT '是否为主营板块 (1:是, 0:否)',
  `entry_date` date DEFAULT NULL COMMENT '纳入板块日期',
  `update_time` timestamp NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最后更新时间',
  UNIQUE KEY `uk_stock_sector` (`stock_code`,`sector_code`),
  KEY `idx_stock_code` (`stock_code`),
  KEY `idx_sector_code` (`sector_code`),
  KEY `idx_sector_type` (`sector_type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='股票与板块关联关系表';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `stock_strategy_data_15minute`
--

DROP TABLE IF EXISTS `stock_strategy_data_15minute`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `stock_strategy_data_15minute` (
  `code` varchar(20) NOT NULL COMMENT '股票代码',
  `date` date NOT NULL COMMENT '交易日期',
  `buy_volume` bigint DEFAULT '0' COMMENT '主动买入成交量(手)',
  `sell_volume` bigint DEFAULT '0' COMMENT '主动卖出成交量(手)',
  `all_volume` bigint DEFAULT '0' COMMENT '总成交量(手)',
  `buy_ratio` decimal(8,4) DEFAULT '0.0000' COMMENT '委比/买卖比率',
  `zb` decimal(8,6) DEFAULT '0.000000' COMMENT '成交量占比',
  `zf` decimal(8,4) DEFAULT '0.0000' COMMENT '当日涨跌幅(%)',
  `sjzf` decimal(8,4) DEFAULT '0.0000' COMMENT '实际涨跌幅(%)',
  `mrzf` decimal(8,4) DEFAULT '0.0000' COMMENT '买入涨跌幅(%)',
  `next_day_zf` decimal(8,4) DEFAULT '0.0000' COMMENT '次日涨跌幅(%)',
  `zf_and_next_sum` decimal(8,4) DEFAULT '0.0000' COMMENT '当日+次日涨跌幅之和',
  `mrzf_and_next_sum` decimal(8,4) DEFAULT '0.0000' COMMENT '买入+次日涨跌幅之和',
  `create_time` datetime DEFAULT CURRENT_TIMESTAMP COMMENT '数据创建时间',
  `update_time` datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '数据更新时间',
  PRIMARY KEY (`code`,`date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='开盘后15分钟股票策略回测数据表';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `tdx_block_daily`
--

DROP TABLE IF EXISTS `tdx_block_daily`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `tdx_block_daily` (
  `code` char(10) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '板块代码，如 881338',
  `name` varchar(100) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '板块名称，如 通信设备',
  `change_pct` decimal(6,2) DEFAULT NULL COMMENT '涨幅%',
  `price` decimal(12,2) DEFAULT NULL COMMENT '现价',
  `change_amt` decimal(12,2) DEFAULT NULL COMMENT '涨跌',
  `speed_pct` decimal(6,2) DEFAULT NULL COMMENT '涨速%',
  `volume_ratio` decimal(6,2) DEFAULT NULL COMMENT '量比',
  `up_down_count` varchar(20) COLLATE utf8mb4_unicode_ci DEFAULT NULL COMMENT '涨跌数，格式如 "76|11"',
  `limit_up_count` int DEFAULT NULL COMMENT '涨停数',
  `limit_down_count` int DEFAULT NULL COMMENT '跌停数',
  `chg_3d` decimal(6,2) DEFAULT NULL COMMENT '3日涨幅%',
  `total_amount` decimal(18,2) DEFAULT NULL COMMENT '总金额（万元）',
  `open_amount` decimal(18,2) DEFAULT NULL COMMENT '开盘金额（万元）',
  `turnover` decimal(6,2) DEFAULT NULL COMMENT '换手%',
  `turnover_z` decimal(6,2) DEFAULT NULL COMMENT '换手Z',
  `vol_speed_pct` decimal(6,2) DEFAULT NULL COMMENT '量涨速%',
  `short_turnover` decimal(6,2) DEFAULT NULL COMMENT '短换手%',
  `amount_2min` decimal(18,2) DEFAULT NULL COMMENT '2分钟金额（万元）',
  `main_net_amount` decimal(18,2) DEFAULT NULL COMMENT '主力净额（万元）',
  `main_net_ratio` decimal(6,2) DEFAULT NULL COMMENT '主力净比%',
  `open_turnover_z` decimal(6,2) DEFAULT NULL COMMENT '开盘换手Z',
  `open_vs_yest_pct` decimal(6,2) DEFAULT NULL COMMENT '开盘昨比%',
  `consecutive_up_days` int DEFAULT NULL COMMENT '连涨天',
  `yest_change_pct` decimal(6,2) DEFAULT NULL COMMENT '昨涨幅%',
  `chg_5d` decimal(6,2) DEFAULT NULL COMMENT '5日涨幅%',
  `chg_10d` decimal(6,2) DEFAULT NULL COMMENT '10日涨幅%',
  `chg_20d` decimal(6,2) DEFAULT NULL COMMENT '20日涨幅%',
  `chg_60d` decimal(6,2) DEFAULT NULL COMMENT '60日涨幅%',
  `chg_1y` decimal(6,2) DEFAULT NULL COMMENT '一年涨幅%',
  `chg_mtd` decimal(6,2) DEFAULT NULL COMMENT '月初至今%',
  `chg_ytd` decimal(6,2) DEFAULT NULL COMMENT '年初至今%',
  `strength` decimal(6,2) DEFAULT NULL COMMENT '强弱度%',
  `total_volume` bigint DEFAULT NULL COMMENT '总量（手）',
  `pe` decimal(10,2) DEFAULT NULL COMMENT '市盈率',
  `pb` decimal(10,2) DEFAULT NULL COMMENT '市净率',
  `amplitude` decimal(6,2) DEFAULT NULL COMMENT '振幅%',
  `prev_close` decimal(12,2) DEFAULT NULL COMMENT '昨收',
  `open_price` decimal(12,2) DEFAULT NULL COMMENT '今开',
  `high_price` decimal(12,2) DEFAULT NULL COMMENT '最高',
  `low_price` decimal(12,2) DEFAULT NULL COMMENT '最低',
  `avg_price` decimal(12,2) DEFAULT NULL COMMENT '均价',
  `open_pct` decimal(6,2) DEFAULT NULL COMMENT '开盘%',
  `pullback_wave` decimal(6,2) DEFAULT NULL COMMENT '回头波%',
  `attack_wave` decimal(6,2) DEFAULT NULL COMMENT '攻击波%',
  `price_avg_diff_pct` decimal(6,2) DEFAULT NULL COMMENT '现均差%',
  `create_date` date NOT NULL COMMENT '数据日期（从文件名解析）',
  `circ_mv` decimal(20,2) DEFAULT NULL COMMENT '流通市值（亿元）',
  `total_mv_ab` decimal(20,2) DEFAULT NULL COMMENT 'AB股总市值（亿元）',
  `circ_shares_z` decimal(20,2) DEFAULT NULL COMMENT '流通股本Z（亿元）',
  `circ_shares` decimal(10,2) DEFAULT NULL COMMENT '流通股(亿)',
  `total_shares` decimal(10,2) DEFAULT NULL COMMENT '总股本(亿)',
  `short_trend` int DEFAULT NULL COMMENT '短期形态',
  `mid_trend` int DEFAULT NULL COMMENT '中期形态',
  `long_trend` int DEFAULT NULL COMMENT '长期形态',
  PRIMARY KEY (`code`,`create_date`),
  KEY `idx_create_date` (`create_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='通达信板块指数日线数据';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `tdx_block_stocks`
--

DROP TABLE IF EXISTS `tdx_block_stocks`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `tdx_block_stocks` (
  `block_code` varchar(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '板块代码（如 880735）',
  `block_name` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '板块名称（如 专精特新）',
  `stock_code` varchar(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '成分股代码（6位数字，如 000032）',
  `stock_name` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '成分股名称（如 深桑达Ａ）',
  `block_type` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '板块类型',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  PRIMARY KEY (`block_code`,`stock_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='通达信板块成分股映射表';
/*!40101 SET character_set_client = @saved_cs_client */;

--
-- Table structure for table `tick_support_resistance`
--

DROP TABLE IF EXISTS `tick_support_resistance`;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `tick_support_resistance` (
  `trade_date` date NOT NULL COMMENT '交易日期',
  `symbol` varchar(20) NOT NULL COMMENT '证券代码，如 600519、510300',
  `support_price` decimal(10,3) DEFAULT NULL COMMENT '当日计算得到的支撑位价格（密集成交区下沿）',
  `resistance_price` decimal(10,3) DEFAULT NULL COMMENT '当日计算得到的压力位价格（密集成交区上沿）',
  `vwap` decimal(10,3) DEFAULT NULL COMMENT '当日成交量加权平均价（VWAP，资金成本中枢）',
  `dense_lower` decimal(10,3) DEFAULT NULL COMMENT '密集成交区价格下边界',
  `dense_upper` decimal(10,3) DEFAULT NULL COMMENT '密集成交区价格上边界',
  `dense_ratio` decimal(5,2) DEFAULT NULL COMMENT '密集成交区占当日成交金额/成交量比例',
  `calc_method` varchar(50) DEFAULT NULL COMMENT '支撑压力计算方法：amount_profile / volume_profile',
  `price_bin` decimal(6,3) DEFAULT NULL COMMENT '价格分桶粒度，如 0.01(股票) / 0.001(ETF)',
  `total_amount` bigint DEFAULT NULL COMMENT '当日总成交金额',
  `total_volume` bigint DEFAULT NULL COMMENT '当日总成交量',
  PRIMARY KEY (`trade_date`,`symbol`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='基于分笔成交数据计算的当日支撑位与压力位结果表';
/*!40101 SET character_set_client = @saved_cs_client */;
/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */;

/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;
/*!40014 SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS */;
/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */;
/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;
/*!40101 SET CHARACTER_SET_RESULTS=@OLD_CHARACTER_SET_RESULTS */;
/*!40101 SET COLLATION_CONNECTION=@OLD_COLLATION_CONNECTION */;
/*!40111 SET SQL_NOTES=@OLD_SQL_NOTES */;

-- Dump completed on 2026-06-30 15:17:11
