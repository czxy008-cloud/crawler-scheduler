-- =============================================
-- 分布式爬虫调度中心数据库初始化脚本
-- 数据库: crawler_scheduler
-- 字符集: utf8mb4 (支持emoji等4字节字符)
-- 排序规则: utf8mb4_unicode_ci
-- =============================================

CREATE DATABASE IF NOT EXISTS `crawler_scheduler`
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE `crawler_scheduler`;

-- =============================================
-- 表1: crawl_tasks 任务配置表
-- 用途: 存储爬虫任务的配置信息
-- =============================================
DROP TABLE IF EXISTS `crawl_tasks`;
CREATE TABLE `crawl_tasks` (
    `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '任务ID',
    `name`            VARCHAR(128) NOT NULL COMMENT '任务名称',
    `description`     VARCHAR(512) DEFAULT '' COMMENT '任务描述',
    `entry_url`       VARCHAR(512) NOT NULL COMMENT '入口URL',
    `url_pattern`     VARCHAR(512) DEFAULT '' COMMENT 'URL匹配正则(用于提取详情页链接)',
    `status`          TINYINT NOT NULL DEFAULT 0 COMMENT '状态: 0-待启动,1-运行中,2-已暂停,3-已完成,4-已删除',
    `cron_expr`       VARCHAR(64) DEFAULT '' COMMENT '定时cron表达式',
    `interval_sec`    INT NOT NULL DEFAULT 60 COMMENT '抓取间隔(秒)',
    `max_retry`       TINYINT NOT NULL DEFAULT 3 COMMENT '最大重试次数',
    `timeout_ms`      INT NOT NULL DEFAULT 10000 COMMENT '请求超时(毫秒)',
    `concurrency`     INT NOT NULL DEFAULT 5 COMMENT '并发worker数',
    `headers`         JSON COMMENT '请求头配置(JSON格式)',
    `proxy_pool`      JSON COMMENT '代理IP池(JSON数组)',
    `extract_rules`   JSON COMMENT '字段提取规则(JSON格式)',
    `field_mapping`   JSON COMMENT '字段映射规则(JSON格式)',
    `created_at`      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `updated_at`      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    `last_run_at`     DATETIME DEFAULT NULL COMMENT '最后执行时间',
    `next_run_at`     DATETIME DEFAULT NULL COMMENT '下次执行时间',

    PRIMARY KEY (`id`),

    -- 索引策略:
    -- idx_status: 按状态查询任务(调度器频繁查询运行中/待启动任务)
    --   区分度: 中高, 运行时状态查询频繁
    KEY `idx_status` (`status`),

    -- idx_status_next_run: 复合索引用于调度器扫描待执行任务
    --   最左前缀: status → next_run_at, 支持"待启动且到达执行时间"的范围查询
    KEY `idx_status_next_run` (`status`, `next_run_at`),

    -- idx_name: 唯一索引, 防止任务名重复
    --   业务约束: 任务名必须唯一
    UNIQUE KEY `uk_name` (`name`),

    -- idx_updated_at: 用于增量同步和审计
    KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='爬虫任务配置表';

-- =============================================
-- 表2: crawl_records 采集记录表
-- 用途: 存储成功采集的结构化数据
-- =============================================
DROP TABLE IF EXISTS `crawl_records`;
CREATE TABLE `crawl_records` (
    `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '记录ID',
    `task_id`         BIGINT UNSIGNED NOT NULL COMMENT '关联任务ID',
    `url`             VARCHAR(1024) NOT NULL COMMENT '采集URL',
    `url_hash`        CHAR(32) NOT NULL COMMENT 'URL MD5哈希(用于快速去重查询)',
    `title`           VARCHAR(512) DEFAULT '' COMMENT '标题',
    `content`         LONGTEXT COMMENT '正文内容',
    `publish_time`    DATETIME DEFAULT NULL COMMENT '发布时间',
    `author`          VARCHAR(128) DEFAULT '' COMMENT '作者',
    `source`          VARCHAR(128) DEFAULT '' COMMENT '来源',
    `tags`            VARCHAR(512) DEFAULT '' COMMENT '标签(逗号分隔)',
    `structured_data` JSON COMMENT '结构化数据(JSON格式)',
    `raw_html`        MEDIUMTEXT COMMENT '原始HTML(按需存储)',
    `crawl_time`      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '采集时间',
    `response_time_ms` INT DEFAULT NULL COMMENT '响应时间(毫秒)',
    `status_code`     INT DEFAULT NULL COMMENT 'HTTP状态码',

    PRIMARY KEY (`id`),

    -- 索引策略:
    -- idx_task_id_crawl_time: 按任务+时间查询(核心查询模式)
    --   最左前缀: task_id → crawl_time, 支持"查询某任务最近N条记录"
    KEY `idx_task_crawl_time` (`task_id`, `crawl_time` DESC),

    -- idx_url_hash: 唯一索引用于去重
    --   区分度: 极高, URL哈希几乎唯一
    --   注意: url_hash而非url做主键, 因为url可能很长且索引长度受限
    UNIQUE KEY `uk_url_hash` (`url_hash`),

    -- idx_task_id_status: 按任务和状态统计
    KEY `idx_task_status` (`task_id`, `status_code`),

    -- idx_publish_time: 按发布时间查询业务数据
    KEY `idx_publish_time` (`publish_time` DESC),

    -- 外键约束: 关联任务表, 级联删除
    CONSTRAINT `fk_records_task`
        FOREIGN KEY (`task_id`) REFERENCES `crawl_tasks`(`id`)
        ON DELETE CASCADE ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='采集记录表';

-- =============================================
-- 表3: crawl_error_logs 错误日志表
-- 用途: 存储采集过程中的错误信息, 用于排查和重试
-- =============================================
DROP TABLE IF EXISTS `crawl_error_logs`;
CREATE TABLE `crawl_error_logs` (
    `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '错误ID',
    `task_id`         BIGINT UNSIGNED NOT NULL COMMENT '关联任务ID',
    `url`             VARCHAR(1024) NOT NULL COMMENT '出错URL',
    `error_type`      VARCHAR(64) NOT NULL COMMENT '错误类型: network/parse/timeout/proxy等',
    `error_message`   TEXT NOT NULL COMMENT '错误详情',
    `stack_trace`     TEXT COMMENT '堆栈信息(可选)',
    `retry_count`     TINYINT NOT NULL DEFAULT 0 COMMENT '已重试次数',
    `status_code`     INT DEFAULT NULL COMMENT 'HTTP状态码(如适用)',
    `is_resolved`     TINYINT NOT NULL DEFAULT 0 COMMENT '是否已解决: 0-未解决, 1-已解决',
    `created_at`      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `resolved_at`     DATETIME DEFAULT NULL COMMENT '解决时间',

    PRIMARY KEY (`id`),

    -- 索引策略:
    -- idx_task_error: 按任务+错误类型查询
    --   支持: "查询某任务下的network错误"等场景
    KEY `idx_task_error` (`task_id`, `error_type`),

    -- idx_unresolved: 查询未解决的错误(报警模块高频查询)
    --   区分度: 高, 未解决错误占比小
    KEY `idx_unresolved` (`is_resolved`, `created_at` DESC),

    -- idx_created_at: 按时间范围查询错误日志
    KEY `idx_created_at` (`created_at` DESC),

    -- idx_task_created: 任务+时间复合索引
    --   支持: "查询某任务最近1小时的错误"
    KEY `idx_task_created` (`task_id`, `created_at` DESC),

    -- 外键约束
    CONSTRAINT `fk_errors_task`
        FOREIGN KEY (`task_id`) REFERENCES `crawl_tasks`(`id`)
        ON DELETE CASCADE ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='错误日志表';

-- =============================================
-- 表4: crawl_metrics 监控指标表
-- 用途: 存储聚合后的监控指标, 用于看板展示
-- =============================================
DROP TABLE IF EXISTS `crawl_metrics`;
CREATE TABLE `crawl_metrics` (
    `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    `task_id`         BIGINT UNSIGNED DEFAULT NULL COMMENT '任务ID, NULL表示全局',
    `metric_time`     DATETIME NOT NULL COMMENT '指标时间(按分钟聚合)',
    `success_count`   INT NOT NULL DEFAULT 0 COMMENT '成功请求数',
    `fail_count`      INT NOT NULL DEFAULT 0 COMMENT '失败请求数',
    `total_count`     INT NOT NULL DEFAULT 0 COMMENT '总请求数',
    `avg_response_ms` INT DEFAULT NULL COMMENT '平均响应时间',
    `qps`             DECIMAL(10,2) DEFAULT NULL COMMENT '每秒查询率',

    PRIMARY KEY (`id`),

    -- 索引策略:
    -- uk_task_time: 任务+时间唯一索引, 防止重复聚合
    UNIQUE KEY `uk_task_time` (`task_id`, `metric_time`),

    -- idx_metric_time: 按时间范围查询趋势
    KEY `idx_metric_time` (`metric_time` DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='监控指标表';

-- =============================================
-- 初始化数据
-- =============================================

-- 插入示例任务配置
INSERT INTO `crawl_tasks` (`name`, `description`, `entry_url`, `url_pattern`, `status`,
    `interval_sec`, `max_retry`, `timeout_ms`, `concurrency`,
    `headers`, `proxy_pool`, `extract_rules`, `field_mapping`)
VALUES (
    'tech_news_demo',
    '科技资讯采集示例任务',
    'https://example.com/news',
    'https://example.com/article/\\d+',
    0,
    60,
    3,
    10000,
    5,
    '{\"User-Agent\": \"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36\"}',
    '[\"http://proxy1:8080\", \"http://proxy2:8080\"]',
    '{\"title\": \"<h1[^>]*>(.*?)</h1>\", \"content\": \"<div class=\\\"content\\\">(.*?)</div>\", \"publish_time\": \"<span class=\\\"date\\\">(.*?)</span>\"}',
    '{\"title\": \"article_title\", \"content\": \"body\", \"publish_time\": \"published_at\"}'
);
