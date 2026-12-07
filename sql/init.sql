-- ============================================================
-- 项目一：用 Redis 开发一个聊天室网站
-- MySQL 8.0 权威持久层建库建表脚本
-- 执行方式：mysql -uroot -p < sql/init.sql
-- ============================================================

CREATE DATABASE IF NOT EXISTS `chatroom`
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE `chatroom`;

-- 账号表：昵称唯一性的最终裁决者
CREATE TABLE IF NOT EXISTS `accounts` (
  `nickname`      VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT '昵称（业务主键，大小写敏感，与 Redis 集合语义一致）',
  `created_at`    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `last_login_at` DATETIME(3)  NULL COMMENT '最近登录时间',
  `status`        VARCHAR(16)  NOT NULL DEFAULT 'active' COMMENT '状态：active/disabled',
  PRIMARY KEY (`nickname`),
  KEY `idx_accounts_last_login` (`last_login_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='账号表（昵称唯一约束是唯一性最终裁决）';

-- 消息表：幂等键唯一，支持热窗口回填与历史翻页
CREATE TABLE IF NOT EXISTS `messages` (
  `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键，同时作为历史翻页序号',
  `idempotency_key` CHAR(32)     NOT NULL COMMENT '幂等键，与 Redis 消息体共用同一值',
  `nickname`        VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT '昵称（冗余存储，读历史不关联账号表）',
  `content`         VARCHAR(500) NOT NULL COMMENT '消息内容',
  `sent_at`         DATETIME(3)  NOT NULL COMMENT '发送时间',
  `archived_at`     DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '归档落库时间',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_messages_idempotency` (`idempotency_key`),
  KEY `idx_messages_sent_at` (`sent_at`),
  KEY `idx_messages_nickname_id` (`nickname`, `id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='消息表（幂等键唯一约束保证重复归档被丢弃）';

-- 审计表：登录/登出留痕
CREATE TABLE IF NOT EXISTS `audit_logs` (
  `id`         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `nickname`   VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT '昵称',
  `action`     VARCHAR(16)  NOT NULL COMMENT '动作：login/logout',
  `source_ip`  VARCHAR(45)  NOT NULL COMMENT '来源 IP',
  `created_at` DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '时间',
  PRIMARY KEY (`id`),
  KEY `idx_audit_nickname_time` (`nickname`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='审计表（昵称+时间复合索引）';