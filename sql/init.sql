-- ============================================================
-- Project 1: build a chat room website with Redis
-- MySQL 8.0 authoritative persistence layer DDL script
-- Usage: mysql -uroot -p < sql/init.sql
-- ============================================================

CREATE DATABASE IF NOT EXISTS `chatroom`
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE `chatroom`;

-- Accounts table: the final arbiter of nickname uniqueness
CREATE TABLE IF NOT EXISTS `accounts` (
  `nickname`      VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT 'Nickname (business primary key, case-sensitive, matching Redis set semantics)',
  `created_at`    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT 'Creation time',
  `last_login_at` DATETIME(3)  NULL COMMENT 'Last login time',
  `status`        VARCHAR(16)  NOT NULL DEFAULT 'active' COMMENT 'Status: active/disabled',
  PRIMARY KEY (`nickname`),
  KEY `idx_accounts_last_login` (`last_login_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='Accounts table (the nickname unique constraint is the final uniqueness arbiter)';

-- Messages table: unique idempotency key, supports hot-window backfill and history paging
CREATE TABLE IF NOT EXISTS `messages` (
  `id`              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'Auto-increment primary key, also used as the history paging sequence',
  `idempotency_key` CHAR(32)     NOT NULL COMMENT 'Idempotency key, sharing the same value as the Redis message body',
  `nickname`        VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT 'Nickname (stored redundantly so history reads do not join the accounts table)',
  `content`         VARCHAR(500) NOT NULL COMMENT 'Message content',
  `sent_at`         DATETIME(3)  NOT NULL COMMENT 'Sent time',
  `archived_at`     DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT 'Archive persistence time',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_messages_idempotency` (`idempotency_key`),
  KEY `idx_messages_sent_at` (`sent_at`),
  KEY `idx_messages_nickname_id` (`nickname`, `id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='Messages table (the idempotency key unique constraint drops duplicate archives)';

-- Audit table: login/logout traces
CREATE TABLE IF NOT EXISTS `audit_logs` (
  `id`         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `nickname`   VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT 'Nickname',
  `action`     VARCHAR(16)  NOT NULL COMMENT 'Action: login/logout',
  `source_ip`  VARCHAR(45)  NOT NULL COMMENT 'Source IP',
  `created_at` DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT 'Time',
  PRIMARY KEY (`id`),
  KEY `idx_audit_nickname_time` (`nickname`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='Audit table (composite nickname + time index)';