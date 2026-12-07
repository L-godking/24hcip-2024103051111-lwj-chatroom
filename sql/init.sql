-- ============================================================
-- Project 1: build a chat room website with Redis
-- MySQL 8.0 authoritative persistence layer DDL script
-- Usage: mysql -uroot -p < sql/init.sql
-- ============================================================
-- Schema notes:
--   * nickname columns force utf8mb4_bin so comparison is byte-exact, matching the
--     case-sensitive Redis set used for nickname reservation.
--   * All timestamps are DATETIME(3): sent_at keeps client-observed millisecond precision
--     and archived_at records when the archive worker committed the row.
--   * The database is the authoritative store; Redis only caches or queues the same values.

CREATE DATABASE IF NOT EXISTS `chatroom`
  DEFAULT CHARACTER SET utf8mb4
  DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE `chatroom`;

-- Accounts table: the authoritative account registry.
-- nickname is the primary key, so the database itself rejects a second registration of the
-- same name; the Redis NICKNAMES set is only a fast pre-check, and this constraint decides
-- conflicts under concurrency. idx_accounts_last_login supports recent-login queries.
-- The table deliberately stays small: it holds identity, not message history.
CREATE TABLE IF NOT EXISTS `accounts` (
  `nickname`      VARCHAR(32)  COLLATE utf8mb4_bin NOT NULL COMMENT 'Nickname (business primary key, case-sensitive, matching Redis set semantics)',
  `created_at`    DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT 'Creation time',
  `last_login_at` DATETIME(3)  NULL COMMENT 'Last login time',
  `status`        VARCHAR(16)  NOT NULL DEFAULT 'active' COMMENT 'Status: active/disabled',
  PRIMARY KEY (`nickname`),
  KEY `idx_accounts_last_login` (`last_login_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='Accounts table (the nickname unique constraint is the final uniqueness arbiter)';

-- Messages table: append-only archive written by ArchiveWorker.
-- id is the auto-increment cursor for newest-first history pagination (WHERE id < cursor),
-- so reads never need OFFSET. idempotency_key equals the id carried in the Redis message
-- body; the unique key turns a replayed queue delivery into a no-op under INSERT IGNORE.
-- sent_at is when the user sent the message, archived_at when MySQL accepted it, so
-- TIMESTAMPDIFF(sent_at, archived_at) measures write-behind lag.
-- idx_messages_sent_at serves time-ordered scans; idx_messages_nickname_id supports
-- per-user history and cleanup by nickname.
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

-- Audit table: append-only login/logout trail for troubleshooting and reconciliation.
-- It intentionally has no foreign key to accounts, so audit logging can never block a
-- login; idx_audit_nickname_time answers "recent events for this nickname" quickly.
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