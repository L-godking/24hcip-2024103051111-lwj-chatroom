# 数据模型：MySQL 表与 Redis key 清单

## 1. MySQL（权威持久层）

建表脚本：`sql/init.sql`，可直接执行。

### 1.1 账号表 `accounts`

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `nickname` | VARCHAR(32) | 昵称，主键 |
| `created_at` | DATETIME(3) | 创建时间 |
| `last_login_at` | DATETIME(3) | 最近登录时间 |
| `status` | VARCHAR(16) | `active` / `disabled` |

约束：`PRIMARY KEY (nickname)` —— **昵称唯一性的最终裁决**；`KEY idx_accounts_last_login`。

### 1.2 消息表 `messages`

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | BIGINT UNSIGNED AUTO_INCREMENT | 主键，同时作为历史翻页“序号” |
| `idempotency_key` | CHAR(32) | 幂等键，与 Redis 消息体共用 |
| `nickname` | VARCHAR(32) | 昵称（冗余，读历史不关联账号表） |
| `content` | VARCHAR(500) | 内容 |
| `sent_at` | DATETIME(3) | 发送时间 |
| `archived_at` | DATETIME(3) | 归档落库时间，用于测落地时延 |

约束：

- `UNIQUE KEY uk_messages_idempotency (idempotency_key)` —— 重复归档被 `INSERT IGNORE` 丢弃；
- `KEY idx_messages_sent_at (sent_at)` —— 时间索引；
- `KEY idx_messages_nickname_id (nickname, id)` —— **昵称 + 序号复合索引**。

### 1.3 审计表 `audit_logs`

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | BIGINT UNSIGNED AUTO_INCREMENT | 主键 |
| `nickname` | VARCHAR(32) | 昵称 |
| `action` | VARCHAR(16) | `login` / `logout` |
| `source_ip` | VARCHAR(45) | 来源 IP（兼容 IPv6） |
| `created_at` | DATETIME(3) | 时间 |

约束：`KEY idx_audit_nickname_time (nickname, created_at)` —— 昵称 + 时间复合索引。

> 两库用 `nickname` 做逻辑关联，**不建外键、不做跨库 JOIN**；消息表冗余昵称，读历史无需关联账号表。

## 2. Redis key 清单

统一前缀 `chat:`（由 `REDIS_KEY_PREFIX` 配置），全部集中登记在 `src/services/keys.py`。

### 2.1 需求要求的六类 key

| key 模式 | 语义 | 类型 | 用途 | 过期策略 | 能否重建 |
| --- | --- | --- | --- | --- | --- |
| `chat:nicknames` | 昵称占用集合 | Set | 昵称原子去重 | 不过期 | **能**，从账号表全量重建 |
| `chat:session:{token}` | 会话令牌 | String | 登录态校验（值为昵称与登录时间 JSON） | TTL 1800s，滑动续期 | **不能**，需重新登录 |
| `chat:hot` | 热消息窗口 | List | 最近消息顺序读写（头新尾旧） | 靠 `LTRIM 0 199` 控长，不设过期 | **能**，从消息表最近 200 条重建 |
| `chat:online` | 在线集合 | Set | 在线人数与成员判断 | 靠定时清理 | **不能**，属易失状态 |
| `chat:active` | 活跃时间映射 | Hash | 昵称 → 最近活跃 Unix 秒 | 靠定时清理 | **不能**，属易失状态 |
| `chat:spam:{nick}:{sha1}` | 刷屏限制标记 | String | 重复内容判定 | TTL 120s | **不需要**，过期即失效 |

### 2.2 支撑 key（额外登记）

| key 模式 | 语义 | 类型 | 过期 | 说明 |
| --- | --- | --- | --- | --- |
| `chat:sessions:{nick}` | 令牌反向索引 | Set | TTL 1800s | 登出/清理时按昵称删除令牌 |
| `chat:login:lock:{nick}` | 登录互斥锁 | String | TTL 10s | `SET NX` 把“判重 + 占位 + 上线”串行化 |
| `chat:hot:backfill:lock` | 热窗口回填锁 | String | TTL 5s | 防止并发回源重复灌入 |
| `chat:archive:pending` | 归档待处理队列 | List | 无 | `LPUSH` 入队，Worker `BRPOPLPUSH` 消费 |
| `chat:archive:processing` | 归档处理中队列 | List | 无 | 写库成功才删除；重启回补 |
| `chat:account:pending` | 降级账号补建队列 | List | 无 | MySQL 故障期间登录的昵称 |
| `chat:mysql:down` | MySQL 降级标记 | String | TTL 10s | 健康线程维护，页面读取展示 |

## 3. 内存控制

| 结构 | 控长方式 | 上界 |
| --- | --- | --- |
| `chat:hot` | 每次发送 `LTRIM 0 199` | 200 条消息 |
| `chat:online` / `chat:active` | 30 秒清理、10 分钟超时 | ≤ 同时在线人数（≤50） |
| `chat:nicknames` | 仅注册昵称 | 随账号数增长，规模可控 |
| `chat:spam:*` | 120 秒自动过期 | 约等于 120 秒内发送量 |
| 归档队列 | Worker 持续消费 | 正常情况下接近 0，故障时按积压增长 |

历史消息不进入 Redis，因此内存占用不随历史总量增长。

## 4. 消息在两种存储中的形态

Redis（热窗口 / 队列）中的消息体：

```json
{
  "id": "6f1c0f0d5f2a4c3ab8f0e1d2c3b4a596",
  "nickname": "小明",
  "content": "今晚 8 点开会",
  "sent_at": 1796629962000
}
```

MySQL 行：

| id | idempotency_key | nickname | content | sent_at | archived_at |
| --- | --- | --- | --- | --- | --- |
| 1024 | 6f1c...a596 | 小明 | 今晚 8 点开会 | 2026-12-07 20:12:42.000 | 2026-12-07 20:12:42.380 |

`idempotency_key` 与 Redis 的 `id` 是同一个值，保证重复归档被丢弃；MySQL `id` 只用于历史翻页游标。