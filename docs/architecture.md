# 架构说明

## 1. 架构类型

**分层单体（Layered Monolith）+ 旁路缓存（Cache-Aside）+ 热冷分层存储（Hot-Cold Tiering）**。

- Redis 是加速层与状态层：会话、在线集合、最近 200 条消息、限流标记、归档队列；
- MySQL 是权威持久层：账号、历史消息、审计日志；
- Redis 中的业务数据要么可由 MySQL 重建，要么本身就是可丢弃的易失状态；
- 请求路径只写 Redis，归档 Worker 以批量、幂等的方式写入 MySQL。

## 2. 组件与数据流

```mermaid
flowchart LR
    B["浏览器<br/>Jinja2 页面 + 原生 JS"] -->|"Cookie / JSON"| V["Flask 路由与视图层"]
    V -->|"渲染 / Cookie / 校验提示"| B
    V --> R["实时服务层<br/>RealtimeService"]
    V --> P["持久服务层<br/>PersistentService"]
    R -->|"热窗口 / 会话 / 在线 / 限流"| RD[("Redis 5.0")]
    P -->|"账号 / 消息 / 审计"| MY[("MySQL 8.0")]
    R -->|"归档队列"| Q[("Redis List<br/>archive:pending")]
    Q --> W["归档 Worker<br/>ArchiveWorker"]
    W -->|"INSERT IGNORE 幂等批量"| MY
    H["健康探测线程"] -->|"SET mysql:down"| RD
    H -->|"ping"| MY
    S["在线清理线程"] -->|"10 分钟无活动剔除"| RD
```

## 3. 分层与职责

| 组件 | 职责 | 本项目实现 | 禁止事项（已遵守） |
| --- | --- | --- | --- |
| 视图层 | 页面渲染、Cookie 下发与读取、表单校验提示 | `templates/`、`static/js/chat.js`、`src/views/*` | 模板与静态资源中无 Redis/MySQL 调用 |
| 实时服务层 | 昵称占位、令牌签发与校验、热窗口读写、刷屏判定、在线集合与心跳 | `src/services/realtime.py` | 不写 MySQL、不做历史分页 |
| 持久服务层 | 账号落库、消息归档、登录审计、历史分页 | `src/services/persistent.py` | 不参与毫秒级限流判定 |
| 归档机制 | Redis 新增消息批量、幂等写入 MySQL | `src/services/archive.py` | 不修改热窗口内容 |
| Redis 热区 | 当前会话、最近 200 条消息、在线状态、限流标记 | `src/services/keys.py` 统一登记 | 不作唯一数据源 |
| MySQL 冷区 | 历史消息、账号、审计日志 | `sql/init.sql` | 不承担实时判定 |

## 4. 架构硬性约束落实

### A1 视图层不得出现存储客户端调用

- `templates/`、`static/` 中没有任何存储客户端；
- 路由层只调用 `services()["realtime"]` / `services()["persistent"]`，不导入 `redis` 或 `pymysql`（`src/views/auth.py` 仅捕获 `redis.RedisError` 做提示）。

### A2 “判断 + 写入”必须单条命令完成

| 场景 | 实现 | 原子性说明 |
| --- | --- | --- |
| 昵称并发登录 | `SET chat:login:lock:{nick} <value> NX EX 10` | 只有一个请求拿到锁，临界区内完成在线判定、令牌签发与上线；释放锁用 `WATCH + MULTI` 比较 value 后删除 |
| 重复内容判定 | `SET chat:spam:{nick}:{sha1} 1 NX EX 120` | 一条命令同时完成存在性判断、写入与过期；失败时 `TTL` 读取剩余秒数 |
| 热窗口回填互斥 | `SET chat:hot:backfill:lock 1 NX EX 5` | 只有一个请求执行回源回填 |
| 昵称集合上界 | `SADD chat:nicknames` | 集合天然去重 |

### A3 Redis 不得作为唯一数据源

`docs/data-model.md` 的 key 清单逐项标注“能否重建”：

- **可重建**：昵称集合（账号表全量重建）、热消息窗口（消息表最近 200 条重建）；
- **不可重建但可丢弃**：会话令牌（重新登录）、在线集合、活跃时间、限流标记；
- **不可只存 Redis**：账号、历史消息、审计日志必须写 MySQL。

### A4 为什么不能只用 Redis

见 `docs/consistency.md` 第 6 节，从唯一性约束、历史翻查、内存成本三方面给出对比结论。

## 5. 运行时组件

| 线程 | 启动位置 | 周期 | 作用 |
| --- | --- | --- | --- |
| ArchiveWorker | `src/app.py` | 阻塞 1s / 批量 50 条 | 可靠队列消费，批量幂等归档 |
| HealthMonitor | `src/app.py` | 3s | 探测 MySQL，维护 `chat:mysql:down` 降级标记 |
| OnlineSweeper | `src/app.py` | 30s | 清理 10 分钟无活动的在线用户 |

`run.py` 关闭 Flask reloader，避免调试模式重复启动后台线程。

## 6. 关键设计取舍

1. **热窗口用 List**：`LPUSH + LTRIM` 保证头部最新、长度恒定；不做全量缓存，避免内存随历史线性增长。
2. **令牌存 String + TTL**：滑动续期实现“30 分钟无操作重新登录”；昵称到令牌的反向索引 Set 便于登出清理。
3. **在线用 Set + 活跃时间 Hash**：Set 负责成员判断与人数，Hash 负责超时判定；10 分钟清理只影响在线展示，不提前销毁 30 分钟会话。
4. **归档用可靠队列**：`BRPOPLPUSH` 把消息原子移入 processing，写库成功后再删除；进程被杀时启动回补，重复投递由幂等键兜底。
5. **历史分页用主键游标**：避免 `OFFSET` 深分页；前端用热消息的幂等键向服务端换取主键游标。