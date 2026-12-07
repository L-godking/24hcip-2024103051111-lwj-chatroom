# 六条数据流向

每条路径均说明：触发动作、经过组件、读写哪个存储、失败时的分支。

---

## 路径 1：登录

**触发**：用户在 `/login` 提交昵称（1–32 位）。

1. 视图层校验长度并调用 `RealtimeService.login`（不直连存储）。
2. 申请登录锁：`SET chat:login:lock:{nick} <value> NX EX 10`。
   - 未拿到锁 → 返回“该昵称正在登录，请稍后重试”（并发下只有 1 个请求进入临界区）。
3. 临界区内：
   - `SISMEMBER chat:online {nick}` 为真 → 拒绝（同一昵称同时只允许一个在线会话）；
   - `SADD chat:nicknames {nick}` 占位（老用户重复加入返回 0，不影响回归）；
   - 清理该昵称残留的旧令牌（同一昵称只保留最新会话）；
   - 生成随机令牌，`SET chat:session:{token} {nickname,login_at} EX 1800`；
   - `SADD chat:sessions:{nick} {token}`、`SADD chat:online {nick}`、`HSET chat:active {nick} {now}`。
4. 释放锁（`WATCH + MULTI` 比较 value 后删除，避免误删后来者的锁）。
5. 持久服务层 `record_login`：
   - `INSERT ... ON DUPLICATE KEY UPDATE last_login_at` 写账号表；
   - 写审计表 `login` 记录。
6. 视图层把令牌写入 HttpOnly Cookie，302 跳转 `/chat`。

**失败分支**

- Redis 不可用：登录页提示“实时服务暂不可用”，HTTP 503。
- MySQL 不可用：`record_login` 抛出 `StorageUnavailable` → 标记 `chat:mysql:down`，把昵称放入 `chat:account:pending`，**降级放行**；MySQL 恢复后归档 Worker 补建账号。
- 昵称在线或占位失败：返回 409 语义的提示，账号表不新增行。

---

## 路径 2：发送消息

**触发**：聊天页输入内容并点击发送（Enter 或按钮）。

1. 视图层校验登录态（Cookie → Redis 会话），调用 `RealtimeService.send_message`。
2. 内容校验：去空白后非空、长度 ≤ 500。
3. **限流判定（单条原子命令）**：
   `SET chat:spam:{nick}:{sha1(content)} 1 NX EX 120`
   - 返回成功 → 允许发送；
   - 返回失败 → `TTL` 读取剩余秒数，返回 429 与“剩余 N 秒”。
4. 组装消息体：`{id: uuid, nickname, content, sent_at: 毫秒时间戳}`。
5. 一个 MULTI/EXEC 管道内完成：
   - `LPUSH chat:hot <消息>` + `LTRIM chat:hot 0 199`（新消息在头部，长度恒定 200）；
   - `LPUSH chat:archive:pending <消息>`（FIFO 归档队列）；
   - `SADD chat:online` + `HSET chat:active`（发送视为活跃）。
6. 管道成功即返回 201。**此时消息已在 Redis 热窗口可见，尚未写 MySQL。**

**归档时机**

- 后台 `ArchiveWorker` 每轮 `BRPOPLPUSH pending → processing` 取 1 条，再用 `RPOPLPUSH` 最多凑 50 条；
- `INSERT IGNORE INTO messages` 批量写入，`idempotency_key` 唯一；
- 写库成功后才从 processing 删除；失败保留在 processing，2 秒后重试；进程被杀则启动时把 processing 全部搬回 pending。

**失败分支**

- Redis 写管道失败：删除刚写入的限流标记（避免误锁用户），返回 503。
- 归档写库失败：消息留在 processing，页面显示降级提示；MySQL 恢复后自动追平。
- 进程在返回 201 后、写 MySQL 前被杀：消息仍在 Redis 队列（若 Redis 也崩溃则丢失，窗口见 `docs/consistency.md`）。

---

## 路径 3：读热消息

**触发**：进入聊天室或前端每 2 秒轮询 `/api/messages/hot?limit=20`。

1. 视图层校验会话。
2. 实时服务层执行 `LRANGE chat:hot 0 19`（新到旧），解析 JSON。
3. 同时 `SMEMBERS chat:online` + `HGETALL chat:active`，过滤超时成员，返回在线列表与人数。
4. 前端按 `sent_at` 升序渲染（最早在上、最新在下），并用幂等键去重。

**为空时的回源（Cache-Aside）**

- 若热窗口为空：`SELECT ... FROM messages ORDER BY id DESC LIMIT 200`；
- 申请回填锁 `SET chat:hot:backfill:lock 1 NX EX 5`；
- 再确认热窗口仍为空，`DEL chat:hot` 后按“新到旧”`RPUSH` 最多 200 条，`LTRIM 0 199`；
- 只回填最近 200 条，绝不把全量历史灌回内存。

**失败分支**

- MySQL 不可用且热窗口为空：返回空消息列表 + 降级标记，页面显示提示，不返回 500。
- Redis 不可用：接口 503，前端显示“连接中断，正在重试”。

---

## 路径 4：读历史消息

**触发**：点击“加载更早消息”（每页 20 条）。

1. 前端取当前已渲染的最早消息：
   - 若该消息已有 `db_id` → 传 `before_id`；
   - 否则（热消息只有幂等键）→ 传 `before_key`。
2. 服务端若收到 `before_key`，先 `SELECT id FROM messages WHERE idempotency_key = ?` 解析为主键游标；
   - 解析不到（消息仍在归档）→ 返回 409“该消息仍在归档中，请稍后再试”。
3. `SELECT ... FROM messages WHERE id < {before_id} ORDER BY id DESC LIMIT 21`。
4. 返回前 20 条，多取的 1 条用于判断 `has_more`；`has_more=false` 时前端显示“已经是最早的消息了”。

**为什么不能走缓存**

- 历史是冷数据，量随使用线性增长，缓存全量会挤占热窗口并造成内存不可控；
- 历史查询天然低频，MySQL 主键游标 + 覆盖索引即可满足；
- 走缓存还会引入“缓存与归档进度不一致”的额外一致性问题。

**失败分支**

- MySQL 不可用：返回 503“历史消息暂不可用（MySQL 降级中）”，页面提示，热消息仍可收发。

---

## 路径 5：在线用户与登出

**在线判定**

- 登录、发送、心跳都会 `SADD chat:online {nick}` 并 `HSET chat:active {nick} {now}`；
- 前端每 60 秒调用 `/api/heartbeat`，服务端刷新活跃时间；
- `OnlineSweeper` 每 30 秒扫描：`now - active > 600s` 的成员从 `online` 移除、`active` 删除；
- 读在线列表时也会惰性清理超时成员，保证展示准确。

**登出**

1. 视图层读取 Cookie 令牌；
2. 实时服务层 `DEL chat:session:{token}`、`SREM chat:sessions:{nick} {token}`；
3. `SREM chat:online {nick}`、`HDEL chat:active {nick}`；
4. 持久服务层写审计 `logout`（失败忽略）；
5. 视图层删除 Cookie，302 回登录页。

**失败分支**

- 令牌已过期：`current_user` 返回 None，页面跳回登录页；
- Redis 不可用：登出仍删除本地 Cookie，审计写失败只记录日志；
- 10 分钟无活动被剔除在线集合，但 30 分钟内的令牌仍有效；用户下次请求会自动重新上线。

---

## 路径 6：故障分支

### 6.1 MySQL 停机

| 现象 | 处理 |
| --- | --- |
| 健康探测失败 | `HealthMonitor` 每 3 秒 ping，失败则 `SET chat:mysql:down 1 EX 10`，页面顶部显示降级提示 |
| 登录 | Redis 正常则放行；账号写入失败 → 昵称进入 `chat:account:pending`，恢复后补建 |
| 发送消息 | 完全不受影响（只写 Redis）；消息在 pending/processing 队列积压 |
| 读热消息 | 热窗口有数据则正常；为空时回源失败 → 返回空列表 + 降级标记 |
| 读历史 | 返回 503，前端提示“历史消息暂不可用” |
| 恢复 | 健康探测成功后删除降级标记；归档 Worker 自动追平积压；对账差异为 0 |

现场演示：停掉 MySQL 服务 → 刷新页面看到降级提示 → 仍可发送并看到新消息 → 重启 MySQL → 队列消化、历史恢复。

### 6.2 Redis 被清空

| 影响 | 恢复 |
| --- | --- |
| 会话、在线、限流标记丢失 | 用户需重新登录；在线集合自然重建 |
| 昵称集合丢失 | `python scripts/rebuild_redis.py` 从账号表全量重建 |
| 热窗口丢失 | 同一脚本从消息表最近 200 条重建 |
| 归档队列丢失 | 队列中尚未落库的消息无法恢复，属于允许的丢失窗口（见一致性文档） |

重建脚本执行后立即对账：昵称集合差异、热窗口消息在 MySQL 缺失数均应为 0。

### 6.3 发送后进程被杀

- 消息已进入 Redis 的 `archive:pending`/`archive:processing`；
- 重启后 Worker 先把 processing 搬回 pending，再继续消费；
- 若 Redis 同时崩溃且未开启持久化，最多丢失“已返回 201 但尚未落库”的消息，窗口量化为队列长度（默认批量 50 条 + 1 秒轮询）。

### 6.4 归档中断

- 写库异常：消息保留在 processing，指数退避式 2 秒重试；
- 幂等键唯一：重复投递被 `INSERT IGNORE` 丢弃；
- 长时间中断：`reconcile.py` 把“热窗口有、MySQL 无且不在队列”的消息列为错误，便于人工补写。