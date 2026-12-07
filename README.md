# 用 Redis 开发一个聊天室网站（项目一）

面向 50 人以内团队的内部聊天室。用户输入昵称即可进入，页面展示最近消息与在线人数；
同一昵称 120 秒内不能重复发送相同内容；内存中的热数据量可控（最多 200 条），
更早的消息仍可分页翻查；Redis 或服务重启后历史消息不丢失。

本项目是《酒店卡口基于 NoSQL 数据库检索技术项目实践》**项目一**的完整实现。

## 一、技术栈与架构

| 项 | 内容 |
| --- | --- |
| 语言 / 框架 | Python 3.8+、Flask 2.x、Jinja2 |
| 权威持久层 | MySQL 8.0（InnoDB、utf8mb4），驱动 PyMySQL |
| 实时缓存层 | Redis 5.0+，驱动 redis-py |
| 架构类型 | 分层单体 + 旁路缓存（Cache-Aside）+ 热冷分层存储（Hot-Cold Tiering） |
| 写入模型 | 请求只写 Redis，归档 Worker 写后异步批量落 MySQL |

```
浏览器（Jinja2 页面 / 原生 JS）
        │  Cookie + JSON
        ▼
Flask 路由 / 视图层（只做渲染、Cookie、表单校验提示）
        │
        ▼
实时服务层 RealtimeService ──► Redis（热窗口 200 条、会话、在线、限流标记）
        │
        ▼
持久服务层 PersistentService ──► MySQL（账号、消息、审计）
        ▲
        │ 批量幂等归档
ArchiveWorker（BRPOPLPUSH 可靠队列）
```

完整架构图、层职责与硬性约束落实见 [docs/architecture.md](docs/architecture.md)。

## 二、目录结构

```
.
├── README.md
├── requirements.txt
├── .env.example
├── .gitignore
├── run.py                     # 启动入口
├── sql/
│   └── init.sql               # 建库建表脚本（可直接执行）
├── src/
│   ├── app.py                 # 应用工厂：装配存储、服务、路由、后台线程
│   ├── config.py              # 环境变量配置
│   ├── db/
│   │   ├── mysql.py           # MySQL 连接池
│   │   └── redis_client.py    # Redis 连接池
│   ├── services/
│   │   ├── keys.py            # Redis key 统一登记
│   │   ├── realtime.py        # 实时服务层
│   │   ├── persistent.py      # 持久服务层
│   │   ├── archive.py         # 写后异步归档 Worker
│   │   ├── health.py          # MySQL 健康探测 / 在线清理
│   │   └── errors.py
│   └── views/
│       ├── auth.py            # 登录 / 登出
│       ├── chat.py            # 页面与 JSON 接口
│       └── helpers.py
├── templates/                 # Jinja2 模板
├── static/                    # CSS / 前端脚本
├── scripts/                   # 造数、重建、对账、并发与时延测试
└── docs/                      # 架构、数据流、数据模型、一致性、测试报告
```

## 三、运行步骤

### 1. 准备 MySQL 与 Redis

```bash
# MySQL 8.0：执行建库建表脚本（cmd / Git Bash）
mysql -uroot -p < sql/init.sql

# PowerShell 不支持 < 重定向，改用：
Get-Content sql/init.sql -Raw | mysql -uroot -p

# Redis 5.0：确认服务已启动
redis-cli ping        # 期望输出 PONG
```

### 2. 创建虚拟环境并安装依赖

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

### 3. 配置环境变量

```bash
# Windows
copy .env.example .env
# PowerShell
Copy-Item .env.example .env
# macOS / Linux
cp .env.example .env
```

按本机情况修改 `.env` 中的 `MYSQL_PASSWORD` 等字段。`.env` 已被 `.gitignore` 忽略，禁止提交真实口令。

### 4. 启动

```bash
python run.py
```

浏览器访问 <http://127.0.0.1:5000>，输入昵称进入聊天室。

### 5. 可选：造数与验证

```bash
python scripts/seed.py --count 300          # 造 300 条消息，热窗口仍为 200
python scripts/reconcile.py                 # 两库对账
python scripts/rebuild_redis.py             # 清空 Redis 后重建并核对差异
python scripts/concurrency_test.py          # 并发昵称唯一 / 限流 / 热窗口
python scripts/latency_test.py              # 发送 P95 与归档时延
```

## 四、功能与验收对照

| 编号 | 需求 | 实现位置 | 验收判据 |
| --- | --- | --- | --- |
| F1 | 昵称登录 1–32 位，重复拒绝 | `RealtimeService.login` + `accounts` 主键 | 10 并发同名登录仅 1 成功，账号表 1 行（`scripts/concurrency_test.py`） |
| F2 | 30 分钟无操作重新登录 | 会话令牌 TTL 1800s，每次请求滑动续期 | 删除令牌后访问 `/chat` 跳回登录页 |
| F3 | 进入聊天室显示最近 20 条 | `/api/messages/hot` + `chat.js` | 先造 30 条再进入，首屏 20 条 |
| F4 | 单条 ≤500 字，120 秒内重复内容拒绝 | `send_message` 的 `SET NX EX` 原子限流 | 第二次发送返回 429 并提示剩余秒数 |
| F5 | 在线人数与列表，登出消失，10 分钟无活动离线 | `online` 集合 + `active` 哈希 + 清理线程 | 双窗口进出验证 |
| F6 | 历史每页 20 条，向前翻页 | MySQL 主键游标分页 | 连续翻 3 页不重不漏，最早页有提示 |
| F7 | 热窗口 ≤200，更早消息只从 MySQL 查 | `LTRIM 0 199` | 发 300 条后 `LLEN ≤ 200`，历史可查 |
| N1 | 并发正确性 | Redis 原子命令 + 登录锁 | `scripts/concurrency_test.py` 写入 `docs/test-report.md` |
| N2 | 发送 P95 ≤100ms 且不随历史量增长 | 只写 Redis | `scripts/latency_test.py` 前后对比 |
| N3 | 落库时延 ≤3s | 归档 Worker | 对账查询 `archived_at - sent_at` |
| N4 | 清空 Redis 可重建且差异为 0 | `scripts/rebuild_redis.py` | 重建后对账差异 0 |

## 五、六条数据流向（摘要）

1. **登录**：表单 → 登录锁 `SET NX` → 昵称集合占位 → 签发令牌写 Redis → MySQL 账号落库与审计；MySQL 故障时降级放行并排队补写。
2. **发送消息**：限流 `SET NX EX 120` → `LPUSH hot` + `LTRIM` + `LPUSH` 归档队列 → 立即返回 201。
3. **读热消息**：`LRANGE hot 0 19`；为空才回源 MySQL 最近 200 条并回填。
4. **读历史**：只走 MySQL，`WHERE id < before_id ORDER BY id DESC LIMIT 21`。
5. **在线与登出**：`online` 集合 + `active` 哈希；登出删除令牌、在线成员与活跃时间。
6. **故障分支**：MySQL 停机降级放行并显示提示；Redis 清空后脚本重建昵称集合与热窗口。

每条路径的触发动作、组件、存储与失败分支详见 [docs/data-flow.md](docs/data-flow.md)。

## 六、数据模型与一致性

- 表结构、Redis key 清单：见 [docs/data-model.md](docs/data-model.md)
- 旁路缓存/写后异步的旧数据窗口、丢失窗口、重建与降级：见 [docs/consistency.md](docs/consistency.md)
- 测试方法与结果：见 [docs/test-report.md](docs/test-report.md)

## 七、架构硬性约束落实

| 约束 | 落实方式 |
| --- | --- |
| A1 视图层不得直连存储 | `templates/` 与 `static/` 不含任何存储调用；路由只调用 service |
| A2 判断+写入必须单条命令 | 昵称并发用 `SET login_lock NX` 互斥；限流用 `SET spam NX EX`；回填用 `SET backfill_lock NX` |
| A3 Redis 不是唯一数据源 | 账号、消息、审计均在 MySQL；Redis 仅存可重建或可丢弃状态（见 key 清单） |
| A4 说明为什么不能只用 Redis | 见 [docs/consistency.md](docs/consistency.md) 的对比结论 |

## 八、Trae 使用与 GitHub 交付

- 全部编码、运行与调试在 Trae 内置终端完成；提交使用源代码管理面板。
- 建议提交历史（至少 6 次，带前缀）：
  1. `feat: 初始化 Flask 工程与双库连接`
  2. `feat: 实现昵称登录、会话与在线状态`
  3. `feat: 实现消息发送、热窗口与重复内容限流`
  4. `feat: 实现写后异步归档与历史分页`
  5. `feat: 实现 MySQL 降级与 Redis 重建脚本`
  6. `test: 补充并发、时延与对账脚本`
  7. `docs: 完善架构、数据流与测试报告`
- 仓库命名：`24hcip大数据卓越本科1班-2024103051111-黎文杰-chatroom`
- 提交前确认 `.env`、`*.rdb`、日志与虚拟环境未入库。