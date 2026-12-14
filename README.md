# astrbot_plugin_db_sync

> AstrBot 插件：把本地所有插件的 SQLite 数据库**实时同步**到外部 MySQL 8.0
>
> 触发器 + 同步队列毫秒级捕获变更 · 全表自动建表 · 断线重连本地优先 · Web 控制面板

---

## ✨ 功能特性

- **实时增量同步**：为每张表安装 SQLite 触发器（INSERT / UPDATE / DELETE），变更毫秒级进入同步队列并推送到 MySQL
- **自动发现**：自动扫描 7 个数据库、55 张表，无需手动配置表清单
- **全量同步**：启动时自动全量推送（批量 upsert 加速），也支持手动一键全量 / 单库同步
- **自动建表**：MySQL 端自动 `CREATE TABLE`、自动补缺失列、自动修复异常 schema
- **本地优先**：冲突时本地数据覆盖 MySQL（`INSERT ... ON DUPLICATE KEY UPDATE`，幂等安全）
- **断线容错**：MySQL 不可用时变更积压在本地队列，恢复后自动补推；重连指数退避（30→60→90→120s），失败静默不刷屏
- **坏数据保护**：单条事件失败重试 3 次后自动放弃并记录，防止无限重试
- **Web 控制面板**：运行状态 / MySQL 配置 / 操作区 / 同步详情表格（带单表同步按钮）/ 实时日志
- **双端配置同步**：面板保存 ↔ 插件设置页共享同一配置
- **自动同步开关**：连接后自动同步，可一键暂停 / 恢复

## 📦 安装

1. 将本插件放入 AstrBot 数据目录：

```text
<data>/plugins/astrbot_plugin_db_sync/
```

2. 安装依赖（AstrBot 一般会自动安装，也可手动）：

```bash
pip install pymysql cryptography
```

3. 在 MySQL 中**先建好目标库**（表会自动创建）：

```sql
CREATE DATABASE astrbot_sync DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
```

4. 重启 AstrBot，在 Dashboard → 插件设置或插件页面里填好 MySQL 连接信息即可。

## ⚙️ 配置项

| 配置项 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `auto_sync` | bool | `true` | 连接数据库后自动开启同步（关闭后需在面板手动开启） |
| `mysql_host` | text | `127.0.0.1` | MySQL 服务器地址 |
| `mysql_port` | text | `3306` | MySQL 端口 |
| `mysql_user` | text | `root` | MySQL 用户名 |
| `mysql_password` | text | *(空)* | MySQL 密码 |
| `mysql_database` | text | `astrbot_sync` | 目标数据库名（需先建好，表自动创建） |

## 🗄️ 同步范围

| 前缀 | 数据库文件 | 说明 |
|---|---|---|
| `d4` | `data_v4.db` | AstrBot 主库 |
| `cc` | `plugin_data/astrbot_plugin_cost_control/supplement.db` | 成本控制 |
| `gp` | `plugin_data/astrbot_plugin_gamepush/gamepush.sqlite3` | 游戏推送 |
| `am` | `plugin_data/astrbot_plugin_angel_memory/pmemory/store.sqlite3` | 天使记忆 |
| `ah` | `plugin_data/astrbot_plugin_angel_heart/caption_cache.db` | 天使之心 |
| `sm` | `plugin_data/astrbot_plugin_angel_memory/memory_center/index/simple_memory.db` | 记忆索引 |
| `kb` | `knowledge_base/kb.db` | 知识库 |

- MySQL 端表名格式：`<前缀>_<原表名>`，例如 `d4_conversations_v3`
- **向量库不同步**（如 `vectors.sqlite3`）
- 每个库会写入一张 `_sync_queue` 同步队列表（已同步记录自动清理）

## 🖥️ Web 控制面板

Dashboard → 插件 → **数据库同步** 页面：

- 📊 状态卡片：运行状态 / MySQL 连接 / 队列积压 / 已推送 / 失败 / 监控范围
- ⚙️ MySQL 连接配置：测试连接 / 保存配置
- 🔧 操作区：自动同步开关 / 重启引擎 / 全量同步所有 / 重载配置
- 📋 同步详情：每个库的插件名称、前缀、表数、状态、**单库同步按钮**
- 📝 最近日志

## 🤖 聊天指令

| 指令 | 说明 |
|---|---|
| `/dbsync` | 查看同步状态 |
| `/dbsync_restart` | 重启同步引擎 |
| `/dbsync_resync` | 重新全量同步（本地覆盖 MySQL） |
| `/dbsync_reload` | 重新加载配置 |

另提供 LLM 工具 `db_sync_status`，对话中可直接询问同步状态。

## 📡 Web API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/astrbot_plugin_db_sync/overview` | 状态总览（含各库详情） |
| GET | `/astrbot_plugin_db_sync/config` | 读取 MySQL 配置 |
| POST | `/astrbot_plugin_db_sync/config` | 保存 MySQL 配置 |
| POST | `/astrbot_plugin_db_sync/test_connection` | 测试 MySQL 连接 |
| POST | `/astrbot_plugin_db_sync/sync_table` | 同步指定库（`{"prefix": "kb"}`） |
| POST | `/astrbot_plugin_db_sync/sync_all` | 全量同步（后台执行） |
| POST | `/astrbot_plugin_db_sync/restart` | 重启引擎 |
| POST | `/astrbot_plugin_db_sync/toggle_auto_sync` | 开关自动同步 |

完整路径前缀：`/api/v1/plugins/extensions`，认证使用 Dashboard 登录态（JWT / Cookie）。

## 🔧 MySQL 端注意事项

- **字符集**：建库时使用 `utf8mb4`，表默认 `utf8mb4_unicode_ci`
- **Docker 环境连接被拒（错误 1130）**：AstrBot 跑在 Docker 里时，需在 MySQL 开放容器网段权限：

```sql
CREATE USER '同步用户'@'172.17.0.%' IDENTIFIED BY '密码';
GRANT ALL PRIVILEGES ON 数据库名.* TO '同步用户'@'172.17.0.%';
FLUSH PRIVILEGES;
```

- **主键要求**：有 `id` 列的表以 `id` 为 MySQL 主键（`BIGINT NOT NULL`）；无 `id` 列的表使用行号标识

## ⚠️ 已知边界

- **运行期新建的表**不会自动纳入同步，需执行 `/dbsync_restart`（或面板重启引擎）重新扫描
- 同步策略为**本地优先**：本地 SQLite 是唯一事实来源，MySQL 端的直接修改会被本地覆盖
- 大字段（BLOB/TEXT）全量同步，超大库首次全量同步耗时视网络而定（批量 upsert 已加速）

## 📄 License

MIT
