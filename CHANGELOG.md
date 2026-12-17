# 更新日志

## v1.3.0 (2026-12-17)

### 🐛 重大修复
- **修复 WITHOUT ROWID 表触发器破坏业务**：对无 `id` 列的表错误使用 `OLD.rowid` 标识行，导致 `WITHOUT ROWID` 表（如 angel_memory 的 `record_tags`）在删除/更新时报 `SQLite: no such column: OLD.rowid`，**连带破坏 angel_memory 等插件的正常写入**
- **行标识三级策略**：`id` 列 > 真实主键（多列拼接 `record_id|tag_id`）> `rowid` 兜底（落 `_sync_rowid` 列）
- **MySQL 端主键与行标识策略一致**：无 `id` 表按真实主键建主键，顺带修复此类表的 upsert 幂等失效与删除不生效问题
- 旧表主键与新策略不符时自动重建（本地优先，全量重新灌入）
- 目标表不存在（1146）时自动建表并重试，不丢事件

## v1.2.0 (2026-12-17)

### 🔧 代码规范与性能
- 日志统一从 `astrbot.api` 导入（移除 `logging.getLogger` / 未使用的 `import logging`）
- **MySQL 同步 IO 全部移入线程池**（`asyncio.to_thread`，共 19 处调用点），不再阻塞事件循环：`connect` / `ensure_connection` / `ensure_table` / `upsert_row(s)` / `delete_row` / `commit` / `rollback` / `disconnect`

## v1.1.0 (2026-12-15)

### ✨ 功能与元数据
- 视图标题显示为「数据库同步」（不再显示目录名 `dashboard`）
- 要求 AstrBot `>= 4.25.5`（PEP 440 版本范围校验）
- 作者署名更新为 `cnxiaodoubi`

### 🐛 修复
- `mysql_port` 空值容错（配置留空不崩溃）
- 自动同步开关与插件设置双向联动（面板 ↔ 设置页任一处修改即时同步）
- 保存配置后自动重启引擎，新配置立即生效
- 连接失败统一退避（30→60→90→120s），日志只报前 3 次，不再刷屏
- 自动刷新不再覆盖正在编辑的 MySQL 配置表单
- `id` 主键按 SQLite 实际类型映射（TEXT 主键表可用，VARCHAR(191)）
- 面板开关开启走完整启动流程（建表+全量+触发器），防止向未建表推送（1146）
- 失败事件重试 3 次后自动放弃，防止坏数据无限重试

## v0.1.0 (2026-12-15)

### ✨ 初始功能
- SQLite → MySQL 实时同步：触发器 + 同步队列，毫秒级捕获 INSERT/UPDATE/DELETE
- 自动发现 7 库 55 表，表名前缀区分（d4/cc/gp/am/ah/sm/kb），向量库不同步
- 全量同步（批量 upsert 加速）+ 单库同步
- MySQL 自动建表、补列、schema 自动修复
- 本地优先覆盖（`INSERT ... ON DUPLICATE KEY UPDATE` 幂等）
- 断线重连指数退避，本地队列积压补推
- Web 控制面板（状态/配置/操作/同步详情/日志）
- 8 个 Web API + 聊天指令（`/dbsync` 等）+ LLM 工具
- 自动同步开关（配置双端同步）
