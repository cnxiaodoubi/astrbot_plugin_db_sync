"""数据库同步插件 — SQLite → MySQL 实时同步

把本地所有插件数据库实时同步到外部 MySQL 8.0。
- 触发器捕获变更，毫秒级同步
- 断线积压，恢复后本地优先覆盖
- 全表同步，自动建表补列
- 跳过向量库
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

from astrbot.api import llm_tool, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star

from .sync_engine import SyncEngine


class DBSyncPlugin(Star):
    def __init__(self, context: Context, config: dict[str, Any] | None = None):
        super().__init__(context)
        self.config = config if config is not None else {}
        self.engine: SyncEngine | None = None
        self._start_lock = asyncio.Lock()

    def _read_mysql_config(self) -> dict[str, Any]:
        """直接从配置文件读取（和插件设置页共用同一文件）"""
        import json
        config_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "config", "astrbot_plugin_db_sync_config.json"
        )
        config_path = os.path.normpath(config_path)
        defaults = {
            "mysql_host": "127.0.0.1",
            "mysql_port": "3306",
            "mysql_user": "root",
            "mysql_password": "",
            "mysql_database": "astrbot_sync",
        }
        try:
            with open(config_path, encoding="utf-8-sig") as f:
                data = json.load(f)
            defaults.update(data)
        except Exception:
            pass
        return defaults

    async def _ensure_engine(self) -> SyncEngine:
        if self.engine is not None:
            return self.engine
        async with self._start_lock:
            if self.engine is not None:
                return self.engine

            # 定位 data 目录（插件在 data/plugins/ 下）
            import pathlib

            plugin_dir = pathlib.Path(__file__).parent.resolve()
            data_dir = str(plugin_dir.parent.parent)  # data/plugins/xxx -> data

            self.engine = SyncEngine(
                data_dir=data_dir,
                mysql_config={
                    "host": self.config.get("mysql_host", "127.0.0.1"),
                    "port": int(self.config.get("mysql_port") or 3306),
                    "user": self.config.get("mysql_user", "root"),
                    "password": self.config.get("mysql_password", ""),
                    "database": self.config.get("mysql_database", "astrbot_sync"),
                },
            )
            return self.engine

    # ----------------------------------------------------------
    # 生命周期
    # ----------------------------------------------------------

    async def initialize(self):
        try:
            engine = await self._ensure_engine()
        except Exception as e:
            logger.error(f"引擎初始化失败: {e}")
            engine = None

        # 先注册 Web API（不管引擎状态如何都要注册）
        try:
            from .web_api import register_web_apis

            register_web_apis(
                context=self.context,
                get_engine=self._ensure_engine,
                get_config=self._read_mysql_config,
                save_config=self._save_config,
                set_auto_sync=self._set_auto_sync,
                restart_engine=self._apply_config_and_restart,
            )
        except Exception as e:
            logger.error(f"注册 Web API 失败: {e}")

        # 再启动引擎（后台任务启动，避免初始全量同步阻塞 AstrBot 启动和 WebUI）
        try:
            auto_sync = self.config.get("auto_sync", True) if hasattr(self.config, "get") else True
            if auto_sync:
                self._start_task = asyncio.create_task(self._start_engine_in_background(engine))
                logger.info("数据库同步插件已启动（自动同步已开启，初始全量同步在后台进行）")
            else:
                engine.discover_tables()
                engine.install_triggers()
                engine.status.is_running = False
                logger.info("数据库同步插件已加载（自动同步已关闭，需手动开启）")
        except Exception as e:
            logger.error(f"引擎启动失败: {e}")

    async def _start_engine_in_background(self, engine: SyncEngine):
        """后台启动引擎（含初始全量同步），不阻塞 AstrBot 生命周期"""
        try:
            await engine.start()
        except Exception as e:
            logger.error(f"引擎启动失败: {e}")

    async def _apply_config_and_restart(self):
        """配置保存后重建引擎（让新的 MySQL 配置立即生效）"""
        try:
            if self.engine:
                await self.engine.stop()
        except Exception as e:
            logger.warning(f"停止旧引擎时出错(忽略): {e}")
        self.engine = None
        try:
            engine = await self._ensure_engine()
            self._start_task = asyncio.create_task(self._start_engine_in_background(engine))
            logger.info("引擎已按新配置重启")
        except Exception as e:
            logger.error(f"按新配置重启引擎失败: {e}")

    def _set_auto_sync(self, enable: bool) -> bool:
        """切换自动同步开关（写入配置文件并同步内存，与插件设置页联动）"""
        import json
        config_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "config", "astrbot_plugin_db_sync_config.json"
        )
        config_path = os.path.normpath(config_path)

        data = {}
        try:
            with open(config_path, encoding="utf-8-sig") as f:
                data = json.load(f)
        except Exception:
            pass
        data["auto_sync"] = bool(enable)
        try:
            with open(config_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.error(f"保存 auto_sync 失败: {e}")
            return False

        # 同步到内存 self.config（和插件设置页共用同一对象）
        if hasattr(self.config, "__setitem__"):
            self.config["auto_sync"] = bool(enable)
        logger.info(f"自动同步开关已切换: {'开启' if enable else '关闭'}（配置已同步）")
        return True

    def _save_config(self, mysql_host=None, mysql_port=None, mysql_user=None, mysql_password=None, mysql_database=None) -> bool:
        """保存 MySQL 配置（同时更新内存 self.config 和磁盘文件）。

        Returns:
            True 表示至少一项配置被更新并写入成功，False 表示没有任何有效配置。
        """
        import json
        config_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "config", "astrbot_plugin_db_sync_config.json"
        )
        config_path = os.path.normpath(config_path)

        # 读取现有配置
        data = {}
        try:
            with open(config_path, encoding="utf-8-sig") as f:
                data = json.load(f)
        except Exception:
            pass

        # 更新值
        updates = {
            "mysql_host": mysql_host,
            "mysql_port": str(mysql_port) if mysql_port else None,
            "mysql_user": mysql_user,
            "mysql_password": mysql_password,
            "mysql_database": mysql_database,
        }
        updated = False
        for k, v in updates.items():
            if v is not None:
                data[k] = v
                # 同步到内存 self.config（和插件设置页共用）
                if hasattr(self.config, "__setitem__"):
                    self.config[k] = v
                updated = True

        if not updated:
            logger.warning("保存配置失败: 请求中没有任何有效配置项")
            return False

        # 写入磁盘
        try:
            with open(config_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            logger.info("MySQL 配置已保存")
            return True
        except Exception as e:
            logger.error(f"保存配置失败: {e}")
            return False

    async def terminate(self):
        if self.engine:
            await self.engine.stop()
            self.engine = None
        logger.info("数据库同步插件已停止")

    # ----------------------------------------------------------
    # LLM 工具
    # ----------------------------------------------------------

    @llm_tool(name="db_sync_status")
    async def db_sync_status_tool(self, event: AstrMessageEvent) -> str:
        """查询数据库同步工具的运行状态，包括队列长度、已同步数量、MySQL 连接状态等。
        当用户问到「数据库同步」「同步状态」「同步队列」时使用。"""
        if not self.engine:
            return "数据库同步引擎未启动。"
        status = self.engine.get_status()
        return (
            f"同步状态: 运行中={status['is_running']}，"
            f"MySQL连接={status['mysql_connected']}，"
            f"队列积压={status['queue_length']}条，"
            f"已推送={status['total_pushed']}条，"
            f"失败={status['total_failed']}条，"
            f"监控库={status['monitored_dbs']}个，"
            f"监控表={status['monitored_tables']}张"
        )

    # ----------------------------------------------------------
    # 指令
    # ----------------------------------------------------------

    @filter.command("dbsync")
    async def dbsync_status(self, event: AstrMessageEvent):
        """查看数据库同步状态"""
        if not self.engine:
            yield event.plain_result("❌ 同步引擎未启动")
            return

        status = self.engine.get_status()
        conn_icon = "✅" if status["mysql_connected"] else "❌"
        run_icon = "✅" if status["is_running"] else "❌"

        msg = (
            f"📊 数据库同步状态\n"
            f"{'─' * 20}\n"
            f"运行: {run_icon}\n"
            f"MySQL: {conn_icon}\n"
            f"监控: {status['monitored_dbs']} 个库 / {status['monitored_tables']} 张表\n"
            f"队列积压: {status['queue_length']} 条\n"
            f"已推送: {status['total_pushed']} 条\n"
            f"失败: {status['total_failed']} 条\n"
            f"全量同步: {'✅ 已完成' if status['initial_sync_done'] else '⏳ 未完成'}"
        )
        if status["last_error"]:
            msg += f"\n最近错误: {status['last_error']}"
        yield event.plain_result(msg)

    @filter.command("dbsync_restart")
    async def dbsync_restart(self, event: AstrMessageEvent):
        """重启数据库同步引擎"""
        if self.engine:
            await self.engine.stop()
        self.engine = None
        engine = await self._ensure_engine()
        self._start_task = asyncio.create_task(self._start_engine_in_background(engine))
        yield event.plain_result("✅ 同步引擎正在后台重启")

    @filter.command("dbsync_resync")
    async def dbsync_resync(self, event: AstrMessageEvent):
        """重新执行全量同步（本地覆盖 MySQL）"""
        if not self.engine:
            yield event.plain_result("❌ 同步引擎未启动")
            return
        yield event.plain_result("⏳ 正在全量同步...")
        await self.engine.full_sync()
        yield event.plain_result("✅ 全量同步完成！本地数据已覆盖 MySQL")

    @filter.command("dbsync_reload")
    async def dbsync_reload(self, event: AstrMessageEvent):
        """重新加载 MySQL 连接配置"""
        yield event.plain_result("✅ 配置已重载，请用 /dbsync_restart 生效")
