"""数据库同步 Web API — 为前端面板提供接口

handler 签名：async def handler(**kwargs)，POST body 用 `from quart import request` 读取。
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

from astrbot.api import logger


def register_web_apis(
    context, get_engine, get_config, save_config, set_auto_sync=None, restart_engine=None
):
    """注册所有 Web API 路由"""

    async def overview(**kwargs):
        try:
            engine = await get_engine()
            config = get_config()
            status = engine.get_status()
        except Exception as e:
            return {"status": "error", "message": str(e)}

        databases = []
        try:
            from .sync_engine import SYNC_DATABASES

            name_map = {
                "data_v4.db": "主库(AstrBot)",
                "plugin_data/astrbot_plugin_cost_control/supplement.db": "成本控制",
                "plugin_data/astrbot_plugin_gamepush/gamepush.sqlite3": "游戏推送",
                "plugin_data/astrbot_plugin_angel_memory/pmemory/store.sqlite3": "天使记忆",
                "plugin_data/astrbot_plugin_angel_heart/caption_cache.db": "天使之心",
                "plugin_data/astrbot_plugin_angel_memory/memory_center/index/simple_memory.db": "记忆索引",
                "knowledge_base/kb.db": "知识库",
            }
            for rel_path, tables in engine._db_table_names.items():
                prefix = SYNC_DATABASES.get(rel_path, {}).get("prefix", "")
                databases.append({
                    "name": name_map.get(rel_path, rel_path),
                    "db_file": os.path.basename(rel_path),
                    "prefix": prefix,
                    "table_count": len(tables),
                    "status": "ok",
                })
        except Exception as e:
            logger.error(f"构建详情表失败: {e}")

        logs = []
        if status.get("last_error"):
            logs.append({"time": time.strftime("%H:%M:%S"), "level": "error", "message": status["last_error"]})

        return {
            "status": {
                "is_running": status["is_running"],
                "mysql_connected": status["mysql_connected"],
                "queue_length": status["queue_length"],
                "total_pushed": status["total_pushed"],
                "total_failed": status["total_failed"],
                "initial_sync_done": status["initial_sync_done"],
                "monitored_tables": status["monitored_tables"],
                "monitored_dbs": status["monitored_dbs"],
                "auto_sync": bool(config.get("auto_sync", True)),
            },
            "databases": databases,
            "config": config,
            "logs": logs,
        }

    async def get_config_api(**kwargs):
        return get_config()

    async def save_config_api(**kwargs):
        logger.info(f"save_config_api 被调用, kwargs={kwargs}")
        try:
            from astrbot.api.web import request

            data = await request.json(default={})
            logger.info(f"收到保存请求: {list(data.keys()) if data else 'empty'}")
        except Exception as e:
            logger.warning(f"读取请求体失败: {e}")
            data = {}
        if not isinstance(data, dict) or not data:
            logger.warning("保存配置失败: 请求体为空")
            return {"ok": False, "message": "未收到配置数据（请求体为空）"}
        try:
            ok = save_config(
                mysql_host=data.get("mysql_host"),
                mysql_port=data.get("mysql_port"),
                mysql_user=data.get("mysql_user"),
                mysql_password=data.get("mysql_password"),
                mysql_database=data.get("mysql_database"),
            )
            if not ok:
                return {"ok": False, "message": "没有可保存的有效配置项"}
            logger.info("配置保存成功")
            # 配置变更后自动重启引擎，让新配置立即生效
            if restart_engine is not None:
                try:
                    await restart_engine()
                except Exception as e:
                    logger.warning(f"保存后自动重启引擎失败(可手动重启): {e}")
            return {"ok": True, "message": "配置已保存"}
        except Exception as e:
            logger.error(f"保存配置异常: {e}")
            return {"ok": False, "message": f"保存失败: {e}"}

    async def test_connection(**kwargs):
        try:
            from astrbot.api.web import request

            data = await request.json(default={})
        except Exception:
            data = {}
        from .sync_engine import MySQLWriter
        writer = MySQLWriter(
            host=data.get("mysql_host", "127.0.0.1"),
            port=int(data.get("mysql_port") or 3306),
            user=data.get("mysql_user", "root"),
            password=data.get("mysql_password", ""),
            database=data.get("mysql_database", "astrbot_sync"),
        )
        ok = await asyncio.to_thread(writer.connect)
        if ok:
            await asyncio.to_thread(writer.disconnect)
            return {"ok": True, "message": "MySQL 连接成功！"}
        return {"ok": False, "message": "MySQL 连接失败，请检查配置"}

    async def sync_table(**kwargs):
        try:
            from astrbot.api.web import request

            data = await request.json(default={})
        except Exception:
            data = {}
        prefix = data.get("prefix", "")
        engine = await get_engine()
        from .sync_engine import SYNC_DATABASES
        target_rel = None
        for rel_path, cfg in SYNC_DATABASES.items():
            if cfg.get("prefix") == prefix:
                target_rel = rel_path
                break
        if not target_rel:
            return {"ok": False, "message": f"未找到前缀 {prefix}"}
        await engine._full_sync_single_db(target_rel)
        return {"ok": True, "message": f"{prefix} 同步完成！"}

    async def sync_all(**kwargs):
        engine = await get_engine()

        async def _run_full_sync():
            try:
                await engine.full_sync()
            except Exception as e:
                logger.error(f"全量同步任务异常: {e}")

        asyncio.create_task(_run_full_sync())
        return {"ok": True, "message": "全量同步已在后台开始，请稍后刷新查看进度"}

    async def restart(**kwargs):
        engine = await get_engine()
        await engine.stop()
        return {"ok": True, "message": "引擎已停止，请用 /dbsync_restart 重启"}

    async def toggle_auto_sync(**kwargs):
        try:
            from astrbot.api.web import request

            data = await request.json(default={})
        except Exception:
            data = {}
        enable = bool(data.get("enable", True))
        # 写入配置文件（与插件设置页联动）
        if set_auto_sync is not None:
            set_auto_sync(enable)
        engine = await get_engine()
        if enable:
            if engine._running and engine._sync_task is not None and not engine._sync_task.done():
                return {"ok": True, "message": "自动同步已在运行"}
            engine.status.is_running = True
            # 走完整启动流程（建表 + 全量同步 + 触发器 + 同步循环），防止向未建的表推送
            asyncio.create_task(engine.start())
            return {"ok": True, "message": "自动同步已开启（正在后台建表/同步）"}
        else:
            engine._running = False
            engine.status.is_running = False
            return {"ok": True, "message": "自动同步已关闭（已同步到插件设置）"}

    # 注册路由
    apis = [
        ("/astrbot_plugin_db_sync/overview", overview, ["GET"], "状态总览"),
        ("/astrbot_plugin_db_sync/config", get_config_api, ["GET"], "读取配置"),
        ("/astrbot_plugin_db_sync/config", save_config_api, ["POST"], "保存配置"),
        ("/astrbot_plugin_db_sync/test_connection", test_connection, ["POST"], "测试连接"),
        ("/astrbot_plugin_db_sync/sync_table", sync_table, ["POST"], "同步指定库"),
        ("/astrbot_plugin_db_sync/sync_all", sync_all, ["POST"], "全量同步"),
        ("/astrbot_plugin_db_sync/restart", restart, ["POST"], "重启引擎"),
        ("/astrbot_plugin_db_sync/toggle_auto_sync", toggle_auto_sync, ["POST"], "开关自动同步"),
    ]
    for route, handler, methods, desc in apis:
        context.register_web_api(
            route=route,
            view_handler=handler,
            methods=methods,
            desc=desc,
        )
