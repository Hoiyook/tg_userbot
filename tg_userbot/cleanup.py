"""清理子系统：Saved Messages / bot 菜单对话的定时与手动清理。

含清理解析谓词（is_cleanup_message）、单文件时代 `clear_program_messages`
死代码已按重构计划删除（/clearmsg 手动清理逻辑内联在 handle_command）。

运行态一律走 state.*：MY_ID / client / bot_client / BOT_ID /
CLEAR_INTERVAL_SECONDS / CLEAR_TIME_CHANGED。跨模块运行时谓词（thread /
whitelist / queue / platform 的 is_* / extract_*）以模块对象调用，符合
「运行时模块间不顶层 from-import 函数」约定；history 为纯叶子允许导入。
"""
import os
import re
import json
import asyncio
import time

from . import config
from . import state
from . import netio
from . import queue
from . import runtime_db
from . import thread
from . import dedup
from . import whitelist
from . import platform
from . import stats
from . import finder
from . import listener
from . import caption_filter
from . import chrome_client
from .config import (
    BOT_CLEAN_CONFIG_FILE,
    BOT_CHAT_KEEP_NOTIFICATIONS,
    CLEANUP_DELETE_TIMEOUT,
    CLEANUP_FETCH_TIMEOUT,
    CLEAN_COMMANDS,
    CLEAN_MESSAGE_AGE_MINUTES,
    CLEAN_NOTIFICATION_PREFIXES,
    PERSISTENT_NOTIFICATION_PREFIXES,
    CLEAR_TIME_CONFIG_FILE,
    DEFAULT_CLEAR_INTERVAL_SECONDS,
    REPORT_STATUS_PREFIX,
    DOWNLOAD_DIR,
)
from .history import is_done_command
from .log import logger, log_throttled
from .sources import is_downloadable


def format_clear_interval(seconds):
    seconds = int(seconds)
    if seconds % 3600 == 0:
        return f"{seconds // 3600}小时"
    if seconds % 60 == 0:
        return f"{seconds // 60}分钟"
    return f"{seconds}秒"


def parse_clear_interval(value):
    value = value.strip().lower()
    if value in {"off", "0", "关闭"}:
        return 0
    match = re.fullmatch(r"(\d+)(s|m|h)", value)
    if not match:
        raise ValueError("格式错误")
    seconds = int(match.group(1)) * {"s": 1, "m": 60, "h": 3600}[match.group(2)]
    if seconds < 10:
        raise ValueError("清理间隔不能小于 10 秒")
    return seconds


def load_clear_interval():
    """启动时读取持久化的自动清理间隔，写入 state.CLEAR_INTERVAL_SECONDS。

    读取失败时重置为默认（与单文件时代行为一致：直接覆盖当前值）。
    """
    try:
        if os.path.exists(CLEAR_TIME_CONFIG_FILE):
            with open(CLEAR_TIME_CONFIG_FILE, "r", encoding="utf-8") as f:
                value = int(json.load(f).get(
                    "interval_seconds", DEFAULT_CLEAR_INTERVAL_SECONDS
                ))
            if value != 0 and value < 10:
                value = DEFAULT_CLEAR_INTERVAL_SECONDS
            state.CLEAR_INTERVAL_SECONDS = value
    except Exception as e:
        state.CLEAR_INTERVAL_SECONDS = DEFAULT_CLEAR_INTERVAL_SECONDS
        logger.warning(
            f"读取自动清理配置失败，使用默认 "
            f"{DEFAULT_CLEAR_INTERVAL_SECONDS // 60} 分钟：{e}"
        )


def save_clear_interval(seconds):
    try:
        with open(CLEAR_TIME_CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(
                {"interval_seconds": int(seconds)},
                f,
                ensure_ascii=False,
                indent=2,
            )
    except Exception as e:
        logger.warning(f"保存自动清理配置失败：{e}")


def is_setcleartime_command(text):
    return bool(re.fullmatch(
        r"/setcleartime(?:\s+.*)?", text.strip(), re.IGNORECASE
    ))


def is_cleanup_message(message, include_persistent=False) -> bool:
    """判断 Saved Messages 中的消息是否属于程序指令/通知。

    真实媒体（含白名单转发进收藏夹待下载/已下载的副本）一律保留，即使
    caption 里含抖音 URL 或通知前缀——副本是用户明言要留的记录/收藏。
    纯文本命令/通知/抖音链接指令消息才清理（is_downloadable 对纯 WebPage
    预览返回 False，带链接的纯文本指令照旧清理）。

    include_persistent=True（仅 /clearmsg 手动批量清理使用）时，持久保留
    的程序通知（PERSISTENT_NOTIFICATION_PREFIXES，如 Chrome 下载结果报告）
    也算清理对象；自动清理循环用默认 False——结果报告用户可能晚些才看，
    瞬态清理会让人错过（2026-09-09 验收实测）。
    """
    try:
        if is_downloadable(message):
            return False

        text = (message.message or "").strip()
        if text in CLEAN_COMMANDS:
            return True

        # 程序通知收藏夹回落标记（notify.py 回落时追加零宽字符）：
        # 带标记的一律是程序消息——前缀表是人工维护的白名单总有漏项
        # （2026-12-02 去重通知漏表 → 通知文案变成命名标注 → 文件名污染）
        mark = getattr(config, "ME_FALLBACK_MARK", "")
        if mark and mark in (message.message or ""):
            return True

        if is_setcleartime_command(text):
            return True

        # /done 指令（/done 或 /done 数字）
        if is_done_command(text):
            return True

        # /thread 指令（/thread 或 /thread 数字）
        if thread.is_thread_command(text):
            return True

        # /dedup 指令（/dedup、/dedup on、/dedup off）
        if dedup.is_dedup_command(text):
            return True

        # /wl 指令（/wl、/wl add @xxx、/wl del 123 ...）
        if whitelist.is_wl_command(text):
            return True

        # /queue、/retry 指令（含子命令）
        if queue.is_queue_command(text) or queue.is_retry_command(text):
            return True

        # /sql 诊断控制台（命令与其「📋 SQL」回复都在清理白名单）
        if runtime_db.is_sql_command(text):
            return True

        # /stats 指令（台账，含天数参数）
        if stats.is_stats_command(text):
            return True

        # /find 指令（媒体下落查询，含关键字）
        if finder.is_find_command(text):
            return True

        # /caption_filter 指令（Caption 命名清洗，含子命令）
        if caption_filter.is_caption_filter_command(text):
            return True

        # /listen 指令（标签监听，含子命令）
        if listener.is_listen_command(text):
            return True

        # /chrome* 指令（Chrome Agent，含 URL 参数）
        if chrome_client.is_chrome_dispatch(text):
            return True

        # 程序自己发送/产生的链接指令：
        # 只要消息中包含抖音 / Instagram URL，就视为下载指令，纳入定时清理。
        if platform.extract_douyin_urls(text) or platform.extract_instagram_urls(text):
            return True

        prefixes = CLEAN_NOTIFICATION_PREFIXES
        if include_persistent:
            prefixes = tuple(prefixes) + tuple(PERSISTENT_NOTIFICATION_PREFIXES)
        return any(
            text.startswith(prefix) for prefix in prefixes
        )
    except Exception:
        return False


async def _collect_messages(client, entity, limit):
    """把 iter_messages 拉成列表（供 _shielded 在子任务上跑）。"""
    out = []
    async for m in client.iter_messages(entity, limit=limit):
        out.append(m)
    return out


async def _shielded(proc, timeout, what):
    """本模块网络调用（iter_messages / delete_messages）的收口。

    实现已于 2026-09-11 提取为共享工具 `netio.shielded`（reporter 的汇报循环
    也踩了同一个坑），这里保留原名转调，调用点与单测零改动。语义见
    `netio` 模块 docstring：网络层取消/超时 → 返回 None；停服真取消 → 上抛。
    """
    return await netio.shielded(proc, timeout, what)


async def _fetch_for_cleanup(client, entity, limit):
    """带超时地拉回待清理消息；取不到（超时/断线取消/异常）返回 None → 本轮跳过。

    telethon 请求没有读超时，代理节点卡住时 iter_messages 会无限等待；经
    _shielded 用超时兜住，不让清理周期被一条僵死连接永久卡住。
    """
    return await _shielded(
        lambda: _collect_messages(client, entity, limit),
        CLEANUP_FETCH_TIMEOUT,
        "拉取待清理消息",
    )


async def cleanup_saved_messages_once():
    """清理一段时间以前的程序指令和通知。"""
    if not state.MY_ID:
        return
    cli = state.client
    if cli is None or not cli.is_connected():
        log_throttled("cleanup:saved_skip",
                      "⏱ 主客户端未连接，跳过本轮 Saved Messages 清理",
                      level="info")
        return

    try:
        from datetime import datetime, timezone, timedelta

        cutoff = datetime.now(timezone.utc) - timedelta(
            minutes=CLEAN_MESSAGE_AGE_MINUTES
        )

        delete_ids = []
        # Saved Messages 通常不会很多，逐条检查即可。
        messages = await _fetch_for_cleanup(cli, "me", 300)
        if messages is None:
            return
        for message in messages:
            if not is_cleanup_message(message):
                continue

            msg_date = message.date
            if msg_date and msg_date.tzinfo is None:
                msg_date = msg_date.replace(tzinfo=timezone.utc)

            if msg_date and msg_date < cutoff:
                delete_ids.append(message.id)

        if delete_ids:
            result = await _shielded(
                lambda: cli.delete_messages("me", delete_ids),
                CLEANUP_DELETE_TIMEOUT,
                "删除 Saved Messages 程序消息",
            )
            if result is None:
                return
            logger.info(
                f"🧹 自动清理 Saved Messages：删除 {len(delete_ids)} 条程序消息"
            )
        else:
            logger.info("⏱ 自动清理检查完成：没有超过时限的程序消息")

    except Exception as e:
        logger.exception(f"自动清理 Saved Messages 失败：{e}")


# ---- bot 对话清理开关（/botclean on|off，持久化 bot_clean_config.json）----
def load_bot_clean_config():
    """启动载入 bot 对话清理开关；文件缺失/损坏默认开（兼容旧部署）。"""
    try:
        with open(BOT_CLEAN_CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        state.BOT_CHAT_CLEAN_ENABLED = bool(data.get("enabled", True))
    except FileNotFoundError:
        state.BOT_CHAT_CLEAN_ENABLED = True
    except Exception as e:
        logger.warning(f"读取 bot 清理开关失败，默认开：{e}")
        state.BOT_CHAT_CLEAN_ENABLED = True
    return state.BOT_CHAT_CLEAN_ENABLED


def save_bot_clean_config(enabled):
    state.BOT_CHAT_CLEAN_ENABLED = bool(enabled)
    try:
        tmp = BOT_CLEAN_CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"enabled": bool(enabled)}, f)
        os.replace(tmp, BOT_CLEAN_CONFIG_FILE)
        return True
    except Exception as e:
        logger.warning(f"保存 bot 清理开关失败：{e}")
        return False


def is_botclean_command(text):
    return text == "/botclean" or text.startswith("/botclean ")


def botclean_reply(arg):
    """/botclean [on|off]：返回回执文案。"""
    a = str(arg or "").strip().lower()
    if a in ("on", "开", "开启"):
        save_bot_clean_config(True)
        return "🧹 bot 菜单对话自动清理：✅ 已开启（进度面板等会被定时清理）"
    if a in ("off", "关", "关闭"):
        save_bot_clean_config(False)
        return "🧹 bot 菜单对话自动清理：⏸ 已关闭（消息保留，收藏夹清理不受影响）"
    cur = getattr(state, "BOT_CHAT_CLEAN_ENABLED", True)
    return ("🧹 bot 菜单对话自动清理：{}\n"
            "用法：/botclean on|off".format("开启" if cur else "关闭"))


async def cleanup_loop():
    """后台定时清理任务。"""
    while True:
        try:
            if state.CLEAR_INTERVAL_SECONDS <= 0:
                if state.CLEAR_TIME_CHANGED is not None:
                    await state.CLEAR_TIME_CHANGED.wait()
                    state.CLEAR_TIME_CHANGED.clear()
                else:
                    await asyncio.sleep(60)
                continue

            interval = state.CLEAR_INTERVAL_SECONDS
            if state.CLEAR_TIME_CHANGED is not None:
                try:
                    await asyncio.wait_for(
                        state.CLEAR_TIME_CHANGED.wait(), timeout=interval
                    )
                    state.CLEAR_TIME_CHANGED.clear()
                    continue
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(interval)

            if state.CLEAR_INTERVAL_SECONDS != interval:
                continue
            await cleanup_saved_messages_once()
            await cleanup_bot_chat_once()
        except asyncio.CancelledError:
            logger.info("🛑 Saved Messages 自动清理任务已停止")
            raise
        except Exception as e:
            logger.exception(f"自动清理循环异常：{e}")
            await asyncio.sleep(30)


def clean_temp_files(root=None, min_age_secs=None):
    """删除 .download 临时文件，返回删除数量。命令与 bot 菜单共用。

    2026-09-30 起语义收窄：.download 不再只是「崩溃孤儿」，更是**断点续传
    锚点**（队列重试/重启恢复都从它继续，删掉 = GB 级进度清零重下——启动
    清理曾把 NIMA 461MB 的锚点删掉，下载从 0 白烧）。因此清理只针对超过
    min_age_secs（缺省 7 天）的陈旧锚点：正常轮转中的半成品（几分钟到几
    小时）绝不动；真正该清的「任务已移除却没人收尸」的孤儿，7 天后也会被
    兜住。传 min_age_secs=0 恢复旧行为（全删）。"""
    root = root or DOWNLOAD_DIR
    if min_age_secs is None:
        min_age_secs = getattr(config, "TEMP_PART_MAX_AGE_SECONDS",
                               7 * 24 * 3600)
    now = time.time()
    count = 0
    for dirpath, dirs, files in os.walk(root):
        for filename in files:
            if filename.endswith(".download"):
                path = os.path.join(dirpath, filename)
                try:
                    if min_age_secs \
                            and now - os.path.getmtime(path) < min_age_secs:
                        continue   # 新鲜锚点：正在为续传服务，绝不动
                    os.remove(path)
                    count += 1
                except Exception as e:
                    logger.warning(f"清理失败：{path} | {e}")
    return count


def plan_bot_chat_cleanup(messages, age_limit, keep_recent=None):
    """bot 控制面板对话清理决策：删除超过时限的消息，但保留三类——

    ① 最新一条带按钮的菜单；② 最新一条 Runtime Reporter 状态面板；
    ③ 除这两者之外**最新的 keep_recent 条**（程序通知时间线，2026-09-11 起
    主动通知都发到这个对话，删光了面板就没法回溯）。

    ①②必须留：菜单是入口，面板靠 edit_message 原地刷新（被删掉后下一轮会
    MessageIdInvalid → 重建，于是每两分钟多一条面板、永远刷屏）。

    ③按「条数」而不是「时长」保留：时间线有界（≈keep_recent + 2 条封顶），
    空闲多久都不会攒出一屏旧消息。

    messages: 按时间从新到旧排列
        [{"id", "age_minutes", "has_buttons", "is_panel"}, ...]
    keep_recent: None = config.BOT_CHAT_KEEP_NOTIFICATIONS（测试可显式传 0）
    返回 (要删除的 id 列表, 要保留的 id 集合)
    """
    if keep_recent is None:
        keep_recent = BOT_CHAT_KEEP_NOTIFICATIONS
    keep = set()
    delete = []
    kept_menu = False
    kept_panel = False
    recent_left = max(0, keep_recent)
    for m in messages:
        if m.get("has_buttons") and not kept_menu:
            keep.add(m["id"])
            kept_menu = True
            continue
        if m.get("is_panel") and not kept_panel:
            keep.add(m["id"])
            kept_panel = True
            continue
        if recent_left > 0:
            keep.add(m["id"])
            recent_left -= 1
            continue
        if m["age_minutes"] > age_limit:
            delete.append(m["id"])
    return delete, keep


async def cleanup_bot_chat_once():
    # /botclean off：跳过 bot 对话清理（收藏夹清理不受影响）
    if not getattr(state, "BOT_CHAT_CLEAN_ENABLED", True):
        logger.info("🧹 bot 菜单对话清理已关闭（/botclean on 可恢复），跳过")
        return
    """清理 bot 菜单对话：删除超时消息，保留最新一条带按钮的菜单。

    注意：必须用 userbot 账号（client）读写这个对话，peer 是 bot 的
    用户 id（BOT_ID）——bot 账号调用 messages.getHistory 会被服务端
    拒绝（bot API 限制），且从 userbot 视角 bot 对话的 peer 不是 MY_ID。
    """
    if not state.MY_ID or not state.bot_client or not state.BOT_ID:
        return
    cli = state.client
    if cli is None or not cli.is_connected():
        log_throttled("cleanup:bot_skip",
                      "⏱ 主客户端未连接，跳过本轮 bot 菜单对话清理",
                      level="info")
        return
    try:
        from datetime import datetime, timezone

        now = datetime.now(timezone.utc)
        infos = []
        messages = await _fetch_for_cleanup(cli, state.BOT_ID, 300)
        if messages is None:
            return
        for m in messages:
            if m.date:
                if m.date.tzinfo is None:
                    m.date = m.date.replace(tzinfo=timezone.utc)
                age = (now - m.date).total_seconds() / 60.0
            else:
                age = 0.0
            infos.append(
                {
                    "id": m.id,
                    "age_minutes": age,
                    "has_buttons": bool(m.buttons),
                    # Runtime Reporter 面板：要长期保留（见 plan_bot_chat_cleanup）
                    "is_panel": bool(
                        m.buttons is None
                        and (m.message or "").startswith(REPORT_STATUS_PREFIX)
                    ),
                }
            )
        del_ids, _ = plan_bot_chat_cleanup(infos, CLEAN_MESSAGE_AGE_MINUTES)
        if del_ids:
            result = await _shielded(
                lambda: cli.delete_messages(state.BOT_ID, del_ids),
                CLEANUP_DELETE_TIMEOUT,
                "删除 bot 菜单对话消息",
            )
            if result is None:
                return
            logger.info(
                f"🧹 自动清理 bot 菜单对话：删除 {len(del_ids)} 条消息"
            )
        else:
            logger.info("⏱ bot 菜单对话清理检查完成：没有需要删除的消息")
    except Exception as e:
        logger.exception(f"自动清理 bot 菜单对话失败：{e}")
