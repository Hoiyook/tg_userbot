"""程序入口：客户端创建 / 登录看门狗 / 事件入口 / main()。

本模块是唯一在事件循环里构造 loop 绑定原语的地方（事件循环规则，py3.9）：
client、bot_client、AdjustableSemaphore、各 asyncio.Lock/Event 全部只在
app.main()（asyncio.run 内）创建并赋给 state.*。import 本模块**不产生**
任何客户端或异步原语，仅定义函数。

new_message_handler 是唯一的用户事件入口：classify_message_chat 判定归属
后在命令 → 平台链接 → 普通媒体三个分支里早退分发。main() 负责凭据检查、
启动清理、state 装配、事件注册、队列恢复、bot 菜单、自动清理任务与主循环。
"""
import asyncio
import os
import signal
import threading
import time

from telethon import TelegramClient, events
from telethon.network.connection import ConnectionTcpFull, ConnectionTcpObfuscated

from .spawn import spawn


async def _notify_replay_loop(interval=600.0):
    """积压通知重发循环（notify.replay_failed_once 每 10 分钟一轮）。"""
    from . import notify
    while True:
        try:
            await notify.replay_failed_once()
        except Exception as e:
            logger.warning(f"通知重发异常（下轮继续）：{e}")
        await asyncio.sleep(interval)
from . import config
from . import state
from . import api_server
from . import netio
from . import notify
from . import commands
from . import caption_filter
from . import chrome_client
from . import dedup
from . import done_notify
from . import listener
from . import listener_worker
from . import wl_scan
from . import queue
from . import runtime_db
from . import sql_templates
from . import cmd_templates
from . import extract_worker
from . import wnacg
from . import asmr_dl
from . import acgdb_dl
from . import bili_dl
from . import x_dl as x_dl_mod
from . import pd_dl
from . import pixiv_dl as pixiv_dl_mod
from . import cmdq
from . import health
from . import pawchive
from . import memo
from . import shell
from . import reporter
from . import history
from . import stats
from . import thread
from . import whitelist
from . import routing
from . import cleanup
from . import bot
from . import workers
from . import pawchive_worker
from .config import (
    API_ENABLED,
    API_HASH,
    API_ID,
    AUTO_CLEAN_SAVED_MESSAGES,
    AUTO_RETRY_SWEEP_SECONDS,
    BOT_KEEPALIVE_INTERVAL,
    BOT_SESSION_NAME,
    BOT_TOKEN,
    BOT_USERNAME,
    CHROME_REPORT_INTERVAL_MINUTES,
    STATE_BACKUP_INTERVAL_HOURS,
    RUNTIME_DIR,
    CONNECTION_TYPE,
    DOUYIN_BOT_USERNAME,
    INSTAGRAM_BOT_USERNAME,
    IS_TERMUX,
    LISTEN_STARTUP_DELAY_SECONDS,
    LOG_FILE,
    LOGIN_RETRIES,
    LOGIN_TIMEOUT_SECONDS,
    ME_LABEL_GRACE_SECONDS,
    ME_LABEL_WINDOW_SECONDS,
    PROXY,
    QUEUE_FETCH_TIMEOUT,
    REPORT_ENABLED,
    REPORT_INTERVAL_SECONDS,
    REPORT_PROGRESS_INTERVAL_SECONDS,
    REPORT_RESTART_DELAY_SECONDS,
    DOWNLOAD_DIR,
    SECRETS_FILE,
    SESSION_NAME,
    SERVE_RECONNECT_BASE_DELAY,
    SERVE_RECONNECT_MAX_DELAY,
    KEEPALIVE_PING_SECONDS,
    TELEGRAM_AUTO_RECONNECT,
    WHITELIST_SCAN_INTERVAL_SECONDS,
    AdjustableSemaphore,
)
from .log import logger
from .naming import (
    compute_final_filename,
    effective_caption,
    parse_date,
    pick_group_caption_text,
)
from .sources import (
    get_media_type,
    is_downloadable,
    message_source_link,
    resolve_origin_snapshot,
)


def create_client() -> TelegramClient:
    return TelegramClient(
        SESSION_NAME,
        API_ID,
        API_HASH,
        connection=(
            ConnectionTcpObfuscated
            if CONNECTION_TYPE == "obfuscated"
            else ConnectionTcpFull
        ),
        connection_retries=10,
        retry_delay=3,
        auto_reconnect=TELEGRAM_AUTO_RECONNECT,
        proxy=PROXY,
    )


def create_bot_client() -> TelegramClient:
    """创建 bot 账号客户端（按钮菜单用），连接配置与 userbot 一致。"""
    return TelegramClient(
        BOT_SESSION_NAME,
        API_ID,
        API_HASH,
        connection=(
            ConnectionTcpObfuscated
            if CONNECTION_TYPE == "obfuscated"
            else ConnectionTcpFull
        ),
        connection_retries=10,
        retry_delay=3,
        auto_reconnect=TELEGRAM_AUTO_RECONNECT,
        proxy=PROXY,
    )


def _stopping():
    """是不是真的在停服（SIGTERM/SIGINT 已置 STOP_EVENT）。

    2026-12-03/04 两起事故共用同一个病根：断线时 Telethon 对 pending
    future 调 cancel()，CancelledError 和「停服取消」同一个类型。
    守护任务里把它当停服重抛 → 任务静默死亡再无重连（12-04 22:43 后
    主客户端断连 3 小时无人接管）。凡「捕获 CancelledError 再决定
    重抛还是继续」的地方，都必须用本判定区分。"""
    ev = getattr(state, "STOP_EVENT", None)
    return bool(ev is not None and ev.is_set())


async def start_with_retry(cli, bot_token=None):
    """
    带超时看门狗地执行 cli.start()。

    Telethon 的连接/收包路径没有读超时，代理节点卡住时 client.start()
    会无限期挂起。这里用 wait_for 加外部超时（混淆传输全程异步、
    可以被取消），超时后断开重试，直到成功或重试次数用尽。
    bot_token 非空时按 bot 账号登录（按钮菜单客户端）。
    """
    last_error = None
    for attempt in range(1, LOGIN_RETRIES + 1):
        try:
            if bot_token:
                await asyncio.wait_for(
                    cli.start(bot_token=bot_token),
                    timeout=LOGIN_TIMEOUT_SECONDS,
                )
            else:
                await asyncio.wait_for(
                    cli.start(), timeout=LOGIN_TIMEOUT_SECONDS
                )
            return
        except asyncio.CancelledError:
            # 网络层取消（断线时 Telethon 取消 pending future）不是停服：
            # 当本次尝试失败继续重试，否则 _main_serve 会整条死掉
            if _stopping():
                raise
            last_error = TimeoutError("连接被网络层取消（断线抖动）")
            logger.warning(
                f"⚠️ 连接被网络层取消（非停服），尝试 {attempt}/{LOGIN_RETRIES}，继续重试")
            if attempt < LOGIN_RETRIES:
                try:
                    await cli.disconnect()
                except Exception:
                    pass
                await asyncio.sleep(5)
            continue
        except Exception as e:
            last_error = e
            logger.error(
                f"❌ 连接/登录失败，尝试 {attempt}/{LOGIN_RETRIES}："
                f"{type(e).__name__}: {e}"
            )
            if attempt < LOGIN_RETRIES:
                try:
                    await cli.disconnect()
                except Exception:
                    pass
                logger.info("🔄 5 秒后重试连接...")
                await asyncio.sleep(5)

    raise last_error


async def _maintenance_loop():
    """每日维护：DB 备份（滚动 7 份）+ 事件流裁剪（R1/R2，2026-09-18）
    + Pawchive Cookie 体检（2026-09-24）。

    启动即先跑一次（覆盖「上次备份以来」的空窗），之后每 24h 一次。
    全部失败只告警，绝不影响主流程。"""
    from . import maintenance
    while True:
        try:
            await asyncio.to_thread(maintenance.daily_maintenance)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"🗄 每日维护异常：{e}")
        # 每日巡检报告（2026-09-28）：/inspect 的自动形态，一天一次
        try:
            from . import inspect as _insp
            out = await asyncio.to_thread(_insp.run_inspection)
            if out:
                from . import notify
                await notify.notify_user(out)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"🔍 每日巡检报告发送失败（不影响维护）：{e}")
        # 每日失败报告自动推送（2026-10-29 定档：有限档失败烧到终态的
        # 明细按日期推 115 的 userBot 报告；有新增才推）
        try:
            from . import ops_report as _opr
            _r = await _opr.daily_failed_push()
            if _r:
                logger.info(_r)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"📤 每日失败报告推送失败（不影响维护）：{e}")
        # Cookie 每日体检：已配置才查。只对「确认失效」（401/登录墙）提醒；
        # 网络抖动（校验失败）不是失效——站点慢时误报会吓到用户去重贴
        # Cookie（2026-09-24），这类明天自愈，只留日志
        try:
            from . import notify, pawchive
            from . import config as _config
            if _config.PAWCHIVE_COOKIE:
                ok, detail = await pawchive.cookie_check_cached(force=True)
                if not ok and "已失效" in detail:
                    await notify.notify_user(
                        f"⚠️ Pawchive Cookie 已失效：{detail}\n"
                        "影响：扫描无法对比收藏，将按全部帖子处理"
                        "（已入库帖有去重，不会重复下载）\n"
                        "更新：发 /paw cookie 重新粘贴，或 bot 菜单 "
                        "🐾 Pawchive → 🍪 设置 Cookie")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"🍪 Pawchive Cookie 体检异常（不影响维护）：{e}")
        await asyncio.sleep(24 * 3600)


async def _keepalive_ping_loop():
    """主连接保活心跳：周期性轻量 ping，防代理对空闲连接的周期性回收。

    2026-09-18 实测：代理凌晨 03:00-07:00 按 60s 周期切断空闲 TCP（断开
    精确 60s + 6s 重连，每小时 ~50 次）。55s 间隔 ping（低于回收线）让
    链路持续有流量；ping 失败静默（真正的断线由 _main_serve 的重连守护
    处理，两者职责分离）。被 main 取消时原样上抛。

    2026-09-29 追加更新缺口自愈：ping 用的 GetStateRequest 本来就带回服务端
    pts——顺手与本地 MessageBox 的 pts 对比，「连接活着但更新流卡死」（收不到
    任何新消息、请求却正常）从此可检测：连续落后 → catch_up 补拉；补拉两轮
    仍落后（更新循环已死时 catch_up 经队列唤醒是空操作）→ 断开连接，让
    _main_serve 重连换一个全新的更新循环。

    2026-11-28 追加隧道半死踢醒：代理**进程**活着但上游死透时，TCP 连接
    看似还在、Telethon 收包无读超时 → run_until_disconnected 永不返回、
    _main_serve 醒不来（bot 静默 3.5h 直到人工重启，全天事故）。此前的
    ping 失败被静默吞掉、从不计数——「落后四轮断开」要求 ping 成功才能
    检测落后，僵尸模式下永远走不到。现在连续 ping 失败也计数，到阈值
    强制 disconnect 踢醒重连守护。"""
    behind_rounds = 0
    ping_fail_rounds = 0
    kick_rounds = int(getattr(config, "KEEPALIVE_PING_FAIL_KICK_ROUNDS", 4))
    try:
        while True:
            await asyncio.sleep(KEEPALIVE_PING_SECONDS)
            if state.client is None or not state.client.is_connected():
                ping_fail_rounds = 0   # 掉线已交给 _main_serve，重新计数
                continue        # 掉线期间交给 _main_serve，不抢
            try:
                server_state = await asyncio.wait_for(
                    _ping_caller(state.client), timeout=15)
            except asyncio.CancelledError:
                # 网络层取消（非停服）不得杀死心跳任务：12-04 事故里
                # 心跳一死「僵尸隧道踢醒」就再没人执行
                if _stopping():
                    raise
                logger.warning("📬 保活 ping 被网络层取消（非停服），下一轮继续")
                continue
            except Exception:
                ping_fail_rounds += 1
                if ping_fail_rounds >= kick_rounds:
                    logger.error(
                        f"📬 连续 {ping_fail_rounds} 轮 ping 失败"
                        "（隧道疑似半死：代理进程活着但上游无数据），"
                        "断开主客户端踢醒重连守护…")
                    ping_fail_rounds = 0
                    try:
                        await state.client.disconnect()
                    except Exception:
                        pass
                continue
            ping_fail_rounds = 0
            behind_rounds = await _heal_update_gap(server_state,
                                                   behind_rounds)
    except asyncio.CancelledError:
        raise


async def _heal_update_gap(server_state, behind_rounds):
    """服务端 pts 领先本地 = 存在更新缺口（停机窗口或更新流卡死）。

    返回新的连续落后计数：追平即清零；落后两轮触发一次 catch_up；落后四轮
    （两次补拉无效，更新循环多半已死）断开连接交 _main_serve 重连。任何
    异常都只当「这轮没做成」，绝不打断保活心跳。
    """
    try:
        box_state, _ = state.client._message_box.session_state
        local_pts = int(box_state.get("pts") or 0)
        server_pts = int(getattr(server_state, "pts", 0) or 0)
    except Exception:
        return 0        # 读不到状态（结构变化等）不猜，交给下一轮
    if server_pts <= local_pts:
        return 0
    behind_rounds += 1
    logger.warning(
        f"📬 检测到更新缺口（服务端 pts {server_pts} > 本地 {local_pts}，"
        f"连续 {behind_rounds} 轮）")
    if behind_rounds == 2 or behind_rounds == 3:
        try:
            await netio.shielded(state.client.catch_up, 90,
                                 "补拉更新缺口")
            logger.info("📬 已触发 catch_up 补拉更新缺口")
        except Exception:
            pass
    elif behind_rounds >= 4:
        logger.error(
            "📬 两次补拉后更新缺口仍在（更新循环可能已卡死），"
            "断开主客户端交给重连守护换新循环…")
        behind_rounds = 0       # 重连后重新计数
        try:
            await state.client.disconnect()
        except Exception:
            pass
    return behind_rounds


async def _ping_caller(client):
    """telethon 的轻量保活请求（GetState 即可，响应小、不触发更新）。"""
    from telethon.tl.functions.updates import GetStateRequest
    return await client(GetStateRequest())


async def _main_serve():
    """主客户端稳态守护：任何掉线都带指数退避自动重连，直到被取消退出。

    依赖 create_client 关掉 telethon 内建自动重连（TELEGRAM_AUTO_RECONNECT=
    False）：断线会及时让 run_until_disconnected 返回/抛错，由这里接管重连，
    避免内建重连在「连上即再失败」（如代理持续回 HTTP 429）时的无界递归风暴
    （曾叠上千层把事件循环拖死、进程退出）。异常一律兜住 → 本任务永不意外
    return/退出，进程靠它保持存活；外部停止（SIGINT/SIGTERM 设 STOP_EVENT）
    由 main 取消本任务（CancelledError 原样上抛）。run_until_disconnected 结束
    时 telethon 会 disconnect，故每次循环都先确保已连接再挂起。
    """
    delay = SERVE_RECONNECT_BASE_DELAY
    while True:
        if not state.client.is_connected():
            try:
                await start_with_retry(state.client)
                delay = SERVE_RECONNECT_BASE_DELAY
                logger.info("🔁 主客户端连接已恢复")
                # 补拉断连间隙漏掉的更新（用户消息不静默丢失）
                try:
                    await state.client.catch_up()
                except Exception as e:
                    logger.warning(f"主客户端 catch_up 失败（更新可能有缺口）：{e}")
            except (KeyboardInterrupt, asyncio.CancelledError) as e:
                # 网络层取消（非停服）不得让守护任务死亡：12-04 22:43
                # 就是这里重抛后主客户端断连 3 小时无人重连。
                if isinstance(e, asyncio.CancelledError) and not _stopping():
                    logger.warning(
                        "⚠️ 重连尝试被网络层取消（非停服），稍后继续重连")
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, SERVE_RECONNECT_MAX_DELAY)
                    continue
                raise
            except Exception as e:
                logger.error(
                    f"❌ 主客户端重连失败（{type(e).__name__}: {e}），"
                    f"{delay} 秒后重试"
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, SERVE_RECONNECT_MAX_DELAY)
                continue

        try:
            await state.client.run_until_disconnected()
            logger.warning("⚠️ 主客户端连接已断开，稍后自动重连...")
        except (KeyboardInterrupt, asyncio.CancelledError) as e:
            # 同前：非停服的网络层取消按「掉线」处理，继续重连循环
            if isinstance(e, asyncio.CancelledError) and not _stopping():
                logger.warning(
                    "⚠️ 主客户端等待被网络层取消（非停服），继续重连")
            else:
                raise
        except Exception as e:
            logger.warning(
                f"⚠️ 主客户端连接异常中断（{type(e).__name__}: {e}），"
                f"{delay} 秒后自动重连..."
            )
        await asyncio.sleep(delay)
        delay = min(delay * 2, SERVE_RECONNECT_MAX_DELAY)


async def _serve_supervisor():
    """主客户端守护的看门狗：_main_serve 若因任何原因退出（未收口的
    网络层取消、未预期异常），自动重启。

    2026-12-04 事故：22:43 网络抖动让 _main_serve 静默死亡（无日志、
    无 traceback——CancelledError 被当成停服吞掉），进程还活着但主
    客户端断连 3 小时无人重连，bot 全程无响应。只修取消判定还不够，
    这里再加一层「死了就拉起」，保证连接守护永续。用 _await_child_task
    （与 reporter 守护同一套路）：子任务取消 ≠ 自己被取消，不靠猜。"""
    delay = SERVE_RECONNECT_BASE_DELAY
    while True:
        task = asyncio.create_task(_main_serve())
        try:
            await _await_child_task(task)
        except ChildCancelledError as e:
            if _stopping():
                raise e
            logger.error(
                f"🛡 主客户端守护被网络层取消（非停服），{delay}s 后重启")
        except asyncio.CancelledError:
            # 裸取消只会是打给本守护的（停服）：收走子任务再原样上抛
            if not task.done():
                task.cancel()
                try:
                    await asyncio.wait({task})
                except asyncio.CancelledError:
                    pass
            raise
        except Exception:
            logger.exception(f"🛡 主客户端守护异常退出，{delay}s 后重启")
        else:
            if _stopping():
                return
            logger.error(f"🛡 主客户端守护意外结束，{delay}s 后重启")
        await asyncio.sleep(delay)
        delay = min(delay * 2, SERVE_RECONNECT_MAX_DELAY)


async def _bot_keepalive():
    """bot 菜单连接守护：定期探活，掉线则用 bot_token 重新登录。

    与主客户端一样不依赖 telethon 内建自动重连；bot 客户端没有常驻的
    run_until_disconnected，故用周期探活代替。bot 启动失败/被置 None 时本任务
    结束。被 main 取消（停止信号）时以 CancelledError 收尾。
    """
    while True:
        await asyncio.sleep(BOT_KEEPALIVE_INTERVAL)
        bot = state.bot_client
        if bot is None:
            return
        if bot.is_connected():
            continue
        # 告警节流：代理抖动期避免「已断开/已恢复」刷屏（重连行为不变）
        from .pawchive_worker import _throttled_disconnect_warning
        if _throttled_disconnect_warning():
            logger.warning("🤖 bot 菜单连接已断开，尝试重连…（抖动期同类告警 15 分钟内不重复）")
        # 重连放进子任务并用 _await_child_task 等待：telethon 断线会对
        # pending future 调 cancel()（网络层取消），CancelledError 从
        # start_with_retry 内部穿出——直接 await 的话与「外层取消（停服）」
        # 无法区分，而吞掉又会吃掉同窗口到达的真取消（取消合并）。
        # 2026-09-14 实测：代理抖动期间一次网络层取消就把本守护打死
        # （静默，无日志），bot 账号自此无人重连、面板永远 🔴。
        child = asyncio.create_task(
            start_with_retry(bot, bot_token=BOT_TOKEN))
        try:
            await _await_child_task(child)
            logger.info("🤖 bot 菜单已重新连接")
            # 补拉断连间隙漏掉的更新：代理抖动频繁（一天数百次断连），
            # 断连窗口内 owner 发的消息若不补拉就会静默丢失
            try:
                await bot.catch_up()
            except Exception as e:
                logger.warning(f"🤖 bot catch_up 失败（更新可能有缺口）：{e}")
        except ChildCancelledError:
            logger.warning(
                "🤖 bot 菜单重连被网络层取消（连接抖动），下轮探活重试")
        except asyncio.CancelledError:
            raise   # 外层取消（停服）：原样上抛；子任务随进程退出收场
        except Exception as e:
            logger.error(
                f"🤖 bot 菜单重连失败（{type(e).__name__}: {e}），"
                f"{BOT_KEEPALIVE_INTERVAL} 秒后重试"
            )


class ChildCancelledError(asyncio.CancelledError):
    """子任务被网络层取消（telethon 断线 cancel pending future）的专用标记。

    `_await_child_task` 用它区分「子任务死了」与「调用方自己被取消（停服）」
    ——两者在旧实现里都是裸 CancelledError，只能靠 `task.done()` 猜，而猜
    会错：cancel 恰好落在「子任务已完成」的 wait 上时，旧 supervisor 把
    外层取消误判成子任务死亡、吞掉后无限重启（2026-09-13 实测 discover
    环境下 4398+ 次循环不停，任务成僵尸）。继承 CancelledError，外层代码
    的 `except CancelledError` 语义不受影响。
    """


async def _await_child_task(task):
    """等子任务结束并原样抛出它的结局；**调用方被取消时不波及子任务**。

    为什么不直接 `await task`：asyncio 的 ``Task.cancel()`` 会顺手取消
    ``self._fut_waiter``，而 ``await task`` 的 ``_fut_waiter`` **正是那条子任务**
    ——于是取消一到手，子任务就已经 done，「子任务自己被取消（网络层）」与
    「调用方被取消（停服）」再也没法区分（实测：`_reporter_supervisor` 因此把
    自己的取消当成子任务意外死亡而重启，任务变成杀不掉的僵尸）。

    ``asyncio.wait`` 只等它自己的内部 waiter，取消调用方不会波及子任务 ——
    判据这才立得住。与 ``netio.shielded`` 用的是同一个办法、同一个理由。

    子任务以 cancelled 收场时抛 **ChildCancelledError**（裸 CancelledError
    只可能是外层取消——``asyncio.wait`` 对子任务的取消是正常返回、不会往
    上抛），调用方据此结构性分流，不再靠 task.done() 猜。
    """
    await asyncio.wait({task})
    if task.cancelled():
        raise ChildCancelledError()
    exc = task.exception()
    if exc is not None:
        raise exc


async def _reporter_supervisor(instance):
    """守护 Runtime Reporter 主循环：意外结束就记 ERROR 并节流重启。

    2026-09-11 事故：当天 07:08 起汇报静默停摆数小时，直到用户发现「不再主动
    汇总数据」。原因是 telethon 断线对 pending 请求 future 调 cancel()，
    CancelledError 穿透 `Reporter.run()`（它对取消是 re-raise）把任务打死；
    而任务句柄只在进程退出时才被 await，中间无人发现、也无人重启。

    第一道网在 `reporter._safe_send/_safe_edit`（收口把网络层取消变成「本轮
    没做成」），这里是最后一道：循环还是以取消/异常收场时，只要不是停服就
    记 ERROR、等 `REPORT_RESTART_DELAY_SECONDS` 再用**同一条实例**重跑
    （沿用实例才保得住 status_message_id，面板继续原地编辑而不是重建）。

    「是不是停服」以 `state.STOP_EVENT` 判定：它只在 main() 收到停止信号时
    置位，本函数被 main 取消时也已经置位。
    """
    delay = REPORT_RESTART_DELAY_SECONDS
    while True:
        task = asyncio.create_task(instance.run())
        try:
            await _await_child_task(task)
        except ChildCancelledError as e:
            # 子任务被网络层取消（意外死亡）→ 重启。停服时不再重启，
            # 且照旧以取消收场（重抛；ChildCancelledError 是其子类）。
            if state.STOP_EVENT is not None and state.STOP_EVENT.is_set():
                raise e
            logger.error(
                f"🤖 汇报任务被意外取消（非停服），{delay}s 后自动重启")
        except asyncio.CancelledError:
            # 裸取消只会是打给**本函数**的（停服，或外面直接 task.cancel()
            # 这个守护任务）：cancel 可能落在 wait 上、子任务还在跑，收走它
            # 再原样上抛——绝不吞掉，否则本任务就成了杀不掉的僵尸。
            if not task.done():
                task.cancel()
                try:
                    await asyncio.wait({task})
                except asyncio.CancelledError:
                    pass
            raise
        except Exception:
            logger.exception(f"🤖 汇报任务异常结束，{delay}s 后自动重启")
        else:
            if state.STOP_EVENT is not None and state.STOP_EVENT.is_set():
                return
            logger.error(f"🤖 汇报任务意外结束，{delay}s 后自动重启")
        await asyncio.sleep(delay)


async def _start_reporter():
    """构造并启动 Runtime Reporter，返回 (实例, 任务)。

    REPORT_ENABLED 关闭时返回 (None, None)。启动通知（start）在此发出——
    此时客户端与 worker 池都已就绪。start 自身失败只记日志：Reporter 是
    观察者，它起不来绝不能拖垮主程序。

    返回的任务是 `_reporter_supervisor`（而非 `instance.run()`）：主循环由
    守护函数持有，意外死亡能自愈（见其 docstring）。
    """
    if not REPORT_ENABLED:
        return None, None
    instance = reporter.Reporter()
    try:
        await instance.start()
    except (KeyboardInterrupt, asyncio.CancelledError):
        raise
    except Exception:
        logger.exception("🤖 Reporter 启动失败（不影响核心系统）")
    logger.info(
        f"🤖 Runtime Reporter 已启动（状态面板每 "
        f"{REPORT_INTERVAL_SECONDS}s 刷新，下载中 {REPORT_PROGRESS_INTERVAL_SECONDS}s）"
    )
    return instance, asyncio.create_task(_reporter_supervisor(instance))


async def _retry_sweeper():
    """retry 榜到期自动重放（issues/002）：每 AUTO_RETRY_SWEEP_SECONDS 扫一次。

    链路分钟级抖动时，3 次尝试必然全撞上、任务快速入榜后原本「永久停靠」等人肉
    /retry all。这里按指数退避（queue._backoff_delay）逐轮重放，网络恢复后无需
    人工干预；坏窗口内退避自动拉长、每轮又只放空闲 worker 数条，不会形成风暴。
    异常一律兜住 → 本任务永不因单次失败退出。被 main 取消（停止信号）时以
    CancelledError 收尾。
    """
    while True:
        await asyncio.sleep(AUTO_RETRY_SWEEP_SECONDS)
        try:
            n = queue.replay_due()
            if n:
                logger.info(f"♻️ 自动重放到期任务 {n} 条（retry 榜共 "
                            f"{len(state.QUEUE['retry'])} 条）")
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            logger.error(f"♻️ 自动重放扫描失败（{type(e).__name__}: {e}）")


async def _listener_loop():
    """标签监听后台扫描循环（规格书 §16）：按周期主动扫描监听的聊天。

    **与下载白名单是两套完全独立的配置**：本循环只读 state.LISTEN_RULES，
    从不碰 state.WHITELIST_CHATS（唯一一次读它是 listener 内部的 §14 重叠
    判定，而且是只读）。每轮扫描前按需重读 listen.json（§17：改配置无需
    重启；损坏的文件不会清空正在生效的规则，见 listener.reload_listen_config）。

    异常一律兜住 → 本任务永不因单次失败退出；单个聊天的隔离在
    listener.scan_all 内部（一个聊天失败不影响其它）。被 main 取消（停止
    信号）时以 CancelledError 收尾。
    """
    if not state.RUNTIME_DB_READY:
        # Runtime DB 没起来就不扫：扫了也落不了盘，只会每个周期刷一遍错误日志。
        logger.warning("📡 标签监听扫描循环未启动（Runtime DB 不可用）")
        return
    await asyncio.sleep(LISTEN_STARTUP_DELAY_SECONDS)
    while True:
        try:
            if state.LISTEN_ENABLED:
                if state.LISTEN_RULES:
                    await listener.scan_all()
                # 评论跟进：命中标签的帖子按天跟进它的评论区。**节奏由 DB 把关**
                # ——list_due_follows 只返回「距上次检查 ≥ LISTEN_FOLLOW_INTERVAL」
                # 的帖子，所以这里每轮（30 分钟）都调也无妨：没到期就一条都不查、
                # 不产日志、不发请求。跟随总开关（关掉监听就一并停）。
                await listener.follow_scan()
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            logger.error(f"📡 标签监听扫描异常（{type(e).__name__}: {e}）")
        # 周期每轮重读：/listen interval 改完立即作用于下一轮
        delay = max(60, int(state.LISTEN_INTERVAL_MINUTES) * 60)
        await asyncio.sleep(delay)


async def _chrome_report_loop():
    """Chrome 下载台账定时上传（2026-10-31 owner 定档）：每
    CHROME_REPORT_INTERVAL_MINUTES 把 chrome 报告传 115 的 userBot报告/日期/。

    成功只记日志（避免烦扰）；失败才通知——网络/挂载恢复后下一轮自然补上。
    本地必有存档（ops_report 的 userbot_reports/日/），上传失败不丢数据。
    """
    from . import ops_report
    await asyncio.sleep(300)   # 启动 5 分钟后先出第一份
    while True:
        try:
            res = await asyncio.to_thread(ops_report.export_reports, ["chrome"])
            if res.get("ok"):
                logger.info("📊 Chrome 台账已传 115："
                            f"{res.get('remote_dir')}（{len(res.get('files', []))} 个文件）")
            else:
                logger.warning(f"📊 Chrome 台账上传未完成：{res.get('note')}")
                try:
                    await notify.notify_user(
                        f"📊 Chrome 台账上传未完成：{res.get('note')}\n"
                        f"本地存档：{res.get('local_dir')}")
                except Exception:
                    pass
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            logger.error(f"📊 Chrome 台账生成异常（{type(e).__name__}: {e}）")
        await asyncio.sleep(CHROME_REPORT_INTERVAL_MINUTES * 60)


async def _state_backup_loop():
    """每日状态备份（2026-11-01 owner 定档）：Runtime DB 快照 + 去重/监听/
    台账等关键状态文件打包传 115——机器没了也能恢复全部状态。

    不含任何 secrets（tg_secrets.json 在仓库根，不在打包范围）。本地 zip
    滚动保留 2 份；115 侧「系统备份」类型保留 7 份（prune keep_by_type）。
    """
    from . import cd2_api
    from . import maintenance
    from . import ops_report
    import zipfile
    await asyncio.sleep(600)   # 启动 10 分钟后首跑（错开启动高峰）
    while True:
        try:
            db_path = await asyncio.to_thread(
                maintenance.backup_db, RUNTIME_DIR)
            stamp = time.strftime("%Y%m%d-%H%M")
            zip_path = os.path.join(RUNTIME_DIR,
                                    f"系统备份_{stamp}.zip")
            members = [db_path] + [
                os.path.join(RUNTIME_DIR, name)
                for name in ("bili_archive.txt", "x_archive.txt",
                             "x_state.json", "caption_filter.json",
                             "sql_templates.json", "chrome_tasks.json",
                             "watch_dirs.json")
                if os.path.isfile(os.path.join(RUNTIME_DIR, name))]
            with zipfile.ZipFile(zip_path, "w",
                                 zipfile.ZIP_DEFLATED) as z:
                for p in members:
                    z.write(p, os.path.basename(p))
            from .dup_scan import dated_report_dir
            target = dated_report_dir()
            ok, note = await asyncio.to_thread(
                cd2_api.upload_to_115, [zip_path], target)
            if ok:
                logger.info(f"🗄 状态备份已传 115：{target}"
                            f"（{len(members)} 个成员文件）")
                try:
                    await asyncio.to_thread(
                        ops_report.prune_old_reports,
                        keep_by_type={"系统备份": 7})
                except Exception as e:
                    logger.warning(f"🗄 备份去旧失败（不影响本次上传）：{e}")
            else:
                logger.warning(f"🗄 状态备份上传失败：{note}")
            import glob
            zips = sorted(glob.glob(os.path.join(RUNTIME_DIR,
                                                 "系统备份_*.zip")),
                          key=os.path.getmtime, reverse=True)
            for old_zip in zips[2:]:
                try:
                    os.remove(old_zip)
                except OSError:
                    pass
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            logger.error(f"🗄 状态备份异常（{type(e).__name__}: {e}）")
        await asyncio.sleep(STATE_BACKUP_INTERVAL_HOURS * 3600)


async def _whitelist_scan_loop():
    """白名单扫描生产者后台循环：按 WHITELIST_SCAN_INTERVAL_SECONDS 补漏。

    与标签监听是两套独立配置/游标（chain='wl'）；**不跟随 LISTEN_ENABLED**——
    白名单没有总开关概念，/wl del 移除聊天即停。在线时事件生产者兜实时，
    这里只负责补停机缺口，周期可以放宽。异常一律兜住；被 main 取消时以
    CancelledError 收尾。
    """
    if not state.RUNTIME_DB_READY:
        logger.warning("📋 白名单扫描循环未启动（Runtime DB 不可用）")
        return
    await asyncio.sleep(LISTEN_STARTUP_DELAY_SECONDS)
    while True:
        try:
            await wl_scan.scan_all()
        except (KeyboardInterrupt, asyncio.CancelledError):
            raise
        except Exception as e:
            logger.error(f"📋 白名单扫描异常（{type(e).__name__}: {e}）")
        await asyncio.sleep(WHITELIST_SCAN_INTERVAL_SECONDS)


def _install_stop_handlers(stop_event):
    """把 SIGINT/SIGTERM 转成「设 STOP_EVENT 优雅退出」，接管 telethon 对
    KeyboardInterrupt 的吞并。

    run_until_disconnected 内部有 except KeyboardInterrupt，若不加信号处理器，
    Ctrl-C 会被它吞掉后当普通断开处理 → 稳态守护会立刻重连，Ctrl-C 就失效了。
    这里把两个信号都转为设 STOP_EVENT，由 main 取消服务任务收尾；第二次信号
    直接强制退出（os._exit，兜底进程已卡死的情况）。非 Unix 平台不支持则忽略。
    """
    loop = asyncio.get_running_loop()

    def _on_signal(signame):
        if stop_event.is_set():
            logger.warning(
                f"⚠️ 收到第二次 {signame}，强制退出"
            )
            os._exit(1)
        logger.info(f"🛑 收到 {signame}，正在保存并退出...")
        stop_event.set()

    for sig, name in (
        (signal.SIGINT, "Ctrl-C(SIGINT)"),
        (signal.SIGTERM, "SIGTERM"),
    ):
        try:
            loop.add_signal_handler(sig, _on_signal, name)
        except (NotImplementedError, RuntimeError, ValueError):
            # 非 Unix / 非主线程：保持默认（Ctrl-C 会以 KeyboardInterrupt 打断）
            logger.warning(f"无法注册 {name} 信号处理器，改用默认行为")
            continue


async def new_message_handler(event):
    try:
        message = event.message

        # ── 套壳 app 的 Telegram 中转通道（2026-11-01）──────────────
        # 手机上 Tailscale 与代理互斥（安卓单 VPN），app 的分享不走直连：
        # 它持 bot token 经 Bot API 以 bot 身份把「🛰 <原文>」发进 bot
        # 对话，主账号在这里收到。只认 🛰 标记前缀——bot 发的其它消息
        # （控制面板通知等）一律照旧忽略；标记不在通知前缀清单里（单测钉）。
        _relay_text = (message.message or "").strip()
        if (
            state.BOT_ID
            and event.chat_id == state.BOT_ID
            and _relay_text.startswith(api_server.APP_RELAY_MARKER)
        ):
            _payload = _relay_text[len(api_server.APP_RELAY_MARKER):].strip()
            if _payload:
                spawn(api_server.handle_app_relay(_payload), "App relay")
            return

        # 只处理 Saved Messages（"me"）与白名单 chat
        chat_kind, source_override = whitelist.classify_message_chat(
            event.chat_id, state.MY_ID, state.WHITELIST_CHATS
        )
        if chat_kind is None:
            return
        is_me = chat_kind == "me"

        media_type = get_media_type(message)
        file_name = None

        try:
            file_name = message.file.name if message.file else None
        except Exception:
            pass

        chat_label = (
            "Saved Messages" if is_me else f"白名单 chat（{source_override}）"
        )
        logger.info(
            f"📨 {chat_label} 收到消息 | "
            f"ID={message.id} | "
            f"media={media_type} | "
            f"grouped={getattr(message, 'grouped_id', None)} | "
            f"file={file_name or 'None'} | "
            f"has_document={'yes' if message.document else 'no'} | "
            f"has_photo={'yes' if message.photo else 'no'}"
        )

        text = (message.message or "").strip()

        # 快捷指令（如发 1 = /cmdhis，2026-09-24）：Saved Messages 同样生效；
        # 在命令与 URL 解析之前，精确命中映射才触发
        if is_me:
            shortcut = commands.resolve_shortcut(text)
            if shortcut and await commands.handle_command(event, shortcut):
                return

        # 处理命令（只在 Saved Messages 生效）
        if is_me and text.startswith("/"):
            handled = await commands.handle_command(event, text)
            if handled:
                return

        # 裸 pd tag（pd-f-i63PDdZL 等）→ 清理云端中转（2026-12-15 owner：
        # 忘了链接时直接发 tag 即可）。在链接分流之前拦——否则会被当成
        # 普通文字记进命名标注槽。
        if is_me and pd_dl.is_pd_tag(text):
            async def _pd_clean_job():
                out = await asyncio.to_thread(pd_dl.clean_reply, text)
                try:
                    await event.reply(out, link_preview=False)
                except Exception as e:
                    logger.warning(f"🧹 pd 清理回执失败：{e}")
            spawn(_pd_clean_job(), "pd 清理")
            return

        # ========================================================
        # 链接分流（单一实现 routing.py）：抖音/IG → 种子 → iwara → B站 →
        # X → t.me → 外链台账。三个文本入口共用同一份识别与参数构造，
        # 各入口只保留自己的交付方式。链接解析只在 Saved Messages 生效
        # （白名单 chat 仅下载媒体）。
        # ========================================================
        if is_me:
            # 程序通知先排除（2026-12-08 文件名污染事故）：通知正文常带
            # t.me/站点链接（「📥 开始下载」附「原消息：<链接>」），而链接
            # 分流排在本判定之前——通知会被当成「用户粘贴的分享」，剩余
            # 正文记进命名标注槽，随后到达的相册副本全部继承（实测 18 条
            # 历史记录、9 个文件被塞进整段通知）。带回落零宽标记或命中
            # 前缀表都在 is_cleanup_message 里，这里统一兜住；带媒体的
            # 副本它一律返回 False（is_downloadable 优先），不误伤。
            if cleanup.is_cleanup_message(message):
                logger.info(f"🧹 程序通知，跳过链接分流：{text[:50]!r}")
                return
            # 消息自身带媒体时不抢 t.me / iwara：caption 里的链接不构成
            # 下载指令，媒体本身先按附件下载；其余分支与媒体无关照旧分流。
            _allow = routing.SURFACE_ME
            if is_downloadable(message):
                _allow = tuple(k for k in _allow
                               if k not in ("tme", "iwara"))
            decision = routing.classify(
                text, allow=_allow, message=message,
                entities=getattr(message, "entities", None) or [],
                skip_ledger_for_forwarded=True)

            if decision.kind in ("douyin", "instagram"):
                logger.info(
                    f"🔎 检测到 {len(decision.extra['douyin_urls'])} 个抖音"
                    f"链接、{len(decision.extra['instagram_urls'])} 个 "
                    "Instagram 链接")
                spawn(routing.execute(decision, surface="me"),
                      "平台链接转发")
                return

            if decision.kind == "torrent":
                logger.info(
                    f"🧲 Saved Messages 收到种子直链："
                    f"{decision.urls[0][:60]}")
                _torrent_decision = decision

                async def _torrent_job():
                    res = await routing.execute(_torrent_decision,
                                                surface="me")
                    try:
                        await event.reply(res.message, link_preview=False)
                    except Exception as e:
                        logger.warning(f"🧲 离线结果回帖失败：{e}")
                    try:
                        await notify.notify_user(res.message)
                    except Exception as e:
                        logger.warning(f"🧲 离线结果通知失败：{e}")

                spawn(_torrent_job(), "种子离线任务")
                return

            if decision.kind in ("iwara", "iwara_dup"):
                # iwara 走 Chrome Agent 命令入口，它自己回帖（含「已提交」
                # 「Agent 未运行」「URL 无效」）；重复判定在 execute 内短路、
                # 不会进 handle_chrome_command，所以只有 iwara_dup 需要补回执。
                res = await routing.execute(decision, event=event,
                                            surface="me")
                if res.kind == "iwara_dup":
                    await event.reply(res.message, link_preview=False)
                return

            # 站点链接统一回执（2026-12-07 补 wnacg/asmr/ehentai）：classify
            # 认这三类，但这里此前没有分支——裸链接掉到「纯文本 = 转发评论
            # 标注」，既不下载也不进台账。入口必须跟上 routing._ALL_LINK_TYPES。
            if decision.kind in ("bili", "x", "wnacg", "asmr", "ehentai"):
                res = await routing.execute(decision, surface="me")
                await event.reply(res.message, link_preview=False)
                return

            # t.me 帖子链接：bot 自己就是 Telegram 客户端，直接拉原帖媒体
            # 入队——不再落外链台账。粘贴文本剥掉链接后的剩余部分当命名
            # 标注（与手工转发评论同款继承）。
            if decision.kind == "tme":
                label = decision.extra.get("label")
                if label:
                    _record_me_label(label)
                    logger.info(f"🏷 t.me 粘贴标注：\"{label}\"")
                _tme_decision = decision

                async def _tme_job():
                    try:
                        res = await routing.execute(_tme_decision,
                                                    surface="me")
                        out = res.message
                    except Exception as e:
                        logger.exception(f"t.me 处理异常：{e}")
                        out = f"❌ t.me 处理异常：{type(e).__name__}"
                    try:
                        await event.reply(out, link_preview=False)
                    except Exception as e:
                        logger.warning(f"t.me 回执回帖失败：{e}")

                spawn(_tme_job(), "t.me 直下任务")
                return

            # 其余外链（MEGA/网盘等）→ 手动外链台账。转发消息不记
            # （2026-10-30）：台账语义是「我在外面找到的链接」，频道帖
            # 自带链接转发进来不算手工外链。
            if decision.kind == "ledger":
                res = await routing.execute(decision, surface="me")
                await event.reply(res.message, buttons=res.buttons or None,
                                  link_preview=False)
                return

        # 判断是否是可下载媒体
        if not is_downloadable(message):
            # Saved Messages 里的一条「纯用户评论」：转发带 caption 的媒体前在
            # 输入框打的字（Telegram 把它发成评论消息、媒体紧跟其后，评论不进
            # 转发副本的 caption）。记作待关联标注，让随后窗口内到达的媒体在
            # 下载命名时拼上。排除命令/抖音链接（前面已早退）/程序消息（命令
            # 回复、通知等由 is_cleanup_message 判定）——只有像样的人类短文本
            # 才当作评论记录。
            if (
                is_me
                and text
                and not _is_registered_command(text)
                and not cleanup.is_cleanup_message(message)
            ):
                _record_me_label(text)
                logger.info(f"🏷 记录待关联转发评论：\"{text}\"")
            else:
                logger.info(
                    f"消息 ID={message.id} 没有检测到可下载媒体，忽略"
                )
            return

        logger.info(
            f"📦 检测到可下载媒体 | 类型={media_type} | "
            f"文件={file_name or '无文件名'}"
        )

        # 入队持久化下载（重启不丢任务），不阻塞消息监听。
        # Saved Messages：直接入队下载原消息（不变）。
        # 白名单 chat：媒体记为持久化转发任务（origin='wl'），由常驻 Worker
        # 转发进收藏夹再入队下载那份转发副本——副本自带「转发自」来源头
        # （用户在收藏夹看得出处/落盘目录），目录下载时经 fwd_from 自动解析
        # 回原来源。来源禁转由 Worker 回退直下原消息；停机漏掉的由扫描
        # 生产者按 wl 游标补。
        if is_me:
            spawn(_enqueue_me(message), "收藏夹媒体入队")
        else:
            # /dyu 在途目录戳：解析 bot（用户名含 douyin）回流的下一个
            # 视频盖作者目录章，落 <抖音>/<作者子目录>/ 而非默认 bot 文件夹
            try:
                _uname = (getattr(getattr(message, "chat", None),
                                  "username", "") or "").lower()
                if "douyin" in _uname:
                    from . import douyin_batch as _dyb
                    _stamped = _dyb.pop_bot_stamp()
                    if _stamped:
                        _subdir, _aweme = _stamped
                        source_override = f"抖音/{_subdir}"
                        logger.info(
                            f"🎵 解析 bot 回流视频已盖目录戳：{source_override}")
                        if _aweme:
                            spawn(_settle_dyu_task(_aweme), "/dyu 回流归位")
            except Exception:
                pass
            # 白名单双通道（2026-09-13）：事件生产者只**记任务**，转发由
            # listener_worker 受控执行；停机漏掉的由 wl 扫描生产者按游标补。
            spawn(
                record_whitelist_media(message, event.chat_id,
                                       source_override), "白名单媒体记录")

    except Exception as e:
        logger.exception(f"❌ 消息处理异常：{e}")


async def _settle_dyu_task(aweme_id):
    """/dyu 销账：解析 bot 已送回该作品的视频（目录戳消费即证据），
    把对应的 url 重试任务移出队列——留在榜上只会空转（owner 指令：
    无次数上限、不转交收尾）。视频本体由白名单流下载（已在本消息）。"""
    try:
        matched = None
        for r in list(state.QUEUE.get("retry") or []):
            if str(aweme_id) in str(r.get("url") or ""):
                matched = r
                break
        if matched is None:
            return
        state.QUEUE["retry"].remove(matched)
        queue._save_after_mutation(matched, "delete")
        stats.emit_event("REMOVED", task_id=matched["id"],
                         label=matched.get("final_name"),
                         why="dyu_settled")
        logger.info(
            f"🎵 /dyu 销账：bot 已送回作品 {aweme_id}，任务出榜"
            f"（{matched.get('final_name', '')[:40]}）")
    except Exception as e:
        logger.warning(f"🎵 /dyu 销账失败（不影响下载）：{e}")


def _build_media_record(message, chat_id, source_override, source_link=None,
                        album_caption=None, user_label=None, parent_date=None,
                        parent_caption=None):
    """组装一条 media 队列任务记录（入队展示与实际下载命名共用同一规则）。

    album_caption：相册无自身文字的成员继承到的同组说明（**fallback**：消息自己
    有文字就用它自己的）。转发副本本身没有 caption，把它持久化进记录，下载/列表
    展示命名时无文字图片即可沿用相册标题（而非 photo_时间戳 兜底）。
    user_label：手工转发评论（待关联标注，见 _record_me_label）。代码加 '#' 后
    拼到命名最前，下载/展示与入队保持一致；持久化供重启后下载侧沿用。
    parent_caption：讨论组评论继承到的频道原帖 caption（**强制**：盖过评论自己
    的文字——「👍」这种评论文字没有命名价值，原帖标题才是信息）。
    parent_date：讨论组评论继承到的频道原帖日期（ISO 字符串，见
    sources.resolve_origin_snapshot）。**入队时快照**，不留给下载 worker 事后再
    查——原帖被编辑/删除时 retry 出来的文件名必须还是同一个（任务书 §5）。

    caption 的取舍只有 naming.effective_caption 一处，且它与 download_file 用的是
    同一个调用——列表展示名与实际落盘名因此不可能漂移。
    """
    text = (message.message or "").strip()
    file_name = None
    try:
        file_name = message.file.name if message.file else None
    except Exception:
        pass
    label = file_name or (text[:50] if text else f"消息 {message.id}")
    record = {
        "kind": "media",
        "chat_id": chat_id,
        "msg_id": message.id,
        "source_override": source_override,
        "label": label,
        # 入队时算好最终文件名，列表展示与实际下载命名保持一致
        "final_name": compute_final_filename(
            message,
            caption=effective_caption(message, parent_caption, album_caption),
            label=user_label,
            date_override=parse_date(parent_date),
        ),
        # 转发消息链到原频道消息；否则用消息自身 chat 生成
        "source_link": (
            source_link if source_link is not None
            else message_source_link(message, chat_id)
        ),
    }
    if album_caption:
        record["album_caption"] = album_caption
    if user_label:
        record["user_label"] = user_label
    if parent_date:
        record["parent_date"] = parent_date
    if parent_caption:
        record["parent_caption"] = parent_caption
    return record


def _origin_caption(origin):
    """频道原帖快照 → 命名用说明（无则 None），走 parent_caption 槽（**强制**）。

    刻意**不**复用 album_caption：那个槽是 fallback（消息有字就用消息的），
    而原帖标题要盖过评论自己那句「👍」。两者语义不同，混用一个槽会连相册命名
    一起改坏（见 naming.effective_caption）。
    """
    if not origin:
        return None
    return (origin.get("caption") or "").strip() or None


def _origin_folder(origin):
    """频道原帖快照 → 落盘目录名（无则 None）。

    B 是 A 的评论时，B 下载的文件与 A 放同一个目录（用户要求）——副本自身的
    fwd_from 指向讨论组，不覆盖的话评论会另起一个「××群组/」目录。
    """
    if not origin:
        return None
    return (origin.get("source_name") or "").strip() or None


def _origin_date(origin):
    """频道原帖快照 → ISO 日期串（无则 None），随记录持久化。"""
    if not origin or origin.get("date") is None:
        return None
    try:
        return origin["date"].isoformat()
    except Exception:
        return None


async def _enqueue_me(message, no_label_wait=False, chat_id=None,
                      source_override=None, label_override=None):
    """Saved Messages 原消息入队：相册无自身文字的成员先继承同组说明再入队。

    no_label_wait：启动对账补入队时为 True——跳过尾随评论的宽限等待
    （停机窗口的评论若真存在，等不到；不为对账拖慢启动）。

    chat_id：下载 Worker 回拉媒体的坐标（2026-11-03 t.me 直下）。缺省
    None = state.MY_ID（收藏夹原消息，转发/直发场景）；t.me 帖子链接拉来
    的频道原帖必须传频道自身 id——消息 id 在频道坐标系里，落在收藏夹
    坐标系只会「原消息已被删除」。

    source_override：落盘一级目录（2026-12-09 t.me 传频道标题）。显式传入
    时优先于频道原帖快照的目录名——否则 t.me 直下会落 downloads/未分类/。

    label_override：显式标注/目录（2026-12-09 t.me 的链接后文本）。优先于
    5 秒全局标注槽——拉帖耗时超过窗口时槽里已过期，目录参数会静默丢失。
    只有 t.me 这类「入口已经解析出标注」的链路需要传。

    手工转发评论（窗口内的待关联标注）一并继承为命名标注——Telegram 把它发成
    「评论 + 紧跟媒体」；一条评论后连续转发的 N 条媒体都拿到同一条标注。
    实测评论事件也可能落在媒体之后（同批更新的事件循环调度顺序不定），故到
    达时无待关联标注就先等一小段宽限（ME_LABEL_GRACE_SECONDS）再取一次，给
    尾随评论一个落地机会；已有标注时不等待、立即继承。
    """
    user_label = label_override
    if user_label is None:
        user_label = _take_me_label()
        if user_label is None and ME_LABEL_GRACE_SECONDS > 0 \
                and not no_label_wait:
            await asyncio.sleep(ME_LABEL_GRACE_SECONDS)
            user_label = _take_me_label()
    # 目录 + 扩展名过滤指令（2026-12-09）：/目录 -e jpg png。放在取说明
    # 之前——被过滤的成员不必再发网络请求取相册说明。
    from .naming import media_member_ext, parse_label_directives
    user_label, source_subdir, exclude_ext = parse_label_directives(
        user_label or "")
    if exclude_ext and media_member_ext(message) in set(exclude_ext):
        logger.info(
            f"⏭️ 扩展名过滤跳过入队：{media_member_ext(message)}"
            f"（指令 {' '.join(exclude_ext)}，消息 {message.id}）")
        return False
    if user_label:
        logger.info(f"🏷 媒体 {message.id} 继承转发评论标注：\"{user_label}\"")
    album_caption = await _maybe_album_caption(message)
    origin = await resolve_origin_snapshot(message)
    # 启动对账补入队：消息对象上带有重建的目录标注（_reconcile_saved_media）
    # ——放在解析之后，避免被空标注覆盖
    if not source_subdir and getattr(message, "_reconcile_subdir", None):
        source_subdir = str(getattr(message, "_reconcile_subdir"))
    # 溯源快照：频道原帖的 peer/msg（2026-09-18）——/retry 视图生成
    # t.me 跳转链接，死文件可回原帖重新转发救回
    origin_chat = origin.get("peer_id") if origin else None
    origin_msg = origin.get("channel_post") if origin else None
    return await enqueue_media(
        message,
        state.MY_ID if chat_id is None else chat_id,
        source_override or _origin_folder(origin),
        album_caption=album_caption,
        user_label=user_label or None,
        parent_date=_origin_date(origin),
        parent_caption=_origin_caption(origin),
        source_subdir=source_subdir,
        origin_chat_id=origin_chat,
        origin_msg_id=origin_msg,
    )


async def enqueue_media(message, chat_id, source_override, source_link=None,
                        album_caption=None, user_label=None, src=None,
                        parent_date=None, parent_caption=None,
                        source_subdir=None, origin_chat_id=None,
                        origin_msg_id=None):
    """把一条媒体消息入队下载（持久化，重启不丢任务）。

    source_link 显式传入时覆盖默认的来源链接；album_caption 为相册无文字
    成员继承到的同组说明（入队即随记录持久化，下载命名时使用）；user_label
    为手工转发评论标注（同样随记录持久化）；src 为台账输入侧来源标记
    （标签监听传 "listen"，缺省按 chat_id 归属推断 收藏/中转）。
    入队前先过重复媒体判重（tg:<file_unique_id> 两级：已下载索引 + 在途
    队列）：命中只拦下载不拦转发（白名单转发的「转发自」副本照旧留在收藏
    夹当书签），并通知；键拿不到或 /dedup off 时照常入队。
    """
    keys = dedup.media_keys(message)
    if keys:
        logger.info(f"🛡 判重键 {' '.join(keys)}（消息 {message.id}）")
    skip, notice = dedup.should_skip(keys)
    if skip:
        logger.info(f"⏭️ 重复媒体跳过入队（消息 {message.id}）")
        # 台账输入侧事件：收到但未产生下载任务（无 task_id，不进任务集）
        stats.emit_event("DEDUP_SKIPPED")
        try:
            await notify.notify_user(notice)
        except Exception as e:
            logger.warning(f"发送重复媒体通知失败：{e}")
        # 判重跳过 = 目标状态已达成（已下载或在途），对调用方按成功处理
        return True
    record = _build_media_record(
        message, chat_id, source_override, source_link,
        album_caption, user_label, parent_date, parent_caption,
    )
    if keys:
        record["dedup_keys"] = keys  # 在途判重 + 成功后 remember 复用
    if source_subdir:
        # 目录模式标注（/A#x）：落盘 = 原目录/source_subdir/...（payload
        # 自由字段，旧任务无此键零影响）
        record["source_subdir"] = source_subdir
    if origin_chat_id and origin_msg_id:
        # 溯源快照：频道原帖定位（/retry 视图的 ↪ 跳转链接数据源）
        record["origin_chat_id"] = origin_chat_id
        record["origin_msg_id"] = origin_msg_id
    # 返回是否真正入队（False = 持久化失败未入队，任务交上游恢复路径）
    return await queue.enqueue_and_start(record, src=src)


# ============================================================
# 白名单事件生产者：媒体事件 → 记持久化转发任务（转发归 listener_worker）
# ============================================================
async def record_whitelist_media(message, chat_id, source_override):
    """白名单 chat 媒体事件 → 记持久化转发任务（origin='wl'）。

    事件生产者只「记录」，不转发（与标签监听 Scanner 同构）：任务落
    listener_tasks，Worker 受控转发 + 入队下载。同一单元与扫描生产者并发
    产生时由唯一索引兜底，双转发结构上不可能。DB 不可用回退直下原消息
    （媒体不丢，只丢收藏夹副本——规格 §4.3）。
    """
    if getattr(message, "grouped_id", None):
        await _record_album_member(message, chat_id, source_override)
    else:
        await _record_single(message, chat_id, source_override)


def _stamped_origin(origin, chat_id, source_override):
    """/dyu 目录戳透传：handler 盖章的 source_override（≠ 白名单标题）时，
    作为转发任务的 source_name 写进 payload——副本下载落 <抖音>/<子目录>/，
    而非默认 bot 文件夹（2026-10-02 owner 需求）。"""
    if not source_override:
        return origin
    if source_override == (state.WHITELIST_CHATS or {}).get(int(chat_id)):
        return origin                     # 正常路径：没盖章
    merged = dict(origin) if origin else {}
    merged["source_name"] = source_override
    return merged


async def _record_single(message, chat_id, source_override):
    """单条媒体 → 一条收藏夹任务。"""
    if wl_scan.all_members_dedup_hit([message]):
        logger.info(
            f"⏭️ 白名单媒体 {message.id} 已下载过（dedup 前置），不建转发任务")
        return
    origin = await resolve_origin_snapshot(message)
    origin = _stamped_origin(origin, chat_id, source_override)
    caption = (message.message or "").strip()
    records = listener.build_saved_messages_task(
        chat_id, [message], caption, origin)
    try:
        runtime_db.enqueue_listener_tasks(chat_id, records,
                                          origin="wl", chain="wl")
        logger.info(f"📋 白名单媒体已记任务：{chat_id} #{message.id}")
    except runtime_db.DbUnavailable as e:
        logger.warning(
            f"📋 记白名单任务失败（DB 不可用），回退直下原消息 "
            f"#{message.id}：{e}")
        await _fallback_direct_download(message, chat_id, source_override,
                                        origin)


async def _fallback_direct_download(message, chat_id, source_override,
                                    origin=None):
    """回退直下原消息（DB 不可用；不转发、无收藏夹副本，媒体不丢）。"""
    try:
        await enqueue_media(
            message, chat_id, _origin_folder(origin) or source_override,
            parent_date=_origin_date(origin),
            parent_caption=_origin_caption(origin),
        )
    except Exception as e:
        logger.exception(f"白名单媒体直下回退也失败（msg_id={message.id}）：{e}")


# 找相册兄弟的窗口半径：Telegram 相册最多 10 个媒体且 id 连续，±10 足够。
_ALBUM_SIBLING_RANGE = 10

# 相册说明缓存（grouped_id → 说明文字）：一次相册洪峰里只读源 chat 一次，
# 同组其它无文字成员直接复用，避免并发洪峰压垮连接（见 _maybe_album_caption）。
# grouped_id 全局唯一，量级小（每天几十条），常驻内存即可。
_ALBUM_CAPTIONS = {}


async def _fetch_group_caption(message) -> str:
    """相册 caption 继承：在源 chat 里找同 grouped_id 且带文字的兄弟文本。

    仅当本消息自身无 caption 且属于相册（grouped_id 非空）时调用。相册说明
    只挂在其中一个成员上，从源 chat 拉一个以本消息为中心的 id 窗口（相册
    成员 id 连续、挨在一起），交给纯函数挑文字。读不到/失败返回空串，由
    调用方决定放弃继承——绝不阻塞入队/下载。
    """
    grouped_id = getattr(message, "grouped_id", None)
    msg_id = message.id
    if not grouped_id or not msg_id:
        return ""
    try:
        ids = list(
            range(max(1, msg_id - _ALBUM_SIBLING_RANGE),
                  msg_id + _ALBUM_SIBLING_RANGE + 1)
        )
        msgs = await asyncio.wait_for(
            state.client.get_messages(message.chat_id, ids=ids),
            timeout=QUEUE_FETCH_TIMEOUT,
        )
        siblings = msgs if isinstance(msgs, (list, tuple)) else []
        return pick_group_caption_text(siblings, grouped_id)
    except asyncio.TimeoutError:
        logger.warning(f"读取相册说明超时（msg_id={msg_id}），放弃继承")
        return ""
    except Exception as e:
        logger.warning(f"读取相册说明失败（msg_id={msg_id}）：{e}")
        return ""


def _associate_labels_chrono(msgs):
    """按时间序给媒体消息关联前置的「/目录」评论标注（纯函数，可单测）。

    返回 {msg_id: 子目录}。规则与实况路径一致（split_label_subdir）：
    评论以「/」开头且能解析出子目录才算标注；一条标注作用于其后的媒体，
    直到下一条标注或普通文本出现。
    """
    def _label_of(text):
        raw = str(text or "").strip()
        if not raw.startswith("/") or len(raw) < 2:
            return None
        body = raw[1:]
        if "#" in body:
            body = body.partition("#")[0]
        parts = [p for p in (sanitize_dirname(x) for x in body.split("/"))
                 if p]
        return "/".join(parts) or None

    pending = None
    out = {}
    for m in sorted(msgs, key=lambda x: x.id):
        text = (getattr(m, "message", "") or "").strip()
        lab = _label_of(text)
        if lab is not None:
            pending = lab          # 标注评论：生效于后续媒体
            continue
        if text and not getattr(m, "media", None):
            pending = None         # 普通文字：清空挂起标注
            continue
        if getattr(m, "media", None) and pending:
            out[m.id] = pending
    return out


async def _reconcile_saved_media():
    """启动对账兜底：直接拉收藏夹最近 100 条，补入队停机期间漏掉的媒体。

    catch_up（getDifference）对长停机的大缺口不保证完整（2026-10-10
    owner 实测：离线 5 天的转发未到达）——这条以「消息 ID 水位线」为准：
    水位线之上且是媒体的，逐条走 _enqueue_me（判重挡已下载，不会重复）。
    水位线存 runtime_db schema_meta；首跑只建水位线、不回灌历史。
    文本/命令不在对账范围（仍靠 catch_up）。"""
    from . import runtime_db as _rtdb

    wm_raw = _rtdb.get_schema_meta("paw_me_watermark")
    watermark = int(wm_raw) if wm_raw else None
    fetch = asyncio.ensure_future(
        state.client.get_messages(state.MY_ID, limit=100))
    try:
        msgs = await asyncio.wait_for(fetch, timeout=90)
    except asyncio.TimeoutError:
        fetch.cancel()
        logger.warning("📬 收藏夹对账拉取超时（跳过本轮）")
        return
    msgs = [m for m in (msgs or []) if m]
    if not msgs:
        return
    top_id = max(m.id for m in msgs)
    if watermark is None:
        _rtdb.set_schema_meta("paw_me_watermark", str(top_id))
        logger.info(f"📬 收藏夹对账：首跑建立水位线 {top_id}（不回灌历史）")
        return
    # 目录标注重建（owner 工作流：转发时发「/子目录」评论排序）——
    # 停机窗口里评论与媒体都躺在收藏夹，按时间序把最近的「/评论」
    # 关联给后续媒体，补入队时子目录不丢（2026-10-16 owner 实测缺失）
    labels = _associate_labels_chrono(msgs)
    missed = [m for m in msgs
              if m.id > watermark and is_downloadable(m)]
    if not missed:
        if top_id > watermark:
            _rtdb.set_schema_meta("paw_me_watermark", str(top_id))
        logger.info("📬 收藏夹对账：无漏网媒体")
        return
    missed.sort(key=lambda m: m.id)
    logger.warning(
        f"📬 启动对账：发现 {len(missed)} 条停机期间未入队的收藏夹媒体，"
        "补入队（判重挡已下载）")
    for m in missed:
        try:
            sub = labels.get(m.id)
            if sub:
                m._reconcile_subdir = sub
            await _enqueue_me(m, no_label_wait=True)
        except Exception as e:
            logger.warning(f"📬 补入队消息 {m.id} 失败（继续下一条）：{e}")
    _rtdb.set_schema_meta("paw_me_watermark", str(top_id))
    try:
        await notify.notify_user(
            f"📬 启动对账：补入队 {len(missed)} 条停机期间漏掉的收藏夹媒体"
            f"（消息 id 至 {max(m.id for m in missed)}）")
    except Exception:
        pass


async def _maybe_album_caption(message):
    """相册无自身文字的成员 → 同组说明（供下载/展示命名继承）；否则 None。

    仅当消息自身无文字且属相册（grouped_id 非空）时读源 chat 的兄弟消息；
    有文字、非相册或读取失败都返回 None（有文字时本消息自己的 caption 才是
    权威，无需继承）。I/O 只在必要且可行时发生，失败不阻塞入队/下载。

    一次相册洪峰（~20 个成员几乎同时到达）里，无文字成员共享同一条说明——
    只对第一个读源 chat 并缓存（仅缓存读到内容的成功结果；没读到的成员各自
    重试直到说明成员出现），避免每个成员都多发一次 get_messages 把连接压垮、
    拖出前一轮那种超时/降级。
    """
    if (message.message or "").strip() or not getattr(message, "grouped_id", None):
        return None
    grouped_id = message.grouped_id
    cached = _ALBUM_CAPTIONS.get(grouped_id)
    if cached:
        return cached
    cap = await _fetch_group_caption(message)
    if cap:
        _ALBUM_CAPTIONS[grouped_id] = cap
    return cap or None


# ============================================================
# 手工转发「评论 + 紧跟媒体」的前置标注
# ============================================================
# 转发带 caption 的媒体到收藏夹时，若在输入框里打了一句话再转发，Telegram 并
# 不会把这句话合并进转发副本的 caption——它变成「评论消息在前、媒体紧跟其后」
# 的两条（多转发则是一条评论 + N 条媒体）。这里把这条评论记作待关联标注：
# 窗口（ME_LABEL_WINDOW_SECONDS）内到达的媒体入队时都继承它，下载命名时代码加
# '#' 拼到文件名最前（<date> #标注 原caption …）。窗口只随到达时间自然过期，
# 取用不清空，一条评论后连续 N 条媒体都能拼上同一条标注。单线程事件循环内
# 访问，无需加锁。
_ME_PENDING_LABEL = None     # 最近一条待关联的用户评论文本
_ME_PENDING_LABEL_AT = 0.0   # 记录时刻的 time.monotonic()


def _is_registered_command(text):
    """是否已注册命令（/wl、/status 等）——评论捕获的排除判据。

    不能简单排除一切 '/' 开头：目录模式标注（/A#标注、/A/B）也以 / 开头。
    按 config.REGISTERED_COMMAND_NAMES 的注册名判定（bot 面板 + 收藏夹
    命令并集；bot._is_known_command 只含面板名单，会漏 /status 等纯收藏夹
    命令——2026-09-16 测试抓出后改为并集常量）。"""
    head = str(text or "").split(None, 1)[0][1:].split("@")[0].lower() \
        if str(text or "").startswith("/") else ""
    from . import config as config_mod
    return head in config_mod.REGISTERED_COMMAND_NAMES


def sanitize_dirname(name):
    """目录名清洗——唯一实现在 naming（tme/转发共用）。"""
    from .naming import sanitize_dirname as _impl
    return _impl(name)


def split_label_subdir(text):
    """目录模式解析——唯一实现在 naming.split_label_subdir（2026-12-09 收敛）。

      /A#标注 → ("标注", "A")     标注照常拼 # 进文件名（过 Caption 清洗）
      /A      → ("", "A")         无标注
      /A/B#x  → ("x", "A/B")      多级子目录
      其他    → (原文, None)      普通评论，原语义（整条拼 #，不覆盖目录）

    扩展名过滤指令（-e jpg png）由 naming.parse_label_directives 解析，
    本函数保持旧签名不受影响。"""
    from .naming import split_label_subdir as _impl
    return _impl(text)


def _record_me_label(text):
    """记住一条用户纯文本评论，作为随后到达媒体的待关联标注。"""
    global _ME_PENDING_LABEL, _ME_PENDING_LABEL_AT
    _ME_PENDING_LABEL = text
    _ME_PENDING_LABEL_AT = time.monotonic()


def _take_me_label():
    """取仍在新鲜窗口内的待关联标注；无/已过期返回 None。取用不清空。"""
    global _ME_PENDING_LABEL
    if not _ME_PENDING_LABEL:
        return None
    if time.monotonic() - _ME_PENDING_LABEL_AT > ME_LABEL_WINDOW_SECONDS:
        _ME_PENDING_LABEL = None
        return None
    return _ME_PENDING_LABEL


# ============================================================
# 白名单相册整组建任务协调
# ============================================================
# 相册到达白名单 chat 时是 N 条各自独立的媒体事件、共享 grouped_id。逐条建
# 任务会让 Worker 逐条转发、收藏夹里是 N 条散消息；要变成「一个相册」，整组
# 成员要放进**一条**任务（member_ids 进 payload，Worker 一次 forward 整组）。
# 第一个成员事件到达后不立即建任务，等一个攒批窗口让洪峰其余成员的事件落齐，
# 再从源 chat 拉权威完整成员列表，合成一条任务。与旧直转协调器同构，产出从
# 「转发」变「任务」。单线程事件循环内访问、无需加锁。
_WL_ALBUM_DEBOUNCE_SECONDS = 1.5  # 攒批窗口：等洪峰其余成员事件落齐
_WL_ALBUM_SETTLE_SECONDS = 5.0    # 建任务完成后保留协调条目的宽限（迟到成员直接忽略）
# key=(chat_id, grouped_id) → {"seen": {msg_id: msg}, "task": Task, "done": bool}
_WL_ALBUM_TASKS = {}


async def _record_album_member(message, chat_id, source_override):
    """相册成员事件：登记进组协调状态；首个成员负责起建任务协程。"""
    key = (chat_id, message.grouped_id)
    st = _WL_ALBUM_TASKS.get(key)
    if st is None:
        st = _WL_ALBUM_TASKS[key] = {"seen": {}, "task": None, "done": False}
    if st["done"]:
        return  # 整组已落盘；迟到的重复成员直接忽略（唯一索引双保险）
    st["seen"][message.id] = message
    if st["task"] is None:
        st["task"] = asyncio.create_task(
            _record_album_group(key, chat_id, source_override)
        )


async def _fetch_album_members(chat_id, grouped_id, lo_id, hi_id):
    """从源 chat 拉整组相册成员：以已见成员 id 跨度为心开窗口，过滤同组媒体。

    相册成员 id 在源 chat 里连续（同一组转发过去的），窗口半径
    _ALBUM_SIBLING_RANGE 足够覆盖整组。兜住事件洪峰里个别没触发/晚到的成员，
    也顺带拿到挂说明文字的那个成员。失败返回空列表，由调用方回退逐条单转。
    """
    try:
        ids = list(
            range(max(1, lo_id - _ALBUM_SIBLING_RANGE),
                  hi_id + _ALBUM_SIBLING_RANGE + 1)
        )
        msgs = await asyncio.wait_for(
            state.client.get_messages(chat_id, ids=ids),
            timeout=QUEUE_FETCH_TIMEOUT,
        )
        out = []
        for m in (msgs if isinstance(msgs, (list, tuple)) else []):
            try:
                if getattr(m, "grouped_id", None) == grouped_id and is_downloadable(m):
                    out.append(m)
            except Exception:
                continue
        out.sort(key=lambda m: m.id)
        return out
    except asyncio.TimeoutError:
        logger.warning(f"读取相册整组成员超时（grouped_id={grouped_id}），放弃")
        return []
    except Exception as e:
        logger.warning(f"读取相册整组成员失败（grouped_id={grouped_id}）：{e}")
        return []


async def _record_album_group(key, chat_id, source_override):
    """攒批窗口后整组建任务：拉权威成员 → dedup 前置 → 一条任务落盘。"""
    grouped_id = key[1]
    try:
        await asyncio.sleep(_WL_ALBUM_DEBOUNCE_SECONDS)

        st = _WL_ALBUM_TASKS.get(key)
        if st is None or st["done"]:
            return
        seen_ids = list(st["seen"].keys())
        if not seen_ids:
            return

        members = await _fetch_album_members(
            chat_id, grouped_id, min(seen_ids), max(seen_ids)
        )
        if not members:
            # 拉不到权威列表（读源 chat 失败等）→ 用已登记成员兜底建任务，
            # 媒体不丢；缺失成员由扫描生产者按游标补。
            members = [st["seen"][i] for i in sorted(seen_ids)]
            logger.warning(
                f"📋 相册建任务：未能从源 chat 取到完整成员"
                f"（grouped_id={grouped_id}，已登记 {len(members)} 个）")

        if wl_scan.all_members_dedup_hit(members):
            logger.info(
                f"📋 相册 {chat_id} 组 {grouped_id} 整组已下载过"
                "（dedup 前置），不建转发任务")
        else:
            caption = pick_group_caption_text(members, grouped_id)
            # 整组共用一次解析（同一单元的目标一致），别 N 个成员各查一遍
            origin = await resolve_origin_snapshot(members[0])
            records = listener.build_saved_messages_task(
                chat_id, members, caption, origin)
            try:
                runtime_db.enqueue_listener_tasks(chat_id, records,
                                                  origin="wl", chain="wl")
                logger.info(
                    f"📋 白名单相册已记任务：{chat_id} 组 {grouped_id}"
                    f"（{len(members)} 个成员）")
            except runtime_db.DbUnavailable as e:
                logger.warning(
                    f"📋 相册建任务失败（DB 不可用），逐条回退直下：{e}")
                for m in members:
                    await _fallback_direct_download(m, chat_id,
                                                    source_override, origin)

        st["done"] = True
        # 建完任务保留协调条目一段宽限，迟到成员事件直接忽略；再摘除防积累
        await asyncio.sleep(_WL_ALBUM_SETTLE_SECONDS)
        _WL_ALBUM_TASKS.pop(key, None)

    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.exception(f"相册建任务流程异常（grouped_id={grouped_id}）：{e}")
        _WL_ALBUM_TASKS.pop(key, None)


async def main():
    # 敏感配置检查：api_id / api_hash 缺失时给出明确提示（否则 create_client
    # 会用空凭据报出晦涩错误），bot_token 缺失仅禁用按钮菜单。
    if not API_ID or not API_HASH:
        logger.error(
            "❌ 未配置 Telegram API 凭据：请参照 tg_secrets.example.json "
            "在 %s 中填写 api_id / api_hash 后重新运行。",
            SECRETS_FILE,
        )
        return
    if not BOT_TOKEN:
        logger.warning(
            "ℹ️ 未配置 bot_token：按钮菜单不可用，下载等其余功能正常。"
            "如需菜单请在 %s 中补充 bot_token / bot_username。",
            SECRETS_FILE,
        )

    # 启动清理：此时尚无任何下载，安全地删除历史遗留的 .download 半成品
    # 临时文件（正常中断会由队列重启恢复，这里只清异常退出或文件名变更
    # 产生的孤儿文件，避免它们长期占用磁盘）。
    # 后台线程跑：全量 os.walk 在慢卷/网盘挂载上可能耗数分钟，曾把登录
    # 硬生生卡在启动清理后面（2026-11-30 实测一次 5 分钟+）。只清 7 天
    # 前的孤儿，与登录无依赖，不该挡住主流程。
    def _bg_temp_cleanup():
        try:
            _cleaned = cleanup.clean_temp_files()
            if _cleaned:
                logger.warning(
                    f"🧹 启动清理：删除 {_cleaned} 个遗留 .download 临时文件"
                )
        except Exception as e:
            logger.warning(f"启动清理 .download 临时文件失败：{e}")

    threading.Thread(target=_bg_temp_cleanup, name="startup-cleanup",
                     daemon=True).start()

    # 必须在事件循环内创建（见 CLAUDE.md「事件循环规则」一节）
    state.client = create_client()
    state.bot_client = None
    thread.load_thread_config()
    done_notify.load_config()
    dedup.load_dedup_config()
    caption_filter.load_caption_filter_config()
    # Runtime DB：业务状态层（SQLite）。**必须在队列/去重索引装载之前
    # 就绪**——load_queue_any / dedup.load_index 依它选 DB 或文件模式；
    # 也必须在登录前就绪。初始化失败只降级，绝不让 userbot 起不来。
    # v24 起还必须先于 load_listen_config：listener_rules 表是监听规则
    # 的真相源（JSON 是导出物），装载要从表里读。
    if runtime_db.init_db():
        state.RUNTIME_DB_READY = True
        migrated = listener.migrate_legacy_state()
        if migrated.get("chats") or migrated.get("tasks"):
            logger.warning(
                f"🗄 已从旧 listen_state.json 迁移：checkpoint {migrated['chats']} 个"
                f" / 待续做任务 {migrated['tasks']} 条"
                + (f"（跳过 {migrated['skipped']} 个已有游标）"
                   if migrated.get("skipped") else "")
                + ("，旧文件已改名 .migrated" if migrated.get("moved") else "")
            )
    else:
        state.RUNTIME_DB_READY = False
        logger.error(
            "🗄 Runtime DB 不可用：标签监听不启动，队列/历史/去重索引回落"
            "文件持久化（其余功能不受影响）"
        )
    # 监听规则装载：DB 就绪之后（v24 起 listener_rules 表是真相源；
    # DB 不可用时函数内部自行回落 JSON 层）。
    listener.load_listen_config()
    loaded = dedup.load_index()
    logger.info(f"🛡 去重索引已载入：{loaded} 条")
    state.WHITELIST_CHATS = whitelist.load_whitelist()
    state.DOWNLOAD_SEMAPHORE = AdjustableSemaphore(state.DOWNLOAD_CONCURRENCY)
    state.QUEUE_LOCK = asyncio.Lock()
    # （Runtime DB 初始化已前移到去重索引装载之前——队列/历史/去重装载都
    # 依赖它选 DB 或文件模式。）
    # 队列装载：sqlite 模式从 download_tasks 装载并一次性导入旧 JSON；
    # json 模式 / DB 未就绪读 download_queue.json（见 queue.load_queue_any）
    state.QUEUE = queue.load_queue_any()
    state.client.add_event_handler(new_message_handler, events.NewMessage())

    # 本地 API（套壳 app / 手机看板的唯一数据面）：**尽早拉起**——刻意排在
    # 用户登录 / bot 登录之前：两次登录都走代理，节点抖动时可能长时间
    # 无响应，API 不能陪葬（2026-11-01 实测两次卡死，公网看板 502）。
    # 此刻 state.QUEUE / runtime DB / 路径已全部就绪，start_api 只读这些。
    # 启动失败只告警，绝不影响主功能；随 STOP_EVENT 收尾（finally 统一取消）
    api_task = None
    if API_ENABLED:
        api_task = asyncio.create_task(api_server.start_api())

    logger.info("=====================")
    logger.info("🚀 TG Userbot v2.10 正在启动")
    logger.info(f"运行平台：{'Termux/Android' if IS_TERMUX else 'macOS/桌面'}")
    if PROXY:
        logger.info(f"代理：已启用（{PROXY[0]} {PROXY[1]}:{PROXY[2]}）")
    else:
        logger.info("代理：未启用（直连）")
    logger.info(
        "传输方式：{}".format(
            "混淆(Obfuscated)" if CONNECTION_TYPE == "obfuscated" else "TLS(Full)"
        )
    )
    logger.info(f"保存目录：{DOWNLOAD_DIR}")
    logger.info(f"日志文件：{LOG_FILE}")
    logger.info(
        f"监听范围：Saved Messages + 白名单 {len(state.WHITELIST_CHATS)} 个 chat"
    )
    for cid, title in sorted(state.WHITELIST_CHATS.items()):
        logger.info(f"  - 白名单：{title} ({cid})")
    logger.info(
        f"📥 下载队列：{len(state.QUEUE['tasks'])} 个任务 | "
        f"待重试 {len(state.QUEUE['retry'])} 个"
    )
    logger.info(
        "📡 标签监听：{}（规则 {} 条，周期 {} 分钟）"
        .format("开启" if state.LISTEN_ENABLED else "关闭",
                len(state.LISTEN_RULES), state.LISTEN_INTERVAL_MINUTES)
    )
    if BOT_TOKEN:
        logger.info(f"🤖 bot 菜单：{BOT_USERNAME}")
    if API_ENABLED:
        logger.info("🌐 本地 API：已启用（bind/port/token 见 tg_secrets.json api 段，"
                    "启动结果看 start_api 日志行）")
    logger.info("自动重试：3 次")
    logger.info(f"并发下载数：{state.DOWNLOAD_CONCURRENCY}（/thread 可调，每条占一条独立连接）")
    logger.info(
        f"抖音解析机器人：{DOUYIN_BOT_USERNAME}（链接转发，回复视频自动进收藏夹下载）"
    )
    logger.info(
        f"Instagram 解析机器人：{INSTAGRAM_BOT_USERNAME}（同上）"
    )
    logger.info("============================================")

    # （Runtime DB 初始化已前移到队列装载之前——队列装载依赖 RUNTIME_DB_READY）

    # 登录永不放弃（2026-10-02 生产教训：代理节点劣化时 start_with_retry
    # 的 10 次耗尽会 raise 出 main()，进程退出且 launchd 不拉起——系统
    # 整个死透、只能人肉发现）。这里包一层永久重试：30s 起步指数退避、
    # 封顶 5 分钟，节点恢复后自动上线。
    _login_delay = 30
    while True:
        try:
            await start_with_retry(state.client)
            break
        except asyncio.CancelledError:
            raise
        except (KeyboardInterrupt, SystemExit):
            raise
        except Exception as e:
            logger.error(
                f"❌ 登录重试耗尽（{type(e).__name__}: {str(e)[:80]}），"
                f"{_login_delay}s 后整体重来——节点恢复后系统自动上线"
            )
            await asyncio.sleep(_login_delay)
            # 上限 90s（原 300）：晚高峰机场掐 MTProto 是间歇性的，
            # 重试间隔短一点才能在它松手的第一个窗口抓住上线
            # （2026-12-02 实测：14:37 能登录、17:00 十一个节点全失败）
            _login_delay = min(_login_delay * 2, 90)

    me = await state.client.get_me()
    state.MY_ID = me.id

    logger.info(
        f"✅ 登录成功 | 用户：{me.first_name or ''} "
        f"{me.last_name or ''} | ID={state.MY_ID}"
    )

    # 启动补拉（2026-09-29）：_main_serve 的 catch_up 只覆盖「运行中断线
    # 重连」，覆盖不到「启动」——进程停机/登录重试窗口内 owner 发的消息
    # （如 .torrent 直链）不补拉就静默丢失。此处事件处理器已注册（1294），
    # catch_up 经更新循环拉回的增量能正常进处理链。失败只告警不断启动。
    try:
        await state.client.catch_up()
        logger.info("📬 启动补拉完成（停机窗口内的消息已追上）")
    except Exception as e:
        logger.warning(f"启动 catch_up 失败（停机窗口的消息可能有缺口）：{e}")

    # 启动对账兜底：catch_up 对长停机的大缺口不保证完整——直接拉收藏夹
    # 最近 100 条按 msg_id 水位线核对，漏掉的媒体补入队
    try:
        await _reconcile_saved_media()
    except Exception as e:
        logger.warning(f"📬 收藏夹启动对账失败（不影响启动）：{e}")

    # 建立多 worker 下载池：DOWNLOAD_CONCURRENCY 条独立连接并发拉文件，
    # 破掉主客户端单 socket 的聚合瓶颈。失败自动降级回单连接（功能不丢）。
    try:
        await workers.spawn_pool(state.DOWNLOAD_CONCURRENCY)
    except Exception as e:
        logger.exception(f"启动下载 worker 池失败：{e}")

    # 恢复持久化队列：重启前没跑完的任务自动重新执行
    if state.QUEUE["tasks"]:
        logger.info(f"📥 恢复下载队列：{len(state.QUEUE['tasks'])} 个任务")
        queue.recover_queue_tasks()
    if state.QUEUE["retry"]:
        logger.info(f"🔁 待重试列表：{len(state.QUEUE['retry'])} 个任务（手动重试）")

    # 任务事件日志裁剪（台账按 task_id 重建的数据源，保尾部控制体积）
    stats.migrate_and_trim_events()
    history.migrate_history_to_db()

    # 115 解压回传 worker（压缩包 → 本地解压 → 回传 + 对账）
    extract_worker_task = asyncio.create_task(
        extract_worker.extract_worker_loop())

    # Chrome Agent 结果通知轮询（读 chrome_tasks.json 终态 → 通知收藏夹）
    # 三个长驻循环必须保存引用：asyncio 对 Task 只持弱引用，裸 create_task
    # 可能让任务被 GC 静默杀死（同 CLAUDE.md 第一条纪律，2026-11-08 补齐）。
    chrome_notify_task = asyncio.create_task(chrome_client.notify_loop())

    # Chrome 下载台账定时上传 115（成功静默，失败才通知）
    chrome_report_task = asyncio.create_task(_chrome_report_loop())

    # 每日状态备份（DB 快照+状态文件 → 115）
    state_backup_task = asyncio.create_task(_state_backup_loop())

    # bot 按钮菜单：登录失败只影响菜单，不影响主功能
    if BOT_TOKEN:
        try:
            state.bot_client = create_bot_client()
            await start_with_retry(state.bot_client, bot_token=BOT_TOKEN)
            bot_me = await state.bot_client.get_me()
            state.BOT_ID = bot_me.id
            state.bot_client.add_event_handler(
                bot.bot_message_handler, events.NewMessage()
            )
            state.bot_client.add_event_handler(
                bot.bot_callback_handler, events.CallbackQuery()
            )
            logger.info(f"✅ bot 菜单已启用：{BOT_USERNAME}（ID={state.BOT_ID}）")
            # 启动补拉（2026-11-10，对齐 keepalive 重连路径）：进程停机窗口
            # 里发到 bot 对话的消息与 🛰 app 中继，Telegram 对 bot 账号不保证
            # 离线回放——不 catch_up 就静默丢失（收藏夹主客户端在 1760 有
            # 同款启动补拉）。
            try:
                await state.bot_client.catch_up()
                logger.info("🤖 bot 启动补拉完成（停机窗口的对话已追上）")
            except Exception as e:
                logger.warning(
                    f"🤖 bot 启动 catch_up 失败（停机窗口的 bot 对话可能有缺口）：{e}")
            try:
                await bot.register_bot_commands(state.bot_client)
            except Exception as e:
                logger.warning(f"注册 bot 命令面板失败（不影响菜单）：{e}")
        except Exception as e:
            logger.error(f"❌ bot 菜单启动失败（不影响主功能）：{e}")
            state.bot_client = None
            state.BOT_ID = None

    if os.access(DOWNLOAD_DIR, os.W_OK):
        logger.info("✅ 保存目录可访问")
    else:
        if IS_TERMUX:
            logger.error("❌ 保存目录不可写，请检查 Termux 存储权限")
        else:
            logger.error("❌ 保存目录不可写，请检查目录权限")

    logger.info(
        "🟢 TG Userbot v2.10 已启动，等待 Saved Messages / 白名单 chat 的媒体与抖音链接"
    )
    logger.info("💡 测试：在 Saved Messages 发送 /status")
    logger.info("💡 下载：把文件转发到 Saved Messages")
    logger.info("💡 抖音：把抖音链接发送到 Saved Messages")
    logger.info("💡 Instagram：把 Instagram 链接发送到 Saved Messages")
    logger.info("💡 诊断：发送消息后，日志必须出现‘📨 Saved Messages 收到消息’")

    # 启动自动清理任务
    cleanup.load_clear_interval()
    cleanup.load_bot_clean_config()
    state.CLEAR_TIME_CHANGED = asyncio.Event()

    cleanup_task = None
    if AUTO_CLEAN_SAVED_MESSAGES:
        cleanup_task = asyncio.create_task(cleanup.cleanup_loop())
        # 启动时先清理一次已经过期的程序消息（Saved Messages 与 bot 对话）
        await cleanup.cleanup_saved_messages_once()
        await cleanup.cleanup_bot_chat_once()

    # ========================================================
    # 稳态：主客户端 / bot 连接各自掉线自动重连，进程保持存活直到收到停止信号。
    # SIGINT/SIGTERM → 设 STOP_EVENT → 取消服务任务 → 收尾退出（信号处理器在
    # 稳态才开始注册，登录等启动阶段 Ctrl-C 仍以 KeyboardInterrupt 直接打断）。
    # ========================================================
    state.STOP_EVENT = asyncio.Event()
    _install_stop_handlers(state.STOP_EVENT)

    bot_keepalive_task = None
    if BOT_TOKEN and state.bot_client is not None:
        bot_keepalive_task = asyncio.create_task(_bot_keepalive())
    main_serve_task = asyncio.create_task(_serve_supervisor())
    keepalive_ping_task = asyncio.create_task(_keepalive_ping_loop())
    maintenance_task = asyncio.create_task(_maintenance_loop())
    retry_sweeper_task = asyncio.create_task(_retry_sweeper())
    # 标签监听：Scanner（定时生产任务）+ Worker（常驻受控执行）
    listener_task = asyncio.create_task(_listener_loop())
    listener_worker_task = None
    if state.RUNTIME_DB_READY:
        # 启动时必须先恢复过期租约（§24）：上次进程崩溃遗留的 PROCESSING
        # 任务否则会一直卡到租约自然到期。
        recovered = listener_worker.recover_expired()
        if recovered:
            logger.warning(f"🗄 启动恢复：{recovered} 条租约过期的监听任务已回到待执行")
        listener_worker_task = listener_worker.start_worker()
        # 历史回扫续扫（/listen history 被中断的）：判重三层挡重复，
        # 从状态文件游标继续
        try:
            listener.resume_interrupted_history_scans()
        except Exception as e:
            logger.warning(f"📡 历史回扫续扫失败（忽略，可 /listen history 重跑）：{e}")
    # 白名单扫描生产者（停机补漏链）：与标签监听扫描并列的独立循环
    wl_scan_task = None
    if state.RUNTIME_DB_READY:
        wl_scan_task = asyncio.create_task(_whitelist_scan_loop())
        # 历史回扫定期复核（对账）：done 条目每 24h 全量重扫一遍，
        # 抓「扫完后才编辑补标签」的漏网（判重幂等，建任务数即审计结果）
        history_recheck_task = asyncio.create_task(
            listener.history_recheck_loop())
    else:
        history_recheck_task = None
    # wnacg 漫画 worker（串行下载 → 115 云下载 → /115x 解压管线）
    wnacg_task = None
    # asmr 音声 worker（串行逐文件 → 本地 DATA_ROOT/asmr/RJ号/）
    asmr_task = None
    cmdq_task = None
    health_monitor_task = None
    pawb_task = None
    bili_task = None
    acg_task = None
    x_task = None
    pix_task = None
    pd_watch_task = None
    notify_replay_task = None
    if state.RUNTIME_DB_READY:
        wnacg_task = asyncio.create_task(wnacg.wnacg_worker_loop())
        asmr_task = asyncio.create_task(asmr_dl.asmr_worker_loop())
        # bili 下载 worker（串行一次一条 → DB 队列，2026-11-05 迁移）
        bili_task = asyncio.create_task(bili_dl.bili_worker_loop())
        # acgdb.de 目录串行下载 worker（/acg → acgdb_tasks）
        acg_task = asyncio.create_task(acgdb_dl.acgdb_worker_loop())
        # X / Pixiv 下载 worker（同款 DB 队列，2026-11-05 迁移）
        x_task = asyncio.create_task(x_dl_mod.x_worker_loop())
        pix_task = asyncio.create_task(pixiv_dl_mod.pixiv_worker_loop())
        # pixeldrain 完成观察器（.ok 落地 → 通知 + 台账，2026-11-06 补盲）
        pd_watch_task = asyncio.create_task(
            pd_dl.completion_watch_loop())
        # 通知重发循环（断连窗口积压的完成/失败通知，每 10 分钟补发）
        notify_replay_task = asyncio.create_task(_notify_replay_loop())
        # 指令回放：启动时补离线指令 + 周期扫水位线（兜重连缺口）
        try:
            recovered_cmds = cmdq.recover_stale_running()
            if recovered_cmds:
                logger.info(f"📥 启动恢复：{recovered_cmds} 条中断指令回到待执行")
            total, fails = await cmdq.replay_all()
            if total["found"]:
                logger.info(f"📥 启动回放：扫 {total['scanned']} 条，"
                            f"执行 {total['executed']} 成功 / "
                            f"{total['failed']} 失败 / {total['stale']} 过期")
                if total["failed"]:
                    await cmdq._notify_failed(fails, total["failed"])
        except asyncio.CancelledError:
            # 2026-12-03 事故：断线时 Telethon 取消 pending future，
            # CancelledError 从 get_messages 穿出。它不是 Exception 子类，
            # 原来的 except Exception 捕不到 → main() 退出 → 进程消失
            # （14:25 日志无 SIGTERM 却有完整收尾）。真停服照旧上抛，
            # 网络层取消只跳过启动回放（周期循环会补）。
            if state.STOP_EVENT is not None and state.STOP_EVENT.is_set():
                raise
            logger.warning("📥 启动回放被网络层取消（非停服），跳过"
                           "（周期回放会兜底）")
        except Exception as e:
            logger.warning(f"📥 启动回放失败（周期循环会兜底）：{e}")
        cmdq_task = asyncio.create_task(cmdq.replay_loop())
        # 卡死哨兵：DB 快照判卡死 + 代理失联，通知带 30min 冷却
        health_monitor_task = health.start_monitor()
        # 上次扫描被重启打断 → 重新排队（2026-11-27：待办队列弹出的
        # 扫描被重启打死时，队列项已弹走、状态只在内存——静默丢失）
        try:
            pawchive.recover_interrupted_scan()
        except Exception as e:
            logger.warning(f"🐾 恢复被打断的扫描失败：{e}")
        # Pawchive 定期 backfill：所有已扫作者轮巡回填（对账三层挡重复，
        # 串行+节流防风控），让位人工扫描
        pawb_task = asyncio.create_task(pawchive.backfill_loop())
        # 扫描失败自动重试循环（2026-11-19 owner：失败不要每次人工重发）
        paw_retry_task = asyncio.create_task(pawchive._scan_retry_loop())
    # Pawchive worker（帖子生命周期 → Chrome Agent 批量下载）
    pawchive_worker_task = None
    if state.RUNTIME_DB_READY:
        recovered_paw = pawchive_worker.recover_expired()
        if recovered_paw:
            logger.warning(
                f"🗄 启动恢复：{recovered_paw} 条租约过期的 Pawchive 帖子已回到待处理")
        pawchive_worker_task = pawchive_worker.start_worker()


    # ── 重启恢复汇总（2026-10-25「重启不丢在途任务」定档）──
    # 有 DB 租约的 worker 上面各自恢复过；这里补齐无租约的长任务
    # （查重扫描遗留 run / 查重表执行中断 / gallery-dl 系下载中断自动
    # 续跑），并聚合成一条通知——用户一眼知道重启救回了什么。
    _recovery_notes = []
    # 前面各恢复段在 RUNTIME_DB_READY=False 时不会定义这些计数——
    # 用 locals() 安全取（缺省 0），避免汇总块把启动炸掉
    _cnt = locals()
    if _cnt.get("recovered"):
        _recovery_notes.append(
            f"监听任务 {_cnt['recovered']} 条回到待执行")
    if _cnt.get("recovered_cmds"):
        _recovery_notes.append(
            f"中断指令 {_cnt['recovered_cmds']} 条回到待执行")
    if _cnt.get("recovered_paw"):
        _recovery_notes.append(
            f"Pawchive 帖子 {_cnt['recovered_paw']} 条回到待处理")
    try:
        from . import dup_scan as _dup_scan
        _n = _dup_scan.recover_stale_runs()
        if _n:
            _recovery_notes.append(f"查重扫描 {_n} 条遗留 running 已标记中止"
                                   "（/115dup scan 重扫）")
    except Exception as e:
        logger.warning(f"🧹 查重遗留 run 启动清理失败：{e}")
    try:
        from . import ops_apply as _ops_apply
        _mark = _ops_apply.recover_interrupted()
        if _mark:
            _recovery_notes.append(
                f"查重表执行被重启打断：{_mark.get('csv')}"
                "——重发同命令幂等续跑（已处理行自动跳过）")
    except Exception as e:
        logger.warning(f"📋 查重表执行中断标记读取失败：{e}")
    # X/Pixiv 续跑（2026-11-05 队列统一）：不再有 RUNNING_MARK 内存标记——
    # xn/xi_tasks 表的过期租约由 worker recover_startup 回 PENDING 自动续跑
    try:
        from . import torrent_offline as _torrent_offline
        _nwatch = await _torrent_offline.resume_offline_watchers()
        if _nwatch:
            _recovery_notes.append(
                f"115 离线守望重建：{_nwatch} 个在途任务恢复完成通知")
    except Exception as e:
        logger.warning(f"🧲 离线守望重建失败：{e}")
    if _recovery_notes:
        logger.warning("🔄 重启恢复：" + "；".join(_recovery_notes))
        try:
            from . import notify as _notify
            await _notify.notify_user(
                "🔄 重启恢复：\n- " + "\n- ".join(_recovery_notes))
        except Exception:
            pass
    # Runtime Reporter（只读观察者）：发启动通知 + 后台刷新状态面板
    reporter_instance, reporter_task = await _start_reporter()

    try:
        await state.STOP_EVENT.wait()
        logger.info("🛑 收到停止信号，正在收尾退出...")
    finally:
        # Reporter 的关闭通知必须赶在客户端被拆掉之前发；stop() 内部带超时，
        # Telegram 不可用时也只是多等一会儿，绝不阻塞退出（规格 §28）。
        if reporter_instance is not None:
            try:
                await reporter_instance.stop()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("🤖 Reporter 关闭通知失败（不影响退出）")
        # gallery-dl 系子进程先回收（X/Pixiv 中断下载；to_thread 里的
        # 子进程不受协程取消影响，不杀会成孤儿与续跑并发打架）
        try:
            from . import x_dl as _x_dl
            _x_dl.shutdown_children()
        except Exception as e:
            logger.warning(f"🐦 gallery-dl 子进程停机回收失败：{e}")
        # 取消后台服务任务：主客户端挂在 run_until_disconnected，取消会触发其
        # finally 里的 disconnect，随后以 CancelledError 收尾；bot 探活/重放
        # 扫描/Reporter 主循环同理。
        for t in (main_serve_task, bot_keepalive_task, retry_sweeper_task,
                  reporter_task, listener_task, listener_worker_task,
                  wl_scan_task, history_recheck_task, wnacg_task, asmr_task,
                  bili_task, acg_task, x_task, pix_task, pd_watch_task,
                  notify_replay_task,
                  cmdq_task, health_monitor_task,
                  pawchive_worker_task, api_task,
                  extract_worker_task, chrome_notify_task,
                  chrome_report_task, state_backup_task):
            if t is not None:
                t.cancel()
        for t in (main_serve_task, bot_keepalive_task, retry_sweeper_task,
                  reporter_task, listener_task, listener_worker_task,
                  wl_scan_task, history_recheck_task, wnacg_task, asmr_task,
                  bili_task, acg_task, x_task, pix_task, pd_watch_task,
                  notify_replay_task,
                  cmdq_task, health_monitor_task,
                  pawchive_worker_task, api_task,
                  extract_worker_task, chrome_notify_task,
                  chrome_report_task, state_backup_task):
            if t is not None:
                try:
                    await t
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.exception("后台服务任务清理出错")
        # Worker 已在取消时把手上的任务放回 PENDING；这里兜底再释放一次
        listener_worker.release_inflight()
        pawchive_worker.release_inflight()
        try:
            wnacg.release_inflight()
        except Exception as e:
            logger.warning(f"📖 wnacg 在途任务释放失败：{e}")
        try:
            bili_dl.release_inflight()
        except Exception as e:
            logger.warning(f"📺 bili 在途任务释放失败：{e}")
        try:
            acgdb_dl.release_inflight()
        except Exception as e:
            logger.warning(f"🗂 acgdb 在途任务释放失败：{e}")
        try:
            x_dl_mod.release_inflight()
        except Exception as e:
            logger.warning(f"🐦 x 在途任务释放失败：{e}")
        try:
            pixiv_dl_mod.release_inflight()
        except Exception as e:
            logger.warning(f"🎨 pixiv 在途任务释放失败：{e}")
        try:
            asmr_dl.release_inflight()
        except Exception as e:
            logger.warning(f"🎧 asmr 在途任务释放失败：{e}")
        try:
            extract_worker.release_inflight()
        except Exception as e:
            logger.warning(f"🗜 115 解压在途任务释放失败：{e}")
        runtime_db.close_db()
        # 断开下载 worker 连接（尽力而为，不影响主客户端退出）
        try:
            await workers.shutdown()
        except Exception:
            pass
        if cleanup_task:
            cleanup_task.cancel()
            try:
                await cleanup_task
            except asyncio.CancelledError:
                pass
