"""指令回放（/cmdq）——离线期间的指令不丢：水位线回放 + 台账恰好执行一次。

owner 场景（2026-10-24）：userbot 不在线时发的指令会丢。真相：消息躺在
聊天历史里没丢，丢的是消费——实时更新通道在长离线后有缺口，指令层没有
回放兜底（媒体层早有启动对账）。

机制：
    入口聊天（bot 对话 + 收藏夹 + config.CMDQ_EXTRA_INTAKES 可选频道）
      实时路径：commands.handle_command 照常处理，入账 + 推水位线
      回放路径：启动后/周期扫描拉水位线之后的历史
        → 是指令 → cmd_ledger 入账（UNIQUE(chat_id,msg_id)：恰好一次）
        → 过期保护：received 距今 > CMDQ_STALE_DAYS → STALE 跳过（⏭）
        → 执行（shim event 走同一 handle_command）→ ✅/❌
    水位线对**每条扫到的消息**推进（指令与否），成功失败都推进——不卡队列。

标记（best-effort，失败不影响执行）：对原消息打表情反应
    ⏳ 已入队 → ✅ 成功 / ❌ 失败 / ⏭ 过期跳过
查询：/cmdq [成功|失败|待执行|全部]；报告：ops_report collector。
"""
import asyncio
import time

from . import config
from . import runtime_db
from . import state
from .log import logger

TEXT_PREFIX = "📥"
_REPLAY_SCAN_MESSAGES = 3000    # 每次回放最多回看的消息数（2026-11-19 扩：
                                # bot 对话被进度/面板消息高频刷屏，100 条
                                # 窗口在刷屏下会罩不住真实断连窗口）
_REPLAY_LOOP_SECONDS = 300.0    # 周期回放（兜住重连缺口）
_OK_MARK = "✅"
_FAIL_MARK = "❌"
_QUEUED_MARK = "⏳"
_STALE_MARK = "🕳"


# ============================================================
# shim event：回放执行时替身（commands 只用 reply/message/client）
# ============================================================
class _ReplayMessage:
    def __init__(self, msg_id, text, reply_to_msg_id=None):
        self.id = int(msg_id)
        self.message = text
        self.reply_to_msg_id = reply_to_msg_id


class ReplayEvent:
    """handle_command 的最小替身：回复统一发 bot 对话（owner 交互面），
    原消息 id/文本保留供 /cmdhis 类路径使用。"""

    def __init__(self, chat_id, msg_id, text, reply_to_msg_id=None):
        try:
            self.chat_id = int(chat_id)
        except (TypeError, ValueError):
            self.chat_id = str(chat_id)
        self.message = _ReplayMessage(msg_id, text, reply_to_msg_id)
        self.out = False
        self.client = None    # 惰性：client 属性极少被用（/cmdhis 删除路径）

    async def reply(self, payload, **kwargs):
        cli = state.bot_client
        if cli is None:
            return None
        kwargs.pop("buttons", None)      # 回放不带交互按钮（无人点）
        kwargs.setdefault("link_preview", False)
        return await cli.send_message(
            state.MY_ID, str(payload)[:4000], **kwargs)


# ============================================================
# 判定：文本是不是指令（以已注册指令名打头）
# ============================================================
APP_RELAY_MARKER = "🛰 "   # 与 api_server.APP_RELAY_MARKER 同值（避免环 import）


# 回放需人工确认的写操作命令（2026-11-22 事故：历史 /pd /retry_all 被
# 回放重放执行——pixeldrain 目录从头重下、wnacg 任务重投）。查询/状态类
# 不在清单（幂等无害，回放直接跑）。
_REPLAY_WRITE_COMMANDS = {
    "pd", "pd_start", "retry", "retry_all", "retry_del",
    "queue_del", "x", "pixiv", "wnacg", "asmr", "115x", "dyu",
    "chrome", "paw_plan", "paw_retry", "listen_add", "listen_del",
    "wl_add", "wl_del", "clean", "cookie", "bili_cookie", "cookie_set",
    "memo_add", "memo_del", "sql", "sqlt", "sqlt_add", "sqlt_del",
    "sh", "restart", "up", "extract", "thread", "dedup",
    "del", "pdclean", "cd2", "listen_interval", "caption_filter",
    # 2026-12-08：全量历史回扫（288 万条翻页）被重放实测。回放一律人工确认；
    # 用户主动发的实时命令不走本名单，不受影响。
    "listen_history",
}

# 新鲜度豁免（2026-11-27 owner：今早重启间隙发的 /paw_plan 被当历史回放
# 静默拦截，"没跑也找不到"）。消息发出距今 ≤ 该窗口的写指令 = 用户此刻
# 的真实意图（重启/断连间隙漏处理的），回放直接补执行；更老的才拦。
_REPLAY_FRESH_SECONDS = 15 * 60


def msg_age_seconds(m):
    """回放消息的年龄（秒）；无日期返回 None（按陈旧处理——安全默认）。"""
    d = getattr(m, "date", None)
    if d is None:
        return None
    try:
        from datetime import datetime, timezone
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - d).total_seconds())
    except Exception:
        return None


def msg_date_ts(m):
    """消息发出时刻（epoch 秒）。跨客户端一致（message id 不一致），
    台账按它做去重锚点（2026-11-30）。"""
    d = getattr(m, "date", None)
    if d is None:
        return None
    try:
        from datetime import timezone
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return d.timestamp()
    except Exception:
        return None


def is_app_relay_text(text):
    """🛰 app 中转消息（套壳 app 分享直达）：「🛰 <request_id> <原文>」。"""
    return str(text or "").strip().startswith(APP_RELAY_MARKER)


def is_command_text(text):
    q = str(text or "").strip()
    if not q.startswith("/"):
        return False
    head = q.split()[0].lstrip("/").split("@")[0].lower()
    if not head:
        return False
    names = getattr(config, "REGISTERED_COMMAND_NAMES", ()) or ()
    return head in names or head in {"wnacg", "115x", "115dup", "115inv"}


# ============================================================
# 反应标记（best-effort）
# ============================================================
async def _mark(chat_id, msg_id, emoji):
    try:
        from telethon.tl.functions.messages import SendReactionRequest
        from telethon.tl.types import ReactionEmoji
        def _is_bot(cid):
            try:
                return int(cid) == int(state.MY_ID or 0)
            except (TypeError, ValueError):
                return False
        cli = state.bot_client if _is_bot(chat_id) else state.client
        if cli is None:
            return
        await cli(SendReactionRequest(
            peer=int(chat_id), msg_id=int(msg_id),
            reaction=[ReactionEmoji(emoticon=emoji)], big=False))
    except Exception as e:
        logger.debug(f"📥 标记反应失败（忽略）：{chat_id}/{msg_id} {emoji} {e}")


# ============================================================
# 执行一条已入账指令
# ============================================================
async def execute_ledger_row(row, stale_days=None, confirmed=False,
                             msg_age=None):
    """台账行执行（指令 → handle_command；🛰 中转 → handle_app_relay）。

    confirmed=True：人工 /cmdq confirm 已批准——写操作拦截旁路（2026-11-27
    修复：此前 confirm 再执行仍撞拦截，闸门只进不出，被拦命令永远放不
    出来）。msg_age：消息发出年龄（秒），≤ _REPLAY_FRESH_SECONDS 的写
    指令是重启间隙漏掉的现发指令，直接补执行不拦。"""
    chat_id, msg_id, cmd_text = row["chat_id"], row["msg_id"], row["cmd_text"]
    stale_days = stale_days or int(getattr(config, "CMDQ_STALE_DAYS", 7))
    text = cmd_text
    # 🛰 app 中转（2026-11-22 补盲区）：重放走同一 handle_app_relay——
    # 断连窗口的 app 分享此前是回放盲区（6 条实测丢失）。过期保护同指令。
    if is_app_relay_text(text):
        from . import routing as _routing
        from . import state as _state
        if _state.client is None:
            return runtime_db.CMD_PENDING   # 主客户端未就绪，留待下轮
        if time.time() - float(row["received_at"] or 0) > stale_days * 86400:
            runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_STALE,
                                  error=f"离线超过 {stale_days} 天，跳过未执行")
            await _mark(chat_id, msg_id, _STALE_MARK)
            logger.info(f"📥 回放跳过（过期 🛰）：{text[:40]}")
            return runtime_db.CMD_STALE
        payload = text.strip()[len(APP_RELAY_MARKER):].strip()
        # request_id 前缀分离（与 api_server._split_relay_payload 同规则，
        # 独立实现避免 import 入口模块——架构守卫）：只切第一段空格，
        # 其余整体是原文。2026-12-05：曾 split(" ", 2) 只取 parts[1]，
        # 「标题 + 链接」的链接落在 parts[2] 被丢——带标题的分享回放全是
        # 「未识别」（当日日志 10/10），断连补漏形同虚设。
        parts = payload.split(" ", 1)
        request_id = None
        body = payload
        if (len(parts) == 2 and len(parts[0]) == 32
                and all(c in "0123456789abcdefABCDEF" for c in parts[0])):
            request_id, body = parts[0], parts[1].strip()
        # 幂等台账：与实时链路（api_server.dispatch_link_text）同一张
        # api_requests（2026-12-05）。实时已受理的分享不再二次分流（此前
        # 每条中转都被回放再路由一遍）；实时漏掉的（断连窗口）由这里首次
        # 认领并执行。台账不可用按无幂等继续——它只防重复，不是任务真相源。
        claimed = False
        if request_id:
            try:
                claim_state, _first = runtime_db.api_request_claim(request_id)
            except Exception as e:
                logger.warning(f"📥 🛰 回放幂等台账不可用（按无幂等继续）：{e}")
                claim_state = "new"
            if claim_state == "done":
                runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_SUCCESS)
                await _mark(chat_id, msg_id, _OK_MARK)
                logger.info(f"📥 回放跳过 🛰 中转（实时链路已受理）：{body[:48]}")
                return runtime_db.CMD_SUCCESS
            if claim_state == "processing":
                # 实时链路正在处理：留 PENDING，下轮回放/重投扫描再看
                logger.info(f"📥 回放暂缓 🛰 中转（实时链路处理中）：{body[:48]}")
                return runtime_db.CMD_PENDING
            claimed = True
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_RUNNING)
        # 消息替身：抖音/Instagram 分流读 message.id / message.message
        # （id 用真实消息 id——与实时链路同键，处理中会被判重跳过）
        shim = _ReplayMessage(msg_id, body)
        try:
            decision = _routing.classify(body, allow=_routing.SURFACE_API,
                                         message=shim)
            if not decision.handled:
                res, result = None, {"ok": False, "routed": None}
            else:
                res = await _routing.execute(decision, surface="app")
                # RouteResult 没有 .ok 字段（2026-11-30 实测 AttributeError）：
                # 该异常会中断整批回放，后续截图里的 PENDING 遗孤就是这么来的。
                result = {"ok": bool(getattr(res, "handled", True)),
                          "routed": getattr(res, "kind", None),
                          "message": getattr(res, "message", "") or ""}
        except BaseException:
            # 含 CancelledError：认领必须释放，否则实时链路漏掉、回放又
            # 没跑完的分享会被后来的回放当成「处理中」而卡住
            if claimed:
                try:
                    runtime_db.api_request_release(request_id)
                except Exception:
                    pass
            raise
        if claimed:
            try:
                if result.get("ok"):
                    runtime_db.api_request_complete(request_id, result)
                else:
                    # 失败结果不缓存（同实时链路）：未识别的分享日后可再回放
                    runtime_db.api_request_release(request_id)
            except Exception as e:
                logger.warning(f"📥 🛰 回放幂等台账写入失败（忽略）：{e}")
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_SUCCESS)
        await _mark(chat_id, msg_id,
                    _OK_MARK if result.get("ok") else _FAIL_MARK)
        logger.info(f"📥 回放受理 🛰 中转：{body[:48]} → "
                    f"{result.get('routed') or '未识别'}")
        if claimed and result.get("ok"):
            # 回放首次受理（实时链路漏掉的那条）：补发与实时链路同款的
            # 受理回执——app 端拿不到同步回执，全靠这条通知知道分享进来了
            try:
                from . import notify as _notify
                await _notify.notify_user(
                    f"📲 分享直达已受理（离线补投）\n{result.get('message', '')}")
            except Exception:
                pass
        return runtime_db.CMD_SUCCESS
    """执行台账里一条 PENDING 指令；终态落账 + 标记。返回终态。"""
    if time.time() - float(row["received_at"] or 0) > stale_days * 86400:
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_STALE,
                              error=f"离线超过 {stale_days} 天，跳过未执行")
        await _mark(chat_id, msg_id, _STALE_MARK)
        logger.info(f"📥 回放跳过（过期）：{cmd_text[:40]}")
        return runtime_db.CMD_STALE
    # 写操作命令回放拦截（2026-11-22 事故：回放窗口扩到 3000 后把历史
    # /pd /retry 全部重放——pixeldrain 目录从头重下 + wnacg 重投）。
    # 回放只自动执行幂等安全命令；写操作标 CONFIRM 待人工 /cmdq 确认。
    # 两个旁路（2026-11-27）：
    #   * confirmed=True —— /cmdq confirm 已人工批准，必须放行执行；
    #   * 消息发出 ≤15 分钟 —— 重启/断连间隙漏掉的现发指令（owner 实测
    #     09:25 发 /paw_plan 09:26 被回放静默拦截），是当前意图不是历史
    #     误重放，补执行并如实回执。
    head = cmd_text.strip().split()[0].lstrip("/").split("@")[0].lower() \
        if cmd_text.strip() else ""
    # 空格形子命令归一（2026-12-08 事故）：名单用下划线形（listen_add /
    # paw_plan），但回放取的是原文首词。此前 /paw plan、/listen history
    # 这类「首词只读、子命令写」的命令一律按只读放行——实测一次重启把
    # 已完成的 /listen history 归位重放，288 万条全量回扫又从头跑了一遍。
    _parts = cmd_text.strip().lstrip("/").split()
    sub_head = (f"{_parts[0].split('@')[0].lower()}_{_parts[1].lower()}"
                if len(_parts) >= 2 else "")
    write_cmd = head in _REPLAY_WRITE_COMMANDS or \
        sub_head in _REPLAY_WRITE_COMMANDS
    fresh = (msg_age is not None
             and msg_age <= _REPLAY_FRESH_SECONDS)
    if write_cmd and not (confirmed or fresh):
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_CONFIRM)
        await _mark(chat_id, msg_id, "⏸")
        logger.info(f"📥 回放拦截写操作命令（待 /cmdq 确认）：{cmd_text[:40]}")
        return runtime_db.CMD_CONFIRM
    if write_cmd and not confirmed:
        logger.info(f"📥 写指令为刚发出（{msg_age:.0f}s 前），回放补执行："
                    f"{cmd_text[:40]}")
    from . import commands
    ev = ReplayEvent(chat_id, msg_id, cmd_text)
    try:
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_RUNNING)
        handled = await commands.handle_command(ev, cmd_text)
        status = runtime_db.CMD_SUCCESS if handled \
            else runtime_db.CMD_FAILED
        error = None if handled else "指令未识别（无 handler 处理）"
    except asyncio.CancelledError:
        runtime_db.finish_cmd(chat_id, msg_id, runtime_db.CMD_PENDING)
        raise
    except Exception as e:
        status, error = runtime_db.CMD_FAILED, f"{type(e).__name__}: {e}"
        logger.exception(f"📥 回放执行异常：{cmd_text[:40]}")
    runtime_db.finish_cmd(chat_id, msg_id, status, error=error)
    await _mark(chat_id, msg_id,
                _OK_MARK if status == runtime_db.CMD_SUCCESS else _FAIL_MARK)
    logger.info(f"📥 回放执行{'成功' if status == runtime_db.CMD_SUCCESS else '失败'}："
                f"{cmd_text[:60]}" + (f"（{error}）" if error else ""))
    return status


# ============================================================
# 回放扫描：水位线之后的历史 → 入账 → 逐条执行
# ============================================================
async def replay_chat(chat_id, execute=True):
    """扫一个入口聊天：水位线后的消息逐条推进；指令入账并（可选）执行。
    返回 {scanned, found, executed, failed, stale}。"""
    # "me" 与 MY_ID 是同一个收藏夹：归一到数字键，共用同一条水位线
    # （否则 replay_all 会扫两遍、同一指令入两行——2026-11-30 修）
    if str(chat_id).strip().lower() == "me" and state.MY_ID:
        chat_id = int(state.MY_ID)

    def _is_bot_chat(cid):
        try:
            return int(cid) == int(state.MY_ID or 0)
        except (TypeError, ValueError):
            return False
    # 拉 history 必须用主客户端：bot 账号 API 无权 GetHistory
    #（2026-10-24 实测 "API access for bot users is restricted"）；
    # 主客户端对 bot 对话（与自己的 bot 的私聊）同样可读。
    cli = state.client
    if cli is None:
        return {"scanned": 0, "found": 0, "executed": 0, "failed": 0,
                "stale": 0}
    cursor = runtime_db.get_cmd_cursor(chat_id) or 0
    try:
        peer = int(chat_id)
    except (TypeError, ValueError):
        peer = chat_id          # "me" 原样
    got = await cli.get_messages(peer,
                                 limit=_REPLAY_SCAN_MESSAGES,
                                 min_id=cursor, reverse=True)
    msgs = [m for m in (got or []) if m is not None and m.id > cursor]
    res = {"scanned": len(msgs), "found": 0, "executed": 0,
           "failed": 0, "stale": 0, "parked": 0}
    if not msgs:
        return res
    pending_rows = []
    for m in msgs:
        text = (m.message or "").strip()
        # 🛰 app 中转消息（2026-11-22 补盲区）：实时链路有专门分支处理，
        # 回放链路此前只认 / 指令——断连窗口的 app 分享静默丢失（6 条
        # 实测）。入账 + 重放走同一 handle_app_relay。
        is_relay = is_app_relay_text(text)
        if is_command_text(text) or is_relay:
            res["found"] += 1
            if runtime_db.record_cmd(chat_id, m.id, text,
                                     msg_date=msg_date_ts(m)):
                pending_rows.append((chat_id, m.id, msg_age_seconds(m)))
                await _mark(chat_id, m.id, _QUEUED_MARK)
        # 水位线对每条消息推进（指令与否；成功失败无关——不卡队列）
        runtime_db.advance_cmd_cursor(chat_id, m.id)
    if not execute:
        return res
    parked = []
    for chat_id_, msg_id_, age_ in pending_rows:
        try:
            row = runtime_db.get_cmd_status(chat_id_, msg_id_)
            if row and row["status"] == runtime_db.CMD_PENDING:
                st = await execute_ledger_row(row, msg_age=age_)
                if st == runtime_db.CMD_SUCCESS:
                    res["executed"] += 1
                elif st == runtime_db.CMD_FAILED:
                    res["failed"] += 1
                elif st == runtime_db.CMD_STALE:
                    res["stale"] += 1
                elif st == runtime_db.CMD_CONFIRM:
                    res["parked"] += 1
                    parked.append(row)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            # 单条炸掉不能连累同批后续（2026-11-30：🛰 回放 AttributeError
            # 让后面 3 条命令永远停在 PENDING）。落 FAILED 并继续。
            logger.exception(f"📥 回放单条异常（继续后续）："
                             f"{chat_id_}/{msg_id_}：{e}")
            try:
                runtime_db.finish_cmd(
                    chat_id_, msg_id_, runtime_db.CMD_FAILED,
                    error=f"{type(e).__name__}: {e}")
            except Exception:
                pass
            res["failed"] += 1
    # 拦截必须可见（2026-11-27 owner：今早 4 条 /paw_plan 被静默拦成 ⏸，
    # "没跑也找不到"）。一次性列出本轮被拦命令与放行方式。
    if parked:
        try:
            from . import notify
            lines = ["⏸ 回放拦截写操作指令（防历史重放误执行）", ""]
            for r in parked[:10]:
                lines.append(f"  #{r['id']}｜{str(r['cmd_text'])[:44]}")
            lines += ["", "查看：/cmdq 待确认　放行：/cmdq confirm <编号>"]
            await notify.notify_user("\n".join(lines))
        except Exception as e:
            logger.warning(f"📥 拦截通知发送失败（不影响回放）：{e}")
    return res


async def retry_stranded(min_age=120.0, limit=30):
    """兜底：水位线已越过、但从未执行的 PENDING 行。

    来源：回放扫描中途异常（2026-11-30 RouteResult 崩溃）、进程重启把
    RUNNING 归位。这些行水位线不会再扫到，不补执行就永远停在"未处理"。
    补执行仍走 execute_ledger_row：无消息年龄 → 写指令按陈旧拦截进
    CONFIRM，安全性不变。"""
    if state.client is None:
        return 0
    rows = runtime_db.list_cmd_ledger(status=runtime_db.CMD_PENDING,
                                      limit=200)
    now = time.time()
    n = 0
    for r in rows:          # 新账先补（旧账多半已过 7 天，随缘转 STALE）
        if now - float(r["received_at"] or 0) < min_age:
            continue
        try:
            await execute_ledger_row(r)
            n += 1
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"📥 补执行失败（{r['cmd_text'][:40]}）：{e}")
        if n >= limit:
            break
    return n


def _stopping():
    """是不是真的在停服（SIGTERM/SIGINT 已置 STOP_EVENT）。

    2026-12-03 事故：断线时 Telethon 对 pending future 调 cancel()，
    CancelledError 从 get_messages 里穿出来——和「停服取消」同一个异常
    类型。启动回放当时只 except Exception（CancelledError 是 BaseException
    的子类，捕不到），于是网络层一次取消就让 main() 退出、整个进程消失
    （14:25 无 SIGTERM 日志却完整收尾，就是这个）。这里用 STOP_EVENT
    区分：置位=真停服（照旧上抛），未置位=网络层取消（记日志跳过本轮）。"""
    ev = getattr(state, "STOP_EVENT", None)
    return bool(ev is not None and ev.is_set())


async def replay_all(execute=True):
    """全部入口聊天回放。返回聚合结果与失败明细。"""
    chats = []
    if getattr(state, "BOT_ID", None):
        # bot 对话的 peer = BOT_ID（主客户端视角私聊的对方是 bot）——
        # 此前用 MY_ID 会读成收藏夹（自己跟自己），水位线错位且永远扫
        # 不到 🛰 中转消息（2026-11-22 6 条 app 分享丢失的根因之一）
        chats.append(int(state.BOT_ID))
    if state.MY_ID:
        chats.append(int(state.MY_ID))          # 收藏夹
    chats.append("me")                          # 收藏夹
    for spec in getattr(config, "CMDQ_EXTRA_INTAKES", ()) or ():
        chats.append(spec)                      # 频道等（resolve 由调用方做）
    total = {"scanned": 0, "found": 0, "executed": 0, "failed": 0,
             "stale": 0, "parked": 0}
    fails = []
    for chat in chats:
        try:
            r = await replay_chat(chat, execute=execute)
        except asyncio.CancelledError:
            if _stopping():
                raise
            # 网络层取消（断线时 Telethon 取消 pending future）：
            # 跳过本轮，别让一次抖动把进程带走
            logger.warning(f"📥 回放扫描被网络层取消（非停服），"
                           f"本轮跳过：{chat}")
            continue
        except Exception as e:
            logger.warning(f"📥 回放扫描失败（{chat}）：{e}")
            continue
        for k in total:
            total[k] += r.get(k, 0)
        if r["failed"]:
            for row in runtime_db.list_cmd_ledger(
                    status=runtime_db.CMD_FAILED, limit=10):
                fails.append(row)
    return total, fails


async def replay_loop():
    """周期回放循环：兜住「重连后更新缺口」漏掉的指令。"""
    logger.info("📥 指令回放循环已启动"
                f"（每 {_REPLAY_LOOP_SECONDS:.0f}s 扫入口水位线）")
    try:
        while True:
            try:
                # 先补水位线已越过、却从未执行的 PENDING 遗孤（重启/异常
                # 遗留）；启动后第一轮立刻跑，不额外等 5 分钟。
                healed = await retry_stranded()
                if healed:
                    logger.info(f"📥 补执行遗孤 {healed} 条"
                                f"（水位线已越过的 PENDING）")
                total, _f = await replay_all()
                if total["found"]:
                    logger.info(f"📥 周期回放：{total}")
                    if total["failed"]:
                        await _notify_failed(_f, total["failed"])
            except asyncio.CancelledError:
                if _stopping():
                    raise
                # 网络层取消（非停服）：本轮作废，下轮再试——回放循环
                # 不能因为一次断线抖动就永久停摆
                logger.warning("📥 周期回放被网络层取消（非停服），下轮再试")
            except Exception as e:
                logger.warning(f"📥 周期回放异常（下轮再试）：{e}")
            await asyncio.sleep(_REPLAY_LOOP_SECONDS)
    except asyncio.CancelledError:
        logger.info("📥 指令回放循环停止")
        raise


async def _notify_failed(fails, n):
    from . import notify
    lines = [f"📥 回放完成：{n} 条指令失败", ""]
    seen = set()
    for r in fails:
        key = (r["chat_id"], r["msg_id"])
        if key in seen:
            continue
        seen.add(key)
        lines.append(f"· {r['cmd_text'][:40]}｜{str(r['error'] or '')[:40]}")
        if len(seen) >= 8:
            break
    try:
        await notify.notify_user("\n".join(lines)[:3900])
    except Exception:
        pass


# ============================================================
# 实时路径挂钩：handle_command 执行时入账（在线指令也进台账）
# ============================================================
class _AuditReplyProxy:
    """event.reply 包装：审计命令的每次回复追加进台账行 reply_text。

    其余属性透传原 event（chat_id/message/client 等照常工作）。"""

    def __init__(self, event, chat_id, msg_id):
        self._ev = event
        self._chat, self._msg = chat_id, msg_id

    def __getattr__(self, name):
        return getattr(self._ev, name)

    async def reply(self, payload, **kwargs):
        out = await self._ev.reply(payload, **kwargs)
        try:
            runtime_db.append_cmd_reply(
                self._chat, self._msg, str(payload or "")[:500])
        except Exception:
            pass
        return out


def audit_reply_wrap(event, cmd_text):
    """命中审计配置 → 返回 reply 捕获代理；否则原样返回（零开销）。"""
    head = cmd_text.strip().split()[0].lstrip("/").split("@")[0].lower() \
        if cmd_text.strip() else ""
    if head not in set(runtime_db.cmd_audit_rules()):
        return event
    msg = getattr(event, "message", None)
    chat_id = ledger_chat(event)
    if msg is None or chat_id is None:
        return event
    return _AuditReplyProxy(event, chat_id, msg.id)


def ledger_chat(event):
    """台账聊天键（跨客户端一致，2026-11-30 修重复行）。

    bot 对话有两个视角：bot 客户端收到 owner 私聊时 chat_id=MY_ID，主客户端
    回放同一对话时 chat_id=BOT_ID。不归一 → 同一条指令入两行（实时一行
    SUCCESS、回放一行 PENDING/CONFIRM），面板上看起来既重复又状态对不上。
    实时走 bot 客户端的一律记到 BOT_ID（与回放同键），UNIQUE(chat_id,msg_id)
    才能跨客户端去重。收藏夹（主客户端 chat_id=MY_ID）不受影响。"""
    chat_id = getattr(event, "chat_id", None)
    cli = getattr(event, "client", None)
    if (chat_id is not None and cli is not None
            and cli is getattr(state, "bot_client", None)
            and getattr(state, "BOT_ID", None)):
        try:
            return int(state.BOT_ID)
        except (TypeError, ValueError):
            return chat_id
    return chat_id


async def record_live(event, cmd_text):
    """在线执行的指令也入账（幂等）：在线处理过的，回放不会重执行。"""
    try:
        msg = getattr(event, "message", None)
        chat_id = ledger_chat(event)
        if msg is None or chat_id is None:
            return
        if runtime_db.record_cmd(chat_id, msg.id, cmd_text,
                                 msg_date=msg_date_ts(msg)):
            runtime_db.finish_cmd(chat_id, msg.id, runtime_db.CMD_RUNNING)
            # 终态由 commands 层返回后由 wrapper 落；此处先占位 RUNNING，
            # 崩溃遗留的 RUNNING 由 recover 归位为 PENDING 重执行（恰好一次
            # 由 UNIQUE 保证不会双份）
    except Exception as e:
        logger.debug(f"📥 在线入账失败（忽略）：{e}")


def recover_stale_running():
    """启动自愈：遗留 RUNNING（上次进程中途死掉）→ 归位重执行。"""
    rows = runtime_db.list_cmd_ledger(status=runtime_db.CMD_RUNNING, limit=50)
    for r in rows:
        runtime_db.finish_cmd(r["chat_id"], r["msg_id"],
                              runtime_db.CMD_PENDING)
    return len(rows)


# ============================================================
# /cmdq 命令
# ============================================================
_STATUS_ZH = {"SUCCESS": "✅ 成功", "FAILED": "❌ 失败", "PENDING": "⏳ 待执行",
              "RUNNING": "🔄 执行中", "STALE": "🕳 过期跳过"}


def status_reply(arg):
    """/cmdq [成功|失败|待执行|全部]"""
    q = str(arg or "").strip().lower()
    by_zh = {"成功": "SUCCESS", "失败": "FAILED", "待执行": "PENDING",
             "全部": None}
    status = by_zh.get(q, by_zh.get(arg.strip(), None))
    if q and status is None and q not in ("", "全部", "成功", "失败",
                                          "待执行", "待确认"):
        return (f"{TEXT_PREFIX} 用法：/cmdq [成功|失败|待执行|全部]\n"
                "（默认看最近全部）")
    try:
        counts = runtime_db.cmd_ledger_counts()
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    head = " ".join(f"{_STATUS_ZH.get(k, k)}{n}" for k, n in sorted(counts.items()))
    rows = runtime_db.list_cmd_ledger(status=status, limit=20)
    lines = [f"{TEXT_PREFIX} 指令台账（{head or '空'}，最近 20 条）", ""]
    import time as _t
    for r in rows:
        ts = _t.strftime("%m-%d %H:%M", _t.localtime(r["executed_at"] or
                                                     r["received_at"]))
        err = f"｜{str(r['error'])[:26]}" if r.get("error") else ""
        lines.append(f"{ts} {_STATUS_ZH.get(r['status'], r['status'])}"
                     f"｜{r['cmd_text'][:40]}{err}")
    return "\n".join(lines)[:3900] or f"{TEXT_PREFIX} 台账为空"


async def confirm_cmd(arg):
    """/cmdq confirm <id>：人工确认执行一条 CONFIRM 状态的回放拦截命令。"""
    tid = str(arg or "").strip()
    if not tid.isdigit():
        return (f"{TEXT_PREFIX} 用法：/cmdq confirm <台账id>\n"
                f"（/cmdq 待确认 列出被拦截的命令）")
    row = runtime_db.get_cmd_ledger_row(int(tid))
    if row is None or row.get("status") != runtime_db.CMD_CONFIRM:
        return f"{TEXT_PREFIX} 台账 #{tid} 不是待确认状态（/cmdq 待确认 查看）"
    # confirmed=True 旁路写操作拦截（2026-11-27 修复：此前这里再次撞上
    # 拦截 → 状态原地打回 CONFIRM，闸门只进不出，人工确认永远放不了行）
    st = await execute_ledger_row(row, stale_days=9999,
                                  confirmed=True)  # 已人工确认，豁免过期
    icon = {"SUCCESS": "✅", "FAILED": "❌", "STALE": "⏭"}.get(st, str(st))
    return f"{TEXT_PREFIX} #{tid} 人工确认执行 → {icon} {str(row.get('cmd_text'))[:40]}"


async def list_confirm():
    """/cmdq 待确认：列出全部 CONFIRM 状态的拦截命令。"""
    rows = runtime_db.list_cmd_ledger(status=runtime_db.CMD_CONFIRM, limit=30)
    if not rows:
        return f"{TEXT_PREFIX} 没有待确认的回放拦截命令"
    lines = [f"{TEXT_PREFIX} 待确认的写操作命令（/cmdq confirm <id> 执行）", ""]
    for r in rows:
        import time as _t
        when = _t.strftime("%m-%d %H:%M", _t.localtime(r["received_at"]))
        lines.append(f"  #{r['id']} {when}｜{str(r['cmd_text'])[:44]}")
    return "\n".join(lines)
