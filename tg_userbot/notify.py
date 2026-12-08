"""程序主动通知的统一出口：一律发到 bot 控制面板对话（2026-09-11）。

**为什么**：用户反馈收藏夹被程序通知淹没。收藏夹的职责是**媒体容器**——
转发副本带「转发自」头、落盘目录由副本的 `fwd_from` 解析、手工转发评论靠
那里的纯文本认标注（`app._record_me_label`）；通知混在里面既是噪声，又给
标注识别添乱。所以主动通知（下载开始/完成/失败、去重拦截、解析成功、
Chrome 结果、汇报事件）统一改到控制面板对话，收藏夹只剩媒体与**用户自己
发的命令及其回复**（命令回复留在发出命令的那个对话）。

**为什么由 bot 账号发**：通知要出现在 bot 对话里，可以由主账号发、也可以
由 bot 账号发。选 bot 账号是因为 bot 自己的出站消息**不会回流成更新**——
主账号发到 bot 对话会被 `bot_message_handler` 当成 owner 指令，每发一条
通知就回一次主菜单（2026-09-11 实测：汇报的恢复通知在日志里刷出成片
「owner 发送 '✅ 已恢复…'，显示主菜单」）。语义上也更顺：控制面板 bot 给
你发通知。

**回落**：bot 未配置/未连接/发送失败 → 走主账号发收藏夹，通知绝不丢。

**收口**：发送经 `netio.shielded`。通知是下载收尾路径里的一步，若它自己
因为断线的 `future.cancel()` 把 `CancelledError` 冒出去，正在下载的任务会
被误判成「被真取消」而留在队列里——通知不该有这种权力。失败只记日志。
"""
import os
import json
import time
from . import netio
from . import state
from .config import ME_FALLBACK_MARK, NOTIFY_TIMEOUT_SECONDS
from .log import logger


def _bot_can_send():
    """bot 账号能不能替我们发：连着、且知道发给谁。"""
    bot = state.bot_client
    return bool(bot is not None and state.MY_ID and bot.is_connected())


async def notify_user(text, link_preview=False, buttons=None):
    """发一条程序主动通知；返回 True=已发出，False=两边都没发出去。

    优先 bot 账号 → 控制面板对话；否则回落主账号 → 收藏夹。
    buttons：可选内联按钮行（rows of Button），走通知链路时一并携带。"""
    # 指令审计后续通知关联（2026-11-29 owner）：通知文本含审计命令的
    # 参数关键词 → 挂进该命令台账行的 reply_text（"📎 后续通知"）。
    # notify_user 是全库完成通知的唯一咽喉点，此处只此一处挂钩。
    try:
        from . import runtime_db as _rtdb
        _rtdb.audit_attach_followup(text)
    except Exception:
        pass
    if _bot_can_send():
        sent = await netio.shielded(
            lambda: state.bot_client.send_message(
                state.MY_ID, text, link_preview=link_preview,
                buttons=buttons),
            NOTIFY_TIMEOUT_SECONDS,
            "发送通知（控制面板）",
        )
        if sent is not None:
            return True
        logger.warning("通知改走收藏夹回落（控制面板没发出去）")

    client = state.client
    if client is None:
        return _queue_failed(text)
    # 收藏夹回落追加零宽标记（ME_FALLBACK_MARK）：标记这条是程序消息，
    # 收藏夹 handler（is_cleanup_message）见标记即判程序消息，绝不当作
    # 用户的转发评论记入命名标注槽（2026-12-02 文件名污染事故的兜底）
    fallback_text = text + ME_FALLBACK_MARK
    sent = await netio.shielded(
        lambda: client.send_message("me", fallback_text,
                                    link_preview=link_preview,
                                    buttons=buttons),
        NOTIFY_TIMEOUT_SECONDS,
        "发送通知（收藏夹）",
    )
    if sent is None:
        return _queue_failed(text)
    return True


# ── 失败通知持久化重发（2026-11-06 梳理补盲）────────────────
# 断连窗口的完成/失败通知此前永久丢失（82 处调用大多 except: pass）。
# 现统一落到 runtime/failed_notify.jsonl（单行 append 纪律），主循环
# 每隔一段重发一次（成功即移除）。调用方零改动——notify_user 返回前
# 内部兜底。
_FAILED_FILE = None


def _failed_path():
    global _FAILED_FILE
    if _FAILED_FILE is None:
        from . import config
        _FAILED_FILE = os.path.join(config.RUNTIME_DIR,
                                    "failed_notify.jsonl")
    return _FAILED_FILE


def _queue_failed(text):
    """通知两侧都没发出去 → 追加落盘等重发（append 失败也只记日志）。"""
    try:
        with open(_failed_path(), "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": time.time(), "text": text},
                               ensure_ascii=False) + "\n")
        logger.warning("📤 通知发送失败，已入重发队列 "
                       f"（当前 {sum(1 for _ in open(_failed_path()))} 条）")
    except Exception as e:
        logger.warning(f"通知落盘也失败（彻底丢弃）：{e}")
    return False


async def replay_failed_once():
    """重发一轮积压通知（主循环定时调；成功一条删一条）。返回重发数。"""
    path = _failed_path()
    try:
        lines = open(path, encoding="utf-8").read().splitlines()
    except OSError:
        return 0
    if not lines:
        return 0
    kept, sent = [], 0
    for line in lines:
        try:
            item = json.loads(line)
        except Exception:
            continue
        ok = False
        if _bot_can_send():
            r = await netio.shielded(
                lambda t=item["text"]: state.bot_client.send_message(
                    state.MY_ID, t), NOTIFY_TIMEOUT_SECONDS,
                "重发通知（控制面板）")
            ok = r is not None
        if not ok and state.client is not None:
            # 补发回落也带零宽标记（2026-12-08）：此前只有实时回落带，
            # 补发这条路裸发全文——前缀表漏项的通知会被收藏夹 handler
            # 当成用户评论记进命名标注（下载通知带「原消息：<t.me 链接>」
            # 还会被当成粘贴分享）。标记让 is_cleanup_message 无条件认程序消息。
            r = await netio.shielded(
                lambda t=item["text"]: state.client.send_message(
                    "me", t + ME_FALLBACK_MARK), NOTIFY_TIMEOUT_SECONDS,
                "重发通知（收藏夹）")
            ok = r is not None
        if ok:
            sent += 1
        else:
            kept.append(line)
    if kept != lines:
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(kept) + ("\n" if kept else ""))
    if sent:
        logger.info(f"📤 补发积压通知 {sent} 条")
    return sent
