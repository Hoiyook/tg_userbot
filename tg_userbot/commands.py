"""Saved Messages 的 / 命令分发器（handle_command）。

只处理来自 “me” 的消息（事件入口 new_message_handler 先判定归属，白名单
chat 无法触发命令）。是各命令服务函数的薄分发器——正文逻辑分别住在
text / thread / whitelist / queue / cleanup 模块，与 bot 按钮菜单共用。
运行态（client / QUEUE / QUEUE_LOCK / EXECUTING / DOWNLOAD_CONCURRENCY /
CLEAR_INTERVAL_SECONDS / CLEAR_TIME_CHANGED）一律读 state.*；跨模块函数
以模块对象调用。
"""
import asyncio
from pathlib import Path
import time

from .spawn import spawn
from . import state
from . import config
from . import msg_history
from . import chrome_client
from . import text
from . import queue
from . import thread
from . import dedup
from . import done_notify
from . import whitelist
from . import cleanup
from . import stats
from . import finder
from . import manual_links
from . import listener
from . import caption_filter
from . import wl_scan
from . import runtime_db
from . import sql_templates
from . import shell
from . import upload
from . import pawchive
from . import extract_worker
from . import wnacg
from . import asmr_dl
from . import acgdb_dl
from . import cmdq
from . import health
from . import ehentai
from . import douyin_batch
from . import sources
from . import cmd_templates
from .config import (
    BOT_USERNAME,
    DONE_DEFAULT_LINES,
    DONE_MAX_LINES,
    DOWNLOAD_CONCURRENCY_MAX,
    DOWNLOAD_CONCURRENCY_MIN,
    LOG_FILE,
    LOG_RETENTION_DAYS,
    DATA_ROOT,
    DOWNLOAD_DIR,
    SQL_CONSOLE_MAX_ROWS,
)
from .log import logger


async def _reply(event, payload, **kwargs):
    """指令回复统一出口：多行文本代码块化（首行前缀行留外，见
    text.with_code_block）。全部 handle_command 分支的回复都走这里。"""
    if "buttons" in kwargs:
        kwargs["buttons"] = text.clean_buttons(kwargs["buttons"])
    await event.reply(text.fit_4096(text.with_code_block(payload)), **kwargs)


def _help2_text():
    """数据字典：数据库表 + 运行目录配置文件的作用（/help2）。

    表清单动态取自 sqlite_master（未来新增表自动出现），作用说明为静态
    映射；未收录的表标注（未记录）。"""
    lines = ["📖 TG Userbot 数据字典", ""]
    lines.append("【数据库表】")
    known_tables = {
        "schema_meta": "schema 版本与元信息",
        "listener_checkpoints": "监听/白名单扫描的消息游标（listen/wl 双链）",
        "listener_tasks": "标签监听+白名单双通道的转发任务（origin 区分）",
        "listener_follows": "评论跟进关注列表（命中帖按天跟进）",
        "task_events": "listener 任务事件（自增 id，与下载事件无关）",
        "download_tasks": "下载队列（QUEUED/RETRY，终态删行）",
        "download_events": "下载任务事件流水（/stats 台账数据源，追加不改）",
        "download_history": "下载历史（/done、/find 数据源）",
        "dedup_index": "去重索引（tg:/dyc:/f:/c: 四类键）",
        "pawchive_posts": "Pawchive 帖子生命周期（PENDING→PROCESSING→终态/ARCHIVED）",
        "pawchive_files": "Pawchive 帖子附件文件状态（.part 续传）",
        "manual_links": "手动外链台账（/links，发送链接即登记）",
    }
    try:
        tables = sorted(runtime_db.list_tables())
    except runtime_db.DbUnavailable:
        tables = sorted(known_tables)
        lines.append("（DB 未连接：以下为静态清单）")
    for t in tables:
        if t == "sqlite_sequence":
            continue
        lines.append(f"  {t}  ——  {known_tables.get(t, '（未记录）')}")
    lines.append("")
    lines.append("【运行目录配置文件】（RUNTIME_DIR）")
    lines.append("  listen.json  ——  标签监听规则（/listen 维护）")
    lines.append("  whitelist_config.json  ——  下载白名单（/wl 维护）")
    lines.append("  thread_config.json  ——  并发下载数（/thread 维护）")
    lines.append("  clear_time.json  ——  自动清理间隔（/setcleartime）")
    lines.append("  dedup_config.json  ——  去重开关（/dedup）")
    lines.append("  caption_filter.json  ——  Caption 命名清洗规则")
    lines.append("  sql_templates.json  ——  SQL 查询模板（/sqlt）")
    lines.append("  shell_state.json  ——  /sh 的工作目录（会记住）")
    lines.append("  download_queue.json  ——  旧队列 JSON（仅 json 回滚模式用）")
    lines.append("  *.imported  ——  已迁 DB 的旧文件归档（别删）")
    lines.append("  download.log / chrome_agent.log / cd2_launch.log  ——  技术日志")
    lines.append("  chrome_tasks/requests/cancel_requests.json  ——  Chrome IPC")
    lines.append("  userbot.out / chrome_agent.out / *.pid  ——  启动输出与 PID")
    lines.append("")
    lines.append("【仓库根】tg_secrets.json  ——  密钥与 cookie（api_id / ")
    lines.append("bot_token / douyin_cookie / pawchive_cookie / cd2 等）")
    return "\n".join(lines)


# 多词指令的子命令映射（2026-09-25 统一重构）：空格形态在指令入口被
# 规范化改写为下划线形态（/paw plan → /paw_plan），下划线为标准形、
# 空格形保留为兼容别名——Telegram 的命令补全面板只认单 token，
# /paw_plan 是「真命令」，/paw plan 不是。各模块 parse 同步兼容两种头。
_COMMAND_SUBS = {
    "/paw": {"help", "status", "plan", "search", "retry", "pause",
             "resume", "manual", "done", "archive", "att", "post",
             "cookie", "csv", "find", "pr", "since", "fail",
             "progress", "backfill", "schedule", "notify"},
    "/listen": {"on", "off", "scan", "list", "add", "del", "interval",
                "edit", "failed", "retry"},
    "/wl": {"list", "add", "del", "scan", "since"},
    "/retry": {"all", "del"},
    "/queue": {"del"},
    "/sqlt": {"add", "del"},
    "/cmdt": {"add", "del", "run"},
    "/caption_filter": {"add", "del", "test"},
    "/115x": {"stop", "start", "retry", "del"},
    "/wnacg": {"retry", "del", "stop", "start"},
    "/asmr": {"retry", "del", "stop", "start"},
    "/acg": {"retry", "del", "stop", "start", "login", "parallel"},
    "/115dup": {"scan", "list", "show", "del", "report", "apply"},
    "/115inv": {"scan", "reset"},
}


# /extract 后台解压任务的防重入标志（串行一次一轮，I/O 重）
_EXTRACT_RUNNING = False


def _canonical_command(text):
    """『/基指令 子命令 …』→『/基指令_子命令 …』（仅映射表内的组合改写）。

    纯文本改写：/paw_plan X 与 /paw plan X 在入口即归一为同一串
    （parse 头部均已兼容下划线）。非映射组合原样返回。"""
    parts = str(text or "").split(maxsplit=1)
    if len(parts) < 2:
        return text
    base = parts[0].split("@")[0].lower()
    subs = _COMMAND_SUBS.get(base)
    if not subs:
        return text
    head, _sep, rest = parts[1].partition(" ")
    sub = head.strip().lower()
    if sub in subs:
        return f"{base}_{sub}" + ((f" {rest}") if rest else "")
    return text


def resolve_shortcut(text):
    """快捷指令解析：文本精确命中 COMMAND_SHORTCUTS → 返回映射命令。

    守卫：不以 / 开头（/ 开头走正常命令）、≤8 字符防误触；命中返回
    「/xxx」形式的命令文本，未命中返回 None。纯函数可单测。
    """
    if not text:
        return None
    key = text.strip()
    if not key or key.startswith("/") or len(key) > 8:
        return None
    return config.COMMAND_SHORTCUTS.get(key)


def usage_name(cmd_text):
    """功能使用审计的名字：指令首词 + 多子命令指令带子词。

    /paw plan → 「/paw plan」（plan/search/retry 等是不同功能）；
    /chrome <URL> → 「/chrome」（绝不把 URL/参数记进名字）。"""
    parts = str(cmd_text or "").split()
    if not parts:
        return ""
    base = parts[0].split("@")[0].lower()
    if base == "/paw" and len(parts) > 1:
        return f"/paw {parts[1].split('@')[0].lower()}"
    return base


def _record_usage(cmd_text):
    """命令使用审计落库；只记已注册指令，DB 异常绝不影响命令执行。"""
    try:
        name = usage_name(cmd_text)
        if not name or name.lstrip("/") not in config.REGISTERED_COMMAND_NAMES:
            return
        runtime_db.feature_usage_bump(name)
    except Exception:
        pass




def _help_text():
    """完整命令手册（下划线标准形；空格形保留为兼容别名）。
    详版（含例子与语义说明）在仓库 docs/操作手册.md，两处同源维护。"""
    head = "📖 TG Userbot 操作手册（详版见 docs/操作手册.md）\n"
    if config.IS_ANDROID:
        head += ("⚠️ Android 版不支持：/chrome* /cd2* /bili /x /pixiv "
                 "/paw* /wnacg /ehentai /dyu* /extract /shell "
                 "/asmr /acg /pd /115x\n")
    return (
        head
        + "\n"
        "【监控查询】\n"
        "/status｜/folder｜/logpath —— 状态/目录/日志\n"
        "/start —— 打开按钮菜单（给 bot 发任意文本同效）\n"
        "/stats [天数] —— 台账（默认1，上限7）\n"
        "/progress｜/downloading —— 下载进度\n"
        "/done [N][关键词] —— 下载记录（默认10）\n"
        "/find 关键词 —— 媒体下落三源查询\n"
        "/queue；/queue_del 序号 —— 队列/移除\n"
        "/retry；/retry_all；/retry_del 序号 —— 待重试\n"
        "/usage —— 功能使用统计\n"
        "/cmdhis [N] —— 最近发给 bot 的消息（发 1 同效）\n"
        "\n"
        "【下载自动行为】\n"
        "媒体发进/转发进收藏夹 = 自动下载；白名单 chat 同理（留副本）\n"
        "评论『/子目录#标注』（前后5秒）= 落子目录并加标注\n"
        "抖音/IG 链接发收藏夹 = 自动转解析 bot 下载\n"
        "/dedup [off]；/thread [3-20] —— 去重/并发\n"
        "/donenotify [on|off] —— 完成即时通知（默认关）\n"
        "\n"
        "【外链台账】\n"
        "发『链接 备注』即登记（自动查重）；/links [关键词] 清单/搜索\n"
        "/tme_backfill —— 台账 t.me 链接回灌入队\n"
        "\n"
        "【Pawchive】\n"
        "/paw（=status）—— 状态/失败画像/Cookie/扫描进度\n"
        "/paw_plan 作者 [all]；/paw_plan 作者 since 日期 [all]\n"
        "/paw_progress 作者 —— 按作者进度（完成率/死链/待办）\n"
        "/paw_search 词；/paw_post URL|ID（可刷新补差）\n"
        "/paw_att URL|ID|行id —— 附件外链状态\n"
        "/paw_pr URL|ID|行id —— 执行详情报告\n"
        "/paw_find 词；/paw_csv [作者]\n"
        "/paw_manual [作者|名字#id|export]；/paw_done 行id|起-止|作者\n"
        "/paw_fail —— 非死链失败明细\n"
        "/paw_retry 行ID|all；/paw_pause｜/paw_resume\n"
        "/paw_archive —— 归档明细；/paw_archive_del 行id|起-止\n"
        "/paw_backfill 作者 —— 回填历史帖（补站点后补的数据）\n"
        "/paw_schedule —— 回填执行计划（每作者下次回填时间）\n"
        "/memo 内容 —— 备忘录：随手记；/memo 查看列表\n"
        "/memo del 序号｜/memo clear —— 删除/清空\n"
        "/paw_since 日期|off —— 默认时间下限\n"
        "/paw_cookie Cookie —— 会话 Cookie\n"
        "/paw_notify on|off —— 帖子开始/完成通知开关\n"
        "\n"
        "【Chrome】\n"
        "/chrome [子目录/][#标注] URL —— 直链下载，网盘页可见打开\n"
        "/chrome_start｜/chrome_stop｜/chrome_status\n"
        "/chrome_tasks；/chrome_cancel 序号\n"
        "/chrome_failed —— 最近失败任务；/chrome_retry 序号 —— 重试\n"
        "\n"
        "\n【Gumroad】\n"
        "/gum <链接> [目录] —— 购买内容批量下载（重跑即续传）\n"
        "/gumst [目录] —— 各任务进度；/gumjobs —— 任务列表\n"
        "/pd <链接> [一级/二级目录|绝对目录] —— 中转下载（列表/单文件均可，重跑即续传；相对目录落 pixeldrain 根下）\n"
        "/pd <合集链接>#item=下标 [目录] —— 合集里只下某些文件（下标 0 起，同网页地址栏；#item=14,16-18 多选，每个文件一个任务）\n"
        "/pdst [tag] —— 各任务进度\n"
        "/pdst [tag] —— 各任务进度；/pdjobs —— 任务列表\n"
        "/pdclean <链接> —— 清理云端中转（本地确认完好后再清）\n"
        "\n【工具/系统】\n"
        "/sh [命令]；/sh cd 目录 —— 命令行（黑名单纪律）\n"
        "/up 路径 —— 上传到收藏夹\n"
        "/cmdt 列表｜/cmdt_add 名 命令｜/cmdt_del 名｜/cmdt_run 名\n"
        "/sql 一条SQL —— 诊断控制台\n"
        "/sqlt 列表｜/sqlt_add 名 SQL｜/sqlt_del 名｜/sqlt 名\n"
        "/listen 列表｜/listen_on｜/listen_off｜/listen_scan\n"
        "/listen_failed —— 失败任务明细（/listen_retry 行id 重试｜"
        "/listen_failed del 行id 删除）\n"
        "/listen_add 聊天 标签 [目标,目标] [on|off]｜/listen_edit 序号\n"
        "/listen_del 序号｜/listen_interval 分钟\n"
        "/wl 列表｜/wl_add ID或@名｜/wl_del ID或序号｜/wl_scan\n"
        "/wl_since 聊天 消息id —— 回补存量\n"
        "/caption_filter 列表｜/caption_filter_add 规则\n"
        "/caption_filter_del 序号｜/caption_filter_test 原文\n"
        "/extract <子目录> [dry] —— 递归解压压缩包到同名目录（成功才删）\n"
        "/clean｜/clearmsg｜/setcleartime 30s|1m|1h|off\n"
        "/origin —— 解析失败账本；/cd2ck 日志对账；/cd2check —— API 实对账\n"
        "/cd2tasks —— CD2 上传任务明细\n"
        "/115dup scan|…|apply —— 115 查重＋审表执行（deleted/移动/重命名）\n"
        "/report —— 运维报告传 115（待人工/失败/重试/快照/台账/体检）\n"
        "/115inv scan [分钟] —— 115 全量清单（分类体检的前置）\n"
        "/x <@作者> —— 下载 X 作者作品（gallery-dl+Agent 登录态）\n"
        "/pixiv <ID|用户名> —— 下载 Pixiv 画师作品（App API，"
        "用户名自动解析成 ID；裸命令看已跟列表）\n"
        "/115x <115路径> —— 115 解压回传（拉压缩包→解压→回传+对账）\n"
        "/dyu <抖音作者主页> [子目录] —— 作者全作品批量串行下载\n"
        "/bili <BV号|URL|b23短链|合集URL> —— B站视频/合集下载（archive "
        "持久去重：单视频重发跳过、合集重跑只收新视频；画质按 cookie "
        "账号档位，设置→🌐 B站Cookie）\n"
        "/manual —— 下载链路操作指引（完整机制文档）\n"
        "/115x 状态｜/115x stop 暂停｜/115x start 恢复\n"
        "/wnacg <地址|aid> [作者] —— wnacg 漫画→115 漫画[/<作者>]→自动解压\n"
        "/asmr <asmr-300链接|RJ号> [only 关键词] —— 音声作品→本地 V1/asmr/RJ号/"
        "\n"
        "/acg <acgdb.de目录链接> —— 目录内并行下载→本地 V1/acgdb/<目录>/（/acg parallel N 调并行数）\n"
        "/cmdq [成功|失败|待执行] —— 指令台账（离线回放执行情况）\n"
        "/ehentai <画廊URL> [作者] —— 种子优先，无种子走原包→漫画/作者\n"
        "/paw offline <磁链|种子> [作者] —— 离线到 漫画/<作者>/（缺省云下载）\n"
        "/now —— 系统现在在干什么（各链路实时状态）\n"
        "/health —— 一键巡检（连接/磁盘/队列/卡死嫌疑）\n"
        "/wnacg（状态）｜retry <aid|all>｜del <aid>\n"
        "/botclean on|off —— bot 对话自动清理开关\n"
        "/restart —— 重启 bot（优雅停机，约 30 秒）\n"
        "/inspect —— 系统巡检（连接/任务/产出/失败/备份）\n"
        "/help2 —— 数据表与配置文件字典\n"
        "注：/paw_plan 与 /paw plan 两种写法等效（下划线为标准形）"
    )



def _schedule_restart(delay=2.0):
    """延时优雅重启自身：派生脱离进程组的守护脚本，等本进程退出后跑
    ./run.sh start（userbot 拉起；Chrome Agent 本就独立运行，不受影响）。

    关键点：helper 必须 start_new_session 脱离本进程组——否则本进程退出
    连带杀掉等待中的 helper，重启就断了。SIGTERM 走既有优雅停机处理器
    （保存状态/断开 worker/释放租约），与 run.sh stop 同一退出路径。"""
    import os
    import signal
    import subprocess
    import threading

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    pid = os.getpid()
    helper = (
        f"sleep {delay + 1:.0f}; "
        # 2026-12-15 实测：主客户端断连期间优雅停机停在收尾，进程不退出，
        # helper 无限等 → /restart 永不生效（API 已停、bot 半死）。最多等
        # 25 秒，超时 SIGKILL 再启动；正常停机 1-2 秒就退出，不受影响。
        f"i=0; while kill -0 {pid} 2>/dev/null; do "
        f"i=$((i+1)); "
        f"if [ \"$i\" -ge 25 ]; then kill -9 {pid} 2>/dev/null; break; fi; "
        f"sleep 1; done; "
        f"cd '{repo}' && ./run.sh start "
        f">>'{config.RUNTIME_DIR}/restart.log' 2>&1"
    )
    subprocess.Popen(["sh", "-c", helper], start_new_session=True,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def _term():
        os.kill(pid, signal.SIGTERM)

    threading.Timer(delay, _term).start()


async def handle_command(event, cmd_text):
    """指令统一入口。返回是否有 handler 处理。

    cmdq 挂钩（2026-10-24）：在线执行的指令也入台账（幂等，回放不重执行）；
    台账自身的任何失败都不影响指令执行。"""
    from . import cmdq
    cmd_text = _canonical_command(cmd_text)
    try:
        await cmdq.record_live(event, cmd_text)
    except Exception:
        pass
    # 指令审计（2026-11-29 owner）：命中审计配置的命令，包装 reply
    # 把 bot 回复捕获进台账行（后续完成通知由 notify 咽喉点关联）。
    try:
        event = cmdq.audit_reply_wrap(event, cmd_text)
    except Exception:
        pass
    try:
        handled = await _handle_command_inner(event, cmd_text)
    finally:
        # 终态落账（失败也落——REPLY 已发出；error 面由异常分支补记）
        try:
            msg = getattr(event, "message", None)
            # 与 record_live 同键：bot 对话跨客户端归一到 BOT_ID
            chat_id = cmdq.ledger_chat(event)
            if msg is not None and chat_id is not None:
                from .runtime_db import finish_cmd, get_cmd_status
                if get_cmd_status(chat_id, msg.id) is not None:
                    finish_cmd(chat_id, msg.id,
                               "SUCCESS" if handled else "FAILED")
        except Exception:
            pass
    return handled


async def _handle_command_inner(event, cmd_text):

    # 功能使用审计（2026-09-24）：只记已注册指令，失败不影响命令
    _record_usage(cmd_text)

    # Android 版：桌面专属指令直接给明确提示（不静默失败）
    if config.IS_ANDROID:
        from .command_registry import android_blocked
        first = cmd_text.split(None, 1)[0].lower() if cmd_text.strip() else ""
        # Android 拦截判定源 = command_registry（2026-11-12 工程 A）：
        # 13 项 startswith 手工名单漂移过，registry 显式标记 + 宽前缀
        # fallback 保持历史行为（/pdst 一直被 /pd 前缀拦）
        _bare = first[1:] if first.startswith("/") else first
        blocked = android_blocked(_bare)
        if blocked:
            await _reply(
                event,
                f"🤖 Android 端不支持 {first}\n"
                "（需要桌面 Chrome Agent / CD2 / yt-dlp / gallery-dl 等）")
            logger.info(f"Android 拦截桌面指令：{first}")
            return True

    # 快捷指令（如发 1 = /cmdhis）：调用方（bot 对话 / 主账号 Saved Messages）
    # 已各自解析过才会带映射命令进来，这里不做二次解析
    if cmd_text == "/cmdhis" or cmd_text.startswith("/cmdhis "):
        # 最近发给 bot 的消息记录（2026-09-25 需求重定义：不是 sh 历史）：
        # 正文进代码块、无序号——整块长按即可复制，单行复制不带前缀
        parts = cmd_text.split(maxsplit=1)
        limit = 30
        if len(parts) == 2 and parts[1].isdigit():
            limit = max(1, min(int(parts[1]), 50))
        await _reply(event, msg_history.render_text(limit))
        logger.info("执行命令：/cmdhis")
        return True

    if cmd_text == "/status":
        await _reply(event, text.status_text())
        logger.info("执行命令：/status")
        return True

    if cmd_text == "/folder":
        await _reply(event, f"📁 保存目录：\n{DOWNLOAD_DIR}")
        logger.info("执行命令：/folder")
        return True

    if cmd_text == "/logpath":
        await _reply(event, f"📋 日志文件：\n{LOG_FILE}")
        logger.info("执行命令：/logpath")
        return True

    if cmd_text == "/done" or cmd_text.startswith("/done "):
        # 用法：/done、/done 10、/done 关键词、/done 10 关键词
        parts = cmd_text.split(maxsplit=2)
        n = DONE_DEFAULT_LINES
        keyword = None
        if len(parts) >= 2 and parts[1]:
            if parts[1].isdigit():
                n = int(parts[1])
                if len(parts) == 3 and parts[2]:
                    keyword = parts[2].strip().lower()
            else:
                keyword = parts[1].strip().lower()
                n = DONE_MAX_LINES
        if n < 1:
            n = 1
        elif n > DONE_MAX_LINES:
            n = DONE_MAX_LINES

        if keyword is not None:
            # 模糊匹配：大小写不敏感的子串匹配，扫描全部历史
            await _reply(event, text.done_reply_text(n, keyword))
            logger.info(f"执行命令：/done 关键词「{keyword}」")
            return True

        await _reply(event, text.done_reply_text(n))
        logger.info(f"执行命令：/done {n}")
        return True

    if cmd_text == "/progress" or cmd_text == "/downloading":
        await _reply(event, text.progress_text())
        logger.info(f"执行命令：/progress | 进行中 {len(state.ACTIVE_DOWNLOADS)} 个")
        return True

    if cmd_text == "/thread" or cmd_text.startswith("/thread "):
        parts = cmd_text.split(maxsplit=1)
        if len(parts) == 1:
            await _reply(event, 
                f"🧵 当前并发下载数：{state.DOWNLOAD_CONCURRENCY}\n"
                f"用法：/thread 3（{DOWNLOAD_CONCURRENCY_MIN}-{DOWNLOAD_CONCURRENCY_MAX}）\n"
                "每条下载各占一条独立连接，n 路 ≈ n 倍单路速度"
            )
            logger.info("执行命令：/thread（查询）")
            return True
        ok, msg = thread.apply_thread_limit(parts[1])
        await _reply(event, msg)
        logger.info(f"执行命令：/thread {parts[1]} 成功={ok}")
        return True

    if dedup.is_dedup_command(cmd_text):
        parts = cmd_text.split(maxsplit=1)
        if len(parts) == 1:
            await _reply(event, dedup.status_text())
            logger.info("执行命令：/dedup（查询）")
            return True
        arg = parts[1].strip().lower()
        await _reply(event, dedup.set_enabled(arg == "on"))
        logger.info(f"执行命令：/dedup {arg}")
        return True

    if done_notify.is_command(cmd_text):
        await _reply(event, done_notify.handle(cmd_text))
        logger.info("执行命令：/donenotify")
        return True

    parsed_wl = whitelist.parse_wl_command(cmd_text)
    if parsed_wl is not None:
        action, arg = parsed_wl
        logger.info(f"执行命令：/wl {action}")

        if action == "list":
            await _reply(event, text.wl_list_text(
                scan_info=wl_scan.collect_scan_info(),
                last_scan=state.WL_LAST_SCAN))
            return True

        if action == "add":
            try:
                if arg:
                    try:
                        target = int(arg)
                    except ValueError:
                        target = arg
                    chat_id, title = await whitelist.resolve_wl_target(
                        state.client, target
                    )
                else:
                    # 不带参数：从回复的转发消息里取来源 chat。
                    reply_id = event.message.reply_to_msg_id
                    if not reply_id:
                        await _reply(event, 
                            "❌ /wl：请带参数（ID 或 @用户名），或回复一条"
                            "从目标 chat 转发的消息后发送 /wl add"
                        )
                        return True
                    reply_msg = await state.client.get_messages(
                        "me", ids=reply_id
                    )
                    if not reply_msg or not getattr(
                        reply_msg, "fwd_from", None
                    ):
                        await _reply(event, 
                            "❌ /wl：回复的消息不是转发的，取不到来源 chat"
                        )
                        return True
                    chat_id, title = await whitelist.resolve_wl_target(
                        state.client, None, reply_msg.fwd_from
                    )

                if chat_id is None:
                    await _reply(event, 
                        f"❌ /wl：无法找到该 chat：{arg or '转发来源'}"
                    )
                    return True
                ok, msg = whitelist.add_to_whitelist(chat_id, title)
                await _reply(event, msg)
            except Exception as e:
                logger.warning(f"/wl add 失败：{e}")
                await _reply(event, 
                    f"❌ /wl：无法找到该 chat：{arg or '转发来源'}"
                )
            return True

        if action == "del":
            ok, msg = whitelist.del_from_whitelist(arg or "")
            await _reply(event, msg)
            return True

        if action == "scan":
            totals = await wl_scan.scan_all(manual=True)
            await _reply(event, wl_scan.summary_text(totals))
            return True

        if action == "since":
            parts = (arg or "").split()
            if len(parts) != 2:
                await _reply(event, 
                    "❌ 用法：/wl since <序号|@用户名|ID> <消息id>\n"
                    "例：/wl since 1 88000 —— 从 #88000 之后开始回补")
                return True
            ok, msg = await wl_scan.since_checkpoint(
                state.client, parts[0], parts[1])
            await _reply(event, msg)
            if ok:
                wl_scan.spawn_scan()
            return True

        await _reply(event, 
            "❌ 用法：/wl list | /wl add <ID或@用户名> | /wl del <ID或序号>\n"
            "        /wl scan（立即扫描）| /wl since <聊天> <消息id>（回补）")
        return True

    if runtime_db.is_sql_command(cmd_text):
        arg = cmd_text[len("/sql"):].strip()
        if not arg:
            await _reply(event, 
                "📋 SQL 诊断控制台（owner-only，直接作用于 runtime DB）\n\n"
                "用法：/sql <一条 SQL>\n"
                "例：/sql SELECT * FROM listener_tasks ORDER BY id DESC "
                f"LIMIT 5\n"
                "    /sql PRAGMA table_info(listener_tasks)\n"
                "    /sql SELECT * FROM listener_checkpoints\n"
                "查询最多显示 "
                f"{SQL_CONSOLE_MAX_ROWS} 行；写语句立即生效，无撤销；"
                "病态慢查询会卡住程序，请勿对大表做无 LIMIT 的笛卡尔积。")
            return True
        try:
            result = runtime_db.execute_user_sql(arg)
        except runtime_db.DbUnavailable as e:
            await _reply(event, f"{text.SQL_TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}")
            return True
        await _reply(event, text.format_sql_result(result))
        logger.info(f"执行命令：/sql {arg[:80]}")
        return True

    if sql_templates.is_sqlt_command(cmd_text):
        action, arg = sql_templates.parse_sqlt_command(cmd_text)
        if action == "list":
            await _reply(event, sql_templates.list_text())
            return True
        if action == "add":
            parts = (arg or "").split(None, 1)
            if len(parts) != 2:
                await _reply(event, 
                    f"❌ 用法：/sqlt add <名字> <SQL>\n"
                    "例：/sqlt add 待执行 SELECT * FROM listener_tasks")
                return True
            ok, msg = sql_templates.upsert(parts[0], parts[1])
            await _reply(event, msg)
            return True
        if action == "del":
            ok, msg = sql_templates.delete(arg or "")
            await _reply(event, msg)
            return True
        # run：按名字执行模板（执行语义与 /sql 完全一致）
        ok, result = sql_templates.execute_template(arg or "")
        if not ok:
            await _reply(event, result)
            return True
        try:
            await _reply(event, text.format_sql_result(result))
        except runtime_db.DbUnavailable as e:
            await _reply(event, 
                f"{text.SQL_TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}")
        logger.info(f"执行命令：/sqlt {arg}")
        return True

    if queue.is_queue_command(cmd_text):
        parts = cmd_text.split(maxsplit=1)
        if len(parts) == 1:
            await _reply(event, 
                queue.format_queue_text(state.QUEUE), link_preview=False
            )
        elif cmd_text.startswith("/queue_del"):
            try:
                idx = int(parts[1])
            except (IndexError, ValueError):
                idx = None
            # 执行中的任务先真正取消在途下载（task.cancel → 清半成品、归还
            # worker），再把记录移除；排队中的直接移除。
            ok, removed, cancelled = await queue.queue_del_task(index=idx)
            if ok:
                verb = "🛑 已取消下载并移除" if cancelled else "✅ 已从队列移除"
                await _reply(event, f"{verb}：{removed.get('label', '')}")
            else:
                await _reply(event, "❌ /queue：序号无效，用 /queue 查看列表")
        else:
            await _reply(event, "❌ 用法：/queue | /queue del <序号>")
        logger.info(f"执行命令：/queue {parts[1] if len(parts) > 1 else ''}")
        return True

    if queue.is_retry_command(cmd_text):
        parts = cmd_text.split(maxsplit=1)
        # 标准形 /retry_all、/retry_del N（入口规范化已把空格形归一）
        if len(parts) == 1:
            view_text, buttons = queue.format_retry_view(state.QUEUE)
            await _reply(event, view_text, buttons=buttons,
                         link_preview=False)
        elif cmd_text.startswith("/retry_all"):
            n, over = queue.retry_all()
            msg = f"🔁 已重放全部待重试任务：{n} 条" if n                 else "🔁 待重试列表为空（或都在执行中）"
            await _reply(event, msg)
            logger.info(f"执行命令：/retry_all | 触发 {n} 条")
            return True
        elif cmd_text.startswith("/retry_del"):
            try:
                idx = int(parts[1])
            except (IndexError, ValueError):
                await _reply(event, "❌ /retry_del 用法：/retry_del <序号>")
                return True
            async with state.QUEUE_LOCK:
                ok, removed = queue.queue_remove(state.QUEUE, "retry", idx)
                if ok:
                    queue._save_after_mutation(removed, "delete")
            if ok:
                await _reply(event, 
                    f"✅ 已从待重试列表移除：{removed.get('label', '')}"
                )
            else:
                await _reply(event, 
                    "❌ /retry_del：序号无效，用 /retry 查看列表"
                )
        else:
            try:
                idx = int(parts[1])
            except ValueError:
                await _reply(event, 
                    "❌ 用法：/retry | /retry all | /retry <序号> | /retry del <序号>"
                )
                return True
            async with state.QUEUE_LOCK:
                retry_list = state.QUEUE["retry"]
                record = (
                    retry_list[idx - 1] if 1 <= idx <= len(retry_list) else None
                )
            if record is None:
                await _reply(event, "❌ /retry：序号无效，用 /retry 查看列表")
                return True
            if record["id"] in state.EXECUTING:
                await _reply(event, "⏳ 该任务正在执行中")
                return True
            queue.spawn_execute(record)
            await _reply(event, f"▶️ 已重新执行：{record.get('label', '')}")
        logger.info(f"执行命令：/retry {parts[1] if len(parts) > 1 else ''}")
        return True

    if cmd_templates.is_cmdt_command(cmd_text):
        action, arg = cmd_templates.parse_cmdt_command(cmd_text)
        logger.info(f"执行命令：/cmdt {action}")
        if action in ("list", "help"):
            await _reply(event, cmd_templates.list_text())
            return True
        if action == "add":
            parts = (arg or "").split(None, 1)
            if len(parts) != 2:
                await _reply(event,
                             "❌ 用法：/cmdt add <名字> <命令>")
                return True
            ok, msg = cmd_templates.upsert(parts[0], parts[1])
            await _reply(event, msg)
            return True
        if action == "del":
            ok, msg = cmd_templates.delete(arg or "")
            await _reply(event, msg)
            return True
        if action == "run":
            ok, result = await cmd_templates.execute(arg or "")
            await _reply(event, result if ok else result)
            return True
        return True

    if cmd_text == "/origin":
        await _reply(event, sources.origin_failures_text())
        logger.info("执行命令：/origin")
        return True

    if cmd_text.lower().startswith("/dyu"):
        # cmd_text 已含 /dyu 前缀（parse_dyu_command 内部剥）——日志别重复拼
        logger.info(f"执行命令：{cmd_text[:60]}")
        url_arg, subdir_arg, since_arg, include_fwd = (
            douyin_batch.parse_dyu_command(cmd_text))
        if url_arg is None:
            # 裸 /dyu：跑过批量（本进程记忆或队列有批量活）→ 进度视图；
            # 从没用过 → 用法说明。进度视图内含批量生命周期行，队列空
            # （枚举中/逐条销账间隙/全部完成）也能如实交代状态
            if douyin_batch.has_batch_history():
                await _reply(event, douyin_batch.status_text())
            else:
                await _reply(event,
                    "🎵 /dyu 抖音作者批量下载（owner-only）\n\n"
                    "用法：/dyu <作者主页链接> [since YYYY-MM-DD] [all] "
                    "[子目录]\n"
                    "例：/dyu https://v.douyin.com/xxxx 我的收藏\n"
                    "　　/dyu https://v.douyin.com/xxxx since 2025-10-01\n"
                    "默认只要原创作品（转发的自动跳过）；加 all 收全部。\n"
                    "子目录省略时用作者昵称；已下载自动跳过。\n"
                    "since=只要该日期之后的作品（f2 枚举）。\n"
                    "发 /dyu 可随时看批量进度。")
            return True
        # 忙检查前置（2026-11-05 审计修复）：run_dyu 的忙拒绝返回值
        # 曾被裸 create_task 丢弃——用户看到「开始枚举」回执后再无音讯
        if douyin_batch.enum_busy():
            await _reply(event, "⏳ 已有一个 /dyu 枚举在进行中，稍后再发。")
            return True
        # 先回执（枚举要几分钟），后台跑，进度走通知
        await _reply(event, f"🎵 开始枚举作者作品：{url_arg}\n"
                            "（翻页中，完成后通知汇总；作品将逐条串行下载）")
        spawn(
            douyin_batch.run_dyu(url_arg, subdir_arg, since_arg,
                                 original_only=not include_fwd),
            "/dyu 枚举")
        return True

    if extract_worker.is_extract_command(cmd_text):
        # 115 解压回传：扫描入队 / 状态 / stop / retry / del
        logger.info(f"执行命令：{cmd_text[:60]}")
        # 递归扫描大目录树可达 1-2 分钟，先应答再扫（owner 不至于以为没反应）
        await _reply(event, "🗜 收到，递归扫描中（大目录树约 1-2 分钟，"
                            "完成后回执入队结果）…")
        await _reply(event, await extract_worker.command_reply(cmd_text))
        return True

    if cmd_text.startswith("/health"):
        # 一键巡检：连接/磁盘/挂载/代理/staging/死段/全部队列
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, health.render_health())
        return True

    if cmd_text.startswith("/ehentai"):
        # e-hentai 画廊：种子优先（免登录）→ 原包回退（cookie+GP）→ 漫画/作者/
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, await ehentai.command_reply(cmd_text))
        return True

    if cmd_text.startswith("/now"):
        # 实时状态：各 worker 当前活动 + 队列深度 + 卡死嫌疑
        await _reply(event, health.render_now())
        return True

    if cmd_text.startswith("/cmdq"):
        # 指令台账查询：成功/失败/待执行/待确认/confirm
        logger.info(f"执行命令：{cmd_text[:60]}")
        arg = cmd_text.split(None, 1)[1] if len(cmd_text.split()) > 1 else ""
        if arg.startswith("confirm"):
            tid = arg.split(None, 1)[1].strip() if len(arg.split(None, 1)) > 1 else ""
            await _reply(event, await cmdq.confirm_cmd(tid))
            return True
        if arg == "待确认":
            await _reply(event, await cmdq.list_confirm())
            return True
        await _reply(event, cmdq.status_reply(arg))
        return True

    if cmd_text.startswith("/wnacg"):
        # wnacg 漫画：地址/aid 入队，串行下载→115→解压管线
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, wnacg.command_reply(cmd_text))
        return True

    if asmr_dl.is_asmr_command(cmd_text):
        # asmr-300/Kikoeru 音声：链接/RJ号入队，串行下载→本地 V1/asmr/
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, await asmr_dl.command_reply(cmd_text))
        return True

    if acgdb_dl.is_acg_command(cmd_text):
        # acgdb.de 目录：链接入队，逐个串行下载→本地 V1/acgdb/
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, await acgdb_dl.command_reply(cmd_text))
        return True

    if pawchive.is_paw_command(cmd_text):
        # Pawchive：扫描/收藏对比/Chrome 批量下载（解析与回复全在模块内）
        logger.info(f"执行命令：{cmd_text[:60]}")
        await pawchive.command_reply(event, cmd_text)
        return True

    if chrome_client.is_chrome_dispatch(cmd_text):
        await chrome_client.handle_chrome_command(
            event, cmd_text,
            owner_id=chrome_client.resolve_owner_id(state.MY_ID))
        return True

    if stats.is_stats_command(cmd_text):
        parts = cmd_text.split()
        days = 1
        if len(parts) > 1:
            try:
                days = int(parts[1])
            except ValueError:
                await _reply(event, 
                    f"❌ /stats：参数须为天数（1-{LOG_RETENTION_DAYS}），"
                    "如 /stats 3"
                )
                return True
        days = max(1, min(days, LOG_RETENTION_DAYS))
        logger.info(f"执行命令：/stats {days if days > 1 else ''}".rstrip())
        await _reply(event, stats.stats_text(days), link_preview=False)
        return True

    parsed_caption = caption_filter.parse_caption_filter_command(cmd_text)
    if parsed_caption is not None:
        action, arg = parsed_caption
        logger.info(f"执行命令：/caption_filter {action}")
        await _reply(event, caption_filter.command_reply(action, arg))
        return True

    parsed_listen = listener.parse_listen_command(cmd_text)
    if parsed_listen is not None:
        action, arg = parsed_listen
        logger.info(f"执行命令：/listen {action}")
        if action == "failed":
            arg_s = str(arg or "").strip()
            if arg_s.lower().startswith("del"):
                await _reply(event, listener.delete_failed_task(arg_s))
                return True
            from telethon import Button
            from .menu import encode_menu_data as _enc
            await _reply(event, listener.failed_tasks_text(),
                         buttons=[[Button.inline(
                             "⬅️ 标签监听", _enc("listen")),
                             Button.inline("🏠 首页", _enc("home"))]])
            return True
        if action == "retry":
            await _reply(event, listener.retry_failed_task(arg))
            return True
        await _reply(event, await listener.command_reply(action, arg),
                          link_preview=False)
        return True

    if finder.is_find_command(cmd_text):
        # 媒体下落查询：完整字段子串匹配（列表视图截尾 48 字符是它存在的理由）
        parts = cmd_text.split(maxsplit=1)
        keyword = parts[1].strip() if len(parts) > 1 else ""
        logger.info(f"执行命令：/find {keyword}")
        await _reply(event, finder.find_media(keyword), link_preview=False)
        return True

    if cmd_text == "/links" or cmd_text.startswith("/links "):
        parts = cmd_text.split(maxsplit=1)
        keyword = parts[1].strip() if len(parts) > 1 else None
        logger.info(f"执行命令：/links {keyword or ''}".rstrip())
        view_text, buttons = manual_links.links_view(keyword=keyword)
        await _reply(event, view_text, buttons=buttons)
        return True

    if shell.is_shell_command(cmd_text):
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, await shell.command_reply(cmd_text),
                          link_preview=False)
        return True

    if cmd_text == "/up" or cmd_text.startswith("/up "):
        await upload.command_reply(event, cmd_text)
        return True

    if cmd_text == "/help":
        await _reply(event, _help_text())
        logger.info("执行命令：/help")
        return True

    if cmd_text == "/manual":
        # 下载链路操作指引（长期维护文档，随版本更新）
        import os as _os
        doc = _os.path.join(
            _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))),
            "docs", "下载链路操作指引.md")
        logger.info("执行命令：/manual")
        if _os.path.isfile(doc):
            try:
                await state.client.send_file(
                    "me", doc,
                    caption="📘 下载链路操作指引（docs/下载链路操作指引.md，"
                            "随系统版本长期维护）")
                await _reply(event, "📘 已把操作指引发到收藏夹。")
            except Exception as e:
                await _reply(event, f"❌ 发送文档失败：{e}")
        else:
            await _reply(event, "❌ 文档缺失：docs/下载链路操作指引.md")
        return True

    if cmd_text == "/help2":
        logger.info("执行命令：/help2")
        await _reply(event, _help2_text())
        return True

    if cmd_text.startswith("/setcleartime"):
        parts = cmd_text.split(maxsplit=1)
        if len(parts) == 1:
            current = (
                "已关闭" if state.CLEAR_INTERVAL_SECONDS <= 0
                else cleanup.format_clear_interval(state.CLEAR_INTERVAL_SECONDS)
            )
            await _reply(event, 
                f"⏱ 自动清理当前间隔：{current}\n用法：/setcleartime 1m\n"
                "支持：30s、1m、2m、1h\n关闭：/setcleartime off"
            )
            return True
        try:
            seconds = cleanup.parse_clear_interval(parts[1])
        except ValueError:
            await _reply(event, 
                "❌ 格式错误。示例：/setcleartime 1m、/setcleartime 2m、"
                "/setcleartime 1h、/setcleartime off"
            )
            return True
        state.CLEAR_INTERVAL_SECONDS = seconds
        cleanup.save_clear_interval(seconds)
        if state.CLEAR_TIME_CHANGED is not None:
            state.CLEAR_TIME_CHANGED.set()
        await _reply(event, 
            "⏸ 自动清理已关闭。"
            if seconds == 0
            else f"✅ 自动清理间隔已设置为 {cleanup.format_clear_interval(seconds)}。"
        )
        return True

    if cmd_text == "/clearmsg":
        logger.info("执行命令：/clearmsg")
        try:
            # 双入口甄别：bot 对话与收藏夹的消息 id 是两个空间。只有收藏夹
            # 路径（event.client 即主客户端）才有「本命令消息」要跳过/删除；
            # bot 路径若按 bot 对话 id 操作收藏夹，会按同数字 id 盲删用户
            # 保留的内容（2026-09-09 验收发现）。扫描大收藏夹约需 1 分钟，
            # 先回执再干活的避免「以为无效」。
            from_saved = getattr(event, "client", None) is state.client

            await _reply(event, 
                "🧹 正在扫描收藏夹程序消息（最多 3000 条，约需 1 分钟）…\n"
                "完成后会再回复结果。"
            )

            delete_ids = []
            async for message in state.client.iter_messages("me", limit=3000):
                if from_saved and message.id == event.message.id:
                    continue

                if cleanup.is_cleanup_message(message,
                                           include_persistent=True):
                    delete_ids.append(message.id)

            count = len(delete_ids) + (1 if from_saved else 0)

            await _reply(event, 
                f"🧹 清理完成，共删除 {count} 条程序相关消息\n\n"
                "已清理：抖音/IG 链接指令、程序通知、程序命令、/clearmsg 指令\n"
                "收藏的媒体副本与普通收藏内容会保留。"
            )

            # 删除其它程序消息；收藏夹路径最后删除当前 /clearmsg 指令。
            if delete_ids:
                await state.client.delete_messages("me", delete_ids)
            if from_saved:
                await state.client.delete_messages("me", [event.message.id])

            logger.info(
                f"执行命令：/clearmsg | 删除 {count} 条程序相关消息"
                f"{'（收藏夹入口）' if from_saved else '（bot 对话入口）'}"
            )

        except Exception as e:
            logger.exception(f"/clearmsg 执行失败：{e}")
            # 如果清理过程中失败，至少尝试保留错误信息。
            try:
                await _reply(event, f"❌ 清理失败：{e}")
            except Exception:
                pass

        return True

    if cmd_text == "/memo" or cmd_text.startswith("/memo "):
        # 备忘录（2026-10-04 修复：8d390e4 声称接线但 dispatch 从未落地，
        # /memo 一直落到「未识别→主菜单」；本次补上并加注册审计钉死）
        from . import memo
        arg = cmd_text[len("/memo"):].strip()
        if not arg:
            await _reply(event, memo.list_text())
            logger.info("执行命令：/memo（列表）")
            return True
        if arg.lower() == "clear":
            ok, msg = memo.clear()
        elif arg.split()[0] == "del":
            parts = arg.split()
            if len(parts) != 2 or not parts[1].isdigit():
                await _reply(event, "用法：/memo del <序号>")
                return True
            ok, msg = memo.delete(int(parts[1]))
        else:
            ok, msg = memo.add(arg)
        await _reply(event, msg)
        logger.info("执行命令：/memo")
        return True

    if cmd_text == "/inspect":
        await _reply(event, "🔍 巡检中……")
        from . import inspect as inspect_mod
        out = await asyncio.to_thread(inspect_mod.run_inspection)
        await _reply(event, out)
        logger.info("执行命令：/inspect")
        return True

    if cmd_text == "/restart":
        await _reply(event,
                     "🔁 重启中……预计 20~40 秒恢复（自动拉起，无需手动操作）\n"
                     "期间消息不丢：队列/监听 checkpoint 已持久化，"
                     "恢复后自动继续。")
        logger.info("执行命令：/restart —— 触发优雅重启")
        _schedule_restart()
        return True

    if cmd_text == "/usage":
        # 功能使用审计（2026-09-24）：次数排行 + 近 7 天 + 最后使用
        rows = runtime_db.feature_usage_top(20)
        if not rows:
            await _reply(event, "📊 功能使用统计：还没有记录")
            return True
        lines = ["📊 功能使用统计（累计｜近7天｜最后使用）", ""]
        for i, r in enumerate(rows, 1):
            last = time.strftime("%m-%d %H:%M", time.localtime(r["last_at"]))
            lines.append(
                f"{i}. {r['name']} — {r['total']}｜{r['recent7']}"
                f"｜{last}")
        lines.append("")
        lines.append("共 {n} 个功能（/sql 查 feature_usage 表可自由聚合）"
                     .format(n=len(rows)))
        await _reply(event, "\n".join(lines)[:3900])
        logger.info("执行命令：/usage")
        return True

    if cmd_text.startswith("/paw_backfill"):
        arg = cmd_text.split(maxsplit=1)[1] if " " in cmd_text else ""
        a = arg.strip().lower()
        if a in ("on", "开", "启动", ""):
            await _reply(event, pawchive.backfill_start())
        elif a in ("off", "停", "停止"):
            await _reply(event, pawchive.backfill_stop())
        else:
            await _reply(event, pawchive.backfill_status_text())
        logger.info(f"执行命令：/paw_backfill {a}")
        return True

    if cmd_text == "/extract" or cmd_text.startswith("/extract "):
        import os
        from . import extract_dir
        arg = cmd_text[len("/extract"):].strip()
        logger.info(f"执行命令：/extract {arg[:60]}")
        rel, dry = extract_dir.parse_extract_args(arg)
        if not rel:
            await _reply(event,
                         "🗜 用法：/extract <V1 数据卷内的目录> [dry]\n"
                         "递归解压该目录下的压缩包到同名文件夹（成功才删）。\n"
                         "例：/extract 仓鼠_杂项；末尾加 dry = 只预览")
            return True
        # 用户可能贴绝对路径（/Volumes/V1/…）或数据卷内相对路径——都接受；
        # 绝对路径校验其落在 DATA_ROOT 下，相对路径按 DATA_ROOT 拼接
        base = Path(DATA_ROOT).resolve()
        if rel.startswith(str(base)):
            target = Path(rel).resolve()
        elif rel.startswith("/"):
            await _reply(event, "❌ 路径必须在数据卷（/Volumes/V1）内")
            return True
        else:
            target = (base / rel).resolve()
        if target != base and not str(target).startswith(str(base) + os.sep):
            await _reply(event, "❌ 路径必须在数据卷（/Volumes/V1）内")
            return True
        if not target.is_dir():
            await _reply(event, f"❌ 目录不存在：{rel}")
            return True
        global _EXTRACT_RUNNING
        if not dry and _EXTRACT_RUNNING:
            await _reply(event, "🗜 已有一个解压任务在跑（串行执行），完成后再试")
            return True
        if dry:
            lines, _st = await asyncio.to_thread(
                extract_dir.extract_directory, str(target), True, 3600)
            await _reply(event, "\n".join(lines))
            return True
        # 真实解压：后台 task（大包以分钟计，回复先行，完成通知进面板）
        _EXTRACT_RUNNING = True

        async def _extract_job():
            global _EXTRACT_RUNNING
            from . import notify as _notify   # 函数内导入（house 风格）
            try:
                lines, st = await asyncio.to_thread(
                    extract_dir.extract_directory, str(target), False, 3600)
                await _notify.notify_user("\n".join(lines))
            except Exception as e:
                logger.exception(f"/extract 后台解压失败：{e}")
                try:
                    await _notify.notify_user(
                        f"🗜 解压任务失败：{type(e).__name__}: {e}")
                except Exception:
                    pass
            finally:
                _EXTRACT_RUNNING = False

        spawn(_extract_job(), "递归解压任务")
        await _reply(event, f"🗜 已开始递归解压：{rel}（后台执行，完成后通知）")
        return True

    if cmd_text == "/cd2tasks" or cmd_text.startswith("/cd2tasks "):
        from . import cd2_api
        logger.info("执行命令：/cd2tasks")
        await _reply(event, await cd2_api.tasks_reply())
        return True

    if cmd_text == "/cd2check":
        from . import cd2_api
        logger.info("执行命令：/cd2check")
        await _reply(event, await cd2_api.reconcile_reply())
        return True

    from . import dup_scan
    if dup_scan.is_dup_command(cmd_text):
        # 115 全盘查重：scan/list/show/del/report（解析与回复全在模块内）。
        # scan 是「回执 + 后台 task」——扫描以十分钟计，挂在命令协程上会被
        # 中途断线连坐杀掉（2026-10-23 实测，导出与回复静默丢失）
        logger.info(f"执行命令：{cmd_text[:60]}")
        await _reply(event, await dup_scan.command_reply(cmd_text))
        return True

    from . import x_dl
    if x_dl.is_x_command(cmd_text):
        # X 作者作品下载（gallery-dl + Agent cookie；后台 task + 通知）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await x_dl.command_reply(cmd_text))
        return True

    from . import bili_dl
    if bili_dl.is_bili_command(cmd_text):
        # B站视频下载（yt-dlp + bilibili cookie；后台 task + 通知）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await bili_dl.command_reply(cmd_text))
        return True

    from . import gum_dl
    if gum_dl.is_gum_command(cmd_text):
        # Gumroad 下载（gum.sh 桥接：/gum /gumst）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await gum_dl.command_reply(cmd_text))
        return True

    from . import pd_dl
    if pd_dl.is_pd_command(cmd_text):
        # pixeldrain 下载（pd_daemon 桥接：/pd /pdst /pdclean）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await pd_dl.command_reply(cmd_text))
        return True

    from . import pixiv_dl
    if pixiv_dl.is_pixiv_command(cmd_text):
        # Pixiv 画师作品下载（gallery-dl App API + refresh_token）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await pixiv_dl.command_reply(cmd_text))
        return True

    from . import inventory
    if inventory.is_inv_command(cmd_text):
        # 115 全量清单：分类管理的数据底座（scan 后台跑，同 /115dup 纪律）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await inventory.command_reply(cmd_text))
        return True

    from . import ops_report
    if ops_report.is_report_command(cmd_text):
        # 运维报告：manual/failed/retry/queue/stats 一键传 115（全只读，秒级）
        logger.info(f"执行命令：{cmd_text[:40]}")
        await _reply(event, await ops_report.command_reply(cmd_text))
        return True

    if cleanup.is_botclean_command(cmd_text):
        arg = cmd_text.split(maxsplit=1)[1] if " " in cmd_text else None
        await _reply(event, cleanup.botclean_reply(arg))
        logger.info(f"执行命令：{cmd_text[:40]}")
        return True

    if cmd_text == "/clean":
        count = cleanup.clean_temp_files()
        await _reply(event, f"🧹 清理完成，共删除 {count} 个临时文件")
        logger.info(f"执行命令：/clean | 删除 {count} 个临时文件")
        return True

    if cmd_text == "/tme_backfill":
        # 历史台账里的 t.me 帖子链接回灌：拉帖入队（file_unique_id 去重
        # 护栏已有，重复条目不会重下）+ 逐条销账
        from . import tme as _tme
        await _reply(event, "🔁 回灌中：处理台账里 PENDING 的 t.me 链接…")
        out = await _tme.backfill_pending()
        await _reply(event, out, link_preview=False)
        logger.info("执行命令：/tme_backfill")
        return True

    if cmd_text == "/cd2ck":
        # 115 备份对账：walk 大目录 + 读备份日志是阻塞活，放线程跑
        await _reply(event, "🔍 对账中：扫描本地滞留媒体 × 近 3 天备份日志…")
        from . import cd2
        out = await asyncio.to_thread(cd2.reconcile_text)
        await _reply(event, out)
        logger.info("执行命令：/cd2ck | 115 备份对账")
        return True

    return False
