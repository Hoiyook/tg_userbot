"""Pawchive Worker —— 生命周期消费：领取帖子 → 内置并发下载 → 终态。

**扫描 ≠ 执行**的另一半（与 listener_worker 同构，执行体是本进程的 httpx
并发下载器，2026-09-15 起不再经 Chrome Agent——实测 Chrome 串行 + 代理路线
吞吐 0.27~10MB/s 波动且单文件阻塞整队，直连并发吞吐高一个量级）：

    claim（短事务落 PROCESSING + 租约）
      ↓  ← 事务到此结束，网络/文件操作一律在事务外
    死链预检（HEAD）：404/410 的直链直接标 FAILED——死链没有内容可下
      ↓
    帖内附件并发下载（asyncio.gather + 共享 DOWNLOAD_SEMAPHORE 限流；
    .part 断点续传、大小校验、3 次尝试、404/410 就地判死）
      ↓
    全 DONE 且无外链 → COMPLETED；有外链 → MANUAL（通知外链清单）；
    有 FAILED → FAILED（/paw retry 重投；全部是站点死链则只落库不通知）

落盘 `DOWNLOAD_DIR/Pawchive/<作者>/<日期>_<帖子ID>_<标题>/`（旧 Chrome 时代
的产物在 `TG Chrome Download/Pawchive/`）。进度注册进 register_download
（/progress 可见）；帖子级终态才是 worker 的通知面（COMPLETED 只记日志）。

**直连纪律**：httpx trust_env=False + 空 ProxyHandler opener——系统/环境
代理（socks5）urllib/httpx 都不友好，pawchive 直连可达且更快。

**幂等性**：at-least-once。DONE 写入前崩溃 → 租约到期 → 重领 → 已 DONE 的
文件跳过；.part 续传 + 目标已存在且大小一致 → 跳过下载。
"""
import asyncio
import collections
import concurrent.futures
import os
import re
import shutil
import socket
import time
import urllib.error
import urllib.parse
import urllib.request

import httpx

from . import config
from . import netio
from . import notify
from . import runtime_db
from . import state
from . import text as text_mod
from .log import logger
from telethon import Button

# 强制直连：系统代理（socks5）会让 urllib 秒抛 ValueError（2026-09-15 实测）
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

# 站点侧死链的失败标记（单一事实源在 runtime_db，retry 重投据此跳过死链）
_MISSING_MARK = runtime_db.PAW_DEAD_LINK_MARK
_DEAD_STATUS = (404, 410)

# 站点明示的下载规则（2026-11-27 实读 403 页面原文）：
#   "no more than 1 request per second, and 5 active downloads, along with
#    an identifiable user agent, preferably with a way to contact you.
#    Excessive downloading or pretending to be a browser will result in a block."
# 违反 → 403/429 拦截页（不是死链）。这里硬化三条：并发 5、1 请求/秒、
# UA 可识别（带仓库地址当联系方式，绝不伪装浏览器）。
PAWCHIVE_DL_MAX_CONCURRENT = 5
PAWCHIVE_DL_MIN_INTERVAL = 1.0
PAWCHIVE_DL_UA = ("tg-userbot/2 (personal archive fetcher; "
                  "+https://github.com/Hoiyook/tg_userbot)")

_DL_SEM = None           # threading.Semaphore(5)：下载在 to_thread 里跑
_DL_LOCK = None
_DL_LAST_REQ = 0.0
_DL_PAUSE_UNTIL = 0.0    # 撞限流后的全局冷却截止（所有下载一起停）

# 专用线程池（2026-12-22 实发事故）：pawchive 下载/IO 此前走 asyncio.to_thread
# 默认池（8 核 = 12 线程）——帖内 gather 一次把全部 pending 文件（数百个）
# 提交 to_thread(_download_one)，线程里又要等 _DL_SEM(5)：12 线程全被占满
# （5 下载 + 7 空等），全进程 asyncio.to_thread（B站单集、CD2 查询…）全卡死。
# 下载池 = 5（= PAWCHIVE_DL_MAX_CONCURRENT，线程不会空等信号量）；
# 其余 IO（HEAD 预检/缩略图/详情/解压/网络探测）走独立 4 线程小池。
_PAW_DL_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=PAWCHIVE_DL_MAX_CONCURRENT, thread_name_prefix="paw-dl")
_PAW_IO_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=4, thread_name_prefix="paw-io")


async def _to_dl_pool(fn, *args):
    return await asyncio.get_running_loop().run_in_executor(
        _PAW_DL_POOL, fn, *args)


async def _to_io_pool(fn, *args):
    return await asyncio.get_running_loop().run_in_executor(
        _PAW_IO_POOL, fn, *args)


def _dl_state():
    global _DL_SEM, _DL_LOCK
    if _DL_SEM is None:
        import threading
        _DL_SEM = threading.Semaphore(PAWCHIVE_DL_MAX_CONCURRENT)
        _DL_LOCK = threading.Lock()
    return _DL_SEM, _DL_LOCK


def _dl_acquire():
    """取一个下载槽 + 守住 1 请求/秒 + 撞限流后的全局冷却。"""
    global _DL_LAST_REQ
    sem, lock = _dl_state()
    sem.acquire()
    with lock:
        now = time.monotonic()
        wait = max(0.0, _DL_PAUSE_UNTIL - now,
                   _DL_LAST_REQ + PAWCHIVE_DL_MIN_INTERVAL - now)
        _DL_LAST_REQ = now + wait      # 预占：并发进来的下一个还要再等
    if wait > 0:
        time.sleep(min(wait, 120.0))


def _dl_release():
    sem, _ = _dl_state()
    try:
        sem.release()
    except Exception:
        pass


def _dl_note_rate_limit(seconds):
    """撞限流：所有下载一起冷却（站点要求 1 rps/5 并发，不是单文件的事）。"""
    global _DL_PAUSE_UNTIL
    _, lock = _dl_state()
    with lock:
        _DL_PAUSE_UNTIL = max(_DL_PAUSE_UNTIL,
                              time.monotonic() + float(seconds))


def _is_rate_limit_page(resp) -> bool:
    """403/429 是不是站点的限流拦截页（不是死链、不是真禁止）。"""
    if resp.status_code not in (403, 429):
        return False
    if resp.status_code == 429:
        return True
    try:
        body = resp.text[:400].lower()
    except Exception:
        return False
    return ("rate limit" in body or "are you a bot" in body
            or "download tools" in body)
# 单文件重试策略（2026-09-15 深夜 CDN 断流爆发后强化）：
#   _DOWNLOAD_ATTEMPTS = 无进展尝试的上限（连续 3 次一无所获才判 failed）
#   _DOWNLOAD_TOTAL_CAP = 总尝试硬上限（有进展的断流不计入上限，但防死循环）
# 断流（RemoteProtocolError 等）若本次尝试有字节进账（.part 变大）→ 不消耗
# 重试额度，退避后从断点继续——大视频在抖动 CDN 上就是这样一段段搬完的。
_DOWNLOAD_ATTEMPTS = 3
_DOWNLOAD_TOTAL_CAP = 12

# 正在处理的帖子行 id 集合；停机时全部放回 PENDING。
_INFLIGHT = set()
# 后台任务强引用（asyncio 只对 Task 持弱引用）
_TASKS = set()

# 人工暂停开关（/paw pause）：磁盘保护也走它。
_PAUSED = False
_PAUSE_REASON = ""

# 进度面板（主账号发 bot 对话、原地编辑；同 Runtime Reporter 模式）
_PANEL_MSG_ID = None
_PANEL_LAST_TEXT = None
# 里程碑计数：自上次汇总以来各终态的帖子数
_MILESTONE = {"completed": 0, "manual": 0, "failed": 0}


# ============================================================
# 暂停 / 状态
# ============================================================
def pause(reason="手动暂停"):
    """暂停 worker（不再领取新帖子；在途帖子继续到终态）。返回提示文案。"""
    global _PAUSED, _PAUSE_REASON
    _PAUSED = True
    _PAUSE_REASON = str(reason)
    logger.warning(f"🐾 Pawchive worker 已暂停：{_PAUSE_REASON}")
    return (f"⏸ 已暂停处理（{_PAUSE_REASON}）。在途帖子会跑完当前状态，"
            "不再领新帖。/paw resume 恢复")


def resume():
    """恢复 worker。返回提示文案。"""
    global _PAUSED, _PAUSE_REASON
    was = _PAUSED
    _PAUSED = False
    _PAUSE_REASON = ""
    logger.info("🐾 Pawchive worker 已恢复")
    return "▶️ 已恢复处理" if was else "本就处于运行状态"


def paused():
    return _PAUSED


def worker_state_text():
    return f"已暂停（{_PAUSE_REASON}）" if _PAUSED else "运行中"


def _fmt_elapsed(seconds):
    """已处理时长的人类可读形态：秒 → 秒/分秒/时分；None/负数返回空。"""
    if seconds is None or seconds < 0:
        return ""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}秒"
    if seconds < 3600:
        return f"{seconds // 60}分{seconds % 60:02d}秒"
    return f"{seconds // 3600}时{(seconds % 3600) // 60:02d}分"


def current_post_label():
    """在途帖子的展示标签；无 / DB 不可用返回 None。

    每帖带「已处理 X」——从 claim 写入的 started_at 起算（帖级处理时长，
    用户 2026-09-16 要求）。"""
    if not _INFLIGHT:
        return None
    try:
        rows = [runtime_db.get_pawchive_post(r) for r in sorted(_INFLIGHT)]
    except runtime_db.DbUnavailable:
        return None
    # 只显示仍在 PROCESSING 的：_INFLIGHT 可能短暂残留已终态的行
    rows = [r for r in rows
            if r and r["status"] == runtime_db.PAW_POST_PROCESSING]
    if not rows:
        return None
    now = time.time()
    parts = []
    for r in rows[:3]:
        elapsed = _fmt_elapsed(
            now - r["started_at"] if r.get("started_at") else None)
        tail = f"（已处理 {elapsed}）" if elapsed else ""
        parts.append(f"#{r['id']} {r['creator_name']} "
                     f"{(r['title'] or '')[:24]}{tail}")
    return "；".join(parts)


def _disk_free_gb():
    try:
        return shutil.disk_usage(config.DOWNLOAD_DIR).free / 1024 ** 3
    except OSError:
        return None


# ============================================================
# 网络闸门（2026-12-07）
# ============================================================
# 站点整体连不上（断网、重启后网络没起来、TUN/路由没就绪）不是某个文件
# 的问题。此前照常领取：HEAD 预检与下载全灭，3 次无进展即把文件判 FAILED、
# 帖子判 FAILED——线上 11-22~12-02 因「连接被拒 / 网络不可达」永久丢了
# 135 帖（24,044 个 404 死链之外的几乎全部），只能人工 /paw retry。
_NET_STATE = {"ok": True, "checked_at": 0.0}   # 主循环的探测缓存（仅事件循环线程读写）


def _site_reachable(timeout=5.0):
    """站点主域能否建立 TCP 连接（阻塞；线程里调或经 to_thread 调）。

    探的是「环境」而不是某个文件：下载用的是直连（见模块头的直连纪律），
    这里同样直连主域 443。文件主机连不上但主域连得上 = 文件的问题，照常
    计失败；两者都连不上才当环境不通。"""
    host = urllib.parse.urlparse(config.PAWCHIVE_API_BASE).hostname \
        or "pawchive.pw"
    try:
        with socket.create_connection((host, 443), timeout=timeout):
            return True
    except OSError as e:
        logger.info(f"🐾 站点不可达（{type(e).__name__}: {e}）")
        return False


def _net_ok_cached(ttl=30.0):
    """带缓存的站点可达性（阻塞，最多 timeout 秒）。主循环与下载线程共用。

    缓存是为了别把「每失败一次探一次」变成 5s 超时 × N 次的空转；30s 与
    主循环轮询同量级，恢复最迟一个轮询周期内被发现。dict 读写原子，无需锁。"""
    now = time.time()
    if now - float(_NET_STATE.get("checked_at") or 0) >= ttl:
        _NET_STATE["ok"] = _site_reachable()
        _NET_STATE["checked_at"] = now
    return bool(_NET_STATE.get("ok"))


def _is_env_failure(exc):
    """这次失败像不像「环境不通」而不是文件/站点的问题。

    只认连接建立阶段的错误（拒绝/不可达/DNS/连接超时）；读阶段的
    ReadError 不在此列——站点可达时的断流按原逻辑处理（有进账不计额度，
    无进账计额度）。"""
    return isinstance(exc, (httpx.ConnectError, httpx.ConnectTimeout,
                            socket.gaierror, ConnectionError))


# ============================================================
# 领取 / 释放
# ============================================================
def inflight_by_author():
    """在途帖按作者汇总 → [{id, name, n}]，多的在前；无在途返回 []。

    面板「下载名额」行与单作者在途上限共用这一个口径（_INFLIGHT 现查，
    不另记平行账本）。DbUnavailable 向上抛，由调用方决定兜底。"""
    if not _INFLIGHT:
        return []
    return [{"id": r["creator_id"], "name": r["creator_name"], "n": r["n"]}
            for r in runtime_db.pawchive_inflight_by_creator(
                sorted(_INFLIGHT))]


def _capped_authors():
    """在途帖数达到单作者上限的作者集合
    （config.PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR，0 = 关闭）。

    在途数按 _INFLIGHT 里的帖子 id 现查作者并计数——不另记平行账本：
    _INFLIGHT 有 5 处清理点，2026-09-18 漏清一处就是并发槽死锁。"""
    cap = int(getattr(config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 0) or 0)
    if cap <= 0 or not _INFLIGHT:
        return set()
    try:
        rows = inflight_by_author()
    except runtime_db.DbUnavailable as e:
        logger.warning(f"🐾 在途帖按作者计数失败（本轮不设上限）：{e}")
        return set()
    return {r["id"] for r in rows if r["n"] >= cap}


def claim_next_post():
    """领一条 PENDING 帖子；暂停中 / 无任务 / DB 不可用返回 None。

    暂停作者（paw_paused_authors.json）在 SQL 层排除：其 PENDING 帖保留在库
    但不再被领取（2026-12-17）。

    单作者在途上限（2026-12-20 owner：总量 8 时单作者最多 3 个）：触顶的
    作者先让位——先试着领别的作者的帖；别的作者没有可领的帖时，闲置名额
    借回给触顶作者（不浪费带宽）。领取顺序本身仍是按 id 先来后到。"""
    if _PAUSED:
        return None
    try:
        from . import pawchive
        paused = pawchive.paused_author_ids()
    except Exception:
        paused = set()
    capped = _capped_authors()
    try:
        post = runtime_db.claim_next_pawchive_post(
            exclude_creator_ids=(paused | capped) or None)
        if post is None and capped:
            post = runtime_db.claim_next_pawchive_post(
                exclude_creator_ids=paused or None)
    except runtime_db.DbUnavailable as e:
        logger.error(f"🐾 领取帖子失败（数据库不可用），本轮跳过：{e}")
        return None
    if post is not None:
        _INFLIGHT.add(post["id"])
    return post


def release_inflight(post_row=None):
    """把在途帖子放回 PENDING（优雅停机，不等租约到期）。

    文件状态原样保留（SUBMITTED→PENDING 的迁移在下一轮 reconcile 做）。
    """
    rows = [post_row] if post_row is not None else sorted(_INFLIGHT)
    ok = False
    for row in rows:
        try:
            ok = runtime_db.release_pawchive_post(row) or ok
        except runtime_db.DbUnavailable as e:
            logger.error(f"🐾 停机释放帖子 #{row} 失败（租约到期会自动恢复）：{e}")
    _INFLIGHT.difference_update(rows)
    return ok


def recover_expired():
    """启动时恢复过期租约。DB 不可用只记日志。"""
    try:
        return runtime_db.recover_expired_pawchive_posts()
    except runtime_db.DbUnavailable as e:
        logger.error(f"🐾 恢复过期租约帖子失败（不影响启动）：{e}")
        return 0


# ============================================================
# 死链预检（HTTP 在线程池跑，DB 写留在事件循环线程）
# ============================================================
def _head_status(url, timeout=15):
    """HEAD 探测直链，返回 HTTP 状态码；网络异常返回 None（不预判）。

    HEAD 也是站点的请求，必须过同一闸门（2026-11-27：死链预检 8 路并发
    会自己把限流拉满——站点规则是 1 请求/秒、5 并发）。"""
    _dl_acquire()
    try:
        req = urllib.request.Request(url, method="HEAD")
        req.add_header("User-Agent", PAWCHIVE_DL_UA)
        with _DIRECT_OPENER.open(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        if e.code in (403, 429):
            _dl_note_rate_limit(config.PAWCHIVE_429_WAIT_SECONDS)
        return e.code
    except Exception as e:
        # 异常不判死（临时网络抖动交给下载重试），但类型要可见
        return "ERR:" + type(e).__name__
    finally:
        _dl_release()


def _repair_url(url, filename):
    """老数据无扩展名 URL → 按文件名补扩展名；本就有扩展名返回 None。

    扩展名插在 query（?f=…）之前；文件名无合法扩展名（字母数字、≤5 位）
    不动。纯函数可单测。"""
    base = os.path.basename(urllib.parse.urlsplit(url).path)
    if "." in base:
        return None
    _stem, dot, ext = str(filename or "").rpartition(".")
    # 纯数字段（如「2024.09.22」的 22）不是扩展名，别往上拼
    if not dot or not ext.isalnum() or len(ext) > 5 or ext.isdigit():
        return None
    if "?" in url:
        head, _sep, query = url.partition("?")
        return f"{head}.{ext}?{query}"
    return f"{url}.{ext}"


def _head_dead_ids(targets):
    """并发 HEAD 一批 (file_row, url)，返回 (死链 file id 集合, 自愈映射)。

    纯 HTTP，在 to_thread 里跑；**绝不碰 runtime_db**（DB 连接属主线程，
    sqlite3 的 check_same_thread 会拒绝跨线程使用）。

    自愈（2026-09-24）：站点 CDN 起对无扩展名路径 404，而老数据存的 URL
    都不带扩展名——404 时先按文件名补扩展名重探一次，活着就把修复后的
    URL 交回调用方回写 DB，绝不在这种情况下误判死链。"""
    import concurrent.futures

    if not targets:
        return set(), {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        codes = list(ex.map(lambda t: _head_status(t[1]), targets))
    summary = collections.Counter(str(code) for code in codes)
    logger.info(f"🐾 死链预检：{len(targets)} 个直链 → {dict(summary)}")

    repaired = {}
    still_dead = []
    recheck = []
    for t, code in zip(targets, codes):
        if code not in _DEAD_STATUS:
            continue
        fixed = _repair_url(t[1], (t[0] or {}).get("filename"))
        if fixed:
            recheck.append((t, fixed))
        else:
            still_dead.append(t)
    if recheck:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            codes2 = list(ex.map(lambda t: _head_status(t[1]), recheck))
        for (t, fixed), code in zip(recheck, codes2):
            if code in _DEAD_STATUS:
                still_dead.append(t)
            else:
                repaired[t[0]["id"]] = fixed
                logger.info(f"🐾 URL 自愈：{t[0].get('filename')} "
                            f"补扩展名后可访问（HTTP {code}）")
    return {t[0]["id"] for t in still_dead}, repaired


def _archive_dest(archive_path):
    """压缩包 → 解压目标文件夹（同名去扩展名）。委托 extract_util。"""
    from .extract_util import _archive_dest
    return _archive_dest(archive_path)


def _extract_archive_sync(archive_path):
    """解压单个压缩包（阻塞，线程内执行）。返回 (status, detail)。

    2026-09-30 起委托 extract_util.extract_archive（共享给 115 解压回传）：
    本场景 dest=同名目录、成功即删压缩包（与原行为逐字一致）；成功/失败
    判定、加密检测、炸弹守卫、staging 改名全部收在 extract_util 一处。

    密码候选链（2026-11-03，与 /extract、/115x 同一条链）：password 状态
    时用 extract_dir.password_candidates 逐个重试（bsdtar 路支持
    ZipCrypto/AES）——X锥类来源的「密码zxc.txt」/ 文件名 # 段自动命中。
    """
    from .extract_util import extract_archive
    from .extract_dir import password_candidates
    status, detail, _files = extract_archive(
        archive_path, dest=_archive_dest(archive_path), delete_source=True)
    if status != "password":
        return status, detail
    # extra=帖子目录名（/115x 同款：目录名常带密码提示，2026-11-05 审计补齐）
    extra = os.path.basename(_archive_dest(archive_path).rstrip("/"))
    for pwd in password_candidates(archive_path, extra=extra):
        logger.info(f"🗜 需密码，尝试候选「{pwd[:16]}」")
        status, detail, _files = extract_archive(
            archive_path, dest=_archive_dest(archive_path),
            delete_source=True, password=pwd)
        if status == "extracted":
            detail = f"（用密码 {pwd[:16]}）{detail}"
            return status, detail
    return "password", (f"候选 {'、'.join(c[:16] for c in password_candidates(archive_path))}"
                        " 均失败")



async def _extract_archive_serial(archive_path):
    """串行解压入口（持全局锁 + 线程下放 + 超时保护）。

    P1-6 语义修正（2026-09-28）：wait_for 超时只取消 **等待**，to_thread
    里的解压线程仍会继续跑——若此时释放 guard，下一个解压就会与它并发。
    因此 guard 的释放以「线程真正结束」为准：超时后本协程继续在后台等
    线程收尾（持有 guard），向调用方先返回超时结果。"""
    import asyncio as _a
    async with _extract_guard():
        thread_task = asyncio.ensure_future(
            _to_io_pool(_extract_archive_sync, archive_path))
        timeout_at = float(config.PAWCHIVE_EXTRACT_TIMEOUT_SECONDS)
        try:
            return await _a.wait_for(
                _a.shield(thread_task), timeout=timeout_at)
        except _a.TimeoutError:
            timeout_note = (f"解压超时（>{timeout_at:.0f}s，"
                            "后台线程继续，串行锁保持至其结束）")
            logger.warning(f"🗜 {timeout_note}")
            result = await thread_task        # 等线程真正结束（持锁）
            if result[0] == "extracted":
                return ("extracted_timeout",
                        f"超时后完成：{result[1]}")
            return ("failed", timeout_note)


def _thumb_url(file_url):
    """原文件 URL → 对应缩略图 URL（img.pawchive.pw/thumbnail/data{同路径}）。"""
    i = file_url.find("/data")
    if i < 0:
        return None
    return "https://img.pawchive.pw/thumbnail" + file_url[i + len("/data"):].split("?")[0]


# 缩略图大小上限：实测 35-75KB/张，2MB 已是数十倍余量
_THUMB_MAX_BYTES = 2 * 1024 * 1024


def _fetch_thumbnails(targets):
    """并发抓取死链文件的缩略图（纯 HTTP，线程内跑；不碰 DB）。

    targets: [(file_row, original_url)]。返回 {file_id: bytes}——只含抓到的。
    """
    import concurrent.futures
    import urllib.request

    if not targets:
        return {}
    out = {}

    def one(item):
        f, _url = item
        thumb = _thumb_url(f["url"])
        if not thumb:
            return
        try:
            req = urllib.request.Request(thumb)
            req.add_header("User-Agent", PAWCHIVE_DL_UA)
            with urllib.request.urlopen(req, timeout=30) as r:
                if r.status != 200:
                    return
                # P2-1 大小保护：Content-Length 超限直接拒；无 CL 流式读
                # 累计超限同样拒（2026-09-28 远端异常防超大内容）
                cl = r.headers.get("Content-Length")
                if cl and int(cl) > _THUMB_MAX_BYTES:
                    logger.warning(
                        f"🖼 缩略图超大（{cl}B > {_THUMB_MAX_BYTES}B），拒绝")
                    return
                buf = b""
                while True:
                    chunk = r.read(64 * 1024)
                    if not chunk:
                        break
                    buf += chunk
                    if len(buf) > _THUMB_MAX_BYTES:
                        logger.warning(
                            f"🖼 缩略图超限（>{_THUMB_MAX_BYTES}B），拒绝")
                        return
                return f["id"], buf
        except Exception:
            return
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for res in ex.map(one, targets):
            if res:
                out[res[0]] = res[1]
    return out


def _mark_dead(file_row, code=404):
    """死链就地标 FAILED（只在事件循环线程调用——DB 连接属主线程）。"""
    runtime_db.mark_pawchive_file_failed(
        file_row["id"], error=f"{_MISSING_MARK} HTTP {code}")
    file_row["status"] = runtime_db.PAW_FILE_FAILED
    file_row["error"] = _MISSING_MARK


# ============================================================
# 内置下载器（httpx 直连 + 并发）
# ============================================================


def _files_breakdown(files):
    """附件按扩展名细分：「3 个压缩包 · 2 个 mp4 · 1 个图片」。

    压缩包(zip/rar/7z)、视频(mp4/mkv/mov/webm)、图片(jpg/png/gif/webp)、
    文档(pdf/psd/clip/txt)、其余归「其他」。无文件返回空串。"""
    import os as _os
    buckets = collections.Counter()
    for f in files:
        ext = _os.path.splitext(str(f.get("filename") or ""))[1] \
            .lstrip(".").lower()
        if ext in ("zip", "rar", "7z"):
            buckets["压缩包"] += 1
        elif ext in ("mp4", "mkv", "mov", "webm"):
            buckets["视频"] += 1
        elif ext in ("jpg", "jpeg", "png", "gif", "webp"):
            buckets["图片"] += 1
        elif ext in ("pdf", "psd", "clip", "txt"):
            buckets["文档"] += 1
        else:
            buckets["其他"] += 1
    return " · ".join(f"{v} 个{k}" for k, v in buckets.items())


def _target_path(post, filename):
    """落盘绝对路径：DOWNLOAD_DIR/<subdir=「Pawchive/作者/帖子」>/<文件名>。

    文件名走带字节预算的变体：附件「名」可能是整条 patreon URL（2026-09-25
    MofuMochii 帖实测），不截则 OSError [Errno 63] File name too long。"""
    from .naming import sanitize_filename_bounded
    name = sanitize_filename_bounded(filename or "untitled")
    return os.path.join(config.DOWNLOAD_DIR,
                        post.get("subdir") or "Pawchive/unknown", name)


def _head_alive(url):
    """直连 HEAD：返回 (status, content_length)；异常返回 (None, None)。"""
    _dl_acquire()
    try:
        req = urllib.request.Request(url, method="HEAD")
        req.add_header("User-Agent", PAWCHIVE_DL_UA)
        with _DIRECT_OPENER.open(req, timeout=15) as r:
            n = r.headers.get("Content-Length")
            return r.status, (int(n) if n else None)
    except urllib.error.HTTPError as e:
        if e.code in (403, 429):
            _dl_note_rate_limit(config.PAWCHIVE_429_WAIT_SECONDS)
        return e.code, None
    except Exception:
        return None, None
    finally:
        _dl_release()


def _download_one(post, f, progress):
    """下载单个文件（在线程池里跑阻塞 IO）。

    直连（不走代理——实测代理路线吞吐低一个量级且不稳定）；.part 断点
    续传；大小校验；404/410 判死。返回 (终态, size, error)：
    终态 ∈ {"done", "dead", "failed"}。
    """
    target = _target_path(post, f["filename"])
    part = target + ".part"
    # 目标已存在：与远端大小一致就跳过（重启/重投的幂等下载）
    if os.path.isfile(target):
        st, remote_len = _head_alive(f["url"])
        if st == 200 and remote_len is not None \
                and remote_len == os.path.getsize(target):
            return ("done", remote_len, None)
    os.makedirs(os.path.dirname(target), exist_ok=True)

    last_err = None
    attempts = 0          # 无进展尝试计数（有进账的断流不计）
    total_attempts = 0    # 总尝试硬上限（防服务端边给边断的死循环）
    env_waits = 0         # 环境不通的等待次数（只用于退避节奏，不设上限）
    while True:
        total_attempts += 1
        if total_attempts > _DOWNLOAD_TOTAL_CAP:
            break
        offset = os.path.getsize(part) if os.path.isfile(part) else 0
        exc = None        # except as e 在块尾会被删除——捕获到变量再判定
        rate_limited = False
        try:
            headers = {"User-Agent": PAWCHIVE_DL_UA}
            if offset:
                headers["Range"] = f"bytes={offset}-"
            # 站点规则闸门：≤5 并发 + ≤1 请求/秒 + 限流全局冷却
            _dl_acquire()
            try:
                # trust_env=False：环境/系统代理（socks5）会让 httpx 直接不可用
                with httpx.Client(
                        timeout=httpx.Timeout(config.DOWNLOAD_IDLE_TIMEOUT),
                        trust_env=False, follow_redirects=True) as client:
                    with client.stream("GET", f["url"],
                                       headers=headers) as resp:
                        if resp.status_code in _DEAD_STATUS:
                            return ("dead", None, f"HTTP {resp.status_code}")
                        if _is_rate_limit_page(resp):
                            # 站点的限流拦截页（403 带 "rate limits" 文案
                            # 或 429）：全局冷却，不算失败、不判死链
                            _dl_note_rate_limit(
                                config.PAWCHIVE_429_WAIT_SECONDS)
                            raise httpx.HTTPStatusError(
                                "rate-limited", request=resp.request,
                                response=resp)
                        resp.raise_for_status()
                        if offset and resp.status_code != 206:
                            offset = 0   # 服务端不支持 Range，从头下
                        length = resp.headers.get("Content-Length")
                        total = offset + (int(length) if length else 0)
                        got = offset
                        mode = "ab" if offset else "wb"
                        with open(part, mode) as fh:
                            for chunk in resp.iter_bytes(256 * 1024):
                                fh.write(chunk)
                                got += len(chunk)
                                progress(got, total)
            finally:
                _dl_release()
            size = os.path.getsize(part)
            if total and size != total:
                raise IOError(f"大小不符 got={size} expect={total}")
            os.replace(part, target)
            return ("done", size, None)
        except httpx.HTTPStatusError as e:
            exc = e
            last_err = f"HTTP {e.response.status_code}"
            if e.response.status_code in _DEAD_STATUS:
                return ("dead", None, last_err)
            if e.response.status_code == 429:
                # 限流是暂时性的：等 60s 再试，不消耗无进展额度
                #（total_attempts 硬上限仍防死循环）
                rate_limited = True
        except Exception as e:   # noqa: BLE001 —— 网络类错误统一重试
            exc = e
            last_err = f"{type(e).__name__}: {e}"
        gained = os.path.getsize(part) - offset if os.path.isfile(part) else 0
        progressed = gained > 0 and isinstance(
            exc, (httpx.RemoteProtocolError, httpx.ReadError,
                  ConnectionError, TimeoutError))
        rate_limited = rate_limited or (
            exc is not None and "429" in str(exc))
        if rate_limited:
            # 限流（429 / 站点 403 拦截页）：不消耗额度，全局冷却让所有
            # 下载一起停 60s（站点要求 1 请求/秒，不是单文件的事）
            _dl_note_rate_limit(config.PAWCHIVE_429_WAIT_SECONDS)
            logger.warning(
                f"🐾 限流（站点限速 1rps/5并发），"
                f"{config.PAWCHIVE_429_WAIT_SECONDS}s 后断点续传："
                f"{f['filename']}")
        elif progressed:
            # 有进账的断流：不消耗重试额度，退避后从断点继续——
            # 大视频在抖动 CDN 上就是这样一段段搬完的
            logger.warning(
                f"🐾 文件尝试中断但有进账（+{gained} bytes，"
                f"累计 {os.path.getsize(part) if os.path.isfile(part) else 0}）："
                f"{f['filename']}（{last_err}），退避后 .part 续传")
        elif _is_env_failure(exc) and not _net_ok_cached():
            # 环境不通（断网/重启后网络没起来/路由没就绪）：连站点主域都
            # 连不上，不是这个文件的问题——不计无进展额度、不消耗总尝试
            # 硬上限，等网络恢复后 .part 续传（2026-12-07：此前 3 次
            # 「连接被拒」就把文件烧成 FAILED，线上永久丢了 135 帖）。
            # 无限等是安全的：本帖租约由 _renew_lease_loop 持续续着。
            total_attempts -= 1          # 环境等待不算尝试
            env_waits += 1
            wait = min(120, 5 * (2 ** min(env_waits - 1, 5)))
            logger.warning(
                f"🐾 网络不通，暂停下载（第 {env_waits} 次，{wait}s 后"
                f"再试，不计重试额度）：{f['filename']}（{last_err}）")
            time.sleep(wait)
            continue
        else:
            attempts += 1
            logger.warning(
                f"🐾 文件第 {attempts} 次无进展尝试失败：{f['filename']}"
                f"（{last_err}）"
                + ("，退避后重试" if attempts < _DOWNLOAD_ATTEMPTS else ""))
        if attempts >= _DOWNLOAD_ATTEMPTS:
            break
        if not rate_limited:
            time.sleep(min(30, 5 * (attempts or 1)))
    return ("failed", None, last_err)


async def _download_post_files(post, files):
    """帖内附件并发下载（共享 DOWNLOAD_SEMAPHORE 限流），就地更新状态。

    重名文件加前缀去重；进度经 register_download 的 did 上报（/progress）。
    返回是否有下载失败。
    """
    from .download import register_download, unregister_download, update_download
    from .naming import sanitize_filename

    pending = [f for f in files if f["status"] == runtime_db.PAW_FILE_PENDING]
    if not pending:
        return False

    seen = set()
    for f in pending:
        name = sanitize_filename(f["filename"] or "untitled")
        if name.lower() in seen:
            f["filename"] = f"dup_{f['id']}_{name}"
        seen.add(name.lower())

    async def one(f):
        did = register_download(
            "pawchive", f["filename"] or "untitled", None,
            link=post.get("post_url"))
        try:
            def progress(current, total):
                update_download(did, current, total)

            status, size, err = await _to_dl_pool(
                _download_one, post, f, progress)
            if status == "done":
                runtime_db.mark_pawchive_file_done(f["id"], size_bytes=size)
                f["status"] = runtime_db.PAW_FILE_DONE
                f["size_bytes"] = size   # 内存同步：完成通知的统计读这里
                logger.info(
                    f"🐾 文件完成：{f['filename']}（{size or '?'} bytes）")
                # 附件压缩包自动解压（2026-09-28 用户要求）：串行、需密码跳过、
                # 成功后删压缩包；解压产物随 CD2 一并备份到 115
                fname_l = (f["filename"] or "").lower()
                if (config.PAWCHIVE_EXTRACT_ARCHIVES
                        and config.AUTO_EXTRACT_ON()
                        and fname_l.endswith((".zip", ".rar", ".7z"))):
                    target = _target_path(post, f["filename"])
                    try:
                        est, detail = await _extract_archive_serial(target)
                        if est in ("extracted", "extracted_timeout"):
                            logger.info(
                                f"🗜 解压完成：{f['filename']} → {detail}")
                        elif est == "password":
                            logger.info(
                                f"🗜 压缩包需密码（候选均失败），"
                                f"保留原样：{f['filename']}")
                        else:
                            logger.warning(
                                f"🗜 解压未完成（{est}），压缩包保留："
                                f"{f['filename']}（{detail}）")
                    except Exception as e:
                        logger.warning(
                            f"🗜 解压异常（压缩包保留）：{f['filename']}：{e}")
            elif status == "dead":
                _mark_dead(f)
                logger.warning(f"🐾 死链（下载期 404/410）：{f['filename']}")
            else:
                runtime_db.mark_pawchive_file_failed(f["id"], error=err)
                f["status"] = runtime_db.PAW_FILE_FAILED
                f["error"] = err
                logger.warning(f"🐾 文件失败：{f['filename']}（{err}）")
        finally:
            unregister_download(did)

    await asyncio.gather(*(one(f) for f in pending))
    return any(f["status"] == runtime_db.PAW_FILE_FAILED for f in files)


# ============================================================
# 终态
# ============================================================
async def _finalize(post, files):
    """终态流转 + 帖子级通知。COMPLETED 不发 TG 通知（/paw status 可查）。"""
    failed = [f for f in files if f["status"] == runtime_db.PAW_FILE_FAILED]
    label = f"{post['creator_name']} #{post['id']}"
    title = (post.get("title") or "")[:50]
    if failed:
        # 2026-09-26 用户决策：**404 死链不计入失败**——除死链外全部完成
        # 的帖子直接 COMPLETED（死链附件从未存在于站点，不影响内容完整性）。
        # 仅剩死链、一个可用文件都没有的帖（纯死链）仍标 FAILED，走
        # /paw_archive 归档——标「完成」但零内容会误导。
        non_dead_failed = [f for f in failed
                           if not (f.get("error") or "").startswith(_MISSING_MARK)]
        if not non_dead_failed:
            done_n = sum(1 for f in files
                         if f["status"] == runtime_db.PAW_FILE_DONE)
            if done_n:
                err = (f"✅ 除 {len(failed)} 个站点死链附件外全部完成"
                       f"（{_MISSING_MARK}）")
                runtime_db.finalize_pawchive_post(
                    post["id"], runtime_db.PAW_POST_COMPLETED, error=err)
                logger.info(
                    f"🐾 帖子完成（含 {len(failed)} 个死链附件不计失败）："
                    f"{label}｜{title}")
                _bump_milestone("completed")
                await _milestone_notify_if_due()
                return
            err = (f"{len(failed)}/{len(files)} 个文件是站点死链"
                   f"（{_MISSING_MARK}）")
            runtime_db.finalize_pawchive_post(
                post["id"], runtime_db.PAW_POST_FAILED, error=err)
            logger.warning(f"🐾 帖子全部为站点死链，标失败：{label}｜{title}")
            _bump_milestone("failed")
            await _milestone_notify_if_due()
            return
        err = f"{len(failed)}/{len(files)} 个文件下载失败"
        runtime_db.finalize_pawchive_post(
            post["id"], runtime_db.PAW_POST_FAILED, error=err)
        lines = [f"❌ Pawchive 帖子失败：{label}｜{title}",
                 post.get("post_url") or "",
                 f"{err}（/paw retry {post['id']} 重投）"]
        for f in failed[:5]:
            reason = netio.humanize_net_error(f.get("error") or "")
            lines.append(f"  · {f['filename']}：{reason}")
        await notify.notify_user("\n".join(lines))
        _bump_milestone("failed")
        await _milestone_notify_if_due()
        return
    ext_links = post.get("ext_links") or []
    if ext_links:
        runtime_db.finalize_pawchive_post(
            post["id"], runtime_db.PAW_POST_MANUAL)
        lines = [f"👤 Pawchive 帖子待人工处理：{label}｜{title}",
                 f"行id #{post['id']}｜发布："
                 f"{(post.get('published') or '')[:10]}",
                 post.get("post_url") or "",
                 f"直链已全部下载，另有 {len(ext_links)} 条外链："]
        for l in ext_links[:8]:
            lines.append(f"  · [{l.get('domain')}] {l['url']}")
        if len(ext_links) > 8:
            lines.append(f"  … 等 {len(ext_links) - 8} 条（/paw manual 查看全部）")
        # ✅ 关账按钮：外链处理完点击即 /paw_done 行id（MANUAL → COMPLETED）
        from .menu import encode_menu_data
        btn_rows = [[Button.inline(
            "✅ 关账（外链已完成）",
            encode_menu_data("paw_done", str(post["id"])))]]
        await notify.notify_user("\n".join(lines), buttons=btn_rows)
        _bump_milestone("manual")
        await _milestone_notify_if_due()
        return
    runtime_db.finalize_pawchive_post(post["id"], runtime_db.PAW_POST_COMPLETED)
    logger.info(f"🐾 帖子完成：{label}｜{title}（{len(files)} 个文件）")
    # 完成通知（同一开关；批量扫描嫌吵就 /paw notify off）
    from . import pawchive   # 函数内导入避免环
    if pawchive.notify_each_post_enabled():
        total = sum(f.get("size_bytes") or 0 for f in files)
        from .naming import format_size
        try:
            done_url = (f"\n原帖：{post['post_url']}"
                        if post.get("post_url") else "")
            await notify.notify_user(
                f"✅ Pawchive 完成：{post['creator_name']}｜{title}\n"
                f"行id #{post['id']}｜发布："
                f"{(post.get('published') or '')[:10]}\n"
                f"{_files_breakdown(files)} / {format_size(total)}\n"
                f"落盘 {config.DOWNLOAD_DIR}/{post.get('subdir') or ''}"
                + done_url)
        except Exception as e:
            logger.warning(f"完成通知发送失败（忽略）：{e}")
    _bump_milestone("completed")
    await _milestone_notify_if_due()


def _signed_expiry(url):
    """temp_url 的过期时间戳（?e=…）；无签名直链（file.pawchive.pw）返回 None。"""
    m = re.search(r"[?&]e=(\d+)", url or "")
    return int(m.group(1)) if m else None


def _signed_token(url):
    """直链 /f/<token>/ 的稳定段（e/s 轮换但 token 不变，2026-10-21 实测
    帖 161805432 过期链与重刮链 token 相同）。无 /f/ 段返回 None。"""
    i = (url or "").find("/f/")
    if i < 0:
        return None
    return url[i + 3:].split("/", 1)[0].split("?", 1)[0] or None


async def _refresh_stale_signed_urls(post, files):
    """签名直链刷新：temp_url 有效期约 6h，「扫描入库 → 排队轮到下载」
    一旦超窗全数 403（帖 161805432 四个 mp4 实测）。领取后对临期/过期的
    PENDING 文件重拉单帖公开 API 换新签（token 匹配，文件名兜底），DB 与
    内存同步回写。刷新失败不阻塞——按旧链下载进既有失败轨道，下轮再刷。
    """
    margin = int(getattr(config, "PAWCHIVE_SIGNED_MARGIN_SECONDS", 7200))
    stale = [f for f in files
             if f["status"] == runtime_db.PAW_FILE_PENDING
             and (exp := _signed_expiry(f["url"])) is not None
             and exp < time.time() + margin]
    if not stale:
        return
    from . import pawchive   # 环 avoidance：函数内导入，同 process_post
    logger.info(f"🐾 {len(stale)} 个签名直链临期/过期，重拉单帖 API 换新签："
                f"{post['creator_name']} #{post['id']}")
    try:
        detail = await _to_io_pool(
            pawchive.fetch_post_detail, post["service"], post["creator_id"],
            post["post_id"], (config.PAWCHIVE_COOKIE or "").strip() or None)
    except Exception as e:
        logger.warning(f"🐾 签名刷新失败（按旧链下载）：{e}")
        return
    fresh, fresh_by_name = {}, {}
    for a in (detail or {}).get("attachments") or []:
        u = a.get("temp_url") if isinstance(a, dict) else None
        if not u:
            continue
        tok = _signed_token(u)
        if tok:
            fresh[tok] = u
        name = (a.get("name") or "").strip().lower()
        if name:
            fresh_by_name[name] = u
    refreshed = 0
    for f in stale:
        new = fresh.get(_signed_token(f["url"]))
        if not new:
            new = fresh_by_name.get((f.get("filename") or "").strip().lower())
        if new and new != f["url"]:
            runtime_db.update_pawchive_file_url(f["id"], new)
            f["url"] = new
            refreshed += 1
    if refreshed:
        logger.info(f"🐾 签名直链换新 {refreshed}/{len(stale)} 个")


def _requeue_legacy_submitted(files):
    """旧 Chrome 时代的 SUBMITTED 文件全部放回 PENDING（执行体切换迁移）。

    chrome_task_id 清空：内置下载器不认 chrome task，活链接会重新下载；
    已 DONE 的不动。
    """
    for f in files:
        if f["status"] == runtime_db.PAW_FILE_SUBMITTED:
            runtime_db.mark_pawchive_file_pending(f["id"])
            f["status"] = runtime_db.PAW_FILE_PENDING
            f["chrome_task_id"] = None


def _panel_progress_lines():
    """进行中的 pawchive 下载明细（文件名 + 百分比 + 已下/总量）。"""
    from .naming import format_size
    lines = []
    for info in list(state.ACTIVE_DOWNLOADS.values()):
        if info.get("label") != "pawchive":
            continue
        name = (info.get("filename") or "")[:34]
        total = info.get("total") or 0
        done = info.get("downloaded") or 0
        pct = info.get("percent")
        if total:
            lines.append(f"  ↓ {name} {pct}%（{format_size(done)} / {format_size(total)}）")
        else:
            lines.append(f"  ↓ {name} {format_size(done)}")
    return lines


# 状态计数标签（进度面板与 /paw status 同源；ARCHIVED=死链归档）
_STATUS_LABELS = {
    runtime_db.PAW_POST_PENDING: "⏳",
    runtime_db.PAW_POST_PROCESSING: "🔄",
    runtime_db.PAW_POST_COMPLETED: "✅",
    runtime_db.PAW_POST_MANUAL: "👤",
    runtime_db.PAW_POST_FAILED: "❌",
    runtime_db.PAW_POST_ARCHIVED: "🗄",
}


def build_progress_text():
    """🐾 进度面板正文：状态计数 + 进行中明细 + 磁盘（/paw status 同源）。"""
    try:
        counts = runtime_db.pawchive_status_counts()
    except runtime_db.DbUnavailable as e:
        return f"🐾 Pawchive 进度\n❌ Runtime DB 不可用：{e}"
    parts = [f"{_STATUS_LABELS.get(s, s)}{n}" for s, n in sorted(counts.items())]
    lines = [f"🐾 Pawchive 进度（{time.strftime('%H:%M:%S')}）",
             " ".join(parts) if counts else "（队列为空）"]
    # 扫描实时进度（/paw status 同源）：让「有没有在扫、扫到哪了」一眼可见
    if state.PAW_SCAN_RUNNING:
        prog = state.PAW_SCAN_PROGRESS or {}
        bits = [p for p in (prog.get("stage"), prog.get("detail")) if p]
        head = f"🔎 扫描中：{state.PAW_SCAN_RUNNING}"
        lines.append(head + ("：" + " · ".join(bits) if bits else ""))
    inflight = current_post_label()
    if inflight:
        lines.append(f"当前：{inflight}")
    prog = _panel_progress_lines()
    if prog:
        lines += prog
    free = _disk_free_gb()
    if free is not None:
        lines.append(f"磁盘剩余 {free:.1f} GB（保护线 "
                     f"{config.PAWCHIVE_MIN_FREE_GB:.0f} GB）")
    ms = _MILESTONE
    if any(ms.values()):
        lines.append(f"本期：✅{ms['completed']} 👤{ms['manual']} ❌{ms['failed']}")
    return "\n".join(lines)


async def netio_shielded_panel(proc):
    """面板收发的 netio 收口（超时/网络层取消 → None），from . import netio
    延迟到调用时以避免潜在环。"""
    from . import netio
    return await netio.shielded(proc, 30, "Pawchive 进度面板")


async def _panel_send(text):
    """主账号发面板消息到 bot 对话（bot 未配置则收藏夹），返回消息 id。"""
    target = state.BOT_ID or "me"

    async def _send():
        return await state.client.send_message(target, text)

    msg = await netio_shielded_panel(_send)
    return getattr(msg, "id", None) if msg else None


_PANEL_FLOOD_UNTIL = 0.0   # 限频判罚截止（monotonic）；期间暂停面板刷新


async def _panel_edit(text):
    """原地编辑面板；返回 "ok" / "unchanged" / "invalid" / None。

    FloodWaitError 在内层就地记判罚截止（shielded 会吞异常，外层
    except FloodWaitError 永远收不到，2026-10-22 巡检实证）——
    _panel_loop 据此跳轮，不再 5s 硬撞把罚时越撞越长。"""
    from telethon.errors import MessageNotModifiedError, FloodWaitError
    target = state.BOT_ID or "me"

    async def _edit():
        global _PANEL_FLOOD_UNTIL
        try:
            await state.client.edit_message(
                state.BOT_ID or "me", _PANEL_MSG_ID, text)
            return "ok"
        except MessageNotModifiedError:
            return "unchanged"
        except FloodWaitError as e:
            _PANEL_FLOOD_UNTIL = time.monotonic() + int(e.seconds) + 1
            logger.warning(
                f"🐾 进度面板被限频，罚等 {int(e.seconds)}s（期间暂停刷新）")
            return "flood"
        except Exception as e:
            # 类名或消息文本任一含 MessageIdInvalid 都按面板失效处理
            # （Telethon 偶有包装变体，靠字符串兜底更稳）
            if "MessageIdInvalid" in type(e).__name__ or \
                    "MessageIdInvalid" in str(e):
                return "invalid"
            raise

    return await netio_shielded_panel(_edit)


_LAST_DISCONNECT_WARN = 0.0


def _throttled_disconnect_warning():
    """断连告警节流：代理抖动期 15 分钟最多一条（用户被「✅ 已恢复」刷屏）。

    只影响日志/观感，不改变 keepalive 的重连行为。
    """
    global _LAST_DISCONNECT_WARN
    now = time.monotonic()
    if now - _LAST_DISCONNECT_WARN > 900:
        _LAST_DISCONNECT_WARN = now
        return True
    return False


async def _refresh_panel():
    """刷新一轮面板：内容没变不编辑；失效重建；网络失败保留面板 id。"""
    global _PANEL_MSG_ID, _PANEL_LAST_TEXT
    text = text_mod.with_code_block(build_progress_text())
    if text == _PANEL_LAST_TEXT and _PANEL_MSG_ID is not None:
        return True
    if state.client is None:
        return False
    if _PANEL_MSG_ID is None:
        _PANEL_MSG_ID = await _panel_send(text)
        if _PANEL_MSG_ID is not None:
            _PANEL_LAST_TEXT = text
        return _PANEL_MSG_ID is not None
    outcome = await _panel_edit(text)
    if outcome == "ok":
        _PANEL_LAST_TEXT = text
        return True
    if outcome == "invalid":
        logger.info("🐾 进度面板消息已失效，下一轮重建")
        _PANEL_MSG_ID = None
    return False


async def _panel_loop():
    """进度面板循环：有活动内容变化就原地编辑（间隔 PAWCHIVE_PANEL_INTERVAL）。

    FloodWait 尊重服务端判罚：睡满要求的秒数再回来——否则 5s 一撞，罚时
    越滚越长（2026-10-21 实测 174s 罚时 + 30 条静默告警）。"""
    interval = float(config.PAWCHIVE_PANEL_INTERVAL_SECONDS)
    logger.info(f"🐾 Pawchive 进度面板已启动（每 {interval:.0f}s 刷新）")
    from telethon.errors import FloodWaitError
    try:
        while True:
            await asyncio.sleep(interval)
            if time.monotonic() < _PANEL_FLOOD_UNTIL:
                continue          # 限频判罚期内：跳轮，不硬撞
            try:
                await _refresh_panel()
            except asyncio.CancelledError:
                raise
            except FloodWaitError as e:
                wait = int(e.seconds) + 1
                logger.warning(
                    f"🐾 进度面板被限频，罚等 {wait}s（期间暂停刷新）")
                await asyncio.sleep(wait)
            except Exception as e:
                logger.warning(f"🐾 进度面板刷新失败（下轮再试）：{e}")
    except asyncio.CancelledError:
        logger.info("🐾 Pawchive 进度面板停止")
        raise


def _bump_milestone(kind):
    """终态计数 +1；攒够 PAWCHIVE_MILESTONE_POSTS 发一次汇总（异步部分由
    调用方 await _milestone_notify_if_due()）。"""
    _MILESTONE[kind] = _MILESTONE.get(kind, 0) + 1
    due = sum(_MILESTONE.values()) >= int(
        getattr(config, "PAWCHIVE_MILESTONE_POSTS", 50))
    return due


async def _milestone_notify_if_due():
    due = sum(_MILESTONE.values()) >= int(
        getattr(config, "PAWCHIVE_MILESTONE_POSTS", 50))
    if not due:
        return False
    ms = dict(_MILESTONE)
    for k in _MILESTONE:
        _MILESTONE[k] = 0
    try:
        await notify.notify_user(
            f"🐾 Pawchive 阶段汇总：✅完成 {ms['completed']} ｜"
            f"👤待人工 {ms['manual']} ｜❌失败 {ms['failed']}"
            "（/paw 看全局；/paw manual 看外链待办）")
    except Exception as e:
        logger.warning(f"🐾 里程碑汇总通知失败（忽略）：{e}")
    return True


_LAST_429_SWEEP = None   # None = 从未扫描过（monotonic 每进程从 0 起算，
                         # 初始 0.0 会让首次扫描被「now-0<900s」永久拦下）

# 缩略图追回任务状态（/paw recoverthumbs on|off；面板只读展示）
_THUMB_RECOVER = {"running": False, "stop": False, "done": 0, "total": None}

# 附件解压：全局串行锁（多帖并发的解压排队执行，一次一个）
_EXTRACT_LOCK = None
_EXTRACT_LOCK_LOOP = None


def _extract_guard():
    """解压串行锁（懒建 + 循环守卫，与 _fetch_gate 同款纪律）。"""
    global _EXTRACT_LOCK, _EXTRACT_LOCK_LOOP
    loop = asyncio.get_running_loop()
    if _EXTRACT_LOCK is None or _EXTRACT_LOCK_LOOP is not loop:
        _EXTRACT_LOCK = asyncio.Lock()
        _EXTRACT_LOCK_LOOP = loop
    return _EXTRACT_LOCK


def _is_429_only_failure(post):
    """帖子 FAILED 且所有 FAILED 文件都是 429 限流（可恢复，非死链）。"""
    files = runtime_db.list_pawchive_files(post["id"])
    failed = [f for f in files if f["status"] == runtime_db.PAW_FILE_FAILED]
    if not failed:
        return False
    return all("429" in (f.get("error") or "") for f in failed)


async def _auto_requeue_429():
    """定期重投「仅因 429 限流失败」的帖子（自动恢复，不再等手动 retry）。

    节流：每 PAWCHIVE_429_SWEEP_SECONDS 扫一次；attempts 超过
    PAWCHIVE_429_AUTO_RETRY_MAX_ATTEMPTS 的不再自动投（防无限循环，
    人工 /paw retry 仍可用）。429 文件本身不动——worker 重领后会重新
    预检/下载。
    """
    global _LAST_429_SWEEP
    now = time.monotonic()
    if _LAST_429_SWEEP is not None and \
            now - _LAST_429_SWEEP < float(config.PAWCHIVE_429_SWEEP_SECONDS):
        return 0, 0
    _LAST_429_SWEEP = now
    try:
        rows = runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_FAILED, limit=200)
    except runtime_db.DbUnavailable as e:
        logger.error(f"🐾 429 自动重投扫描失败（本轮跳过）：{e}")
        return 0, 0
    targets = []
    skipped_over_limit = 0
    for p in rows:
        if int(p.get("attempts") or 0) > int(
                config.PAWCHIVE_429_AUTO_RETRY_MAX_ATTEMPTS):
            skipped_over_limit += 1
            continue
        if _is_429_only_failure(p):
            targets.append(p["id"])
    # 降噪（2026-10-29）：逐帖明细是排障期临时日志，每 15 分钟 warning
    # 一遍刷屏——降为汇总一行；要明细走 /paw_fail 与 115 报告
    logger.info(
        f"🐾 429 自动重投扫描：FAILED {len(rows)}｜命中 {len(targets)}｜"
        f"超限跳过 {skipped_over_limit}")
    # retry_pawchive_posts 返回 (重投帖数, 跳过帖数)；本扫描自己的「超限
    # 跳过」计入第二个返回值（2026-12-07：此前回 int，与测试期望的二元组
    # 不符，用例一直失败；调用方主循环不看返回值）
    requeued, skipped = runtime_db.retry_pawchive_posts(row_ids=targets)
    if requeued:
        logger.info(
            f"🐾 自动重投 {requeued} 条 429 限流失败的帖子"
            f"（限流窗口已过，恢复正常下载）")
    return requeued, skipped + skipped_over_limit


async def thumbnail_recovery_loop():
    """缩略图追回后台循环：历史死链文件的缩略图仍挂在站点缩略图服务器上
    （实测 ~100% 残留，35-75KB jpeg）——分批抓回落盘，把死链文件翻成 DONE。

    分批（每批 300）+ 批间 1s 节流，避免打爆缩略图服务器；/paw recoverthumbs
    off 置 stop 停止；重启后天然续跑（DONE 的文件不再出现在清单里）。
    全部追完后自动停止并通知。
    """
    st = _THUMB_RECOVER
    st["running"] = True
    st["stop"] = False
    total_dead = 0
    try:
        total_dead = runtime_db.count_pawchive_dead_thumbs()
    except runtime_db.DbUnavailable:
        pass
    st["total"] = total_dead
    logger.info(f"🖼 缩略图追回启动：待追回约 {total_dead} 个（每批 300，批间节流）")
    try:
        await notify.notify_user(
            f"🖼 Pawchive 缩略图追回已启动：待处理约 {total_dead} 个死链文件"
            "（低分辨率 jpeg 替代，35-75KB/张）。/paw recoverthumbs off 停止。")
        while not st["stop"]:
            try:
                batch = runtime_db.list_pawchive_dead_thumbs(limit=300)
            except runtime_db.DbUnavailable as e:
                logger.error(f"🖼 缩略图追回读批次失败（暂停 60s）：{e}")
                await asyncio.sleep(60)
                continue
            if not batch:
                break
            # 「原图已在本地」的不抓缩略图（用户 2026-09-28 要求）：
            # 死链前可能已下载过同名文件（同帖早期尝试/同作者其他帖），
            # 原件在就直接记账，省一次缩略图请求
            need_thumb = []
            for f in batch:
                target = _target_path({"subdir": f["subdir"]}, f["filename"])
                if os.path.isfile(target) and os.path.getsize(target) > 0:
                    runtime_db.mark_pawchive_file_done(
                        f["id"], size_bytes=os.path.getsize(target),
                        note="原图已在本地(死链前已下载)")
                    f["status"] = runtime_db.PAW_FILE_DONE
                    st["done"] += 1
                    logger.info(
                        f"🖼 原图已在本地，跳过缩略图：{f['filename']}")
                    continue
                need_thumb.append(f)
            data_map = await _to_io_pool(
                _fetch_thumbnails, [(f, f["url"]) for f in need_thumb])
            for f in need_thumb:
                data = data_map.get(f["id"])
                if not data:
                    continue   # 缩略图也 404：保持 FAILED，下轮不再列出？
                # 会再列出——用 DONE 标记跳过它：无缩略图的死链标 FAILED 不动，
                # 但追回循环靠 status 过滤，会重复。解决：标记特殊 error。
                target = _target_path({"subdir": f["subdir"]}, f["filename"])
                stem, _ext = os.path.splitext(target)
                thumb_target = stem + ".thumb.jpg"
                if os.path.isfile(thumb_target):
                    runtime_db.mark_pawchive_file_done(
                        f["id"], size_bytes=os.path.getsize(thumb_target),
                        note="缩略图追回(原图404)")
                    st["done"] += 1
                    continue
                os.makedirs(os.path.dirname(thumb_target), exist_ok=True)
                with open(thumb_target, "wb") as fh:
                    fh.write(data)
                runtime_db.mark_pawchive_file_done(
                    f["id"], size_bytes=len(data),
                    note="缩略图追回(原图404)")
                f["status"] = runtime_db.PAW_FILE_DONE
                st["done"] += 1
            # 帖内全 DONE → 翻 COMPLETED（ARCHIVED/FAILED 均可翻）
            touched = {f["post_row"] for f in batch
                       if f["post_row"] and data_map.get(f["id"])}
            for pr in touched:
                try:
                    if runtime_db.complete_pawchive_post_if_all_done(pr):
                        logger.info(f"🖼 缩略图追回补齐整帖 #{pr} → COMPLETED")
                except runtime_db.DbUnavailable as e:
                    logger.error(f"🖼 帖子完成翻转失败（忽略）：{e}")
            await asyncio.sleep(1)   # 批间节流
        done_msg = (f"🖼 Pawchive 缩略图追回完成：共追回 {st['done']} 张"
                    f"（低分辨率替代）")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.exception(f"🖼 缩略图追回循环异常终止：{e}")
        done_msg = f"🖼 Pawchive 缩略图追回异常停止（已追回 {st['done']}）：{e}"
    finally:
        st["running"] = False
    try:
        await notify.notify_user(done_msg)
    except Exception:
        pass


def thumbnail_recovery_toggle(on):
    """开/关缩略图追回。返回 (running, 提示)。"""
    st = _THUMB_RECOVER
    if on:
        if st["running"]:
            return True, "已在运行中"
        start_thumbnail_recovery()
        return True, "已启动（后台分批追回，完成/停止时通知）"
    if st["running"]:
        st["stop"] = True
        return False, "已请求停止（当前批次完成后退出）"
    return False, "本就未在运行"


def start_thumbnail_recovery():
    """挂缩略图追回后台任务（强引用）。"""
    t = asyncio.create_task(thumbnail_recovery_loop())
    _TASKS.add(t)
    t.add_done_callback(_TASKS.discard)
    return t


async def _renew_lease_loop(post_row):
    """单帖下载期间每 PAWCHIVE_LEASE_RENEW_SECONDS 续一次租。"""
    try:
        while True:
            await asyncio.sleep(float(config.PAWCHIVE_LEASE_RENEW_SECONDS))
            try:
                runtime_db.renew_pawchive_lease(post_row)
            except runtime_db.DbUnavailable as e:
                logger.error(f"🐾 续租失败（不影响本帖处理）：{e}")
    except asyncio.CancelledError:
        raise


async def process_post(post):
    """处理一条帖子（领到 PROCESSING 之后的全过程）。异常向上抛给 run_once。"""
    label = f"{post['creator_name']} #{post['id']}"
    logger.info(f"🐾 开始处理帖子：{label}｜{(post.get('title') or '')[:50]}")

    # 1) 磁盘保护：低于保护线暂停整个 worker（继续下只会撑爆盘）
    free = _disk_free_gb()
    if free is not None and free < config.PAWCHIVE_MIN_FREE_GB:
        pause(f"磁盘剩余 {free:.1f} GB，低于保护线 "
              f"{config.PAWCHIVE_MIN_FREE_GB:.0f} GB")
        release_inflight(post["id"])
        await notify.notify_user(
            f"⚠️ Pawchive 已暂停：下载盘仅剩 {free:.1f} GB"
            f"（保护线 {config.PAWCHIVE_MIN_FREE_GB:.0f} GB）。\n"
            "清理空间后 /paw resume 继续。")
        return False

    files = runtime_db.list_pawchive_files(post["id"])

    # 开始通知（2026-09-25 用户要求与转发链路一致）；/paw notify off 可关
    # 2026-09-28 用户要求完善：帖行id + 发布日期 + 原帖链接 +
    # 附件按类型细分（xx 个压缩包、xx 个 mp4…），并挂 📋 详情按钮
    # （点击等同 /paw_pr 行id）
    from . import pawchive   # 函数内导入：pawchive → worker 已有环，避免模块级
    if pawchive.notify_each_post_enabled() and files:
        try:
            from .menu import encode_menu_data
            start_url = (post.get("post_url") + "\n"
                         if post.get("post_url") else "")
            btn_rows = [[Button.inline(
                "📋 帖子详情",
                encode_menu_data("paw_pr", str(post["id"])))]]
            if post.get("post_url"):
                btn_rows[0].append(
                    Button.url("🔗 原帖", post["post_url"]))
            await notify.notify_user(
                f"🐾 开始下载：{post['creator_name']}｜"
                f"{(post.get('title') or '')[:40]}\n"
                f"行id #{post['id']}｜发布："
                f"{(post.get('published') or '')[:10]}\n"
                f"{_files_breakdown(files)}\n"
                + start_url
                + "（/paw status 看进度）",
                buttons=btn_rows)
        except Exception as e:
            logger.warning(f"开始通知发送失败（忽略）：{e}")

    if not files:
        # 没有直链（纯外链帖）：直接按外链判定终态
        await _finalize(post, files)
        return True

    # 2) 旧 Chrome 时代的 SUBMITTED 放回 PENDING（执行体切换迁移）
    _requeue_legacy_submitted(files)

    # 2.5) 签名直链刷新（temp_url 约 6h 过期，排队超窗即 403）
    await _refresh_stale_signed_urls(post, files)

    # 3) 死链预检（HTTP 在线程池跑，DB 写留在本线程）
    if config.PAWCHIVE_PRECHECK_HEAD:
        # deferred 签名直链（t1.pawchive.pw/f/…）对 HEAD 返回 403，不能预检——
        # 直接进下载（GET 自带签名，有效期到 temp_expires，入队即下不会过期）
        targets = [(f, f["url"]) for f in files
                   if f["status"] == runtime_db.PAW_FILE_PENDING
                   and "/f/" not in f["url"]]
        dead_ids, repaired = await _to_io_pool(_head_dead_ids, targets)
        for f in files:
            if f["status"] != runtime_db.PAW_FILE_PENDING:
                continue
            if f["id"] in repaired:
                # 老数据无扩展名 URL 自愈：回写 DB + 内存，照常下载
                runtime_db.update_pawchive_file_url(f["id"], repaired[f["id"]])
                f["url"] = repaired[f["id"]]
            elif f["id"] in dead_ids:
                _mark_dead(f)
                logger.warning(f"🐾 死链预检跳过：{f['filename']}")
        # 缩略图替代（2026-09-28 用户要求）：原文件 404 时抓对应缩略图存档——
        # 站点删原图后缩略图常残留（实测 200），有总比没有强
        dead_files = [f for f in files
                      if f["status"] == runtime_db.PAW_FILE_FAILED
                      and (f.get("error") or "").startswith(_MISSING_MARK)]
        if dead_files:
            data_map = await _to_io_pool(
                _fetch_thumbnails,
                [(f, f["url"]) for f in dead_files])
            for f in dead_files:
                data = data_map.get(f["id"])
                if not data:
                    continue
                target = _target_path(post, f["filename"])
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with open(target, "wb") as fh:
                    fh.write(data)
                runtime_db.mark_pawchive_file_done(
                    f["id"], size_bytes=len(data),
                    note=f"缩略图替代(原图404) {len(data)}B")
                f["status"] = runtime_db.PAW_FILE_DONE
                logger.info(
                    f"🖼 缩略图替代完成：{f['filename']}（{len(data)}B）")

    # 4) 并发下载 + 周期续租（单帖可能跑很久）
    renew = asyncio.create_task(_renew_lease_loop(post["id"]))
    try:
        await _download_post_files(post, files)
    finally:
        renew.cancel()
        try:
            await renew
        except asyncio.CancelledError:
            pass

    # 5) 终态流转
    await _finalize(post, files)
    return True


async def run_once():
    """跑一轮：恢复过期租约 + 领一条帖子处理。返回本轮是否领到了帖子。"""
    recover_expired()
    post = claim_next_post()
    if post is None:
        return False
    try:
        await process_post(post)
        _INFLIGHT.discard(post["id"])   # 成功路径也清在途标记（旧实现泄漏）
        return True
    except asyncio.CancelledError:
        # 停服：把手上的帖子放回待处理（文件级状态保证不重复下载）
        release_inflight(post["id"])
        raise
    except Exception as e:
        _INFLIGHT.discard(post["id"])
        logger.exception(f"🐾 帖子 #{post.get('id')} 执行时未预期异常：{e}")
        try:
            runtime_db.postpone_pawchive_post(
                post["id"],
                int(time.time()) + int(config.PAWCHIVE_AGENT_RETRY_SECONDS),
                error=f"未预期异常：{type(e).__name__}: {e}")
        except runtime_db.DbUnavailable as db_err:
            logger.error(f"🐾 帖子转退避失败（租约到期后会恢复）：{db_err}")
    finally:
        _INFLIGHT.discard(post["id"])
        return False


async def _spawn_post(post):
    """单帖处理任务：成功/失败/取消都清在途标记；异常转退避不留死角。

    2026-09-18 事故：成功路径漏 discard——4 帖完成后 _INFLIGHT 仍持有
    4 个 id，worker_loop 的 len(_INFLIGHT) < 4 永不成立，1019 PENDING
    饿死。改为 finally 统一清理（取消/异常分支各自的额外语义保留）。"""
    try:
        await process_post(post)
    except asyncio.CancelledError:
        release_inflight(post["id"])
        raise
    except Exception as e:
        _INFLIGHT.discard(post["id"])
        logger.exception(f"🐾 帖子 #{post.get('id')} 执行时未预期异常：{e}")
        try:
            runtime_db.postpone_pawchive_post(
                post["id"],
                int(time.time()) + int(config.PAWCHIVE_AGENT_RETRY_SECONDS),
                error=f"未预期异常：{type(e).__name__}: {e}")
        except runtime_db.DbUnavailable as db_err:
            logger.error(f"🐾 帖子转退避失败（租约到期后会恢复）：{db_err}")
    finally:
        # 成功/失败/取消统一清槽（R-泄漏事故：成功路径漏清 → 4 槽死锁）
        _INFLIGHT.discard(post["id"])


async def worker_loop():
    """常驻循环：**多帖并发**——在途帖数 < PAWCHIVE_MAX_INFLIGHT_POSTS 时
    持续领取并 spawn；帖内文件并发由共享 DOWNLOAD_SEMAPHORE 总控。

    单帖串行是 2026-09-16「一帖几小时」抱怨的根因之一：几百个文件的帖子
    逐个爬，并发池吃不满。多帖在途让信号量始终有多路流在跑。
    """
    cap = int(getattr(config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 0) or 0)
    logger.info(
        f"🐾 Pawchive worker 已启动（内置并发下载器，多帖并发 ≤"
        f"{config.PAWCHIVE_MAX_INFLIGHT_POSTS}"
        + (f"（单作者在途 ≤ {cap}，触顶让位、闲置借回）" if cap > 0 else "")
        + f"，轮询 "
        f"{config.PAWCHIVE_WORKER_POLL_SECONDS}s，租约 "
        f"{config.PAWCHIVE_LEASE_SECONDS}s，磁盘保护线 "
        f"{config.PAWCHIVE_MIN_FREE_GB}GB，与 /thread 共享并发池）")
    poll = float(config.PAWCHIVE_WORKER_POLL_SECONDS)
    try:
        while True:
            try:
                recover_expired()
                await _auto_requeue_429()
                # 网络闸门（2026-12-07）：站点整体连不上（断网/重启后网络
                # 没起来/路由没就绪）时不领帖——领了也是 HEAD 预检与下载
                # 全灭，3 次无进展烧掉额度、文件与帖子被判 FAILED。放在
                # **领取之前**：worker 是多帖并发，放在领到之后会在断网
                # 期间不停「领取→放回→再领取」把任务堆起来。
                if not await _to_io_pool(_net_ok_cached):
                    if not _NET_STATE.get("notified"):
                        _NET_STATE["notified"] = True
                        logger.warning(
                            "🐾 站点连不上，暂停领取（网络恢复后自动继续）")
                        try:
                            await notify.notify_user(
                                "⚠️ Pawchive 暂停：连不上 pawchive.pw"
                                "（断网/代理/路由未就绪）。\n"
                                "网络恢复后自动继续，不消耗重试次数。")
                        except Exception:
                            pass
                    await asyncio.sleep(poll)
                    continue
                if _NET_STATE.get("notified"):
                    _NET_STATE["notified"] = False
                    logger.info("🐾 站点恢复可达，继续领取帖子")
                    try:
                        await notify.notify_user(
                            "✅ Pawchive 网络恢复，继续领取帖子")
                    except Exception:
                        pass
                spawned = 0
                while len(_INFLIGHT) < int(
                        config.PAWCHIVE_MAX_INFLIGHT_POSTS):
                    post = claim_next_post()
                    if post is None:
                        break
                    t = asyncio.create_task(_spawn_post(post))
                    _TASKS.add(t)
                    t.add_done_callback(_TASKS.discard)
                    spawned += 1
                did = spawned > 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"🐾 Pawchive worker 主循环异常（继续运行）：{e}")
                did = False
            if not did:
                await asyncio.sleep(poll)
    except asyncio.CancelledError:
        logger.info("🐾 Pawchive worker 正在停止…")
        release_inflight()
        raise


def start_worker():
    """把 Worker 循环与进度面板挂成后台任务并保持强引用，返回 worker 任务。"""
    task = asyncio.create_task(worker_loop())
    _TASKS.add(task)
    task.add_done_callback(_TASKS.discard)
    panel = asyncio.create_task(_panel_loop())
    _TASKS.add(panel)
    panel.add_done_callback(_TASKS.discard)
    return task
